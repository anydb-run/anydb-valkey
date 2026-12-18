//! Incremental list chunk projection for the outbound CDC encoder.
//!
//! Each list version keeps its ordered chunks as shared immutable slices and a
//! completeness state. A batch only compares the chunks it actually mutated;
//! a pure head or tail expansion becomes one incremental push, and only an
//! interior rewrite materialises the full list for a rebuild.

use std::{
  collections::{BTreeMap, BTreeSet},
  ops::Bound,
  rc::Rc,
};

use anydb_engine_spi::LogicalBatch;
use anydb_valkey_queue::{ListRewriteMarker, decode_list_chunk};
use anydb_valkey_store::ValkeyType;

use super::{
  CMD_DEL, CMD_LPUSH, CMD_RPUSH, ListAction, ValkeyCdcEncoder,
  emit::{push_chunk_side, push_list_side},
  snapshot_seed::{SnapshotListSeed, snapshot_seed_sync},
};
use crate::{
  error::{Error, Result},
  projection::push_command,
};

/// Shared immutable element sequence of one chunk payload.
pub(super) type ChunkItem = Rc<Vec<Vec<u8>>>;

/// Completeness state of one tracked list version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ListStatus {
  /// Registered unpublished rewrite version awaiting its metadata publish.
  Pending,
  /// Every chunk of the live version is known to this stream.
  LiveComplete,
  /// The stream learned the live metadata without its chunk content.
  LiveIncomplete,
}

/// Chunk contents and completeness state of one list version.
#[derive(Debug, Clone, Default)]
pub(super) struct ListVersionState {
  /// Ordered chunk payload to shared element sequence map.
  pub(super) chunk_map: BTreeMap<Vec<u8>, ChunkItem>,
  /// Completeness state of this version.
  pub(super) status: Option<ListStatus>,
  /// Expected content shape of an unpublished rewrite version.
  pub(super) expected: Option<ListRewriteMarker>,
  /// Directory payloads observed for an unpublished rewrite version.
  pub(super) dir_set: BTreeSet<Vec<u8>>,
}

/// Snapshot of one list version before the current batch mutated it.
pub(super) struct ListChange {
  /// Status before this batch touched the version.
  pub(super) old_status: Option<ListStatus>,
  /// First old chunk payload and content.
  pub(super) old_first: Option<(Vec<u8>, ChunkItem)>,
  /// Last old chunk payload and content.
  pub(super) old_last: Option<(Vec<u8>, ChunkItem)>,
  /// Previous content of every touched chunk payload.
  pub(super) old_chunk_map: BTreeMap<Vec<u8>, Option<ChunkItem>>,
}

impl ValkeyCdcEncoder {
  /// Snapshots the old boundaries and status of one list version.
  pub(super) fn snapshot_change(&self, version: u64) -> ListChange {
    let state = self.list_version_map.get(&version);
    let old_status = state.and_then(|item| item.status);
    let old_first = state.and_then(|item| {
      item
        .chunk_map
        .first_key_value()
        .map(|(payload, item_li)| (payload.clone(), Rc::clone(item_li)))
    });
    let old_last = state.and_then(|item| {
      item
        .chunk_map
        .last_key_value()
        .map(|(payload, item_li)| (payload.clone(), Rc::clone(item_li)))
    });
    ListChange {
      old_status,
      old_first,
      old_last,
      old_chunk_map: BTreeMap::new(),
    }
  }

  /// Shared chunk content of one version and payload.
  pub(super) fn list_chunk_of(&self, version: u64, payload: &[u8]) -> Option<ChunkItem> {
    self
      .list_version_map
      .get(&version)
      .and_then(|state| state.chunk_map.get(payload).cloned())
  }

  /// Current tracked status of one list version.
  pub(super) fn list_status_of(&self, version: u64) -> Option<ListStatus> {
    self
      .list_version_map
      .get(&version)
      .and_then(|state| state.status)
  }

  /// Rejects a new list version state beyond the tracked table bound.
  pub(super) fn ensure_list_state_slot(&self, version: u64) -> Result<()> {
    if !self.list_version_map.contains_key(&version)
      && self.list_version_map.len() >= super::MAX_LIST_VERSION_CNT
    {
      return Err(Error::Protocol("list version table limit exceeded"));
    }
    Ok(())
  }

  /// Hydrates snapshot baselines eligible for the current batch watermark.
  ///
  /// A baseline of a key whose metadata row changed away from its snapshot
  /// version in this batch is stale and skipped instead of being registered.
  pub(super) fn hydrate_snapshot_seed(
    &mut self,
    batch: &LogicalBatch<'_>,
    watermark: u64,
  ) -> Result<()> {
    let batch_meta = self.batch_meta_map(batch);
    let mut seed_li = Vec::new();
    snapshot_seed_sync(&self.cfg, &mut self.seed_consumer, watermark, &mut seed_li);
    for seed in seed_li {
      self.hydrate_one_seed(&seed, &batch_meta)?;
    }
    Ok(())
  }

  /// Registers one snapshot list baseline when the version has no live state.
  fn hydrate_one_seed(
    &mut self,
    seed: &SnapshotListSeed,
    batch_meta: &BTreeMap<Vec<u8>, Option<u64>>,
  ) -> Result<()> {
    if self.retired_version.contains(&seed.version) {
      return Ok(());
    }
    if let Some(version) = batch_meta.get(&seed.key)
      && *version != Some(seed.version)
    {
      return Ok(());
    }
    if let Some(existing) = self.version_by_key.get(&seed.key).copied() {
      if existing > seed.version {
        return Ok(());
      }
      if let Some(container) = self.container_map.get(&existing)
        && container.kind != ValkeyType::List
      {
        return Ok(());
      }
    }
    if let Some(container) = self.container_map.get(&seed.version) {
      if container.key != seed.key || container.kind != ValkeyType::List {
        return Ok(());
      }
      if let Some(state) = self.list_version_map.get(&seed.version)
        && (state.status == Some(ListStatus::Pending)
          || state.status == Some(ListStatus::LiveComplete)
          || !state.chunk_map.is_empty()
          || !state.dir_set.is_empty())
      {
        return Ok(());
      }
    } else {
      if self.ensure_list_state_slot(seed.version).is_err() {
        return Ok(());
      }
      self.remember(&seed.key, seed.version, ValkeyType::List);
    }
    let mut chunk_map = BTreeMap::new();
    for (payload, raw) in &seed.raw_chunk_map {
      let chunk = decode_list_chunk(raw).map_err(|_| Error::Corrupt)?;
      let item_li: Vec<Vec<u8>> = chunk.item_li.into_iter().collect();
      chunk_map.insert(payload.clone(), Rc::new(item_li));
    }
    let state = ListVersionState {
      chunk_map,
      status: Some(ListStatus::LiveComplete),
      expected: None,
      dir_set: BTreeSet::new(),
    };
    self.list_state_put(seed.version, state);
    Ok(())
  }

  /// Total logical bytes of list content tracked by this encoder.
  #[must_use]
  pub fn tracked_list_byte_cnt(&self) -> usize {
    let mut total = 0_usize;
    for state in self.list_version_map.values() {
      for item_li in state.chunk_map.values() {
        for item in item_li.iter() {
          total = total.saturating_add(item.len());
        }
      }
    }
    total
  }

  /// Emits one planned list action once per version and batch.
  pub(super) fn emit_list_action(
    &mut self,
    version: u64,
    frame_li: &mut Vec<Vec<u8>>,
  ) -> Result<usize> {
    let Some(action) = self.batch_list_action.remove(&version) else {
      return Ok(0);
    };
    let Some(container) = self.container_map.get(&version).cloned() else {
      return Ok(0);
    };
    if container.kind != ValkeyType::List {
      return Ok(0);
    }
    match action {
      ListAction::Push { left, item_li } => push_list_side(
        &container.key,
        if left { CMD_LPUSH } else { CMD_RPUSH },
        &item_li,
        self.cfg.version,
        frame_li,
      ),
      ListAction::PushChunk { left, chunk_li } => push_chunk_side(
        &container.key,
        if left { CMD_LPUSH } else { CMD_RPUSH },
        &chunk_li,
        self.cfg.version,
        frame_li,
      ),
      ListAction::Rebuild { chunk_li } => {
        push_command(
          frame_li,
          &[CMD_DEL, container.key.as_slice()],
          self.cfg.version,
        )?;
        let mut cnt = 1_usize;
        cnt += push_chunk_side(
          &container.key,
          CMD_RPUSH,
          &chunk_li,
          self.cfg.version,
          frame_li,
        )?;
        Ok(cnt)
      }
    }
  }
}

/// Compares only the mutated chunks against one live list version.
pub(super) fn incremental_action(
  change: &ListChange,
  state: &ListVersionState,
) -> Result<Option<ListAction>> {
  let mut changed = false;
  for (payload, old) in &change.old_chunk_map {
    if old.as_ref() != state.chunk_map.get(payload) {
      changed = true;
      break;
    }
  }
  if !changed {
    return Ok(None);
  }
  if let Some(action) = tail_push(change, state)? {
    return Ok(Some(action));
  }
  if let Some(action) = head_push(change, state)? {
    return Ok(Some(action));
  }
  Ok(Some(ListAction::Rebuild {
    chunk_li: state.chunk_map.values().cloned().collect(),
  }))
}

/// Detects one pure tail expansion without flattening the interior.
fn tail_push(change: &ListChange, state: &ListVersionState) -> Result<Option<ListAction>> {
  let Some((tail_payload, old_tail)) = &change.old_last else {
    return Ok(None);
  };
  for payload in change.old_chunk_map.keys() {
    if payload < tail_payload {
      return Ok(None);
    }
  }
  let mut added: Vec<Vec<u8>> = Vec::new();
  if let Some(new_tail) = state.chunk_map.get(tail_payload) {
    if new_tail.len() < old_tail.len() || !new_tail.starts_with(old_tail) {
      return Ok(None);
    }
    added.extend(new_tail.iter().skip(old_tail.len()).cloned());
  } else {
    return Ok(None);
  }
  for (payload, item_li) in state
    .chunk_map
    .range((Bound::Excluded(tail_payload.clone()), Bound::Unbounded))
  {
    if change
      .old_chunk_map
      .get(payload)
      .and_then(Option::as_ref)
      .is_some()
    {
      return Ok(None);
    }
    added.extend(item_li.iter().cloned());
  }
  if added.is_empty() {
    return Ok(None);
  }
  Ok(Some(ListAction::Push {
    left: false,
    item_li: added,
  }))
}

/// Detects one pure head expansion without flattening the interior.
fn head_push(change: &ListChange, state: &ListVersionState) -> Result<Option<ListAction>> {
  let Some((head_payload, old_head)) = &change.old_first else {
    return Ok(None);
  };
  for payload in change.old_chunk_map.keys() {
    if payload > head_payload {
      return Ok(None);
    }
  }
  let mut added: Vec<Vec<u8>> = Vec::new();
  let Some(new_head) = state.chunk_map.get(head_payload) else {
    return Ok(None);
  };
  if new_head.len() < old_head.len() || !new_head.ends_with(old_head) {
    return Ok(None);
  }
  let prefix_len = new_head.len().saturating_sub(old_head.len());
  added.extend(new_head.iter().take(prefix_len).cloned());
  for (payload, item_li) in state
    .chunk_map
    .range((Bound::Unbounded, Bound::Excluded(head_payload.clone())))
    .rev()
  {
    if change
      .old_chunk_map
      .get(payload)
      .and_then(Option::as_ref)
      .is_some()
    {
      return Ok(None);
    }
    let mut chunk_li = item_li.iter().cloned().collect::<Vec<_>>();
    added.splice(0..0, chunk_li.drain(..));
  }
  if added.is_empty() {
    return Ok(None);
  }
  Ok(Some(ListAction::Push {
    left: true,
    item_li: added,
  }))
}
