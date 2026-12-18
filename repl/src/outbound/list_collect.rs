//! List row collection and unpublished rewrite lifecycle of the outbound CDC
//! encoder.

use std::{
  collections::{BTreeMap, BTreeSet},
  rc::Rc,
};

use anydb_engine_spi::{ChangeOp, LogicalBatch};
use anydb_valkey_queue::{decode_list_chunk, decode_list_rewrite_marker};
use anydb_valkey_store::{LIST_ENC_AUTOID, LIST_ENC_CHUNKED, SubTag, ValkeyType, decode_meta};

use super::{
  ListAction, ListMeta, MAX_PENDING_LIST_VERSION_CNT, ValkeyCdcEncoder,
  list::{ChunkItem, ListChange, ListStatus, ListVersionState, incremental_action},
};
use crate::error::{Error, Result};

type MarkerItem = (u64, ChangeOp, Option<Vec<u8>>);
type DirItem = (u64, Vec<u8>, ChangeOp);

/// Plans the incremental push of the chunks a new list version added in one
/// slice, so a multi-slice new list streams instead of materializing once.
fn new_list_delta_action(change: &ListChange, state: &ListVersionState) -> Option<ListAction> {
  let mut added_li: Vec<(Vec<u8>, ChunkItem)> = Vec::new();
  let mut rewritten = false;
  for (payload, old) in &change.old_chunk_map {
    match state.chunk_map.get(payload) {
      Some(new_item) => match old {
        Some(old_item) if old_item == new_item => {}
        Some(_) => rewritten = true,
        None => added_li.push((payload.clone(), Rc::clone(new_item))),
      },
      None => {
        if old.is_some() {
          rewritten = true;
        }
      }
    }
  }
  if rewritten {
    if state.chunk_map.is_empty() {
      if change.old_first.is_none() && change.old_last.is_none() {
        return None;
      }
      return Some(ListAction::Rebuild {
        chunk_li: Vec::new(),
      });
    }
    return Some(ListAction::Rebuild {
      chunk_li: state.chunk_map.values().cloned().collect(),
    });
  }
  if added_li.is_empty() {
    return None;
  }
  added_li.sort_by(|(left, _), (right, _)| left.cmp(right));
  let left = match (&change.old_last, &change.old_first) {
    (None, _) => false,
    (Some((old_last, _)), old_first) => {
      if added_li.iter().all(|(payload, _)| payload > old_last) {
        false
      } else if old_first
        .as_ref()
        .is_some_and(|(old_first, _)| added_li.iter().all(|(payload, _)| payload < old_first))
      {
        true
      } else {
        if state.chunk_map.is_empty() {
          return None;
        }
        return Some(ListAction::Rebuild {
          chunk_li: state.chunk_map.values().cloned().collect(),
        });
      }
    }
  };
  Some(ListAction::PushChunk {
    left,
    chunk_li: added_li.into_iter().map(|(_, item)| item).collect(),
  })
}

/// Version sets that classify one list directory row.
struct DirRowSet<'a> {
  live_before: &'a BTreeSet<u64>,
  new_live_version_set: &'a BTreeSet<u64>,
  live_write_version_set: &'a BTreeSet<u64>,
}

impl ValkeyCdcEncoder {
  /// Accumulates list chunk rows and plans one projection per affected version.
  pub(super) fn collect_list_chunk(
    &mut self,
    batch: &LogicalBatch<'_>,
    live_before: &BTreeSet<u64>,
    txn_complete: bool,
  ) -> Result<()> {
    let mut marker_li: Vec<MarkerItem> = Vec::new();
    let mut dir_li: Vec<DirItem> = Vec::new();
    let mut new_live_version_set: BTreeSet<u64> = BTreeSet::new();
    let mut new_live_meta: BTreeMap<u64, (u8, i64)> = BTreeMap::new();
    let mut live_meta_version_set: BTreeSet<u64> = BTreeSet::new();
    let mut live_write_version_set: BTreeSet<u64> = BTreeSet::new();
    for mutation in batch.mutation_li {
      if mutation.origin.is_replica() {
        continue;
      }
      if let Some(parsed) = self.user_version_key(mutation.key) {
        if mutation.op() == ChangeOp::Put && parsed.sub_tag != SubTag::ListRewrite {
          live_write_version_set.insert(parsed.version);
        }
        match parsed.sub_tag {
          SubTag::ListRewrite => marker_li.push((
            parsed.version,
            mutation.op(),
            mutation.value().map(|raw| raw.to_vec()),
          )),
          SubTag::ListDir => dir_li.push((parsed.version, parsed.payload.to_vec(), mutation.op())),
          _ => {}
        }
        continue;
      }
      if self.user_meta_key(mutation.key).is_none() || mutation.op() != ChangeOp::Put {
        continue;
      }
      let Some(raw) = mutation.value() else {
        continue;
      };
      let meta = decode_meta(raw)?;
      if meta.kind != ValkeyType::List || meta.encoding_tag() == super::LIST_ENC_INLINE {
        continue;
      }
      let version = meta.version;
      live_write_version_set.insert(version);
      if live_before.contains(&version) {
        live_meta_version_set.insert(version);
      } else {
        let old_same_version = mutation
          .old_value
          .map(decode_meta)
          .transpose()?
          .is_some_and(|old| old.kind == ValkeyType::List && old.version == version);
        if old_same_version {
          return Err(Error::Protocol(
            "list metadata update without complete list content",
          ));
        }
        new_live_version_set.insert(version);
        new_live_meta.insert(version, (meta.encoding_tag(), meta.exact_len));
      }
    }
    if !txn_complete {
      for version in &new_live_version_set {
        if let Some((encoding, exact_len)) = new_live_meta.get(version) {
          self.txn_list_meta_set(*version, *encoding, *exact_len)?;
        }
      }
    } else {
      let deferred: Vec<(u64, ListMeta)> = self
        .txn_new_list_meta
        .iter()
        .map(|(version, meta)| (*version, *meta))
        .collect();
      for (version, meta) in deferred {
        new_live_version_set.insert(version);
        new_live_meta.entry(version).or_insert(meta);
      }
    }
    let mut change_map: BTreeMap<u64, ListChange> = BTreeMap::new();
    for version in new_live_version_set
      .iter()
      .chain(live_meta_version_set.iter())
    {
      let change = self.snapshot_change(*version);
      change_map.insert(*version, change);
    }
    for (version, op, value) in marker_li {
      match op {
        ChangeOp::Put => self.handle_marker_put(
          version,
          value.as_deref(),
          live_before,
          &new_live_version_set,
        )?,
        ChangeOp::Delete => {
          self.handle_marker_delete(version, live_before, &new_live_version_set)?;
        }
      }
    }
    let dir_row_set = DirRowSet {
      live_before,
      new_live_version_set: &new_live_version_set,
      live_write_version_set: &live_write_version_set,
    };
    for (version, payload, op) in dir_li {
      self.handle_dir_row(version, &payload, op, &dir_row_set)?;
    }
    let mut mutated_version_set: BTreeSet<u64> = BTreeSet::new();
    for mutation in batch.mutation_li {
      if mutation.origin.is_replica() {
        continue;
      }
      let Some(parsed) = self.user_version_key(mutation.key) else {
        continue;
      };
      let version = parsed.version;
      if self.retired_version.contains(&version) {
        continue;
      }
      match parsed.sub_tag {
        SubTag::Counter => {
          self.handle_counter_row(version, &new_live_version_set)?;
          continue;
        }
        SubTag::Data => {}
        _ => continue,
      }
      let is_pending = self.list_status_of(version) == Some(ListStatus::Pending);
      let is_new_live = new_live_version_set.contains(&version);
      let is_txn_new = self.txn_new_list_meta.contains_key(&version);
      match self
        .container_map
        .get(&version)
        .map(|container| container.kind)
      {
        Some(kind) if kind != ValkeyType::List => continue,
        Some(_) => {}
        None => {
          if !is_pending && !is_new_live && !is_txn_new {
            return Err(Error::Protocol(
              "sub-row arrived without its container metadata",
            ));
          }
        }
      }
      if !is_pending
        && !is_new_live
        && !is_txn_new
        && self.list_status_of(version) != Some(ListStatus::LiveComplete)
      {
        return Err(Error::Protocol(
          "list chunk row arrived without complete list content",
        ));
      }
      self.prepare_data_state(version, &new_live_version_set)?;
      let change = change_map
        .entry(version)
        .or_insert_with(|| self.snapshot_change(version));
      let payload = parsed.payload;
      change
        .old_chunk_map
        .entry(payload.to_vec())
        .or_insert_with(|| self.list_chunk_of(version, payload));
      let new_value = match mutation.op() {
        ChangeOp::Put => {
          let raw = mutation.value().ok_or(Error::Corrupt)?;
          let chunk = decode_list_chunk(raw).map_err(|_| Error::Corrupt)?;
          Some(Rc::new(chunk.item_li.into_iter().collect::<Vec<_>>()))
        }
        ChangeOp::Delete => None,
      };
      self.list_chunk_set(version, payload.to_vec(), new_value);
      self.batch_list_version.insert(version);
      mutated_version_set.insert(version);
    }
    if txn_complete {
      for version in &new_live_version_set {
        self.validate_new_live_version(*version, &new_live_meta)?;
      }
    }
    for version in &live_meta_version_set {
      if self.list_status_of(*version).is_none() {
        self.ensure_list_state_slot(*version)?;
        let state = ListVersionState {
          status: Some(ListStatus::LiveIncomplete),
          ..ListVersionState::default()
        };
        self.list_state_put(*version, state);
      }
    }
    let mut touched: BTreeSet<u64> = mutated_version_set;
    for version in &new_live_version_set {
      touched.insert(*version);
    }
    for version in touched {
      let Some(container) = self.container_map.get(&version) else {
        continue;
      };
      if container.kind != ValkeyType::List {
        continue;
      }
      let Some(state) = self.list_version_map.get(&version) else {
        continue;
      };
      let txn_new = self.txn_new_list_meta.contains_key(&version);
      let streaming_new = !txn_complete && txn_new;
      let status_ready = state.status == Some(ListStatus::LiveComplete)
        || (streaming_new && state.status == Some(ListStatus::LiveIncomplete));
      if !status_ready {
        continue;
      }
      let change = change_map.get(&version);
      let old_status = change.and_then(|item| item.old_status);
      let is_new_live = new_live_version_set.contains(&version) || txn_new;
      let action = if old_status == Some(ListStatus::LiveComplete) {
        match change {
          Some(change) => incremental_action(change, state)?,
          None => None,
        }
      } else if old_status == Some(ListStatus::Pending) {
        let mut item_cnt = 0_usize;
        for item_li in state.chunk_map.values() {
          item_cnt = item_cnt.saturating_add(item_li.len());
        }
        if item_cnt == 0 {
          None
        } else {
          Some(ListAction::PushChunk {
            left: false,
            chunk_li: state.chunk_map.values().cloned().collect(),
          })
        }
      } else if is_new_live {
        match change {
          Some(change) => new_list_delta_action(change, state),
          None => None,
        }
      } else {
        None
      };
      if let Some(action) = action {
        self.batch_list_action.insert(version, action);
        self.batch_list_version.insert(version);
      }
    }
    if txn_complete {
      self.txn_list_meta_clear();
    }
    Ok(())
  }

  /// Registers one unpublished rewrite marker as a pending version.
  fn handle_marker_put(
    &mut self,
    version: u64,
    value: Option<&[u8]>,
    live_before: &BTreeSet<u64>,
    new_live_version_set: &BTreeSet<u64>,
  ) -> Result<()> {
    if self.retired_version.contains(&version)
      || live_before.contains(&version)
      || new_live_version_set.contains(&version)
      || self.container_map.contains_key(&version)
    {
      return Ok(());
    }
    let raw = value.ok_or(Error::Corrupt)?;
    let marker = decode_list_rewrite_marker(raw).map_err(|_| Error::Corrupt)?;
    match self.list_status_of(version) {
      Some(ListStatus::Pending) => {
        let current = self
          .list_version_map
          .get(&version)
          .and_then(|state| state.expected);
        if let Some(current) = current
          && current != marker
        {
          return Err(Error::Corrupt);
        }
        if current.is_none() {
          self.list_expected_set(version, Some(marker));
        }
      }
      Some(ListStatus::LiveComplete) | Some(ListStatus::LiveIncomplete) => return Ok(()),
      None => {
        self.ensure_list_state_slot(version)?;
        let state = ListVersionState {
          status: Some(ListStatus::Pending),
          expected: Some(marker),
          ..ListVersionState::default()
        };
        self.list_state_put(version, state);
        self.trim_pending_version();
      }
    }
    Ok(())
  }

  /// Retires one unpublished rewrite version after its marker tombstone.
  fn handle_marker_delete(
    &mut self,
    version: u64,
    live_before: &BTreeSet<u64>,
    new_live_version_set: &BTreeSet<u64>,
  ) -> Result<()> {
    if self.retired_version.contains(&version) {
      return Ok(());
    }
    if live_before.contains(&version)
      || new_live_version_set.contains(&version)
      || self.container_map.contains_key(&version)
    {
      return Ok(());
    }
    self.retire(version);
    Ok(())
  }

  /// Keeps the pending rewrite table within its explicit upper bound.
  fn trim_pending_version(&mut self) {
    loop {
      let pending_li: Vec<u64> = self
        .list_version_map
        .iter()
        .filter(|(_, state)| state.status == Some(ListStatus::Pending))
        .map(|(version, _)| *version)
        .collect();
      if pending_li.len() <= MAX_PENDING_LIST_VERSION_CNT {
        return;
      }
      if let Some(victim) = pending_li.first() {
        self.retire(*victim);
      } else {
        return;
      }
    }
  }

  /// Handles one list directory row of a pending or live list version.
  fn handle_dir_row(
    &mut self,
    version: u64,
    payload: &[u8],
    op: ChangeOp,
    row_set: &DirRowSet<'_>,
  ) -> Result<()> {
    if self.retired_version.contains(&version) {
      return Ok(());
    }
    if self.list_status_of(version) == Some(ListStatus::Pending) {
      match op {
        ChangeOp::Put => self.list_dir_mark(version, payload, true),
        ChangeOp::Delete => self.list_dir_mark(version, payload, false),
      }
      return Ok(());
    }
    let is_new_live = row_set.new_live_version_set.contains(&version);
    let is_txn_new = self.txn_new_list_meta.contains_key(&version);
    let container_kind = self
      .container_map
      .get(&version)
      .map(|container| container.kind);
    match op {
      ChangeOp::Put => match container_kind {
        Some(ValkeyType::List) => {
          if is_new_live || is_txn_new {
            return Ok(());
          }
          match self.list_status_of(version) {
            Some(ListStatus::LiveComplete) => {
              self.batch_list_version.insert(version);
              Ok(())
            }
            _ => Err(Error::Protocol(
              "list directory row arrived without complete list content",
            )),
          }
        }
        Some(_) => Ok(()),
        None => {
          if is_new_live || is_txn_new || row_set.live_before.contains(&version) {
            self.batch_list_version.insert(version);
            Ok(())
          } else {
            Err(Error::Protocol(
              "list directory row arrived without unpublished rewrite marker or complete list content",
            ))
          }
        }
      },
      ChangeOp::Delete => {
        if !row_set.live_write_version_set.contains(&version) && !is_new_live {
          self.retire(version);
          return Ok(());
        }
        if container_kind == Some(ValkeyType::List)
          || is_new_live
          || is_txn_new
          || row_set.live_before.contains(&version)
        {
          self.batch_list_version.insert(version);
          Ok(())
        } else {
          self.retire(version);
          Ok(())
        }
      }
    }
  }

  /// Validates and publishes one newly live list version.
  fn validate_new_live_version(
    &mut self,
    version: u64,
    new_live_meta: &BTreeMap<u64, (u8, i64)>,
  ) -> Result<()> {
    let Some(state) = self.list_version_map.get(&version) else {
      return Err(Error::Protocol(
        "list metadata arrived without complete list content",
      ));
    };
    if !matches!(
      state.status,
      Some(ListStatus::Pending) | Some(ListStatus::LiveComplete) | Some(ListStatus::LiveIncomplete)
    ) {
      return Err(Error::Protocol(
        "list metadata arrived without complete list content",
      ));
    }
    let mut total = 0_usize;
    for item_li in state.chunk_map.values() {
      total = total.checked_add(item_li.len()).ok_or(Error::Corrupt)?;
    }
    let expected = state.expected;
    let chunk_cnt = u64::try_from(state.chunk_map.len()).map_err(|_| Error::Corrupt)?;
    let dir_cnt = u64::try_from(state.dir_set.len()).map_err(|_| Error::Corrupt)?;
    let total_u64 = u64::try_from(total).map_err(|_| Error::Corrupt)?;
    let (encoding, exact_len) = new_live_meta.get(&version).copied().ok_or(Error::Corrupt)?;
    if let Some(expected) = expected
      && (total_u64 != expected.total_item_cnt
        || chunk_cnt != expected.chunk_cnt
        || dir_cnt != expected.dir_cnt)
    {
      return Err(Error::Protocol(
        "incomplete unpublished list rewrite batch for the live metadata",
      ));
    }
    match encoding {
      LIST_ENC_CHUNKED => {
        if exact_len < 0 {
          return Err(Error::Corrupt);
        }
        if exact_len > 0 && i64::try_from(total).map_err(|_| Error::Corrupt)? != exact_len {
          return Err(Error::Protocol(
            "incomplete list chunk batch for the live metadata",
          ));
        }
      }
      LIST_ENC_AUTOID if state.chunk_map.is_empty() => {
        return Err(Error::Protocol(
          "incomplete list chunk batch for the live metadata",
        ));
      }
      _ => {}
    }
    let need_publish = matches!(
      self.list_status_of(version),
      Some(ListStatus::Pending) | Some(ListStatus::LiveIncomplete)
    );
    if need_publish {
      self.list_status_set(version, ListStatus::LiveComplete);
    }
    self.list_pending_reset(version);
    Ok(())
  }

  /// Explicitly isolates Counter rows of pending list versions.
  fn handle_counter_row(
    &mut self,
    version: u64,
    new_live_version_set: &BTreeSet<u64>,
  ) -> Result<()> {
    if self.retired_version.contains(&version) {
      return Ok(());
    }
    if self.list_status_of(version) == Some(ListStatus::Pending)
      || new_live_version_set.contains(&version)
      || self.txn_new_list_meta.contains_key(&version)
    {
      self.batch_list_version.insert(version);
      return Ok(());
    }
    match self
      .container_map
      .get(&version)
      .map(|container| container.kind)
    {
      Some(ValkeyType::List) => {
        if self.list_status_of(version) == Some(ListStatus::LiveComplete) {
          Ok(())
        } else {
          Err(Error::Protocol(
            "list counter row arrived without complete list content",
          ))
        }
      }
      Some(_) => Ok(()),
      None => Err(Error::Protocol(
        "sub-row arrived without its container metadata",
      )),
    }
  }

  /// Ensures one data row has a complete live state before applying it.
  fn prepare_data_state(
    &mut self,
    version: u64,
    new_live_version_set: &BTreeSet<u64>,
  ) -> Result<()> {
    let is_txn_new = self.txn_new_list_meta.contains_key(&version);
    match self.list_status_of(version) {
      Some(ListStatus::LiveComplete) | Some(ListStatus::Pending) => Ok(()),
      Some(ListStatus::LiveIncomplete) => {
        if new_live_version_set.contains(&version) || is_txn_new {
          if !is_txn_new {
            self.list_status_set(version, ListStatus::LiveComplete);
          }
          Ok(())
        } else {
          Err(Error::Protocol(
            "list chunk row arrived without complete list content",
          ))
        }
      }
      None => {
        if new_live_version_set.contains(&version) || is_txn_new {
          self.ensure_list_state_slot(version)?;
          let status = if is_txn_new {
            ListStatus::LiveIncomplete
          } else {
            ListStatus::LiveComplete
          };
          let state = ListVersionState {
            status: Some(status),
            ..ListVersionState::default()
          };
          self.list_state_put(version, state);
          Ok(())
        } else {
          Err(Error::Protocol(
            "list chunk row arrived without complete list content",
          ))
        }
      }
    }
  }

  /// Returns planned list actions that have no sub-row to trigger them here.
  pub(super) fn list_action_eager_li(&self, batch: &LogicalBatch<'_>) -> Vec<u64> {
    let mut subrow_version: BTreeSet<u64> = BTreeSet::new();
    for mutation in batch.mutation_li {
      if mutation.origin.is_replica() {
        continue;
      }
      if let Some(parsed) = self.user_version_key(mutation.key) {
        subrow_version.insert(parsed.version);
      }
    }
    self
      .batch_list_action
      .keys()
      .filter(|version| !subrow_version.contains(version))
      .copied()
      .collect()
  }
}
