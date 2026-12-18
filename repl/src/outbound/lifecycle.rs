//! Metadata projection and container lifecycle of the outbound CDC encoder.

use std::collections::{BTreeMap, BTreeSet};

use anydb_base::OrgId;
use anydb_engine_spi::{ChangeOp, LogicalBatch, LogicalMutation};
use anydb_valkey_queue::{StreamId as QueueStreamId, stream_trim_floor};
use anydb_valkey_store::{
  JSON_ENC_CHUNKED, JSON_ENC_INLINE, PhysDb, PhysicalVersionKey, STRING_ENC_INT64, ValkeyType,
  decode_meta, parse_meta_key, parse_version_key,
};

use super::{
  ValkeyCdcEncoder,
  emit::carries_inline_body,
  schema::{
    CMD_DEL, CMD_PERSIST, CMD_PEXPIREAT, CMD_XTRIM, Container, ExpireMap, ExpireOp,
    MAX_RETIRED_VERSION_CNT, MINID_TOKEN, STRING_CHUNKED_ENCODING, STRING_INLINE_ENCODING,
  },
};
use crate::{
  error::{Error, Result},
  projection::{DECIMAL_TEXT_MAX, STREAM_ID_TEXT_MAX, decimal, push_command, stream_id_text},
};

impl ValkeyCdcEncoder {
  /// Projects one mutation and returns its command count.
  pub(super) fn project(
    &mut self,
    mutation: &LogicalMutation<'_>,
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
    expire_map: &mut ExpireMap,
    track_expire: bool,
  ) -> Result<usize> {
    if mutation.origin.is_replica() {
      return Ok(0);
    }
    if self.user_meta_key(mutation.key).is_some() {
      return self.project_meta(mutation, json_body, frame_li, expire_map, track_expire);
    }
    if self.user_version_key(mutation.key).is_some() {
      return self.project_version(mutation, json_body, frame_li);
    }
    Ok(0)
  }

  /// Projects one metadata row.
  fn project_meta(
    &mut self,
    mutation: &LogicalMutation<'_>,
    json_body: &BTreeMap<u64, Vec<u8>>,
    frame_li: &mut Vec<Vec<u8>>,
    expire_map: &mut ExpireMap,
    track_expire: bool,
  ) -> Result<usize> {
    let key = self
      .user_meta_key(mutation.key)
      .ok_or(Error::Protocol("truncated valkey metadata key"))?;
    if mutation.op() == ChangeOp::Delete {
      let deleted_version = match mutation.old_value {
        Some(raw) => Some(decode_meta(raw)?.version),
        None => None,
      };
      // Suppress only a proven stale delete. A key whose live version was never
      // learned still needs the `DEL`: the replica may hold a historical copy.
      if let Some(version) = deleted_version
        && let Some(live) = self.version_by_key.get(key)
        && *live != version
      {
        return Ok(0);
      }
      let mut cnt = 0_usize;
      if let Some(old) = self.take_pending_expire(key, expire_map) {
        self.flush_expire_entry(key, &old, frame_li, track_expire)?;
        cnt += 1;
      }
      push_command(frame_li, &[CMD_DEL, key], self.cfg.version)?;
      self.forget(key);
      self.txn_flushed_expire_unmark(key);
      return Ok(cnt + 1);
    }
    let Some(raw) = mutation.value() else {
      return Ok(0);
    };
    let meta = decode_meta(raw)?;
    // An unknown string or JSON encoding cannot be projected; failing here is
    // safer than silently dropping the value from the replica.
    match meta.kind {
      ValkeyType::String
        if !matches!(
          meta.encoding_tag(),
          STRING_INLINE_ENCODING | STRING_ENC_INT64 | STRING_CHUNKED_ENCODING
        ) =>
      {
        return Err(Error::Corrupt);
      }
      ValkeyType::Json if !matches!(meta.encoding_tag(), JSON_ENC_INLINE | JSON_ENC_CHUNKED) => {
        return Err(Error::Corrupt);
      }
      _ => {}
    }
    let old_meta = mutation.old_value.map(decode_meta).transpose()?;
    let new_floor = if meta.kind == ValkeyType::Stream {
      stream_trim_floor(&meta.ext_header)
    } else {
      None
    };
    let prior = self
      .prior_version
      .get(&(key.to_vec(), meta.version))
      .copied();
    // A version change is proven either by the previous value carried on the
    // mutation or by the version the stream already learned for this key. An
    // inline body is also an explicit overwrite. Without one of those proofs a
    // TTL-only metadata update must never delete the live container.
    let version_changed = old_meta
      .as_ref()
      .is_some_and(|old| old.version != meta.version)
      || prior.is_some_and(|prior| prior != meta.version);
    // A chunked JSON body assembled in this batch is materialized through the
    // metadata row even though the row itself carries no inline bytes.
    let has_body = carries_inline_body(&meta) || json_body.contains_key(&meta.version);
    let rebuild = version_changed || has_body;
    // A metadata row always establishes the live version of its key. When one
    // batch deletes a key and recreates it at a new version, the earlier
    // `forget` retired the version learned by `collect_container`; restoring it
    // here keeps the following sub-rows of the new version projectable instead
    // of dropping them as stale.
    self.retired_remove(meta.version);
    self.remember(key, meta.version, meta.kind);
    let mut cnt = 0_usize;
    let superseded = match self.take_pending_expire(key, expire_map) {
      Some(old) => {
        self.flush_expire_entry(key, &old, frame_li, track_expire)?;
        cnt += 1;
        true
      }
      None => false,
    };
    if rebuild {
      push_command(frame_li, &[CMD_DEL, key], self.cfg.version)?;
      cnt += 1;
      cnt += self.project_inline(key, &meta, json_body, frame_li)?;
    }
    if let Some(floor) = new_floor {
      let previous = match self.stream_floor.get(key).copied() {
        Some(previous) => previous,
        None => QueueStreamId::ZERO,
      };
      if floor > previous {
        let mut id_buf = [0_u8; STREAM_ID_TEXT_MAX];
        let payload = floor.encode();
        let id_text = stream_id_text(&payload, &mut id_buf)?;
        push_command(
          frame_li,
          &[CMD_XTRIM, key, MINID_TOKEN, id_text],
          self.cfg.version,
        )?;
        cnt += 1;
      }
      self.stream_floor_set(key, floor);
    } else if meta.kind != ValkeyType::Stream {
      self.stream_floor_remove(key);
    }
    let old_expire = old_meta.as_ref().map_or(0, |old| old.expire_at_ms);
    // A cleared deadline must still emit PERSIST when an earlier slice already
    // flushed a nonzero deadline for this key to the wire.
    if meta.expire_at_ms > 0
      || old_expire > 0
      || superseded
      || self.txn_flushed_expire.contains(key)
    {
      expire_map.insert(
        key.to_vec(),
        ExpireOp {
          expire_at_ms: meta.expire_at_ms,
          body_projected: !superseded
            && (carries_inline_body(&meta) || json_body.contains_key(&meta.version)),
        },
      );
    }
    Ok(cnt)
  }

  /// Removes the pending deferred deadline of one key from slice or txn staging.
  fn take_pending_expire(&mut self, key: &[u8], expire_map: &mut ExpireMap) -> Option<ExpireOp> {
    if let Some(op) = expire_map.remove(key) {
      return Some(op);
    }
    self.txn_expire_remove(key)
  }

  /// Remembers the live version of one user key and retires its predecessor.
  pub(super) fn remember(&mut self, key: &[u8], version: u64, kind: ValkeyType) {
    if let Some(previous) = self.version_key_set(key, version)
      && previous != version
    {
      self.stream_floor_remove(key);
      self.retire_main(previous);
    }
    if kind != ValkeyType::Stream {
      self.stream_floor_remove(key);
    }
    self.container_set(
      version,
      Container {
        key: key.to_vec(),
        kind,
      },
    );
  }

  /// Forgets one user key after its metadata row disappeared.
  fn forget(&mut self, key: &[u8]) {
    self.stream_floor_remove(key);
    if let Some(previous) = self.version_key_remove(key) {
      self.retire_main(previous);
    }
  }

  /// Learns one stream entry segment and maps its version to the stream key.
  pub(super) fn learn_segment(&mut self, main_version: u64, anchor: [u8; 16], version: u64) {
    let Some(container) = self.container_map.get(&main_version).cloned() else {
      return;
    };
    if container.kind != ValkeyType::Stream {
      return;
    }
    let previous = self.segment_set((main_version, anchor), version);
    if let Some(previous) = previous {
      if previous != version {
        self.container_remove(previous);
        self.retire(previous);
        let mut version_li = self.segment_version_of(main_version);
        match version_li.iter_mut().find(|current| **current == previous) {
          Some(slot) => *slot = version,
          None => version_li.push(version),
        }
        self.segment_li_set(main_version, Some(version_li));
      }
    } else {
      let mut version_li = self.segment_version_of(main_version);
      version_li.push(version);
      self.segment_li_set(main_version, Some(version_li));
    }
    self.retired_remove(version);
    self.container_set(version, container);
  }

  /// Copies the segment version list of one main stream version.
  fn segment_version_of(&self, main_version: u64) -> Vec<u64> {
    let mut version_li = Vec::new();
    if let Some(existing) = self.segment_version_li.get(&main_version) {
      version_li.extend_from_slice(existing);
    }
    version_li
  }

  /// Drops one retired segment after its descriptor row disappeared.
  pub(super) fn drop_segment(&mut self, main_version: u64, anchor: [u8; 16]) {
    let Some(version) = self.segment_remove((main_version, anchor)) else {
      return;
    };
    if let Some(mut version_li) = self.segment_version_li.get(&main_version).cloned() {
      version_li.retain(|current| *current != version);
      self.segment_li_set(main_version, Some(version_li));
    }
    self.container_remove(version);
    self.retire(version);
  }

  /// Retires one main stream version together with every segment it owns.
  fn retire_main(&mut self, version: u64) {
    self.container_remove(version);
    let segment_key_li: Vec<(u64, [u8; 16])> = self
      .segment_map
      .keys()
      .filter(|(main, _)| *main == version)
      .copied()
      .collect();
    for key in segment_key_li {
      self.segment_remove(key);
    }
    if let Some(version_li) = self.segment_version_li.get(&version).cloned() {
      self.segment_li_set(version, None);
      for segment_version in version_li {
        self.container_remove(segment_version);
        self.retire(segment_version);
      }
    }
    self.retire(version);
  }

  /// Retires one version while keeping the retired set bounded.
  pub(super) fn retire(&mut self, version: u64) {
    self.json_cache_remove(version);
    self.list_state_remove(version);
    self.batch_list_action.remove(&version);
    self.retired_insert(version);
    while self.retired_version.len() > MAX_RETIRED_VERSION_CNT {
      self.retired_pop_first();
    }
  }

  /// Metadata version observed for each key touched by one batch.
  pub(super) fn batch_meta_map(&self, batch: &LogicalBatch<'_>) -> BTreeMap<Vec<u8>, Option<u64>> {
    let mut out = BTreeMap::new();
    for mutation in batch.mutation_li {
      if mutation.origin.is_replica() {
        continue;
      }
      let Some(key) = self.user_meta_key(mutation.key) else {
        continue;
      };
      match mutation.op() {
        ChangeOp::Delete => {
          out.insert(key.to_vec(), None);
        }
        ChangeOp::Put => {
          let Some(raw) = mutation.value() else {
            continue;
          };
          if let Ok(meta) = decode_meta(raw) {
            out.insert(key.to_vec(), Some(meta.version));
          }
        }
      }
    }
    out
  }

  /// Highest commit timestamp represented by one projected batch.
  pub(super) fn batch_watermark(&self, batch: &LogicalBatch<'_>) -> u64 {
    let mut watermark = self.processed_ts.max(batch.resolved_ts.get());
    for mutation in batch.mutation_li {
      watermark = watermark.max(mutation.commit_ts.get());
    }
    watermark
  }

  /// Snapshots which list versions were already live before this batch.
  pub(super) fn live_list_version_set(&self, batch: &LogicalBatch<'_>) -> BTreeSet<u64> {
    let mut live = BTreeSet::new();
    for mutation in batch.mutation_li {
      if mutation.origin.is_replica() {
        continue;
      }
      if let Some(parsed) = self.user_version_key(mutation.key) {
        if self.container_map.contains_key(&parsed.version) {
          live.insert(parsed.version);
        }
        continue;
      }
      if self.user_meta_key(mutation.key).is_some()
        && let Some(raw) = mutation.value()
        && let Ok(meta) = decode_meta(raw)
        && self.container_map.contains_key(&meta.version)
      {
        live.insert(meta.version);
      }
    }
    live
  }

  /// Records the deadline emitted on the wire for one key of the open transaction.
  fn record_flushed_expire(&mut self, key: &[u8], expire_at_ms: u64) -> Result<()> {
    if expire_at_ms > 0 {
      self.txn_flushed_expire_mark(key)
    } else {
      self.txn_flushed_expire_unmark(key);
      Ok(())
    }
  }

  /// Emits one deferred key deadline command.
  fn flush_expire_entry(
    &mut self,
    key: &[u8],
    op: &ExpireOp,
    frame_li: &mut Vec<Vec<u8>>,
    track_expire: bool,
  ) -> Result<()> {
    let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
    if op.expire_at_ms > 0 {
      let expire_text = decimal(op.expire_at_ms, &mut decimal_buf);
      push_command(
        frame_li,
        &[CMD_PEXPIREAT, key, expire_text],
        self.cfg.version,
      )?;
    } else {
      push_command(frame_li, &[CMD_PERSIST, key], self.cfg.version)?;
    }
    if track_expire {
      self.record_flushed_expire(key, op.expire_at_ms)
    } else {
      Ok(())
    }
  }

  /// Emits deferred key deadline commands in user-key order.
  pub(super) fn flush_expire(
    &mut self,
    expire_map: &ExpireMap,
    frame_li: &mut Vec<Vec<u8>>,
    track_expire: bool,
  ) -> Result<usize> {
    for (key, op) in expire_map {
      self.flush_expire_entry(key, op, frame_li, track_expire)?;
    }
    Ok(expire_map.len())
  }

  /// User key of one in-scope metadata row.
  pub(super) fn user_meta_key<'a>(&self, key: &'a [u8]) -> Option<&'a [u8]> {
    let parsed = parse_meta_key(key)?;
    self
      .in_scope(parsed.org_id, parsed.phys_db)
      .then_some(parsed.key)
  }

  /// One decoded in-scope versioned sub-row.
  pub(super) fn user_version_key<'a>(&self, key: &'a [u8]) -> Option<PhysicalVersionKey<'a>> {
    let parsed = parse_version_key(key)?;
    self
      .in_scope(parsed.org_id, parsed.phys_db)
      .then_some(parsed)
  }

  /// Whether one decoded row belongs to the exported org and database.
  pub(super) fn in_scope(&self, org_id: OrgId, phys_db: PhysDb) -> bool {
    org_id == self.cfg.org_id && phys_db == self.cfg.phys_db
  }
}
