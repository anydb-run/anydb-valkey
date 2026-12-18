//! Ordered CDC batch projection with explicit open-transaction slice state.

use std::{
  collections::{BTreeMap, BTreeSet},
  mem::take,
  rc::Rc,
};

use anydb_base::{EngineKind, cpu};
use anydb_engine_spi::{ChangeOp, LogicalBatch, LogicalMutation};
use anydb_valkey_queue::decode_stream_segment_version;
use anydb_valkey_store::{
  JSON_ENC_CHUNKED, JsonLayout, JsonRow, STRING_CHUNK_BYTES, SubTag, ValkeyType, decode_meta,
  json_layout_of, json_row_member_name, json_rows_to_doc,
};

use super::{
  CMD_SELECT, ChunkRowLi, ChunkRowMap, DECIMAL_TEXT_MAX, ExpireMap, ValkeyCdcEncoder,
  emit::segment_anchor,
  journal::Undo,
  list::ListStatus,
  snapshot_seed::{SnapshotJsonSeed, snapshot_json_seed_sync},
  txn::{ChunkBytes, JsonDocCache, PendingRef, PendingRow},
};
use crate::{
  error::{Error, Result},
  projection::{decimal, push_command},
  sink::RespFrameBytes,
};

impl ValkeyCdcEncoder {
  /// Projects one ordered batch.
  ///
  /// Returns `None` when the batch belongs to another engine or contributes no
  /// command after org filtering.
  ///
  /// # Errors
  ///
  /// Rejects a malformed row key, a corrupt metadata frame, a corrupt inline or
  /// chunked container, and a sub-row whose container version was never seen.
  /// Slice completeness follows the shared CDC contract: a batch is complete
  /// when its resolved watermark covers the highest mutation commit timestamp.
  /// A multi-transaction batch whose watermark covers only part of its commit
  /// range is rejected instead of guessing its per-transaction completeness.
  pub fn encode_batch(&mut self, batch: &LogicalBatch<'_>) -> Result<Option<RespFrameBytes>> {
    let mut commit_iter = batch.mutation_li.iter().map(|mutation| mutation.commit_ts);
    let Some(first) = commit_iter.next() else {
      return self.encode_txn_slice(batch, true);
    };
    let mut min_commit = first;
    let mut max_commit = first;
    for commit_ts in commit_iter {
      min_commit = min_commit.min(commit_ts);
      max_commit = max_commit.max(commit_ts);
    }
    let complete = batch.resolved_ts >= max_commit;
    if min_commit != max_commit && batch.resolved_ts >= min_commit && batch.resolved_ts < max_commit
    {
      return Err(Error::Protocol(
        "outbound batch mixes commit timestamps across its watermark",
      ));
    }
    self.encode_txn_slice(batch, complete)
  }

  /// Projects one ordered slice of a possibly multi-slice transaction.
  ///
  /// `txn_complete` is false for every slice before the last slice of the same
  /// `(commit_ts, start_ts)` transaction. The encoder keeps its per-transaction
  /// state across calls, so the caller can stream each slice to the backlog
  /// without buffering the whole transaction.
  ///
  /// # Errors
  ///
  /// Forwards every row projection failure and rejects an incomplete chunked
  /// document or a sub-row whose metadata never arrived by the final slice.
  pub(crate) fn encode_txn_slice(
    &mut self,
    batch: &LogicalBatch<'_>,
    txn_complete: bool,
  ) -> Result<Option<RespFrameBytes>> {
    let outer = self.session_active;
    if !outer {
      self.begin_session();
    }
    let result = self.encode_slice_inner(batch, txn_complete);
    if outer {
      return result;
    }
    match result {
      Ok(frame) => {
        self.commit_session();
        Ok(frame)
      }
      Err(err) => {
        self.rollback_session();
        Err(err)
      }
    }
  }

  /// Projects one slice on top of the persistent open-transaction state.
  fn encode_slice_inner(
    &mut self,
    batch: &LogicalBatch<'_>,
    txn_complete: bool,
  ) -> Result<Option<RespFrameBytes>> {
    cpu::checkpoint()?;
    if batch.engine != EngineKind::Valkey {
      return Ok(None);
    }
    let open_at_entry = self.txn_open;
    let txn_context = !txn_complete || open_at_entry;
    let mut json_version_set: BTreeSet<u64> = BTreeSet::new();
    let mut json_meta_index_set: BTreeSet<usize> = BTreeSet::new();
    if txn_context {
      json_version_set.extend(self.txn_json_map.keys().copied());
      for (idx, mutation) in batch.mutation_li.iter().enumerate() {
        if mutation.origin.is_replica() || mutation.op() != ChangeOp::Put {
          continue;
        }
        let Some(key) = self.user_meta_key(mutation.key) else {
          continue;
        };
        let Some(raw) = mutation.value() else {
          continue;
        };
        let meta = decode_meta(raw)?;
        if meta.kind != ValkeyType::Json || meta.encoding_tag() != JSON_ENC_CHUNKED {
          continue;
        }
        let layout = json_layout_of(&meta).map_err(|_| Error::Corrupt)?;
        let known = self.version_by_key.get(key) == Some(&meta.version);
        self.txn_json_head_insert(
          meta.version,
          PendingRow::from_mutation(mutation),
          meta.exact_len,
          layout,
          known,
        )?;
        json_version_set.insert(meta.version);
        json_meta_index_set.insert(idx);
      }
    }
    // Move already-orphaned chunk rows of a JSON document into its body state.
    if !json_version_set.is_empty() {
      let mut fold_idx = Vec::new();
      for (idx, row) in self.txn_pending_row_li.iter().enumerate() {
        let Some(parsed) = self.user_version_key(&row.key) else {
          continue;
        };
        if parsed.sub_tag == SubTag::Index && json_version_set.contains(&parsed.version) {
          fold_idx.push(idx);
        }
      }
      for idx in fold_idx.into_iter().rev() {
        let row = self.pending_remove(idx);
        let Some(parsed) = self.user_version_key(&row.key) else {
          continue;
        };
        let version = parsed.version;
        let value = match row.op {
          ChangeOp::Put => row.value.as_ref().map(Rc::clone),
          ChangeOp::Delete => None,
        };
        self.txn_json_row_push(version, parsed.payload.to_vec(), value)?;
      }
    }
    if txn_context {
      for mutation in batch.mutation_li {
        if mutation.origin.is_replica() {
          continue;
        }
        let Some(parsed) = self.user_version_key(mutation.key) else {
          continue;
        };
        if parsed.sub_tag != SubTag::Index || !json_version_set.contains(&parsed.version) {
          continue;
        }
        let value = match mutation.op() {
          ChangeOp::Put => Some(Rc::<[u8]>::from(mutation.value().ok_or(Error::Corrupt)?)),
          ChangeOp::Delete => None,
        };
        self.txn_json_row_push(parsed.version, parsed.payload.to_vec(), value)?;
      }
    }
    let mut json_body_extra: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
    let mut json_meta_row_li: Vec<PendingRow> = Vec::new();
    if txn_context && txn_complete && open_at_entry {
      let state_li: Vec<(u64, super::txn::TxnJsonState)> = self
        .txn_json_map
        .iter()
        .map(|(version, state)| (*version, state.clone()))
        .collect();
      for (version, state) in state_li {
        json_meta_row_li.extend(state.head.meta_li.iter().cloned());
        let layout = state.head.layout.ok_or(Error::Corrupt)?;
        let row_li: ChunkRowLi<'_> = state
          .row_li
          .iter()
          .map(|(payload, value)| (payload.as_slice(), value.as_deref()))
          .collect();
        let Some(body) = self.assemble_json_body(
          version,
          layout,
          state.head.exact_len,
          state.head.known,
          &row_li,
        )?
        else {
          continue;
        };
        if body.len() > super::MAX_TXN_JSON_BYTE_CNT {
          return Err(Error::Protocol(
            "chunked JSON document exceeds the outbound bound",
          ));
        }
        json_body_extra.insert(version, body);
      }
    }
    let mut meta_version_set: BTreeSet<u64> = BTreeSet::new();
    for row in &json_meta_row_li {
      if let Some(raw) = row.value.as_deref()
        && let Ok(meta) = decode_meta(raw)
      {
        meta_version_set.insert(meta.version);
      }
    }
    let mut marker_set: BTreeSet<u64> = BTreeSet::new();
    let mut normal_li: Vec<LogicalMutation<'_>> = Vec::new();
    for (idx, mutation) in batch.mutation_li.iter().enumerate() {
      if json_meta_index_set.contains(&idx) {
        continue;
      }
      if txn_context
        && let Some(parsed) = self.user_version_key(mutation.key)
        && parsed.sub_tag == SubTag::Index
        && json_version_set.contains(&parsed.version)
      {
        continue;
      }
      normal_li.push(*mutation);
      if mutation.origin.is_replica() {
        continue;
      }
      if self.user_meta_key(mutation.key).is_some() {
        if mutation.op() == ChangeOp::Put
          && let Some(raw) = mutation.value()
          && let Ok(meta) = decode_meta(raw)
        {
          meta_version_set.insert(meta.version);
        }
      } else if let Some(parsed) = self.user_version_key(mutation.key)
        && parsed.sub_tag == SubTag::ListRewrite
      {
        marker_set.insert(parsed.version);
      }
    }
    let mut flush_pending: Vec<PendingRef> = Vec::new();
    let mut selected_idx: Vec<usize> = Vec::new();
    if txn_complete {
      selected_idx.extend(0..self.txn_pending_row_li.len());
    } else {
      for (idx, row) in self.txn_pending_row_li.iter().enumerate() {
        let Some(parsed) = self.user_version_key(&row.key) else {
          continue;
        };
        if self.version_known(parsed.version, &meta_version_set, &marker_set) {
          selected_idx.push(idx);
        }
      }
    }
    for idx in selected_idx.into_iter().rev() {
      flush_pending.push(self.pending_remove(idx));
    }
    flush_pending.reverse();
    let kept_li: Vec<LogicalMutation<'_>> = if txn_complete {
      normal_li
    } else {
      let mut kept = Vec::with_capacity(normal_li.len());
      for mutation in normal_li {
        if mutation.origin.is_replica() {
          kept.push(mutation);
          continue;
        }
        let Some(parsed) = self.user_version_key(mutation.key) else {
          kept.push(mutation);
          continue;
        };
        if self.version_known(parsed.version, &meta_version_set, &marker_set)
          || parsed.sub_tag == SubTag::ListRewrite
        {
          kept.push(mutation);
          continue;
        }
        self.pending_push(Rc::new(PendingRow::from_mutation(&mutation)))?;
      }
      kept
    };
    let mut effective_li: Vec<LogicalMutation<'_>> =
      Vec::with_capacity(json_meta_row_li.len() + flush_pending.len() + kept_li.len());
    for row in &json_meta_row_li {
      effective_li.push(row.as_mutation());
    }
    for row in &flush_pending {
      effective_li.push(row.as_mutation());
    }
    effective_li.extend(kept_li);
    let effective = LogicalBatch {
      engine: batch.engine,
      resolved_ts: batch.resolved_ts,
      mutation_li: &effective_li,
    };
    let watermark = if txn_complete {
      self.batch_watermark(&effective)
    } else {
      self.processed_ts.max(batch.resolved_ts.get())
    };
    self.prior_version.clear();
    self.pending_segment_drop.clear();
    self.batch_list_version.clear();
    self.batch_list_action.clear();
    self.hydrate_json_snapshot_seed(&effective, watermark)?;
    let mut json_body = self.collect_json_body(&effective, &json_version_set)?;
    for (version, body) in json_body_extra {
      json_body.insert(version, body);
    }
    self.hydrate_snapshot_seed(&effective, watermark)?;
    let live_before = self.live_list_version_set(&effective);
    self.collect_container(&effective)?;
    self.collect_list_chunk(&effective, &live_before, txn_complete)?;
    let mut frame_li: Vec<Vec<u8>> = Vec::new();
    let mut expire_map: ExpireMap = BTreeMap::new();
    let mut mutation_cnt = 0_usize;
    for mutation in effective.mutation_li {
      cpu::checkpoint()?;
      if self.user_meta_key(mutation.key).is_some() {
        mutation_cnt += self.project(
          mutation,
          &json_body,
          &mut frame_li,
          &mut expire_map,
          txn_context,
        )?;
      }
    }
    let eager_li = self.list_action_eager_li(&effective);
    for version in eager_li {
      mutation_cnt += self.emit_list_action(version, &mut frame_li)?;
    }
    for mutation in effective.mutation_li {
      cpu::checkpoint()?;
      if self.user_meta_key(mutation.key).is_none() {
        mutation_cnt += self.project(
          mutation,
          &json_body,
          &mut frame_li,
          &mut expire_map,
          txn_context,
        )?;
      }
    }
    let drop_li = take(&mut self.pending_segment_drop);
    for (main_version, anchor) in drop_li {
      self.drop_segment(main_version, anchor);
    }
    if txn_complete {
      if open_at_entry {
        let old_expire_byte_cnt = self.txn_expire_byte_cnt;
        let old_expire = take(&mut self.txn_expire_map);
        self.txn_expire_byte_cnt = 0;
        let flush_result = self
          .flush_expire(&old_expire, &mut frame_li, false)
          .and_then(|cnt| {
            mutation_cnt += cnt;
            self
              .flush_expire(&expire_map, &mut frame_li, false)
              .map(|cur| {
                mutation_cnt += cur;
              })
          });
        self.log_undo(Undo::TxnExpireRestore(old_expire, old_expire_byte_cnt));
        flush_result?;
        let cleared = take(&mut self.txn_json_map);
        let old_json_byte_cnt = self.txn_json_byte_cnt;
        self.txn_json_byte_cnt = 0;
        if !cleared.is_empty() || old_json_byte_cnt != 0 {
          self.log_undo(Undo::TxnJsonRestore(cleared, old_json_byte_cnt));
        }
        if !self.txn_pending_row_li.is_empty() {
          return Err(Error::Protocol(
            "outbound sub-row still lacks container metadata",
          ));
        }
        self.txn_open = false;
      } else {
        mutation_cnt += self.flush_expire(&expire_map, &mut frame_li, false)?;
      }
      self.txn_flushed_expire_clear();
    } else {
      let mut immediate_map: ExpireMap = BTreeMap::new();
      let mut deferred_map: ExpireMap = BTreeMap::new();
      for (key, op) in expire_map {
        if op.body_projected {
          immediate_map.insert(key, op);
        } else {
          deferred_map.insert(key, op);
        }
      }
      mutation_cnt += self.flush_expire(&immediate_map, &mut frame_li, true)?;
      self.txn_expire_append(deferred_map)?;
      self.txn_open = true;
    }
    self.processed_ts = self.processed_ts.max(watermark);
    if frame_li.is_empty() {
      return Ok(None);
    }
    let mut next_selected = self.selected;
    let mut select_li = Vec::new();
    if !next_selected {
      let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
      let db_text = decimal(self.cfg.db_id.get(), &mut decimal_buf);
      push_command(&mut select_li, &[CMD_SELECT, db_text], self.cfg.version)?;
      next_selected = true;
    }
    let byte_cnt = select_li.iter().chain(frame_li.iter()).map(Vec::len).sum();
    let mut bytes = Vec::with_capacity(byte_cnt);
    for frame in select_li.into_iter().chain(frame_li) {
      cpu::checkpoint()?;
      bytes.extend_from_slice(&frame);
    }
    let offset = self
      .offset
      .checked_add(bytes.len() as u64)
      .ok_or(Error::OffsetOverflow)?;
    self.offset = offset;
    self.selected = next_selected;
    Ok(Some(RespFrameBytes {
      bytes,
      mutation_cnt,
    }))
  }

  /// Whether a sub-row version can be resolved by metadata seen so far.
  fn version_known(
    &self,
    version: u64,
    meta_version_set: &BTreeSet<u64>,
    marker_set: &BTreeSet<u64>,
  ) -> bool {
    self.container_map.contains_key(&version)
      || self.retired_version.contains(&version)
      || meta_version_set.contains(&version)
      || self.txn_new_list_meta.contains_key(&version)
      || self
        .list_status_of(version)
        .is_some_and(|status| status == ListStatus::Pending)
      || marker_set.contains(&version)
  }

  /// Learns every metadata row of the batch before sub-rows are projected.
  ///
  /// Replica-origin rows are skipped here as well as in [`Self::project`], so a
  /// tagged inbound write can neither reach the wire nor teach the projector a
  /// container that a later local sub-row could resolve through.
  fn collect_container(&mut self, batch: &LogicalBatch<'_>) -> Result<()> {
    for mutation in batch.mutation_li {
      cpu::checkpoint()?;
      if mutation.op() != ChangeOp::Put || mutation.origin.is_replica() {
        continue;
      }
      let Some(key) = self.user_meta_key(mutation.key) else {
        continue;
      };
      let Some(raw) = mutation.value() else {
        continue;
      };
      let meta = decode_meta(raw)?;
      // Record the version this key carried before this metadata row overwrites
      // it, including a change introduced earlier in the same batch.
      if let Some(prior) = self.version_by_key.get(key).copied() {
        self.prior_insert(key.to_vec(), meta.version, prior);
      }
      self.remember(key, meta.version, meta.kind);
    }
    for mutation in batch.mutation_li {
      cpu::checkpoint()?;
      if mutation.origin.is_replica() {
        continue;
      }
      let Some(row) = self.user_version_key(mutation.key) else {
        continue;
      };
      if row.sub_tag != SubTag::Group {
        continue;
      }
      let Some(anchor) = segment_anchor(row.payload) else {
        continue;
      };
      let raw = match mutation.op() {
        ChangeOp::Put => mutation.value(),
        ChangeOp::Delete => mutation.old_value,
      };
      let Some(raw) = raw else {
        continue;
      };
      let Some(segment_version) = decode_stream_segment_version(raw) else {
        continue;
      };
      self.learn_segment(row.version, anchor, segment_version);
    }
    Ok(())
  }

  /// Hydrates JSON row baselines captured by the snapshot that precedes this
  /// stream, before the first incremental edit of the same version arrives.
  fn hydrate_json_snapshot_seed(&mut self, batch: &LogicalBatch<'_>, watermark: u64) -> Result<()> {
    let batch_meta = self.batch_meta_map(batch);
    let mut seed_li = Vec::new();
    snapshot_json_seed_sync(
      &self.cfg,
      &mut self.json_seed_consumer,
      watermark,
      &mut seed_li,
    );
    for seed in seed_li {
      self.hydrate_one_json_seed(&seed, &batch_meta)?;
    }
    Ok(())
  }

  /// Registers one JSON snapshot baseline when its version is still current.
  fn hydrate_one_json_seed(
    &mut self,
    seed: &SnapshotJsonSeed,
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
        && container.kind != ValkeyType::Json
      {
        return Ok(());
      }
    }
    if let Some(container) = self.container_map.get(&seed.version) {
      if container.key != seed.key || container.kind != ValkeyType::Json {
        return Ok(());
      }
    } else {
      self.remember(&seed.key, seed.version, ValkeyType::Json);
    }
    if self.json_doc_map.contains_key(&seed.version) {
      return Ok(());
    }
    let row_map: BTreeMap<Vec<u8>, ChunkBytes> = seed
      .row_map
      .iter()
      .map(|(payload, raw)| (payload.clone(), ChunkBytes::from(raw.as_slice())))
      .collect();
    self.json_cache_put(seed.version, JsonDocCache::new(seed.layout, row_map));
    Ok(())
  }

  /// Rebuilds one complete JSON document from its external rows.
  ///
  /// A complete row set under a fresh or existing version is assembled into a
  /// standalone JSONB document. A partial object update under a live version
  /// is applied to the cached row baseline and also yields the full document,
  /// so the emitted `JSON.SET` always carries the complete JSON value.
  fn assemble_json_body(
    &mut self,
    version: u64,
    layout: JsonLayout,
    exact_len: i64,
    known: bool,
    row_li: &ChunkRowLi<'_>,
  ) -> Result<Option<Vec<u8>>> {
    let len = usize::try_from(exact_len).map_err(|_| Error::Corrupt)?;
    if len > super::MAX_TXN_JSON_BYTE_CNT {
      return Err(Error::Protocol(
        "chunked JSON document exceeds the outbound bound",
      ));
    }
    if row_li.is_empty() {
      if known {
        return Ok(None);
      }
      return Err(Error::Corrupt);
    }
    let expected_cnt = match layout {
      JsonLayout::Object { member_cnt } => {
        let cnt = usize::try_from(member_cnt).map_err(|_| Error::Corrupt)?;
        if cnt > super::MAX_TXN_JSON_MEMBER_CNT {
          return Err(Error::Protocol("JSON member count exceeded its bound"));
        }
        cnt
      }
      JsonLayout::Blob => {
        if len == 0 {
          return Err(Error::Corrupt);
        }
        len.div_ceil(STRING_CHUNK_BYTES)
      }
    };
    let mut put_li: Vec<JsonRow<'_>> = Vec::with_capacity(row_li.len());
    let mut has_delete = false;
    for (payload, value) in row_li {
      match value {
        Some(value) => put_li.push((*payload, *value)),
        None => has_delete = true,
      }
    }
    if !has_delete && put_li.len() == expected_cnt {
      let value_byte: usize = put_li
        .iter()
        .fold(0_usize, |acc, (_, value)| acc.saturating_add(value.len()));
      if value_byte > super::MAX_TXN_JSON_BYTE_CNT {
        return Err(Error::Protocol(
          "chunked JSON document exceeds the outbound bound",
        ));
      }
      let doc = json_rows_to_doc(layout, exact_len, &put_li).map_err(|_| Error::Corrupt)?;
      if let JsonLayout::Object { .. } = layout {
        let mut row_map = BTreeMap::new();
        for (payload, value) in put_li {
          row_map.insert(payload.to_vec(), ChunkBytes::from(value));
        }
        self.json_cache_put(version, JsonDocCache::new(layout, row_map));
      }
      return Ok(Some(doc.as_bytes().to_vec()));
    }
    if !known {
      return Err(Error::Corrupt);
    }
    let JsonLayout::Object { member_cnt } = layout else {
      return Err(Error::Corrupt);
    };
    let expected_cnt = usize::try_from(member_cnt).map_err(|_| Error::Corrupt)?;
    let Some(cache) = self.json_doc_map.get(&version) else {
      return Err(Error::Protocol(
        "JSON document rows are unavailable for incremental update",
      ));
    };
    let mut row_map = cache.row_map.clone();
    for (payload, value) in row_li {
      if json_row_member_name(payload).is_none() {
        return Err(Error::Corrupt);
      }
      match value {
        Some(value) => {
          row_map.insert((*payload).to_vec(), ChunkBytes::from(*value));
        }
        None => {
          row_map.remove(*payload);
        }
      }
    }
    if row_map.len() != expected_cnt {
      return Err(Error::Corrupt);
    }
    let row_ref_li: Vec<JsonRow<'_>> = row_map
      .iter()
      .map(|(payload, value)| (payload.as_slice(), &value[..]))
      .collect();
    let doc = json_rows_to_doc(layout, exact_len, &row_ref_li).map_err(|_| Error::Corrupt)?;
    self.json_cache_put(version, JsonDocCache::new(layout, row_map));
    Ok(Some(doc.as_bytes().to_vec()))
  }

  /// Aggregates the external rows of every chunked JSON document in one pass.
  ///
  /// The whole batch is scanned once: JSON rows are bucketed by version and a
  /// chunked JSON metadata row only consumes the bucket of its own version.
  /// A bucket that is empty or whose row set cannot rebuild the declared
  /// document is corrupt unless the version is already live in this stream and
  /// carries only a metadata update.
  fn collect_json_body(
    &mut self,
    batch: &LogicalBatch<'_>,
    skip_version_set: &BTreeSet<u64>,
  ) -> Result<BTreeMap<u64, Vec<u8>>> {
    let mut sub_map: ChunkRowMap<'_> = BTreeMap::new();
    let mut meta_map: BTreeMap<u64, (JsonLayout, i64, bool)> = BTreeMap::new();
    for mutation in batch.mutation_li {
      if mutation.origin.is_replica() {
        continue;
      }
      if let Some(key) = self.user_meta_key(mutation.key) {
        if mutation.op() != ChangeOp::Put {
          continue;
        }
        let Some(raw) = mutation.value() else {
          continue;
        };
        let meta = decode_meta(raw)?;
        if meta.kind != ValkeyType::Json || meta.encoding_tag() != JSON_ENC_CHUNKED {
          continue;
        }
        if skip_version_set.contains(&meta.version) {
          continue;
        }
        let layout = json_layout_of(&meta).map_err(|_| Error::Corrupt)?;
        let known = self.version_by_key.get(key) == Some(&meta.version);
        meta_map.insert(meta.version, (layout, meta.exact_len, known));
        continue;
      }
      if let Some(parsed) = self.user_version_key(mutation.key) {
        if parsed.sub_tag != SubTag::Index || skip_version_set.contains(&parsed.version) {
          continue;
        }
        let value = match mutation.op() {
          ChangeOp::Put => Some(mutation.value().ok_or(Error::Corrupt)?),
          ChangeOp::Delete => None,
        };
        sub_map
          .entry(parsed.version)
          .or_default()
          .push((parsed.payload, value));
      }
    }
    let mut body_map = BTreeMap::new();
    if meta_map.len() > super::MAX_TXN_JSON_DOC_CNT {
      return Err(Error::Protocol(
        "open chunked JSON document count exceeded its bound",
      ));
    }
    let mut total_byte_cnt = 0_usize;
    for (version, (layout, ..)) in &meta_map {
      let Some(row_li) = sub_map.get(version) else {
        continue;
      };
      if row_li.is_empty() {
        continue;
      }
      let row_max = match layout {
        JsonLayout::Object { .. } => super::MAX_TXN_JSON_MEMBER_CNT,
        JsonLayout::Blob => super::MAX_TXN_JSON_CHUNK_CNT,
      };
      if row_li.len() > row_max {
        return Err(Error::Protocol("JSON row count exceeded its bound"));
      }
      let row_byte: usize = row_li.iter().fold(0_usize, |acc, (payload, value)| {
        acc
          .saturating_add(payload.len())
          .saturating_add(value.map_or(0, <[u8]>::len))
      });
      if row_byte > super::MAX_TXN_JSON_BYTE_CNT {
        return Err(Error::Protocol(
          "chunked JSON document exceeds the outbound bound",
        ));
      }
      total_byte_cnt = total_byte_cnt.saturating_add(row_byte);
      if total_byte_cnt > super::MAX_TXN_JSON_BYTE_CNT {
        return Err(Error::Protocol(
          "chunked JSON documents exceed the outbound bound",
        ));
      }
    }
    for (version, (layout, exact_len, known)) in meta_map {
      let row_li = sub_map.remove(&version).unwrap_or_default();
      if row_li.is_empty() {
        if known {
          continue;
        }
        return Err(Error::Corrupt);
      }
      let Some(body) = self.assemble_json_body(version, layout, exact_len, known, &row_li)? else {
        continue;
      };
      if body.len() > super::MAX_TXN_JSON_BYTE_CNT {
        return Err(Error::Protocol(
          "chunked JSON document exceeds the outbound bound",
        ));
      }
      body_map.insert(version, body);
    }
    Ok(body_map)
  }
}
