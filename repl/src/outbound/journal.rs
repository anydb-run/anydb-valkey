//! Undo journal of the outbound CDC encoder.
//!
//! The encoder records every persistent state mutation of a batch session on a
//! compact undo journal. A failed commit group rolls the projector back to the
//! exact state of the last durable group without deep-cloning the whole encoder.

use std::{
  collections::{BTreeMap, BTreeSet, btree_map::Entry},
  mem::{size_of, take},
  rc::Rc,
};

use anydb_valkey_queue::{ListRewriteMarker, StreamId as QueueStreamId};
use anydb_valkey_store::JsonLayout;

use super::{
  Container, ExpireMap, ExpireOp, ListMeta, ValkeyCdcEncoder,
  list::{ChunkItem, ListStatus, ListVersionState},
  txn::{ChunkBytes, PendingRef, TxnJsonHead, TxnJsonState},
};
use crate::error::{Error, Result};

/// One reversible state mutation of the CDC encoder.
#[derive(Debug, Clone)]
pub(super) enum Undo {
  /// Container entry replacement.
  Container(u64, Option<Container>),
  /// Key to live version mapping replacement.
  VersionKey(Vec<u8>, Option<u64>),
  /// Prior-version cache insertion.
  PriorVersion((Vec<u8>, u64), Option<u64>),
  /// Retired-version set membership change.
  Retired(u64, bool),
  /// Segment descriptor replacement.
  Segment((u64, [u8; 16]), Option<u64>),
  /// Segment version list replacement.
  SegmentLi(u64, Option<Vec<u64>>),
  /// Stream trim floor replacement.
  StreamFloor(Vec<u8>, Option<QueueStreamId>),
  /// Full list version state insertion or removal.
  ListState(u64, Option<ListVersionState>),
  /// List version status change.
  ListStatus(u64, Option<ListStatus>),
  /// List chunk content replacement inside one existing version.
  ListChunk(u64, Vec<u8>, Option<ChunkItem>),
  /// Pending rewrite marker expectation replacement.
  ListExpected(u64, Option<ListRewriteMarker>),
  /// Pending rewrite directory payload membership change.
  ListDir(u64, Vec<u8>, bool),
  /// Full pending rewrite state reset after publish.
  ListPending(u64, Option<ListRewriteMarker>, BTreeSet<Vec<u8>>),
  /// One deferred orphan row appended to the open transaction queue.
  PendingPush(usize),
  /// One deferred orphan row moved out for projection at its old index.
  PendingRemoved(usize, PendingRef, usize),
  /// One deferred key deadline entry inserted, replaced or removed.
  TxnExpireSet(Vec<u8>, Option<ExpireOp>, usize),
  /// Deferred key deadline table cleared when an open transaction completed.
  TxnExpireRestore(ExpireMap, usize),
  /// Flushed key deadline membership changed and prior accounted bytes.
  TxnFlushedExpire(Vec<u8>, bool, usize),
  /// Flushed key deadline set cleared when an open transaction completed.
  TxnFlushedExpireRestore(BTreeSet<Vec<u8>>, usize),
  /// Chunked JSON metadata head replaced or removed for one version.
  TxnJsonHead(u64, Option<TxnJsonHead>, usize),
  /// One JSON row appended to the open transaction accumulator.
  TxnJsonRowPush(u64, usize),
  /// Whole chunked JSON accumulator cleared when its transaction completed.
  TxnJsonRestore(BTreeMap<u64, TxnJsonState>, usize),
  /// Deferred new list version metadata replaced for one version.
  TxnListMeta(u64, Option<ListMeta>),
}

impl ValkeyCdcEncoder {
  /// Starts one reversible multi-batch projection session.
  pub(crate) fn begin_session(&mut self) {
    if self.session_active {
      return;
    }
    self.journal.clear();
    self.session_active = true;
    self.session_selected = self.selected;
    self.session_offset = self.offset;
    self.session_processed_ts = self.processed_ts;
    self.session_seed_consumer = self.seed_consumer.clone();
    self.session_json_seed_consumer = self.json_seed_consumer.clone();
    self.session_txn_open = self.txn_open;
  }

  /// Commits the current session and discards its undo journal.
  pub(crate) fn commit_session(&mut self) {
    self.journal.clear();
    self.session_active = false;
  }

  /// Rolls the encoder back to the state before the current session.
  pub(crate) fn rollback_session(&mut self) {
    while let Some(undo) = self.journal.pop() {
      self.apply_undo(undo);
    }
    self.selected = self.session_selected;
    self.offset = self.session_offset;
    self.processed_ts = self.session_processed_ts;
    self.seed_consumer = self.session_seed_consumer.clone();
    self.json_seed_consumer = self.session_json_seed_consumer.clone();
    self.txn_open = self.session_txn_open;
    self.session_active = false;
    self.prior_version.clear();
    self.pending_segment_drop.clear();
    self.batch_list_version.clear();
    self.batch_list_action.clear();
  }

  /// Records one undo entry when a session is active.
  pub(super) fn log_undo(&mut self, undo: Undo) {
    if self.session_active {
      self.journal.push(undo);
    }
  }

  /// Replaces one container map entry.
  pub(super) fn container_set(&mut self, version: u64, container: Container) {
    let old = self.container_map.insert(version, container);
    self.log_undo(Undo::Container(version, old));
  }

  /// Removes one container map entry.
  pub(super) fn container_remove(&mut self, version: u64) -> Option<Container> {
    let old = self.container_map.remove(&version);
    if let Some(old) = &old {
      self.log_undo(Undo::Container(version, Some(old.clone())));
    }
    old
  }

  /// Inserts or replaces one key live version.
  pub(super) fn version_key_set(&mut self, key: &[u8], version: u64) -> Option<u64> {
    let old = self.version_by_key.insert(key.to_vec(), version);
    self.log_undo(Undo::VersionKey(key.to_vec(), old));
    old
  }

  /// Removes one key live version.
  pub(super) fn version_key_remove(&mut self, key: &[u8]) -> Option<u64> {
    let old = self.version_by_key.remove(key);
    if let Some(version) = old {
      self.log_undo(Undo::VersionKey(key.to_vec(), Some(version)));
    }
    old
  }

  /// Inserts a prior-version mapping only when the slot is vacant.
  pub(super) fn prior_insert(&mut self, key: Vec<u8>, version: u64, prior: u64) {
    if let Entry::Vacant(slot) = self.prior_version.entry((key.clone(), version)) {
      slot.insert(prior);
      self.log_undo(Undo::PriorVersion((key, version), None));
    }
  }

  /// Inserts one retired version and reports whether it was already present.
  pub(super) fn retired_insert(&mut self, version: u64) -> bool {
    let present = !self.retired_version.insert(version);
    self.log_undo(Undo::Retired(version, present));
    present
  }

  /// Removes one retired version.
  pub(super) fn retired_remove(&mut self, version: u64) -> bool {
    let present = self.retired_version.remove(&version);
    self.log_undo(Undo::Retired(version, present));
    present
  }

  /// Pops the oldest retired version and records its restore entry.
  pub(super) fn retired_pop_first(&mut self) -> Option<u64> {
    let version = self.retired_version.pop_first();
    if let Some(version) = version {
      self.log_undo(Undo::Retired(version, true));
    }
    version
  }

  /// Replaces one segment descriptor.
  pub(super) fn segment_set(&mut self, key: (u64, [u8; 16]), version: u64) -> Option<u64> {
    let old = self.segment_map.insert(key, version);
    self.log_undo(Undo::Segment(key, old));
    old
  }

  /// Removes one segment descriptor.
  pub(super) fn segment_remove(&mut self, key: (u64, [u8; 16])) -> Option<u64> {
    let old = self.segment_map.remove(&key);
    if let Some(version) = old {
      self.log_undo(Undo::Segment(key, Some(version)));
    }
    old
  }

  /// Replaces the segment version list of one main stream version.
  pub(super) fn segment_li_set(&mut self, main_version: u64, value: Option<Vec<u64>>) {
    let old = match value {
      Some(value) => self.segment_version_li.insert(main_version, value),
      None => self.segment_version_li.remove(&main_version),
    };
    self.log_undo(Undo::SegmentLi(main_version, old));
  }

  /// Replaces one stream floor.
  pub(super) fn stream_floor_set(&mut self, key: &[u8], floor: QueueStreamId) {
    let old = self.stream_floor.insert(key.to_vec(), floor);
    self.log_undo(Undo::StreamFloor(key.to_vec(), old));
  }

  /// Removes one stream floor.
  pub(super) fn stream_floor_remove(&mut self, key: &[u8]) {
    let old = self.stream_floor.remove(key);
    if let Some(floor) = old {
      self.log_undo(Undo::StreamFloor(key.to_vec(), Some(floor)));
    }
  }

  /// Inserts or replaces one list version state.
  pub(super) fn list_state_put(&mut self, version: u64, state: ListVersionState) {
    let old = self.list_version_map.insert(version, state);
    self.log_undo(Undo::ListState(version, old));
  }

  /// Removes one list version state.
  pub(super) fn list_state_remove(&mut self, version: u64) -> Option<ListVersionState> {
    let old = self.list_version_map.remove(&version);
    if let Some(state) = &old {
      self.log_undo(Undo::ListState(version, Some(state.clone())));
    }
    old
  }

  /// Changes one existing list version status.
  pub(super) fn list_status_set(&mut self, version: u64, status: ListStatus) {
    if let Some(state) = self.list_version_map.get_mut(&version) {
      let old = state.status;
      state.status = Some(status);
      self.log_undo(Undo::ListStatus(version, old));
    } else {
      let state = ListVersionState {
        chunk_map: BTreeMap::new(),
        status: Some(status),
        ..ListVersionState::default()
      };
      self.list_state_put(version, state);
    }
  }

  /// Replaces the pending rewrite expectation of one list version.
  pub(super) fn list_expected_set(&mut self, version: u64, expected: Option<ListRewriteMarker>) {
    let old = self
      .list_version_map
      .get(&version)
      .and_then(|state| state.expected);
    self.log_undo(Undo::ListExpected(version, old));
    if let Some(state) = self.list_version_map.get_mut(&version) {
      state.expected = expected;
    }
  }

  /// Clears the pending rewrite expectation and directory set of a version.
  pub(super) fn list_pending_reset(&mut self, version: u64) {
    let Some(state) = self.list_version_map.get(&version) else {
      return;
    };
    if state.expected.is_none() && state.dir_set.is_empty() {
      return;
    }
    let old_expected = state.expected;
    let old_dir = state.dir_set.clone();
    self.log_undo(Undo::ListPending(version, old_expected, old_dir));
    if let Some(state) = self.list_version_map.get_mut(&version) {
      state.expected = None;
      state.dir_set.clear();
    }
  }

  /// Marks or unmarks one pending rewrite directory payload.
  pub(super) fn list_dir_mark(&mut self, version: u64, payload: &[u8], present: bool) {
    let old = self
      .list_version_map
      .get(&version)
      .is_some_and(|state| state.dir_set.contains(payload));
    if old == present {
      return;
    }
    self.log_undo(Undo::ListDir(version, payload.to_vec(), old));
    if let Some(state) = self.list_version_map.get_mut(&version) {
      if present {
        state.dir_set.insert(payload.to_vec());
      } else {
        state.dir_set.remove(payload);
      }
    }
  }

  /// Replaces one chunk content inside a tracked list version.
  pub(super) fn list_chunk_set(
    &mut self,
    version: u64,
    payload: Vec<u8>,
    value: Option<ChunkItem>,
  ) {
    let old = self
      .list_version_map
      .get(&version)
      .and_then(|state| state.chunk_map.get(&payload).cloned());
    self.log_undo(Undo::ListChunk(version, payload.clone(), old));
    if let Some(state) = self.list_version_map.get_mut(&version) {
      match value {
        Some(item_li) => {
          state.chunk_map.insert(payload, item_li);
        }
        None => {
          state.chunk_map.remove(&payload);
        }
      }
    }
  }

  /// Appends one deferred orphan row within the explicit staging bounds.
  pub(super) fn pending_push(&mut self, row: PendingRef) -> Result<()> {
    let bytes = row.byte_cnt();
    if self.txn_pending_row_li.len() >= super::MAX_TXN_PENDING_ROW_CNT
      || self.txn_pending_byte_cnt.saturating_add(bytes) > super::MAX_TXN_PENDING_BYTE_CNT
    {
      return Err(Error::Protocol(
        "outbound pending sub-row buffer exceeded its bound",
      ));
    }
    self.txn_pending_row_li.push(row);
    self.txn_pending_byte_cnt = self.txn_pending_byte_cnt.saturating_add(bytes);
    self.log_undo(Undo::PendingPush(bytes));
    Ok(())
  }

  /// Removes one deferred orphan row for projection and records its restore position.
  pub(super) fn pending_remove(&mut self, index: usize) -> PendingRef {
    let row = self.txn_pending_row_li.remove(index);
    let bytes = row.byte_cnt();
    self.txn_pending_byte_cnt = self.txn_pending_byte_cnt.saturating_sub(bytes);
    self.log_undo(Undo::PendingRemoved(index, Rc::clone(&row), bytes));
    row
  }

  /// Records deferred key deadlines within the explicit accounted-byte bound.
  pub(super) fn txn_expire_append(&mut self, expire_map: ExpireMap) -> Result<()> {
    if expire_map.is_empty() {
      return Ok(());
    }
    let mut add_bytes = 0_usize;
    for key in expire_map.keys() {
      if !self.txn_expire_map.contains_key(key) {
        add_bytes = add_bytes.saturating_add(ExpireOp::byte_cnt(key.len()));
      }
    }
    if self.txn_expire_byte_cnt.saturating_add(add_bytes) > super::MAX_TXN_EXPIRE_BYTE_CNT {
      return Err(Error::Protocol(
        "deferred outbound expire buffer exceeded its bound",
      ));
    }
    for (key, op) in expire_map {
      self.txn_expire_insert(key, op);
    }
    Ok(())
  }

  /// Inserts or replaces one deferred key deadline and accounts its bytes.
  pub(super) fn txn_expire_insert(&mut self, key: Vec<u8>, op: ExpireOp) {
    let old_byte_cnt = self.txn_expire_byte_cnt;
    let bytes = ExpireOp::byte_cnt(key.len());
    let old = self.txn_expire_map.insert(key.clone(), op);
    if old.is_none() {
      self.txn_expire_byte_cnt = old_byte_cnt.saturating_add(bytes);
    }
    self.log_undo(Undo::TxnExpireSet(key, old, old_byte_cnt));
  }

  /// Removes the deferred deadline of one key and returns it.
  pub(super) fn txn_expire_remove(&mut self, key: &[u8]) -> Option<ExpireOp> {
    let (owned_key, op) = self.txn_expire_map.remove_entry(key)?;
    let old_byte_cnt = self.txn_expire_byte_cnt;
    let bytes = ExpireOp::byte_cnt(owned_key.len());
    self.txn_expire_byte_cnt = old_byte_cnt.saturating_sub(bytes);
    self.log_undo(Undo::TxnExpireSet(
      owned_key,
      Some(op.clone()),
      old_byte_cnt,
    ));
    Some(op)
  }

  /// Marks one key whose flushed deadline in the open transaction is nonzero.
  pub(super) fn txn_flushed_expire_mark(&mut self, key: &[u8]) -> Result<()> {
    if self.txn_flushed_expire.contains(key) {
      return Ok(());
    }
    let bytes = size_of::<Vec<u8>>().saturating_add(key.len());
    if self.txn_flushed_expire_byte_cnt.saturating_add(bytes) > super::MAX_TXN_EXPIRE_BYTE_CNT {
      return Err(Error::Protocol(
        "flushed outbound expire buffer exceeded its bound",
      ));
    }
    let old_byte_cnt = self.txn_flushed_expire_byte_cnt;
    let owned = key.to_vec();
    self.txn_flushed_expire.insert(owned.clone());
    self.txn_flushed_expire_byte_cnt = old_byte_cnt.saturating_add(bytes);
    self.log_undo(Undo::TxnFlushedExpire(owned, false, old_byte_cnt));
    Ok(())
  }

  /// Clears one key whose flushed deadline is no longer nonzero.
  pub(super) fn txn_flushed_expire_unmark(&mut self, key: &[u8]) {
    if !self.txn_flushed_expire.remove(key) {
      return;
    }
    let old_byte_cnt = self.txn_flushed_expire_byte_cnt;
    let bytes = size_of::<Vec<u8>>().saturating_add(key.len());
    self.txn_flushed_expire_byte_cnt = old_byte_cnt.saturating_sub(bytes);
    self.log_undo(Undo::TxnFlushedExpire(key.to_vec(), true, old_byte_cnt));
  }

  /// Clears the flushed deadline markers when an open transaction completes.
  pub(super) fn txn_flushed_expire_clear(&mut self) {
    if self.txn_flushed_expire.is_empty() {
      return;
    }
    let old_byte_cnt = self.txn_flushed_expire_byte_cnt;
    let cleared = take(&mut self.txn_flushed_expire);
    self.txn_flushed_expire_byte_cnt = 0;
    self.log_undo(Undo::TxnFlushedExpireRestore(cleared, old_byte_cnt));
  }

  /// Inserts one chunked JSON metadata head across slices.
  pub(super) fn txn_json_head_insert(
    &mut self,
    version: u64,
    row: super::txn::PendingRow,
    exact_len: i64,
    layout: JsonLayout,
    known: bool,
  ) -> Result<()> {
    let bytes = row.byte_cnt();
    let exact_ok = match u64::try_from(exact_len) {
      Ok(len) => len <= super::MAX_TXN_JSON_BYTE_CNT as u64,
      Err(_) => false,
    };
    if !exact_ok {
      return Err(Error::Protocol(
        "chunked JSON document exceeds the outbound bound",
      ));
    }
    if !self.txn_json_map.contains_key(&version)
      && self.txn_json_map.len() >= super::MAX_TXN_JSON_DOC_CNT
    {
      return Err(Error::Protocol(
        "open chunked JSON document count exceeded its bound",
      ));
    }
    let meta_cnt = self
      .txn_json_map
      .get(&version)
      .map_or(1_usize, |state| state.head.meta_li.len().saturating_add(1));
    if meta_cnt > super::MAX_TXN_JSON_META_CNT {
      return Err(Error::Protocol(
        "chunked JSON metadata row count exceeded its bound",
      ));
    }
    if self.txn_json_byte_cnt.saturating_add(bytes) > super::MAX_TXN_JSON_BYTE_CNT {
      return Err(Error::Protocol(
        "chunked JSON document exceeds the outbound bound",
      ));
    }
    let old = self
      .txn_json_map
      .get(&version)
      .map(|state| state.head.clone());
    let old_bytes = self.txn_json_byte_cnt;
    self.log_undo(Undo::TxnJsonHead(version, old, old_bytes));
    let state = self.txn_json_map.entry(version).or_default();
    state.head.meta_li.push(row);
    state.head.exact_len = exact_len;
    state.head.layout = Some(layout);
    state.head.known = known;
    self.txn_json_byte_cnt = old_bytes.saturating_add(bytes);
    Ok(())
  }

  /// Appends one JSON row operation for an already tracked version.
  pub(super) fn txn_json_row_push(
    &mut self,
    version: u64,
    payload: Vec<u8>,
    value: Option<ChunkBytes>,
  ) -> Result<()> {
    let Some(state) = self.txn_json_map.get_mut(&version) else {
      return Err(Error::Corrupt);
    };
    let row_max = match state.head.layout {
      Some(JsonLayout::Object { .. }) => super::MAX_TXN_JSON_MEMBER_CNT,
      Some(JsonLayout::Blob) => super::MAX_TXN_JSON_CHUNK_CNT,
      None => return Err(Error::Corrupt),
    };
    if state.row_li.len() >= row_max {
      return Err(Error::Protocol("JSON row count exceeded its bound"));
    }
    let bytes = payload
      .len()
      .saturating_add(value.as_ref().map_or(0, |raw| raw.len()));
    if self.txn_json_byte_cnt.saturating_add(bytes) > super::MAX_TXN_JSON_BYTE_CNT {
      return Err(Error::Protocol(
        "chunked JSON document exceeds the outbound bound",
      ));
    }
    state.row_li.push((payload, value));
    self.txn_json_byte_cnt = self.txn_json_byte_cnt.saturating_add(bytes);
    self.log_undo(Undo::TxnJsonRowPush(version, bytes));
    Ok(())
  }

  /// Records one deferred new list version metadata entry within its count bound.
  pub(super) fn txn_list_meta_set(
    &mut self,
    version: u64,
    encoding: u8,
    exact_len: i64,
  ) -> Result<()> {
    if !self.txn_new_list_meta.contains_key(&version)
      && self.txn_new_list_meta.len() >= super::MAX_TXN_LIST_META_CNT
    {
      return Err(Error::Protocol(
        "deferred new list metadata count exceeded its bound",
      ));
    }
    let old = self
      .txn_new_list_meta
      .insert(version, (encoding, exact_len));
    self.log_undo(Undo::TxnListMeta(version, old));
    Ok(())
  }

  /// Clears deferred new list metadata on transaction completion.
  pub(super) fn txn_list_meta_clear(&mut self) {
    let cleared = take(&mut self.txn_new_list_meta);
    for (version, meta) in cleared {
      self.log_undo(Undo::TxnListMeta(version, Some(meta)));
    }
  }

  /// Applies one undo entry in reverse order.
  fn apply_undo(&mut self, undo: Undo) {
    match undo {
      Undo::Container(version, old) => match old {
        Some(container) => {
          self.container_map.insert(version, container);
        }
        None => {
          self.container_map.remove(&version);
        }
      },
      Undo::VersionKey(key, old) => match old {
        Some(version) => {
          self.version_by_key.insert(key, version);
        }
        None => {
          self.version_by_key.remove(&key);
        }
      },
      Undo::PriorVersion(key, old) => match old {
        Some(version) => {
          self.prior_version.insert(key, version);
        }
        None => {
          self.prior_version.remove(&key);
        }
      },
      Undo::Retired(version, old_present) => {
        if old_present {
          self.retired_version.insert(version);
        } else {
          self.retired_version.remove(&version);
        }
      }
      Undo::Segment(key, old) => match old {
        Some(version) => {
          self.segment_map.insert(key, version);
        }
        None => {
          self.segment_map.remove(&key);
        }
      },
      Undo::SegmentLi(version, old) => match old {
        Some(value_li) => {
          self.segment_version_li.insert(version, value_li);
        }
        None => {
          self.segment_version_li.remove(&version);
        }
      },
      Undo::StreamFloor(key, old) => match old {
        Some(floor) => {
          self.stream_floor.insert(key, floor);
        }
        None => {
          self.stream_floor.remove(&key);
        }
      },
      Undo::ListState(version, old) => match old {
        Some(state) => {
          self.list_version_map.insert(version, state);
        }
        None => {
          self.list_version_map.remove(&version);
        }
      },
      Undo::ListStatus(version, old) => {
        if let Some(state) = self.list_version_map.get_mut(&version) {
          state.status = old;
        } else {
          let state = ListVersionState {
            chunk_map: BTreeMap::new(),
            status: old,
            ..ListVersionState::default()
          };
          self.list_version_map.insert(version, state);
        }
      }
      Undo::ListChunk(version, payload, old) => {
        let state = self.list_version_map.entry(version).or_default();
        match old {
          Some(item_li) => {
            state.chunk_map.insert(payload, item_li);
          }
          None => {
            state.chunk_map.remove(&payload);
          }
        }
      }
      Undo::ListExpected(version, old) => {
        if let Some(state) = self.list_version_map.get_mut(&version) {
          state.expected = old;
        }
      }
      Undo::ListDir(version, payload, old) => {
        if let Some(state) = self.list_version_map.get_mut(&version) {
          if old {
            state.dir_set.insert(payload);
          } else {
            state.dir_set.remove(&payload);
          }
        }
      }
      Undo::ListPending(version, old_expected, old_dir) => {
        if let Some(state) = self.list_version_map.get_mut(&version) {
          state.expected = old_expected;
          state.dir_set = old_dir;
        }
      }
      Undo::PendingPush(bytes) => {
        if self.txn_pending_row_li.pop().is_some() {
          self.txn_pending_byte_cnt = self.txn_pending_byte_cnt.saturating_sub(bytes);
        }
      }
      Undo::PendingRemoved(index, row, bytes) => {
        let index = index.min(self.txn_pending_row_li.len());
        self.txn_pending_row_li.insert(index, row);
        self.txn_pending_byte_cnt = self.txn_pending_byte_cnt.saturating_add(bytes);
      }
      Undo::TxnExpireSet(key, old, byte_cnt) => {
        match old {
          Some(op) => {
            self.txn_expire_map.insert(key, op);
          }
          None => {
            self.txn_expire_map.remove(&key);
          }
        }
        self.txn_expire_byte_cnt = byte_cnt;
      }
      Undo::TxnExpireRestore(old, byte_cnt) => {
        self.txn_expire_map = old;
        self.txn_expire_byte_cnt = byte_cnt;
      }
      Undo::TxnFlushedExpire(key, old_present, byte_cnt) => {
        if old_present {
          self.txn_flushed_expire.insert(key);
        } else {
          self.txn_flushed_expire.remove(&key);
        }
        self.txn_flushed_expire_byte_cnt = byte_cnt;
      }
      Undo::TxnFlushedExpireRestore(old, byte_cnt) => {
        self.txn_flushed_expire = old;
        self.txn_flushed_expire_byte_cnt = byte_cnt;
      }
      Undo::TxnJsonHead(version, old, old_bytes) => {
        match old {
          Some(head) => {
            if let Some(state) = self.txn_json_map.get_mut(&version) {
              state.head = head;
            } else {
              self.txn_json_map.insert(
                version,
                TxnJsonState {
                  head,
                  row_li: Vec::new(),
                },
              );
            }
          }
          None => {
            self.txn_json_map.remove(&version);
          }
        }
        self.txn_json_byte_cnt = old_bytes;
      }
      Undo::TxnJsonRowPush(version, bytes) => {
        if let Some(state) = self.txn_json_map.get_mut(&version) {
          state.row_li.pop();
        }
        self.txn_json_byte_cnt = self.txn_json_byte_cnt.saturating_sub(bytes);
      }
      Undo::TxnJsonRestore(map, old_bytes) => {
        self.txn_json_map = map;
        self.txn_json_byte_cnt = old_bytes;
      }
      Undo::TxnListMeta(version, old) => match old {
        Some(meta) => {
          self.txn_new_list_meta.insert(version, meta);
        }
        None => {
          self.txn_new_list_meta.remove(&version);
        }
      },
    }
  }
}
