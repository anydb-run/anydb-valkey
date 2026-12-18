//! Per-core outbound replication plane shared by the server and its CDC tap.
//!
//! Every exported `(org, database)` owns one [`OutboundStream`]: a bounded
//! backlog, the CDC projector of the exported scope and one wake handle per
//! attached replica. The CDC tap appends encoded batches; a replica transport
//! reads the backlog from its own offset and waits on its own [`Notify`], so a
//! steady replica never polls and no shared lock reaches the hot path.

use std::{
  collections::{BTreeMap, VecDeque},
  fmt,
  rc::Rc,
};

use anydb_base::{DatabaseId, EngineKind, OrgId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{LogicalBatch, LogicalMutation};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::PhysDb;
use hio_sync::Notify;

use super::txn::{SliceDigestKey, SliceMatch, SliceSpan, check_slice_bound, classify_slice};
use crate::{
  backlog::DEFAULT_BACKLOG_BYTES,
  error::{Error, Result},
  outbound::{OutboundCfg, ValkeyCdcEncoder},
  psync::{OutboundRepl, ReplCfg, ReplReply, ReplScope, ReplSession, Replica},
  source::REPL_ID_LEN,
};

/// One attached replica and the wake handle of its transport.
#[derive(Debug)]
struct LinkSlot {
  /// Identifier inside the owned backlog replica list.
  replica_id: u64,
  /// Single transport wake handle.
  wake: Rc<Notify>,
}

/// State of one transaction streamed across multiple CDC slices.
#[derive(Clone)]
struct OpenTxn {
  /// Commit timestamp shared by every slice of the transaction.
  commit_ts: u64,
  /// Start timestamp shared by every slice of the transaction.
  start_ts: u64,
  /// Boundaries of every slice already projected for this transaction.
  span_li: Rc<Vec<SliceSpan>>,
}

impl fmt::Debug for OpenTxn {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("OpenTxn")
      .field("commit_ts", &self.commit_ts)
      .field("start_ts", &self.start_ts)
      .field("span_cnt", &self.span_li.len())
      .finish()
  }
}

/// Mutable projection progress of one incoming CDC batch.
#[derive(Debug)]
struct EncodeState {
  /// Open multi-slice transaction after this batch.
  new_open: Option<OpenTxn>,
  /// Highest fully projected commit timestamp after this batch.
  new_last: u64,
  /// Start timestamp of the highest fully projected transaction.
  new_last_start_ts: u64,
  /// Slice boundaries appended to `new_open` by this batch.
  added_span_li: Vec<SliceSpan>,
  /// Encoded frames grouped by their transaction commit timestamp.
  frame_li: Vec<(u64, Vec<u8>)>,
  /// Number of transaction groups that produced a frame.
  applied: usize,
}

/// One exported scope and its live replication stream.
#[derive(Debug)]
struct OutboundStream {
  /// Backlog, identity and replica list of this stream.
  repl: OutboundRepl,
  /// Physical database whose rows the encoder exports.
  phys_db: PhysDb,
  /// Canonical RESP projector of the exported org and database.
  encoder: ValkeyCdcEncoder,
  /// Offset preceding the oldest retained segment.
  base_offset: u64,
  /// `(end offset, commit timestamp)` of every encoded batch group.
  segment_li: VecDeque<(u64, u64)>,
  /// Highest commit timestamp fully encoded into this stream.
  last_commit_ts: u64,
  /// Start timestamp of the latest fully encoded transaction.
  last_start_ts: u64,
  /// Open multi-slice transaction, if its final CDC slice has not arrived yet.
  open_txn: Option<OpenTxn>,
  /// Per-stream secret key of the slice boundary digest.
  slice_key: SliceDigestKey,
  /// Watermark below which the CDC feed already delivered every row.
  resolved_ts: u64,
  /// One-shot injected append failure used by retry regressions.
  append_fail: bool,
  /// Attached replicas keyed by wire connection identifier.
  link_map: BTreeMap<u64, LinkSlot>,
  /// Wakes a `WAIT` caller whenever a replica acknowledgement arrives.
  ack_notify: Rc<Notify>,
}

mod stream;

/// Outbound replication plane of one worker core.
#[derive(Debug, Default)]
pub struct OutboundPlane {
  stream_map: BTreeMap<(u64, u64), OutboundStream>,
}

impl OutboundPlane {
  /// Builds an empty plane.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      stream_map: BTreeMap::new(),
    }
  }

  /// Registers the exported stream of one scope when it is missing.
  ///
  /// Returns `true` when a fresh stream was created.
  ///
  /// # Errors
  ///
  /// Forwards a backlog bound rejection or an entropy-source failure.
  pub fn ensure(
    &mut self,
    scope: ReplScope,
    phys_db: PhysDb,
    version: RespVersion,
  ) -> Result<bool> {
    let key = (scope.org_id.get(), scope.db_id.get());
    if let Some(stream) = self.stream_map.get(&key)
      && stream.phys_db == phys_db
    {
      return Ok(false);
    }
    if let Some(stream) = self.stream_map.remove(&key) {
      // The stream moved to another physical range, so an attached replica
      // must reconnect and request a fresh full resync against that range.
      stream.wake_link_li();
    }
    let stream = OutboundStream::new(scope, phys_db, version)?;
    self.stream_map.insert(key, stream);
    Ok(true)
  }

  /// Drops one exported stream and wakes its replicas to reconnect.
  pub fn invalidate_scope(&mut self, scope: ReplScope) -> bool {
    let key = (scope.org_id.get(), scope.db_id.get());
    let Some(stream) = self.stream_map.remove(&key) else {
      return false;
    };
    stream.wake_link_li();
    true
  }

  /// Drops every exported stream of one org and wakes their replicas.
  pub fn invalidate_org(&mut self, org_id: OrgId) -> usize {
    let key_li: Vec<(u64, u64)> = self
      .stream_map
      .keys()
      .filter(|(org, _)| *org == org_id.get())
      .copied()
      .collect();
    let removed = key_li.len();
    for key in key_li {
      if let Some(stream) = self.stream_map.remove(&key) {
        stream.wake_link_li();
      }
    }
    removed
  }
  /// Drops every exported stream after a CDC reconnect.
  pub fn clear(&mut self) {
    for stream in self.stream_map.values() {
      stream.wake_link_li();
    }
    self.stream_map.clear();
  }

  /// Arms one injected append failure for the next batch of `scope`.
  ///
  /// Returns `false` when the scope has no stream. The injection is consumed
  /// by the next publish attempt so a retry runs normally.
  #[cfg(test)]
  fn inject_append_failure(&mut self, scope: ReplScope) -> bool {
    match self
      .stream_map
      .get_mut(&(scope.org_id.get(), scope.db_id.get()))
    {
      Some(stream) => {
        stream.append_fail = true;
        true
      }
      None => false,
    }
  }

  /// Dispatches one replication command to the exported stream of `session`.
  ///
  /// # Errors
  ///
  /// Rejects an unregistered scope and forwards the protocol failure.
  pub fn handle(&mut self, session: &mut ReplSession, arg_li: &[&[u8]]) -> Result<ReplReply> {
    let stream = self
      .stream_map
      .get_mut(&(session.scope.org_id.get(), session.scope.db_id.get()))
      .ok_or(Error::Scope)?;
    stream.repl.handle(session, arg_li)
  }

  /// Appends ordered CDC rows to every exported stream.
  ///
  /// Rows of one batch are grouped by commit timestamp so a replica can resume
  /// exactly at the first commit newer than its snapshot watermark.
  ///
  /// # Errors
  ///
  /// Returns the first projection or offset failure instead of dropping rows.
  pub fn append_batch(&mut self, resolved_ts: u64, change_li: &[CdcChange]) -> Result<usize> {
    let (applied, _) = self.append_batch_prog(resolved_ts, change_li)?;
    Ok(applied)
  }

  /// Appends ordered CDC rows and returns `(applied, changed_scope_li)` for replica broadcasts.
  ///
  /// Only scopes with attached replicas whose watermark or commit timestamp
  /// advanced are included in `changed_scope_li`.
  ///
  /// # Errors
  ///
  /// Returns the first projection or offset failure instead of dropping rows.
  pub fn append_batch_prog(
    &mut self,
    resolved_ts: u64,
    change_li: &[CdcChange],
  ) -> Result<(usize, Vec<ReplScope>)> {
    if self.stream_map.is_empty() {
      return Ok((0, Vec::new()));
    }
    let mut applied = 0_usize;
    let mut changed_scope_li = Vec::new();
    for (&(org_id, db_id), stream) in &mut self.stream_map {
      let (stream_applied, progressed) = stream.append_change_li(change_li, resolved_ts)?;
      applied = applied.saturating_add(stream_applied);
      // A sibling scope that already published this batch must wake its
      // replicas even when a later scope fails and the caller retries.
      if stream_applied > 0 {
        stream.wake_link_li();
      }
      if progressed && !stream.repl.replica_li().is_empty() {
        changed_scope_li.push(ReplScope::new(OrgId::new(org_id), DatabaseId::new(db_id)));
      }
    }
    Ok((applied, changed_scope_li))
  }

  /// Registers one replica transport on the exported stream of `scope`.
  pub fn attach(&mut self, scope: ReplScope, client_id: u64, ip: &str, port: u16) -> bool {
    self
      .stream_map
      .get_mut(&(scope.org_id.get(), scope.db_id.get()))
      .is_some_and(|stream| {
        stream.attach(client_id, ip, port);
        true
      })
  }

  /// Removes one replica transport from every exported stream.
  pub fn detach_client(&mut self, client_id: u64) -> bool {
    let mut removed = false;
    for stream in self.stream_map.values_mut() {
      removed |= stream.detach(client_id);
    }
    removed
  }

  /// Advances one replica acknowledgement across every exported stream.
  pub fn ack_client(&mut self, client_id: u64, offset: u64) -> bool {
    let mut found = false;
    for stream in self.stream_map.values_mut() {
      found |= stream.ack(client_id, offset);
    }
    found
  }

  /// Wake handle of one attached replica transport.
  #[must_use]
  pub fn wake(&self, scope: ReplScope, client_id: u64) -> Option<Rc<Notify>> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .and_then(|stream| stream.wake(client_id))
  }

  /// Wake handle that fires when any replica of `scope` acknowledges.
  #[must_use]
  pub fn ack_wait(&self, scope: ReplScope) -> Option<Rc<Notify>> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map(OutboundStream::ack_wait)
  }

  /// Replicas of `scope` that acknowledged at least `offset`.
  #[must_use]
  pub fn count_acked(&self, scope: ReplScope, offset: u64) -> Option<usize> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map(|stream| stream.repl.count_acked_at(offset))
  }

  /// Target log end offset for `target_ts`, or `None` when projection has not reached it.
  #[must_use]
  pub fn target_offset_for_ts(&self, scope: ReplScope, target_ts: u64) -> Option<u64> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .and_then(|stream| stream.target_offset_for_ts(target_ts))
  }

  /// Replicas of `scope` that acknowledged at least the projected end offset of `target_ts`.
  #[must_use]
  pub fn count_acked_at_ts(&self, scope: ReplScope, target_ts: u64) -> Option<usize> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map(|stream| stream.count_acked_at_ts(target_ts))
  }

  /// Highest acknowledged commit timestamp of every replica attached to `scope`.
  #[must_use]
  pub fn replica_ack_ts_li(&self, scope: ReplScope) -> Vec<u64> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map_or_else(Vec::new, OutboundStream::ack_ts_li)
  }

  /// Whether the local AOF of `scope` is configured as fsynced.
  #[must_use]
  pub fn aof_fsync(&self, scope: ReplScope) -> Option<bool> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map(|stream| stream.repl.aof_fsync_enabled())
  }

  /// Watermark already delivered to the exported stream of `scope`.
  #[must_use]
  pub fn resolved_ts(&self, scope: ReplScope) -> Option<u64> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map(|stream| stream.resolved_ts)
  }

  /// Backlog bytes from `offset` of one exported stream.
  ///
  /// Returns `None` when the offset fell out of the retained window, so the
  /// transport must reconnect and request a fresh full resync.
  #[must_use]
  pub fn slice_from(&self, scope: ReplScope, offset: u64) -> Option<Vec<u8>> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .and_then(|stream| stream.repl.backlog().slice_from(offset))
  }

  /// Offset a full resync at `snapshot_ts` must continue from.
  #[must_use]
  pub fn snapshot_offset(&self, scope: ReplScope, snapshot_ts: u64) -> Option<u64> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map(|stream| stream.snapshot_offset(snapshot_ts))
  }

  /// Replication identity of one exported stream.
  #[must_use]
  pub fn identity(&self, scope: ReplScope) -> Option<(u64, [u8; REPL_ID_LEN])> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map(|stream| {
        (
          stream.repl.identity().offset(),
          *stream.repl.identity().repl_id(),
        )
      })
  }

  /// Attached replicas of one exported stream.
  #[must_use]
  pub fn replica_li(&self, scope: ReplScope) -> Vec<Replica> {
    self
      .stream_map
      .get(&(scope.org_id.get(), scope.db_id.get()))
      .map_or_else(Vec::new, |stream| stream.repl.replica_li().to_vec())
  }
}

#[cfg(test)]
mod tests {
  use anydb_base::{DatabaseId, JsonbDoc, OrgId, Tso};
  use anydb_cdc::CdcChange;
  use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
  use anydb_valkey_store::{
    JsonLayout, PhysDb, ValkeyMeta, ValkeyType, chunk_key, encode_meta, json_member_row_key,
    meta_key,
  };
  use hio::MockRuntime;

  use super::{OutboundPlane, ReplScope};

  fn org() -> OrgId {
    OrgId::new(1)
  }

  fn db() -> DatabaseId {
    DatabaseId::new(2)
  }

  fn phys() -> PhysDb {
    PhysDb::identity(db().get())
  }

  fn new_plane() -> (OutboundPlane, ReplScope) {
    let scope = ReplScope::new(org(), db());
    let mut plane = OutboundPlane::new();
    plane
      .ensure(scope, phys(), RespVersion::Resp2)
      .expect("outbound stream");
    (plane, scope)
  }

  fn decode_command_li(raw: &[u8]) -> Vec<Vec<Vec<u8>>> {
    let mut dec = RespDecoder::new(raw);
    let mut out = Vec::new();
    while let Some(frame) = dec.next_frame().expect("resp frame") {
      if let RespFrame::Array(Some(item_li)) = frame {
        let mut arg_li = Vec::with_capacity(item_li.len());
        for item in item_li {
          if let RespFrame::Bulk(Some(bytes)) = item {
            arg_li.push(bytes.to_vec());
          }
        }
        out.push(arg_li);
      }
    }
    out
  }

  fn command_li_of(plane: &OutboundPlane, scope: ReplScope) -> Vec<Vec<Vec<u8>>> {
    decode_command_li(&plane.slice_from(scope, 0).expect("backlog"))
  }

  fn external_meta(kind: ValkeyType, version: u64) -> Vec<u8> {
    encode_meta(&ValkeyMeta {
      kind,
      version,
      expire_at_ms: 0,
      encoding: 1,
      len_mode: 0,
      exact_len: 0,
      ext_header: vec![0],
    })
    .unwrap()
  }

  fn json_chunk_key(version: u64, idx: u32) -> Vec<u8> {
    chunk_key(org(), phys(), version, idx)
  }

  fn json_member_key(version: u64, path: &str) -> Vec<u8> {
    json_member_row_key(org(), phys(), version, path)
  }

  fn json_payload(src: &str) -> Vec<u8> {
    JsonbDoc::from_json_str(src).unwrap().as_bytes().to_vec()
  }

  fn json_object_meta(version: u64, total_bytes: i64, member_cnt: u32) -> Vec<u8> {
    let layout = JsonLayout::Object { member_cnt };
    encode_meta(&ValkeyMeta {
      kind: ValkeyType::Json,
      version,
      expire_at_ms: 0,
      encoding: 1,
      len_mode: 0,
      exact_len: total_bytes,
      ext_header: layout.ext_header(),
    })
    .unwrap()
  }

  #[test]
  fn failing_scope_retry_keeps_earlier_scope_projection_exact() {
    let runtime = MockRuntime::new().expect("mock runtime");
    runtime.block_on(async {
      let commit_ts = 50_u64;
      let scope_a = ReplScope::new(org(), db());
      let scope_b = ReplScope::new(OrgId::new(1), DatabaseId::new(4));
      let phys_b = PhysDb::identity(4);
      let meta_a = meta_key(org(), phys(), b"blob_a");
      let meta_b = meta_key(org(), phys_b, b"blob_b");
      let change_slice_li = |slice_idx: usize| -> Vec<CdcChange> {
        let mut out = Vec::new();
        if slice_idx == 0 {
          out.push(CdcChange::put(
            meta_a.clone(),
            external_meta(ValkeyType::String, 11),
            Tso::new(1),
            Tso::new(commit_ts),
          ));
          out.push(CdcChange::put(
            meta_b.clone(),
            external_meta(ValkeyType::String, 21),
            Tso::new(1),
            Tso::new(commit_ts),
          ));
        }
        let idx_offset = u32::try_from(slice_idx * 2).expect("offset");
        let chunk_a = json_chunk_key(11, idx_offset);
        let chunk_b = chunk_key(org(), phys_b, 21, idx_offset);
        out.push(CdcChange::put(
          chunk_a,
          format!("a{slice_idx}").into_bytes(),
          Tso::new(1),
          Tso::new(commit_ts),
        ));
        out.push(CdcChange::put(
          chunk_b,
          format!("b{slice_idx}").into_bytes(),
          Tso::new(1),
          Tso::new(commit_ts),
        ));
        out
      };
      let slice_li: Vec<Vec<CdcChange>> = (0..3).map(change_slice_li).collect();
      let mut plane = OutboundPlane::new();
      plane
        .ensure(scope_a, phys(), RespVersion::Resp2)
        .expect("scope a");
      plane
        .ensure(scope_b, phys_b, RespVersion::Resp2)
        .expect("scope b");
      let mut clean = OutboundPlane::new();
      clean
        .ensure(scope_a, phys(), RespVersion::Resp2)
        .expect("clean scope a");
      clean
        .ensure(scope_b, phys_b, RespVersion::Resp2)
        .expect("clean scope b");
      plane
        .append_batch_prog(0, &slice_li[0])
        .expect("first slice");
      clean
        .append_batch_prog(0, &slice_li[0])
        .expect("clean first slice");
      assert!(plane.inject_append_failure(scope_b));
      assert!(
        plane.append_batch_prog(0, &slice_li[1]).is_err(),
        "injected append failure must surface"
      );
      plane
        .append_batch_prog(0, &slice_li[1])
        .expect("retried slice");
      plane
        .append_batch_prog(commit_ts, &slice_li[2])
        .expect("final slice");
      clean
        .append_batch_prog(0, &slice_li[1])
        .expect("clean second slice");
      clean
        .append_batch_prog(commit_ts, &slice_li[2])
        .expect("clean final slice");
      assert_eq!(
        plane.slice_from(scope_a, 0),
        clean.slice_from(scope_a, 0),
        "scope A replay changed its projected stream"
      );
      assert_eq!(
        plane.slice_from(scope_b, 0),
        clean.slice_from(scope_b, 0),
        "scope B retry changed its projected stream"
      );
    });
  }

  #[test]
  fn append_failure_rolls_back_json_slice_for_resume_retry() {
    let runtime = MockRuntime::new().expect("mock runtime");
    runtime.block_on(async {
      let commit_ts = 70_u64;
      let version = 33_u64;
      let raw = json_payload("{\"a\":1,\"b\":2}");
      let meta = CdcChange::put(
        meta_key(org(), phys(), b"doc"),
        json_object_meta(version, i64::try_from(raw.len()).expect("json len"), 2),
        Tso::new(1),
        Tso::new(commit_ts),
      );
      let chunk0 = CdcChange::put(
        json_member_key(version, "a"),
        json_payload("1"),
        Tso::new(1),
        Tso::new(commit_ts),
      );
      let chunk1 = CdcChange::put(
        json_member_key(version, "b"),
        json_payload("2"),
        Tso::new(1),
        Tso::new(commit_ts),
      );
      let slice0 = vec![meta.clone(), chunk0.clone()];
      let slice1 = vec![chunk1.clone()];
      let (mut plane, scope) = new_plane();
      let (mut clean, clean_scope) = new_plane();
      plane.append_batch_prog(0, &slice0).expect("slice 0");
      clean.append_batch_prog(0, &slice0).expect("clean slice 0");
      let offset = plane.identity(scope).expect("identity").0;
      assert!(plane.inject_append_failure(scope));
      assert!(plane.append_batch_prog(commit_ts, &slice1).is_err());
      assert_eq!(plane.identity(scope).expect("identity").0, offset);
      assert_eq!(plane.resolved_ts(scope), Some(0));
      plane.append_batch_prog(0, &slice0).expect("replay prefix");
      plane
        .append_batch_prog(commit_ts, &slice1)
        .expect("retried final slice");
      clean
        .append_batch_prog(commit_ts, &slice1)
        .expect("clean final slice");
      assert_eq!(plane.slice_from(scope, 0), clean.slice_from(clean_scope, 0));
      let command_li = command_li_of(&plane, scope);
      let expected = JsonbDoc::from_json_str("{\"a\":1,\"b\":2}")
        .expect("json")
        .to_json_string();
      let json_cmd = command_li
        .iter()
        .find(|command| command.first().is_some_and(|name| name == b"JSON.SET"))
        .expect("JSON.SET command");
      assert_eq!(json_cmd[3], expected.as_bytes());
    });
  }
}
