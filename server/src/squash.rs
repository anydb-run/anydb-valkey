//! Bounded pipeline squasher and single-round-trip read/write batching.
//!
//! One socket read can deliver many complete RESP frames. The active loop
//! executes those frames back to back into the same reply buffer and flushes
//! the whole batch with one write, which is the Dragonfly-style squashing this
//! module bounds. The frame count is capped at compile time, so a peer that
//! pipelines without reading its replies cannot make the loop buffer an
//! unbounded amount of work before flushing.
//!
//! The batch start is also the clock reading shared by every statement budget
//! of the batch; the loop samples the monotonic clock once per batch instead of
//! once per command. On top of the byte-level squash:
//! - [`CoreReadBatcher`] absorbs consecutive `GET key`, `EXISTS key`, `TTL key`,
//!   `PTTL key`, `HGET key field`, `STRLEN key`, `HEXISTS key field`,
//!   `HLEN key`, `SISMEMBER key member`, `SCARD key`, `ZSCORE key member`, and
//!   `ZCARD key` frames and [`PipelineBatchExecutor`] projects the whole run
//!   through one [`anydb_valkey_store::ValkeyStore::read_batch_typed`] snapshot.
//! - [`CoreWriteBatcher`] absorbs consecutive plain `SET key value` frames and
//!   [`PipelineWriteExecutor`] commits them atomically through one
//!   [`anydb_valkey_store::ValkeyStore::mset_with_hook`] transaction, rolling
//!   back via `reply_mark` to per-frame replay on conflict or abort.

use core::result::Result as CoreResult;
use std::{rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, GuardedError, cpu, guarded};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{CmdArg, CmdArgLi, RespVersion};
use anydb_valkey_store::{
  BatchReadCmd, BatchReadVal, Error as StoreError, KeyValue, WriteCommitLog, track_write_commit,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;

use crate::{
  acl::{Deny, DenyReason},
  cmd_table::{CmdId, RouteKind, resolve},
  command_acl::put_deny_reply,
  command_store::{format_f64, store_conflict, store_err},
  error::{Error, Result},
  reply::ReplySink,
  search_hook::SearchHook,
  server::ValkeyServer,
  server_spi::byte_cnt,
  session::ValkeySession,
  wire::ValkeyWire,
};

/// Wire error body emitted when a fused batch exceeds its CPU budget.
const CPU_LIMIT_ERR_BODY: &[u8] = b"ERR query CPU time limit exceeded";

/// Largest number of pipelined frames one batch executes before flushing.
///
/// The cap is a compile-time bound rather than a runtime configuration: the
/// reply buffer and the per-frame bookkeeping are sized from it, and a larger
/// value only delays the write of an already-encoded reply.
pub(crate) const SQUASH_FRAME_MAX: usize = 64;

/// One bounded pipeline batch of the active connection loop.
#[derive(Debug)]
pub(crate) struct MultiCommandSquasher {
  /// Monotonic reading taken once at the batch boundary.
  started: Instant,
  /// Frames already admitted to this batch.
  frame_cnt: usize,
}

impl MultiCommandSquasher {
  /// Opens one batch that started at `started`.
  #[inline]
  pub(crate) const fn new(started: Instant) -> Self {
    Self {
      started,
      frame_cnt: 0,
    }
  }

  /// Monotonic start shared by every statement budget of the batch.
  #[inline]
  pub(crate) const fn started(&self) -> Instant {
    self.started
  }

  /// Admits one frame to this batch.
  #[inline]
  pub(crate) fn begin_frame(&mut self) {
    self.frame_cnt = self.frame_cnt.saturating_add(1);
  }

  /// Whether one more buffered frame fits before the batch must flush.
  #[inline]
  pub(crate) fn has_room(&self) -> bool {
    self.frame_cnt < SQUASH_FRAME_MAX
  }
}

/// Shared session gate for both read and write pipeline batching.
fn session_batch_ready(session: &ValkeySession) -> bool {
  !session.in_multi
    && !session.subscribed
    && session.identity.is_some()
    && session.data_scope().get() != 0
}

/// Frame predicate classifying whether a decoded frame belongs to one batch.
type FramePred = fn(&[Vec<u8>]) -> bool;

/// Pulls consecutive frames satisfying `pred` off the wire buffer up to `squash` budget.
fn absorb_while(
  frame_li: &mut Vec<Vec<Vec<u8>>>,
  wire: &mut ValkeyWire,
  first: Vec<Vec<u8>>,
  squash: &mut MultiCommandSquasher,
  pred: FramePred,
) -> Result<()> {
  let mut frame = first;
  loop {
    let keep = pred(&frame);
    frame_li.push(frame);
    if !keep || !squash.has_room() {
      break;
    }
    let mut next = Vec::new();
    match wire.take_buffered_command_into(&mut next) {
      Ok(true) => {
        squash.begin_frame();
        frame = next;
      }
      Ok(false) => break,
      Err(err) => return Err(err),
    }
  }
  Ok(())
}

/// Splits off unanswered trailing frames in wire order and clears `frame_li`.
fn take_rest_from(frame_li: &mut Vec<Vec<Vec<u8>>>, replied: usize) -> Vec<Vec<Vec<u8>>> {
  let rest = frame_li.split_off(replied.min(frame_li.len()));
  frame_li.clear();
  rest
}

/// Absorbed read pipeline run (`GET`, `EXISTS`, `TTL`, `PTTL`, `HGET`, `STRLEN`,
/// `HEXISTS`, `HLEN`, `SISMEMBER`, `SCARD`, `ZSCORE`, `ZCARD`).
///
/// The batcher claims the leading run with one O(1) route probe per frame and
/// pulls the frames straight off the wire buffer, so absorption costs no
/// storage access. Frames the executor rejects stay queued here and the caller
/// replays them through the normal dispatcher.
#[derive(Debug, Default)]
pub(crate) struct CoreReadBatcher {
  /// Absorbed frames in wire order.
  pub(crate) frame_li: Vec<Vec<Vec<u8>>>,
}

impl CoreReadBatcher {
  /// Builds an empty batch.
  #[inline]
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Whether the leading frame claims a single-round-trip read run.
  ///
  /// The claim mirrors every session gate the dispatcher would apply, so a
  /// frame absorbed here always answers like its standalone command.
  pub(crate) fn claims(session: &ValkeySession, arg_li: &[Vec<u8>]) -> bool {
    session_batch_ready(session) && is_read_frame(arg_li)
  }

  /// Absorbs the leading frame plus every following buffered batchable read frame.
  ///
  /// The caller has already counted the leading frame against the squash
  /// budget, so only frames pulled off the wire here consume it and the reply
  /// window stays bounded by [`SQUASH_FRAME_MAX`] regardless of the run.
  ///
  /// # Errors
  ///
  /// Returns a malformed-frame failure from the wire decoder.
  pub(crate) fn absorb(
    &mut self,
    wire: &mut ValkeyWire,
    first: Vec<Vec<u8>>,
    squash: &mut MultiCommandSquasher,
  ) -> Result<()> {
    absorb_while(&mut self.frame_li, wire, first, squash, is_read_frame)
  }

  /// Frames the executor did not reply to, in wire order.
  pub(crate) fn take_rest(&mut self, replied: usize) -> Vec<Vec<Vec<u8>>> {
    take_rest_from(&mut self.frame_li, replied)
  }
}

/// Absorbed plain-`SET` pipeline run.
#[derive(Debug, Default)]
pub(crate) struct CoreWriteBatcher {
  /// Absorbed frames in wire order.
  pub(crate) frame_li: Vec<Vec<Vec<u8>>>,
}

impl CoreWriteBatcher {
  /// Builds an empty write batch.
  #[inline]
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Whether the leading frame claims an atomic `mset` write run.
  pub(crate) fn claims(session: &ValkeySession, is_replica: bool, arg_li: &[Vec<u8>]) -> bool {
    !is_replica && session_batch_ready(session) && is_plain_set_frame(arg_li)
  }

  /// Absorbs the leading frame plus every following buffered plain `SET` frame.
  ///
  /// # Errors
  ///
  /// Returns a malformed-frame failure from the wire decoder.
  pub(crate) fn absorb(
    &mut self,
    wire: &mut ValkeyWire,
    first: Vec<Vec<u8>>,
    squash: &mut MultiCommandSquasher,
  ) -> Result<()> {
    absorb_while(&mut self.frame_li, wire, first, squash, is_plain_set_frame)
  }

  /// Frames the executor did not reply to, in wire order.
  pub(crate) fn take_rest(&mut self, replied: usize) -> Vec<Vec<Vec<u8>>> {
    take_rest_from(&mut self.frame_li, replied)
  }
}

/// Projects one frame onto a supported batchable point read.
pub(crate) fn parse_read_cmd(arg_li: &[Vec<u8>]) -> Option<BatchReadCmd<'_>> {
  let route = resolve(arg_li.first()?)?;
  match route.kind {
    RouteKind::Data(CmdId::Get) if arg_li.len() == 2 => Some(BatchReadCmd::Get { key: &arg_li[1] }),
    RouteKind::Data(CmdId::Exists) if arg_li.len() == 2 => {
      Some(BatchReadCmd::Exists { key: &arg_li[1] })
    }
    RouteKind::Data(CmdId::Ttl) if arg_li.len() == 2 => Some(BatchReadCmd::Ttl { key: &arg_li[1] }),
    RouteKind::Data(CmdId::Pttl) if arg_li.len() == 2 => {
      Some(BatchReadCmd::Pttl { key: &arg_li[1] })
    }
    RouteKind::Data(CmdId::Hget) if arg_li.len() == 3 => Some(BatchReadCmd::Hget {
      key: &arg_li[1],
      field: &arg_li[2],
    }),
    RouteKind::Data(CmdId::Strlen) if arg_li.len() == 2 => {
      Some(BatchReadCmd::Strlen { key: &arg_li[1] })
    }
    RouteKind::Data(CmdId::Hexists) if arg_li.len() == 3 => Some(BatchReadCmd::Hexists {
      key: &arg_li[1],
      field: &arg_li[2],
    }),
    RouteKind::Data(CmdId::Hlen) if arg_li.len() == 2 => {
      Some(BatchReadCmd::Hlen { key: &arg_li[1] })
    }
    RouteKind::Data(CmdId::Sismember) if arg_li.len() == 3 => Some(BatchReadCmd::Sismember {
      key: &arg_li[1],
      member: &arg_li[2],
    }),
    RouteKind::Data(CmdId::Scard) if arg_li.len() == 2 => {
      Some(BatchReadCmd::Scard { key: &arg_li[1] })
    }
    RouteKind::Data(CmdId::Zscore) if arg_li.len() == 3 => Some(BatchReadCmd::Zscore {
      key: &arg_li[1],
      member: &arg_li[2],
    }),
    RouteKind::Data(CmdId::Zcard) if arg_li.len() == 2 => {
      Some(BatchReadCmd::Zcard { key: &arg_li[1] })
    }
    _ => None,
  }
}

/// Whether one frame is a supported batchable point read.
pub(crate) fn is_read_frame(arg_li: &[Vec<u8>]) -> bool {
  parse_read_cmd(arg_li).is_some()
}

/// Whether one frame is a plain three-argument `SET key value` without options.
pub(crate) fn is_plain_set_frame(arg_li: &[Vec<u8>]) -> bool {
  arg_li.len() == 3
    && resolve(&arg_li[0]).is_some_and(|route| matches!(route.kind, RouteKind::Data(CmdId::Set)))
}

/// One denied frame and the object text its ACL LOG entry names.
struct DenyAt {
  /// Frame index that ended the run.
  at: usize,
  /// Policy verdict of that frame.
  deny: Deny,
  /// Object recorded in `ACL LOG`.
  object: Vec<u8>,
}

/// Screening result of a batch prefix.
struct ScreenedBatch {
  allowed: usize,
  deny_at: Option<DenyAt>,
}

/// Screens `frame_li` up to the first non-matching frame or ACL denial.
fn screen_batch(
  session: &ValkeySession,
  frame_li: &[Vec<Vec<u8>>],
  pred: FramePred,
) -> ScreenedBatch {
  let db_id = session.db_id;
  let mut deny_at: Option<DenyAt> = None;
  let mut stop_at: Option<usize> = None;
  for (idx, frame) in frame_li.iter().enumerate() {
    if !pred(frame) {
      stop_at = Some(idx);
      break;
    }
    let name = frame[0].as_slice();
    let view: Vec<CmdArg<'_>> = frame
      .iter()
      .map(|raw| CmdArg::Borrowed(raw.as_slice()))
      .collect();
    let Some(deny) = session.policy.check(name, None, &view, db_id.get()) else {
      continue;
    };
    // Mirror `deny_object`: a command or zero-argument database denial names
    // the full command, any other denial names the failing argument.
    let object = if deny.reason == DenyReason::Command
      || (deny.reason == DenyReason::Db && deny.arg_idx == 0)
    {
      name.to_vec()
    } else {
      frame
        .get(deny.arg_idx)
        .map_or_else(|| name.to_vec(), Clone::clone)
    };
    deny_at = Some(DenyAt {
      at: idx,
      deny,
      object,
    });
    break;
  }
  let allowed = deny_at
    .as_ref()
    .map(|hit| hit.at)
    .or(stop_at)
    .unwrap_or(frame_li.len());
  ScreenedBatch { allowed, deny_at }
}

/// Feeds `MONITOR` and LRU touch stamps for an already-completed batch prefix.
pub(crate) fn record_batch_side_effects<
  B: KvClient + 'static,
  W: RemoteWake,
  P: GcPd + Clone + 'static,
>(
  server: &ValkeyServer<B, W, P>,
  session: &ValkeySession,
  frame_li: &[Vec<Vec<u8>>],
) {
  for frame in frame_li {
    let name = frame[0].as_slice();
    let view: Vec<CmdArg<'_>> = frame
      .iter()
      .map(|raw| CmdArg::Borrowed(raw.as_slice()))
      .collect();
    let list = CmdArgLi::from_arg_li(view);
    server.monitor_feed(session, list.arg_li());
    server.touch_command_keys(session, name, &list);
  }
}

/// Length of the ACL-allowed leading run of batchable read frames.
pub(crate) fn screen_read_prefix(session: &ValkeySession, frame_li: &[Vec<Vec<u8>>]) -> usize {
  screen_batch(session, frame_li, is_read_frame).allowed
}

/// Length of the ACL-allowed leading run of plain `SET` frames.
pub(crate) fn screen_write_prefix(session: &ValkeySession, frame_li: &[Vec<Vec<u8>>]) -> usize {
  screen_batch(session, frame_li, is_plain_set_frame).allowed
}

/// Writes one typed batched read result as a wire reply.
pub(crate) fn put_batch_read_val(
  sink: &mut ReplySink<'_>,
  val: CoreResult<BatchReadVal, StoreError>,
) -> Result<()> {
  match val {
    Ok(BatchReadVal::Bulk(raw)) => sink.bulk(raw.as_deref())?,
    Ok(BatchReadVal::Int(num)) => sink.integer(num)?,
    Ok(BatchReadVal::Float(score)) => {
      let text = score.map(format_f64);
      sink.bulk(text.as_deref().map(str::as_bytes))?;
    }
    Err(err) => {
      store_err(sink, err)?;
    }
  }
  Ok(())
}

/// Encodes one typed batched read result into a fresh reply buffer.
pub(crate) fn encode_batch_read_reply(
  version: RespVersion,
  out: &mut LocalBufMut,
  val: CoreResult<BatchReadVal, StoreError>,
) -> Result<()> {
  let mut sink = ReplySink::wire(out, version);
  put_batch_read_val(&mut sink, val)?;
  sink.end()
}

/// Batch reply outcome of one read or write run.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct BatchOutcome {
  /// Leading allowed frames answered in wire order.
  pub(crate) answered: usize,
  /// Frames denied by ACL and answered with `NOPERM`.
  pub(crate) denied: usize,
  /// Leading allowed frames rejected with `CPU time limit exceeded`.
  pub(crate) cpu_limited: usize,
}

impl BatchOutcome {
  /// Leading frames answered in wire order; the rest replay per frame.
  pub(crate) const fn replied(self) -> usize {
    self
      .answered
      .saturating_add(self.denied)
      .saturating_add(self.cpu_limited)
  }

  /// Logical operations of the answered allowed prefix.
  pub(crate) fn op_cnt(self) -> u64 {
    byte_cnt(self.answered)
  }
}

/// Inputs of one [`PipelineBatchExecutor::exec`] run.
pub(crate) struct BatchExecReq<'a> {
  /// Absorbed frame run.
  pub(crate) batch: &'a mut CoreReadBatcher,
  /// Reply buffer receiving the encoded answers.
  pub(crate) out: &'a mut LocalBufMut,
  /// Monotonic batch start shared by the statement budget.
  pub(crate) batch_started: Instant,
  /// Connection or per-session kill token.
  pub(crate) abort: &'a AbortToken,
  /// Output slot recording the allowed prefix length after screening.
  pub(crate) allowed_out: &'a mut usize,
}

/// Inputs of one [`PipelineWriteExecutor::exec`] run.
pub(crate) struct WriteBatchExecReq<'a> {
  /// Absorbed plain-`SET` frame run.
  pub(crate) batch: &'a mut CoreWriteBatcher,
  /// Reply buffer receiving the encoded answers.
  pub(crate) out: &'a mut LocalBufMut,
  /// Monotonic batch start shared by the statement budget.
  pub(crate) batch_started: Instant,
  /// Connection or per-session kill token.
  pub(crate) abort: &'a AbortToken,
  /// Output slot recording the allowed prefix length after screening.
  pub(crate) allowed_out: &'a mut usize,
}

/// Stored-read pipeline executor over one absorbed point-read run.
pub(crate) struct PipelineBatchExecutor;

impl PipelineBatchExecutor {
  /// Projects one absorbed read run through one store snapshot.
  ///
  /// Every answered frame keeps its standalone contract: the unified ACL gate,
  /// key access stamps, monitor stream, exact TTL/PTTL rounding and `WRONGTYPE`
  /// semantics. A storage failure or conflict of the whole run rolls every
  /// staged reply back, so the caller replays the frames through the normal
  /// dispatcher, which owns the retry and abort semantics.
  ///
  /// # Errors
  ///
  /// Returns a fatal reply-encoding failure or CPU limit breach.
  pub(crate) async fn exec<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static>(
    server: &ValkeyServer<B, W, P>,
    session: &mut ValkeySession,
    req: BatchExecReq<'_>,
  ) -> Result<BatchOutcome> {
    let BatchExecReq {
      batch,
      out,
      batch_started,
      abort,
      allowed_out,
    } = req;
    let reply_mark = out.len();
    let org_id = session.data_scope();
    let db_id = session.db_id;
    let backend = &server.backend;
    let rollback_all = |out: &mut LocalBufMut| out.truncate(reply_mark);
    let ScreenedBatch { allowed, deny_at } = screen_batch(session, &batch.frame_li, is_read_frame);
    *allowed_out = allowed;
    if allowed == 0 {
      let Some(hit) = deny_at else {
        return Ok(BatchOutcome::default());
      };
      server.acl_log_record_with(session, hit.deny.reason, "toplevel", &hit.object);
      put_deny_reply(out, &batch.frame_li[hit.at][0], hit.deny.reason)?;
      return Ok(BatchOutcome {
        answered: 0,
        denied: 1,
        cpu_limited: 0,
      });
    }
    cpu::checkpoint().map_err(Error::Base)?;
    if backend.ensure_db(org_id, db_id, false).await.is_err() {
      rollback_all(out);
      return Ok(BatchOutcome::default());
    }
    let Ok(store) = backend.open(org_id, db_id) else {
      rollback_all(out);
      return Ok(BatchOutcome::default());
    };
    cpu::checkpoint().map_err(Error::Base)?;
    let cmd_li: Vec<BatchReadCmd<'_>> = batch.frame_li[..allowed]
      .iter()
      .filter_map(|frame| parse_read_cmd(frame))
      .collect();
    if cmd_li.len() != allowed {
      rollback_all(out);
      return Ok(BatchOutcome::default());
    }
    let budget = session.statement_budget(batch_started);
    let val_li = match guarded(store.read_batch_typed(&cmd_li), budget, abort).await {
      Ok(val_li) => val_li,
      Err(GuardedError::Inner(StoreError::Base(BaseError::CpuLimit))) => {
        rollback_all(out);
        return Err(Error::Base(BaseError::CpuLimit));
      }
      Err(_) => {
        rollback_all(out);
        return Ok(BatchOutcome::default());
      }
    };
    if let Err(err) = cpu::checkpoint() {
      rollback_all(out);
      return Err(Error::Base(err));
    }
    if val_li
      .iter()
      .any(|val| matches!(val, Err(err) if store_conflict(err)))
    {
      rollback_all(out);
      return Ok(BatchOutcome::default());
    }
    if val_li
      .iter()
      .any(|val| matches!(val, Err(StoreError::Base(BaseError::CpuLimit))))
    {
      rollback_all(out);
      return Err(Error::Base(BaseError::CpuLimit));
    }
    let mut sink = ReplySink::wire(out, session.version);
    let mut replied = 0_usize;
    let mut cpu_limited = 0_usize;
    for (idx, val) in val_li.into_iter().enumerate() {
      if cpu::checkpoint().is_err() {
        let rest = allowed.saturating_sub(idx);
        for _ in 0..rest {
          sink.error_body(CPU_LIMIT_ERR_BODY)?;
        }
        cpu_limited = rest;
        break;
      }
      put_batch_read_val(&mut sink, val)?;
      replied = idx + 1;
    }
    sink.end()?;
    drop(sink);
    // Feed `MONITOR` and LRU touch stamps only after the batched read
    // succeeded without rollback so replayed runs never double-emit monitor lines.
    record_batch_side_effects(server, session, &batch.frame_li[..replied]);
    if cpu_limited > 0 {
      return Ok(BatchOutcome {
        answered: replied,
        denied: 0,
        cpu_limited,
      });
    }
    let mut denied = 0;
    if let Some(hit) = deny_at {
      server.acl_log_record_with(session, hit.deny.reason, "toplevel", &hit.object);
      put_deny_reply(out, &batch.frame_li[hit.at][0], hit.deny.reason)?;
      denied = 1;
    }
    Ok(BatchOutcome {
      answered: replied,
      denied,
      cpu_limited: 0,
    })
  }
}

/// Stored-write pipeline executor over one absorbed plain-`SET` run.
pub(crate) struct PipelineWriteExecutor;

impl PipelineWriteExecutor {
  /// Commits one absorbed plain-`SET` run atomically through [`ValkeyStore::mset_with_hook`].
  ///
  /// Preserves ACL checks, `WATCH` stamp bumps, `SearchHook` index cleanup,
  /// replication `WriteCommitLog` watermarks, logical payload byte accounting,
  /// `MONITOR` and `KeyAccess` stamps. On any pre-commit conflict or abort the
  /// reply buffer rolls back to `reply_mark` and returns zero replied frames so
  /// the caller replays every frame individually through the normal dispatcher.
  ///
  /// # Errors
  ///
  /// Returns a fatal reply-encoding failure, CPU limit breach, or committed
  /// lease-expiry error (which must not replay).
  pub(crate) async fn exec<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static>(
    server: &ValkeyServer<B, W, P>,
    session: &mut ValkeySession,
    req: WriteBatchExecReq<'_>,
  ) -> Result<BatchOutcome> {
    let WriteBatchExecReq {
      batch,
      out,
      batch_started,
      abort,
      allowed_out,
    } = req;
    let reply_mark = out.len();
    let org_id = session.data_scope();
    let db_id = session.db_id;
    let backend = &server.backend;
    let rollback_all = |out: &mut LocalBufMut| out.truncate(reply_mark);
    if server.repl.borrow().is_replica(org_id) {
      return Ok(BatchOutcome::default());
    }
    let ScreenedBatch { allowed, deny_at } =
      screen_batch(session, &batch.frame_li, is_plain_set_frame);
    *allowed_out = allowed;
    if allowed == 0 {
      let Some(hit) = deny_at else {
        return Ok(BatchOutcome::default());
      };
      server.acl_log_record_with(session, hit.deny.reason, "toplevel", &hit.object);
      put_deny_reply(out, &batch.frame_li[hit.at][0], hit.deny.reason)?;
      return Ok(BatchOutcome {
        answered: 0,
        denied: 1,
        cpu_limited: 0,
      });
    }
    cpu::checkpoint().map_err(Error::Base)?;
    if backend.ensure_db(org_id, db_id, true).await.is_err() {
      rollback_all(out);
      return Ok(BatchOutcome::default());
    }
    let Ok(store) = backend.open(org_id, db_id) else {
      rollback_all(out);
      return Ok(BatchOutcome::default());
    };
    let hook = SearchHook::new(Rc::clone(&store), backend.open_search(org_id, db_id));
    cpu::checkpoint().map_err(Error::Base)?;
    let pair_li: Vec<KeyValue> = batch.frame_li[..allowed]
      .iter()
      .map(|frame| (frame[1].clone(), frame[2].clone()))
      .collect();
    let budget = session.statement_budget(batch_started);
    let write_log = WriteCommitLog::new();
    match guarded(
      track_write_commit(
        Rc::clone(&write_log),
        store.mset_with_hook(&pair_li, false, &hook),
      ),
      budget,
      abort,
    )
    .await
    {
      Ok(_) => {}
      Err(GuardedError::Inner(StoreError::Base(BaseError::CpuLimit))) => {
        rollback_all(out);
        return Err(Error::Base(BaseError::CpuLimit));
      }
      Err(GuardedError::Inner(err @ StoreError::CommittedLeaseExpired)) => {
        session.record_write_li(&write_log.take());
        rollback_all(out);
        return Err(Error::Store(err));
      }
      Err(GuardedError::Aborted) => {
        rollback_all(out);
        return Err(Error::Base(BaseError::Canceled));
      }
      Err(_) => {
        rollback_all(out);
        return Ok(BatchOutcome::default());
      }
    };

    session.record_write_li(&write_log.take());
    {
      let mut watch = server.watch.borrow_mut();
      for (key, _) in &pair_li {
        watch.touch(org_id, db_id, key);
      }
    }

    let mut sink = ReplySink::wire(out, session.version);
    for _ in 0..allowed {
      sink.status(b"OK")?;
    }
    sink.end()?;
    drop(sink);

    record_batch_side_effects(server, session, &batch.frame_li[..allowed]);
    let mut denied = 0;
    if let Some(hit) = deny_at {
      server.acl_log_record_with(session, hit.deny.reason, "toplevel", &hit.object);
      put_deny_reply(out, &batch.frame_li[hit.at][0], hit.deny.reason)?;
      denied = 1;
    }
    Ok(BatchOutcome {
      answered: allowed,
      denied,
      cpu_limited: 0,
    })
  }
}
