//! `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` and the queue gate.
//!
//! A command received inside `MULTI` is validated first: a malformed or denied
//! command marks the transaction dirty and `EXEC` then answers `-EXECABORT`.
//! `EXEC` compares every watched snapshot stamp before replaying the queue, so
//! a key changed by another session, another core or a CDC event aborts the
//! commit with the dialect's null array.

use core::mem::take;
use std::rc::Rc;

use anydb_base::{DatabaseId, Error as BaseError, GuardedError, cpu, guarded};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  CmdArg, CmdArgLi, CoreCmd, Error as ProtoError, RespVersion, SelectDb, command_spec,
  put_array_len, put_err_code, put_err_msg, put_error, put_null, put_ok, put_queued, put_simple,
};
use anydb_valkey_store::{
  BatchReadCmd, DbMapEntry, Error as StoreError, KeyValue, WriteCommitLog, enter_notify_mode,
  multi_txn_abort, multi_txn_has_mutations, multi_txn_lost, track_write_commit, with_multi_txn,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;

use crate::{
  acl::{AclCatFlags, command_category_li},
  cmd_table::{CmdId, PubSubRoute, RouteFlag, RouteKind, TxnRoute, resolve},
  command::{Parsed, SessionControl},
  command_acl::{put_parse_error, sanitize_reply_text},
  command_store::{
    CMD_CONFLICT_RETRY, OOM_ERR, conflict_backoff, conflict_retryable, notify::command_mode,
    store_conflict,
  },
  error::{Error, Result},
  reply::store_err_body,
  search_hook::SearchHook,
  server::ValkeyServer,
  session::ValkeySession,
  squash::{
    encode_batch_read_reply, is_plain_set_frame, parse_read_cmd, record_batch_side_effects,
    screen_read_prefix, screen_write_prefix,
  },
};

/// Hard bound on commands one `MULTI` transaction may queue.
const MULTI_QUEUE_MAX_CMD: usize = 1_024;
/// Hard bound on argument bytes one `MULTI` transaction may queue.
const MULTI_QUEUE_MAX_BYTE: usize = 16 * 1024 * 1024;
/// Error body written when a replay or commit step exhausts the CPU budget.
const CPU_LIMIT_MSG: &[u8] = b"CPU time limit exceeded";
/// Error reply prefix produced by the base CPU budget error display.
const CPU_LIMIT_QUERY_PREFIX: &[u8] = b"-ERR query CPU time limit exceeded";
/// Error reply prefix written by this replay path.
const CPU_LIMIT_PREFIX: &[u8] = b"-ERR CPU time limit exceeded";

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Rejects or queues one command received inside `MULTI`.
  pub(crate) fn cmd_queue(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Parsed {
      name, core, list, ..
    } = parsed;
    let sub = if resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::CONTAINER)) {
      list.rest().first().map(CmdArg::as_bytes)
    } else {
      None
    };
    if command_category_li(name, sub).is_empty() {
      session.txn.dirty = true;
      put_err_msg(out, b"unknown command")?;
      return Ok(SessionControl::Continue);
    }
    if resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::NO_MULTI)) {
      session.txn.dirty = true;
      put_no_multi_error(out, name)?;
      return Ok(SessionControl::Continue);
    }
    if !arity_ok(name, list.len()) {
      session.txn.dirty = true;
      put_parse_error(out, name, &ProtoError::Arity)?;
      return Ok(SessionControl::Continue);
    }
    // Argument syntax is parsed at replay time, matching Valkey: a command
    // that passes the queue-time arity gate is queued even when its arguments
    // are malformed, and `EXEC` answers that element with a runtime error.
    // The unified invocation gate already evaluated the full command ACL
    // before this command reached the queue, using the same transaction
    // database, so only `EXEC` re-evaluates it again at replay time.
    // A queued `SELECT` names its own destination; the unified check above
    // already validated that argument. The reached database only has to be
    // recorded so `EXEC` replays the queue in wire order.
    let select_db = match &core {
      Ok(CoreCmd::Select(arg)) => Some(arg.db),
      _ => None,
    };
    if let Some(SelectDb::Index(db_raw)) = select_db
      && self.backend.db_in_range(db_raw)
    {
      session.transaction_db_id = Some(DatabaseId::new(db_raw));
    }
    let arg_byte = arg_li.iter().map(Vec::len).sum::<usize>();
    if session.txn.queue_li.len() >= MULTI_QUEUE_MAX_CMD
      || session.txn.queue_byte.saturating_add(arg_byte) > MULTI_QUEUE_MAX_BYTE
    {
      // An unbounded queue is a memory exhaustion vector: the client controls
      // both the count and the payload. Exceeding either bound aborts the
      // transaction and releases every queued buffer.
      session.txn.clear();
      session.txn.dirty = true;
      put_err_msg(out, b"MULTI queue exceeded the configured limit")?;
      return Ok(SessionControl::Continue);
    }
    session.txn.queue_byte = session.txn.queue_byte.saturating_add(arg_byte);
    session.txn.queue_li.push(arg_li.to_vec());
    put_queued(out)?;
    Ok(SessionControl::Continue)
  }

  /// Serves `EXEC` and replays the queued commands atomically in one transaction.
  pub(crate) async fn cmd_exec(
    &self,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let dirty = session.txn.dirty;
    let queue_li = take(&mut session.txn.queue_li);
    let exec_start_db = session.db_id;
    session.in_multi = false;
    // `EXEC` keeps the database of the final replayed `SELECT`; clearing both
    // captured values makes the following `DISCARD` a no-op.
    session.transaction_start_db_id = None;
    session.transaction_db_id = None;
    if dirty {
      session.txn.clear();
      put_err_code(
        out,
        b"EXECABORT",
        b"Transaction discarded because of previous errors.",
      )?;
      return Ok(SessionControl::Continue);
    }
    let watch_li = session.txn.watch_li.clone();
    if session.org_id().get() == 0 {
      if self.watch_changed_in_txn(None, &watch_li).await? {
        session.txn.clear();
        put_watch_null(session.version, out)?;
        return Ok(SessionControl::Continue);
      }
      session.txn.clear();
      put_array_len(out, Some(queue_li.len()))?;
      let mut close = false;
      for (index, owned) in queue_li.iter().enumerate() {
        if let Err(err) = cpu::checkpoint() {
          let message = err.to_string();
          for _ in index..queue_li.len() {
            put_err_msg(out, message.as_bytes())?;
          }
          break;
        }
        if self.dispatch_owned(session, owned, out, abort).await? == SessionControl::Close {
          close = true;
        }
      }
      return Ok(if close {
        SessionControl::Close
      } else {
        SessionControl::Continue
      });
    }

    let mut attempt = 0_u32;
    loop {
      if session.db_id != exec_start_db {
        session.select(exec_start_db.get());
      }
      let store = self.backend.open(session.data_scope(), session.db_id)?;
      let txn = store.begin_standalone_txn().await?;
      if self.watch_changed_in_txn(Some(&txn), &watch_li).await? {
        session.txn.clear();
        put_watch_null(session.version, out)?;
        return Ok(SessionControl::Continue);
      }
      let (exec_res, batch) = with_multi_txn(txn, async {
        let mut reply_li: Vec<LocalBufMut> = Vec::with_capacity(queue_li.len());
        let mut close = false;
        let mut cpu_aborted = false;
        let mut mid_err_abort = false;
        let mut index = 0_usize;
        while index < queue_li.len() {
          if cpu::checkpoint().is_err() {
            cpu_aborted = true;
            for _ in index..queue_li.len() {
              push_err_reply(&mut reply_li, CPU_LIMIT_MSG)?;
            }
            multi_txn_abort::<B>();
            break;
          }
          let had_writes = multi_txn_has_mutations::<B>();
          if parse_read_cmd(&queue_li[index]).is_some() {
            let allowed = screen_read_prefix(session, &queue_li[index..]);
            if allowed > 0 {
              let org_id = session.data_scope();
              let db_id = session.db_id;
              self.backend.ensure_db(org_id, db_id, false).await?;
              let seg_store = self.backend.open(org_id, db_id)?;
              let cmd_li: Vec<BatchReadCmd<'_>> = queue_li[index..index + allowed]
                .iter()
                .filter_map(|frame| parse_read_cmd(frame))
                .collect();
              let budget = session.statement_budget(session.batch_now());
              let res = guarded(seg_store.read_batch_typed(&cmd_li), budget, abort).await;
              match res {
                Ok(val_li) => {
                  if cpu::checkpoint().is_err() {
                    cpu_aborted = true;
                    push_cpu_batch_replies(&mut reply_li, allowed)?;
                    for _ in index + allowed..queue_li.len() {
                      push_err_reply(&mut reply_li, CPU_LIMIT_MSG)?;
                    }
                    multi_txn_abort::<B>();
                    break;
                  }
                  let mut seg_reply_li = Vec::with_capacity(allowed);
                  for val in val_li {
                    let mut item_out = LocalBufMut::new();
                    encode_batch_read_reply(session.version, &mut item_out, val)?;
                    seg_reply_li.push(item_out);
                  }
                  if multi_txn_lost::<B>() {
                    multi_txn_abort::<B>();
                    if had_writes {
                      mid_err_abort = true;
                    } else {
                      reply_li.extend(seg_reply_li);
                      push_execabort_rest(&mut reply_li, queue_li.len(), index + allowed)?;
                    }
                    break;
                  }
                  reply_li.extend(seg_reply_li);
                  record_batch_side_effects(self, session, &queue_li[index..index + allowed]);
                  record_replay_tracking(self, session, &queue_li[index..index + allowed]).await;
                  index += allowed;
                  continue;
                }
                Err(GuardedError::Inner(StoreError::Base(BaseError::CpuLimit))) => {
                  cpu_aborted = true;
                  push_cpu_batch_replies(&mut reply_li, allowed)?;
                  for _ in index + allowed..queue_li.len() {
                    push_err_reply(&mut reply_li, CPU_LIMIT_MSG)?;
                  }
                  multi_txn_abort::<B>();
                  break;
                }
                Err(GuardedError::Aborted) => {
                  multi_txn_abort::<B>();
                  return Err(Error::Base(BaseError::Canceled));
                }
                Err(GuardedError::Expired(_)) => {
                  for _ in 0..allowed {
                    push_err_reply(&mut reply_li, b"statement timeout")?;
                  }
                  index += allowed;
                  continue;
                }
                Err(GuardedError::Inner(err)) if store_conflict(&err) => {
                  multi_txn_abort::<B>();
                  return Err(Error::Store(err));
                }
                Err(GuardedError::Inner(err)) => {
                  let body = store_err_body(err);
                  for _ in 0..allowed {
                    push_raw_err_reply(&mut reply_li, &body)?;
                  }
                  index += allowed;
                  continue;
                }
              }
            }
          }
          if is_plain_set_frame(&queue_li[index])
            && !self.repl.borrow().is_replica(session.data_scope())
          {
            let allowed = screen_write_prefix(session, &queue_li[index..]);
            if allowed > 0 {
              let org_id = session.data_scope();
              let db_id = session.db_id;
              self.backend.ensure_db(org_id, db_id, true).await?;
              if self.backend.core.notify_enabled() {
                self.ensure_notify_sink();
              }
              let _notify_guard = self
                .backend
                .core
                .notify_enabled()
                .then(|| command_mode(b"SET"))
                .flatten()
                .map(enter_notify_mode);
              let seg_store = self.backend.open(org_id, db_id)?;
              let hook = SearchHook::new(
                Rc::clone(&seg_store),
                self.backend.open_search(org_id, db_id),
              );
              let pair_li: Vec<KeyValue> = queue_li[index..index + allowed]
                .iter()
                .map(|frame| (frame[1].clone(), frame[2].clone()))
                .collect();
              let budget = session.statement_budget(session.batch_now());
              let res = guarded(
                seg_store.mset_with_hook(&pair_li, false, &hook),
                budget,
                abort,
              )
              .await;
              match res {
                Ok(_) => {
                  {
                    let mut watch = self.watch.borrow_mut();
                    for (key, _) in &pair_li {
                      watch.touch(org_id, db_id, key);
                    }
                  }
                  if cpu::checkpoint().is_err() {
                    cpu_aborted = true;
                    push_cpu_batch_replies(&mut reply_li, allowed)?;
                    for _ in index + allowed..queue_li.len() {
                      push_err_reply(&mut reply_li, CPU_LIMIT_MSG)?;
                    }
                    multi_txn_abort::<B>();
                    break;
                  }
                  let mut seg_reply_li = Vec::with_capacity(allowed);
                  for _ in 0..allowed {
                    let mut item_out = LocalBufMut::new();
                    put_ok(&mut item_out)?;
                    seg_reply_li.push(item_out);
                  }
                  if multi_txn_lost::<B>() {
                    multi_txn_abort::<B>();
                    if had_writes {
                      mid_err_abort = true;
                    } else {
                      reply_li.extend(seg_reply_li);
                      push_execabort_rest(&mut reply_li, queue_li.len(), index + allowed)?;
                    }
                    break;
                  }
                  reply_li.extend(seg_reply_li);
                  record_batch_side_effects(self, session, &queue_li[index..index + allowed]);
                  record_replay_tracking(self, session, &queue_li[index..index + allowed]).await;
                  index += allowed;
                  continue;
                }
                Err(GuardedError::Inner(StoreError::Base(BaseError::CpuLimit))) => {
                  cpu_aborted = true;
                  push_cpu_batch_replies(&mut reply_li, allowed)?;
                  for _ in index + allowed..queue_li.len() {
                    push_err_reply(&mut reply_li, CPU_LIMIT_MSG)?;
                  }
                  multi_txn_abort::<B>();
                  break;
                }
                Err(GuardedError::Aborted) => {
                  multi_txn_abort::<B>();
                  return Err(Error::Base(BaseError::Canceled));
                }
                Err(GuardedError::Expired(_)) => {
                  for _ in 0..allowed {
                    push_err_reply(&mut reply_li, b"statement timeout")?;
                  }
                  index += allowed;
                  continue;
                }
                Err(GuardedError::Inner(err)) if store_conflict(&err) => {
                  multi_txn_abort::<B>();
                  return Err(Error::Store(err));
                }
                Err(GuardedError::Inner(err)) => {
                  let body = if matches!(err, StoreError::Oom) {
                    OOM_ERR.to_vec()
                  } else {
                    store_err_body(err)
                  };
                  let mut seg_reply_li = Vec::with_capacity(allowed);
                  for _ in 0..allowed {
                    push_raw_err_reply(&mut seg_reply_li, &body)?;
                  }
                  if multi_txn_lost::<B>() {
                    multi_txn_abort::<B>();
                    if had_writes {
                      mid_err_abort = true;
                    } else {
                      reply_li.extend(seg_reply_li);
                      push_execabort_rest(&mut reply_li, queue_li.len(), index + allowed)?;
                    }
                    break;
                  }
                  reply_li.extend(seg_reply_li);
                  index += allowed;
                  continue;
                }
              }
            }
          }
          let owned = &queue_li[index];
          let mut item_out = LocalBufMut::new();
          let ctrl = match self
            .dispatch_owned(session, owned, &mut item_out, abort)
            .await
          {
            Ok(ctrl) => ctrl,
            Err(err) => {
              multi_txn_abort::<B>();
              return Err(err);
            }
          };
          if ctrl == SessionControl::Close {
            close = true;
          }
          if is_cpu_limit_reply(item_out.as_ref()) {
            cpu_aborted = true;
            reply_li.push(item_out);
            for _ in (index + 1)..queue_li.len() {
              push_err_reply(&mut reply_li, CPU_LIMIT_MSG)?;
            }
            multi_txn_abort::<B>();
            break;
          }
          if multi_txn_lost::<B>() {
            multi_txn_abort::<B>();
            if had_writes {
              mid_err_abort = true;
            } else {
              reply_li.push(item_out);
              push_execabort_rest(&mut reply_li, queue_li.len(), index + 1)?;
            }
            break;
          }
          reply_li.push(item_out);
          index += 1;
        }
        Ok((reply_li, close, cpu_aborted, mid_err_abort))
      })
      .await;

      let (reply_li, close, cpu_aborted, mid_err_aborted) = match exec_res {
        Ok(val) => val,
        Err(err) if conflict_retryable(&err) => {
          if !watch_li.is_empty() && self.watch_changed_in_txn(None, &watch_li).await? {
            session.txn.clear();
            put_watch_null(session.version, out)?;
            return Ok(SessionControl::Continue);
          }
          if attempt < CMD_CONFLICT_RETRY {
            attempt = attempt.saturating_add(1);
            conflict_backoff(attempt).await;
            continue;
          }
          session.txn.clear();
          return Err(err);
        }
        Err(err) => {
          session.txn.clear();
          return Err(err);
        }
      };

      if mid_err_aborted {
        session.txn.clear();
        put_err_code(
          out,
          b"EXECABORT",
          b"Transaction discarded because of previous errors.",
        )?;
        return Ok(if close {
          SessionControl::Close
        } else {
          SessionControl::Continue
        });
      }

      if cpu_aborted {
        session.txn.clear();
        put_array_len(out, Some(reply_li.len()))?;
        for item_out in reply_li {
          out.put_slice(item_out.as_ref());
        }
        return Ok(if close {
          SessionControl::Close
        } else {
          SessionControl::Continue
        });
      }

      let shared_lock_li = self.collect_watch_shared_lock_li(&watch_li);
      let write_log = WriteCommitLog::new();
      let commit_res = track_write_commit(
        Rc::clone(&write_log),
        store.commit_multi_txn(batch, shared_lock_li),
      )
      .await;
      session.record_write_li(&write_log.take());
      match commit_res {
        Ok(_) => {
          session.txn.clear();
          put_array_len(out, Some(reply_li.len()))?;
          for item_out in reply_li {
            out.put_slice(item_out.as_ref());
          }
          return Ok(if close {
            SessionControl::Close
          } else {
            SessionControl::Continue
          });
        }
        Err(err) if store_conflict(&err) => {
          if !watch_li.is_empty() && self.watch_changed_in_txn(None, &watch_li).await? {
            session.txn.clear();
            put_watch_null(session.version, out)?;
            return Ok(SessionControl::Continue);
          }
          if attempt < CMD_CONFLICT_RETRY {
            attempt = attempt.saturating_add(1);
            conflict_backoff(attempt).await;
            continue;
          }
          session.txn.clear();
          return Err(Error::Store(err));
        }
        Err(err) if store_cpu_limit(&err) => {
          // The commit checkpoint rejected the batch before any row landed, so
          // dropping the transaction rolls back every staged mutation. Reply
          // like the script path and keep the connection usable.
          session.txn.clear();
          put_err_msg(out, CPU_LIMIT_MSG)?;
          return Ok(SessionControl::Continue);
        }
        Err(err) => {
          session.txn.clear();
          return Err(Error::Store(err));
        }
      }
    }
  }

  /// Serves `DISCARD`.
  pub(crate) fn cmd_discard(
    &self,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if !session.in_multi {
      put_err_msg(out, b"DISCARD without MULTI")?;
      return Ok(SessionControl::Continue);
    }
    session.in_multi = false;
    session.txn.clear();
    // A queued `SELECT` never changed the session outside `EXEC`, so restoring
    // the captured database is a no-op that also guards any future queue-time
    // selection change.
    if let Some(db_id) = session.transaction_start_db_id.take() {
      session.select(db_id.get());
    }
    session.transaction_db_id = None;
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Serves `WATCH key [key ...]`.
  pub(crate) async fn cmd_watch(
    &self,
    session: &mut ValkeySession,
    list: &CmdArgLi<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let key_li = list.rest();
    if key_li.is_empty() {
      put_parse_error(out, b"WATCH", &ProtoError::Arity)?;
      return Ok(SessionControl::Continue);
    }
    // `dispatch_command` evaluated the full ACL of this `WATCH` invocation
    // before it reached this handler.
    let org_id = session.data_scope();
    let owned_li: Vec<Vec<u8>> = key_li.iter().map(|key| key.as_bytes().to_vec()).collect();
    // Prime the physical map before the snapshot so the observed versions come
    // from the same physical database a later `EXEC` will read. The reserved
    // system org owns no data keyspace and has no map row to resolve.
    let entry = if org_id.get() != 0 {
      self.backend.ensure_db(org_id, session.db_id, false).await?
    } else {
      DbMapEntry::identity(session.db_id.get())
    };
    let snap_li = self
      .load_watch_snapshot_li(org_id, session.db_id, None, &owned_li)
      .await?;
    for (key, snapshot) in owned_li.iter().zip(snap_li) {
      session
        .txn
        .watch(org_id, session.db_id, key, snapshot, entry);
    }
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Serves `RESET` by clearing every open session surface.
  pub(crate) fn cmd_reset(
    &self,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    session.in_multi = false;
    session.txn.clear();
    session.transaction_start_db_id = None;
    session.transaction_db_id = None;
    session.pubsub.detach_all();
    session.subscribed = false;
    session.tracking.disable();
    session.set_version(RespVersion::Resp2);
    session.select(0);
    session.client_name = None;
    session.read_only = false;
    put_simple(out, b"RESET")?;
    Ok(SessionControl::Continue)
  }
}

/// Appends one `-ERR <msg>` reply buffer.
fn push_err_reply(reply_li: &mut Vec<LocalBufMut>, msg: &[u8]) -> Result<()> {
  let mut err_buf = LocalBufMut::new();
  put_err_msg(&mut err_buf, msg)?;
  reply_li.push(err_buf);
  Ok(())
}

/// Appends one raw error body prefixed with `-`.
fn push_raw_err_reply(reply_li: &mut Vec<LocalBufMut>, body: &[u8]) -> Result<()> {
  let mut err_buf = LocalBufMut::new();
  put_error(&mut err_buf, body)?;
  reply_li.push(err_buf);
  Ok(())
}

/// Appends `EXECABORT` replies for every unfilled queue slot.
fn push_execabort_rest(
  reply_li: &mut Vec<LocalBufMut>,
  queue_len: usize,
  from: usize,
) -> Result<()> {
  for _ in from..queue_len {
    let mut err_buf = LocalBufMut::new();
    put_err_code(
      &mut err_buf,
      b"EXECABORT",
      b"Transaction discarded because of previous errors.",
    )?;
    reply_li.push(err_buf);
  }
  Ok(())
}

/// Appends the CPU-limit replies of one aborted batch segment.
fn push_cpu_batch_replies(reply_li: &mut Vec<LocalBufMut>, count: usize) -> Result<()> {
  if count == 0 {
    return Ok(());
  }
  let msg = BaseError::CpuLimit.to_string();
  let mut first = LocalBufMut::new();
  put_err_msg(&mut first, msg.as_bytes())?;
  reply_li.push(first);
  for _ in 1..count {
    push_err_reply(reply_li, CPU_LIMIT_MSG)?;
  }
  Ok(())
}

/// Marks tracking keys of one replayed batch after successful execution.
async fn record_replay_tracking<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static>(
  server: &ValkeyServer<B, W, P>,
  session: &ValkeySession,
  frame_li: &[Vec<Vec<u8>>],
) {
  for frame in frame_li {
    let Some(name) = frame.first() else {
      continue;
    };
    let view: Vec<CmdArg<'_>> = frame
      .iter()
      .map(|raw| CmdArg::Borrowed(raw.as_slice()))
      .collect();
    let list = CmdArgLi::from_arg_li(view);
    server.tracking_after_command(session, name, &list).await;
  }
}

/// Writes the `EXEC` abort null reply for the negotiated RESP version.
fn put_watch_null(version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
  match version {
    RespVersion::Resp2 => put_array_len(out, None)?,
    RespVersion::Resp3 => put_null(out, RespVersion::Resp3)?,
  }
  Ok(())
}

/// Writes the rejection of one command that cannot be queued.
fn put_no_multi_error(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  let name = sanitize_reply_text(name);
  let mut msg = Vec::with_capacity(name.len() + 32);
  msg.extend_from_slice(&name);
  msg.extend_from_slice(b" is not allowed in transactions");
  put_err_msg(out, &msg)?;
  Ok(())
}

/// Whether one encoded replay reply reports the execution CPU budget error.
fn is_cpu_limit_reply(raw: &[u8]) -> bool {
  raw.starts_with(CPU_LIMIT_PREFIX) || raw.starts_with(CPU_LIMIT_QUERY_PREFIX)
}

/// Whether one store commit failure is the execution CPU budget error.
fn store_cpu_limit(err: &StoreError) -> bool {
  matches!(err, StoreError::Base(BaseError::CpuLimit))
}

/// Whether one known command carries a plausible argument count.
///
/// The route kind classifies every routed command; an unrouted name falls
/// back to its catalogue category.
fn arity_ok(name: &[u8], len: usize) -> bool {
  match resolve(name).map(|route| route.kind) {
    Some(RouteKind::Echo) => len == 2,
    Some(RouteKind::Txn(TxnRoute::Watch)) => len >= 2,
    Some(RouteKind::Txn(_) | RouteKind::Reset | RouteKind::ReadOnly | RouteKind::ReadWrite) => {
      len == 1
    }
    Some(RouteKind::PubSub(
      PubSubRoute::Subscribe
      | PubSubRoute::PSubscribe
      | PubSubRoute::SSubscribe
      | PubSubRoute::Introspect,
    )) => len >= 2,
    Some(RouteKind::PubSub(PubSubRoute::Publish | PubSubRoute::SPublish)) => len == 3,
    Some(RouteKind::PubSub(
      PubSubRoute::Unsubscribe | PubSubRoute::PUnsubscribe | PubSubRoute::SUnsubscribe,
    )) => true,
    Some(RouteKind::Data(CmdId::Dbsize)) => len == 1,
    _ => {
      if let Some(spec) = command_spec(name) {
        return spec.accepts_arg_cnt(len);
      }
      let category_li = command_category_li(name, None);
      if category_li.contains(AclCatFlags::READ)
        || category_li.contains(AclCatFlags::WRITE)
        || category_li.contains(AclCatFlags::KEYSPACE)
      {
        return len >= 2;
      }
      len >= 1
    }
  }
}
