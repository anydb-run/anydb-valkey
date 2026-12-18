//! RESP command dispatch over one authenticated or pending Valkey session.
//!
//! The connection and introspection commands (`SELECT`, `PING`, `ACL`,
//! `CLIENT`, `COMMAND`, `INFO`) are served here, while `HELLO` and `AUTH` live
//! in [`crate::command_auth`]. Every data command passes through the compiled
//! [`AclPolicy`] first, so a database, command, key or channel denial yields
//! `-NOPERM` before the storage wave sees it.
//!
//! This layer also owns the transaction gate: `MULTI` queues commands,
//! `EXEC` replays them, and a subscribed RESP2 session is restricted to the
//! pub/sub and connection commands the dialect allows.

use core::{
  future::{Future, pending},
  pin::pin,
  result::Result as CoreResult,
};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, OrgId, RoleId, UsageSlice, UserId,
  cpu::{self, CpuMeter},
  now_ms,
};
use anydb_kv::{GcPd, KvClient};
use anydb_usage::HOUR_MS;
use anydb_valkey_proto::{
  AclCatFlags, CmdArg, CmdArgLi, CmdFlags, CoreCmd, ErrReply, Error as ProtoError, RespVersion,
  SelectDb, command_spec_sub, put_bulk, put_err_msg, put_err_reply, put_noauth, put_noperm, put_ok,
  put_pong, put_push_len,
};
use anydb_valkey_store::{Error as StoreError, storage_usage_log, track_storage_usage};
use hio::{Either, select, r#trait::RemoteWake};
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  AdminPlane,
  acl::{Deny, DenyReason, command_category_li, command_has_sub},
  cmd_table::{CmdRoute, RouteFlag, RouteKind, TxnRoute, resolve, route_text},
  command_acl::{Access, access, put_deny_reply, put_parse_error},
  command_store::{OOM_ERR, invocation_spec, replica_deny_cmd},
  error::{Error, Result},
  pubsub_command::put_subscribed_error,
  server::ValkeyServer,
  server_spi::{CommandUsage, UsageScope, byte_cnt, request_byte},
  session::ValkeySession,
  session_registry::PauseWait,
  storage_usage::convert_valkey_transition_li,
  tracking::begin_command,
};
mod invocation;
mod usage;
use invocation::{current_command, pause_block_kind, sub_of};
pub(crate) use invocation::{is_db_independent_cmd, put_arity_error, put_select_parse_error};

/// Native names are resolved only on dedicated management listeners.
const ADMIN_PREFIX: &[u8] = b"ANYDB.";
/// Bounded retries of one write after a database rotation raced its fence.
pub(crate) const DB_EPOCH_RETRY: u32 = 4;
/// Server version reported by `HELLO` and `INFO`.
pub(crate) const SERVER_VERSION: &str = "9.2.1";

/// Borrowed command arguments, reply sink and abort token of one invocation.
pub(crate) struct CommandIo<'a> {
  /// Decoded argument list.
  pub(crate) arg_li: &'a [Vec<u8>],
  /// Reply buffer.
  pub(crate) out: &'a mut LocalBufMut,
  /// Connection abort token.
  pub(crate) abort: &'a AbortToken,
}

/// How the active session loop continues after one command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionControl {
  /// Keep the connection open.
  Continue,
  /// Close the connection after the reply is written.
  Close,
  /// Hand the connection to the outbound replication stream loop.
  Replica,
}

/// One parsed command handed to the shared dispatch path.
pub(crate) struct Parsed<'a> {
  /// Command name.
  pub(crate) name: &'a [u8],
  /// Core command parse result.
  pub(crate) core: CoreResult<CoreCmd<'a>, ProtoError>,
  /// Argument list.
  pub(crate) list: &'a CmdArgLi<'a>,
  /// Perfect-hash route of `name`, resolved once at the dispatch entry.
  pub(crate) route: Option<CmdRoute>,
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves one decoded command argument list.
  ///
  /// # Errors
  ///
  /// Returns a fatal transport or reply-encoding failure; every command-level
  /// rejection is written as a RESP error and keeps the connection open.
  pub async fn execute(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    self
      .execute_until(session, CommandIo { arg_li, out, abort }, pending())
      .await
  }

  pub(crate) async fn execute_until(
    &self,
    session: &mut ValkeySession,
    io: CommandIo<'_>,
    stop: impl Future<Output = ()>,
  ) -> Result<SessionControl> {
    self.execute_until_with(session, io, stop, None).await
  }

  /// Serves one decoded command under the protocol request meter.
  pub(crate) async fn execute_until_metered(
    &self,
    session: &mut ValkeySession,
    io: CommandIo<'_>,
    stop: impl Future<Output = ()>,
    meter: &mut CpuMeter,
  ) -> Result<SessionControl> {
    self
      .execute_until_with(session, io, stop, Some(meter))
      .await
  }

  async fn execute_until_with(
    &self,
    session: &mut ValkeySession,
    mut io: CommandIo<'_>,
    stop: impl Future<Output = ()>,
    meter: Option<&mut CpuMeter>,
  ) -> Result<SessionControl> {
    if session
      .usage_sink
      .as_ref()
      .is_some_and(|sink| sink.is_closed())
    {
      return Err(Error::Base(BaseError::LimitExceeded(
        "usage collector unavailable",
      )));
    }
    let storage_log = storage_usage_log();
    let owner = session
      .identity
      .as_ref()
      .and_then(|identity| identity.user_id)
      .map(UserId::get);
    let result = track_storage_usage(
      owner,
      Rc::clone(&storage_log),
      Box::pin(self.execute_until_inner(session, &mut io, stop, meter)),
    )
    .await;
    let raw_transition_li: Vec<_> = storage_log.borrow_mut().drain(..).collect();
    let transition_li = convert_valkey_transition_li(&raw_transition_li);
    for transition in &transition_li {
      session.push_storage_transition(*transition);
    }
    if self.backend.has_storage_transition_tx() {
      self.backend.submit_storage_transition_li(transition_li);
    }
    // Publish the GC wake only after the command finished, so a drain woken
    // here observes every store row the command committed.
    self.notify_gc_wake();
    session.retry_usage().await?;
    result
  }

  async fn execute_until_inner(
    &self,
    session: &mut ValkeySession,
    io: &mut CommandIo<'_>,
    stop: impl Future<Output = ()>,
    pre_meter: Option<&mut CpuMeter>,
  ) -> Result<SessionControl> {
    let arg_li = io.arg_li;
    let abort = io.abort;
    let out = &mut *io.out;
    let mut stop = pin!(stop);
    let scope = session.usage_scope();
    let out_start = out.len();
    // A management auth attempt drops the previous authority before any
    // argument or text validation can reject the new credentials.
    self.reset_management_login_for_auth(session, arg_li).await;
    // A per-core `CLIENT PAUSE` window holds matching commands before they
    // touch the store or the transaction queue, while still honoring the
    // statement budget and both listener shutdown and connection kill signals.
    if self.active.has_pause()
      && let Some(need_write) = pause_block_kind(session, arg_li)
    {
      match self
        .active
        .await_pause(
          need_write,
          session.effective.statement_ms,
          abort,
          stop.as_mut(),
        )
        .await
      {
        PauseWait::Ready => {}
        PauseWait::Canceled => return Err(Error::Base(BaseError::Canceled)),
        PauseWait::TimedOut => {
          put_err_msg(out, b"statement timeout")?;
          let reply_byte = byte_cnt(out.len().saturating_sub(out_start));
          let cpu_ns = pre_meter.as_deref().map_or(0, CpuMeter::used_ns);
          session.charge_command(
            scope,
            CommandUsage {
              net_byte: request_byte(arg_li).saturating_add(reply_byte),
              cpu_ns,
              ..CommandUsage::default()
            },
          );
          return Ok(SessionControl::Continue);
        }
      }
    }
    let mut local_meter;
    let meter = if let Some(meter) = pre_meter {
      meter
    } else {
      let limit = if let Some(login) = &session.identity {
        let resolve = self
          .cpu_policy
          .resolve(login.org_id, login.role_id, login.user_id);
        match select(stop.as_mut(), resolve).await {
          Either::Left(()) => return Err(Error::Base(BaseError::Canceled)),
          Either::Right(Ok(limit)) => limit,
          Either::Right(Err(_)) => {
            if session.in_multi {
              session.txn.dirty = true;
            }
            put_err_msg(out, b"CPU group policy unavailable")?;
            let reply_byte = byte_cnt(out.len().saturating_sub(out_start));
            session.charge_command(
              scope,
              CommandUsage {
                net_byte: request_byte(arg_li).saturating_add(reply_byte),
                ..CommandUsage::default()
              },
            );
            return Ok(SessionControl::Continue);
          }
        }
      } else {
        None
      };
      local_meter = CpuMeter::new(limit);
      &mut local_meter
    };
    let mut usage = CommandUsage::default();
    // Cancel inside the meter so a disconnected client still pays for completed polls.
    let result = meter
      .track(select(
        stop,
        self.execute_inner(session, arg_li, out, abort, &mut usage),
      ))
      .await;
    let result = match result {
      Ok(Either::Left(())) => Err(Error::Base(BaseError::Canceled)),
      Ok(Either::Right(outcome)) => outcome,
      Err(err) => Err(Error::from(err)),
    };
    let reply_byte = byte_cnt(out.len().saturating_sub(out_start));
    usage.cpu_ns = meter.used_ns();
    usage.net_byte = request_byte(arg_li).saturating_add(reply_byte);
    session.charge_command(scope, usage);
    result
  }

  async fn execute_inner(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
    usage: &mut CommandUsage,
  ) -> Result<SessionControl> {
    let org_id = session.data_scope();
    let version = session.version;
    let subscribed = session.pubsub.has_any();
    session.subscribed = subscribed;
    session
      .pubsub
      .attach(&self.pubsub, session.client_id, org_id, version, subscribed);
    self.sync_tracking(session);
    session.txn.attach_store(&self.watch);
    self.pump_mesh();
    let version = session.version;
    session.pubsub.drain(version, out)?;
    if self.auth.admin_plane != AdminPlane::Business
      && let Some((name, param_li)) = arg_li.split_first()
    {
      if name
        .get(..ADMIN_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(ADMIN_PREFIX))
      {
        session.last_cmd_ms = now_ms();
        session.current_cmd = current_command(name, None, None);
        Box::pin(self.admin_command(session, name, param_li, out)).await?;
        return Ok(SessionControl::Continue);
      }
      if Box::pin(self.management_command(session, arg_li, out, abort)).await? {
        return Ok(SessionControl::Continue);
      }
    }
    let cmd_arg_li: Vec<CmdArg<'_>> = arg_li
      .iter()
      .map(|raw| CmdArg::Borrowed(raw.as_slice()))
      .collect();
    let list = CmdArgLi::from_arg_li(cmd_arg_li);
    let Some(name) = list.name() else {
      return Ok(SessionControl::Continue);
    };
    begin_command(
      &mut session.tracking.cfg,
      name.eq_ignore_ascii_case(b"CLIENT"),
      session.in_multi,
    );
    // One perfect-hash probe resolves the plane, the ACL category and the
    // behaviour flags every gate below reads.
    let route = resolve(name);
    session.last_cmd_ms = now_ms();
    session.current_cmd = current_command(name, route, Some(&list));
    if matches!(
      &route,
      Some(CmdRoute {
        kind: RouteKind::Quit,
        ..
      })
    ) {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    let core = list.parse_core();
    if access(session, name, core.as_ref().ok()) == Access::NoAuth {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    }
    if self.check_invocation(session, name, route, &list, out)? {
      if session.in_multi {
        session.txn.dirty = true;
      }
      return Ok(SessionControl::Continue);
    }
    let sub_ok = route.is_some_and(|route| route.flag.contains(RouteFlag::SUB_OK));
    if version == RespVersion::Resp2 && session.subscribed && !sub_ok {
      put_subscribed_error(out, name)?;
      return Ok(SessionControl::Continue);
    }
    if let Err(err) = cpu::checkpoint() {
      put_err_msg(out, err.to_string().as_bytes())?;
      return Ok(SessionControl::Continue);
    }
    let cmd_arg_li = match arg_li.get(1..) {
      Some(rest) => rest,
      None => &[],
    };
    if self.repl.borrow().is_replica(session.data_scope()) && replica_deny_cmd(name, cmd_arg_li) {
      if session.in_multi {
        session.txn.dirty = true;
      }
      put_err_reply(out, ErrReply::ReadOnly)?;
      return Ok(SessionControl::Continue);
    }
    // Only an authenticated command that passed the ACL and replica gates is
    // observable, so a denied invocation never feeds an org's monitor stream.
    if !session.in_multi {
      self.monitor_feed(session, list.arg_li());
    }
    if session.in_multi {
      let parsed = Parsed {
        name,
        core,
        list: &list,
        route,
      };
      let control = self
        .execute_in_multi(session, parsed, arg_li, out, abort)
        .await?;
      // A queued `PUBLISH` replayed by `EXEC` can feed this very session when
      // it is subscribed in RESP3, so the push frames flush before the reply.
      let version = session.version;
      session.pubsub.drain(version, out)?;
      return Ok(control);
    }
    match route.map(|route| route.kind) {
      Some(RouteKind::Txn(TxnRoute::Multi)) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        session.in_multi = true;
        session.txn.dirty = false;
        session.transaction_start_db_id = Some(session.db_id);
        session.transaction_db_id = Some(session.db_id);
        put_ok(out)?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Txn(TxnRoute::Exec)) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
        } else {
          put_err_msg(out, b"EXEC without MULTI")?;
        }
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Txn(TxnRoute::Discard)) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
        } else {
          put_err_msg(out, b"DISCARD without MULTI")?;
        }
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Txn(TxnRoute::Watch)) => {
        return self.cmd_watch(session, &list, out).await;
      }
      Some(RouteKind::Txn(TxnRoute::Unwatch)) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        session.txn.release_watch();
        put_ok(out)?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Reset) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_reset(session, out);
      }
      _ => {}
    }
    let parsed = Parsed {
      name,
      core,
      list: &list,
      route,
    };
    let control = Box::pin(self.dispatch_command(session, parsed, arg_li, out, abort)).await?;
    self.tracking_after_command(session, name, &list).await;
    session.subscribed = session.pubsub.has_any();
    self.pubsub.borrow_mut().refresh_client(
      session.client_id,
      session.data_scope(),
      session.version,
      session.subscribed,
    );
    let cat = command_category_li(name, sub_of(name, route, &list));
    let read_op = u64::from(cat.contains(AclCatFlags::READ));
    let write_op =
      u64::from(cat.contains(AclCatFlags::WRITE) || cat.contains(AclCatFlags::DANGEROUS));
    // CPU time and wire bytes belong to the outer command, including subcalls.
    usage.read_op = usage.read_op.saturating_add(read_op);
    usage.write_op = usage.write_op.saturating_add(write_op);
    let version = session.version;
    session.pubsub.drain(version, out)?;
    if let Some(monitor) = &session.monitor {
      monitor.drain(out)?;
    }
    Ok(control)
  }

  /// Handles one command received while `MULTI` is open.
  async fn execute_in_multi(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let name = parsed.name;
    match parsed.route.map(|route| route.kind) {
      Some(RouteKind::Quit) => {
        // `QUIT` closes at once even when a transaction is open, so it never
        // reaches the queue and never replays as an unknown command.
        put_ok(out)?;
        return Ok(SessionControl::Close);
      }
      Some(RouteKind::Txn(TxnRoute::Exec)) => {
        if parsed.list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return match Box::pin(self.cmd_exec(session, out, abort)).await {
          Err(Error::Store(StoreError::Oom)) => {
            put_err_msg(out, OOM_ERR)?;
            Ok(SessionControl::Continue)
          }
          other => other,
        };
      }
      Some(RouteKind::Txn(TxnRoute::Discard)) => {
        if parsed.list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_discard(session, out);
      }
      Some(RouteKind::Txn(TxnRoute::Multi)) => {
        put_err_msg(out, b"MULTI calls can not be nested")?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Txn(TxnRoute::Watch)) => {
        put_err_msg(out, b"WATCH inside MULTI is not allowed")?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Reset) => {
        if parsed.list.len() != 1 {
          session.txn.dirty = true;
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_reset(session, out);
      }
      _ => {}
    }
    self.cmd_queue(session, parsed, arg_li, out)
  }

  /// Serves one command that passed the authentication, dialect and
  /// transaction gates.
  pub(crate) async fn dispatch_command(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    raw_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let Parsed {
      name,
      core,
      list,
      route,
    } = parsed;
    match route.map(|route| route.kind) {
      Some(RouteKind::Slowlog) => return self.cmd_slowlog(session, list.rest(), out),
      Some(RouteKind::Monitor) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_monitor(session, out);
      }
      Some(RouteKind::ReplOut) => {
        return self
          .cmd_repl_outbound(session, name, list, out, abort)
          .await;
      }
      _ => {}
    }
    // Record every key this invocation names before the store sees it, so
    // `OBJECT IDLETIME` observes the access clock of the current core.
    self.touch_command_keys(session, name, list);
    match route.map(|route| route.kind) {
      Some(RouteKind::PubSub(_)) => {
        return self.cmd_pubsub(session, name, list, out).await;
      }
      Some(RouteKind::Txn(TxnRoute::Unwatch)) => {
        // A queued `UNWATCH` replays through this dispatcher from `EXEC`, so
        // the branch is required even though a top-level `UNWATCH` is served
        // earlier.
        session.txn.release_watch();
        put_ok(out)?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::ReplCtl) => return self.cmd_replicaof(session, list, out).await,
      Some(RouteKind::Role) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_role(session, out);
      }
      Some(RouteKind::ReadOnly) => {
        return self.cmd_read_mode(session, name, list, out, true);
      }
      Some(RouteKind::ReadWrite) => {
        return self.cmd_read_mode(session, name, list, out, false);
      }
      Some(RouteKind::Echo) => {
        match list.rest() {
          [msg] => put_bulk(out, Some(msg.as_bytes()))?,
          _ => put_arity_error(out, name)?,
        }
        return Ok(SessionControl::Continue);
      }
      _ => {}
    }
    let control = match core {
      Ok(CoreCmd::Hello(arg)) => Box::pin(self.cmd_hello(session, arg, out, abort)).await?,
      Ok(CoreCmd::Ping(arg)) => {
        if session.subscribed && session.version == RespVersion::Resp2 {
          // The RESP2 subscribed dialect carries PING as a two-element array;
          // RESP3 keeps the regular reply and uses push frames only for
          // messages, so it must never turn PING into an out-of-band push.
          put_push_len(out, session.version, 2)?;
          put_bulk(out, Some(b"pong"))?;
          put_bulk(out, Some(arg.msg.unwrap_or(&[])))?;
        } else {
          match arg.msg {
            Some(msg) => put_bulk(out, Some(msg))?,
            None => put_pong(out)?,
          }
        }
        SessionControl::Continue
      }
      Ok(CoreCmd::Auth(arg)) => Box::pin(self.cmd_auth(session, arg, out, abort)).await?,
      Ok(CoreCmd::Select(arg)) => {
        // The wire parser keeps the whole sparse `u64` range so the largest
        // identifier is selectable, while a negative index is reported as an
        // out-of-range database instead of a syntax error.
        let SelectDb::Index(db) = arg.db else {
          put_err_msg(out, b"DB index is out of range")?;
          return Ok(SessionControl::Continue);
        };
        if !self.backend.db_in_range(db) {
          put_err_msg(out, b"DB index is out of range")?;
          return Ok(SessionControl::Continue);
        }
        // The unified ACL check above already evaluated the target database of
        // this `SELECT` through its `DbIdArgs::Position` row. A directory-bound
        // user additionally needs an explicit grant for non-default databases.
        if session.identity.is_some() && !session.allows_db_access(db) {
          put_noperm(out, b"database access denied")?;
          return Ok(SessionControl::Continue);
        }
        // A `SELECT` inside `MULTI` is replayed by `EXEC`, so it must not clear
        // the queue or the `WATCH` set of the session. It only switches the
        // selected database and primes the physical map; the transaction
        // snapshot of a watched key keeps its `(org, db, key)` scope.
        // The reserved system org owns no data keyspace, so a pre-login
        // `SELECT` only records the wire state.
        let scope = session.data_scope();
        if scope.get() != 0 {
          let record = session.database_id().is_some()
            && !session.read_only
            && !self.repl.borrow().is_replica(scope);
          self
            .backend
            .ensure_db(scope, DatabaseId::new(db), record)
            .await?;
        }
        session.select(db);
        put_ok(out)?;
        SessionControl::Continue
      }
      Ok(CoreCmd::Acl(arg)) => Box::pin(self.cmd_acl(session, arg, out)).await?,
      Ok(CoreCmd::Client(arg)) => Box::pin(self.cmd_client(session, arg, out)).await?,
      Ok(CoreCmd::Command(arg)) => self.cmd_command(session, arg, out)?,
      Ok(CoreCmd::Info(arg)) => self.cmd_info(session, arg, out).await?,
      Ok(CoreCmd::Other) => {
        let other = Parsed {
          name,
          core: Ok(CoreCmd::Other),
          list,
          route,
        };
        Box::pin(self.cmd_other(session, other, raw_li, out, abort)).await?
      }
      Err(err) => {
        // `SELECT` carries its own integer-error wording, and the cold parse
        // failure path keeps the single name compare instead of a routed flag.
        if name.eq_ignore_ascii_case(b"SELECT") {
          put_select_parse_error(out, &err)?;
        } else {
          put_parse_error(out, name, &err)?;
        }
        SessionControl::Continue
      }
    };
    Ok(control)
  }

  /// Replays one queued command without re-entering the transaction gate.
  ///
  /// # Errors
  ///
  /// Returns a fatal transport or reply-encoding failure.
  pub(crate) async fn dispatch_owned(
    &self,
    session: &mut ValkeySession,
    owned: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let cmd_arg_li: Vec<CmdArg<'_>> = owned
      .iter()
      .map(|raw| CmdArg::Borrowed(raw.as_slice()))
      .collect();
    let list = CmdArgLi::from_arg_li(cmd_arg_li);
    let Some(name) = list.name() else {
      return Ok(SessionControl::Continue);
    };
    let route = resolve(name);
    session.last_cmd_ms = now_ms();
    session.current_cmd = current_command(name, route, Some(&list));
    if matches!(
      &route,
      Some(CmdRoute {
        kind: RouteKind::Quit,
        ..
      })
    ) {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    let core = list.parse_core();
    if access(session, name, core.as_ref().ok()) == Access::NoAuth {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    }
    // A replayed command passed the unified check when it was queued, but the
    // transaction may have moved to another database and a peer may have
    // changed the ACL since, so replay re-evaluates every dimension.
    if self.check_invocation(session, name, route, &list, out)? {
      return Ok(SessionControl::Continue);
    }
    let cmd_arg_li = match owned.get(1..) {
      Some(rest) => rest,
      None => &[],
    };
    if self.repl.borrow().is_replica(session.data_scope()) && replica_deny_cmd(name, cmd_arg_li) {
      put_err_reply(out, ErrReply::ReadOnly)?;
      return Ok(SessionControl::Continue);
    }
    // Only a replay that passed the ACL and replica gates is observable, so a
    // denied queued command never feeds an org's monitor stream.
    self.monitor_feed(session, list.arg_li());
    let parsed = Parsed {
      name,
      core,
      list: &list,
      route,
    };
    let control = self
      .dispatch_command(session, parsed, owned, out, abort)
      .await?;
    self.tracking_after_command(session, name, &list).await;
    session.subscribed = session.pubsub.has_any();
    self.pubsub.borrow_mut().refresh_client(
      session.client_id,
      session.data_scope(),
      session.version,
      session.subscribed,
    );
    Ok(control)
  }
}
