//! Lua `FUNCTION`, `FCALL`, `EVAL`, `EVALSHA` and `SCRIPT` command dispatch.
use core::{future::Future, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, Error as BaseError, GuardedError, OrgId, TimeoutBudget, cpu, guarded, guarded_wait,
};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_lua::{
  Error as LuaError, FcallArgs, FunctionRegistry, LuaHost, LuaValue, LuaVm, Result as LuaResult,
  ScriptReply, ScriptStore, bind_args, error_table,
};
use anydb_valkey_proto::{CmdArg, CmdFlags, ErrReply, RespVersion};
use anydb_valkey_store::{Error as StoreError, WriteCommitLog, track_write_commit};
use hio::{sync::AbortToken, r#trait::RemoteWake};

use crate::{
  acl::{AclDeny, AclPolicy, command_has_sub},
  cmd_table::{RouteFlag, resolve},
  command::{DB_EPOCH_RETRY, is_db_independent_cmd},
  command_management::{is_admin_store_key, system_org},
  command_store::{
    CMD_CONFLICT_RETRY, DataCmdReq, conflict_backoff, conflict_retryable, exec_data_cmd,
    invocation_spec, is_read_only_spec, replica_deny_cmd,
  },
  error::Error as SrvError,
  function_restore::FunctionRestoreMode,
  lua_reply::{
    arg_bytes_li, arity_err_reply, format_function_list, hex_sha1, lua_cmd_err, lua_err_reply,
    parse_lua_select, script_reply, split_key_arg_li, syntax_err_reply,
  },
  meta_kv::META_CAS_MAX_RETRY,
  provision::NAMED,
  reply::ReplySink,
  server::ValkeyServer,
  session::{DbAccess, ValkeySession},
  store_ctx::StoreCtx,
  tracking,
};
mod host;
use host::ServerLuaHost;

#[derive(Clone, Copy)]
struct EvalCfg {
  is_sha: bool,
  read_only: bool,
  admin_space: bool,
}

struct LuaHostMode {
  read_only: bool,
  admin_space: bool,
  write_log: Option<Rc<WriteCommitLog>>,
}
impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Dispatches one Lua library or script command when `name` matches.
  pub(crate) async fn exec_lua_cmd(
    &self,
    session: &mut ValkeySession,
    name: &[u8],
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> Option<ScriptReply> {
    if name.eq_ignore_ascii_case(b"FUNCTION") {
      return Some(self.cmd_function(session, arg_li, abort).await);
    }
    if name.eq_ignore_ascii_case(b"FCALL") || name.eq_ignore_ascii_case(b"FCALL_RO") {
      let read_only = name.eq_ignore_ascii_case(b"FCALL_RO");
      return Some(self.cmd_fcall(session, arg_li, read_only, abort).await);
    }
    if name.eq_ignore_ascii_case(b"EVAL")
      || name.eq_ignore_ascii_case(b"EVALSHA")
      || name.eq_ignore_ascii_case(b"EVAL_RO")
      || name.eq_ignore_ascii_case(b"EVALSHA_RO")
    {
      let is_sha =
        name.eq_ignore_ascii_case(b"EVALSHA") || name.eq_ignore_ascii_case(b"EVALSHA_RO");
      let read_only =
        name.eq_ignore_ascii_case(b"EVAL_RO") || name.eq_ignore_ascii_case(b"EVALSHA_RO");
      return Some(
        self
          .cmd_eval(
            session,
            arg_li,
            EvalCfg {
              is_sha,
              read_only,
              admin_space: false,
            },
            abort,
          )
          .await,
      );
    }
    if name.eq_ignore_ascii_case(b"SCRIPT") {
      return Some(self.cmd_script(session, arg_li, false).await);
    }
    None
  }
  /// Dispatches one platform management Lua script command against `DbSpace::Admin`.
  pub(crate) async fn exec_admin_lua_cmd(
    &self,
    session: &mut ValkeySession,
    name: &[u8],
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> Option<ScriptReply> {
    if name.eq_ignore_ascii_case(b"EVAL")
      || name.eq_ignore_ascii_case(b"EVALSHA")
      || name.eq_ignore_ascii_case(b"EVAL_RO")
      || name.eq_ignore_ascii_case(b"EVALSHA_RO")
    {
      let is_sha =
        name.eq_ignore_ascii_case(b"EVALSHA") || name.eq_ignore_ascii_case(b"EVALSHA_RO");
      let read_only =
        name.eq_ignore_ascii_case(b"EVAL_RO") || name.eq_ignore_ascii_case(b"EVALSHA_RO");
      return Some(
        self
          .cmd_eval(
            session,
            arg_li,
            EvalCfg {
              is_sha,
              read_only,
              admin_space: true,
            },
            abort,
          )
          .await,
      );
    }
    if name.eq_ignore_ascii_case(b"SCRIPT") {
      return Some(self.cmd_script(session, arg_li, true).await);
    }
    None
  }
  pub(crate) fn registry_rc(&self, org_id: OrgId) -> Rc<FunctionRegistry> {
    let mut map = self.lua.borrow_mut();
    Rc::clone(&map.entry(org_id).or_default().registry)
  }
  fn script_store_rc(&self, org_id: OrgId) -> Rc<ScriptStore> {
    let mut map = self.lua.borrow_mut();
    Rc::clone(&map.entry(org_id).or_default().script_store)
  }
  pub(crate) fn with_org_lua_mut<R>(
    &self,
    org_id: OrgId,
    f: impl FnOnce(&mut FunctionRegistry, &mut ScriptStore) -> R,
  ) -> R {
    let mut map = self.lua.borrow_mut();
    let state = map.entry(org_id).or_default();
    let registry = Rc::make_mut(&mut state.registry);
    let script_store = Rc::make_mut(&mut state.script_store);
    f(registry, script_store)
  }
  async fn cmd_function(
    &self,
    session: &ValkeySession,
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> ScriptReply {
    let Some(sub) = arg_li.first() else {
      return arity_err_reply(b"FUNCTION");
    };
    let rest = arg_li.get(1..).unwrap_or(&[]);
    let org_id = session.data_scope();
    if sub.eq_ignore_ascii_case(b"LOAD") {
      let (replace, code) = match rest {
        [code] => (false, code.as_slice()),
        [flag, code] if flag.eq_ignore_ascii_case(b"REPLACE") => (true, code.as_slice()),
        _ => return syntax_err_reply(),
      };
      let budget = session.statement_budget(session.batch_now());
      return match self
        .apply_function_load(org_id, code, replace, budget, abort)
        .await
      {
        Ok(lib_name) => ScriptReply::Bulk(lib_name),
        Err(err) => lua_err_reply(&err),
      };
    }
    if sub.eq_ignore_ascii_case(b"DELETE") {
      let [lib_name] = rest else {
        return arity_err_reply(b"FUNCTION");
      };
      return match self.apply_function_delete(org_id, lib_name, abort).await {
        Ok(()) => ScriptReply::status(b"OK"),
        Err(err) => lua_err_reply(&err),
      };
    }
    if sub.eq_ignore_ascii_case(b"FLUSH") {
      if rest.len() > 1 {
        return syntax_err_reply();
      }
      if let Some(mode) = rest.first()
        && !mode.eq_ignore_ascii_case(b"ASYNC")
        && !mode.eq_ignore_ascii_case(b"SYNC")
      {
        return syntax_err_reply();
      }
      return match self.apply_function_flush(org_id).await {
        Ok(()) => ScriptReply::status(b"OK"),
        Err(err) => ScriptReply::Error(format!("ERR {err}").into_bytes()),
      };
    }
    if sub.eq_ignore_ascii_case(b"RESTORE") {
      let Some(serialized) = rest.first() else {
        return arity_err_reply(b"FUNCTION");
      };
      let mode = match rest.get(1) {
        None => FunctionRestoreMode::Append,
        Some(mode) if mode.eq_ignore_ascii_case(b"FLUSH") => FunctionRestoreMode::Flush,
        Some(mode) if mode.eq_ignore_ascii_case(b"APPEND") => FunctionRestoreMode::Append,
        Some(mode) if mode.eq_ignore_ascii_case(b"REPLACE") => FunctionRestoreMode::Replace,
        Some(_) => return syntax_err_reply(),
      };
      if rest.len() > 2 {
        return syntax_err_reply();
      }
      let budget = session.statement_budget(session.batch_now());
      return match self
        .apply_function_restore(org_id, serialized, mode, budget, abort)
        .await
      {
        Ok(()) => ScriptReply::status(b"OK"),
        Err(err) => lua_err_reply(&err),
      };
    }
    if sub.eq_ignore_ascii_case(b"LIST") {
      let budget = session.statement_budget(session.batch_now());
      if let Err(err) = self.sync_func_if_stale(org_id, budget, abort, false).await {
        return ScriptReply::Error(format!("ERR {err}").into_bytes());
      }
      let registry = self.registry_rc(org_id);
      let info_li = registry.list();
      return format_function_list(&info_li, session.version);
    }
    ScriptReply::error(b"ERR unknown FUNCTION subcommand")
  }
  /// Persists one script row and reconciles the local cache with the live epoch.
  ///
  /// The persisted epoch is compared with the local one: a higher remote epoch
  /// drops every prototype the flush invalidated before inserting the new one,
  /// while a lower one means the local flush is ahead and the persist is
  /// retried under the new epoch instead of caching a row that no longer
  /// belongs to the live generation.
  async fn cache_persisted_script(
    &self,
    org_id: OrgId,
    sha1: &[u8; 20],
    src: &[u8],
    proto: Rc<anydb_valkey_lua::LuaProto>,
  ) -> CoreResult<(), String> {
    for _ in 0..META_CAS_MAX_RETRY {
      let epoch = self
        .persist_script_live(org_id, sha1, src)
        .await
        .map_err(|err| err.to_string())?;
      // Read the local epoch after the store round trip: a `SCRIPT FLUSH` may
      // have landed while the persist was in flight, and inserting the row
      // against the pre-flight epoch would resurrect a flushed prototype.
      let cur = self
        .script_epoch
        .borrow()
        .get(&org_id)
        .copied()
        .unwrap_or(0);
      if epoch < cur {
        continue;
      }
      if epoch > cur {
        self.with_org_lua_mut(org_id, |_, store| store.flush());
      }
      self.with_org_lua_mut(org_id, |_, store| {
        store.insert_digest(sha1, Rc::clone(&proto));
      });
      self.record_script_epoch(org_id, epoch);
      return Ok(());
    }
    Err(String::from(
      "valkey script epoch reconciliation retry exhausted",
    ))
  }
  fn lua_host<'a>(
    &'a self,
    session: &'a ValkeySession,
    key_li: &'a [Vec<u8>],
    abort: &'a AbortToken,
    mode: LuaHostMode,
  ) -> ServerLuaHost<'a, B, W, P> {
    let LuaHostMode {
      read_only,
      admin_space,
      write_log,
    } = mode;
    let org_id = if admin_space {
      system_org()
    } else {
      session.data_scope()
    };
    let db_id = if admin_space {
      DatabaseId::new(0)
    } else {
      session.db_id
    };
    ServerLuaHost {
      server: self,
      org_id,
      acl_org: session.org_id(),
      db_id,
      session_db_id: db_id,
      policy: &session.policy,
      access: DbAccess::of(session),
      declared_key_li: key_li,
      version: RespVersion::Resp2,
      read_only,
      admin_space,
      budget: session.statement_budget(session.batch_now()),
      abort,
      username: session
        .identity
        .as_ref()
        .map_or("default", |identity| identity.role_name.as_str()),
      client_id: session.client_id,
      write_log,
    }
  }
  async fn cmd_fcall(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    read_only: bool,
    abort: &AbortToken,
  ) -> ScriptReply {
    let cmd_name = if read_only {
      b"FCALL_RO".as_slice()
    } else {
      b"FCALL"
    };
    let (Some(fn_name), Some(raw_num_key)) = (arg_li.first(), arg_li.get(1)) else {
      return arity_err_reply(cmd_name);
    };
    let rest = arg_li.get(2..).unwrap_or(&[]);
    let Some((key_li, call_arg_li)) = split_key_arg_li(raw_num_key, rest) else {
      return ScriptReply::error(b"ERR invalid number of keys");
    };
    let org_id = session.data_scope();
    let budget = session.statement_budget(session.batch_now());
    if let Err(err) = self.sync_func_if_stale(org_id, budget, abort, false).await {
      return ScriptReply::Error(format!("ERR {err}").into_bytes());
    }
    let registry = self.registry_rc(org_id);
    let write_log = (!read_only).then(WriteCommitLog::new);
    let host = self.lua_host(
      session,
      key_li,
      abort,
      LuaHostMode {
        read_only,
        admin_space: false,
        write_log: write_log.clone(),
      },
    );
    let mut vm = LuaVm::with_shared_env(&self.lua_env, host);
    vm.set_timeout(budget);
    let reply = match Box::pin(vm.fcall(
      &registry,
      fn_name,
      FcallArgs {
        key_li,
        arg_li: call_arg_li,
        read_only,
      },
      abort,
    ))
    .await
    {
      Ok(val) => script_reply(&val, vm.resp_version(), session.version),
      Err(err) => lua_err_reply(&err),
    };
    if let Some(log) = &write_log {
      session.record_write_li(&log.take());
    }
    reply
  }
  async fn cmd_eval(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    cfg: EvalCfg,
    abort: &AbortToken,
  ) -> ScriptReply {
    let EvalCfg {
      is_sha,
      read_only,
      admin_space,
    } = cfg;
    let cmd_name = match (is_sha, read_only) {
      (true, true) => b"EVALSHA_RO".as_slice(),
      (true, false) => b"EVALSHA".as_slice(),
      (false, true) => b"EVAL_RO".as_slice(),
      (false, false) => b"EVAL".as_slice(),
    };
    let (Some(src_or_sha), Some(raw_num_key)) = (arg_li.first(), arg_li.get(1)) else {
      return arity_err_reply(cmd_name);
    };
    let rest = arg_li.get(2..).unwrap_or(&[]);
    let Some((key_li, arg_li)) = split_key_arg_li(raw_num_key, rest) else {
      return ScriptReply::error(b"ERR invalid number of keys");
    };
    if admin_space && (key_li.is_empty() || key_li.iter().any(|key| !is_admin_store_key(key))) {
      return ScriptReply::error(b"NOPERM key is outside the management admin store");
    }
    let org_id = if admin_space {
      system_org()
    } else {
      session.data_scope()
    };
    if !self.script_epoch.borrow().contains_key(&org_id)
      && let Err(err) = self.sync_script_epoch(org_id).await
    {
      return ScriptReply::Error(format!("ERR {err}").into_bytes());
    }
    let budget = session.statement_budget(session.batch_now());
    let write_log = (!read_only && !admin_space).then(WriteCommitLog::new);
    let host = self.lua_host(
      session,
      key_li,
      abort,
      LuaHostMode {
        read_only,
        admin_space,
        write_log: write_log.clone(),
      },
    );
    let mut vm = LuaVm::with_shared_env(&self.lua_env, host);
    vm.set_timeout(budget);
    // Compile first and install the local cache only after the KV write
    // commits. A concurrent `SCRIPT FLUSH` either wins the optimistic conflict
    // or clears the cache after this call, and the epoch comparison below keeps
    // a flushed prototype from being reinserted.
    let prepared = if is_sha {
      let store = self.script_store_rc(org_id);
      match store.prepare_evalsha(&mut vm, src_or_sha, key_li, arg_li) {
        Err(LuaError::NoScript) => {
          let Some(sha1) = ScriptStore::digest_from_hex(src_or_sha) else {
            return lua_err_reply(&LuaError::NoScript);
          };
          let (remote_epoch, src_opt) = match self.load_script_source(org_id, &sha1).await {
            Ok(pair) => pair,
            Err(err) => return ScriptReply::Error(format!("ERR {err}").into_bytes()),
          };
          let Some(src) = src_opt else {
            return lua_err_reply(&LuaError::NoScript);
          };
          let proto = match ScriptStore::compile(&src) {
            Ok((_, proto)) => proto,
            Err(err) => return lua_err_reply(&err),
          };
          let local_epoch = self
            .script_epoch
            .borrow()
            .get(&org_id)
            .copied()
            .unwrap_or(0);
          // A delayed snapshot may report an older epoch; only a strictly
          // newer flush may discard prototypes cached after the local load.
          if remote_epoch > local_epoch {
            // A peer flushed the cache between the local miss and this read, so
            // every older cached prototype is stale before the source lands.
            self.with_org_lua_mut(org_id, |_, store| store.flush());
            self.record_script_epoch(org_id, remote_epoch);
          }
          self.with_org_lua_mut(org_id, |_, store| {
            store.insert_digest(&sha1, Rc::clone(&proto));
          });
          bind_args(&mut vm, key_li, arg_li);
          Ok(proto)
        }
        other => other,
      }
    } else {
      let (sha1, proto) = match ScriptStore::compile(src_or_sha) {
        Ok(compiled) => compiled,
        Err(err) => return lua_err_reply(&err),
      };
      if let Err(msg) = self
        .cache_persisted_script(org_id, &sha1, src_or_sha, Rc::clone(&proto))
        .await
      {
        return ScriptReply::Error(format!("ERR {msg}").into_bytes());
      }
      bind_args(&mut vm, key_li, arg_li);
      Ok(proto)
    };
    let proto = match prepared {
      Ok(proto) => proto,
      Err(err) => return lua_err_reply(&err),
    };
    let reply = match Box::pin(vm.execute(&proto, abort)).await {
      Ok(val) => script_reply(&val, vm.resp_version(), session.version),
      Err(err) => lua_err_reply(&err),
    };
    if let Some(log) = &write_log {
      session.record_write_li(&log.take());
    }
    reply
  }
  async fn cmd_script(
    &self,
    session: &ValkeySession,
    arg_li: &[Vec<u8>],
    admin_space: bool,
  ) -> ScriptReply {
    let Some(sub) = arg_li.first() else {
      return arity_err_reply(b"SCRIPT");
    };
    let rest = arg_li.get(1..).unwrap_or(&[]);
    let org_id = if admin_space {
      system_org()
    } else {
      session.data_scope()
    };
    if !self.script_epoch.borrow().contains_key(&org_id)
      && let Err(err) = self.sync_script_epoch(org_id).await
    {
      return ScriptReply::Error(format!("ERR {err}").into_bytes());
    }
    if sub.eq_ignore_ascii_case(b"LOAD") {
      let [src] = rest else {
        return arity_err_reply(b"SCRIPT");
      };
      let (sha1, proto) = match ScriptStore::compile(src) {
        Ok(compiled) => compiled,
        Err(err) => return lua_err_reply(&err),
      };
      if let Err(msg) = self.cache_persisted_script(org_id, &sha1, src, proto).await {
        return ScriptReply::Error(format!("ERR {msg}").into_bytes());
      }
      return ScriptReply::Bulk(hex_sha1(&sha1));
    }
    if sub.eq_ignore_ascii_case(b"EXISTS") {
      // An invalid digest is simply absent; the valid ones still share one
      // snapshot batch, so a mixed request never costs a per-digest round trip.
      let mut sha_li = Vec::with_capacity(rest.len());
      let mut pos_li = Vec::with_capacity(rest.len());
      let mut exists_li = vec![0_i64; rest.len()];
      for (idx, raw) in rest.iter().enumerate() {
        if let Some(sha1) = ScriptStore::digest_from_hex(raw) {
          sha_li.push(sha1);
          pos_li.push(idx);
        }
      }
      if !sha_li.is_empty() {
        let (remote_epoch, source_li) = match self.load_script_source_many(org_id, &sha_li).await {
          Ok(pair) => pair,
          Err(err) => return ScriptReply::Error(format!("ERR {err}").into_bytes()),
        };
        let local_epoch = self
          .script_epoch
          .borrow()
          .get(&org_id)
          .copied()
          .unwrap_or(0);
        if remote_epoch > local_epoch {
          self.with_org_lua_mut(org_id, |_, store| store.flush());
          self.record_script_epoch(org_id, remote_epoch);
        }
        let store = self.script_store_rc(org_id);
        for ((sha1, source), idx) in sha_li.iter().zip(source_li).zip(pos_li) {
          if let Some(slot) = exists_li.get_mut(idx) {
            *slot = i64::from(store.contains_digest(sha1) || source.is_some());
          }
        }
      }
      return ScriptReply::Array(exists_li.into_iter().map(ScriptReply::Integer).collect());
    }
    if sub.eq_ignore_ascii_case(b"FLUSH") {
      return match self.flush_script(org_id).await {
        Ok(epoch) => {
          self.with_org_lua_mut(org_id, |_, script_store| script_store.flush());
          self.record_script_epoch(org_id, epoch);
          ScriptReply::status(b"OK")
        }
        Err(err) => ScriptReply::Error(format!("ERR {err}").into_bytes()),
      };
    }
    ScriptReply::error(b"ERR unknown SCRIPT subcommand")
  }
}
