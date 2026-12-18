use super::*;
use crate::command_management::exec_admin_store_cmd;

/// Async host bridge exposing [`ValkeyServer`]'s store to Lua scripts.
pub(super) struct ServerLuaHost<'a, B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static>
{
  pub(super) server: &'a ValkeyServer<B, W, P>,
  pub(super) org_id: OrgId,
  pub(super) acl_org: OrgId,
  pub(super) db_id: DatabaseId,
  /// Database selected by the outer session, which tail tracking uses.
  pub(super) session_db_id: DatabaseId,
  pub(super) policy: &'a AclPolicy,
  pub(super) access: DbAccess<'a>,
  pub(super) version: RespVersion,
  pub(super) read_only: bool,
  pub(super) admin_space: bool,
  pub(super) budget: TimeoutBudget,
  pub(super) abort: &'a AbortToken,
  /// Keys declared by the outer script call; the command tail invalidates them
  /// once, so inner write calls skip them.
  pub(super) declared_key_li: &'a [Vec<u8>],
  /// Authenticated user reported by an `ACL LOG` entry.
  pub(super) username: &'a str,
  /// Wire client identifier reported by an `ACL LOG` entry.
  pub(super) client_id: u64,
  /// Committed write timestamps collected across script write commands.
  pub(super) write_log: Option<Rc<WriteCommitLog>>,
}
impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ServerLuaHost<'_, B, W, P> {
  async fn run_cmd(
    &mut self,
    cmd_upper: Vec<u8>,
    raw_arg_li: Vec<Vec<u8>>,
    is_pcall: bool,
  ) -> LuaResult<LuaValue> {
    if self.abort.is_aborted() {
      return Err(LuaError::Base(BaseError::Canceled));
    }
    cpu::checkpoint().map_err(LuaError::Base)?;
    if cmd_upper.eq_ignore_ascii_case(b"SELECT") {
      if self.admin_space {
        return lua_cmd_err(
          is_pcall,
          b"ERR SELECT is not allowed from management script",
        );
      }
      let [raw_db] = raw_arg_li.as_slice() else {
        return lua_cmd_err(is_pcall, b"ERR wrong number of arguments");
      };
      let db_raw = match parse_lua_select(raw_db) {
        Ok(db_raw) => db_raw,
        Err(msg) => return lua_cmd_err(is_pcall, msg),
      };
      if !self.server.backend.db_in_range(db_raw) {
        return lua_cmd_err(is_pcall, b"ERR DB index is out of range");
      }
      if !self.access.allows(db_raw) {
        return lua_cmd_err(is_pcall, b"NOPERM database access denied");
      }
      let select_li = [
        CmdArg::Borrowed(b"SELECT"),
        CmdArg::Borrowed(raw_db.as_slice()),
      ];
      if let Some(deny) = self
        .policy
        .check(b"SELECT", None, &select_li, self.db_id.get())
      {
        let object = select_li
          .get(deny.arg_idx)
          .map_or(b"SELECT".as_slice(), CmdArg::as_bytes);
        self.server.acl_log_entry(AclDeny {
          org_id: self.acl_org,
          reason: deny.reason,
          context: "lua",
          object,
          username: self.username,
          client_id: self.client_id,
        });
        return lua_cmd_err(is_pcall, b"NOPERM database is not allowed");
      }
      let record = self.org_id.get() >= NAMED
        && !self.read_only
        && !self.server.repl.borrow().is_replica(self.org_id);
      self
        .server
        .backend
        .ensure_db(self.org_id, DatabaseId::new(db_raw), record)
        .await
        .map_err(|err| LuaError::Base(BaseError::from(SrvError::from(err))))?;
      let ok = ScriptReply::Simple(b"OK".to_vec());
      self.db_id = DatabaseId::new(db_raw);
      return Ok(LuaValue::from_reply(&ok, self.version));
    }
    let spec = invocation_spec(&cmd_upper, &raw_arg_li);
    if spec.is_some_and(|spec| spec.command_flag.contains(CmdFlags::CMD_NOSCRIPT))
      || (self.org_id.get() >= NAMED
        && resolve(&cmd_upper).is_some_and(|row| row.flag.contains(RouteFlag::MANAGEMENT)))
    {
      return lua_cmd_err(
        is_pcall,
        b"ERR This Redis command is not allowed from script",
      );
    }
    let read_only_cmd = is_read_only_spec(&cmd_upper, &raw_arg_li, spec);
    if self.read_only && !read_only_cmd {
      return lua_cmd_err(
        is_pcall,
        b"Write commands are not allowed from read-only scripts",
      );
    }
    if self.server.repl.borrow().is_replica(self.org_id)
      && replica_deny_cmd(&cmd_upper, &raw_arg_li)
    {
      return lua_cmd_err(is_pcall, ErrReply::ReadOnly.body());
    }
    let mut full_li = Vec::with_capacity(raw_arg_li.len() + 1);
    full_li.push(CmdArg::Borrowed(&cmd_upper));
    for arg in &raw_arg_li {
      full_li.push(CmdArg::Borrowed(arg.as_slice()));
    }
    let sub = if command_has_sub(&cmd_upper) {
      full_li.get(1).map(CmdArg::as_bytes)
    } else {
      None
    };
    if let Some(deny) = self
      .policy
      .check(&cmd_upper, sub, &full_li, self.db_id.get())
    {
      let object = full_li
        .get(deny.arg_idx)
        .map_or(cmd_upper.as_slice(), CmdArg::as_bytes);
      self.server.acl_log_entry(AclDeny {
        org_id: self.acl_org,
        reason: deny.reason,
        context: "lua",
        object,
        username: self.username,
        client_id: self.client_id,
      });
      return lua_cmd_err(
        is_pcall,
        b"NOPERM this user has no permissions to run this command or access this key",
      );
    }
    if self.admin_space {
      let store = self
        .server
        .backend
        .core
        .open_admin()
        .map_err(|err| LuaError::Base(BaseError::from(SrvError::from(err))))?;
      let mut sink = ReplySink::lua(self.version);
      let handled = exec_admin_store_cmd(
        &store,
        None,
        &cmd_upper,
        &raw_arg_li,
        self.read_only,
        &mut sink,
      )
      .await
      .map_err(|err| LuaError::Base(err.into()))?;
      if !handled {
        return lua_cmd_err(is_pcall, b"Unknown Redis command called from script");
      }
      cpu::checkpoint().map_err(LuaError::Base)?;
      return match sink.into_reply() {
        ScriptReply::Error(msg) => lua_cmd_err(is_pcall, &msg),
        other => Ok(LuaValue::from_reply(&other, self.version)),
      };
    }
    if cmd_upper.eq_ignore_ascii_case(b"CLUSTER") {
      let reply = self
        .server
        .cluster_reply(self.org_id, self.db_id, &raw_arg_li)
        .await
        .map_err(|err| LuaError::Base(BaseError::from(err)))?;
      return match reply {
        ScriptReply::Error(msg) => lua_cmd_err(is_pcall, &msg),
        other => Ok(LuaValue::from_reply(&other, self.version)),
      };
    }
    if cmd_upper.eq_ignore_ascii_case(b"PUBLISH") || cmd_upper.eq_ignore_ascii_case(b"SPUBLISH") {
      let [channel, payload] = raw_arg_li.as_slice() else {
        return lua_cmd_err(is_pcall, b"ERR wrong number of arguments");
      };
      let is_shard = cmd_upper.eq_ignore_ascii_case(b"SPUBLISH");
      let cnt = self
        .server
        .publish(self.org_id, is_shard, channel, payload)
        .await
        .map_err(|err| LuaError::Base(BaseError::from(err)))?;
      let reply = ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX));
      return Ok(LuaValue::from_reply(&reply, self.version));
    }
    // A Lua write on a non-zero database has to register the identity map row
    // just like a wire command, so `FLUSHALL` and `INFO keyspace` never miss it.
    let is_write = !read_only_cmd;
    let mut epoch_attempt = 0_u32;
    let mut conflict_attempt = 0_u32;
    let attempt_log = is_write.then(WriteCommitLog::new);
    loop {
      if let Some(log) = &attempt_log {
        log.clear();
      }
      if !is_db_independent_cmd(&cmd_upper) && self.org_id.get() != 0 {
        self
          .server
          .backend
          .ensure_db(self.org_id, self.db_id, is_write)
          .await
          .map_err(|err| LuaError::Base(BaseError::from(SrvError::from(err))))?;
      }
      let ctx = StoreCtx::new(
        &self.server.backend.core,
        self.org_id,
        self.db_id,
        self.policy,
        &self.server.watch,
        self.access,
      );
      let mut sink = ReplySink::lua(self.version);
      let req = DataCmdReq {
        name: &cmd_upper,
        arg_li: &raw_arg_li,
        budget: self.budget,
        abort: self.abort,
      };
      let result = if let Some(log) = &attempt_log {
        guarded(
          track_write_commit(
            Rc::clone(log),
            exec_data_cmd(&ctx, self.server.backend.gc_pd(), req, &mut sink),
          ),
          self.budget,
          self.abort,
        )
        .await
      } else {
        guarded(
          exec_data_cmd(&ctx, self.server.backend.gc_pd(), req, &mut sink),
          self.budget,
          self.abort,
        )
        .await
      };
      if matches!(
        &result,
        Err(GuardedError::Inner(SrvError::Store(
          StoreError::DbEpochMismatch
        )))
      ) && epoch_attempt < DB_EPOCH_RETRY
      {
        // A rotation won the race after this command resolved its map row. The
        // rejected write is all-or-nothing, so the whole command re-runs against
        // the refreshed source and destination bindings.
        // A committed write whose lease expired returns the distinct
        // `CommittedLeaseExpired` error and never reaches this branch.
        ctx
          .refresh_epoch(is_write)
          .await
          .map_err(|err| LuaError::Base(BaseError::from(SrvError::from(err))))?;
        epoch_attempt = epoch_attempt.saturating_add(1);
        continue;
      }
      let handled = match result {
        Ok(handled) => handled,
        Err(GuardedError::Inner(
          SrvError::Base(BaseError::CpuLimit)
          | SrvError::Store(StoreError::Base(BaseError::CpuLimit)),
        )) => {
          return Err(LuaError::Base(BaseError::CpuLimit));
        }
        Err(GuardedError::Inner(SrvError::Base(BaseError::Timeout(_)))) => {
          return lua_cmd_err(is_pcall, b"ERR statement timeout");
        }
        Err(GuardedError::Inner(err))
          if conflict_retryable(&err) && conflict_attempt < CMD_CONFLICT_RETRY =>
        {
          // The failed `redis.call` committed nothing, so replaying only that
          // call keeps the script state and every earlier call intact. Its
          // payload delta never reached the store either.
          conflict_attempt = conflict_attempt.saturating_add(1);
          match guarded_wait(conflict_backoff(conflict_attempt), self.budget, self.abort).await {
            Ok(()) => {}
            Err(GuardedError::Aborted) => return Err(LuaError::Base(BaseError::Canceled)),
            Err(GuardedError::Expired(_)) => {
              return lua_cmd_err(is_pcall, b"ERR statement timeout");
            }
            Err(GuardedError::Inner(never)) => match never {},
          }
          continue;
        }
        Err(GuardedError::Inner(err)) => return Err(LuaError::Base(err.into())),
        Err(GuardedError::Aborted) => return Err(LuaError::Base(BaseError::Canceled)),
        Err(GuardedError::Expired(_)) => {
          return lua_cmd_err(is_pcall, b"ERR statement timeout");
        }
      };
      if !handled {
        return lua_cmd_err(is_pcall, b"Unknown Redis command called from script");
      }
      if let Some(spec) = spec
        && (tracking::is_write_invocation(spec) || tracking::is_script_write(&cmd_upper))
      {
        let key_li = tracking::raw_key_li(&cmd_upper, spec, &raw_arg_li);
        // Declared keys are invalidated once by the post-script tracking pass
        // when this write stayed in the session database. A script that
        // switched databases needs the per-call invalidation for the selected
        // scope.
        let tail_invalidates = self.db_id == self.session_db_id;
        let pending_ref_li: Vec<&[u8]> = key_li
          .iter()
          .filter(|key| {
            !tail_invalidates
              || !self
                .declared_key_li
                .iter()
                .any(|declared| declared.as_slice() == key.as_slice())
          })
          .map(Vec::as_slice)
          .collect();
        if !pending_ref_li.is_empty() {
          self.server.tracking_invalidate_key_li(
            self.org_id,
            self.db_id,
            &pending_ref_li,
            Some(self.client_id),
          );
        }
      }
      if let (Some(attempt), Some(target)) = (&attempt_log, &self.write_log) {
        for (org_id, db_id, commit_ts) in attempt.take() {
          target.record(org_id, db_id, commit_ts);
        }
      }
      cpu::checkpoint().map_err(LuaError::Base)?;
      return match sink.into_reply() {
        ScriptReply::Error(msg) => lua_cmd_err(is_pcall, &msg),
        other => Ok(LuaValue::from_reply(&other, self.version)),
      };
    }
  }
}
impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> LuaHost
  for ServerLuaHost<'_, B, W, P>
{
  fn call(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> + '_ {
    let mut cmd_upper = cmd.to_vec();
    cmd_upper.make_ascii_uppercase();
    let parsed = arg_bytes_li(arg_li);
    async move {
      let raw_arg_li = parsed?;
      self.run_cmd(cmd_upper, raw_arg_li, false).await
    }
  }
  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> + '_ {
    let mut cmd_upper = cmd.to_vec();
    cmd_upper.make_ascii_uppercase();
    let parsed = arg_bytes_li(arg_li);
    async move {
      let raw_arg_li = match parsed {
        Ok(li) => li,
        Err(err) => return Ok(error_table(err.to_string().as_bytes())),
      };
      self.run_cmd(cmd_upper, raw_arg_li, true).await
    }
  }
  fn log(&mut self, _level: i32, _msg: &[u8]) {}
  fn set_resp(&mut self, version: RespVersion) {
    self.version = version;
  }
}
