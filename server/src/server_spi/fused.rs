use anydb_base::TimeoutBudget;
use anydb_engine_spi::EngineLoginReq;

use super::*;
use crate::provision::verify_bound_login;

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Executes one absorbed read or write batch and settles its usage on the start scope.
  ///
  /// Returns `None` when the abort or kill token interrupted the batch; the
  /// interrupted run is still charged on its start scope before return.
  pub(super) async fn exec_fused_batch(&self, ctx: FusedBatchCtx<'_>) -> Option<BatchOutcome> {
    let FusedBatchCtx {
      session,
      mut batch,
      out,
      out_mark,
      scope,
      started,
      abort,
      kill_tok,
      meter,
    } = ctx;
    let is_write = batch.is_write();
    if session
      .usage_sink
      .as_ref()
      .is_some_and(|sink| sink.is_closed())
    {
      return None;
    }
    session.last_cmd_ms = now_ms();
    let mut allowed = 0_usize;
    // `CLIENT KILL` and listener shutdown both interrupt an in-flight batch,
    // so a long storage round trip stops at once instead of running to
    // completion before the next loop check.
    let run = match &mut batch {
      FusedBatch::Read(batcher) => {
        select(
          await_either_abort(abort, kill_tok),
          meter.track(PipelineBatchExecutor::exec(
            self,
            session,
            BatchExecReq {
              batch: batcher,
              out,
              batch_started: started,
              abort: kill_tok,
              allowed_out: &mut allowed,
            },
          )),
        )
        .await
      }
      FusedBatch::Write(batcher) => {
        select(
          await_either_abort(abort, kill_tok),
          meter.track(PipelineWriteExecutor::exec(
            self,
            session,
            WriteBatchExecReq {
              batch: batcher,
              out,
              batch_started: started,
              abort: kill_tok,
              allowed_out: &mut allowed,
            },
          )),
        )
        .await
      }
    };
    let outcome = match run {
      Either::Left(()) => {
        let reply_byte = byte_cnt(out.len().saturating_sub(out_mark));
        settle_aborted_batch(
          session,
          scope,
          batch.frame_li(),
          reply_byte,
          meter.used_ns(),
        );
        return None;
      }
      Either::Right(Ok(Ok(outcome))) => outcome,
      Either::Right(Err(BaseError::CpuLimit))
      | Either::Right(Ok(Err(Error::Base(BaseError::CpuLimit)))) => {
        out.truncate(out_mark);
        if allowed == 0 {
          let frame_cnt = batch.frame_li().len();
          if frame_cnt == 0 {
            BatchOutcome::default()
          } else {
            // Decode or screening already crossed the request budget; answer
            // every absorbed frame with the limit instead of replaying them.
            let msg = BaseError::CpuLimit.to_string();
            for _ in 0..frame_cnt {
              if put_err_msg(out, msg.as_bytes()).is_err() {
                let reply_byte = byte_cnt(out.len().saturating_sub(out_mark));
                settle_aborted_batch(
                  session,
                  scope,
                  batch.frame_li(),
                  reply_byte,
                  meter.used_ns(),
                );
                return None;
              }
            }
            BatchOutcome {
              answered: 0,
              denied: 0,
              cpu_limited: frame_cnt,
            }
          }
        } else {
          let msg = BaseError::CpuLimit.to_string();
          for _ in 0..allowed {
            if put_err_msg(out, msg.as_bytes()).is_err() {
              let reply_byte = byte_cnt(out.len().saturating_sub(out_mark));
              settle_aborted_batch(
                session,
                scope,
                batch.frame_li(),
                reply_byte,
                meter.used_ns(),
              );
              return None;
            }
          }
          BatchOutcome {
            answered: 0,
            denied: 0,
            cpu_limited: allowed,
          }
        }
      }
      Either::Right(Ok(Err(_)) | Err(_)) => {
        let reply_byte = byte_cnt(out.len().saturating_sub(out_mark));
        settle_aborted_batch(
          session,
          scope,
          batch.frame_li(),
          reply_byte,
          meter.used_ns(),
        );
        return None;
      }
    };
    // The batch fast path bypasses `execute_until`, and reads/writes may
    // register deferred expiry or GC tasks. Publish the explicit GC wake
    // after the successful run so the background drain observes that work.
    self.notify_gc_wake();
    let run_us = elapsed_us(started);
    let reply_byte = byte_cnt(out.len().saturating_sub(out_mark));
    let replied = outcome.replied();
    // A fused run shares one storage round trip, so its wall time is split
    // evenly across the answered frames instead of charging the whole batch
    // duration to every slow-log entry.
    let per_frame_us = if replied == 0 {
      0
    } else {
      run_us / byte_cnt(replied)
    };
    let mut batch_byte = 0_u64;
    for frame in batch.frame_li().iter().take(replied) {
      batch_byte = batch_byte.saturating_add(request_byte(frame));
      self.record_command(session, frame, per_frame_us);
    }
    let op_cnt = outcome.op_cnt();
    session.charge_command(
      scope,
      CommandUsage {
        net_byte: batch_byte.saturating_add(reply_byte),
        // Denied and CPU-limited frames are answered without a successful op.
        read_op: if is_write { 0 } else { op_cnt },
        write_op: if is_write { op_cnt } else { 0 },
        cpu_ns: meter.used_ns(),
      },
    );
    if session.retry_usage().await.is_err() {
      return None;
    }
    Some(outcome)
  }

  /// Whether one pending frame may enter the fused read batch.
  #[cfg(test)]
  #[must_use]
  pub(super) fn batch_gate_probe(&self, session: &ValkeySession, arg_li: &[Vec<u8>]) -> bool {
    let squash = MultiCommandSquasher::new(Instant::now());
    batch_gate_open(session, arg_li, &squash, self.auth.admin_plane)
  }

  /// Runs one fused read batch on the server path and reports its outcome.
  ///
  /// Returns `None` when the abort token interrupted the batch and its start
  /// scope was settled as an aborted run. The tuple holds the answered frame
  /// count, the denied frame count and the allowed-prefix read operation count.
  #[cfg(test)]
  pub(super) async fn batch_probe(
    &self,
    session: &mut ValkeySession,
    frame_li: Vec<Vec<Vec<u8>>>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Option<(usize, usize, u64)> {
    let scope = session.usage_scope();
    let out_mark = out.len();
    let started = Instant::now();
    let mut batcher = CoreReadBatcher::new();
    batcher.frame_li = frame_li;
    let limit = if let Some(login) = &session.identity {
      self
        .cpu_policy
        .resolve(login.org_id, login.role_id, login.user_id)
        .await
        .ok()
        .flatten()
    } else {
      None
    };
    let mut meter = CpuMeter::new(limit);
    let outcome = self
      .exec_fused_batch(FusedBatchCtx {
        session,
        batch: FusedBatch::Read(&mut batcher),
        out,
        out_mark,
        scope,
        started,
        abort,
        kill_tok: abort,
        meter: &mut meter,
      })
      .await?;
    Some((outcome.answered, outcome.denied, outcome.op_cnt()))
  }

  /// A reconnect gap or a credential change requires a fresh login. Other
  /// ACL changes require a policy reload before even an inline PING.
  pub(super) fn idle_acl_needs_reload(
    &self,
    idle: &ValkeyIdle,
    identity: &SessionIdentity,
  ) -> CoreResult<bool, BaseError> {
    let org = identity.org_id;
    let sync = self.acl_sync.borrow();
    let newer = |ts| !idle.acl_watermark_covers(org, ts);
    if sync.resync_required(org)
      || sync
        .login_change_tso(org, identity.role_name.as_str())
        .is_some_and(newer)
    {
      return Err(BaseError::Auth);
    }
    Ok(sync.dirty.contains(&org) || sync.change_tso.get(&org).copied().is_some_and(newer))
  }

  /// Whether an active session's cached ACL needs a reload before the next
  /// command, blocked message or replication frame.
  ///
  /// A reconnect gap marks the org unsynced, and every observed credential or
  /// ACL commit newer than the session watermark selects the same reload path.
  pub(crate) fn active_acl_stale(&self, session: &ValkeySession) -> bool {
    let Some(identity) = &session.identity else {
      return false;
    };
    let org = identity.org_id;
    let sync = self.acl_sync.borrow();
    if sync.resync_required(org) {
      return true;
    }
    let seen = session
      .acl_sync
      .watermark
      .filter(|(owner, _)| *owner == org)
      .map_or(Tso::ZERO, |(_, tso)| tso);
    let newer = |ts: u64| seen.get() < ts;
    sync
      .login_change_tso(org, identity.role_name.as_str())
      .is_some_and(newer)
      || sync.change_tso.get(&org).copied().is_some_and(newer)
  }

  /// Re-confirms and refreshes an active session after a feed gap or commit.
  ///
  /// Returns `Ok(true)` after installing the refreshed policy and watermark,
  /// `Ok(false)` when the identity or credential is no longer valid, or the
  /// storage error raised while reloading the org ACL documents.
  pub(crate) async fn revalidate_active_acl(
    &self,
    session: &mut ValkeySession,
  ) -> CoreResult<bool, BaseError> {
    let Some(identity) = session.identity.clone() else {
      return Ok(true);
    };
    let org_id = identity.org_id;
    let org_name = identity.org_name.clone();
    let snapshot_tso = self
      .sync_acl_if_dirty(org_id, org_name.as_str(), true)
      .await
      .map_err(BaseError::from)?;
    let bound_target = session.database_id();
    let login_db_name = bound_target.map_or_else(
      || session.db_name.clone(),
      |db_id| format!("{}", db_id.get()).into(),
    );
    let req = EngineLoginReq {
      engine: anydb_base::EngineKind::Valkey,
      role_name: identity.role_name.as_str(),
      database_name: login_db_name.as_str(),
      org_hint: Some(org_name.as_str()),
      sni_host: session.sni.as_ref().map(|host| host.as_str()),
      is_tls: session.is_tls,
      default_org: self.default_org(),
    };
    let peer_host = session
      .peer
      .map(|addr| addr.ip().to_canonical().to_string());
    let abort = AbortSource::new();
    let mut lookup = self
      .auth()
      .resolve_with_host(
        &req,
        peer_host.as_deref(),
        TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|_| BaseError::Auth)?;
    if lookup.auth.bound_db {
      let control = anydb_org::TiKvOrgStore::new(self.control_client().clone());
      let verified = verify_bound_login(
        self.backend.client(),
        &control,
        lookup.auth.dedicated_db_id,
        &mut lookup.auth.identity,
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|_| BaseError::Auth)?;
      if !verified {
        return Ok(false);
      }
    }
    let new_identity = &lookup.auth.identity;
    if new_identity.org_id != identity.org_id
      || new_identity.org_name != identity.org_name
      || new_identity.role_id != identity.role_id
      || new_identity.role_name != identity.role_name
      || new_identity.user_id != identity.user_id
      || new_identity.db_id != identity.db_id
    {
      return Ok(false);
    }
    if let Some((nopass, verifier_li)) = &session.login_credential
      && (*nopass != lookup.nopass
        || verifier_li.len() != lookup.verifier_li.len()
        || !verifier_li
          .iter()
          .all(|credential| lookup.verifier_li.contains(credential)))
    {
      return Ok(false);
    }
    session.bound_db = lookup.auth.bound_db;
    session.dedicated_db_id = lookup.auth.dedicated_db_id;
    session.grant_db_li = lookup.auth.grant_db_li;
    session.effective = anydb_base::EffectiveTimeout::resolve(
      anydb_base::TimeoutCfg::default(),
      lookup.auth.identity.org_ceiling,
      lookup.auth.identity.db_ceiling,
      lookup.auth.identity.role_ceiling,
    );
    session.password_login = !lookup.nopass;
    session.identity = Some(lookup.auth.identity);
    session.policy = lookup.policy;
    let seen = session
      .acl_sync
      .watermark
      .filter(|(owner, _)| *owner == org_id)
      .map_or(0, |(_, tso)| tso.get());
    let advance = seen
      .max(snapshot_tso.map_or(0, Tso::get))
      .max(self.acl_change_tso(org_id).unwrap_or(0));
    session.acl_sync.watermark = Some((org_id, Tso::new(advance)));
    session.acl_sync.stamp = Some((org_id, now_ms()));
    self.active.sync(session);
    Ok(true)
  }

  /// Re-synchronizes and revalidates the ACL of one parked session.
  ///
  /// Returns the watermark to install on the rebuilt session, or `None` when
  /// the parked policy is still current.
  pub(super) async fn revalidate_idle_acl(
    &self,
    idle: &ValkeyIdle,
  ) -> CoreResult<Option<(OrgId, Tso)>, BaseError> {
    let Some(identity) = idle.identity.as_deref() else {
      return Ok(None);
    };
    let org_id = identity.org_id;
    if !self.idle_acl_needs_reload(idle, identity)? {
      return Ok(None);
    }
    let role_name = identity.role_name.as_str();
    let org_name = identity.org_name.as_str();
    let snapshot_tso = self
      .sync_acl_if_dirty(org_id, org_name, true)
      .await
      .map_err(BaseError::from)?;
    // Keep the original login watermark across the asynchronous refresh.
    // A password change can leave the compiled policy identical.
    let login_changed = {
      let sync = self.acl_sync.borrow();
      sync
        .login_change_tso(org_id, role_name)
        .is_some_and(|ts| !idle.acl_watermark_covers(org_id, ts))
        || sync
          .role_change_tso(org_id, identity.role_id)
          .is_some_and(|ts| !idle.acl_watermark_covers(org_id, ts))
    };
    if login_changed {
      return Err(BaseError::Auth);
    }
    let record = self
      .auth()
      .get_user(org_name, role_name)
      .map_err(BaseError::from)?;
    let Some(record) = record else {
      return Err(BaseError::Auth);
    };
    if !record.enabled {
      return Err(BaseError::Auth);
    }
    let policy = self.auth().effective_policy(org_name, &record);
    if policy != *idle.policy {
      return Err(BaseError::Auth);
    }
    if identity.user_id.is_some() {
      // Re-resolve the directory-bound login: a disabled user, a changed
      // dedicated database or a revoked database grant must close the parked
      // session instead of resuming stale authority.
      // A bound login keeps the named database target in `db_id`; the
      // logical database selected inside the scope is not its login name.
      let db_name = if idle.bound_db() {
        identity.db_id.get().to_string()
      } else {
        identity.db_name.as_str().to_owned()
      };
      let req = anydb_engine_spi::EngineLoginReq {
        engine: anydb_base::EngineKind::Valkey,
        role_name,
        database_name: db_name.as_str(),
        org_hint: Some(org_name),
        sni_host: None,
        is_tls: idle.is_tls(),
        default_org: None,
      };
      let abort = AbortSource::new();
      let mut resolved = EngineAuthSpi::resolve_auth(
        self.auth().plane(),
        &req,
        anydb_base::TimeoutBudget::empty(),
        &abort.token(),
      )
      .await
      .map_err(|_| BaseError::Auth)?;
      if resolved.identity.user_id != identity.user_id
        || resolved.identity.role_id != identity.role_id
        || resolved.identity.db_id != identity.db_id
        || resolved.identity.org_id != identity.org_id
      {
        return Err(BaseError::Auth);
      }
      if resolved.bound_db {
        let control = anydb_org::TiKvOrgStore::new(self.control_client().clone());
        let verified = verify_bound_login(
          self.backend.client(),
          &control,
          resolved.dedicated_db_id,
          &mut resolved.identity,
          anydb_base::TimeoutBudget::empty(),
        )
        .await
        .map_err(|_| BaseError::Auth)?;
        if !verified {
          return Err(BaseError::Auth);
        }
      }
    }
    // The rebuilt session must cover both the newest commit observed by this
    // core and the snapshot the refresh actually scanned, so the later of the
    // two always wins.
    let tso = self
      .acl_change_tso(org_id)
      .unwrap_or(0)
      .max(snapshot_tso.map_or(0, Tso::get));
    Ok(Some((org_id, Tso::new(tso))))
  }
}
