use super::*;

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Records one ACL denial in the bounded `ACL LOG` ring.
  pub(crate) fn acl_log_record(&self, session: &ValkeySession, reason: DenyReason, object: &[u8]) {
    let context = if session.in_multi {
      "multi"
    } else {
      "toplevel"
    };
    self.acl_log_record_with(session, reason, context, object);
  }

  /// Records one ACL denial under an explicit execution context.
  pub(crate) fn acl_log_record_with(
    &self,
    session: &ValkeySession,
    reason: DenyReason,
    context: &'static str,
    object: &[u8],
  ) {
    let username = session
      .identity
      .as_ref()
      .map_or("default", |identity| identity.role_name.as_str());
    self.acl_log_entry(AclDeny {
      org_id: session.org_id(),
      reason,
      context,
      object,
      username,
      client_id: session.client_id,
    });
  }

  /// Records one ACL denial described by `deny`.
  pub(crate) fn acl_log_entry(&self, deny: AclDeny<'_>) {
    self.acl_log.borrow_mut().record(deny);
  }

  /// Records one rejected credential under the org it resolved to.
  ///
  /// Upstream stores the attempted user name both as the object and as the
  /// entry user, because the session never authenticated.
  pub(crate) fn acl_log_auth_failure(&self, org_id: OrgId, username: &str, client_id: u64) {
    self.acl_log.borrow_mut().record(AclDeny {
      org_id,
      reason: DenyReason::Auth,
      context: "toplevel",
      object: username.as_bytes(),
      username,
      client_id,
    });
  }
  /// Deployment default org used when no routing hint is present.
  #[inline]
  #[must_use]
  pub(crate) fn default_org(&self) -> Option<&str> {
    self.default_org.as_ref().map(LocalHipStr::as_str)
  }
  /// Kills one active connection by wire `client_id` inside `org_id`.
  pub(crate) fn kill_session_by_id(&self, org_id: OrgId, client_id: u64) -> u64 {
    self.active.kill_by_id(org_id, client_id)
  }
  /// Kills every active connection in `org_name` authenticated as `user`.
  pub(crate) fn kill_session_by_user(
    &self,
    org_name: &str,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    self.active.kill_by_user(org_name, user, skip_client_id)
  }
  /// Compute node identifier of this listener.
  #[inline]
  #[must_use]
  pub(crate) const fn node_id(&self) -> u64 {
    self.node_id
  }
  /// Worker core index of this listener.
  #[inline]
  #[must_use]
  pub(crate) const fn core_id(&self) -> u32 {
    self.core_id
  }
  /// Allocates the next wire connection identifier.
  ///
  /// Bit 63 stays clear so the signed wire form never clamps. The high 32 bits
  /// carry the full stateless `node_id`, the next 8 carry the worker core and
  /// the low 23 are a per-core sequence mixed with a golden-ratio step. An odd
  /// multiplier is a bijection modulo `2^23`, so distinct per-core sequence
  /// values never collide and two cores of one node cannot alias each other.
  ///
  /// The sequence lives on the shared active-session table, so a plaintext and
  /// a TLS listener of one core draw from one counter instead of two.
  fn next_client_id(&self) -> u64 {
    let mixed = self.active.next_seq().wrapping_mul(CLIENT_ID_STEP);
    make_client_id(self.node_id, self.core_id, mixed)
  }
  /// Negotiates one accepted transport into an authenticated connection.
  pub(crate) async fn login(&self, raw: RawConn, abort: AbortToken) -> Result<ValkeyConn> {
    if abort.is_aborted() {
      return Err(Error::Base(BaseError::Canceled));
    }
    self.record_connection();
    let (stream, peer) = match raw {
      RawConn::Tcp(stream, peer) => (stream, Some(peer)),
      RawConn::Uds(_) => return Err(Error::Uds),
    };
    let (wire, sni) = match &self.tls {
      Some(slot) => {
        let (tls, captured) = slot
          .get()
          .accept_with_sni(stream)
          .await
          .map_err(|_| Error::Protocol("TLS handshake failed"))?;
        (
          ValkeyWire::new(IoStream::Tls(tls), peer),
          captured.map(|host| LocalHipStr::from(String::from(host))),
        )
      }
      None => (ValkeyWire::new(IoStream::Tcp(stream), peer), None),
    };
    let client_id = self.next_client_id();
    let mut token = [0_u8; CANCEL_SECRET_BYTE];
    if fill_random(&mut token).is_err() {
      // A predictable cancel secret would let a peer cancel foreign queries.
      return Err(Error::Auth);
    }
    let mut session = ValkeySession::new(self.version, client_id, token, self.node_id);
    session.peer = peer;
    session.is_tls = wire.is_tls();
    session.sni = sni;
    session.usage_sink = self.usage.as_ref().map(UsageSender::sink);
    let mut conn = ValkeyConn {
      wire,
      session,
      arg_buf: Vec::new(),
      out: LocalBufMut::new(),
      lease: None,
      id: 0,
    };
    self.try_default_login(&mut conn, &abort).await;
    Ok(conn)
  }
  /// Authenticates the deployment default user when one is configured.
  async fn try_default_login(&self, conn: &mut ValkeyConn, abort: &AbortToken) {
    let mut sync = conn.session.acl_sync;
    // The canonical peer text formats into a fixed stack buffer, so one login
    // allocates nothing for the resolver.
    let peer_text = conn
      .wire
      .peer()
      .map(|addr| StackIpText::of(addr.ip().to_canonical()));
    let peer_host = peer_text.as_ref().map(StackIpText::as_str);
    let budget = TimeoutBudget::new(Some(Instant::now() + STARTUP_TIMEOUT), None, None);
    let resolved = {
      let req = self.login_req(conn, "default", None);
      self
        .resolve_login_synced(&req, peer_host, budget, abort, &mut sync)
        .await
    };
    conn.session.acl_sync = sync;
    let Ok(lookup) = resolved else {
      // The deployment default user is not usable for this peer, so the
      // connection must authenticate explicitly.
      conn.session.auth_required = true;
      return;
    };
    if !lookup.allows_implicit_login() {
      // A verifier-protected default user is never installed implicitly.
      conn.session.auth_required = true;
      return;
    }
    let Ok(lease) = self
      .auth
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), abort)
      .await
    else {
      conn.session.auth_required = true;
      return;
    };
    conn.session.authenticate(lookup);
    conn.lease = Some(lease);
  }
  /// Builds one login request from the current session routing facts.
  fn login_req<'a>(
    &'a self,
    conn: &'a ValkeyConn,
    role_name: &'a str,
    org_hint: Option<&'a str>,
  ) -> EngineLoginReq<'a> {
    EngineLoginReq {
      engine: EngineKind::Valkey,
      role_name,
      database_name: conn.session.db_name.as_str(),
      org_hint,
      sni_host: conn.session.sni.as_ref().map(LocalHipStr::as_str),
      is_tls: conn.session.is_tls,
      default_org: self.default_org.as_ref().map(LocalHipStr::as_str),
    }
  }
  /// Releases the reserved slot of one closed connection.
  pub(crate) async fn close_conn(&self, mut conn: ValkeyConn) {
    self.active.remove(conn.session.client_id);
    let scope = conn.session.repl_link.map(|link| link.session.scope);
    let detached = self
      .outbound
      .borrow_mut()
      .detach_client(conn.session.client_id);
    if detached && let Some(scope) = scope {
      self.broadcast_repl_scope(scope.org_id, scope.db_id);
    }
    conn.session.flush_usage();
    if conn.session.retry_usage().await.is_err() {
      log::warn!("Valkey usage collector closed before disconnect");
    }
    if let Some(lease) = conn.lease.take() {
      let _ = self.auth.release_conn_lease(lease).await;
    }
    if let Some(lease) = conn.session.lease.take() {
      let _ = self.auth.release_conn_lease(lease).await;
    }
    self.release_guard(conn.id).await;
  }
  /// Releases the slot reserved for one driver connection identifier.
  pub(crate) async fn release_guard(&self, id: u64) {
    let lease = self.guard.borrow_mut().remove(&id);
    if let Some(lease) = lease {
      let _ = self.auth.release_conn_lease(lease).await;
    }
  }
  /// Parks one connection at a clean boundary.
  pub(crate) async fn park_conn(
    &self,
    mut conn: ValkeyConn,
    abort: AbortToken,
  ) -> RunOutcome<ValkeyIdle> {
    self.active.remove(conn.session.client_id);
    conn.session.flush_usage();
    if conn.session.retry_usage().await.is_err() {
      self.close_conn(conn).await;
      return RunOutcome::Closed;
    }
    if let Some(lease) = conn.session.lease.take() {
      if conn.id != 0 {
        self.guard.borrow_mut().insert(conn.id, lease);
      } else {
        conn.lease = Some(lease);
      }
    }
    if let Some(lease) = conn.lease.take()
      && conn.id != 0
    {
      self.guard.borrow_mut().insert(conn.id, lease);
    }
    let peer = conn.wire.peer();
    let policy = shared_idle_policy(self.auth.as_ref(), &conn.session);
    let Ok((io, tls)) = conn.wire.into_idle() else {
      return RunOutcome::Closed;
    };
    RunOutcome::Idle(Box::new(IdleParkReq {
      io,
      tls,
      abort,
      session: ValkeyIdle::new(conn.session, policy, peer),
      deep_delay_ms: 0,
    }))
  }
  /// Resolves when the session receives either a pub/sub push or a monitor
  /// line, so a parked monitoring loop flushes at once.
  pub(crate) async fn await_outbound(&self, session: &ValkeySession) {
    match &session.monitor {
      Some(_) => {
        hio::select(self.await_push(session), self.await_monitor(session)).await;
      }
      None => self.await_push(session).await,
    }
  }

  /// Flushes every push frame queued for one subscribed connection.
  ///
  /// Returns `false` when the reply or the outbox encoding failed, so the
  /// caller closes the connection instead of dropping the frame silently.
  pub(crate) async fn flush_push(&self, conn: &mut ValkeyConn) -> bool {
    conn.out.clear();
    if self.take_push(&mut conn.session, &mut conn.out).is_err() {
      return false;
    }
    if let Some(monitor) = &conn.session.monitor
      && monitor.drain(&mut conn.out).is_err()
    {
      return false;
    }
    if conn.out.is_empty() {
      return true;
    }
    let write = conn.wire.write_reply(&mut conn.out).await;
    let reply_byte = conn.wire.take_tx_byte();
    conn.session.add_usage(reply_byte, 0, 0, 0);
    write.is_ok()
  }
}
