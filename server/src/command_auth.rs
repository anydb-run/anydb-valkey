//! `HELLO`, `AUTH` and the login resolution path.
//!
//! Login negotiates the RESP dialect, installs a client name and authenticates
//! an inline or standalone credential. It is split from the command dispatcher
//! so the dispatch module stays focused on routing and ACL enforcement.

use core::str::from_utf8;
use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, EngineKind, Error as BaseError, TimeoutBudget, Tso};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  AuthArg, HelloArg, put_array_len, put_err_msg, put_integer, put_map_len, put_ok,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  AdminPlane,
  command::{SERVER_VERSION, SessionControl},
  command_acl::valid_login_text,
  command_admin::client_name_text,
  error::{Error, Result},
  login_reply::{clamp_i64, put_str, put_wrongpass},
  meta_store::AuthRefreshCtx,
  provision::{namespace, verify_bound_login},
  server::ValkeyServer,
  session::ValkeySession,
};

/// Bound on one `AUTH` lookup.
const AUTH_TIMEOUT: Duration = Duration::from_secs(5);

/// One login attempt parsed from `AUTH` or `HELLO`.
struct LoginSpec<'a> {
  /// ACL user name, possibly carrying `<user>@<org>`.
  user: &'a str,
  /// Explicit org from `AUTH <org>:<password>`.
  org_hint: Option<&'a str>,
  /// Plain password credential.
  password: &'a [u8],
}

/// Whether one invocation enters `AUTH` or `HELLO ... AUTH`.
fn is_management_auth_attempt(arg_li: &[Vec<u8>]) -> bool {
  let Some((name, rest)) = arg_li.split_first() else {
    return false;
  };
  if name.eq_ignore_ascii_case(b"AUTH") {
    return true;
  }
  if !name.eq_ignore_ascii_case(b"HELLO") {
    return false;
  }
  let mut idx = usize::from(
    rest
      .first()
      .is_some_and(|raw| raw.as_slice() == b"2" || raw.as_slice() == b"3"),
  );
  while let Some(token) = rest.get(idx) {
    if token.eq_ignore_ascii_case(b"AUTH") {
      return true;
    }
    idx += if token.eq_ignore_ascii_case(b"SETNAME") {
      2
    } else {
      1
    };
  }
  false
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Drops every previous management authority before an auth attempt is
  /// parsed or validated, so a failed reauthentication cannot keep the old
  /// identity, lease, guard or ACL sync watermark.
  pub(crate) async fn reset_management_login_for_auth(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
  ) {
    if self.auth.admin_plane != AdminPlane::Management || !is_management_auth_attempt(arg_li) {
      return;
    }
    if let Some(old) = session.lease.take() {
      let _ = Box::pin(self.auth().release_conn_lease(old)).await;
    }
    if session.driver_id != 0 {
      Box::pin(self.release_guard(session.driver_id)).await;
    }
    session.logout();
    session.acl_sync = Default::default();
  }

  /// Serves `HELLO [2|3] [AUTH user pass] [SETNAME name]`.
  pub(crate) async fn cmd_hello(
    &self,
    session: &mut ValkeySession,
    arg: HelloArg<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    // Validate the handshake options before any of them takes effect, so a
    // rejected `AUTH` leaves the dialect and the client name untouched.
    let pending_name = match arg.setname {
      Some(raw) => match client_name_text(raw) {
        Some(name) => Some(name),
        None => {
          put_err_msg(out, b"invalid client name")?;
          return Ok(SessionControl::Continue);
        }
      },
      None => None,
    };
    if let Some(auth) = arg.auth {
      let spec = LoginSpec {
        user: from_utf8(auth.user).unwrap_or(""),
        org_hint: None,
        password: auth.pass,
      };
      if !Box::pin(self.do_auth(session, spec, out, abort)).await? {
        return Ok(SessionControl::Continue);
      }
    }
    // Commit the dialect and the name only after every option succeeded.
    if let Some(version) = arg.version {
      session.set_version(version);
    }
    if let Some(name) = pending_name {
      session.client_name = Some(name);
    }
    let version = session.version;
    put_map_len(out, version, Some(7))?;
    put_str(out, "server")?;
    put_str(out, "valkey")?;
    put_str(out, "version")?;
    put_str(out, SERVER_VERSION)?;
    put_str(out, "proto")?;
    put_integer(out, i64::from(version.hello_ver()))?;
    put_str(out, "id")?;
    put_integer(out, clamp_i64(session.client_id))?;
    put_str(out, "mode")?;
    put_str(out, "standalone")?;
    put_str(out, "role")?;
    let role = if self.repl.borrow().is_replica(session.data_scope()) {
      "slave"
    } else {
      "master"
    };
    put_str(out, role)?;
    put_str(out, "modules")?;
    put_array_len(out, Some(0))?;
    Ok(SessionControl::Continue)
  }

  /// Serves `AUTH [user] password` and `AUTH <org>:<password>`.
  pub(crate) async fn cmd_auth(
    &self,
    session: &mut ValkeySession,
    arg: AuthArg<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let spec = match arg.user {
      Some(user) => LoginSpec {
        user: from_utf8(user).unwrap_or(""),
        org_hint: None,
        password: arg.pass,
      },
      None => match arg.pass.iter().position(|byte| *byte == b':') {
        Some(idx) => LoginSpec {
          user: "default",
          org_hint: Some(from_utf8(&arg.pass[..idx]).unwrap_or("")),
          password: &arg.pass[idx + 1..],
        },
        None => LoginSpec {
          user: "default",
          org_hint: None,
          password: arg.pass,
        },
      },
    };
    if Box::pin(self.do_auth(session, spec, out, abort)).await? {
      put_ok(out)?;
    }
    Ok(SessionControl::Continue)
  }

  /// Resolves, verifies and installs one login.
  async fn do_auth(
    &self,
    session: &mut ValkeySession,
    spec: LoginSpec<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<bool> {
    if !valid_login_text(spec.user.as_bytes())
      || spec
        .org_hint
        .is_some_and(|org| !valid_login_text(org.as_bytes()))
    {
      self.acl_log_auth_failure(session.org_id(), spec.user, session.client_id);
      put_wrongpass(out)?;
      return Ok(false);
    }
    let peer_host = session
      .peer
      .map(|addr| addr.ip().to_canonical().to_string());
    // A reauthentication of a bound named login keeps its target database even
    // after the connection selected another logical database inside the scope.
    let bound_target = session.database_id();
    let login_db_name = bound_target.map_or_else(
      || session.db_name.clone(),
      |db_id| format!("{}", db_id.get()).into(),
    );
    let req = EngineLoginReq {
      engine: EngineKind::Valkey,
      role_name: spec.user,
      database_name: login_db_name.as_str(),
      org_hint: spec.org_hint,
      sni_host: session.sni.as_ref().map(LocalHipStr::as_str),
      is_tls: session.is_tls,
      default_org: self.default_org(),
    };
    let now = Instant::now();
    let mut budget = session.statement_budget(now);
    if budget.stmt_deadline.is_none() {
      budget = TimeoutBudget::new(Some(now + AUTH_TIMEOUT), None, None);
    }
    // Failed reauthentication must not advance the current login's watermark.
    let mut acl_sync = session.acl_sync;
    let mut lookup = match Box::pin(self.resolve_login_synced(
      &req,
      peer_host.as_deref(),
      budget,
      abort,
      &mut acl_sync,
    ))
    .await
    {
      Ok(lookup) => lookup,
      Err(Error::Auth) | Err(Error::Base(BaseError::Auth)) => {
        self.acl_log_auth_failure(session.org_id(), spec.user, session.client_id);
        put_wrongpass(out)?;
        return Ok(false);
      }
      Err(err) => return Err(err),
    };
    // A login that leaves the previous named scope must not inherit the
    // synthetic database name used to re-resolve that bound target.
    if let Some(target) = bound_target
      && !lookup.auth.bound_db
      && lookup.auth.identity.engine == EngineKind::Valkey
      && lookup.auth.identity.db_id == target
    {
      lookup.auth.identity.db_id = DatabaseId::new(0);
      lookup.auth.identity.db_name = LocalHipStr::borrowed("0");
    }
    if !lookup.verify_password(spec.password) {
      let org_id = lookup.org_id();
      let org_name = lookup.auth.identity.org_name.clone();
      if let Some(refreshed) = Box::pin(self.refresh_acl_after_auth_miss(
        AuthRefreshCtx {
          req: &req,
          peer_host: peer_host.as_deref(),
          budget,
          abort,
          org_id,
          org_name: org_name.as_str(),
        },
        &mut acl_sync,
      ))
      .await?
      {
        lookup = refreshed;
      }
      if !lookup.verify_password(spec.password) {
        self.acl_log_auth_failure(org_id, spec.user, session.client_id);
        put_wrongpass(out)?;
        return Ok(false);
      }
    }
    if lookup.auth.bound_db {
      let control = anydb_org::TiKvOrgStore::new(self.control_client().clone());
      if self.auth.admin_plane != AdminPlane::Business
        || !verify_bound_login(
          self.backend.client(),
          &control,
          lookup.auth.dedicated_db_id,
          &mut lookup.auth.identity,
          budget,
        )
        .await?
      {
        put_wrongpass(out)?;
        return Ok(false);
      }
    }
    let old_org = session.data_scope();
    let new_org = if lookup.auth.bound_db {
      namespace(lookup.auth.identity.db_id)
    } else {
      lookup.auth.identity.org_id
    };
    if old_org != new_org && (session.in_multi || session.monitor.is_some()) {
      put_err_msg(out, b"cannot switch databases in MULTI or MONITOR")?;
      return Ok(false);
    }
    let org_id = lookup.org_id();
    let pending_tso = acl_sync
      .watermark
      .filter(|(owner, _)| *owner == org_id)
      .map_or(Tso::ZERO, |(_, tso)| tso);
    self
      .active
      .set_pending_login(session.client_id, org_id, pending_tso);
    if let Some(old) = session.lease.take() {
      let _ = Box::pin(self.auth().release_conn_lease(old)).await;
    }
    if session.driver_id != 0 {
      Box::pin(self.release_guard(session.driver_id)).await;
    }
    let lease = match Box::pin(self.auth().acquire_conn_lease(
      &lookup,
      TimeoutBudget::empty(),
      abort,
    ))
    .await
    {
      Ok(lease) => lease,
      Err(_) => {
        self.active.clear_pending_login(session.client_id);
        // The previous slot is already gone, so fail closed instead of
        // leaving an authenticated session without a connection lease.
        session.logout();
        put_err_msg(out, b"max number of clients reached")?;
        return Ok(false);
      }
    };
    if self.stale_login(
      org_id,
      lookup.auth.identity.role_name.as_str(),
      acl_sync.watermark,
    ) {
      self.active.clear_pending_login(session.client_id);
      let _ = Box::pin(self.auth().release_conn_lease(lease)).await;
      session.logout();
      put_wrongpass(out)?;
      return Ok(false);
    }
    session.acl_sync = acl_sync;
    session.authenticate(lookup);
    // Publish the new watermark before the connection yields again so a
    // revocation that lands after this login never disconnects it.
    self.active.sync(session);
    if let Some(monitor) = session.monitor.as_mut() {
      monitor.set_org(new_org);
    }
    if old_org != new_org {
      session.clear_access();
    }
    session.lease = Some(lease);
    Ok(true)
  }
}
