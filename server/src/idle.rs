//! Active Valkey connections and their dehydrated idle overlays.

use core::{mem::size_of, net::SocketAddr, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::{Error as BaseError, OrgId};
use anydb_engine_spi::{ConnLease, DehydratedOverlay, IdleSessionSpi, SessionIdentity};
use anydb_kv::KvClient;
use hio_buf::LocalBufMut;

use crate::{
  acl::AclPolicy,
  auth::ValkeyAuthPlane,
  session::{ValkeySession, decode_idle_overlay},
  wire::ValkeyWire,
};

/// Active Valkey session transport and state.
pub struct ValkeyConn {
  /// Buffered RESP transport.
  pub(crate) wire: ValkeyWire,
  /// Session state, moved in place between the loop and the idle pool.
  pub(crate) session: ValkeySession,
  /// Reused argument buffer of the active pipeline loop.
  pub(crate) arg_buf: Vec<Vec<u8>>,
  /// Reusable reply encoder of this connection.
  pub(crate) out: LocalBufMut,
  /// Reserved connection slot until the driver reports the identifier.
  pub(crate) lease: Option<ConnLease>,
  /// Driver connection identifier; zero before `conn_started`.
  pub(crate) id: u64,
}
impl ValkeyConn {
  /// Whether the connection can be dehydrated at the current boundary.
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    self.wire.is_clean_idle() && self.session.is_clean_idle()
  }
}
/// Size budget of one idle slot, mirroring the driver's idle overlay bound.
const IDLE_SLOT_MAX_BYTE: usize = 112;
/// Bit flag: the deployment default user still requires an explicit `AUTH`.
const IDLE_AUTH_REQUIRED: u8 = 1 << 0;
/// Bit flag: the transport negotiated TLS.
const IDLE_TLS: u8 = 1 << 1;
/// Bit flag: an ACL scan watermark was captured with the policy.
const IDLE_ACL_WATERMARK: u8 = 1 << 2;
/// Bit flag: the login is bound to one named database scope.
const IDLE_BOUND_DB: u8 = 1 << 3;
/// The idle slot stays inside the driver's idle overlay budget.
const _: () = assert!(size_of::<ValkeyIdle>() <= IDLE_SLOT_MAX_BYTE);

/// Idle Valkey session state kept while a socket rests in the idle pool.
///
/// The slot holds only shared handles and scalars; the active [`ValkeySession`]
/// is released at the idle boundary and the encoded mutable state rests in
/// `payload`. Resuming decodes the payload and rebuilds a fresh session.
pub struct ValkeyIdle {
  /// Shared authentication and routing identity; `None` before a login.
  pub identity: Option<Rc<SessionIdentity>>,
  /// Shared compiled ACL policy of the authenticated user.
  pub policy: Rc<AclPolicy>,
  /// Encoded mutable state, taken by [`Self::dehydrate_overlay`].
  payload: Option<Box<[u8]>>,
  /// Wire connection identifier.
  pub client_id: u64,
  /// Driver-assigned connection identifier; zero before `conn_started`.
  pub driver_id: u64,
  /// Peer address used to rebuild the connection.
  pub peer: Option<SocketAddr>,
  /// Relative idle-session timeout carried by the session.
  pub idle_timeout_ms: u64,
  /// Session flags: authentication, TLS and ACL-watermark presence.
  flags: u8,
  /// Org of the ACL scan that fed `policy`, zero without a watermark.
  acl_wm_org: u64,
  /// TSO of the ACL scan that fed `policy`.
  acl_wm_tso: u64,
}
impl ValkeyIdle {
  /// Wraps one session for idle parking and releases the active session state.
  ///
  /// `policy` is the shared compiled policy of the authenticated role, so an
  /// idle slot never deep-copies the policy vectors of a resident role.
  #[must_use]
  pub fn new(session: ValkeySession, policy: Rc<AclPolicy>, peer: Option<SocketAddr>) -> Self {
    let idle_timeout_ms = session.idle_timeout_ms();
    let identity = session.identity.clone().map(Rc::new);
    let mut flags = 0_u8;
    if session.auth_required {
      flags |= IDLE_AUTH_REQUIRED;
    }
    if session.is_tls {
      flags |= IDLE_TLS;
    }
    if session.database_id().is_some() {
      flags |= IDLE_BOUND_DB;
    }
    let (acl_wm_org, acl_wm_tso) = match session.acl_sync.watermark {
      Some((org_id, tso)) => {
        flags |= IDLE_ACL_WATERMARK;
        (org_id.get(), tso.get())
      }
      None => (0, 0),
    };
    let payload = Some(session.encode_idle_overlay().into_boxed_slice());
    Self {
      identity,
      policy,
      payload,
      client_id: session.client_id,
      driver_id: session.driver_id,
      peer,
      idle_timeout_ms,
      flags,
      acl_wm_org,
      acl_wm_tso,
    }
  }

  /// Whether the parked policy already covers ACL commits up to `tso`.
  #[must_use]
  pub(crate) fn acl_watermark_covers(&self, org_id: OrgId, tso: u64) -> bool {
    self.flags & IDLE_ACL_WATERMARK != 0
      && self.acl_wm_org == org_id.get()
      && self.acl_wm_tso >= tso
  }
  /// Whether the deployment default user still requires an explicit `AUTH`.
  #[inline]
  #[must_use]
  pub const fn auth_required(&self) -> bool {
    self.flags & IDLE_AUTH_REQUIRED != 0
  }
  /// Whether the transport negotiated TLS.
  #[inline]
  #[must_use]
  pub const fn is_tls(&self) -> bool {
    self.flags & IDLE_TLS != 0
  }

  /// Whether the parked login is bound to one named database scope.
  #[inline]
  #[must_use]
  pub(crate) const fn bound_db(&self) -> bool {
    self.flags & IDLE_BOUND_DB != 0
  }
  /// Rebuilds the active session from the parked light handle and overlay.
  ///
  /// # Errors
  ///
  /// Returns [`BaseError::Protocol`] when the overlay was dropped without being
  /// restored, so a session never resumes with a zeroed cancel secret.
  pub fn rebuild_session(&self) -> CoreResult<ValkeySession, BaseError> {
    let raw = self
      .payload
      .as_deref()
      .ok_or(BaseError::Protocol("Valkey idle session overlay is gone"))?;
    let state = decode_idle_overlay(raw).map_err(BaseError::from)?;
    Ok(ValkeySession::from_idle(
      self.identity.as_deref().cloned(),
      (*self.policy).clone(),
      self.client_id,
      self.driver_id,
      self.peer,
      state,
    ))
  }
}
impl IdleSessionSpi for ValkeyIdle {
  #[inline]
  fn idle_timeout_ms(&self) -> u64 {
    self.idle_timeout_ms
  }
  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    let payload = self.payload.take()?;
    Some(DehydratedOverlay { payload })
  }
  fn rehydrate_overlay(&mut self, payload: &[u8]) -> CoreResult<(), BaseError> {
    if payload.is_empty() {
      return Err(BaseError::Protocol("empty Valkey idle overlay"));
    }
    decode_idle_overlay(payload).map_err(BaseError::from)?;
    self.payload = Some(payload.into());
    Ok(())
  }
}
/// Returns the shared policy handle of one session for idle parking.
///
/// A resident role without a runtime ACL override reuses one `Rc<AclPolicy>`
/// per org and role, so repeated dehydration never deep-copies the policy
/// vectors; a runtime override keeps a private copy because it can change at
/// any time.
pub(crate) fn shared_idle_policy<B: KvClient + 'static>(
  auth: &ValkeyAuthPlane<B>,
  session: &ValkeySession,
) -> Rc<AclPolicy> {
  match &session.identity {
    Some(identity) => auth.shared_policy(
      identity.org_id,
      identity.role_id,
      identity.org_name.as_str(),
      identity.role_name.as_str(),
      &session.policy,
    ),
    None => Rc::new(session.policy.clone()),
  }
}
