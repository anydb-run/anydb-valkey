//! Fixed management views served on the shared management listener.
//!
//! Every key is a protocol-level view resolved from the authenticated
//! organization. Physical storage keys are never accepted from the client.
use std::sync::LazyLock;

use anydb_admin_core::AdminIdentity;
use anydb_base::{OrgId, RoleId, RoleScope, UserId};
use anydb_org::{DEFAULT_ORG, OrgRole, seed_org_id};

use crate::ValkeySession;

mod admin_store;
mod bill;
mod cursor;
mod directory;
mod dispatch;
mod group;
mod recovery;
mod scan;
mod usage;
mod view;

type BytePage = Vec<(Vec<u8>, Vec<u8>)>;

/// Milliseconds in one UTC day.
pub(super) const DAY_MS: u64 = 86_400_000;
/// Maximum point reads in one pipeline round trip.
pub(super) const READ_BATCH: usize = 64;
/// Upper bound on evidence rows accepted by one recovery command.
pub(super) const GAP_RECOVERY_ROW_MAX: usize = 65_536;

pub(crate) use admin_store::{
  admin_hmget, admin_hscan, exec_admin_store_cmd, is_admin_store_key,
};

// A renamed organization must not inherit privileged access by taking the old name.
pub(super) static SYSTEM_ORG: LazyLock<OrgId> = LazyLock::new(|| seed_org_id(DEFAULT_ORG));

/// Returns the trusted system organization owning management-plane metadata.
#[inline]
pub(crate) fn system_org() -> OrgId {
  *SYSTEM_ORG
}

/// Identity and authorization version captured when the management login succeeded.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct ManagementIdentity {
  /// Trusted organization id from the directory snapshot.
  pub org_id: OrgId,
  /// Trusted organization routing name.
  pub org_name: String,
  /// Authenticated role id.
  pub role_id: RoleId,
  /// Authenticated role name.
  pub role_name: String,
  /// Bound user identity, when present.
  pub user_id: Option<UserId>,
  /// Persistent role scope.
  pub scope: RoleScope,
  /// Authorization snapshot version of this session.
  pub version: u64,
  /// Whether this identity is the platform system organization.
  pub platform: bool,
}

impl ManagementIdentity {
  /// Projects into the protocol-agnostic control-plane identity.
  pub(crate) fn as_admin_identity(&self) -> AdminIdentity {
    AdminIdentity {
      org_id: self.org_id,
      org_name: self.org_name.clone(),
      role_id: self.role_id,
      role_name: self.role_name.clone(),
      user_id: self.user_id,
      scope: self.scope,
      platform: self.platform,
    }
  }
}

/// Resolves the management identity from one authenticated management session.
pub(crate) fn management_identity(session: &ValkeySession) -> Option<ManagementIdentity> {
  if !session.password_login
    || session.db_id.get() != 0
    || session.subscribed
    || session.database_id().is_some()
  {
    return None;
  }
  let login = session.identity.as_ref()?;
  let version = session
    .acl_sync
    .watermark
    .and_then(|(org, tso)| (org == login.org_id).then_some(tso.get()))
    .unwrap_or(0);
  let platform = login.org_id == *SYSTEM_ORG
    && login.org_name.as_str() == DEFAULT_ORG
    && login.scope <= RoleScope::OrgAdmin;
  if login.org_id == *SYSTEM_ORG && !platform {
    return None;
  }
  Some(ManagementIdentity {
    org_id: login.org_id,
    org_name: login.org_name.to_string(),
    role_id: login.role_id,
    role_name: login.role_name.to_string(),
    user_id: login.user_id,
    scope: login.scope,
    version,
    platform,
  })
}

pub(crate) fn role_live(role: &OrgRole, meta: Option<&anydb_org::OrgMeta>, now_us: u64) -> bool {
  let org_ok =
    meta.is_none_or(|meta| !meta.suspended && meta.enabled_engine_set.contains(role.engine));
  let live = role.can_login
    && role.conn_limit != 0
    && role.valid_until_us.is_none_or(|until| until > now_us);
  org_ok && live
}
