//! Idempotent cluster-wide Valkey default-org bootstrap over `<prefix>_sys`.
//!
//! Delegates org, allocation, and `default` role seeding to
//! [`anydb_org::bootstrap_default_engine`] so Valkey shares the same
//! retry and idempotency guarantees as every other engine.

use anydb_base::{AuthCredential, EngineKind, KeyspaceId, RoleScope, TimeoutCeiling};
use anydb_kv::KvClient;
use anydb_net::Shutdown;
pub use anydb_org::seed_org_id;
use anydb_org::{DEFAULT_ROLE_OID, EngineBootstrapReq, bootstrap_default_engine};

use crate::{Error, Result, ValkeyOrgStore, sha256};

/// Default Valkey login role name.
const DEFAULT_ROLE_NAME: &str = "default";

/// Deployment parameters for seeding the default Valkey org and role.
pub struct ValkeyBootstrapReq<'a> {
  /// Default org routing name when the client omits an org prefix.
  pub org_name: &'a str,
  /// TiKV API v2 keyspace identifier backing Valkey data keys.
  pub keyspace_id: KeyspaceId,
  /// Optional startup password hashed into `AuthCredential::ValkeySha256`.
  pub password: Option<&'a str>,
  /// Hard timeout ceiling installed when creating a missing default org.
  pub timeout_ceiling: TimeoutCeiling,
}

/// Idempotently seeds the default Valkey org, allocation, and `default` role in `<prefix>_sys`.
///
/// `stop` is polled before every attempt and after every backoff, so a
/// shutting-down core abandons the bootstrap instead of waiting out its budget.
///
/// # Errors
///
/// Returns the first fatal control-plane error, `anydb_base::Error::Canceled` once
/// `stop` is hit, or the last retryable error when the attempt budget ends.
pub async fn bootstrap_default_valkey<B: KvClient + 'static>(
  store: &ValkeyOrgStore<B>,
  req: &ValkeyBootstrapReq<'_>,
  stop: &Shutdown,
) -> Result<()> {
  let credential = match req.password {
    Some(pw) if !pw.is_empty() => AuthCredential::ValkeySha256(sha256(pw.as_bytes())),
    _ => AuthCredential::None,
  };
  let engine_req = EngineBootstrapReq {
    engine: EngineKind::Valkey,
    org_name: req.org_name,
    keyspace_id: req.keyspace_id,
    role_name: DEFAULT_ROLE_NAME,
    role_oid: DEFAULT_ROLE_OID,
    role_scope: RoleScope::OrgAdmin,
    credential,
    can_create_db: false,
    can_create_role: false,
    timeout_ceiling: req.timeout_ceiling,
  };
  bootstrap_default_engine(store, &engine_req, || stop.hit())
    .await
    .map(|_| ())
    .map_err(|err| Error::Base(err.to_base()))
}
