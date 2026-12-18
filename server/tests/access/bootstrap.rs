//! Regression tests for idempotent Valkey default-org bootstrapping.

use core::time::Duration;
use std::time::Instant;

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
};
use anydb_engine_spi::EngineLoginReq;
use anydb_net::Shutdown;
use anydb_org::{EnabledEngineSet, OrgLoader, OrgMeta, OrgRole};
use anydb_valkey_server::{ValkeyBootstrapReq, bootstrap_default_valkey, sha256};
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

use crate::support::{
  block_on,
  snapshot::{MockAuthPlane, org_store},
};

fn request<'a>(org_name: &'a str, keyspace_id: KeyspaceId) -> ValkeyBootstrapReq<'a> {
  ValkeyBootstrapReq {
    org_name,
    keyspace_id,
    password: Some("secret"),
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn bootstrap_default_valkey_seeds_once_and_never_overwrites_existing_role() {
  let store = org_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let first = request("anydb", keyspace_id);
  block_on(bootstrap_default_valkey(&store, &first, &Shutdown::new())).expect("initial bootstrap");

  // Re-running with a different password must keep the persisted verifier intact.
  let second = ValkeyBootstrapReq {
    password: Some("override"),
    ..request("anydb", keyspace_id)
  };
  block_on(bootstrap_default_valkey(&store, &second, &Shutdown::new())).expect("idempotent retry");

  let auth = MockAuthPlane::with_tikv_node(8, store, 1, 0)
    .expect("auth plane")
    .with_default_org("anydb");
  let abort = AbortSource::new();
  let user = block_on(auth.resolve_with_host(
    &EngineLoginReq {
      engine: EngineKind::Valkey,
      role_name: "default",
      database_name: "0",
      org_hint: None,
      sni_host: None,
      is_tls: false,
      default_org: None,
    },
    None,
    TimeoutBudget::empty(),
    &abort.token(),
  ))
  .expect("default user must resolve from persisted sys plane");

  assert_eq!(user.auth.identity.org_name.as_str(), "anydb");
  assert_eq!(user.auth.identity.role_name.as_str(), "default");
  assert_eq!(
    user.auth.credential,
    AuthCredential::ValkeySha256(sha256(b"secret"))
  );
}

#[test]
fn bootstrap_never_overwrites_the_existing_org_policy() {
  let store = org_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let strict = TimeoutCeiling::strict_multi_org();
  let first = ValkeyBootstrapReq {
    timeout_ceiling: strict,
    ..request("anydb", keyspace_id)
  };
  block_on(bootstrap_default_valkey(&store, &first, &Shutdown::new())).expect("initial bootstrap");

  // A later operator change from another node must not replace the persisted
  // ceiling with the deployment default.
  let second = request("anydb", keyspace_id);
  block_on(bootstrap_default_valkey(&store, &second, &Shutdown::new())).expect("idempotent retry");

  let snapshot = block_on(store.load_by_name("anydb", TimeoutBudget::empty()))
    .expect("load default org")
    .expect("default org must exist");
  assert_eq!(snapshot.meta.timeout_ceiling, strict);
}

fn admin_role(org_id: OrgId, role_id: RoleId) -> OrgRole {
  OrgRole {
    user_id: None,
    org_id,
    role_id,
    engine: EngineKind::Valkey,
    pg_oid: 20,
    name: LocalHipStr::from("admin"),
    credential: AuthCredential::None,
    scope: RoleScope::OrgAdmin,
    allowed_db_id: None,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

#[test]
fn bootstrap_places_default_when_role_id_one_is_taken() {
  let store = org_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let req = request("anydb", keyspace_id);
  block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new())).expect("initial bootstrap");
  let org_id = block_on(store.load_by_name("anydb", TimeoutBudget::empty()))
    .expect("load default org")
    .expect("default org must exist")
    .meta
    .org_id;

  // Replace the seeded default with an unrelated role that owns `RoleId(1)`.
  let default_id = RoleId::new(1);
  block_on(store.drop_role(
    org_id,
    EngineKind::Valkey,
    default_id,
    TimeoutBudget::empty(),
  ))
  .expect("drop seeded default role");
  block_on(store.create_role(&admin_role(org_id, default_id), TimeoutBudget::empty()))
    .expect("claim role id one");

  block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new())).expect("recover default role");
  let seeded = block_on(store.get_role_by_name(
    org_id,
    EngineKind::Valkey,
    "default",
    TimeoutBudget::empty(),
  ))
  .expect("resolve default role")
  .expect("default role must exist");
  assert_ne!(seeded.role_id, default_id);

  // A further pass keeps the recovered identifier instead of probing again.
  block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new()))
    .expect("idempotent retry after recovery");
  let again = block_on(store.get_role_by_name(
    org_id,
    EngineKind::Valkey,
    "default",
    TimeoutBudget::empty(),
  ))
  .expect("resolve default role")
  .expect("default role must exist");
  assert_eq!(again.role_id, seeded.role_id);
}

#[test]
fn bootstrap_fails_fast_on_a_org_name_owned_by_another_org() {
  let store = org_store();
  let keyspace_id = KeyspaceId::new(1).expect("valid keyspace id");
  let foreign = OrgMeta {
    org_id: OrgId::new(9_999),
    name: LocalHipStr::from("anydb"),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    require_tls: false,
    suspended: false,
    enabled_engine_set: EnabledEngineSet::ALL,
  };
  block_on(store.ensure_org(&foreign, TimeoutBudget::empty())).expect("foreign org");

  let req = request("anydb", keyspace_id);
  let started = Instant::now();
  let err = block_on(bootstrap_default_valkey(&store, &req, &Shutdown::new()))
    .expect_err("a foreign name owner is fatal");
  // A fatal rejection returns without sleeping through the retry budget.
  assert!(started.elapsed() < Duration::from_secs(1));
  assert!(err.to_string().contains("org name"));
}

#[test]
fn bootstrap_stops_when_the_shutdown_latch_is_hit() {
  let store = org_store();
  let stop = Shutdown::new();
  stop.trigger();
  let req = request("anydb", KeyspaceId::new(1).expect("valid keyspace id"));
  let err = block_on(bootstrap_default_valkey(&store, &req, &stop))
    .expect_err("a latched shutdown aborts the bootstrap");
  assert!(err.to_string().contains("canceled"));
}
