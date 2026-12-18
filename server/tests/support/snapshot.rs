//! Org snapshots and verifier material shared by the Valkey suites.

use std::rc::Rc;

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, OrgId, RoleId, RoleScope, TimeoutCeiling, Tso,
};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_org::{
  AclRecord, EnabledEngineSet, EngineAllocation, OrgMeta, OrgRole, OrgSnapshot, TiKvOrgStore,
};
use anydb_valkey_server::{
  NoopWake, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyOrgStore, ValkeyServer, sha256,
};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
use hipstr::LocalHipStr;

/// Builds a plane seeded with `org` and a `default` Valkey role.
///
/// Only test peers use this snapshot. The daemon loads `<prefix>_sys` from TiKV.
#[must_use]
pub fn seeded_auth(
  cap: usize,
  store: MockOrgStore,
  org: &str,
  password: Option<&str>,
  cluster_node_id: u32,
  core_id: u32,
) -> MockAuthPlane {
  let auth = ValkeyAuth::with_tikv_node(cap, store, cluster_node_id, core_id)
    .expect("auth plane")
    .with_default_org(org.to_owned());
  let org_id = OrgId::new(1);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  let credential = match password {
    Some(pw) if !pw.is_empty() => AuthCredential::ValkeySha256(sha256(pw.as_bytes())),
    _ => AuthCredential::None,
  };
  auth
    .install_snapshot(OrgSnapshot {
      meta: OrgMeta {
        org_id,
        name: LocalHipStr::from(org.to_owned()),
        timeout_ceiling: TimeoutCeiling::default(),
        max_conn: 0,
        require_tls: false,
        suspended: false,
        enabled_engine_set: enabled,
      },
      commit_ts: Tso::ZERO,
      allocation_li: vec![EngineAllocation::new(org_id, EngineKind::Valkey, 1, 0)],
      role_li: vec![OrgRole {
        user_id: None,
        org_id,
        engine: EngineKind::Valkey,
        role_id: RoleId::new(1),
        pg_oid: 10,
        name: LocalHipStr::from("default"),
        scope: RoleScope::OrgAdmin,
        allowed_db_id: None,
        can_create_db: false,
        can_create_role: false,
        can_replicate: false,
        credential,
        bypass_rls: false,
        can_login: true,
        timeout_ceiling: TimeoutCeiling::default(),
        conn_limit: -1,
        valid_until_us: None,
      }],
      acl_li: Vec::new(),
      binding_li: Vec::new(),
      user_li: Vec::new(),
      grant_li: Vec::new(),
    })
    .expect("seeded snapshot");
  auth
}

/// Cluster node identifier of the fixture auth plane.
const FIXTURE_NODE_ID: u32 = 1;
/// Worker core identifier of the fixture auth plane.
const FIXTURE_CORE_ID: u32 = 0;

/// Org control-plane store bound to the simulator client.
pub type MockOrgStore = ValkeyOrgStore<MockTiKvClient>;

/// Login plane bound to the simulator client.
pub type MockAuthPlane = ValkeyAuthPlane<MockTiKvClient>;

/// Server over the simulator client and mock keyspace PD.
pub type MockServer = ValkeyServer<MockTiKvClient, NoopWake, MockCluster>;

/// Builds one mock-backed org control-plane store.
#[must_use]
pub fn org_store() -> MockOrgStore {
  let (client, _) = data_backend("valkey");
  TiKvOrgStore::new(client)
}

/// Builds one auth plane over a fresh mock org store.
#[must_use]
pub fn auth_plane(cap: usize) -> MockAuthPlane {
  ValkeyAuth::with_tikv_node(cap, org_store(), FIXTURE_NODE_ID, FIXTURE_CORE_ID)
    .expect("auth plane")
}

/// Builds one fresh mock data client and keyspace under `prefix`.
#[must_use]
pub fn data_backend(prefix: &str) -> (MockTiKvClient, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace(prefix).id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let client = MockTiKvClient::new(cluster, KeyspaceCodec::new(keyspace_id, prefix));
  (client, ValkeyKeyspace::new(keyspace_id, prefix))
}

/// Builds a server over one auth plane and a fresh mock data keyspace.
#[must_use]
pub fn server_from(auth: MockAuthPlane) -> MockServer {
  server_shared(Rc::new(auth))
}

/// Builds a server over a shared auth plane and a fresh mock data keyspace.
#[must_use]
pub fn server_shared(auth: Rc<MockAuthPlane>) -> MockServer {
  let (client, keyspace) = data_backend("valkey");
  server_data(auth, client, keyspace)
}

/// Builds a server over one auth plane, client and keyspace.
#[must_use]
pub fn server_data(
  auth: impl Into<Rc<MockAuthPlane>>,
  client: MockTiKvClient,
  keyspace: ValkeyKeyspace,
) -> MockServer {
  let cluster = client.cluster().clone();
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace,
    STRING_CHUNK_BYTES,
    cluster,
  ));
  ValkeyServer::with_backend(auth.into(), backend)
}

/// Builds a server with a passwordless default user and a fixed data keyspace.
#[must_use]
pub fn mock_server() -> MockServer {
  let keyspace_id = KeyspaceId::new(1).expect("ks");
  let client = MockTiKvClient::new(
    MockCluster::new(),
    KeyspaceCodec::new(keyspace_id, "valkey"),
  );
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
  server_data(auth_default_nopass(), client, keyspace)
}

/// Builds a fully initialized server over a fresh per-core auth plane.
#[must_use]
pub fn server() -> MockServer {
  server_from(auth_plane(8))
}

/// Builds a server whose store commands run against a live mock data keyspace.
#[must_use]
pub fn server_with_store() -> MockServer {
  let cluster = super::cluster::new_cluster();
  let auth = ValkeyAuth::with_tikv_node(
    8,
    super::cluster::org_store(&cluster, "valkey"),
    FIXTURE_NODE_ID,
    FIXTURE_CORE_ID,
  )
  .expect("auth plane");
  super::cluster::attach(&cluster, Rc::new(auth), "valkey")
}

/// Routing org of the fixture catalog.
pub const ORG: &str = "acme";
/// Login role of the fixture catalog.
pub const USER: &str = "alice";
/// Default role of the fixture catalog.
pub const DEFAULT_USER: &str = "default";
/// Plain password behind every verifier.
pub const PASSWORD: &str = "secret";
/// Org identifier of the fixture catalog.
pub const ORG_ID: u64 = 7;
/// Role identifier of the named account.
pub const ROLE_ID: u64 = 11;
/// Role identifier of the default account.
pub const DEFAULT_ROLE_ID: u64 = 12;

/// Stored SHA-256 verifier of [`PASSWORD`].
#[must_use]
pub fn credential() -> AuthCredential {
  AuthCredential::ValkeySha256(sha256(PASSWORD.as_bytes()))
}

/// Builds one org snapshot with the given ACL clauses on [`USER`].
#[must_use]
pub fn snapshot(acl_li: &[&str]) -> OrgSnapshot {
  snapshot_with_default(acl_li, credential())
}

/// Builds a snapshot where only the default account accepts an empty password.
#[must_use]
pub fn nopass_snapshot() -> OrgSnapshot {
  snapshot_with_default(&[], AuthCredential::None)
}

fn snapshot_with_default(acl_li: &[&str], default_credential: AuthCredential) -> OrgSnapshot {
  let org_id = OrgId::new(ORG_ID);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  let acl_record_li = acl_li
    .iter()
    .map(|pattern| AclRecord {
      org_id,
      engine: EngineKind::Valkey,
      role_id: RoleId::new(ROLE_ID),
      pattern: LocalHipStr::from((*pattern).to_owned()),
      flag: 0,
      credential: AuthCredential::None,
    })
    .collect();
  OrgSnapshot {
    meta: OrgMeta {
      org_id,
      name: LocalHipStr::from(ORG),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      suspended: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(org_id, EngineKind::Valkey, 1, 0)],
    role_li: vec![
      role(org_id, RoleId::new(ROLE_ID), USER, credential()),
      role(
        org_id,
        RoleId::new(DEFAULT_ROLE_ID),
        DEFAULT_USER,
        default_credential,
      ),
    ],
    acl_li: acl_record_li,
    binding_li: Vec::new(),
    user_li: Vec::new(),
    grant_li: Vec::new(),
  }
}

/// Builds one org snapshot holding a single named login role.
#[must_use]
pub fn org_snapshot(
  org: &str,
  org_id_raw: u64,
  role_id_raw: u64,
  user: &str,
  acl_li: &[&str],
) -> OrgSnapshot {
  let org_id = OrgId::new(org_id_raw);
  let role_id = RoleId::new(role_id_raw);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  let acl_record_li = acl_li
    .iter()
    .map(|pattern| AclRecord {
      org_id,
      engine: EngineKind::Valkey,
      role_id,
      pattern: LocalHipStr::from((*pattern).to_owned()),
      flag: 0,
      credential: AuthCredential::None,
    })
    .collect();
  OrgSnapshot {
    meta: OrgMeta {
      org_id,
      name: LocalHipStr::from(org.to_owned()),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      require_tls: false,
      suspended: false,
      enabled_engine_set: enabled,
    },
    commit_ts: Tso::ZERO,
    allocation_li: vec![EngineAllocation::new(org_id, EngineKind::Valkey, 1, 0)],
    role_li: vec![role(org_id, role_id, user, credential())],
    acl_li: acl_record_li,
    binding_li: Vec::new(),
    user_li: Vec::new(),
    grant_li: Vec::new(),
  }
}

/// Builds a local auth plane with two orgs sharing one verifier.
#[must_use]
pub fn auth_two_org() -> MockAuthPlane {
  let auth = auth_plane(8).with_default_org(ORG);
  auth
    .install_snapshot(org_snapshot(ORG, ORG_ID, ROLE_ID, USER, &[]))
    .expect("valid ACL snapshot");
  auth
    .install_snapshot(org_snapshot("globex", 8, 21, "bob", &[]))
    .expect("valid ACL snapshot");
  auth
}

/// Builds one login role with the supplied verifier.
fn role(org_id: OrgId, role_id: RoleId, name: &str, credential: AuthCredential) -> OrgRole {
  OrgRole {
    user_id: None,
    org_id,
    role_id,
    engine: EngineKind::Valkey,
    pg_oid: 0,
    allowed_db_id: None,
    can_create_db: false,
    can_create_role: false,
    name: LocalHipStr::from(name.to_owned()),
    credential,
    scope: RoleScope::DatabaseScoped,
    can_login: true,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  }
}

/// Installs the fixture snapshot in a fresh login plane.
fn with_snapshot(auth: MockAuthPlane, snapshot: OrgSnapshot) -> MockAuthPlane {
  let auth = auth.with_default_org(ORG);
  auth.install_snapshot(snapshot).expect("valid ACL snapshot");
  auth
}

/// Builds a local login plane with a passwordless default account.
#[must_use]
pub fn auth_default_nopass() -> MockAuthPlane {
  with_snapshot(auth_plane(8), nopass_snapshot())
}

/// Binds the passwordless fixture to a specific peer in a shared cluster.
#[must_use]
pub fn cluster_auth_nopass(cluster: &MockCluster, node_id: u32, core_id: u32) -> Rc<MockAuthPlane> {
  let auth = ValkeyAuth::with_tikv_node(
    8,
    super::cluster::org_store(cluster, "valkey"),
    node_id,
    core_id,
  )
  .expect("auth plane");
  Rc::new(with_snapshot(auth, nopass_snapshot()))
}

/// Builds a local auth plane serving the fixture snapshot.
#[must_use]
pub fn auth(acl_li: &[&str]) -> MockAuthPlane {
  auth_with_limit(acl_li, 0)
}

/// Builds a local auth plane whose org caps its connection count.
#[must_use]
pub fn auth_with_limit(acl_li: &[&str], max_conn: u32) -> MockAuthPlane {
  let mut snapshot = snapshot(acl_li);
  snapshot.meta.max_conn = max_conn;
  with_snapshot(auth_plane(8), snapshot)
}
