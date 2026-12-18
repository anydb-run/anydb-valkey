//! Native commands must require both the correct listener and login.

use std::{cell::Cell, net::TcpListener, rc::Rc, str};

use anydb_admin_proto::{
  DB_CREATE, DB_GET, DB_GRANT, DB_REVOKE, GROUP_ADD, GROUP_REMOVE, ORG_ENSURE, ORG_GET, ORG_RESUME,
  ORG_STOP, USER_BIND, USER_CREATE, USER_RESUME, USER_ROTATE, USER_STOP,
};
use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, KeyspaceId, OrgId, RoleId, RoleScope, TimeoutBudget,
  TimeoutCeiling, Tso, UsageSlice, UserId,
};
use anydb_cdc::CdcChange;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::Shutdown;
use anydb_org::{
  DEFAULT_ORG, DbEngine, DbInstall, DbReceipt, DbRequest, EnabledEngineSet, EngineAllocation,
  Error as OrgError, InstallFuture, OrgRole, TiKvOrgStore, seed_org_id, user_key, user_name_key,
};
use anydb_usage::{
  HOUR_MS, OperatorIdentity, Progress, SYS_USAGE_CPU_HOURLY, SYS_USAGE_ENGINE_HOURLY,
  TiKvUsageStore, UsageStore, UsageTarget, channel_pair, table_range,
};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  AdminPlane, ValkeyBootstrapReq, ValkeyIdle, ValkeyProvision, ValkeySession,
  bootstrap_default_valkey,
};
use anydb_valkey_store::{
  DbMapEntry, GC_STAMP_FINALIZED, GcCommitStamp, GcTask, PhysDb, STRING_CHUNK_BYTES,
  SYS_VALKEY_DB_MAP, SYS_VALKEY_GC, ValkeyKeyspace, ValkeyStore, gc_commit_stamp_key, org_prefix,
  parse_gc_key,
};
use hio::time::try_set_wall_clock_us;
use hio_sync::AbortSource;

use crate::support::{
  block_on,
  command::{run_cmd, run_ok, run_str, session_write_ts},
  snapshot::{
    MockAuthPlane, MockServer, ORG, data_backend, org_store, seeded_auth, server_data, server_from,
  },
};

const HASH: &str = "825b4a049e948e85c2c8926295216d295f05adfd65c90e6f9eb3f71d4517d7b0";
/// High-bit marker of one named database data scope.
const NAMED: u64 = 1 << 63;
/// 2026-12-15T00:00:00Z in milliseconds.
const DEC_AS_OF_MS: u64 = 1_797_292_800_000;
/// 2026-11-30T23:59:59.999Z, one millisecond before the requested month.
const NOV_END_MS: u64 = 1_796_083_199_999;
/// 2027-01-01T00:00:00.000Z, the exclusive boundary of 2026-12.
const JAN_MIDNIGHT_MS: u64 = 1_798_761_600_000;
/// 2027-01-01T00:00:00.001Z, one millisecond into the next month.
const JAN_PAST_MS: u64 = 1_798_761_600_001;

fn usage_manifest(name: &str, as_of: u64, cpu: u64, users: &str) -> String {
  format!(
    r#"{{"name":"{name}","usage":{{"as_of_ms":{as_of},"cpu_us":{cpu},"storage_byte":0,"storage_byte_day":0}},"user_li":[{users}],"source":1}}"#
  )
}

fn usage_manifest_without_source(name: &str, as_of: u64, cpu: u64, users: &str) -> String {
  format!(
    r#"{{"name":"{name}","usage":{{"as_of_ms":{as_of},"cpu_us":{cpu},"storage_byte":0,"storage_byte_day":0}},"user_li":[{users}]}}"#
  )
}

fn usage_manifest_with_revision(
  name: &str,
  as_of: u64,
  cpu: u64,
  users: &str,
  revision: u64,
) -> String {
  format!(
    r#"{{"name":"{name}","usage":{{"as_of_ms":{as_of},"cpu_us":{cpu},"storage_byte":0,"storage_byte_day":0}},"user_li":[{users}],"source":1,"revision":{revision}}}"#
  )
}

fn usage_detail(as_of: u64, cpu: u64) -> String {
  format!(
    r#"{{"usage":{{"as_of_ms":{as_of},"cpu_us":{cpu},"storage_byte":0,"storage_byte_day":0}}}}"#
  )
}

fn bulk_reply(text: &str) -> Vec<u8> {
  format!("${}\r\n{text}\r\n", text.len()).into_bytes()
}

async fn hset_manifest(server: &MockServer, session: &mut ValkeySession, key: &str, value: &str) {
  let reply = run_ok(server, session, &["HSET", key, "pg:1", value]).await;
  assert!(reply.starts_with(b":"), "{reply:?}");
}

struct Fixture {
  server: MockServer,
  control: MockCluster,
  control_client: MockTiKvClient,
  data: MockCluster,
  data_client: MockTiKvClient,
  space: ValkeyKeyspace,
  store: TiKvOrgStore<MockTiKvClient>,
  keyspace: u32,
}

async fn fixture(plane: AdminPlane, password: Option<&str>) -> Fixture {
  let (control, _) = data_backend("sys");
  let control_cluster = control.cluster().clone();
  let control_client = control.clone();
  let store = TiKvOrgStore::new(control.clone());
  let req = ValkeyBootstrapReq {
    org_name: DEFAULT_ORG,
    keyspace_id: KeyspaceId::new(1).expect("keyspace"),
    password,
    timeout_ceiling: TimeoutCeiling::default(),
  };
  bootstrap_default_valkey(&store, &req, &Shutdown::new())
    .await
    .expect("bootstrap");
  let fixture_store = store.clone();
  let auth = MockAuthPlane::with_tikv_node(8, store, 1, 0)
    .expect("auth")
    .with_default_org(DEFAULT_ORG)
    .with_admin_plane(plane);
  let (data, space) = data_backend("valkey");
  let data_cluster = data.cluster().clone();
  let data_client = data.clone();
  let keyspace = space.codec().id().get();
  let server = server_data(
    auth.with_db_engine(ValkeyProvision::new(data.clone(), space.codec().id())),
    data.clone(),
    space.clone(),
  )
  .with_control_client(control);
  Fixture {
    server,
    control: control_cluster,
    control_client,
    data: data_cluster,
    data_client,
    space,
    store: fixture_store,
    keyspace,
  }
}

async fn server(plane: AdminPlane, password: Option<&str>) -> MockServer {
  fixture(plane, password).await.server
}

fn key_set(cluster: &MockCluster) -> Vec<Vec<u8>> {
  let mut keys = cluster.key_li();
  keys.sort();
  keys
}

fn write_then_deny(session: &mut ValkeySession, clause: &str) {
  session.policy.apply_clause(b"+@all").expect("allow");
  session
    .policy
    .apply_clause(clause.as_bytes())
    .expect("deny");
}

async fn login(server: &MockServer, id: u64, user: &str, password: &str) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, id, [1; 16], 0);
  let reply = run_ok(server, &mut session, &["AUTH", user, password]).await;
  assert_eq!(
    reply,
    b"+OK\r\n",
    "login {user} failed: {}",
    String::from_utf8_lossy(&reply)
  );
  session
}

fn resume(session: ValkeySession) -> ValkeySession {
  let policy = Rc::new(session.policy.clone());
  ValkeyIdle::new(session, policy, None)
    .rebuild_session()
    .expect("resume")
}

struct NamedDbs {
  srv: MockServer,
  cluster: MockCluster,
  space: ValkeyKeyspace,
  org: OrgId,
  a: DbReceipt,
  b: DbReceipt,
  user_a: String,
  user_b: String,
}

async fn named_dbs() -> NamedDbs {
  let (control, _) = data_backend("sys");
  let (data, space) = data_backend("valkey");
  let store = TiKvOrgStore::new(control.clone());
  let budget = TimeoutBudget::empty();
  let org = store.ensure_bound_org(1, 42, budget).await.unwrap();
  let adapter = ValkeyProvision::new(data.clone(), space.codec().id());
  let req = DbRequest {
    source: 1,
    namespace: 0,
    binding: 42,
    ticket: 1,
  };
  let hash = HASH.as_bytes();
  let a = store
    .create_db(req, &adapter, "orders", hash, budget)
    .await
    .unwrap();
  let b = store
    .create_db(
      DbRequest {
        namespace: 2,
        ..req
      },
      &adapter,
      "orders",
      hash,
      budget,
    )
    .await
    .unwrap();
  let auth = MockAuthPlane::with_tikv_node(8, store, 1, 0).unwrap();
  let cluster = data.cluster().clone();
  let srv = server_data(auth, data, space.clone()).with_control_client(control);
  let user_a = format!("{}@{}", a.login, a.org_name);
  let user_b = format!("{}@{}", b.login, b.org_name);
  NamedDbs {
    srv,
    cluster,
    space,
    org,
    a,
    b,
    user_a,
    user_b,
  }
}

fn named_scope(receipt: &DbReceipt) -> OrgId {
  OrgId::new(NAMED | receipt.resource.db_id.get())
}

fn bulk(value: &[u8]) -> Vec<u8> {
  let mut out = format!("${}\r\n", value.len()).into_bytes();
  out.extend_from_slice(value);
  out.extend_from_slice(b"\r\n");
  out
}

fn scoped_key_li(cluster: &MockCluster, space: &ValkeyKeyspace, scope: OrgId) -> Vec<Vec<u8>> {
  let prefix = org_prefix(scope);
  let mut out: Vec<Vec<u8>> = cluster
    .key_li()
    .into_iter()
    .filter_map(|physical| {
      let _ = cluster.get_value(&physical, u64::MAX)?;
      let logical = space.strip(&physical).ok()?;
      logical.starts_with(&prefix).then(|| logical.to_vec())
    })
    .collect();
  out.sort();
  out
}

fn gc_queue_scope(
  cluster: &MockCluster,
  space: &ValkeyKeyspace,
  scope: OrgId,
) -> Vec<(OrgId, PhysDb, u64, u64)> {
  cluster
    .key_li()
    .into_iter()
    .filter_map(|physical| {
      let raw = cluster.get_value(&physical, u64::MAX)?;
      let logical = space.strip(&physical).ok()?;
      if !logical.starts_with(SYS_VALKEY_GC) {
        return None;
      }
      let (org, phys, version) = parse_gc_key(logical)?;
      if org != scope {
        return None;
      }
      let task = GcTask::decode(&raw).ok()?;
      Some((org, phys, version, task.enqueued_ts.get()))
    })
    .collect()
}

fn load_stamp(
  cluster: &MockCluster,
  space: &ValkeyKeyspace,
  scope: OrgId,
  phys: PhysDb,
  version: u64,
) -> Option<GcCommitStamp> {
  let key = gc_commit_stamp_key(scope, phys, version);
  let raw = cluster.get_value(&space.pack(&key), u64::MAX)?;
  GcCommitStamp::decode(&raw).ok()
}

struct FlakyValkey {
  failed: Cell<bool>,
  keyspace: u32,
}

impl DbEngine for FlakyValkey {
  fn kind(&self) -> EngineKind {
    EngineKind::Valkey
  }

  fn keyspace_id(&self) -> u32 {
    self.keyspace
  }

  fn credential(&self, _raw: &[u8]) -> anydb_org::Result<AuthCredential> {
    Ok(AuthCredential::ValkeySha256([7; 32]))
  }

  fn install<'a>(&'a self, _: &'a DbInstall, _: TimeoutBudget) -> InstallFuture<'a> {
    if !self.failed.replace(true) {
      return Box::pin(async { Err(OrgError::InvalidReservation) });
    }
    Box::pin(async { Ok(()) })
  }
}

async fn seed_org(
  store: &TiKvOrgStore<MockTiKvClient>,
  keyspace_id: u32,
  source: u64,
  binding: u64,
) -> (OrgId, String) {
  let budget = TimeoutBudget::empty();
  let org = store
    .ensure_bound_org(source, binding, budget)
    .await
    .unwrap();
  store
    .ensure_allocation(
      &EngineAllocation::new(org, EngineKind::Valkey, keyspace_id, 0),
      budget,
    )
    .await
    .unwrap();
  let meta = store.get_org(org, budget).await.unwrap().unwrap();
  (org, meta.name.to_string())
}

async fn seed_role(
  store: &TiKvOrgStore<MockTiKvClient>,
  org: OrgId,
  name: &str,
  password: &str,
  scope: RoleScope,
  allowed_db: Option<DatabaseId>,
) -> (OrgRole, Option<UserId>) {
  let budget = TimeoutBudget::empty();
  let existing = store.list_role_li(org, budget).await.unwrap();
  let role_id = RoleId::new(
    (100..)
      .find(|id| existing.iter().all(|role| role.role_id.get() != *id))
      .unwrap(),
  );
  let role = OrgRole {
    org_id: org,
    role_id,
    user_id: None,
    engine: EngineKind::Valkey,
    pg_oid: 10,
    name: name.to_owned().into(),
    credential: AuthCredential::ValkeySha256(anydb_valkey_server::sha256(password.as_bytes())),
    scope,
    allowed_db_id: allowed_db,
    can_login: true,
    can_create_db: false,
    can_create_role: false,
    bypass_rls: false,
    can_replicate: false,
    conn_limit: -1,
    valid_until_us: None,
    timeout_ceiling: TimeoutCeiling::default(),
  };
  store.create_role(&role, budget).await.unwrap();
  let (user, _) = store
    .create_user(org, name, allowed_db, budget)
    .await
    .unwrap();
  store
    .bind_login(org, user.user_id, EngineKind::Valkey, role_id, budget)
    .await
    .unwrap();
  (role, Some(user.user_id))
}

async fn create_named_db(
  store: &TiKvOrgStore<MockTiKvClient>,
  data: &MockTiKvClient,
  space: &ValkeyKeyspace,
  req: DbRequest,
  name: &str,
) -> DbReceipt {
  let adapter = ValkeyProvision::new(data.clone(), space.codec().id());
  store
    .create_db(req, &adapter, name, HASH.as_bytes(), TimeoutBudget::empty())
    .await
    .unwrap()
}

fn reply_text(reply: &[u8]) -> String {
  String::from_utf8_lossy(reply).into_owned()
}

fn reply_li(reply: &[u8]) -> Vec<String> {
  let text = str::from_utf8(reply).expect("utf8 reply");
  let mut lines = text.split("\r\n");
  let header = lines.next().expect("array header");
  assert!(header.starts_with('*'), "{text:?}");
  let count: usize = header[1..].parse().expect("array length");
  let mut out = Vec::with_capacity(count);
  for _ in 0..count {
    let len = lines.next().expect("bulk length");
    assert!(len.starts_with('$'), "{len:?}");
    out.push(lines.next().expect("bulk body").to_owned());
  }
  out
}

fn metadata_store(fx: &Fixture) -> ValkeyStore<MockTiKvClient> {
  ValkeyStore::new(
    fx.data_client.clone(),
    fx.space.clone(),
    seed_org_id(DEFAULT_ORG),
    DatabaseId::new(0),
  )
  .expect("metadata store")
  .with_db_map(DbMapEntry {
    phys: PhysDb::admin(0),
    db_epoch: 0,
  })
}

fn set_key(prefix: &str, id: u64) -> String {
  format!("{prefix}{id}")
}

fn reply_integer(reply: &[u8]) -> Option<i64> {
  reply_text(reply)
    .strip_prefix(':')?
    .strip_suffix("\r\n")?
    .parse()
    .ok()
}

mod auth;
mod bill;
mod group;
mod isolation;
mod named_db;
mod org;
mod org_stop;
mod org_view;
mod user;
mod view;
