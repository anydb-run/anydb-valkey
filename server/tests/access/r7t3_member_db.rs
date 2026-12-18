//! Directory-bound member grants and named database scope isolation.

use core::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;

use anydb_base::{
  AuthCredential, DatabaseId, EngineKind, Error as BaseError, OrgId, RoleId, RoleScope,
  TimeoutBudget, TimeoutCeiling, Tso, UserId,
};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp, IdleTls, ProtocolServerSpi, RawConn, ResumedConn};
use anydb_kv_mock::MockTiKvClient;
use anydb_net::{ListenerCfg, NetListener};
use anydb_org::{DbReceipt, DbRequest, EngineAllocation, OrgRole, TiKvOrgStore, grant_rev_key};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{ValkeyIdle, ValkeyProvision, ValkeySession};
use anydb_valkey_store::ValkeyKeyspace;
use hio::{current_net_core, tcp::TcpStream};
use hio_sync::AbortSource;

use crate::support::{
  block_on,
  command::run_ok,
  snapshot::{MockAuthPlane, MockServer, data_backend, server_data},
};

const HASH: &str = "825b4a049e948e85c2c8926295216d295f05adfd65c90e6f9eb3f71d4517d7b0";

struct Fixture {
  srv: MockServer,
  store: TiKvOrgStore<MockTiKvClient>,
  data: MockTiKvClient,
  space: ValkeyKeyspace,
  org: OrgId,
  org_name: String,
  a: DbReceipt,
  b: DbReceipt,
  foreign: DbReceipt,
  foreign_org: OrgId,
  foreign_name: String,
  uid_a: UserId,
}

async fn create_org(
  store: &TiKvOrgStore<MockTiKvClient>,
  keyspace: u32,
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
      &EngineAllocation::new(org, EngineKind::Valkey, keyspace, 0),
      budget,
    )
    .await
    .unwrap();
  let meta = store.get_org(org, budget).await.unwrap().unwrap();
  (org, meta.name.to_string())
}

async fn create_db(
  store: &TiKvOrgStore<MockTiKvClient>,
  data: &MockTiKvClient,
  space: &ValkeyKeyspace,
  req: DbRequest,
) -> DbReceipt {
  let adapter = ValkeyProvision::new(data.clone(), space.codec().id());
  store
    .create_db(
      req,
      &adapter,
      "orders",
      HASH.as_bytes(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap()
}

async fn create_member(
  store: &TiKvOrgStore<MockTiKvClient>,
  org: OrgId,
  name: &str,
  allowed_db_id: Option<DatabaseId>,
) -> (RoleId, UserId) {
  let budget = TimeoutBudget::empty();
  let role_id = RoleId::new(
    1000
      + u64::from(
        name
          .as_bytes()
          .iter()
          .fold(0_u8, |acc, byte| acc.wrapping_add(*byte)),
      ),
  );
  let role = OrgRole {
    org_id: org,
    role_id,
    user_id: None,
    engine: EngineKind::Valkey,
    pg_oid: 10,
    name: name.into(),
    credential: AuthCredential::ValkeySha256(anydb_valkey_server::sha256(b"pw")),
    scope: RoleScope::DatabaseScoped,
    allowed_db_id,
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
  let (user, _) = store.create_user(org, name, None, budget).await.unwrap();
  store
    .bind_login(org, user.user_id, EngineKind::Valkey, role_id, budget)
    .await
    .unwrap();
  (role_id, user.user_id)
}

async fn fixture() -> Fixture {
  let (control, _) = data_backend("sys");
  let (data, space) = data_backend("valkey");
  let store = TiKvOrgStore::new(control.clone());
  let keyspace = space.codec().id().get();
  let (org, org_name) = create_org(&store, keyspace, 1, 42).await;
  let (foreign_org, foreign_name) = create_org(&store, keyspace, 2, 42).await;
  let a = create_db(
    &store,
    &data,
    &space,
    DbRequest {
      source: 1,
      binding: 42,
      namespace: 0,
      ticket: 1,
    },
  )
  .await;
  let b = create_db(
    &store,
    &data,
    &space,
    DbRequest {
      source: 1,
      binding: 42,
      namespace: 2,
      ticket: 1,
    },
  )
  .await;
  let foreign = create_db(
    &store,
    &data,
    &space,
    DbRequest {
      source: 2,
      binding: 42,
      namespace: 0,
      ticket: 1,
    },
  )
  .await;
  let (_, uid_a) = create_member(&store, org, "member_a", None).await;
  let (_, uid_b) = create_member(&store, org, "member_b", None).await;
  let (_, uid_f) = create_member(&store, foreign_org, "member_f", None).await;
  let budget = TimeoutBudget::empty();
  store
    .grant_db(org, a.resource.db_id, uid_a, budget)
    .await
    .unwrap();
  store
    .grant_db(org, b.resource.db_id, uid_b, budget)
    .await
    .unwrap();
  store
    .grant_db(foreign_org, foreign.resource.db_id, uid_f, budget)
    .await
    .unwrap();
  let auth = MockAuthPlane::with_tikv_node(8, store.clone(), 1, 0)
    .unwrap()
    .with_default_org("acme");
  let srv = server_data(auth, data.clone(), space.clone()).with_control_client(control);
  Fixture {
    srv,
    store,
    data,
    space,
    org,
    org_name,
    a,
    b,
    foreign,
    foreign_org,
    foreign_name,
    uid_a,
  }
}

async fn member_login(
  srv: &MockServer,
  client_id: u64,
  user: &str,
  org: &str,
  target: DatabaseId,
) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [9; 16], 0);
  assert_eq!(
    run_ok(srv, &mut session, &["SELECT", &target.get().to_string()]).await,
    b"+OK\r\n"
  );
  let login = format!("{user}@{org}");
  let reply = run_ok(srv, &mut session, &["AUTH", &login, "pw"]).await;
  assert_eq!(
    reply,
    b"+OK\r\n",
    "member login {login} into {} failed: {}",
    target.get(),
    String::from_utf8_lossy(&reply)
  );
  session
}

#[test]
fn member_grant_selects_named_scope_and_isolates_same_key() {
  block_on(async {
    let fx = fixture().await;
    let mut sa = member_login(&fx.srv, 1, "member_a", &fx.org_name, fx.a.resource.db_id).await;
    let mut sb = member_login(&fx.srv, 2, "member_b", &fx.org_name, fx.b.resource.db_id).await;
    let mut sf = member_login(
      &fx.srv,
      3,
      "member_f",
      &fx.foreign_name,
      fx.foreign.resource.db_id,
    )
    .await;
    assert_eq!(sa.database_id(), Some(fx.a.resource.db_id));
    assert_eq!(sb.database_id(), Some(fx.b.resource.db_id));
    assert_eq!(sf.database_id(), Some(fx.foreign.resource.db_id));
    assert_eq!(sa.org_id(), fx.org);
    assert_eq!(sf.org_id(), fx.foreign_org);

    for (session, value) in [(&mut sa, "a"), (&mut sb, "b"), (&mut sf, "f")] {
      assert_eq!(run_ok(&fx.srv, session, &["SELECT", "7"]).await, b"+OK\r\n");
      assert_eq!(
        run_ok(&fx.srv, session, &["SET", "same", value]).await,
        b"+OK\r\n"
      );
    }
    for (session, value) in [(&mut sa, b"a".as_slice()), (&mut sb, b"b"), (&mut sf, b"f")] {
      let reply = run_ok(&fx.srv, session, &["GET", "same"]).await;
      let expected = format!("$1\r\n{}\r\n", String::from_utf8_lossy(value));
      assert_eq!(reply, expected.as_bytes());
    }
    let slice_a = sa.take_usage_slice(0).expect("member usage slice");
    assert_eq!(slice_a.org_id, fx.org.get());
    assert_eq!(slice_a.db_id, fx.a.resource.db_id.get());
    assert_eq!(slice_a.user_id, fx.uid_a.get());
  });
}

#[test]
fn member_revocation_denies_target_login_without_org_fallback() {
  block_on(async {
    let fx = fixture().await;
    let (_, uid) = create_member(&fx.store, fx.org, "revoked", Some(fx.a.resource.db_id)).await;
    fx.store
      .grant_db(fx.org, fx.a.resource.db_id, uid, TimeoutBudget::empty())
      .await
      .unwrap();
    let login = format!("revoked@{}", fx.org_name);
    let mut session = ValkeySession::new(RespVersion::Resp2, 4, [9; 16], 0);
    // Role-scoped target enters the named database without a wire SELECT.
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["AUTH", &login, "pw"]).await,
      b"+OK\r\n"
    );
    assert_eq!(session.database_id(), Some(fx.a.resource.db_id));
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SET", "k", "a"]).await,
      b"+OK\r\n"
    );

    // Revocation must remove the binding, never fall back to organization data.
    fx.store
      .revoke_db(fx.org, fx.a.resource.db_id, uid, TimeoutBudget::empty())
      .await
      .unwrap();
    let mut fresh = ValkeySession::new(RespVersion::Resp2, 5, [9; 16], 0);
    let reply = run_ok(&fx.srv, &mut fresh, &["AUTH", &login, "pw"]).await;
    assert!(
      reply.starts_with(b"-WRONGPASS"),
      "revoked role-scoped member must not log into the org: {:?}",
      String::from_utf8_lossy(&reply)
    );
    assert_eq!(fresh.org_id(), OrgId::new(0));
    assert_eq!(fresh.database_id(), None);

    let mut target = ValkeySession::new(RespVersion::Resp2, 6, [9; 16], 0);
    assert_eq!(
      run_ok(
        &fx.srv,
        &mut target,
        &["SELECT", &fx.a.resource.db_id.get().to_string()]
      )
      .await,
      b"+OK\r\n"
    );
    let reply = run_ok(&fx.srv, &mut target, &["AUTH", &login, "pw"]).await;
    assert!(
      reply.starts_with(b"-WRONGPASS"),
      "revoked explicit target must not fall back: {:?}",
      String::from_utf8_lossy(&reply)
    );
  });
}

#[test]
fn member_db_denials_keep_selection_and_never_register_a_map_row() {
  block_on(async {
    let fx = fixture().await;
    // A grant-holding org member without a bound scope keeps database zero and
    // its granted named database id, but cannot reach any other database.
    let login = format!("member_a@{}", fx.org_name);
    let mut session = ValkeySession::new(RespVersion::Resp2, 7, [9; 16], 0);
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["AUTH", &login, "pw"]).await,
      b"+OK\r\n"
    );
    assert_eq!(session.database_id(), None);
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SELECT", "8"]).await,
      b"-NOPERM database access denied\r\n"
    );
    assert_eq!(session.db_id.get(), 0);
    let denied = DatabaseId::new(8);
    let map_key = anydb_valkey_store::db_map_key(fx.org, 8);
    let physical = fx.space.pack(&map_key);
    assert!(
      fx.data
        .cluster()
        .get_value(&physical, fx.data.cluster().tso_one())
        .is_none(),
      "a denied SELECT must not materialize a database map row, {denied:?}"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SET", "k", "v"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["MOVE", "k", "8"]).await,
      b"-NOPERM this user has no permissions to access one of the databases used as arguments\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["COPY", "k", "j", "DB", "8"]).await,
      b"-NOPERM this user has no permissions to access one of the databases used as arguments\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SWAPDB", "0", "8"]).await,
      b"-NOPERM this user has no permissions to access the selected database\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["GET", "k"]).await,
      b"$1\r\nv\r\n"
    );
    assert!(
      fx.data
        .cluster()
        .get_value(&physical, fx.data.cluster().tso_one())
        .is_none(),
      "denied cross-database commands must not register the target"
    );
  });
}

#[test]
fn bound_login_survives_logical_select_and_reauth_keeps_the_named_scope() {
  block_on(async {
    let fx = fixture().await;
    let mut session = member_login(&fx.srv, 8, "member_a", &fx.org_name, fx.a.resource.db_id).await;
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(session.db_id, DatabaseId::new(7));
    let login = format!("member_a@{}", fx.org_name);
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["AUTH", &login, "pw"]).await,
      b"+OK\r\n"
    );
    // Reauthentication keeps the named scope and resets the logical database.
    assert_eq!(session.database_id(), Some(fx.a.resource.db_id));
    assert_eq!(session.org_id(), fx.org);
    assert_eq!(session.db_id, DatabaseId::new(0));
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut session, &["SET", "same", "after"]).await,
      b"+OK\r\n"
    );
    let mut other = member_login(&fx.srv, 9, "member_b", &fx.org_name, fx.b.resource.db_id).await;
    assert_eq!(
      run_ok(&fx.srv, &mut other, &["SELECT", "7"]).await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(&fx.srv, &mut other, &["GET", "same"]).await,
      b"$-1\r\n"
    );
  });
}

fn park_idle(session: ValkeySession) -> ValkeyIdle {
  let policy = Rc::new(session.policy.clone());
  ValkeyIdle::new(session, policy, None)
}

async fn socket_pair() -> (TcpStream, TcpStream) {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(
    core.clone(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("bind loopback");
  let addr: SocketAddr = listener.tcp_addr().expect("listener address");
  let client = TcpStream::connect(core, addr).await.expect("dial loopback");
  let server = match listener.accept_raw().await.expect("accept loopback") {
    RawConn::Tcp(stream, _peer) => stream,
    RawConn::Uds(_) => panic!("a TCP listener accepted a UDS stream"),
  };
  (client, server)
}

async fn resume_verdict(server: &MockServer, idle: ValkeyIdle) -> Result<(), BaseError> {
  let (_client, io) = socket_pair().await;
  let source = AbortSource::new();
  let abort = source.token();
  let resumed = ResumedConn {
    id: 0,
    io,
    tls: IdleTls::Plain,
    abort: abort.clone(),
    rx_prefix: Vec::new(),
    session: idle,
  };
  server.resume(resumed, abort).await.map(|_| ())
}

fn grant_change(fx: &Fixture, user_id: UserId, db_id: DatabaseId) -> CdcChange {
  CdcChange {
    key: grant_rev_key(fx.org, user_id, db_id),
    op: ChangeOp::Put,
    value: Some(Vec::new()),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(1),
    origin: CdcOrigin::Local,
  }
}

#[hio::test]
async fn parked_bound_member_resumes_on_same_scope_and_fails_after_revocation() {
  let fx = fixture().await;
  let session = member_login(&fx.srv, 10, "member_a", &fx.org_name, fx.a.resource.db_id).await;
  let idle = park_idle(session);
  // A grant change forces the full revalidation path; the bound login must
  // still resolve from its named database target rather than its logical db.
  fx.srv
    .cdc_handle()
    .apply_cdc_change(&grant_change(&fx, fx.uid_a, fx.a.resource.db_id))
    .unwrap();
  let resumed = resume_verdict(&fx.srv, idle).await;
  assert!(
    resumed.is_ok(),
    "an unchanged bound member must resume: {resumed:?}"
  );

  let session = member_login(&fx.srv, 11, "member_a", &fx.org_name, fx.a.resource.db_id).await;
  let idle = park_idle(session);
  fx.store
    .revoke_db(
      fx.org,
      fx.a.resource.db_id,
      fx.uid_a,
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
  fx.srv
    .cdc_handle()
    .apply_cdc_change(&grant_change(&fx, fx.uid_a, fx.a.resource.db_id))
    .unwrap();
  assert!(
    matches!(resume_verdict(&fx.srv, idle).await, Err(BaseError::Auth)),
    "a parked session whose grant was revoked must not resume"
  );
}
