//! Multi-org routing, binary Lua payloads, CAS conflict recovery, and codec validation tests.

pub mod support;

use core::time::Duration;
use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{
  AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutBudget, TimeoutCeiling, Tso,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::KvError;
use anydb_kv_mock::MockCluster;
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_org::{
  ConnLeaseScope, EnabledEngineSet, EngineAllocation, OrgMeta, OrgRole, OrgSnapshot, worker_node_id,
};
use anydb_valkey_proto::RespFrame;
use anydb_valkey_server::{
  AclPolicy, AclUserRecord, ActiveSessionTable, core_cfg,
  meta_codec::{decode_acl_user, decode_epoch, encode_acl_user, script_range},
  sha256,
};
use hio::{current_net_core, spawn_local, tcp::TcpStream};
use hio_sync::AbortSource;
use hipstr::LocalHipStr;
use support::{cluster, snapshot::MockAuthPlane};

use crate::support::peer::{call_tcp, decode_one};

fn install_org(auth: &MockAuthPlane, org_id: u64, name: &str) {
  let tid = OrgId::new(org_id);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  auth
    .install_snapshot(OrgSnapshot {
      meta: OrgMeta {
        org_id: tid,
        name: LocalHipStr::from(name.to_owned()),
        timeout_ceiling: TimeoutCeiling::default(),
        max_conn: 0,
        require_tls: false,
        suspended: false,
        enabled_engine_set: enabled,
      },
      commit_ts: Tso::ZERO,
      allocation_li: vec![EngineAllocation::new(tid, EngineKind::Valkey, 1, 0)],
      role_li: vec![OrgRole {
        user_id: None,
        org_id: tid,
        engine: EngineKind::Valkey,
        role_id: RoleId::new(1),
        pg_oid: 10,
        name: LocalHipStr::from("default"),
        scope: RoleScope::OrgAdmin,
        allowed_db_id: None,
        can_create_db: false,
        can_create_role: false,
        can_replicate: false,
        credential: AuthCredential::None,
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
    .expect("valid org snapshot");
}

fn spawn_multi_org_peer(cluster: &MockCluster, node_id: u64) -> (SocketAddr, Shutdown) {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, (Ipv4Addr::LOCALHOST, 0), ListenerCfg::default())
    .expect("bind loopback");
  let addr = listener.tcp_addr().expect("tcp addr");
  let stop = Shutdown::new();

  let auth = support::snapshot::seeded_auth(
    16,
    cluster::org_store(cluster, "valkey"),
    "default",
    None,
    u32::try_from(node_id).unwrap_or(1),
    0,
  );
  install_org(&auth, 2, "acme");
  let active = ActiveSessionTable::new();
  let server = cluster::attach(cluster, Rc::new(auth), "valkey")
    .with_shared_active_table(Rc::new(active))
    .with_node_id(node_id);

  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let core_srv = CoreServer::build(listener, server, hook, cfg, stop.clone()).expect("core server");
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  (addr, stop)
}

#[hio::test]
async fn resolve_login_synced_org_suffix_host_and_default_off() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a) = spawn_multi_org_peer(&cluster, 1);
  let (addr_b, stop_b) = spawn_multi_org_peer(&cluster, 2);

  let mut admin_acme = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial node_a");
  let mut admin_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut admin_acme,
      &mut admin_buf,
      &[b"AUTH", b"default@acme", b""]
    )
    .await
    .expect("auth default@acme"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut admin_acme,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"alice",
        b"reset",
        b"on",
        b">secret_acme",
        b"allkeys",
        b"+@all",
        b"host:127.0.0.1",
      ],
    )
    .await
    .expect("setuser alice"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(
      &mut admin_acme,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"blocked",
        b"reset",
        b"on",
        b">secret_blk",
        b"allkeys",
        b"+@all",
        b"host:10.0.0.1",
      ],
    )
    .await
    .expect("setuser blocked"),
    b"+OK\r\n"
  );
  // Restricting `default` (`off` + foreign host) must not stop `alice@acme` from syncing on peer B.
  assert_eq!(
    call_tcp(
      &mut admin_acme,
      &mut admin_buf,
      &[b"ACL", b"SETUSER", b"default", b"off", b"host:10.0.0.1"],
    )
    .await
    .expect("disable default"),
    b"+OK\r\n"
  );

  let mut peer_alice = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b alice");
  let mut alice_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut peer_alice,
      &mut alice_buf,
      &[b"AUTH", b"alice@acme", b"secret_acme"],
    )
    .await
    .expect("auth alice@acme on peer b"),
    b"+OK\r\n"
  );
  assert_eq!(
    call_tcp(&mut peer_alice, &mut alice_buf, &[b"SET", b"org:k", b"v"])
      .await
      .expect("alice set"),
    b"+OK\r\n"
  );

  let mut peer_blk = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b blocked");
  let mut blk_buf = Vec::new();
  let blk_reply = call_tcp(
    &mut peer_blk,
    &mut blk_buf,
    &[b"AUTH", b"blocked@acme", b"secret_blk"],
  )
  .await
  .expect("auth blocked@acme");
  assert!(String::from_utf8_lossy(&blk_reply).starts_with("-WRONGPASS"));

  // Also check `default on resetpass` does not block `alice@acme`.
  assert_eq!(
    call_tcp(
      &mut admin_acme,
      &mut admin_buf,
      &[
        b"ACL",
        b"SETUSER",
        b"default",
        b"reset",
        b"on",
        b"resetpass"
      ],
    )
    .await
    .expect("resetpass default"),
    b"+OK\r\n"
  );
  let mut peer_alice2 = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b alice2");
  let mut alice2_buf = Vec::new();
  assert_eq!(
    call_tcp(
      &mut peer_alice2,
      &mut alice2_buf,
      &[b"AUTH", b"alice@acme", b"secret_acme"],
    )
    .await
    .expect("auth alice@acme after default resetpass"),
    b"+OK\r\n"
  );

  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn binary_safe_lua_library_cross_node() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a) = spawn_multi_org_peer(&cluster, 1);
  let (addr_b, stop_b) = spawn_multi_org_peer(&cluster, 2);

  let mut node_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial node_a");
  let mut buf_a = Vec::new();
  let mut node_b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b");
  let mut buf_b = Vec::new();

  let mut bin_lib =
    b"#!lua name=binlib\nredis.register_function('bin_echo', function(keys, args)\n  return '"
      .to_vec();
  bin_lib.extend_from_slice(b"hdr\0\xff\xfetail");
  bin_lib.extend_from_slice(b"' .. args[1]\nend)\n");

  let loaded = call_tcp(&mut node_a, &mut buf_a, &[b"FUNCTION", b"LOAD", &bin_lib])
    .await
    .expect("load binary lib");
  assert_eq!(decode_one(&loaded), RespFrame::Bulk(Some(b"binlib")));

  let arg = b"\0\x01\xff";
  let out = call_tcp(&mut node_b, &mut buf_b, &[b"FCALL", b"bin_echo", b"0", arg])
    .await
    .expect("fcall binary lib on b");
  let mut expected = b"hdr\0\xff\xfetail".to_vec();
  expected.extend_from_slice(arg);
  assert_eq!(decode_one(&out), RespFrame::Bulk(Some(expected.as_slice())));

  stop_a.trigger();
  stop_b.trigger();
}

#[hio::test]
async fn cas_conflict_retry_and_hard_failure_no_divergence() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a) = spawn_multi_org_peer(&cluster, 1);
  let (addr_b, stop_b) = spawn_multi_org_peer(&cluster, 2);

  let mut node_a = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial node_a");
  let mut buf_a = Vec::new();
  let mut node_b = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial node_b");
  let mut buf_b = Vec::new();

  // Single conflict triggers bounded CAS retry and still succeeds.
  cluster.inject_prewrite_conflict();
  let lib_ok = b"#!lua name=retryok\nredis.register_function('okfn', function() return 'ok' end)\n";
  let loaded = call_tcp(&mut node_a, &mut buf_a, &[b"FUNCTION", b"LOAD", lib_ok])
    .await
    .expect("load retryok");
  assert_eq!(decode_one(&loaded), RespFrame::Bulk(Some(b"retryok")));

  cluster.inject_prewrite_conflict();
  assert_eq!(
    call_tcp(
      &mut node_a,
      &mut buf_a,
      &[
        b"ACL", b"SETUSER", b"retryu", b"reset", b"on", b">pw", b"allkeys", b"+@all"
      ],
    )
    .await
    .expect("acl setuser retry"),
    b"+OK\r\n"
  );
  let fcall_b = call_tcp(&mut node_b, &mut buf_b, &[b"FCALL", b"okfn", b"0"])
    .await
    .expect("fcall on b");
  assert_eq!(decode_one(&fcall_b), RespFrame::Bulk(Some(b"ok")));

  // Exhausting 8 CAS retries must return an error AND keep local memory free of phantom entries.
  for _ in 0..8 {
    cluster.inject_prewrite_error(KvError::Conflict);
  }
  let lib_fail =
    b"#!lua name=phantomlib\nredis.register_function('pfn', function() return 1 end)\n";
  let fail_load = call_tcp(&mut node_a, &mut buf_a, &[b"FUNCTION", b"LOAD", lib_fail])
    .await
    .expect("load phantomlib");
  assert!(String::from_utf8_lossy(&fail_load).starts_with("-ERR"));
  let fcall_phantom = call_tcp(&mut node_a, &mut buf_a, &[b"FCALL", b"pfn", b"0"])
    .await
    .expect("call phantom");
  assert!(String::from_utf8_lossy(&fcall_phantom).starts_with("-ERR"));

  for _ in 0..8 {
    cluster.inject_prewrite_error(KvError::Conflict);
  }
  let fail_acl = call_tcp(
    &mut node_a,
    &mut buf_a,
    &[
      b"ACL",
      b"SETUSER",
      b"phantomu",
      b"reset",
      b"on",
      b">pw",
      b"allkeys",
      b"+@all",
    ],
  )
  .await
  .expect("setuser phantomu");
  assert!(String::from_utf8_lossy(&fail_acl).starts_with("-ERR"));

  let mut c = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial phantomu");
  let mut c_buf = Vec::new();
  let auth_phantom = call_tcp(&mut c, &mut c_buf, &[b"AUTH", b"phantomu", b"pw"])
    .await
    .expect("auth phantomu");
  assert!(String::from_utf8_lossy(&auth_phantom).starts_with("-WRONGPASS"));

  stop_a.trigger();
  stop_b.trigger();
}

#[test]
fn meta_codec_rejects_corrupt_trailing_and_max_org() {
  let (start, end) = script_range(OrgId::new(u64::MAX));
  assert!(start < end, "u64::MAX org range must remain non-empty");

  assert_eq!(decode_epoch(None).expect("absent epoch"), 0);
  assert!(decode_epoch(Some(&[1, 2, 3])).is_err());

  let bad_rec = AclUserRecord {
    org_name: LocalHipStr::from("default"),
    name: LocalHipStr::from("scram"),
    enabled: true,
    nopass: false,
    pass_reset: false,
    verifier_li: vec![AuthCredential::ScramSha256(vec![1, 2, 3])],
    is_runtime_role: true,
    role_id: RoleId::new(1),
    role_name_li: Vec::new(),
    policy: AclPolicy::default(),
  };
  assert!(encode_acl_user(OrgId::new(1), &bad_rec).is_err());

  let mut policy = AclPolicy::default();
  policy.apply_clause(b"~k:*").expect("clause");
  policy.apply_clause(b"+@all").expect("all commands");
  let rec = AclUserRecord {
    org_name: LocalHipStr::from("default"),
    name: LocalHipStr::from("u"),
    enabled: true,
    nopass: false,
    pass_reset: false,
    verifier_li: vec![AuthCredential::ValkeySha256(sha256(b"pw"))],
    is_runtime_role: true,
    role_id: RoleId::new(1),
    role_name_li: Vec::new(),
    policy,
  };
  let encoded = encode_acl_user(OrgId::new(1), &rec).expect("encode acl");
  let decoded = decode_acl_user(OrgId::new(1), "default", "u", &encoded).expect("decode acl");
  assert!(decoded.policy.allows_command(b"SET"));
  assert!(decoded.policy.allows_key(b"k:1"));

  let mut trailing = encoded.clone();
  trailing.push(0);
  assert!(decode_acl_user(OrgId::new(1), "default", "u", &trailing).is_err());

  let truncated = &encoded[..encoded.len() - 1];
  assert!(decode_acl_user(OrgId::new(1), "default", "u", truncated).is_err());

  let mut bad_cred = encoded.clone();
  bad_cred[2] = 99;
  assert!(decode_acl_user(OrgId::new(1), "default", "u", &bad_cred).is_err());

  let mut bad_ver = encoded;
  // 2 is the live payload version; only an unknown version must be rejected.
  bad_ver[0] = 3;
  assert!(decode_acl_user(OrgId::new(1), "default", "u", &bad_ver).is_err());
}

/// One credential-free snapshot with an explicit org connection cap.
fn cold_snapshot(max_conn: u32) -> OrgSnapshot {
  let org_id = OrgId::new(21);
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  OrgSnapshot {
    meta: OrgMeta {
      org_id,
      name: LocalHipStr::from("cold"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn,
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
      credential: AuthCredential::None,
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
  }
}

#[hio::test]
async fn cold_kv_identity_load_enforces_max_conn_across_nodes() {
  let cluster = cluster::new_cluster();
  let store = cluster::org_store(&cluster, "valkey");
  let snapshot = cold_snapshot(2);
  store
    .upsert_org(&snapshot.meta, TimeoutBudget::empty())
    .await
    .expect("persist org");
  for allocation in &snapshot.allocation_li {
    store
      .ensure_allocation(allocation, TimeoutBudget::empty())
      .await
      .expect("persist allocation");
  }
  for role in &snapshot.role_li {
    store
      .create_role(role, TimeoutBudget::empty())
      .await
      .expect("persist role");
  }

  // Each node must load only the login identity from the shared KV store.
  let auth_a = MockAuthPlane::with_tikv_node(8, store.clone(), 11, 0).expect("node a auth");
  let auth_b = MockAuthPlane::with_tikv_node(8, store, 12, 0).expect("node b auth");
  for auth in [&auth_a, &auth_b] {
    assert_eq!(auth.plane().cached_org_cnt(), 0);
    assert_eq!(auth.plane().cached_identity_cnt(), 0);
  }

  let source = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: "default",
    database_name: "0",
    org_hint: Some("cold"),
    sni_host: None,
    is_tls: false,
    default_org: None,
  };
  let lookup_a = auth_a
    .resolve_auth(&req, TimeoutBudget::empty(), &source.token())
    .await
    .expect("cold login on node a");
  let lookup_b = auth_b
    .resolve_auth(&req, TimeoutBudget::empty(), &source.token())
    .await
    .expect("cold login on node b");
  assert_eq!(lookup_a.org_id(), OrgId::new(21));
  assert_eq!(lookup_b.org_id(), lookup_a.org_id());
  let scans = cluster.scan_call_cnt();
  for auth in [&auth_a, &auth_b] {
    assert_eq!(auth.plane().cached_org_cnt(), 0);
    assert_eq!(auth.plane().cached_identity_cnt(), 1);
    let warm = auth
      .resolve_auth(&req, TimeoutBudget::empty(), &source.token())
      .await
      .expect("warm login");
    assert_eq!(warm.org_id(), lookup_a.org_id());
    assert_eq!(warm.role_id(), lookup_a.role_id());
    assert_eq!(cluster.scan_call_cnt(), scans);
  }

  let lease_a1 = auth_a
    .acquire_conn_lease(&lookup_a, TimeoutBudget::empty(), &source.token())
    .await
    .expect("first slot on node a");
  let lease_a2 = auth_a
    .acquire_conn_lease(&lookup_a, TimeoutBudget::empty(), &source.token())
    .await
    .expect("second slot on node a");

  // `max_conn = 2` is a cluster-wide cap, so node b cannot reserve a third slot.
  assert!(
    auth_b
      .acquire_conn_lease(&lookup_b, TimeoutBudget::empty(), &source.token())
      .await
      .is_err(),
    "the org cap must be cluster across node slices"
  );

  // Each node writes its own `SYS_CONN_LEASE` slice under its own `NodeId`.
  let scope = ConnLeaseScope::Org {
    org_id: OrgId::new(21),
  };
  let slice_a = auth_a.plane().lease_slice(scope).expect("node a slice");
  assert_eq!(slice_a.node_id, worker_node_id(11, 0).expect("node a id"));
  assert!(slice_a.granted > 0);
  assert!(auth_b.plane().lease_slice(scope).is_none());

  // Releasing every connection frees the slice immediately, so the peer can
  // reserve the quota that node a just returned.
  auth_a.plane().set_disconnect_grace_ms(0);
  auth_a
    .release_conn_lease(lease_a1)
    .await
    .expect("release first slot");
  auth_a
    .release_conn_lease(lease_a2)
    .await
    .expect("release second slot");
  assert!(auth_a.plane().lease_slice(scope).is_none());
  let lease_b = auth_b
    .acquire_conn_lease(&lookup_b, TimeoutBudget::empty(), &source.token())
    .await
    .expect("peer reuses the released quota");
  assert_eq!(lease_b.org_id(), OrgId::new(21));
  auth_b
    .release_conn_lease(lease_b)
    .await
    .expect("release peer slot");
}
