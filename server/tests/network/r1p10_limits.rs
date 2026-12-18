//! R1P10 regressions: global GC, ACL binary safety, MULTI bounds and broadcast kills.

use std::{net::SocketAddr, rc::Rc, time::Instant};

use anydb_base::{OrgId, TimeoutBudget, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::{KvClient, ReadMode, ScanReq};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi};
use anydb_valkey_proto::{RespFrame, RespVersion};
use anydb_valkey_server::{SessionControl, ValkeySession};
use anydb_valkey_store::{GcTask, PhysDb, ValkeyKeyspace, gc_key, gc_org_range};
use hio::{current_net_core, tcp::TcpStream};

use crate::support::{
  block_on, cluster,
  command::{run, run_owned},
  peer::{call_tcp, decode_one, spawn_peer_node},
  snapshot,
  snapshot::{MockServer, auth, server_from},
};

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 7, [5; 16], 0)
}

fn admin(server: &MockServer) -> ValkeySession {
  let mut session = session();
  let (out, _) = run(server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  session
}

#[test]
fn multi_queue_rejects_an_unbounded_transaction() {
  let server = server_from(auth(&[]));
  let mut session = admin(&server);
  assert_eq!(run(&server, &mut session, &["MULTI"]).0, b"+OK\r\n");
  for _ in 0..1_024 {
    assert_eq!(run(&server, &mut session, &["PING"]).0, b"+QUEUED\r\n");
  }
  let (out, control) = run(&server, &mut session, &["PING"]);
  assert!(out.starts_with(b"-ERR"), "expected an error, got {out:?}");
  assert_eq!(control, SessionControl::Continue);
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert!(
    out.starts_with(b"-EXECABORT"),
    "expected EXECABORT, got {out:?}"
  );
}

#[test]
fn acl_rejects_a_non_utf8_host_pattern() {
  let server = server_from(auth(&[]));
  let mut session = admin(&server);
  let mut arg_li: Vec<Vec<u8>> = vec![
    b"ACL".to_vec(),
    b"SETUSER".to_vec(),
    b"nonutf8".to_vec(),
    b"reset".to_vec(),
    b"on".to_vec(),
    b">pw".to_vec(),
    b"~*".to_vec(),
    b"+@all".to_vec(),
  ];
  arg_li.push(b"host:\xff".to_vec());
  let (out, _) = run_owned(&server, &mut session, &arg_li);
  assert!(out.starts_with(b"-ERR"), "expected an error, got {out:?}");
}

#[test]
fn global_gc_reclaims_a_org_this_core_never_cached() {
  let cluster = cluster::new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  // An org this core never authenticated. Its queued task uses an enqueue
  // stamp old enough that the drain's grace window has already elapsed.
  let org_id = OrgId::new(77);
  let task = GcTask::new(org_id, PhysDb::identity(0), 5, 0);
  let key = keyspace.pack(&gc_key(org_id, PhysDb::identity(0), 0, 5));
  let ts = cluster.tso_one();
  cluster.commit_write(vec![(key, Some(task.encode().to_vec()))], ts, ts, 0);
  assert_eq!(scan_gc(&cluster, OrgId::new(77)).len(), 1);

  let auth = snapshot::seeded_auth(
    8,
    cluster::org_store(&cluster, "valkey"),
    "default",
    None,
    1,
    0,
  );
  let server = cluster::attach(&cluster, Rc::new(auth), "valkey");
  assert_eq!(block_on(server.drain_all_gc_ready(16)).0, 0);
  assert!(scan_gc(&cluster, OrgId::new(77)).is_empty());
}

fn scan_gc(cluster: &MockCluster, org_id: OrgId) -> PairLi {
  let client = cluster::data_client(cluster, "valkey");
  let (begin, end) = gc_org_range(org_id);
  scan(&client, begin, end, "r1p10_gc")
}

fn scan(client: &MockTiKvClient, begin: Vec<u8>, end: Vec<u8>, source: &str) -> PairLi {
  block_on(async {
    let ts = client.tso().await.expect("tso");
    client
      .scan(ScanReq {
        begin,
        end,
        limit: 16,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: source.into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .expect("scan")
  })
}

#[hio::test]
async fn broadcast_user_kill_reaches_another_node_once() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a, _cdc_a) = spawn_peer_node(&cluster, 1);
  let (addr_b, stop_b, cdc_b) = spawn_peer_node(&cluster, 2);

  let mut admin_b = dial(addr_b).await;
  let mut buf = Vec::new();
  let created = call_tcp(
    &mut admin_b,
    &mut buf,
    &[
      b"ACL", b"SETUSER", b"victim", b"reset", b"on", b">pw", b"~*", b"+@all",
    ],
  )
  .await
  .expect("acl setuser");
  assert_eq!(decode_one(&created), RespFrame::Simple(b"OK"));

  let mut victim = dial(addr_b).await;
  let mut victim_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut victim, &mut victim_buf, &[b"AUTH", b"victim", b"pw"])
      .await
      .expect("victim auth"),
    b"+OK\r\n"
  );

  let mut killer = dial(addr_a).await;
  let mut killer_buf = Vec::new();
  let killed = call_tcp(
    &mut killer,
    &mut killer_buf,
    &[b"CLIENT", b"KILL", b"USER", b"victim"],
  )
  .await
  .expect("client kill");
  assert_eq!(decode_one(&killed), RespFrame::Integer(0));

  let client = cluster::data_client(&cluster, "valkey");
  let begin = anydb_catalog::cancel_signal_prefix(u64::MAX);
  let end = anydb_base::strinc(&begin).expect("broadcast prefix");
  let row_li = scan(&client, begin, end, "r1p10_kill");
  let (key, value) = row_li.into_iter().next().expect("broadcast kill row");

  let change = CdcChange {
    op: ChangeOp::Put,
    key: key.clone(),
    value: Some(value.clone()),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(client.tso().await.expect("tso")),
    origin: CdcOrigin::Local,
  };
  assert_eq!(cdc_b.apply_cdc_change(&change).expect("apply kill"), 1);

  // A redelivered row must not tear down a later login of the same user.
  let mut fresh = dial(addr_b).await;
  let mut fresh_buf = Vec::new();
  assert_eq!(
    call_tcp(&mut fresh, &mut fresh_buf, &[b"AUTH", b"victim", b"pw"])
      .await
      .expect("fresh auth"),
    b"+OK\r\n"
  );
  assert_eq!(cdc_b.apply_cdc_change(&change).expect("replay kill"), 0);
  assert_eq!(
    call_tcp(&mut fresh, &mut fresh_buf, &[b"PING"])
      .await
      .expect("fresh ping"),
    b"+PONG\r\n"
  );

  stop_a.trigger();
  stop_b.trigger();
}

async fn dial(addr: SocketAddr) -> TcpStream {
  TcpStream::connect(current_net_core(), addr)
    .await
    .expect("dial peer")
}
