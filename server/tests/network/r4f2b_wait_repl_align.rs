//! Cross-core `WAIT` alignment over the production `ValkeyWakeMesh` and `ValkeyServerMesh`.
//!
//! Two cores of one node exchange their [`ValkeyWakePeer`] handles through the
//! mesh rendezvous and bind [`ValkeyServer::with_core_mesh`], so a `WAIT`
//! issued on one core counts replicas attached on a sibling core, wakes when a
//! peer attachment or disconnect arrives, and never double-counts same-core
//! plaintext/TLS listeners.

use core::time::Duration;
use std::rc::Rc;

use anydb_base::{EngineKind, Tso};
use anydb_cdc::{CdcPipeline, PipelineCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::Shutdown;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  NoopWake, SessionControl, ValkeyBackend, ValkeyServer, ValkeySession, ValkeyWakeMesh,
};
use anydb_valkey_store::ValkeyKeyspace;
use hio::{join, time::sleep, r#trait::IoDriver as _, try_current_driver, yield_now};

use crate::support::{
  cluster::{data_client, new_cluster},
  command::run_text,
  snapshot::{auth_default_nopass, cluster_auth_nopass, data_backend},
};

const NODE_ID: u32 = 1;
const CORE_ID: u32 = 0;

type ServerHandle = Rc<ValkeyServer<MockTiKvClient, NoopWake, MockCluster>>;

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [5; 16], 0)
}

fn build_mesh_pair(stop: &Shutdown) -> (ServerHandle, ServerHandle) {
  let wake = try_current_driver()
    .map(|driver| driver.local_wake())
    .expect("active hio driver");
  let mesh_a = ValkeyWakeMesh::new(wake.clone());
  let mesh_b = ValkeyWakeMesh::new(wake);
  let peer_a = mesh_a.peer();
  let peer_b = mesh_b.peer();
  let mesh_a = mesh_a.with_peer_li(vec![peer_b]);
  let mesh_b = mesh_b.with_peer_li(vec![peer_a]);

  let (client_a, keyspace_a) = data_backend("valkey");
  let pd_a = client_a.cluster().clone();
  let (backend_a, server_mesh_a) = mesh_a.bind_runtime(
    ValkeyBackend::new_with_pd(client_a, keyspace_a, 1_024, pd_a),
    stop,
  );
  let server_a = Rc::new(
    ValkeyServer::with_backend(Rc::new(auth_default_nopass()), backend_a)
      .with_core_id(0)
      .with_core_mesh(server_mesh_a),
  );

  let (client_b, keyspace_b) = data_backend("valkey");
  let pd_b = client_b.cluster().clone();
  let (backend_b, server_mesh_b) = mesh_b.bind_runtime(
    ValkeyBackend::new_with_pd(client_b, keyspace_b, 1_024, pd_b),
    stop,
  );
  let server_b = Rc::new(
    ValkeyServer::with_backend(Rc::new(auth_default_nopass()), backend_b)
      .with_core_id(1)
      .with_core_mesh(server_mesh_b),
  );
  (server_a, server_b)
}

/// Logs one session in and opens its exported stream with a fake replica.
async fn attach_stream_async(
  server: &ValkeyServer<MockTiKvClient, NoopWake, MockCluster>,
  session: &mut ValkeySession,
) {
  let (out, _) = run_text(server, session, &["AUTH", "alice@acme", "secret"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_text(server, session, &["REPLCONF", "listening-port", "6380"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_text(server, session, &["REPLCONF", "capa", "eof"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, control) = run_text(server, session, &["PSYNC", "?", "-1"]).await;
  assert_eq!(control, SessionControl::Replica);
  assert!(out.is_empty(), "PSYNC reply is deferred, got {out:?}");
}

#[hio::test]
async fn wait_counts_the_replica_of_the_sibling_core() {
  let stop = Shutdown::new();
  let (server_a, server_b) = build_mesh_pair(&stop);

  let mut replica_a = session(41);
  let mut replica_b = session(42);
  attach_stream_async(&server_a, &mut replica_a).await;
  attach_stream_async(&server_b, &mut replica_b).await;

  // Yield once so core B's mesh pump drains core A's summary without a dummy
  // foreground command, then verify `WAIT` sees both replicas immediately.
  yield_now().await;
  let (out, control) = run_text(&server_b, &mut replica_b, &["WAIT", "2", "100"]).await;
  assert_eq!(control, SessionControl::Continue);
  assert_eq!(
    out, ":2\r\n",
    "both cores' replicas must count, got {out:?}"
  );

  // A `WAIT` beyond the node's replica count answers after the bounded
  // timeout instead of parking on a stand-in timer.
  let (out, control) = run_text(&server_b, &mut replica_b, &["WAIT", "9", "30"]).await;
  assert_eq!(control, SessionControl::Continue);
  assert_eq!(
    out, ":2\r\n",
    "timeout returns the current count, got {out:?}"
  );
  stop.trigger();
}

#[hio::test]
async fn wait_applies_a_peer_summary_that_lands_while_parked() {
  let stop = Shutdown::new();
  let (server_a, server_b) = build_mesh_pair(&stop);

  // The waiting core already holds one replica, so its local count alone
  // stays one short of the ask and the `WAIT` really parks.
  let mut replica_b = session(41);
  attach_stream_async(&server_b, &mut replica_b).await;
  let mut replica_a = session(42);
  let mut waiter = session(43);
  assert_eq!(
    run_text(&server_b, &mut waiter, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );

  // The `WAIT` parks first and the sibling attach lands only afterwards; the
  // production mesh pump wakes `mesh_notify` without manual `link_mesh`.
  let ((wait_out, wait_control), _) = join(
    run_text(&server_b, &mut waiter, &["WAIT", "2", "8000"]),
    attach_stream_async(&server_a, &mut replica_a),
  )
  .await;
  assert_eq!(wait_control, SessionControl::Continue);
  assert_eq!(
    wait_out, ":2\r\n",
    "a parked wait must apply the queued peer summary without waiting out \
     the timeout, got {wait_out:?}"
  );
  stop.trigger();
}

#[hio::test]
async fn same_core_tls_and_plain_share_outbound_without_double_counting() {
  let stop = Shutdown::new();
  let wake = try_current_driver()
    .map(|driver| driver.local_wake())
    .expect("active hio driver");
  let mesh_a = ValkeyWakeMesh::new(wake.clone());
  let mesh_b = ValkeyWakeMesh::new(wake);
  let peer_a = mesh_a.peer();
  let peer_b = mesh_b.peer();
  let mesh_a = mesh_a.with_peer_li(vec![peer_b]);
  let mesh_b = mesh_b.with_peer_li(vec![peer_a]);

  let (client_a, keyspace_a) = data_backend("valkey");
  let pd_a = client_a.cluster().clone();
  let (backend_a, server_mesh_a) = mesh_a.bind_runtime(
    ValkeyBackend::new_with_pd(client_a, keyspace_a, 1_024, pd_a),
    &stop,
  );
  let auth_a = Rc::new(auth_default_nopass());
  let plain_a = Rc::new(
    ValkeyServer::with_backend(Rc::clone(&auth_a), Rc::clone(&backend_a))
      .with_core_id(0)
      .with_core_mesh(Rc::clone(&server_mesh_a)),
  );
  let tls_a = Rc::new(
    ValkeyServer::with_backend(auth_a, backend_a)
      .with_core_id(0)
      .with_shared_outbound_from(&plain_a)
      .with_core_mesh(server_mesh_a),
  );
  plain_a.link_mesh(&tls_a);

  let (client_b, keyspace_b) = data_backend("valkey");
  let pd_b = client_b.cluster().clone();
  let (backend_b, server_mesh_b) = mesh_b.bind_runtime(
    ValkeyBackend::new_with_pd(client_b, keyspace_b, 1_024, pd_b),
    &stop,
  );
  let server_b = Rc::new(
    ValkeyServer::with_backend(Rc::new(auth_default_nopass()), backend_b)
      .with_core_id(1)
      .with_core_mesh(server_mesh_b),
  );

  let mut rep_plain = session(51);
  let mut rep_b = session(52);
  attach_stream_async(&plain_a, &mut rep_plain).await;
  attach_stream_async(&server_b, &mut rep_b).await;

  let mut waiter_tls = session(53);
  assert_eq!(
    run_text(&tls_a, &mut waiter_tls, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  // Wait briefly for the sibling summary to land, then ensure WAIT counts 2
  // replicas total (not 3 from double-counting core 0).
  sleep(Duration::from_millis(10)).await;
  let (out, _) = run_text(&tls_a, &mut waiter_tls, &["WAIT", "3", "30"]).await;
  assert_eq!(out, ":2\r\n");
  stop.trigger();
}

fn build_shared_mesh_pair(stop: &Shutdown) -> (MockCluster, ServerHandle, ServerHandle) {
  let wake = try_current_driver()
    .map(|driver| driver.local_wake())
    .expect("active hio driver");
  let mesh_a = ValkeyWakeMesh::new(wake.clone());
  let mesh_b = ValkeyWakeMesh::new(wake);
  let peer_a = mesh_a.peer();
  let peer_b = mesh_b.peer();
  let mesh_a = mesh_a.with_peer_li(vec![peer_b]);
  let mesh_b = mesh_b.with_peer_li(vec![peer_a]);

  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey codec");
  let auth_rc = cluster_auth_nopass(&cluster, NODE_ID, CORE_ID);

  let (backend_a, server_mesh_a) = mesh_a.bind_runtime(
    ValkeyBackend::new_with_pd(
      data_client(&cluster, "valkey"),
      ValkeyKeyspace::new(codec.id(), "valkey"),
      1_024,
      cluster.clone(),
    ),
    stop,
  );
  let server_a = Rc::new(
    ValkeyServer::with_backend(Rc::clone(&auth_rc), backend_a)
      .with_core_id(0)
      .with_core_mesh(server_mesh_a),
  );

  let (backend_b, server_mesh_b) = mesh_b.bind_runtime(
    ValkeyBackend::new_with_pd(
      data_client(&cluster, "valkey"),
      ValkeyKeyspace::new(codec.id(), "valkey"),
      1_024,
      cluster.clone(),
    ),
    stop,
  );
  let server_b = Rc::new(
    ValkeyServer::with_backend(auth_rc, backend_b)
      .with_core_id(1)
      .with_core_mesh(server_mesh_b),
  );
  (cluster, server_a, server_b)
}

async fn master_offset(
  server: &ValkeyServer<MockTiKvClient, NoopWake, MockCluster>,
  admin: &mut ValkeySession,
) -> u64 {
  let (info, _) = run_text(server, admin, &["INFO", "replication"]).await;
  info
    .lines()
    .find_map(|line| line.strip_prefix("master_repl_offset:"))
    .expect("master_repl_offset")
    .trim()
    .parse::<u64>()
    .expect("decimal offset")
}

#[hio::test]
async fn cross_core_wait_and_waitaof_require_write_ts_not_byte_offset() {
  let stop = Shutdown::new();
  let (cluster, server_a, server_b) = build_shared_mesh_pair(&stop);
  let codec = cluster.codec("valkey").expect("valkey codec");
  let tap_a = server_a.outbound_tap();
  let mut pipeline = CdcPipeline::new(
    cluster,
    codec,
    PipelineCfg::new(EngineKind::Valkey, Tso::ZERO),
  );

  let mut replica_a = session(61);
  let mut admin_a = session(62);
  let mut writer_a = session(63);
  let mut writer_b = session(64);
  attach_stream_async(&server_a, &mut replica_a).await;
  assert_eq!(
    run_text(&server_a, &mut admin_a, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server_a, &mut writer_a, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server_b, &mut writer_b, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );

  // Give core A prior stream traffic and ack it so core A byte offset exceeds core B's.
  assert_eq!(
    run_text(
      &server_a,
      &mut writer_a,
      &["SET", "cross:pre1", "alpha_value"]
    )
    .await
    .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(
      &server_a,
      &mut writer_a,
      &["SET", "cross:pre2", "beta_value"]
    )
    .await
    .0,
    "+OK\r\n"
  );
  loop {
    let batch = pipeline.poll().await.expect("poll");
    let done = batch.is_empty();
    tap_a(&batch.change_li, batch.resolved_ts.get()).expect("tap_a");
    if done {
      break;
    }
  }
  let off_pre = master_offset(&server_a, &mut admin_a).await;
  assert!(off_pre > 0);
  run_text(
    &server_a,
    &mut replica_a,
    &["REPLCONF", "ACK", &off_pre.to_string()],
  )
  .await;
  yield_now().await;

  // Core B writes while core A's projection is frozen at `cross:pre2`.
  assert_eq!(
    run_text(&server_b, &mut writer_b, &["SET", "cross:new", "gamma"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server_b, &mut writer_b, &["WAIT", "1", "25"])
      .await
      .0,
    ":0\r\n"
  );
  assert_eq!(
    run_text(&server_b, &mut writer_b, &["WAITAOF", "0", "1", "25"])
      .await
      .0,
    "*2\r\n:1\r\n:0\r\n"
  );

  // Resume core A projection without ACKing the new end offset: still returns 0.
  loop {
    let batch = pipeline.poll().await.expect("poll");
    let done = batch.is_empty();
    tap_a(&batch.change_li, batch.resolved_ts.get()).expect("tap_a");
    if done {
      break;
    }
  }
  let off_new = master_offset(&server_a, &mut admin_a).await;
  assert!(off_new > off_pre);
  yield_now().await;
  assert_eq!(
    run_text(&server_b, &mut writer_b, &["WAIT", "1", "25"])
      .await
      .0,
    ":0\r\n"
  );
  assert_eq!(
    run_text(&server_b, &mut writer_b, &["WAITAOF", "0", "1", "25"])
      .await
      .0,
    "*2\r\n:1\r\n:0\r\n"
  );

  // Partial ACK one byte shy on core A still returns 0 on core B.
  run_text(
    &server_a,
    &mut replica_a,
    &["REPLCONF", "ACK", &(off_new - 1).to_string()],
  )
  .await;
  yield_now().await;
  assert_eq!(
    run_text(&server_b, &mut writer_b, &["WAIT", "1", "25"])
      .await
      .0,
    ":0\r\n"
  );

  // Parked WAIT on core B wakes immediately once core A ACKs `off_new`.
  let ((wait_out, _), _) = join(
    run_text(&server_b, &mut writer_b, &["WAIT", "1", "2000"]),
    async {
      sleep(Duration::from_millis(10)).await;
      run_text(
        &server_a,
        &mut replica_a,
        &["REPLCONF", "ACK", &off_new.to_string()],
      )
      .await;
    },
  )
  .await;
  assert_eq!(wait_out, ":1\r\n");
  assert_eq!(
    run_text(&server_b, &mut writer_b, &["WAITAOF", "0", "1", "25"])
      .await
      .0,
    "*2\r\n:1\r\n:1\r\n"
  );
  stop.trigger();
}
