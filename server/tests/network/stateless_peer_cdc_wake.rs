//! Cross-node CDC wake of a blocking list consumer.
//!
//! Node B appends to a list while node A is parked in `BLPOP`. The committed
//! metadata row reaches node A as a CDC event whose embedded logical-key hash
//! selects the exact waiter, so the consumer resumes without polling.

use core::time::Duration;
use std::{
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{OrgId, Tso};
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_server::{ActiveSessionTable, ValkeyCdcHandle, core_cfg};
use anydb_valkey_store::{PhysDb, meta_key};
use hio::{current_net_core, join, spawn_local, tcp::TcpStream, time::sleep};

use crate::support::{cluster, peer::call_tcp, snapshot::seeded_auth};

fn spawn_peer(
  cluster: &MockCluster,
  node_id: u64,
) -> (
  SocketAddr,
  Shutdown,
  ValkeyCdcHandle<MockTiKvClient, MockCluster>,
) {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, (Ipv4Addr::LOCALHOST, 0), ListenerCfg::default())
    .expect("bind loopback");
  let addr = listener.tcp_addr().expect("tcp addr");
  let stop = Shutdown::new();
  let auth = seeded_auth(
    16,
    cluster::org_store(cluster, "valkey"),
    "default",
    None,
    u32::try_from(node_id).unwrap_or(1),
    0,
  );
  let server = cluster::attach(cluster, Rc::new(auth), "valkey")
    .with_shared_active_table(Rc::new(ActiveSessionTable::new()))
    .with_node_id(node_id);
  let cdc = server.cdc_handle();
  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let core_srv = CoreServer::build(listener, server, hook, cfg, stop.clone()).expect("core server");
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  (addr, stop, cdc)
}

#[hio::test]
async fn cdc_event_wakes_cross_peer_blpop() {
  let cluster = cluster::new_cluster();
  let (addr_a, stop_a, cdc_a) = spawn_peer(&cluster, 1);
  let (addr_b, stop_b, _cdc_b) = spawn_peer(&cluster, 2);

  let mut blocker = TcpStream::connect(current_net_core(), addr_a)
    .await
    .expect("dial blocker");
  let mut buf_block = Vec::new();
  let mut pusher = TcpStream::connect(current_net_core(), addr_b)
    .await
    .expect("dial pusher");
  let mut buf_push = Vec::new();
  call_tcp(&mut blocker, &mut buf_block, &[b"SELECT", b"5"])
    .await
    .expect("select a");
  call_tcp(&mut pusher, &mut buf_push, &[b"SELECT", b"5"])
    .await
    .expect("select b");

  let (blocked, pushed) = join(
    async { call_tcp(&mut blocker, &mut buf_block, &[b"BLPOP", b"q", b"5"]).await },
    async {
      // Let the blocking execute park its waiter before the append lands.
      sleep(Duration::from_millis(20)).await;
      let push = call_tcp(&mut pusher, &mut buf_push, &[b"RPUSH", b"q", b"v"]).await;
      let event = WatchEvent {
        payload: WatchPayload::Key(meta_key(OrgId::new(1), PhysDb::identity(5), b"q")),
        resolved_ts: Tso::ZERO,
        kind: WatchKind::BlockingList,
      };
      assert_eq!(
        cdc_a
          .apply_watch_event(&event)
          .expect("cdc watch wake must reach the waiter"),
        1
      );
      push
    },
  )
  .await;

  assert_eq!(pushed.expect("rpush"), b":1\r\n");
  let out = blocked.expect("blpop resumes after the CDC wake");
  let text = String::from_utf8_lossy(&out);
  assert!(
    text.contains("$1\r\nq\r\n") && text.contains("$1\r\nv\r\n"),
    "unexpected BLPOP reply: {text}"
  );

  stop_a.trigger();
  stop_b.trigger();
}
