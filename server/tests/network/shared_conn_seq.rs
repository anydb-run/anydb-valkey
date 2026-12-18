//! One core-wide connection sequence shared by both listeners of a reactor.
//!
//! The plaintext and TLS listeners of one core share the active-session table,
//! so both must draw wire `client_id` values from the same sequence. A split
//! counter would give the two listeners the identical id for their first
//! connection and let `CLIENT KILL ID` abort the wrong session.

use core::time::Duration;
use std::{net::SocketAddr, rc::Rc};

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::RespFrame;
use anydb_valkey_server::{
  ActiveSessionTable, NoopWake, ValkeyAuthPlane, ValkeyServer, core_cfg,
  meta_codec::{client_core_id, client_node_id},
};
use hio::{current_net_core, spawn_local, tcp::TcpStream, time::sleep};

use crate::support::{
  cluster,
  peer::{call_tcp, decode_one},
  snapshot,
};

/// Node identifier of both listeners under test.
const NODE_ID: u64 = 7;
/// Worker core index of both listeners under test.
const CORE_ID: u32 = 3;

/// Binds and runs one listener, returning its address and stop latch.
fn spawn_listener(
  server: ValkeyServer<MockTiKvClient, NoopWake, MockCluster>,
) -> (SocketAddr, Shutdown) {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, "127.0.0.1:0", ListenerCfg::default())
    .expect("bind loopback listener");
  let addr = listener.tcp_addr().expect("listener address");
  let stop = Shutdown::new();
  let hook = server.hook();
  let mut cfg = core_cfg();
  cfg.idle_park_delay = Duration::from_secs(5);
  let core_srv = CoreServer::build(listener, server, hook, cfg, stop.clone()).expect("core server");
  spawn_local(async move {
    let _ = core_srv.run().await;
  });
  (addr, stop)
}

/// Connects one client and reads its wire `CLIENT ID`.
async fn client_id(addr: SocketAddr) -> (TcpStream, u64) {
  let mut stream = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("dial listener");
  let mut buf = Vec::new();
  let out = call_tcp(&mut stream, &mut buf, &[b"CLIENT", b"ID"])
    .await
    .expect("client id");
  let RespFrame::Integer(id) = decode_one(&out) else {
    panic!("CLIENT ID must return an integer");
  };
  (stream, u64::try_from(id).expect("non-negative client id"))
}

#[hio::test]
async fn shared_table_keeps_listener_client_id_unique_and_killable() {
  let cluster = cluster::new_cluster();
  let active = Rc::new(ActiveSessionTable::new());
  let auth: Rc<ValkeyAuthPlane<MockTiKvClient>> = Rc::new(snapshot::seeded_auth(
    16,
    cluster::org_store(&cluster, "valkey"),
    "anydb",
    None,
    u32::try_from(NODE_ID).expect("node id fits u32"),
    CORE_ID,
  ));
  let plain = cluster::attach(&cluster, Rc::clone(&auth), "valkey")
    .with_shared_active_table(Rc::clone(&active))
    .with_node_id(NODE_ID)
    .with_core_id(CORE_ID);
  let second = cluster::attach(&cluster, auth, "valkey")
    .with_shared_active_table(active)
    .with_node_id(NODE_ID)
    .with_core_id(CORE_ID);
  let (plain_addr, plain_stop) = spawn_listener(plain);
  let (second_addr, second_stop) = spawn_listener(second);

  // Both listeners allocate from one sequence, so no two connections alias.
  let (mut plain_conn, plain_id) = client_id(plain_addr).await;
  let (mut second_conn, second_id) = client_id(second_addr).await;
  assert_ne!(
    plain_id, second_id,
    "listeners must not alias one client id"
  );
  for id in [plain_id, second_id] {
    assert_eq!(client_node_id(id), NODE_ID);
    assert_eq!(client_core_id(id), CORE_ID);
  }
  let mut plain_buf = Vec::new();
  let mut second_buf = Vec::new();

  // The shared table lets one listener abort exactly the other's session.
  let kill = call_tcp(
    &mut plain_conn,
    &mut plain_buf,
    &[b"CLIENT", b"KILL", b"ID", second_id.to_string().as_bytes()],
  )
  .await
  .expect("client kill");
  assert_eq!(decode_one(&kill), RespFrame::Integer(1));
  let mut closed = false;
  for _ in 0..100 {
    if call_tcp(&mut second_conn, &mut second_buf, &[b"PING"])
      .await
      .is_err()
    {
      closed = true;
      break;
    }
    sleep(Duration::from_millis(10)).await;
  }
  assert!(closed, "the killed session must be disconnected");
  assert!(
    call_tcp(&mut plain_conn, &mut plain_buf, &[b"PING"])
      .await
      .is_ok(),
    "killing one listener's session must not touch the other"
  );

  plain_stop.trigger();
  second_stop.trigger();
}
