//! Counting key-value client and loopback helpers shared by batch tests.

#[path = "counting.rs"]
mod counting;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_org::TiKvOrgStore;
use anydb_valkey_server::{NoopWake, ValkeyAuth, ValkeyBackend, ValkeyServer};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
pub use counting::{CountingClient, Metric};
use hio::{current_net_core, spawn_local, tcp::TcpStream, time::timeout};

use super::{
  command::encode_str,
  snapshot::{ORG, ORG_ID, ROLE_ID, USER, org_snapshot},
};
use crate::support::peer::{recv_frame, send};

/// Reply deadline of one loopback frame.
pub const REPLY_WAIT: Duration = Duration::from_secs(10);

/// Server type over the counting client and mock PD.
pub type CountServer = ValkeyServer<CountingClient, NoopWake, MockCluster>;

/// Measure only data requests, keeping control-plane reads separate.
pub fn counting_server(metric: Rc<Metric>) -> CountServer {
  let cluster = MockCluster::new();
  cluster.add_keyspace("valkey");
  counting_server_with_cluster(cluster, metric)
}

pub fn counting_server_with_cluster(cluster: MockCluster, metric: Rc<Metric>) -> CountServer {
  let codec = cluster.codec("valkey").expect("valkey codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let data = CountingClient::new(MockTiKvClient::new(cluster.clone(), codec), metric);
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    data,
    keyspace,
    STRING_CHUNK_BYTES,
    cluster,
  ));
  let control = MockCluster::new();
  control.add_keyspace("valkey");
  let codec = control.codec("valkey").expect("control codec");
  let auth = ValkeyAuth::with_tikv_node(
    8,
    TiKvOrgStore::new(CountingClient::new(
      MockTiKvClient::new(control, codec),
      Rc::default(),
    )),
    1,
    0,
  )
  .expect("auth plane")
  .with_default_org(ORG);
  auth
    .install_snapshot(org_snapshot(ORG, ORG_ID, ROLE_ID, USER, &[]))
    .expect("acme snapshot");
  auth
    .install_snapshot(org_snapshot("globex", 8, 21, "bob", &[]))
    .expect("globex snapshot");
  ValkeyServer::with_backend(Rc::new(auth), backend)
}

/// Loopback listener handle of one spawned server.
pub struct ServerHandle {
  /// Bound loopback address.
  pub addr: SocketAddr,
  /// Shutdown signal of the spawned core.
  pub stop: Shutdown,
}

/// Spawns one server on a loopback listener of the current mock core.
pub fn spawn_server(server: CountServer) -> io::Result<ServerHandle> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    match core.run().await {
      Ok(()) | Err(_) => {}
    }
  });
  Ok(ServerHandle { addr, stop })
}

/// Reads one RESP frame under [`REPLY_WAIT`].
pub async fn read_reply(io: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
  match timeout(REPLY_WAIT, recv_frame(io, buf)).await {
    Ok(Ok(raw)) => raw,
    Ok(Err(err)) => panic!("reply read failed: {err}"),
    Err(_) => panic!("reply deadline exceeded"),
  }
}

/// Authenticates as alice and seeds one key-value pair through the stream.
pub async fn seed_alice(io: &mut TcpStream, buf: &mut Vec<u8>, key: &str, value: &str) {
  for command in [
    vec!["AUTH", "alice@acme", "secret"],
    vec!["SET", key, value],
  ] {
    send(io, &encode_str(&command)).await.expect("seed send");
    let reply = read_reply(io, buf).await;
    assert!(reply.starts_with(b"+"), "seed command failed: {reply:?}");
  }
}

/// Builds one loopback server connection from the shared fixture.
pub async fn connect(handle: &ServerHandle) -> TcpStream {
  TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect")
}
