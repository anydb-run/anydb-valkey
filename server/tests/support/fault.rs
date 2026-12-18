//! Loopback server with a one-shot storage read fault for replay tests.

use std::{
  cell::Cell,
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_kv::{GetReq, KvClient, KvError, KvResult};
use anydb_kv_mock::{MockTiKvClient, ValueLi};
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_org::TiKvOrgStore;
use anydb_valkey_server::{ValkeyAuth, ValkeyAuthPlane, ValkeyServer};
use hio::{current_net_core, spawn_local, tcp::TcpStream, time::timeout};

use crate::support::{
  peer::recv_frame,
  proxy::{KvClientHook, ProxyKvClient},
  snapshot::{ORG, data_backend, nopass_snapshot},
};

/// Reply deadline of one frame read, so a broken reply stream fails the test
/// instead of parking it forever.
const REPLY_WAIT: Duration = Duration::from_secs(10);

/// Cluster node identifier of the fixture plane.
const FIXTURE_NODE_ID: u32 = 1;
/// Worker core identifier of the fixture plane.
const FIXTURE_CORE_ID: u32 = 0;

/// One armed read fault of a shared client state.
pub struct FaultState {
  /// Fault the next matching `get` consumes, or `None` while passing.
  get_fault: Cell<Option<GetFault>>,
}

/// Shape of the read the armed fault rejects.
#[derive(Clone, Copy)]
pub enum GetFault {
  /// The next `get` fails regardless of shape.
  Any,
  /// Only a multi-row `get` fails, so a single-row point read passes.
  MultiRow,
}

impl FaultState {
  /// Arms one fault for the next matching read.
  pub fn arm(&self, fault: GetFault) {
    self.get_fault.set(Some(fault));
  }

  /// Successful replies alone cannot distinguish replay from an unfaulted read.
  pub fn assert_consumed(&self) {
    assert!(
      self.get_fault.get().is_none(),
      "the expected read fault was never triggered"
    );
  }
}

#[derive(Clone)]
struct FaultHook {
  state: Rc<FaultState>,
}

type FaultClient = ProxyKvClient<FaultHook>;

impl KvClientHook for FaultHook {
  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    let pass = match self.state.get_fault.get() {
      None => true,
      Some(GetFault::MultiRow) if req.key_li.len() < 2 => true,
      Some(_) => false,
    };
    if pass {
      return inner.get(req).await;
    }
    self.state.get_fault.set(None);
    Err(KvError::Coprocessor("injected storage read failure"))
  }
}

fn new_fault_client(inner: MockTiKvClient) -> FaultClient {
  ProxyKvClient::new(
    inner,
    FaultHook {
      state: Rc::new(FaultState {
        get_fault: Cell::new(None),
      }),
    },
  )
}

/// Endpoint and shutdown signal for a running fixture.
pub struct ServerHandle {
  /// Address of the bound loopback listener.
  pub addr: SocketAddr,
  /// Signals the listener to stop.
  pub stop: Shutdown,
}

/// Builds the fixture login plane over a transparent fault client.
fn auth_default_nopass() -> ValkeyAuthPlane<FaultClient> {
  let (client, _) = data_backend("valkey");
  let store = TiKvOrgStore::new(new_fault_client(client));
  let auth = ValkeyAuth::with_tikv_node(8, store, FIXTURE_NODE_ID, FIXTURE_CORE_ID)
    .expect("auth plane")
    .with_default_org(ORG);
  auth
    .install_snapshot(nopass_snapshot())
    .expect("valid ACL snapshot");
  auth
}

/// Spawns one loopback server and returns its shared fault state.
pub fn spawn_server() -> io::Result<(ServerHandle, Rc<FaultState>)> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let auth = auth_default_nopass();
  let (client, keyspace) = data_backend("valkey");
  let client = new_fault_client(client);
  let fault = Rc::clone(&client.state);
  let server = ValkeyServer::new(Rc::new(auth), client, keyspace);
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok((ServerHandle { addr, stop }, fault))
}

/// Reads one RESP frame under the reply deadline.
///
/// # Panics
///
/// Panics when the reply fails or the deadline expires, which is how a broken
/// or truncated reply stream must surface.
pub async fn read_reply(io: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
  match timeout(REPLY_WAIT, recv_frame(io, buf)).await {
    Ok(Ok(raw)) => raw,
    Ok(Err(err)) => panic!("reply read failed: {err}"),
    Err(_) => panic!("reply deadline exceeded; the batch broke the reply stream"),
  }
}
