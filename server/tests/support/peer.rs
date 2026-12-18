//! RESP wire helpers and peer listeners shared by the stateless HA suites.

use core::time::Duration;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::{Error as RespError, RespDecoder, RespFrame};
use anydb_valkey_server::{ActiveSessionTable, ValkeyCdcHandle, core_cfg};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
};

use super::command::encode_command;
use crate::support::{cluster, snapshot};

/// Decodes one complete RESP frame from `raw`.
#[must_use]
pub fn decode_one(raw: &[u8]) -> RespFrame<'_> {
  let mut decoder = RespDecoder::new(raw);
  decoder
    .next_frame()
    .expect("valid resp frame")
    .expect("complete resp frame")
}

/// Reads exactly one RESP frame from `stream`, buffering any excess bytes.
///
/// # Errors
///
/// Returns the transport failure or an unexpected end of stream.
pub async fn recv_frame(stream: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    let (decoded, pos) = {
      let mut decoder = RespDecoder::new(buf);
      let decoded = decoder.next_frame();
      (decoded, decoder.position())
    };
    match decoded {
      Ok(Some(_)) => {
        let out = buf[..pos].to_vec();
        buf.drain(..pos);
        return Ok(out);
      }
      Ok(None) | Err(RespError::Incomplete) => {}
      Err(err) => return Err(io::Error::new(io::ErrorKind::InvalidData, err.to_string())),
    }
    let (res, chunk) = stream.read(vec![0_u8; 8192]).await;
    let cnt = res?;
    if cnt == 0 {
      return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

/// Sends one command and reads its single reply.
///
/// # Errors
///
/// Returns the transport failure of the write or the reply read.
pub async fn call_tcp(
  stream: &mut TcpStream,
  read_buf: &mut Vec<u8>,
  arg_li: &[&[u8]],
) -> io::Result<Vec<u8>> {
  stream.write_all(encode_command(arg_li)).await.0?;
  stream.flush().await?;
  recv_frame(stream, read_buf).await
}

/// Starts one Valkey listener peer over the shared cluster.
///
/// # Panics
///
/// Panics when the loopback listener or its address cannot be resolved.
#[must_use]
pub fn spawn_peer_node(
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

  // Each peer owns an independent auth plane, session table, and Lua registry;
  // only the backing storage cluster is shared across nodes.
  let auth = snapshot::seeded_auth(
    16,
    cluster::org_store(cluster, "valkey"),
    "default",
    None,
    u32::try_from(node_id).unwrap_or(1),
    0,
  );
  let active = ActiveSessionTable::new();
  let server = cluster::attach(cluster, Rc::new(auth), "valkey")
    .with_shared_active_table(Rc::new(active))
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

/// Sends a complete raw pipeline.
pub async fn send(io: &mut TcpStream, raw: &[u8]) -> io::Result<()> {
  io.write_all(raw.to_vec())
    .await
    .0
    .map_err(io::Error::from)?;
  io.flush().await.map_err(io::Error::from)
}
