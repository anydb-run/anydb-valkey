//! Non-EOF `SYNC` snapshot streaming over the loopback transport.
//!
//! A replica without the `eof` capability reads one length-prefixed bulk
//! string, so the exact body length must precede the body. The transfer
//! therefore walks the pinned snapshot twice — a counting pass measures the
//! body while discarding every encoded chunk and a streaming pass sends the
//! same chunks to the wire — instead of buffering the whole database in one
//! `Vec`. The doubled snapshot page reads are the observable of that shape.

use core::str;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_base::KeyspaceId;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_org::TiKvOrgStore;
use anydb_valkey_repl::DEFAULT_RDB_CHUNK_BYTES;
use anydb_valkey_server::{ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyServer};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
use hio::{buf::AsyncReadRent, current_net_core, spawn_local, tcp::TcpStream, time::timeout};

use crate::support::{
  batch::{CountingClient, Metric},
  command::encode_str,
  peer::{recv_frame, send},
  snapshot::{ORG, nopass_snapshot},
};

/// Reply deadline of one frame read, so a broken reply stream fails the test
/// instead of parking it forever.
const REPLY_WAIT: Duration = Duration::from_secs(10);

/// Seeded string keys of the snapshot payload.
const KEY_CNT: usize = 300;
/// Body bytes of one seeded key, so the payload crosses several chunk bounds.
const VALUE_BYTES: usize = 1024;

/// Cursor page fills of one whole pass over the seeded snapshot.
///
/// [`SNAPSHOT_PAGE_CNT`] is 256, so 300 keys page as 256 + 44 + one empty
/// closing page: three reads per pass, six for the counting plus the streaming
/// pass. A transfer that buffered the whole body stopped at three.
const PASS_PAGE_FILL_CNT: u64 = 3;

struct ServerHandle {
  addr: SocketAddr,
  stop: Shutdown,
}

/// Builds the fixture login plane with the passwordless default user.
///
/// The control plane shares the counting client type, so the server keeps one
/// client generic parameter.
fn auth_default_nopass(metric: &Rc<Metric>) -> ValkeyAuthPlane<CountingClient> {
  let control = MockCluster::new();
  let raw = control.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let control_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let auth = ValkeyAuth::with_tikv_node(
    8,
    TiKvOrgStore::new(CountingClient::new(
      MockTiKvClient::new(control, KeyspaceCodec::new(control_id, "valkey")),
      Rc::clone(metric),
    )),
    1,
    0,
  )
  .expect("auth plane")
  .with_default_org(ORG);
  auth
    .install_snapshot(nopass_snapshot())
    .expect("valid ACL snapshot");
  auth
}

/// Spawns one loopback server whose data client counts its reads.
fn spawn_server() -> io::Result<(ServerHandle, Rc<Metric>)> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let metric = Rc::new(Metric::default());
  let auth = auth_default_nopass(&metric);
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let client = CountingClient::new(
    MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey")),
    Rc::clone(&metric),
  );
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    ValkeyKeyspace::new(keyspace_id, "valkey"),
    STRING_CHUNK_BYTES,
    cluster,
  ));
  let server = ValkeyServer::with_backend(Rc::new(auth), backend);
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok((ServerHandle { addr, stop }, metric))
}

/// Reads one RESP frame under the reply deadline.
///
/// # Panics
///
/// Panics when the reply fails or the deadline expires, which is how a broken
/// or truncated snapshot transfer must surface.
async fn read_reply(io: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
  match timeout(REPLY_WAIT, recv_frame(io, buf)).await {
    Ok(Ok(raw)) => raw,
    Ok(Err(err)) => panic!("reply read failed: {err}"),
    Err(_) => panic!("reply deadline exceeded; the snapshot transfer stalled"),
  }
}

/// Reads one snapshot bulk answer: the `$<len>\r\n` header followed by exactly
/// `len` body bytes.
///
/// The RDB body itself ends at its CRC trailer, so the read stops at the
/// declared length instead of waiting for a terminator.
///
/// # Panics
///
/// Panics when the header or the body fails to arrive before the deadline.
async fn read_snapshot_bulk(io: &mut TcpStream, buf: &mut Vec<u8>) -> (usize, usize) {
  let header_end = loop {
    if let Some(pos) = buf.windows(2).position(|pair| pair == b"\r\n") {
      break pos;
    }
    fill_buf(io, buf).await;
  };
  assert_eq!(buf[0], b'$', "a non-EOF sync answers one bulk string");
  let declared: usize = str::from_utf8(&buf[1..header_end])
    .expect("decimal length")
    .parse()
    .expect("bulk length");
  let body_end = header_end + 2 + declared;
  while buf.len() < body_end {
    fill_buf(io, buf).await;
  }
  (declared, body_end)
}

/// Refills `buf` once, failing the transfer at EOF or past the deadline.
///
/// # Panics
///
/// Panics when the peer closes the transfer or the deadline expires.
async fn fill_buf(io: &mut TcpStream, buf: &mut Vec<u8>) {
  let read = timeout(REPLY_WAIT, io.read(vec![0_u8; 65_536])).await;
  let (res, chunk) = match read {
    Ok(pair) => pair,
    Err(_) => panic!("reply deadline exceeded; the snapshot transfer stalled"),
  };
  let cnt = res.expect("snapshot read");
  if cnt == 0 {
    panic!("peer closed the snapshot transfer early");
  }
  buf.extend_from_slice(&chunk[..cnt]);
}

#[hio::test]
async fn a_non_eof_sync_streams_the_snapshot_without_whole_database_buffering() {
  let (handle, count) = spawn_server().expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed a payload several times larger than one streamed chunk, so the
    // buffered form the old path used would hold the whole database at once.
    let value = String::from_utf8(vec![b'x'; VALUE_BYTES]).expect("ascii value");
    for idx in 0..KEY_CNT {
      send(
        &mut io,
        &encode_str(&["SET", &format!("sync:k{idx:03}"), value.as_str()]),
      )
      .await
      .expect("seed");
      read_reply(&mut io, &mut buf).await;
    }

    let scan_before = count.scan_call.get();
    // Legacy `SYNC` carries no `eof` capability, so the answer is the legacy
    // length-prefixed bulk string and the transfer needs the exact length.
    send(&mut io, &encode_str(&["SYNC"])).await.expect("sync");
    let (declared, body_end) = read_snapshot_bulk(&mut io, &mut buf).await;
    assert_eq!(
      buf.len(),
      body_end,
      "the declared length must cover the streamed payload exactly"
    );
    assert!(
      declared > DEFAULT_RDB_CHUNK_BYTES,
      "the payload must cross chunk bounds: {declared}"
    );

    // Two passes page the snapshot twice: the counting pass measures the body
    // through discarded chunks before one byte reaches the wire, so the whole
    // database never sits in one buffer.
    let scan_delta = count.scan_call.get().saturating_sub(scan_before);
    assert!(
      scan_delta >= PASS_PAGE_FILL_CNT * 2,
      "the counting pass plus the streaming pass must page the snapshot twice: {scan_delta}"
    );
  }
  handle.stop.trigger();
}
