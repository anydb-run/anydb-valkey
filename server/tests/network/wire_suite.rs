//! Loopback RESP suites over `anydb_net::CoreServer` and the idle pool.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_base::{EngineKind, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_net::{CoreCfg, CoreServer, CoreStat, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::{Error as RespError, RespDecoder};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::sleep,
};
use hio_sync::AbortSource;

use crate::support::{
  block_on,
  command::encode_str,
  snapshot::{MockAuthPlane, USER, auth_default_nopass, auth_with_limit, server_shared},
};

/// Grace period that keeps a session active between two commands.
const ACTIVE_GRACE: Duration = Duration::from_secs(5);

/// One running loopback listener.
struct ServerHandle {
  addr: SocketAddr,
  stat: CoreStat,
  stop: Shutdown,
}

fn active_cfg() -> CoreCfg {
  CoreCfg {
    idle_park_delay: ACTIVE_GRACE,
    ..CoreCfg::default()
  }
}

fn idle_cfg() -> CoreCfg {
  CoreCfg {
    idle_park_delay: Duration::ZERO,
    idle_sweep: Duration::from_millis(10),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  }
}

fn spawn_server(auth: Rc<MockAuthPlane>, cfg: CoreCfg) -> io::Result<ServerHandle> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let server = server_shared(auth);
  let hook = server.hook();
  let core =
    CoreServer::build(listener, server, hook, cfg, stop.clone()).map_err(io::Error::other)?;
  let stat = core.stat();
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok(ServerHandle { addr, stat, stop })
}

async fn reply(io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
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
    let (res, chunk) = io.read(vec![0_u8; 4096]).await;
    let cnt = res.map_err(io::Error::from)?;
    if cnt == 0 {
      return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

async fn call(io: &mut TcpStream, buf: &mut Vec<u8>, arg_li: &[&str]) -> io::Result<Vec<u8>> {
  let raw = encode_str(arg_li);
  io.write_all(raw).await.0.map_err(io::Error::from)?;
  io.flush().await.map_err(io::Error::from)?;
  reply(io, buf).await
}

async fn call_chunked(
  io: &mut TcpStream,
  buf: &mut Vec<u8>,
  arg_li: &[&str],
  chunk_byte: usize,
) -> io::Result<Vec<u8>> {
  let raw = encode_str(arg_li);
  for part in raw.chunks(chunk_byte) {
    io.write_all(part.to_vec())
      .await
      .0
      .map_err(io::Error::from)?;
    io.flush().await.map_err(io::Error::from)?;
  }
  reply(io, buf).await
}

async fn wait_idle(stat: &CoreStat) {
  for _ in 0..400 {
    if stat.idle() == 1 {
      return;
    }
    sleep(Duration::from_millis(5)).await;
  }
  panic!("connection did not park");
}

async fn wait_drained(stat: &CoreStat) {
  for _ in 0..400 {
    if stat.active() == 0 && stat.idle() == 0 {
      return;
    }
    sleep(Duration::from_millis(5)).await;
  }
  panic!("connection did not drain");
}

#[hio::test]
async fn hello_and_multi_org_auth_reach_the_wire() {
  let auth = Rc::new(auth_with_limit(&[], 0));
  let server = spawn_server(Rc::clone(&auth), active_cfg()).expect("server");
  let mut io = TcpStream::connect(current_net_core(), server.addr)
    .await
    .expect("dial");
  let mut buf = Vec::new();
  let out = call(&mut io, &mut buf, &["HELLO", "3"])
    .await
    .expect("hello");
  assert_eq!(out, b"-NOAUTH Authentication required.\r\n");
  let out = call(&mut io, &mut buf, &["AUTH", "alice@acme", "secret"])
    .await
    .expect("auth");
  assert_eq!(out, b"+OK\r\n");
  let out = call(&mut io, &mut buf, &["HELLO", "3"])
    .await
    .expect("hello");
  assert!(out.starts_with(b"%"));
  let out = call(&mut io, &mut buf, &["SELECT", "300"])
    .await
    .expect("select");
  assert_eq!(out, b"+OK\r\n");
  let out = call(&mut io, &mut buf, &["PING"]).await.expect("ping");
  assert_eq!(out, b"+PONG\r\n");
  let out = call(&mut io, &mut buf, &["QUIT"]).await.expect("quit");
  assert_eq!(out, b"+OK\r\n");
  wait_drained(&server.stat).await;
  server.stop.trigger();
}

#[hio::test]
async fn shutdown_drain_releases_the_connection_slot() {
  let auth = Rc::new(auth_with_limit(&[], 1));
  let server = spawn_server(Rc::clone(&auth), idle_cfg()).expect("server");
  let mut io = TcpStream::connect(current_net_core(), server.addr)
    .await
    .expect("dial");
  let mut buf = Vec::new();
  let out = call(&mut io, &mut buf, &["AUTH", "alice@acme", "secret"])
    .await
    .expect("auth");
  assert_eq!(out, b"+OK\r\n");
  let out = call(&mut io, &mut buf, &["PING"]).await.expect("ping");
  assert_eq!(out, b"+PONG\r\n");
  wait_idle(&server.stat).await;

  let source = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: USER,
    database_name: "0",
    org_hint: Some("acme"),
    sni_host: None,
    is_tls: false,
    default_org: None,
  };
  let lookup = block_on(EngineAuthSpi::resolve_auth(
    auth.as_ref(),
    &req,
    TimeoutBudget::empty(),
    &source.token(),
  ))
  .expect("lookup");
  assert!(
    block_on(EngineAuthSpi::acquire_conn_lease(
      auth.as_ref(),
      &lookup,
      TimeoutBudget::empty(),
      &source.token(),
    ))
    .is_err(),
    "the parked session still holds its slot"
  );

  server.stop.trigger();
  wait_drained(&server.stat).await;
  let mut lease = None;
  for _ in 0..100 {
    if let Ok(acquired) = block_on(EngineAuthSpi::acquire_conn_lease(
      auth.as_ref(),
      &lookup,
      TimeoutBudget::empty(),
      &source.token(),
    )) {
      lease = Some(acquired);
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  let lease = lease.expect("the shutdown drain must release the slot");
  block_on(EngineAuthSpi::release_conn_lease(auth.as_ref(), lease)).expect("release slot");
}

#[hio::test]
async fn passwordless_default_user_is_installed_implicitly() {
  let auth = Rc::new(auth_default_nopass());
  let server = spawn_server(Rc::clone(&auth), active_cfg()).expect("server");
  let mut io = TcpStream::connect(current_net_core(), server.addr)
    .await
    .expect("dial");
  let mut buf = Vec::new();
  let out = call(&mut io, &mut buf, &["PING"]).await.expect("ping");
  assert_eq!(out, b"+PONG\r\n");
  let out = call(&mut io, &mut buf, &["ACL", "WHOAMI"])
    .await
    .expect("whoami");
  assert_eq!(out, b"$7\r\ndefault\r\n");
  let out = call(&mut io, &mut buf, &["QUIT"]).await.expect("quit");
  assert_eq!(out, b"+OK\r\n");
  wait_drained(&server.stat).await;
  server.stop.trigger();
}

#[hio::test]
async fn fragmented_large_command_is_reassembled() {
  let auth = Rc::new(auth_with_limit(&[], 0));
  let server = spawn_server(Rc::clone(&auth), active_cfg()).expect("server");
  let mut io = TcpStream::connect(current_net_core(), server.addr)
    .await
    .expect("dial");
  let mut buf = Vec::new();
  let out = call(&mut io, &mut buf, &["AUTH", "alice@acme", "secret"])
    .await
    .expect("auth");
  assert_eq!(out, b"+OK\r\n");
  let message = "x".repeat(20_000);
  let out = call_chunked(&mut io, &mut buf, &["PING", message.as_str()], 512)
    .await
    .expect("fragmented ping");
  let expected = format!("${}\r\n{}\r\n", message.len(), message);
  assert_eq!(out, expected.as_bytes());
  let out = call(&mut io, &mut buf, &["QUIT"]).await.expect("quit");
  assert_eq!(out, b"+OK\r\n");
  wait_drained(&server.stat).await;
  server.stop.trigger();
}

/// Grace period short enough that an idle read is cancelled by the park timer.
fn timeout_cfg() -> CoreCfg {
  CoreCfg {
    idle_park_delay: Duration::from_millis(20),
    idle_sweep: Duration::from_millis(10),
    deep_idle: Duration::from_secs(30),
    idle_batch: 16,
    shutdown_grace: Duration::ZERO,
  }
}

#[hio::test]
async fn pubsub_wake_keeps_the_subscribed_connection_open() {
  let auth = Rc::new(auth_with_limit(&[], 0));
  let server = spawn_server(Rc::clone(&auth), active_cfg()).expect("server");
  let mut sub = TcpStream::connect(current_net_core(), server.addr)
    .await
    .expect("dial");
  let mut publisher = TcpStream::connect(current_net_core(), server.addr)
    .await
    .expect("dial");
  let mut sub_buf = Vec::new();
  let mut pub_buf = Vec::new();
  let out = call(&mut sub, &mut sub_buf, &["AUTH", "alice@acme", "secret"])
    .await
    .expect("sub auth");
  assert_eq!(out, b"+OK\r\n");
  let out = call(
    &mut publisher,
    &mut pub_buf,
    &["AUTH", "alice@acme", "secret"],
  )
  .await
  .expect("publisher auth");
  assert_eq!(out, b"+OK\r\n");
  let out = call(&mut sub, &mut sub_buf, &["SUBSCRIBE", "news"])
    .await
    .expect("subscribe");
  assert!(out.starts_with(b"*3\r\n$9\r\nsubscribe"));
  let out = call(&mut publisher, &mut pub_buf, &["PUBLISH", "news", "hi"])
    .await
    .expect("publish");
  assert_eq!(out, b":1\r\n");
  // The publish wake cancels the parked read; the push must still reach the
  // client and the connection must keep serving the next command.
  sleep(Duration::from_millis(50)).await;
  let push = reply(&mut sub, &mut sub_buf).await.expect("push frame");
  assert!(String::from_utf8_lossy(&push).contains("message"));
  let pong = call(&mut sub, &mut sub_buf, &["PING"])
    .await
    .expect("ping after wake");
  assert_eq!(pong, b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");
  let again = call(&mut sub, &mut sub_buf, &["PING"])
    .await
    .expect("second ping");
  assert_eq!(again, b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");
  server.stop.trigger();
}

#[hio::test]
async fn timeout_cancelled_read_resumes_after_idle_park() {
  let auth = Rc::new(auth_with_limit(&[], 0));
  let server = spawn_server(Rc::clone(&auth), timeout_cfg()).expect("server");
  let mut io = TcpStream::connect(current_net_core(), server.addr)
    .await
    .expect("dial");
  let mut buf = Vec::new();
  let out = call(&mut io, &mut buf, &["AUTH", "alice@acme", "secret"])
    .await
    .expect("auth");
  assert_eq!(out, b"+OK\r\n");
  let out = call(&mut io, &mut buf, &["PING"]).await.expect("ping");
  assert_eq!(out, b"+PONG\r\n");
  wait_idle(&server.stat).await;
  let out = call(&mut io, &mut buf, &["PING"])
    .await
    .expect("ping after park");
  assert_eq!(out, b"+PONG\r\n");
  let out = call(&mut io, &mut buf, &["QUIT"]).await.expect("quit");
  assert_eq!(out, b"+OK\r\n");
  wait_drained(&server.stat).await;
  server.stop.trigger();
}
