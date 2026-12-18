//! Mixed pipeline gating over the loopback transport.
//!
//! One socket write may carry `GET` frames followed by write frames. The read
//! batcher must stop absorbing at the first non-`GET` frame and the executor
//! must re-check the frame shape, so every write keeps its own semantics and
//! reply, and an ACL denial inside the run answers exactly once without
//! replaying the denied frame a second time.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use hio::{current_net_core, spawn_local, tcp::TcpStream, time::timeout};

use crate::support::{
  command::encode_str,
  peer::{recv_frame, send},
  snapshot::{MockAuthPlane, auth_default_nopass, server_shared},
};

/// Reply deadline of one frame read, so a broken reply stream fails the test
/// instead of parking it forever.
const REPLY_WAIT: Duration = Duration::from_secs(10);

struct ServerHandle {
  addr: SocketAddr,
  stop: Shutdown,
}

fn spawn_server(auth: Rc<MockAuthPlane>) -> io::Result<ServerHandle> {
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
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok(ServerHandle { addr, stop })
}

/// Reads one RESP frame under the reply deadline.
///
/// # Panics
///
/// Panics when the reply fails or the deadline expires, which is how a broken
/// or truncated reply stream must surface.
async fn read_reply(io: &mut TcpStream, buf: &mut Vec<u8>) -> Vec<u8> {
  match timeout(REPLY_WAIT, recv_frame(io, buf)).await {
    Ok(Ok(raw)) => raw,
    Ok(Err(err)) => panic!("reply read failed: {err}"),
    Err(_) => panic!("reply deadline exceeded; the batch broke the reply stream"),
  }
}

#[hio::test]
async fn mixed_pipeline_executes_each_write_frame_after_the_read_run() {
  let handle = spawn_server(Rc::new(auth_default_nopass())).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed the read key, the delete victim and one list element so the
    // blocking pop answers at once instead of parking.
    send(&mut io, &encode_str(&["SET", "mix:k", "vk"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;
    send(&mut io, &encode_str(&["SET", "mix:gone", "old"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;
    send(&mut io, &encode_str(&["RPUSH", "mix:l", "a"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;

    // One write carries a leading `GET`, then a `SET`, a `DEL` and a `BLPOP`.
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_str(&["GET", "mix:k"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["SET", "mix:k2", "v"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["DEL", "mix:gone"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["BLPOP", "mix:l", "1"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"$2\r\nvk\r\n", "read run reply drifted: {:?}", raw);
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+OK\r\n",
      "the terminating SET must execute and answer as a SET: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b":1\r\n", "DEL must delete its key: {:?}", raw);
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"*2\r\n$5\r\nmix:l\r\n$1\r\na\r\n",
      "BLPOP must answer its own array: {:?}",
      raw
    );

    // The write of the same write batch took effect.
    send(&mut io, &encode_str(&["GET", "mix:k2"]))
      .await
      .expect("verify");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"$1\r\nv\r\n", "SET inside the pipeline must persist");

    // The reply stream stays aligned: no batch answer leaked into later frames.
    send(&mut io, &encode_str(&["PING"])).await.expect("ping");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"+PONG\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );
  }
  handle.stop.trigger();
}

#[hio::test]
async fn acl_denial_inside_a_read_run_answers_once_and_logs_once() {
  let handle = spawn_server(Rc::new(auth_default_nopass())).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed two readable keys and one key the limited user cannot touch.
    for (key, val) in [
      ("mix:open:1", "v1"),
      ("mix:open:2", "v2"),
      ("mix:secret", "s"),
    ] {
      send(&mut io, &encode_str(&["SET", key, val]))
        .await
        .expect("seed");
      read_reply(&mut io, &mut buf).await;
    }

    // A user that may run GET on `mix:open:*` only.
    send(
      &mut io,
      &encode_str(&[
        "ACL",
        "SETUSER",
        "batcher",
        "on",
        ">pw",
        "~mix:open:*",
        "+get",
      ]),
    )
    .await
    .expect("setuser");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"+OK\r\n", "setuser failed: {:?}", raw);
    send(&mut io, &encode_str(&["AUTH", "batcher", "pw"]))
      .await
      .expect("auth");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"+OK\r\n", "auth failed: {:?}", raw);

    // One write: allowed prefix, mid-run denial, allowed follower.
    let mut pipeline = Vec::new();
    pipeline.extend_from_slice(encode_str(&["GET", "mix:open:1"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["GET", "mix:secret"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["GET", "mix:open:2"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv1\r\n",
      "allowed prefix reply drifted: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert!(
      raw.starts_with(b"-NOPERM"),
      "the denied frame must answer NOPERM: {:?}",
      raw
    );
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv2\r\n",
      "the frame after the denial must answer its own GET exactly once: {:?}",
      raw
    );

    // The reply stream carries exactly one reply per frame: one more GET must
    // surface the next frame, not a replayed denial.
    send(&mut io, &encode_str(&["GET", "mix:open:1"]))
      .await
      .expect("alignment");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(
      raw, b"$2\r\nv1\r\n",
      "reply stream must stay aligned: {:?}",
      raw
    );

    // Exactly one ACL LOG row: the batch path denied once, the replay path
    // added nothing.
    let mut admin = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut admin_buf = Vec::new();
    send(&mut admin, &encode_str(&["ACL", "LOG"]))
      .await
      .expect("acl log");
    let raw = read_reply(&mut admin, &mut admin_buf).await;
    assert_eq!(raw[0], b'*', "ACL LOG must answer an array: {:?}", raw);
    assert_eq!(raw[1], b'1', "the run must log the denial once: {:?}", raw);
    let text = String::from_utf8_lossy(&raw).into_owned();
    assert!(text.contains("batcher"), "log must name the user: {text}");
    assert!(text.contains("mix:secret"), "log must name the key: {text}");
  }
  handle.stop.trigger();
}

#[hio::test]
async fn a_run_denied_at_its_leading_frame_answers_every_frame() {
  let handle = spawn_server(Rc::new(auth_default_nopass())).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    send(&mut io, &encode_str(&["SET", "mix:open:1", "v1"]))
      .await
      .expect("seed");
    read_reply(&mut io, &mut buf).await;
    // A user with no `+get` at all denies the leading frame of every run.
    send(
      &mut io,
      &encode_str(&[
        "ACL",
        "SETUSER",
        "blocked",
        "on",
        ">pw",
        "~mix:open:*",
        "+set",
      ]),
    )
    .await
    .expect("setuser");
    read_reply(&mut io, &mut buf).await;
    send(&mut io, &encode_str(&["AUTH", "blocked", "pw"]))
      .await
      .expect("auth");
    read_reply(&mut io, &mut buf).await;

    // One write carries three `GET` frames; every frame must answer exactly
    // once instead of the run rolling back and dropping its leading frame.
    let mut pipeline = Vec::new();
    for _ in 0..3 {
      pipeline.extend_from_slice(encode_str(&["GET", "mix:open:1"]).as_slice());
    }
    send(&mut io, &pipeline).await.expect("pipeline");
    for idx in 0..3 {
      let raw = read_reply(&mut io, &mut buf).await;
      assert!(
        raw.starts_with(b"-NOPERM"),
        "frame {idx} must answer NOPERM: {:?}",
        raw
      );
    }

    // The reply stream stays aligned and the key was never touched.
    send(&mut io, &encode_str(&["SET", "mix:open:1", "v2"]))
      .await
      .expect("alignment");
    let raw = read_reply(&mut io, &mut buf).await;
    assert_eq!(raw, b"+OK\r\n", "reply stream must stay aligned: {:?}", raw);

    let mut admin = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut admin_buf = Vec::new();
    send(&mut admin, &encode_str(&["ACL", "LOG"]))
      .await
      .expect("acl log");
    let raw = read_reply(&mut admin, &mut admin_buf).await;
    // The three denials share one context, so the log merges them into a
    // single row whose `count` field carries all three hits.
    assert_eq!(
      raw[1], b'1',
      "same-context denials merge into one row: {:?}",
      raw
    );
    let text = String::from_utf8_lossy(&raw).into_owned();
    assert!(
      text.contains("count\r\n:3\r\n"),
      "the row must count all three denials: {text}"
    );
  }
  handle.stop.trigger();
}
