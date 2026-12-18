//! Pipelined read batching over the loopback transport.
//!
//! A single socket write carrying 64 `GET` frames must answer every frame with
//! the standalone-`GET` contract: string values in bulk, a missing key as nil,
//! and a wrong-typed key as `WRONGTYPE` while the frames after it keep their
//! own replies.

use core::{future::poll_fn, pin::pin, task::Poll};
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use hio::{current_net_core, spawn_local, sync::Notify, tcp::TcpStream};

use crate::support::{
  cluster::{attach, new_cluster, org_store},
  command::encode_str,
  peer::{recv_frame, send},
  snapshot::{MockAuthPlane, MockServer, auth_default_nopass, seeded_auth, server_shared},
};

/// Pipelined frames one batch absorbs before flushing, per [`SQUASH_FRAME_MAX`].
const PIPELINE_CNT: usize = 64;

struct ServerHandle {
  addr: SocketAddr,
  stop: Shutdown,
  wake: Rc<Notify>,
}

fn spawn_server(auth: Rc<MockAuthPlane>) -> io::Result<ServerHandle> {
  spawn_mock_server(server_shared(auth))
}

fn spawn_mock_server(server: MockServer) -> io::Result<ServerHandle> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let wake = server.gc_wake();
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok(ServerHandle { addr, stop, wake })
}

/// Consumes a stored wake permit and reports whether one was pending.
async fn consume_pending_wake(wake: &Notify) -> bool {
  let mut wait = pin!(wake.notified());
  poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx).is_ready())).await
}

#[hio::test]
async fn sixty_four_pipelined_gets_answer_in_one_batch_window() {
  let handle = spawn_server(Rc::new(auth_default_nopass())).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();

    // Seed one string, one hash and leave the third key missing.
    send(&mut io, &encode_str(&["SET", "pipe:k", "v"]))
      .await
      .expect("set");
    recv_frame(&mut io, &mut buf).await.expect("hset ack");
    send(&mut io, &encode_str(&["HSET", "pipe:h", "f", "1"]))
      .await
      .expect("hset");
    recv_frame(&mut io, &mut buf).await.expect("set ack");

    // One write carries every frame; the batch executes and flushes them
    // together through the read-batch fast path.
    let mut pipeline = Vec::new();
    for _ in 0..PIPELINE_CNT {
      pipeline.extend_from_slice(encode_str(&["GET", "pipe:k"]).as_slice());
    }
    pipeline.extend_from_slice(encode_str(&["GET", "pipe:missing"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["GET", "pipe:h"]).as_slice());
    pipeline.extend_from_slice(encode_str(&["GET", "pipe:k"]).as_slice());
    send(&mut io, &pipeline).await.expect("pipeline");

    for _ in 0..PIPELINE_CNT {
      let raw = recv_frame(&mut io, &mut buf).await.expect("reply");
      assert_eq!(raw, b"$1\r\nv\r\n", "string reply drifted: {:?}", raw);
    }
    let raw = recv_frame(&mut io, &mut buf).await.expect("reply");
    assert_eq!(raw, b"$-1\r\n", "missing key must read as nil: {:?}", raw);
    let raw = recv_frame(&mut io, &mut buf).await.expect("reply");
    assert!(
      raw.starts_with(b"-WRONGTYPE"),
      "wrong-typed GET must stay WRONGTYPE: {:?}",
      raw
    );
    let raw = recv_frame(&mut io, &mut buf).await.expect("reply");
    assert_eq!(
      raw, b"$1\r\nv\r\n",
      "frames after the error keep their reply"
    );
  }
  handle.stop.trigger();
}

/// A pipelined batch that reads an expired key must notify the GC wake.
#[hio::test]
async fn expired_batch_get_wakes_gc() {
  let cluster = new_cluster();
  let auth = seeded_auth(8, org_store(&cluster, "valkey"), "anydb", None, 1, 0);
  let server = attach(&cluster, Rc::new(auth), "valkey");
  let handle = spawn_mock_server(server).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();
    for command in [
      &["AUTH", "default@anydb", ""][..],
      &["SET", "wake:k", "v"][..],
      &["PEXPIRE", "wake:k", "100"][..],
    ] {
      send(&mut io, &encode_str(command))
        .await
        .expect("setup command");
      recv_frame(&mut io, &mut buf).await.expect("setup reply");
    }
    assert!(
      consume_pending_wake(handle.wake.as_ref()).await,
      "setup commands must leave a wake permit to clear"
    );
    cluster.advance_physical_ms(200);
    let mut pipeline = encode_str(&["GET", "wake:k"]);
    pipeline.extend_from_slice(&encode_str(&["GET", "wake:k"]));
    send(&mut io, &pipeline).await.expect("pipeline");
    for _ in 0..2 {
      let raw = recv_frame(&mut io, &mut buf).await.expect("reply");
      assert_eq!(raw, b"$-1\r\n", "expired key must read as nil: {:?}", raw);
    }
    assert!(
      consume_pending_wake(handle.wake.as_ref()).await,
      "the batch GET path must notify the shared GC wake"
    );
  }
  handle.stop.trigger();
}
