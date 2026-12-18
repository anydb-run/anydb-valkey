//! Fast-path pipeline GET on a fresh store still installs the expiry hook.

use core::{future::poll_fn, pin::pin, task::Poll};
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::MockTiKvClient;
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_server::{ValkeyBackend, ValkeyServer};
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
use hio::{current_net_core, spawn_local, sync::Notify, tcp::TcpStream};

use crate::support::{
  cluster::{attach, new_cluster},
  command::{default_session, encode_str, run_cmd, run_str, text},
  peer::{recv_frame, send},
  snapshot::{MockServer, ORG_ID, cluster_auth_nopass},
};

struct ServerHandle {
  addr: SocketAddr,
  stop: Shutdown,
  wake: Rc<Notify>,
}

fn spawn_server(server: MockServer) -> io::Result<ServerHandle> {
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
    match core.run().await {
      Ok(()) | Err(_) => {}
    }
  });
  Ok(ServerHandle { addr, stop, wake })
}

async fn consume_pending_wake(wake: &Notify) -> bool {
  let mut wait = pin!(wake.notified());
  poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx).is_ready())).await
}

fn shared_backend(
  cluster: &anydb_kv_mock::MockCluster,
  codec: KeyspaceCodec,
) -> Rc<ValkeyBackend<MockTiKvClient, anydb_kv_mock::MockCluster>> {
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace,
    STRING_CHUNK_BYTES,
    cluster.clone(),
  ))
}

#[hio::test]
async fn fast_path_get_after_restart_drains_hash_and_json_indexes() {
  let cluster = new_cluster();
  let auth = cluster_auth_nopass(&cluster, 1, 0);
  let server_a = attach(&cluster, Rc::clone(&auth), "valkey");
  let mut setup = default_session(&server_a, 1).await;
  let (out, _) = run_str(
    &server_a,
    &mut setup,
    &[
      "FT.CREATE",
      "hidx",
      "PREFIX",
      "1",
      "hdoc:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE hidx: {}", text(&out));
  let (out, _) = run_str(
    &server_a,
    &mut setup,
    &[
      "FT.CREATE",
      "jidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "jdoc:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE jidx: {}", text(&out));
  let (out, _) = run_str(
    &server_a,
    &mut setup,
    &["HSET", "hdoc:1", "title", "expirehash"],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(
    &server_a,
    &mut setup,
    &["JSON.SET", "jdoc:1", "$", r#"{"title":"expirejson"}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  for key in ["hdoc:1", "jdoc:1"] {
    let (out, _) = run_str(&server_a, &mut setup, &["PEXPIRE", key, "1000"]).await;
    assert_eq!(out, b":1\r\n");
  }

  cluster.advance_physical_ms(2_000);
  // A peer store with no cached binding models a restart or evicted store.
  let codec = cluster.codec("valkey").expect("keyspace");
  let backend = shared_backend(&cluster, codec);
  let server_b = ValkeyServer::with_backend(Rc::clone(&auth), Rc::clone(&backend));
  let drain_server = ValkeyServer::with_backend(auth, backend);
  let handle = spawn_server(server_b).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();
    send(&mut io, &encode_str(&["AUTH", "default@acme", ""]))
      .await
      .expect("auth");
    let auth_reply = recv_frame(&mut io, &mut buf).await.expect("auth reply");
    assert_eq!(auth_reply, b"+OK\r\n");
    let mut pipeline = encode_str(&["GET", "hdoc:1"]);
    pipeline.extend_from_slice(&encode_str(&["GET", "jdoc:1"]));
    send(&mut io, &pipeline).await.expect("pipeline");
    for _ in 0..2 {
      let raw = recv_frame(&mut io, &mut buf).await.expect("reply");
      assert_eq!(raw, b"$-1\r\n", "expired key must read as nil: {:?}", raw);
    }
    assert!(
      consume_pending_wake(handle.wake.as_ref()).await,
      "the fast-path GET must notify the GC wake"
    );
  }
  handle.stop.trigger();

  let drained = drain_server
    .drain_store_gc(OrgId::new(ORG_ID), DatabaseId::new(0), 16)
    .await;
  assert!(drained, "the fast-path deferred expiry drain failed");

  let (out, _) = run_cmd(
    &server_a,
    &mut setup,
    &[b"FT.SEARCH", b"hidx", b"expirehash"],
  )
  .await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "the fast-path expiry must remove the hash index document, got {}",
    text(&out)
  );
  let (out, _) = run_cmd(
    &server_a,
    &mut setup,
    &[b"FT.SEARCH", b"jidx", b"expirejson"],
  )
  .await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "the fast-path expiry must remove the JSON index document, got {}",
    text(&out)
  );
}
