//! `REPLICAOF`, `SLAVEOF`, `ROLE` and `INFO replication` org isolation.

use core::{
  future::{pending, poll_fn},
  pin::pin,
  task::Poll,
};
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_valkey_proto::{Error as RespError, RespDecoder, RespVersion};
use anydb_valkey_repl::{RdbVersion, encode_snapshot};
use anydb_valkey_server::ValkeySession;
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  sync::Notify,
  tcp::{TcpListener, TcpStream},
  time::sleep,
};

use crate::support::{
  cluster::{attach, new_cluster},
  command::{run_sync_text, run_text},
  snapshot::{auth, auth_two_org, server, server_from},
};

fn session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 71, [9; 16], 0)
}

/// Binds one loopback upstream that holds the accepted socket until the test
/// runtime stops, so `REPLICAOF` observes a real established connection.
fn upstream_start() -> io::Result<SocketAddr> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  spawn_local(async move {
    let Ok((mut stream, _)) = listener.accept().await else {
      return;
    };
    let mut buf = vec![0_u8; 256];
    loop {
      let (result, returned) = stream.read(buf).await;
      buf = returned;
      if !matches!(result, Ok(cnt) if cnt > 0) {
        return;
      }
    }
  });
  Ok(addr)
}

#[test]
fn replication_commands_obey_the_authentication_gate() {
  let server = server();
  let mut session = session();
  let (out, _) = run_sync_text(&server, &mut session, &["ROLE"]);
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  session.auth_required = true;
  let (out, _) = run_sync_text(&server, &mut session, &["REPLICAOF", "127.0.0.1", "1"]);
  assert!(out.starts_with("-NOAUTH"));
  let (out, _) = run_sync_text(&server, &mut session, &["ROLE"]);
  assert!(out.starts_with("-NOAUTH"));
}

#[hio::test]
async fn wait_and_waitaof_use_the_shared_outbound_plane() -> io::Result<()> {
  let server = server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run_text(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  // A zero replica count is already satisfied and never parks.
  let (out, _) = run_text(&server, &mut session, &["WAIT", "0", "0"]).await;
  assert_eq!(out, ":0\r\n");
  let (out, _) = run_text(&server, &mut session, &["WAITAOF", "0", "0", "0"]).await;
  assert_eq!(out, "*2\r\n:1\r\n:0\r\n");
  // A missing replica makes the caller wait for the full timeout, then report
  // the real acknowledged count instead of pretending success.
  let (out, _) = run_text(&server, &mut session, &["WAIT", "1", "5"]).await;
  assert_eq!(out, ":0\r\n");
  Ok(())
}

#[hio::test]
async fn role_reports_master_then_slave_for_the_same_org() -> io::Result<()> {
  let server = server_from(auth(&[]));
  let mut session = session();
  let addr = upstream_start()?;
  let port = addr.port().to_string();
  assert_eq!(
    run_text(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut session, &["ROLE"]).await;
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  let (out, _) = run_text(&server, &mut session, &["REPLICAOF", "127.0.0.1", &port]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_text(&server, &mut session, &["ROLE"]).await;
  assert!(out.starts_with("*5\r\n$5\r\nslave\r\n"));
  assert!(out.contains("$9\r\n127.0.0.1\r\n"));
  assert!(out.contains(&format!(":{port}\r\n")));
  assert!(out.contains("connect"));

  let (out, _) = run_text(&server, &mut session, &["HELLO", "2"]).await;
  assert!(out.contains("slave"));

  let (out, _) = run_text(&server, &mut session, &["INFO", "replication"]).await;
  assert!(out.contains("role:slave"));
  assert!(out.contains("master_host:127.0.0.1"));
  assert!(out.contains(&format!("master_port:{port}")));
  assert!(out.contains("master_link_status:down"));
  assert!(out.contains("slave_repl_offset:0"));

  let (out, _) = run_text(&server, &mut session, &["SLAVEOF", "NO", "ONE"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_text(&server, &mut session, &["ROLE"]).await;
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");
  let (out, _) = run_text(&server, &mut session, &["INFO"]).await;
  assert!(out.contains("role:master"));
  Ok(())
}

#[hio::test]
async fn info_replication_reports_ascii_zero_id_before_full_resync() -> io::Result<()> {
  let server = server_from(auth(&[]));
  let mut session = session();
  let addr = upstream_start()?;
  let port = addr.port().to_string();
  assert_eq!(
    run_text(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server, &mut session, &["REPLICAOF", "127.0.0.1", &port])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut session, &["INFO", "replication"]).await;
  assert!(
    out.contains("master_replid:0000000000000000000000000000000000000000\r\n"),
    "unexpected identifier field: {out:?}"
  );
  assert!(!out.contains('\0'), "identifier must not carry NUL bytes");
  Ok(())
}

#[test]
fn role_rejects_trailing_arguments() {
  let server = server();
  let mut session = session();
  let (out, _) = run_sync_text(&server, &mut session, &["ROLE", "extra"]);
  assert!(out.starts_with("-ERR"), "expected arity error, got {out}");
}

#[hio::test]
async fn replication_state_is_isolated_per_org() -> io::Result<()> {
  let server = server_from(auth_two_org());
  let mut alice = session();
  let mut bob = session();
  let alice_addr = upstream_start()?;
  let bob_addr = upstream_start()?;
  let alice_port = alice_addr.port().to_string();
  let bob_port = bob_addr.port().to_string();
  assert_eq!(
    run_text(&server, &mut alice, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server, &mut bob, &["AUTH", "bob@globex", "secret"])
      .await
      .0,
    "+OK\r\n"
  );

  assert_eq!(
    run_text(
      &server,
      &mut alice,
      &["REPLICAOF", "127.0.0.1", &alice_port]
    )
    .await
    .0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut bob, &["ROLE"]).await;
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");

  assert_eq!(
    run_text(&server, &mut bob, &["REPLICAOF", "127.0.0.1", &bob_port])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut alice, &["ROLE"]).await;
  assert!(out.contains(&alice_port));
  assert!(!out.contains(&bob_port));
  let (out, _) = run_text(&server, &mut bob, &["ROLE"]).await;
  assert!(out.contains(&bob_port));
  assert!(!out.contains(&alice_port));

  // Clearing one org never clears the other link.
  assert_eq!(
    run_text(&server, &mut alice, &["REPLICAOF", "NO", "ONE"])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut bob, &["INFO", "replication"]).await;
  assert!(out.contains("role:slave"));
  assert!(out.contains("master_host:127.0.0.1"));
  assert!(out.contains(&format!("master_port:{bob_port}")));
  Ok(())
}

#[test]
fn admin_and_dangerous_acl_cover_the_replication_surface() {
  let server = server_from(auth(&["-@dangerous", "-@admin"]));
  let mut session = session();
  assert_eq!(
    run_sync_text(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  let (out, _) = run_sync_text(&server, &mut session, &["REPLICAOF", "127.0.0.1", "1"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run_sync_text(&server, &mut session, &["SLAVEOF", "127.0.0.1", "1"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run_sync_text(&server, &mut session, &["ROLE"]);
  assert!(out.starts_with("-NOPERM"));
  let (out, _) = run_sync_text(&server, &mut session, &["INFO", "replication"]);
  assert!(out.starts_with("-NOPERM"));
}

#[test]
fn malformed_replicaof_arguments_are_rejected() {
  let server = server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run_sync_text(&server, &mut session, &["AUTH", "alice@acme", "secret"]).0,
    "+OK\r\n"
  );
  for arg_li in [
    vec!["REPLICAOF"],
    vec!["REPLICAOF", "10.0.0.1"],
    vec!["REPLICAOF", "10.0.0.1", "0"],
    vec!["REPLICAOF", "", "6380"],
    vec!["REPLICAOF", "bad host", "6380"],
    vec!["REPLICAOF", "10.0.0.1", "not-a-port"],
  ] {
    let (out, _) = run_sync_text(&server, &mut session, &arg_li);
    assert!(out.starts_with("-ERR"), "{arg_li:?} must fail, got {out}");
  }
}

#[hio::test]
async fn unreachable_upstream_is_reported_before_acknowledgement() -> io::Result<()> {
  let server = server_from(auth(&[]));
  let mut session = session();
  assert_eq!(
    run_text(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut session, &["REPLICAOF", "127.0.0.1", "1"]).await;
  assert!(
    out.starts_with("-ERR replica link could not be established"),
    "unexpected reply: {out:?}"
  );
  let (out, _) = run_text(&server, &mut session, &["ROLE"]).await;
  assert_eq!(out, "*3\r\n$6\r\nmaster\r\n:0\r\n*0\r\n");
  Ok(())
}

/// Consumes a stored GC wake permit and reports whether one was pending.
async fn consume_pending_wake(wake: &Notify) -> bool {
  let mut wait = pin!(wake.notified());
  poll_fn(|cx| Poll::Ready(wait.as_mut().poll(cx).is_ready())).await
}

/// Encodes one RESP2 command array.
fn resp_command(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", arg_li.len()).into_bytes();
  for arg in arg_li {
    out.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

/// Reads one complete RESP frame from a fake primary connection.
async fn primary_read_frame(stream: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    let (decoded, pos) = {
      let mut decoder = RespDecoder::new(buf);
      (decoder.next_frame(), decoder.position())
    };
    match decoded {
      Ok(Some(_)) => {
        let raw = buf[..pos].to_vec();
        buf.drain(..pos);
        return Ok(raw);
      }
      Ok(None) | Err(RespError::Incomplete) => {
        let (result, chunk) = stream.read(vec![0_u8; 4096]).await;
        let cnt = result.map_err(io::Error::from)?;
        if cnt == 0 {
          return Err(io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..cnt]);
      }
      Err(err) => {
        return Err(io::Error::new(io::ErrorKind::InvalidData, err.to_string()));
      }
    }
  }
}

/// Writes one raw RESP payload to a fake primary connection.
async fn primary_send(stream: &mut TcpStream, raw: &[u8]) -> io::Result<()> {
  stream
    .write_all(raw.to_vec())
    .await
    .0
    .map_err(io::Error::from)?;
  stream.flush().await.map_err(io::Error::from)
}

/// Starts a fake primary that completes the handshake, streams one snapshot key
/// and then waits for `gate` before sending a propagated `DEL`.
fn gc_primary_start(gate: Rc<Notify>) -> io::Result<SocketAddr> {
  let rdb = encode_snapshot(&[], RdbVersion::V11, 0, 0).map_err(io::Error::other)?;
  let repl_id = [b'a'; 40];
  let mut payload = Vec::new();
  payload.extend_from_slice(
    format!("+FULLRESYNC {} 0\r\n", String::from_utf8_lossy(&repl_id)).as_bytes(),
  );
  payload.extend_from_slice(format!("$EOF:{}\r\n", String::from_utf8_lossy(&repl_id)).as_bytes());
  payload.extend_from_slice(&rdb);
  payload.extend_from_slice(&repl_id);
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  spawn_local(async move {
    let Ok((mut stream, _)) = listener.accept().await else {
      return;
    };
    let mut buf = Vec::new();
    let mut replconf_cnt = 0_u8;
    loop {
      let Ok(frame) = primary_read_frame(&mut stream, &mut buf).await else {
        return;
      };
      if frame.windows(4).any(|window| window == b"PING") {
        if primary_send(&mut stream, b"+PONG\r\n").await.is_err() {
          return;
        }
      } else if frame.windows(8).any(|window| window == b"REPLCONF") && replconf_cnt < 3 {
        replconf_cnt += 1;
        if primary_send(&mut stream, b"+OK\r\n").await.is_err() {
          return;
        }
      } else if frame.windows(5).any(|window| window == b"PSYNC") {
        break;
      }
    }
    if primary_send(&mut stream, &payload).await.is_err() {
      return;
    }
    gate.notified().await;
    let del = resp_command(&[b"DEL", b"gc:repl"]);
    if primary_send(&mut stream, &del).await.is_err() {
      return;
    }
    pending::<()>().await;
  });
  Ok(addr)
}

#[hio::test]
async fn replica_apply_wakes_idle_gc_drain() -> io::Result<()> {
  let cluster = new_cluster();
  let server = attach(&cluster, Rc::new(auth(&[])), "valkey");
  let mut session = session();
  assert_eq!(
    run_text(&server, &mut session, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    "+OK\r\n"
  );
  let big = "v".repeat(70_000);
  assert_eq!(
    run_text(&server, &mut session, &["SET", "gc:repl", &big])
      .await
      .0,
    "+OK\r\n"
  );
  let gate = Rc::new(Notify::new());
  let addr = gc_primary_start(Rc::clone(&gate))?;
  let port = addr.port().to_string();
  let (out, _) = run_text(&server, &mut session, &["REPLICAOF", "127.0.0.1", &port]).await;
  assert_eq!(out, "+OK\r\n");
  let mut linked = false;
  for _ in 0..200 {
    let (out, _) = run_text(&server, &mut session, &["ROLE"]).await;
    if out.contains("connected") {
      linked = true;
      break;
    }
    sleep(Duration::from_millis(5)).await;
  }
  assert!(linked, "replica link never reached the stream state");
  let wake = server.gc_wake();
  assert!(
    consume_pending_wake(wake.as_ref()).await,
    "setup commands must leave a wake permit to clear"
  );
  gate.notify_one();
  let started = Instant::now();
  while !consume_pending_wake(wake.as_ref()).await {
    assert!(
      started.elapsed() < Duration::from_secs(2),
      "replica write did not wake the idle GC drain"
    );
    sleep(Duration::from_millis(5)).await;
  }
  let (failed, next_ready_in) = server.drain_all_gc_ready(16).await;
  assert_eq!(failed, 0);
  assert!(
    next_ready_in.is_some(),
    "the replicated DEL must enqueue a GC task visible to the drain"
  );
  Ok(())
}
