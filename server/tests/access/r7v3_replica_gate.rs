//! `READONLY`/`READWRITE`, replica write gate and transaction replay checks.

use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{ValkeyIdle, ValkeySession};
use hio::{buf::AsyncReadRent, current_net_core, spawn_local, tcp::TcpListener};

use crate::support::{
  command::{run_sync_text, run_text},
  snapshot::{MockServer, auth, server_from},
};

const READONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0)
}

async fn login(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = session(client_id);
  let (out, _) = run_text(server, &mut session, &["AUTH", "alice@acme", "secret"]).await;
  assert_eq!(out, "+OK\r\n");
  session
}

fn upstream_start() -> io::Result<SocketAddr> {
  let listener = TcpListener::bind(current_net_core(), (Ipv4Addr::LOCALHOST, 0))?;
  let addr = listener.local_addr()?;
  spawn_local(async move {
    let Ok((mut stream, _)) = listener.accept().await else {
      return;
    };
    let mut buf = vec![0_u8; 64];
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

async fn seed_replica_read_fixture(server: &MockServer, session: &mut ValkeySession) {
  for arg_li in [
    ["SET", "k", "v"].as_slice(),
    ["JSON.SET", "j", "$", r#"{"a":1}"#].as_slice(),
    ["BITFIELD", "bf", "SET", "u8", "0", "3"].as_slice(),
    ["XADD", "s", "*", "f", "v"].as_slice(),
    [
      "FT.CREATE",
      "idx",
      "PREFIX",
      "1",
      "doc:",
      "SCHEMA",
      "title",
      "TEXT",
    ]
    .as_slice(),
    ["HSET", "doc:1", "title", "hello"].as_slice(),
  ] {
    let (out, _) = run_text(server, session, arg_li).await;
    assert!(!out.starts_with('-'), "{arg_li:?} failed: {out}");
  }
}

#[test]
fn readonly_and_readwrite_return_ok_and_reset_session_state() {
  let server = server_from(auth(&[]));
  let mut session = session(1);
  let (out, _) = run_sync_text(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_sync_text(&server, &mut session, &["MULTI"]);
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_sync_text(&server, &mut session, &["READONLY", "extra"]);
  assert!(
    out.starts_with("-ERR") && out.contains("wrong number of arguments"),
    "queued READONLY arity must fail, got {out}"
  );
  let (out, _) = run_sync_text(&server, &mut session, &["EXEC"]);
  assert!(out.starts_with("-EXECABORT"), "got {out}");
  for arg_li in [
    ["READONLY", "extra"].as_slice(),
    ["READWRITE", "extra"].as_slice(),
  ] {
    let (out, _) = run_sync_text(&server, &mut session, arg_li);
    assert!(
      out.starts_with("-ERR") && out.contains("wrong number of arguments"),
      "{arg_li:?} must report arity, got {out}"
    );
  }
  assert_eq!(
    run_sync_text(&server, &mut session, &["READONLY"]).0,
    "+OK\r\n"
  );
  assert!(session.read_only);
  assert_eq!(
    run_sync_text(&server, &mut session, &["READWRITE"]).0,
    "+OK\r\n"
  );
  assert!(!session.read_only);
  assert_eq!(
    run_sync_text(&server, &mut session, &["READONLY"]).0,
    "+OK\r\n"
  );
  assert!(session.read_only);
  let policy = Rc::new(session.policy.clone());
  let idle = ValkeyIdle::new(session, policy, None);
  let mut session = idle.rebuild_session().expect("rebuild idle session");
  assert!(session.read_only, "idle overlay must keep READONLY");
  assert_eq!(
    run_sync_text(&server, &mut session, &["RESET"]).0,
    "+RESET\r\n"
  );
  assert!(!session.read_only, "RESET must clear READONLY");
  assert_eq!(
    run_sync_text(&server, &mut session, &["READWRITE"]).0,
    "+OK\r\n"
  );
}

#[hio::test]
async fn replica_gate_rejects_writes_and_allows_reads() -> io::Result<()> {
  let server = server_from(auth(&[]));
  let mut session = login(&server, 1).await;
  seed_replica_read_fixture(&server, &mut session).await;
  let addr = upstream_start()?;
  let port = addr.port().to_string();
  let (out, _) = run_text(&server, &mut session, &["REPLICAOF", "127.0.0.1", &port]).await;
  assert_eq!(out, "+OK\r\n");

  for arg_li in [
    vec!["SET", "k2", "v"],
    vec!["JSON.SET", "j2", "$", "1"],
    vec!["XGROUP", "CREATE", "s2", "g", "0", "MKSTREAM"],
    vec!["EVAL", "return 1", "0"],
    vec!["PUBLISH", "ch", "msg"],
    vec!["SPUBLISH", "ch", "msg"],
    vec!["FCALL", "missing", "0"],
    vec!["ACL", "SETUSER", "r7v3_evil", "on"],
    vec!["CONFIG", "SET", "maxmemory", "0"],
    vec!["SCRIPT", "FLUSH"],
    vec!["BITFIELD", "bf", "OVERFLOW", "SAT", "SET", "u8", "0", "1"],
    vec![
      "BITFIELD", "bf", "GET", "u8", "0", "OVERFLOW", "FAIL", "INCRBY", "u8", "0", "1",
    ],
  ] {
    let (out, _) = run_text(&server, &mut session, &arg_li).await;
    assert_eq!(out, READONLY_ERR, "{arg_li:?} must be rejected");
  }

  let (out, _) = run_text(&server, &mut session, &["GET", "k"]).await;
  assert_eq!(out, "$1\r\nv\r\n");
  let (out, _) = run_text(&server, &mut session, &["KEYS", "*"]).await;
  assert!(out.starts_with("*"), "KEYS must be allowed, got {out}");
  let (out, _) = run_text(&server, &mut session, &["JSON.GET", "j"]).await;
  assert!(
    out.contains("\"a\":1"),
    "JSON.GET must be allowed, got {out}"
  );
  let (out, _) = run_text(&server, &mut session, &["BITFIELD", "bf", "GET", "u8", "0"]).await;
  assert_eq!(out, "*1\r\n:3\r\n");
  let (out, _) = run_text(&server, &mut session, &["FT.SEARCH", "idx", "hello"]).await;
  assert!(
    out.starts_with("*3\r\n:1\r\n"),
    "FT.SEARCH must be allowed, got {out}"
  );
  let (out, _) = run_text(
    &server,
    &mut session,
    &["EVAL_RO", "return redis.call('GET', KEYS[1])", "1", "k"],
  )
  .await;
  assert_eq!(out, "$1\r\nv\r\n");

  for arg_li in [
    ["READONLY"].as_slice(),
    ["READWRITE"].as_slice(),
    ["SELECT", "1"].as_slice(),
  ] {
    let (out, _) = run_text(&server, &mut session, arg_li).await;
    assert_eq!(out, "+OK\r\n", "{arg_li:?} must pass on a replica");
  }
  let (out, _) = run_text(&server, &mut session, &["ROLE"]).await;
  assert!(out.starts_with("*5\r\n$5\r\nslave\r\n"));
  let (out, _) = run_text(&server, &mut session, &["INFO", "replication"]).await;
  assert!(out.contains("role:slave"));

  let (out, _) = run_text(&server, &mut session, &["REPLICAOF", "NO", "ONE"]).await;
  assert_eq!(out, "+OK\r\n");
  let (out, _) = run_text(&server, &mut session, &["SET", "k2", "v"]).await;
  assert_eq!(out, "+OK\r\n");
  Ok(())
}

fn bulk_body(raw: &str) -> Option<&str> {
  let rest = raw.strip_prefix('$')?;
  let (len_raw, body_raw) = rest.split_once("\r\n")?;
  let len: usize = len_raw.parse().ok()?;
  let body = body_raw.strip_suffix("\r\n")?;
  (body.len() == len).then_some(body)
}

#[hio::test]
async fn replica_gate_allows_pubsub_script_and_read_management() -> io::Result<()> {
  let server = server_from(auth(&[]));
  let mut session = login(&server, 1).await;
  for arg_li in [
    ["SET", "k", "v"].as_slice(),
    ["BITFIELD", "bf", "SET", "u8", "0", "3"].as_slice(),
  ] {
    let (out, _) = run_text(&server, &mut session, arg_li).await;
    assert!(!out.starts_with('-'), "{arg_li:?} failed: {out}");
  }
  let addr = upstream_start()?;
  let port = addr.port().to_string();
  assert_eq!(
    run_text(&server, &mut session, &["REPLICAOF", "127.0.0.1", &port])
      .await
      .0,
    "+OK\r\n"
  );

  for (sub, sub_ack, unsub, unsub_ack) in [
    ("SUBSCRIBE", "subscribe", "UNSUBSCRIBE", "unsubscribe"),
    ("PSUBSCRIBE", "psubscribe", "PUNSUBSCRIBE", "punsubscribe"),
    ("SSUBSCRIBE", "ssubscribe", "SUNSUBSCRIBE", "sunsubscribe"),
  ] {
    let (out, _) = run_text(&server, &mut session, &[sub, "r7v3:ch"]).await;
    assert!(
      out.contains(sub_ack) && !out.starts_with('-'),
      "{sub} must be allowed on a replica, got {out}"
    );
    let (out, _) = run_text(&server, &mut session, &[unsub, "r7v3:ch"]).await;
    assert!(
      out.contains(unsub_ack) && !out.starts_with('-'),
      "{unsub} must be allowed on a replica, got {out}"
    );
  }

  let script = "return redis.call('GET', KEYS[1])";
  let (out, _) = run_text(&server, &mut session, &["SCRIPT", "LOAD", script]).await;
  assert!(
    bulk_body(&out).is_some(),
    "SCRIPT LOAD must return a SHA on a replica, got {out:?}"
  );
  let Some(sha_raw) = bulk_body(&out) else {
    return Ok(());
  };
  let sha = sha_raw.to_owned();
  let (out, _) = run_text(&server, &mut session, &["SCRIPT", "EXISTS", &sha]).await;
  assert_eq!(out, "*1\r\n:1\r\n", "SCRIPT EXISTS on a replica");
  let (out, _) = run_text(&server, &mut session, &["EVALSHA_RO", &sha, "1", "k"]).await;
  assert_eq!(out, "$1\r\nv\r\n", "EVALSHA_RO on a replica");

  let (out, _) = run_text(&server, &mut session, &["ACL", "WHOAMI"]).await;
  assert_eq!(out, "$5\r\nalice\r\n", "ACL WHOAMI on a replica");
  for arg_li in [
    ["ACL", "LIST"].as_slice(),
    ["ACL", "GETUSER", "alice"].as_slice(),
    ["ACL", "USERS"].as_slice(),
    ["ACL", "CAT"].as_slice(),
    ["FUNCTION", "LIST"].as_slice(),
    ["CONFIG", "GET", "databases"].as_slice(),
  ] {
    let (out, _) = run_text(&server, &mut session, arg_li).await;
    assert!(
      !out.starts_with('-'),
      "{arg_li:?} must be allowed on a replica, got {out}"
    );
  }

  for arg_li in [
    ["BITFIELD", "bf", "OVERFLOW", "WRAP", "GET", "u8", "0"].as_slice(),
    ["BITFIELD", "bf", "OVERFLOW", "SAT", "GET", "u8", "0"].as_slice(),
    ["BITFIELD", "bf", "OVERFLOW", "FAIL", "GET", "u8", "0"].as_slice(),
    [
      "BITFIELD", "bf", "OVERFLOW", "WRAP", "OVERFLOW", "SAT", "GET", "u8", "0",
    ]
    .as_slice(),
  ] {
    let (out, _) = run_text(&server, &mut session, arg_li).await;
    assert_eq!(out, "*1\r\n:3\r\n", "{arg_li:?} must be read-only");
  }
  Ok(())
}

#[hio::test]
async fn monitor_omits_replica_denied_command() -> io::Result<()> {
  let server = server_from(auth(&[]));
  let mut watcher = login(&server, 1).await;
  let mut writer = login(&server, 2).await;
  let addr = upstream_start()?;
  let port = addr.port().to_string();
  assert_eq!(
    run_text(&server, &mut writer, &["REPLICAOF", "127.0.0.1", &port])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server, &mut watcher, &["MONITOR"]).await.0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut writer, &["SET", "r7v3:denied", "v"]).await;
  assert_eq!(out, READONLY_ERR);
  let (out, _) = run_text(&server, &mut writer, &["GET", "r7v3:read"]).await;
  assert_eq!(out, "$-1\r\n");
  let (out, _) = run_text(&server, &mut watcher, &["PING"]).await;
  assert!(out.contains("GET"), "allowed GET must reach monitor: {out}");
  assert!(
    out.contains("r7v3:read"),
    "monitor line must carry the allowed key: {out}"
  );
  assert!(
    !out.contains("SET"),
    "denied SET must stay out of monitor: {out}"
  );
  assert!(
    !out.contains("r7v3:denied"),
    "denied key must stay out of monitor: {out}"
  );
  Ok(())
}

#[test]
fn queued_readonly_updates_session_state_on_exec() {
  let server = server_from(auth(&[]));
  let mut session = session(1);
  let (out, _) = run_sync_text(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, "+OK\r\n");
  assert!(!session.read_only);
  assert_eq!(
    run_sync_text(&server, &mut session, &["MULTI"]).0,
    "+OK\r\n"
  );
  assert_eq!(
    run_sync_text(&server, &mut session, &["READONLY"]).0,
    "+QUEUED\r\n"
  );
  assert!(
    !session.read_only,
    "queued READONLY must not mutate before EXEC"
  );
  assert_eq!(
    run_sync_text(&server, &mut session, &["READWRITE"]).0,
    "+QUEUED\r\n"
  );
  assert_eq!(
    run_sync_text(&server, &mut session, &["READONLY"]).0,
    "+QUEUED\r\n"
  );
  let (out, _) = run_sync_text(&server, &mut session, &["EXEC"]);
  assert_eq!(out, "*3\r\n+OK\r\n+OK\r\n+OK\r\n");
  assert!(
    session.read_only,
    "EXEC replay must apply the last READONLY"
  );
}

#[hio::test]
async fn replica_gate_marks_multi_dirty_and_checks_replay() -> io::Result<()> {
  let server = server_from(auth(&[]));
  let mut writer = login(&server, 1).await;
  let mut admin = login(&server, 2).await;
  let addr = upstream_start()?;
  let port = addr.port().to_string();
  assert_eq!(
    run_text(&server, &mut admin, &["REPLICAOF", "127.0.0.1", &port])
      .await
      .0,
    "+OK\r\n"
  );

  assert_eq!(
    run_text(&server, &mut writer, &["MULTI"]).await.0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut writer, &["SET", "k", "v"]).await;
  assert_eq!(out, READONLY_ERR);
  let (out, _) = run_text(&server, &mut writer, &["EXEC"]).await;
  assert_eq!(
    out,
    "-EXECABORT Transaction discarded because of previous errors.\r\n"
  );

  assert_eq!(
    run_text(&server, &mut writer, &["MULTI"]).await.0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server, &mut writer, &["GET", "k"]).await.0,
    "+QUEUED\r\n"
  );
  let (out, _) = run_text(&server, &mut writer, &["EXEC"]).await;
  assert_eq!(out, "*1\r\n$-1\r\n");

  assert_eq!(
    run_text(&server, &mut admin, &["REPLICAOF", "NO", "ONE"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server, &mut writer, &["MULTI"]).await.0,
    "+OK\r\n"
  );
  assert_eq!(
    run_text(&server, &mut writer, &["SET", "k2", "v"]).await.0,
    "+QUEUED\r\n"
  );
  let addr2 = upstream_start()?;
  let port2 = addr2.port().to_string();
  assert_eq!(
    run_text(&server, &mut admin, &["REPLICAOF", "127.0.0.1", &port2])
      .await
      .0,
    "+OK\r\n"
  );
  let (out, _) = run_text(&server, &mut writer, &["EXEC"]).await;
  assert_eq!(out, format!("*1\r\n{READONLY_ERR}"));
  let (out, _) = run_text(&server, &mut writer, &["GET", "k2"]).await;
  assert_eq!(out, "$-1\r\n");
  assert_eq!(
    run_text(&server, &mut admin, &["REPLICAOF", "NO", "ONE"])
      .await
      .0,
    "+OK\r\n"
  );
  Ok(())
}
