//! Cross-instance `WATCH` conflict detection over shared metadata versions.

use std::rc::Rc;

use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;

use crate::support::{
  cluster,
  command::run,
  snapshot::{MockServer, auth_default_nopass},
};

/// Builds one peer over the shared data keyspace.
fn shared_server(cluster: &MockCluster) -> MockServer {
  cluster::attach(cluster, Rc::new(auth_default_nopass()), "valkey")
}

/// Opens one authenticated session on `server`.
fn login(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0);
  let (out, _) = run(server, &mut session, &["AUTH", "default@acme", ""]);
  assert_eq!(out, b"+OK\r\n");
  session
}

#[test]
fn cross_instance_overwrite_aborts_exec() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login(&server_a, 61);
  let mut writer = login(&server_b, 62);
  assert_eq!(
    run(&server_b, &mut writer, &["SET", "k", "v1"]).0,
    b"+OK\r\n"
  );
  assert_eq!(run(&server_a, &mut watcher, &["WATCH", "k"]).0, b"+OK\r\n");
  assert_eq!(
    run(&server_b, &mut writer, &["SET", "k", "v2"]).0,
    b"+OK\r\n"
  );
  run(&server_a, &mut watcher, &["MULTI"]);
  run(&server_a, &mut watcher, &["PING"]);
  let (out, _) = run(&server_a, &mut watcher, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
  assert!(!watcher.txn.has_watch());
}

#[test]
fn cross_instance_creation_aborts_exec() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login(&server_a, 63);
  let mut writer = login(&server_b, 64);
  assert_eq!(
    run(&server_a, &mut watcher, &["WATCH", "fresh"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server_b, &mut writer, &["SET", "fresh", "v"]).0,
    b"+OK\r\n"
  );
  run(&server_a, &mut watcher, &["MULTI"]);
  run(&server_a, &mut watcher, &["PING"]);
  let (out, _) = run(&server_a, &mut watcher, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
}

#[test]
fn cross_instance_delete_aborts_exec() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login(&server_a, 65);
  let mut writer = login(&server_b, 66);
  assert_eq!(
    run(&server_b, &mut writer, &["SET", "gone", "v"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server_a, &mut watcher, &["WATCH", "gone"]).0,
    b"+OK\r\n"
  );
  assert_eq!(run(&server_b, &mut writer, &["DEL", "gone"]).0, b":1\r\n");
  run(&server_a, &mut watcher, &["MULTI"]);
  run(&server_a, &mut watcher, &["PING"]);
  let (out, _) = run(&server_a, &mut watcher, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
}

#[test]
fn unchanged_watched_key_commits() {
  let cluster = cluster::new_cluster();
  let server_a = shared_server(&cluster);
  let server_b = shared_server(&cluster);
  let mut watcher = login(&server_a, 67);
  let mut other = login(&server_b, 68);
  assert_eq!(
    run(&server_b, &mut other, &["SET", "stable", "v"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server_a, &mut watcher, &["WATCH", "stable"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server_b, &mut other, &["SET", "unrelated", "v"]).0,
    b"+OK\r\n"
  );
  run(&server_a, &mut watcher, &["MULTI"]);
  run(&server_a, &mut watcher, &["PING"]);
  let (out, _) = run(&server_a, &mut watcher, &["EXEC"]);
  assert_eq!(out, b"*1\r\n+PONG\r\n");
}
