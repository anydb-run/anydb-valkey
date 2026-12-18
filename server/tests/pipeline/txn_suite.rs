//! Optimistic `WATCH`/`MULTI`/`EXEC`, dirty aborts and dehydration safety.

use anydb_base::{OrgId, Tso};
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeySession};

use crate::support::{
  command::{run, text},
  snapshot::{auth, server, server_from},
};

fn session(id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, id, [2; 16], 0)
}

fn key_event(key: &[u8]) -> WatchEvent {
  WatchEvent {
    payload: WatchPayload::Key(key.to_vec()),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::Generic,
  }
}

#[test]
fn multi_exec_commits_queued_commands() {
  let server = server();
  let mut session = session(21);
  assert_eq!(run(&server, &mut session, &["MULTI"]).0, b"+OK\r\n");
  assert_eq!(run(&server, &mut session, &["PING"]).0, b"+QUEUED\r\n");
  let (out, control) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*1\r\n+PONG\r\n");
  assert_eq!(control, SessionControl::Continue);
  assert!(!session.in_multi);
}

#[test]
fn unknown_command_marks_the_transaction_dirty() {
  let server = server();
  let mut session = session(22);
  run(&server, &mut session, &["MULTI"]);
  let (out, _) = run(&server, &mut session, &["NOSUCHCOMMAND"]);
  assert!(text(&out).starts_with("-ERR"));
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(
    out,
    b"-EXECABORT Transaction discarded because of previous errors.\r\n"
  );
}

#[test]
fn arity_error_marks_the_transaction_dirty() {
  let server = server();
  let mut session = session(23);
  run(&server, &mut session, &["MULTI"]);
  let (out, _) = run(&server, &mut session, &["GET"]);
  assert!(text(&out).contains("wrong number of arguments"));
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert!(text(&out).starts_with("-EXECABORT"));
}

#[test]
fn watched_conflict_aborts_exec_with_a_null_array() {
  let server = server();
  let mut session = session(24);
  assert_eq!(run(&server, &mut session, &["WATCH", "k"]).0, b"+OK\r\n");
  run(&server, &mut session, &["MULTI"]);
  run(&server, &mut session, &["PING"]);
  server.mark_key_changed(0, 0, b"k");
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
  assert!(!session.txn.has_watch());
  assert_eq!(server.watch_version(0, 0, b"k"), 0);
}

#[test]
fn watched_conflict_aborts_exec_with_resp3_null() {
  let server = server();
  let mut session = session(25);
  run(&server, &mut session, &["HELLO", "3"]);
  run(&server, &mut session, &["WATCH", "k"]);
  run(&server, &mut session, &["MULTI"]);
  run(&server, &mut session, &["PING"]);
  server.mark_key_changed(0, 0, b"k");
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"_\r\n");
}

#[test]
fn cdc_event_aborts_a_watched_transaction() {
  let server = server();
  let mut session = session(26);
  run(&server, &mut session, &["WATCH", "k"]);
  run(&server, &mut session, &["MULTI"]);
  run(&server, &mut session, &["PING"]);
  server
    .on_watch_event(OrgId::new(0), &key_event(b"k"))
    .expect("watch event");
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
}

#[test]
fn watch_inside_multi_is_rejected_without_aborting() {
  let server = server();
  let mut session = session(27);
  run(&server, &mut session, &["MULTI"]);
  let (out, _) = run(&server, &mut session, &["WATCH", "k"]);
  assert_eq!(out, b"-ERR WATCH inside MULTI is not allowed\r\n");
  run(&server, &mut session, &["PING"]);
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*1\r\n+PONG\r\n");
}

#[test]
fn nested_multi_is_rejected() {
  let server = server();
  let mut session = session(28);
  run(&server, &mut session, &["MULTI"]);
  let (out, _) = run(&server, &mut session, &["MULTI"]);
  assert_eq!(out, b"-ERR MULTI calls can not be nested\r\n");
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*0\r\n");
}

#[test]
fn discard_drops_the_queue_and_the_watch_set() {
  let server = server();
  let mut session = session(29);
  run(&server, &mut session, &["WATCH", "k"]);
  run(&server, &mut session, &["MULTI"]);
  run(&server, &mut session, &["PING"]);
  assert_eq!(run(&server, &mut session, &["DISCARD"]).0, b"+OK\r\n");
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"-ERR EXEC without MULTI\r\n");
  server.mark_key_changed(0, 0, b"k");
  run(&server, &mut session, &["MULTI"]);
  run(&server, &mut session, &["PING"]);
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*1\r\n+PONG\r\n");
}

#[test]
fn unwatch_clears_every_watched_key() {
  let server = server();
  let mut session = session(30);
  run(&server, &mut session, &["WATCH", "k"]);
  assert_eq!(run(&server, &mut session, &["UNWATCH"]).0, b"+OK\r\n");
  server.mark_key_changed(0, 0, b"k");
  run(&server, &mut session, &["MULTI"]);
  run(&server, &mut session, &["PING"]);
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*1\r\n+PONG\r\n");
}

#[test]
fn queued_unwatch_replays_as_ok() {
  let server = server();
  let mut session = session(34);
  run(&server, &mut session, &["MULTI"]);
  assert_eq!(run(&server, &mut session, &["UNWATCH"]).0, b"+QUEUED\r\n");
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*1\r\n+OK\r\n");
}

#[test]
fn acl_denied_queued_command_marks_the_transaction_dirty() {
  let server = server_from(auth(&["-get"]));
  let mut session = session(35);
  run(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  run(&server, &mut session, &["MULTI"]);
  let (out, _) = run(&server, &mut session, &["GET", "k"]);
  assert!(text(&out).starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert!(text(&out).starts_with("-EXECABORT"));
}

#[test]
fn select_keeps_the_watch_state() {
  let server = server();
  let mut session = session(31);
  run(&server, &mut session, &["WATCH", "k"]);
  run(&server, &mut session, &["SELECT", "1"]);
  server.mark_key_changed(0, 0, b"k");
  run(&server, &mut session, &["MULTI"]);
  run(&server, &mut session, &["PING"]);
  // `SELECT` no longer clears the `WATCH` set, so the changed key aborts the
  // transaction exactly like any other command would.
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert_eq!(out, b"*-1\r\n");
}

#[test]
fn open_transaction_and_watch_block_the_idle_boundary() {
  let server = server();
  let mut watcher = session(32);
  assert!(watcher.is_clean_idle());
  run(&server, &mut watcher, &["WATCH", "k"]);
  assert!(!watcher.is_clean_idle());
  let mut multi = session(33);
  multi.in_multi = true;
  assert!(!multi.is_clean_idle());
}

#[test]
fn subscription_commands_are_rejected_inside_multi() {
  let server = server();
  let mut session = session(36);
  run(&server, &mut session, &["MULTI"]);
  let (out, _) = run(&server, &mut session, &["SUBSCRIBE", "a", "b"]);
  assert_eq!(out, b"-ERR SUBSCRIBE is not allowed in transactions\r\n");
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert!(text(&out).starts_with("-EXECABORT"));
}

#[test]
fn quit_inside_multi_closes_without_queueing() {
  let server = server();
  let mut session = session(38);
  run(&server, &mut session, &["MULTI"]);
  let (out, control) = run(&server, &mut session, &["QUIT"]);
  assert_eq!(out, b"+OK\r\n");
  assert_eq!(control, SessionControl::Close);
}

#[test]
fn reset_with_extra_arguments_marks_the_transaction_dirty() {
  let server = server();
  let mut session = session(39);
  run(&server, &mut session, &["MULTI"]);
  let (out, _) = run(&server, &mut session, &["RESET", "extra"]);
  assert!(text(&out).contains("wrong number of arguments"));
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert!(text(&out).starts_with("-EXECABORT"));
}

#[test]
fn acl_denied_queued_channel_uses_the_channel_error() {
  let server = server_from(auth(&["&allowed:*"]));
  let mut session = session(40);
  run(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  run(&server, &mut session, &["MULTI"]);
  let (out, _) = run(&server, &mut session, &["PUBLISH", "denied:1", "x"]);
  assert_eq!(
    out,
    b"-NOPERM this user has no permissions to access one of the channels used as arguments\r\n"
  );
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  assert!(text(&out).starts_with("-EXECABORT"));
}

#[test]
fn reset_restores_the_initial_dialect_and_database() {
  let server = server();
  let mut session = session(37);
  run(&server, &mut session, &["HELLO", "3"]);
  run(&server, &mut session, &["SELECT", "2"]);
  run(&server, &mut session, &["CLIENT", "SETNAME", "worker"]);
  assert_eq!(run(&server, &mut session, &["RESET"]).0, b"+RESET\r\n");
  assert_eq!(session.version, RespVersion::Resp2);
  assert_eq!(session.db_id.get(), 0);
  assert!(session.client_name.is_none());
  let (out, _) = run(&server, &mut session, &["PING"]);
  assert_eq!(out, b"+PONG\r\n");
}
