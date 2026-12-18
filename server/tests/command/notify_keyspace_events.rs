//! Keyspace notifications across configuration, event classes and isolation.

use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;

use crate::support::{
  command::{default_session, run_cmd, text},
  snapshot::{MockServer, auth_two_org, mock_server, server_from},
};

type Case<'a> = (&'a [&'a str], &'a str, &'a str);

fn bulk_reply_has(out: &[u8], part: &str) -> bool {
  text(out).contains(part)
}

async fn ping_subscriber(server: &MockServer, session: &mut ValkeySession) -> Vec<u8> {
  let (out, _) = run_cmd(server, session, &[b"PING"]).await;
  out
}

#[hio::test]
async fn config_get_set_notify_keyspace_events_and_reject_unknown() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEA"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"CONFIG", b"GET", b"notify-keyspace-events"],
  )
  .await;
  assert!(
    bulk_reply_has(&out, "notify-keyspace-events") && bulk_reply_has(&out, "AKE"),
    "config get {out:?}"
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"CONFIG", b"SET", b"notify-keyspace-events", b"Q"],
  )
  .await;
  assert!(
    text(&out).starts_with("-ERR") && text(&out).contains("Invalid event class character"),
    "invalid flag reply {out:?}"
  );
  // The pre-existing refusal for other parameters stays intact.
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"CONFIG", b"SET", b"maxmemory", b"1"],
  )
  .await;
  assert_eq!(
    out,
    b"-ERR CONFIG SET is disabled in stateless cluster mode\r\n"
  );
}

#[hio::test]
async fn write_commands_emit_keyspace_and_keyevent_messages() {
  let server = mock_server();
  let mut writer = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut writer,
    &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEA"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let mut keyevent_sub = default_session(&server, 2).await;
  let (out, _) = run_cmd(
    &server,
    &mut keyevent_sub,
    &[b"PSUBSCRIBE", b"__keyevent@0__:*"],
  )
  .await;
  assert!(bulk_reply_has(&out, "psubscribe"));
  let mut keyspace_sub = default_session(&server, 3).await;
  let (out, _) = run_cmd(
    &server,
    &mut keyspace_sub,
    &[b"PSUBSCRIBE", b"__keyspace@0__:*"],
  )
  .await;
  assert!(bulk_reply_has(&out, "psubscribe"));

  let cases: &[Case<'_>] = &[
    (&["SET", "k", "v"], "set", "k"),
    (&["DEL", "k"], "del", "k"),
    (&["SET", "e", "v"], "set", "e"),
    (&["EXPIRE", "e", "100"], "expire", "e"),
    (&["HSET", "h", "f", "v"], "hset", "h"),
    (&["LPUSH", "l", "a"], "lpush", "l"),
    (&["XADD", "s", "*", "a", "b"], "xadd", "s"),
  ];
  for (cmd, event, key) in cases {
    let args: Vec<&[u8]> = cmd.iter().map(|arg| arg.as_bytes()).collect();
    let (out, _) = run_cmd(&server, &mut writer, &args).await;
    assert!(!text(&out).starts_with('-'), "write {cmd:?}: {out:?}");
    let (out, _) = run_cmd(&server, &mut keyevent_sub, &[b"PING"]).await;
    let body = text(&out);
    assert!(
      body.contains(&format!("__keyevent@0__:{event}")) && body.contains(key),
      "keyevent for {cmd:?}: {body}"
    );
    let (out, _) = run_cmd(&server, &mut keyspace_sub, &[b"PING"]).await;
    let body = text(&out);
    assert!(
      body.contains(&format!("__keyspace@0__:{key}")) && body.contains(event),
      "keyspace for {cmd:?}: {body}"
    );
  }
  // SET with a TTL emits both set and expire.
  let (out, _) = run_cmd(&server, &mut writer, &[b"SET", b"ttl", b"v", b"EX", b"100"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut keyevent_sub, &[b"PING"]).await;
  let body = text(&out);
  assert!(body.contains("__keyevent@0__:set"), "set event {body}");
  assert!(
    body.contains("__keyevent@0__:expire"),
    "expire event {body}"
  );
}

#[hio::test]
async fn events_respect_logical_database_and_org_isolation() {
  let server = mock_server();
  let mut writer = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut writer,
    &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEA"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let mut sub = default_session(&server, 2).await;
  let (out, _) = run_cmd(&server, &mut sub, &[b"PSUBSCRIBE", b"__keyevent@0__:*"]).await;
  assert!(bulk_reply_has(&out, "psubscribe"));
  let (out, _) = run_cmd(&server, &mut writer, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut writer, &[b"SET", b"db1", b"v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let out = ping_subscriber(&server, &mut sub).await;
  assert!(
    !text(&out).contains("message"),
    "db1 event leaked into db0 subscriber: {out:?}"
  );
  let (out, _) = run_cmd(&server, &mut writer, &[b"SELECT", b"0"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut writer, &[b"SET", b"db0", b"v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let out = ping_subscriber(&server, &mut sub).await;
  assert!(
    text(&out).contains("__keyevent@0__:set") && text(&out).contains("db0"),
    "db0 event missing: {out:?}"
  );

  let multi = server_from(auth_two_org());
  let mut alice = ValkeySession::new(RespVersion::Resp2, 10, [1; 16], 0);
  let mut bob = ValkeySession::new(RespVersion::Resp2, 11, [1; 16], 0);
  let mut alice_sub = ValkeySession::new(RespVersion::Resp2, 12, [1; 16], 0);
  for (session, args) in [
    (
      &mut alice,
      vec![b"AUTH".as_slice(), b"alice@acme", b"secret"],
    ),
    (&mut bob, vec![b"AUTH", b"bob@globex", b"secret"]),
    (&mut alice_sub, vec![b"AUTH", b"alice@acme", b"secret"]),
  ] {
    let (out, _) = run_cmd(&multi, session, &args).await;
    assert_eq!(out, b"+OK\r\n");
  }
  let (out, _) = run_cmd(
    &multi,
    &mut alice,
    &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEA"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &multi,
    &mut alice_sub,
    &[b"PSUBSCRIBE", b"__keyevent@0__:*"],
  )
  .await;
  assert!(bulk_reply_has(&out, "psubscribe"));
  let (out, _) = run_cmd(&multi, &mut bob, &[b"SET", b"other", b"v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let out = ping_subscriber(&multi, &mut alice_sub).await;
  assert!(
    !text(&out).contains("message"),
    "cross-org event leaked: {out:?}"
  );
  let (out, _) = run_cmd(&multi, &mut alice, &[b"SET", b"mine", b"v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let out = ping_subscriber(&multi, &mut alice_sub).await;
  assert!(
    text(&out).contains("__keyevent@0__:set") && text(&out).contains("mine"),
    "same-org event missing: {out:?}"
  );
}

#[hio::test]
async fn rename_and_new_key_events_are_ordered() {
  let server = mock_server();
  let mut writer = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut writer,
    &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KE$n"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let mut sub = default_session(&server, 2).await;
  let (out, _) = run_cmd(&server, &mut sub, &[b"PSUBSCRIBE", b"__keyevent@0__:*"]).await;
  assert!(bulk_reply_has(&out, "psubscribe"));
  let (out, _) = run_cmd(&server, &mut writer, &[b"SET", b"a", b"v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let out = ping_subscriber(&server, &mut sub).await;
  let body = text(&out);
  assert!(
    body.contains("__keyevent@0__:new") && body.contains("__keyevent@0__:set"),
    "new and set events missing: {body}"
  );

  let (out, _) = run_cmd(
    &server,
    &mut writer,
    &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEg"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut writer, &[b"RENAME", b"a", b"b"]).await;
  assert_eq!(out, b"+OK\r\n");
  let out = ping_subscriber(&server, &mut sub).await;
  let body = text(&out);
  assert!(
    body.contains("__keyevent@0__:rename_from") && body.contains("__keyevent@0__:rename_to"),
    "rename events missing: {body}"
  );
}

#[hio::test]
async fn disabled_configuration_emits_nothing() {
  let server = mock_server();
  let mut writer = default_session(&server, 1).await;
  let mut sub = default_session(&server, 2).await;
  let (out, _) = run_cmd(&server, &mut sub, &[b"PSUBSCRIBE", b"__keyevent@0__:*"]).await;
  assert!(bulk_reply_has(&out, "psubscribe"));
  let (out, _) = run_cmd(&server, &mut writer, &[b"SET", b"k", b"v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let out = ping_subscriber(&server, &mut sub).await;
  assert!(
    !text(&out).contains("message"),
    "disabled configuration delivered an event: {out:?}"
  );
}

#[hio::test]
async fn multi_exec_emits_events_after_commit() {
  let server = mock_server();
  let mut writer = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut writer,
    &[b"CONFIG", b"SET", b"notify-keyspace-events", b"KEA"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let mut sub = default_session(&server, 2).await;
  let (out, _) = run_cmd(&server, &mut sub, &[b"PSUBSCRIBE", b"__keyevent@0__:set"]).await;
  assert!(bulk_reply_has(&out, "psubscribe"));
  for args in [
    vec![b"MULTI".as_slice()],
    vec![b"SET", b"tx", b"1"],
    vec![b"EXEC"],
  ] {
    let (out, _) = run_cmd(&server, &mut writer, &args).await;
    assert!(!text(&out).starts_with('-'), "txn step {args:?}: {out:?}");
  }
  let out = ping_subscriber(&server, &mut sub).await;
  assert!(
    text(&out).contains("__keyevent@0__:set") && text(&out).contains("tx"),
    "transaction event missing: {out:?}"
  );
}
