//! Atomic string expiry, JSON accounting/protocol and read-only script tests.

use crate::support::{
  command::{default_session, run_cmd, run_str, text},
  snapshot::mock_server,
};

/// Returns the net exact storage byte change recorded by one command.
fn take_net_byte(session: &mut anydb_valkey_server::ValkeySession) -> i128 {
  session
    .take_storage_transition_li()
    .iter()
    .map(|transition| {
      let before = transition
        .before
        .map_or(0, |object| i128::from(object.byte));
      let after = transition.after.map_or(0, |object| i128::from(object.byte));
      after - before
    })
    .sum()
}

#[hio::test]
async fn getdel_and_getex_are_atomic() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["SET", "d", "v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["GETDEL", "d"]).await;
  assert_eq!(out, b"$1\r\nv\r\n");
  let (out, _) = run_str(&server, &mut session, &["EXISTS", "d"]).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_str(&server, &mut session, &["GETDEL", "missing"]).await;
  assert_eq!(out, b"$-1\r\n");
  let (out, _) = run_str(&server, &mut session, &["HSET", "h", "f", "v"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["GETDEL", "h"]).await;
  assert!(text(&out).starts_with("-WRONGTYPE"), "got {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["EXISTS", "h"]).await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_str(&server, &mut session, &["SET", "e", "v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["GETEX", "e", "EX", "10"]).await;
  assert_eq!(out, b"$1\r\nv\r\n");
  let (out, _) = run_str(&server, &mut session, &["TTL", "e"]).await;
  assert!(
    text(&out).starts_with(':') && out != b":-1\r\n",
    "got {}",
    text(&out)
  );
  let (out, _) = run_str(&server, &mut session, &["GETEX", "e", "EX", "0"]).await;
  assert_eq!(text(&out), "-ERR invalid expire time\r\n");
  let (out, _) = run_str(&server, &mut session, &["EXISTS", "e"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["GETEX", "e", "PERSIST"]).await;
  assert_eq!(out, b"$1\r\nv\r\n");
  let (out, _) = run_str(&server, &mut session, &["TTL", "e"]).await;
  assert_eq!(out, b":-1\r\n");
}

#[hio::test]
async fn json_del_subpath_subtracts_only_the_difference() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "j", "$", r#"{"a":1,"b":2}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let _ = session.take_storage_transition_li();
  let (out, _) = run_str(&server, &mut session, &["JSON.DEL", "j", "$.a"]).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    take_net_byte(&mut session) < 0,
    "a sub-path delete must shrink exact storage"
  );
  let _ = session.take_storage_transition_li();
  let (out, _) = run_str(&server, &mut session, &["JSON.DEL", "j"]).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    take_net_byte(&mut session) < 0,
    "a root delete must remove the whole document"
  );
}

#[hio::test]
async fn json_resp_marks_containers_and_types_scalars() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "j", "$", r#"{"a":[1,2],"b":true}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.RESP", "j", "$"]).await;
  assert_eq!(
    text(&out),
    "*1\r\n*5\r\n$1\r\n{\r\n$1\r\na\r\n*3\r\n$1\r\n[\r\n:1\r\n:2\r\n$1\r\nb\r\n+true\r\n"
  );
}

#[hio::test]
async fn eval_reports_its_storage_transition() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let _ = session.take_storage_transition_li();
  let script = b"redis.call('SET', KEYS[1], 'abcd') return 1";
  let (out, _) = run_cmd(&server, &mut session, &[b"EVAL", script, b"1", b"lk"]).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    take_net_byte(&mut session) > 0,
    "a script write must reach the session storage transitions"
  );
}

#[hio::test]
async fn fcall_ro_allows_read_only_json_and_ft_commands_only() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let lib = br#"#!lua name=ro_review
redis.register_function{ function_name = 'ro_json', callback = function(keys, args)
  return redis.call('JSON.GET', keys[1])
end, flags = { 'no-writes' } }
redis.register_function{ function_name = 'ro_ft', callback = function(keys, args)
  return redis.call('FT.SEARCH', args[1], '*')
end, flags = { 'no-writes' } }
redis.register_function{ function_name = 'ro_bad', callback = function(keys, args)
  return redis.call('JSON.SET', keys[1], '$', '1')
end, flags = { 'no-writes' } }
"#;
  let (out, _) = run_cmd(&server, &mut session, &[b"FUNCTION", b"LOAD", lib]).await;
  assert_eq!(out, b"$9\r\nro_review\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.SET", "j", "$", r#"{"a":1}"#]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "ridx",
      "PREFIX",
      "1",
      "doc:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["HSET", "doc:1", "title", "hello"]).await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_str(&server, &mut session, &["FCALL_RO", "ro_json", "1", "j"]).await;
  assert!(text(&out).contains(r#""a":1"#), "got {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["FCALL_RO", "ro_ft", "0", "ridx"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "FCALL_RO must allow FT.SEARCH, got {}",
    text(&out)
  );
  let (out, _) = run_str(&server, &mut session, &["FCALL_RO", "ro_bad", "1", "j"]).await;
  assert!(
    text(&out).contains("Write commands are not allowed from read-only scripts"),
    "a write inside a no-writes function must be denied, got {}",
    text(&out)
  );
}
