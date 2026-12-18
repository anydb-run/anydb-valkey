//! ACL verdicts of incomplete and unknown `JSON.*` invocations.

use anydb_valkey_server::AclPolicy;

use crate::support::{
  command::{default_session, run_cmd, run_str, text},
  snapshot::mock_server,
};

fn restricted_policy() -> AclPolicy {
  let mut policy = AclPolicy::default();
  policy.apply_clause(b"~app:*").expect("key clause");
  policy
}

#[hio::test]
async fn full_access_user_reaches_the_command_handler_for_json_errors() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  // A missing key argument is an arity error, not a key-permission denial.
  let (out, _) = run_cmd(&server, &mut session, &[b"JSON.GET"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("-ERR wrong number of arguments for 'JSON.GET'"),
    "an incomplete JSON.GET must report arity, got {reply}"
  );

  let (out, _) = run_str(&server, &mut session, &["JSON.UNKNOWN", "some:key"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("-ERR unknown command"),
    "an unknown JSON command must reach the dispatcher, got {reply}"
  );
}

#[hio::test]
async fn restricted_user_still_fails_closed_on_unreachable_json_keys() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  session.policy = restricted_policy();

  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "denied", "$"]).await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "a restricted user must not read an unauthorized key, got {}",
    text(&out)
  );

  // An unknown JSON command under a restricted key policy fails closed.
  let (out, _) = run_str(&server, &mut session, &["JSON.UNKNOWN", "denied"]).await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "a restricted user must fail closed on an unknown JSON command, got {}",
    text(&out)
  );

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "app:j", "$", r#"{"a":1}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "app:j"]).await;
  assert!(
    text(&out).contains("\"a\":1"),
    "an authorized key must stay readable, got {}",
    text(&out)
  );
}
