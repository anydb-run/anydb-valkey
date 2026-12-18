//! Regression tests for `PUBLISH` and `SPUBLISH` issued from Lua scripts.
//!
//! Redisson unlock and semaphore release scripts call the publish command
//! through `ARGV`, so the script host must route both names instead of falling
//! into the unknown-command branch.

use crate::support::{
  command::{default_session, run_ok},
  snapshot::mock_server,
};

#[hio::test]
async fn script_publish_reaches_the_pubsub_registry() {
  let server = mock_server();
  let mut session = default_session(&server, 21).await;
  let script = "return redis.call(ARGV[1], KEYS[1], ARGV[2])";
  let out = run_ok(
    &server,
    &mut session,
    &["EVAL", script, "1", "channel", "PUBLISH", "payload"],
  )
  .await;
  assert_eq!(out, b":0\r\n");
  let out = run_ok(
    &server,
    &mut session,
    &["EVAL", script, "1", "channel", "SPUBLISH", "payload"],
  )
  .await;
  assert_eq!(out, b":0\r\n");
}

#[hio::test]
async fn script_publish_rejects_a_missing_payload() {
  let server = mock_server();
  let mut session = default_session(&server, 22).await;
  let out = run_ok(
    &server,
    &mut session,
    &["EVAL", "return redis.call('PUBLISH', 'channel')", "0"],
  )
  .await;
  assert!(
    out.starts_with(b"-ERR"),
    "missing payload must be a script error: {}",
    String::from_utf8_lossy(&out)
  );
}
