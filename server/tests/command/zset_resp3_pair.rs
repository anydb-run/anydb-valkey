//! Sorted-set `WITHSCORES` replies nest each `[member, score]` pair on RESP3.

use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;

use crate::support::{
  command::{run_str, session_with_version},
  snapshot::{MockServer, mock_server},
};

async fn session(server: &MockServer, version: RespVersion) -> ValkeySession {
  session_with_version(server, version, 1).await
}

const FLAT: &[u8] = b"*4\r\n$1\r\na\r\n$3\r\n1.5\r\n$1\r\nb\r\n$1\r\n2\r\n";
const NESTED: &[u8] = b"*2\r\n*2\r\n$1\r\na\r\n$3\r\n1.5\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n";

#[hio::test]
async fn zrange_with_scores_nests_pairs_only_on_resp3() {
  let server = mock_server();
  let mut session = session(&server, RespVersion::Resp2).await;
  run_str(&server, &mut session, &["ZADD", "z", "1.5", "a", "2", "b"]).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZRANGE", "z", "0", "-1", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, FLAT);

  let (out, _) = run_str(&server, &mut session, &["HELLO", "3"]).await;
  assert!(out.starts_with(b"%"));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZRANGE", "z", "0", "-1", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, NESTED);
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZRANGEBYSCORE", "z", "1", "3", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, NESTED);
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZREVRANGE", "z", "0", "-1", "WITHSCORES"],
  )
  .await;
  assert_eq!(
    out,
    b"*2\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n*2\r\n$1\r\na\r\n$3\r\n1.5\r\n"
  );
}

#[hio::test]
async fn zpop_and_algebra_nest_pairs_on_resp3() {
  let server = mock_server();
  let mut session = session(&server, RespVersion::Resp3).await;
  run_str(
    &server,
    &mut session,
    &["ZADD", "pop", "1.5", "a", "2", "b"],
  )
  .await;
  let (out, _) = run_str(&server, &mut session, &["ZPOPMAX", "pop", "1"]).await;
  assert_eq!(out, b"*1\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n");

  run_str(&server, &mut session, &["ZADD", "a", "1", "x", "2", "y"]).await;
  run_str(&server, &mut session, &["ZADD", "b", "3", "y", "4", "z"]).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZUNION", "2", "a", "b", "WITHSCORES"],
  )
  .await;
  assert_eq!(
    out,
    b"*3\r\n*2\r\n$1\r\nx\r\n$1\r\n1\r\n*2\r\n$1\r\nz\r\n$1\r\n4\r\n*2\r\n$1\r\ny\r\n$1\r\n5\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["ZDIFF", "1", "a", "WITHSCORES"]).await;
  assert_eq!(
    out,
    b"*2\r\n*2\r\n$1\r\nx\r\n$1\r\n1\r\n*2\r\n$1\r\ny\r\n$1\r\n2\r\n"
  );
}

#[hio::test]
async fn zrandmember_and_scripts_follow_session_resp_version() {
  let server = mock_server();
  let mut session = session(&server, RespVersion::Resp2).await;
  run_str(&server, &mut session, &["ZADD", "zr", "1.5", "only"]).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZRANDMEMBER", "zr", "1", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, b"*2\r\n$4\r\nonly\r\n$3\r\n1.5\r\n");

  let (out, _) = run_str(&server, &mut session, &["HELLO", "3"]).await;
  assert!(out.starts_with(b"%"));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZRANDMEMBER", "zr", "1", "WITHSCORES"],
  )
  .await;
  assert_eq!(out, b"*1\r\n*2\r\n$4\r\nonly\r\n$3\r\n1.5\r\n");

  // A default script keeps RESP2 even on a RESP3 connection.
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "EVAL",
      "return redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')",
      "1",
      "zr",
    ],
  )
  .await;
  assert_eq!(out, b"*2\r\n$4\r\nonly\r\n$3\r\n1.5\r\n");

  // `redis.setresp(3)` makes the same call emit nested pairs.
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "EVAL",
      "redis.setresp(3) return redis.call('ZRANGE', KEYS[1], 0, -1, 'WITHSCORES')",
      "1",
      "zr",
    ],
  )
  .await;
  assert_eq!(out, b"*1\r\n*2\r\n$4\r\nonly\r\n$3\r\n1.5\r\n");
}
