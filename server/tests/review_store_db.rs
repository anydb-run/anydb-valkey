//! Regression tests for sorted-set option validation and database scoping.

pub mod support;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;
use support::{
  command::{default_session, run_cmd, text},
  snapshot::mock_server,
};

#[hio::test]
async fn range_limit_validation_runs_before_the_empty_shortcut() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"ZADD", b"z", b"1", b"a", b"2", b"b", b"3", b"c"],
  )
  .await;
  assert_eq!(out, b":3\r\n");
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SET", b"str", b"v"])
      .await
      .0,
    b"+OK\r\n"
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"ZRANGE", b"z", b"0", b"-1", b"LIMIT", b"-1", b"10", b"BOGUS",
    ],
  )
  .await;
  assert!(
    text(&out).starts_with("-ERR syntax error"),
    "a trailing invalid option must win over an empty LIMIT, got {}",
    text(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"ZRANGE", b"z", b"0", b"-1", b"BYSCORE", b"BYLEX", b"LIMIT", b"-1", b"10",
    ],
  )
  .await;
  assert!(text(&out).starts_with("-ERR syntax error"));

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"ZRANGE", b"str", b"0", b"-1", b"BYSCORE", b"LIMIT", b"-1", b"10",
    ],
  )
  .await;
  assert!(
    text(&out).starts_with("-WRONGTYPE"),
    "the key type must be checked before the empty shortcut, got {}",
    text(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"ZRANGE", b"z", b"bad", b"0", b"BYSCORE", b"LIMIT", b"-1", b"10",
    ],
  )
  .await;
  assert!(
    text(&out).starts_with("-ERR min or max is not a float"),
    "invalid bounds must win over an empty LIMIT, got {}",
    text(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"ZRANGEBYLEX",
      b"z",
      b"-",
      b"garbage",
      b"LIMIT",
      b"-1",
      b"10",
    ],
  )
  .await;
  assert!(
    text(&out).starts_with("-ERR min or max not valid string range item"),
    "invalid lex bounds must win over an empty LIMIT, got {}",
    text(&out)
  );

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"ZRANGE", b"z", b"0", b"-1", b"BYSCORE", b"LIMIT", b"-1", b"10",
    ],
  )
  .await;
  assert_eq!(
    out, b"*0\r\n",
    "a valid negative offset still yields an empty array"
  );
}

#[hio::test]
async fn flushall_requires_an_unrestricted_database_scope() {
  let server = mock_server();
  let mut admin = default_session(&server, 1).await;
  assert_eq!(
    run_cmd(&server, &mut admin, &[b"SET", b"k", b"v"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut admin, &[b"FLUSHALL"]).await.0,
    b"+OK\r\n",
    "the default admin covers every database"
  );

  let (out, _) = run_cmd(
    &server,
    &mut admin,
    &[
      b"ACL", b"SETUSER", b"site$1", b"reset", b"on", b">pw1", b"allkeys", b"db=1", b"+@all",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let mut db1 = ValkeySession::new(RespVersion::Resp2, 2, [2; 16], 0);
  assert_eq!(
    run_cmd(&server, &mut db1, &[b"AUTH", b"site$1@acme", b"pw1"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut db1, &[b"SELECT", b"1"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut db1, &[b"SET", b"k1", b"v1"]).await.0,
    b"+OK\r\n"
  );

  let (out, _) = run_cmd(&server, &mut db1, &[b"FLUSHALL"]).await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "a db=1 user must not wipe another database, got {}",
    text(&out)
  );

  // The Lua host has to enforce the same database scope.
  let (out, _) = run_cmd(
    &server,
    &mut db1,
    &[b"EVAL", b"return redis.call('FLUSHALL')", b"0"],
  )
  .await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "redis.call FLUSHALL must respect the DB restriction, got {}",
    text(&out)
  );

  // A user pinned to db 0 is equally restricted: `FLUSHALL` spans every
  // logical database of the org, not only the selected one.
  assert_eq!(
    run_cmd(
      &server,
      &mut admin,
      &[
        b"ACL", b"SETUSER", b"site$0", b"reset", b"on", b">pw0", b"allkeys", b"db=0", b"+@all",
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  let mut db0 = ValkeySession::new(RespVersion::Resp2, 3, [3; 16], 0);
  assert_eq!(
    run_cmd(&server, &mut db0, &[b"AUTH", b"site$0@acme", b"pw0"])
      .await
      .0,
    b"+OK\r\n"
  );
  let (out, _) = run_cmd(&server, &mut db0, &[b"FLUSHALL"]).await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "even db=0 must not reach every database, got {}",
    text(&out)
  );
}

#[hio::test]
async fn set_commands_round_trip() {
  let server = mock_server();
  let mut session = default_session(&server, 9).await;
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SADD", b"s", b"a", b"b"])
      .await
      .0,
    b":2\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SCARD", b"s"]).await.0,
    b":2\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SISMEMBER", b"s", b"a"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SMISMEMBER", b"s", b"a", b"z"])
      .await
      .0,
    b"*2\r\n:1\r\n:0\r\n"
  );
  let (out, _) = run_cmd(&server, &mut session, &[b"SMEMBERS", b"s"]).await;
  assert!(out.starts_with(b"*2\r\n"), "{out:?}");
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SADD", b"x", b"b", b"c"])
      .await
      .0,
    b":2\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SINTERSTORE", b"dst", b"s", b"x"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_cmd(
      &server,
      &mut session,
      &[b"SUNIONSTORE", b"dst2", b"s", b"x"]
    )
    .await
    .0,
    b":3\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SMOVE", b"s", b"t", b"a"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SREM", b"t", b"a"])
      .await
      .0,
    b":1\r\n"
  );
  let (out, _) = run_cmd(&server, &mut session, &[b"SPOP", b"x"]).await;
  assert!(out.starts_with(b"$1\r\n"), "{out:?}");
}
