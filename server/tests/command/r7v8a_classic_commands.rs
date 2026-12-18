//! Integration tests for `r7v8a` classic Valkey commands.

use std::rc::Rc;

use anydb_valkey_proto::{RespFrame, RespVersion};
use anydb_valkey_server::ValkeySession;
use hio::join;

use crate::support::{
  block_on,
  cluster::{attach, new_cluster, org_store},
  command::{default_session, run_str, text},
  peer::decode_one,
  snapshot::{auth, mock_server, seeded_auth, server_from},
};

fn int_reply(raw: &[u8]) -> i64 {
  let RespFrame::Integer(val) = decode_one(raw) else {
    panic!("expected integer, got {}", text(raw));
  };
  val
}

fn reply_is_null(raw: &[u8]) -> bool {
  matches!(decode_one(raw), RespFrame::Bulk(None) | RespFrame::Null)
}

#[hio::test]
async fn getset_lcs_and_hstrlen_semantics() {
  let server = mock_server();
  let mut s = default_session(&server, 1).await;

  // GETSET returns the old value and clears the TTL.
  assert_eq!(
    run_str(&server, &mut s, &["SET", "s:k", "old", "EX", "100"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GETSET", "s:k", "new"]).await.0,
    b"$3\r\nold\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "s:k"]).await.0,
    b"$3\r\nnew\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["TTL", "s:k"]).await.0,
    b":-1\r\n"
  );
  assert!(reply_is_null(
    &run_str(&server, &mut s, &["GETSET", "s:missing", "v"])
      .await
      .0
  ));
  assert!(text(&run_str(&server, &mut s, &["HSET", "s:h", "f", "v"]).await.0).starts_with(':'));
  assert!(
    text(&run_str(&server, &mut s, &["GETSET", "s:h", "x"]).await.0).starts_with("-WRONGTYPE")
  );

  // HSTRLEN reads the field value length and reports zero when absent.
  assert_eq!(
    run_str(&server, &mut s, &["HSET", "h", "f", "hello"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["HSTRLEN", "h", "f"]).await.0,
    b":5\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["HSTRLEN", "h", "none"]).await.0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["HSTRLEN", "h:missing", "f"])
      .await
      .0,
    b":0\r\n"
  );
  assert!(
    text(&run_str(&server, &mut s, &["HSTRLEN", "s:k", "f"]).await.0).starts_with("-WRONGTYPE")
  );

  // LCS default, LEN, IDX and error paths.
  assert_eq!(
    run_str(&server, &mut s, &["SET", "a", "ohmytext"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["SET", "b", "mynewtext"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["LCS", "a", "b"]).await.0,
    b"$6\r\nmytext\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["LCS", "a", "b", "LEN"]).await.0,
    b":6\r\n"
  );
  let idx_raw = run_str(&server, &mut s, &["LCS", "a", "b", "IDX", "WITHMATCHLEN"])
    .await
    .0;
  let idx_text = text(&idx_raw);
  assert!(idx_text.starts_with("*4\r\n"), "LCS IDX: {idx_text}");
  assert!(idx_text.contains("matches"));
  assert!(idx_text.contains("len"));
  assert!(
    run_str(
      &server,
      &mut s,
      &["LCS", "a", "b", "IDX", "MINMATCHLEN", "4"]
    )
    .await
    .0
    .starts_with(b"*4")
  );
  assert_eq!(
    run_str(&server, &mut s, &["LCS", "missing", "missing"])
      .await
      .0,
    b"$0\r\n\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["LCS", "a", "b", "LEN", "IDX"])
      .await
      .0,
    b"-ERR If you want both the length and indexes, please just use IDX.\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["LCS", "a", "b", "BOGUS"])
      .await
      .0,
    b"-ERR syntax error\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["LCS", "a", "h"]).await.0,
    b"-ERR The specified keys must contain string values\r\n"
  );
}

#[hio::test]
async fn expire_time_touch_and_brpoplpush() {
  let cluster = new_cluster();
  let auth = seeded_auth(8, org_store(&cluster, "valkey"), "anydb", None, 1, 0);
  let server = attach(&cluster, Rc::new(auth), "valkey");
  let mut s = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  assert_eq!(
    run_str(&server, &mut s, &["AUTH", "default@anydb", ""])
      .await
      .0,
    b"+OK\r\n"
  );

  // EXPIRETIME / PEXPIRETIME report -2, -1 and the absolute deadline.
  assert_eq!(
    run_str(&server, &mut s, &["EXPIRETIME", "missing"]).await.0,
    b":-2\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["PEXPIRETIME", "missing"])
      .await
      .0,
    b":-2\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["SET", "k", "v"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXPIRETIME", "k"]).await.0,
    b":-1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["PEXPIRETIME", "k"]).await.0,
    b":-1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["PEXPIRE", "k", "100000"])
      .await
      .0,
    b":1\r\n"
  );
  let pexp = int_reply(&run_str(&server, &mut s, &["PEXPIRETIME", "k"]).await.0);
  let exp = int_reply(&run_str(&server, &mut s, &["EXPIRETIME", "k"]).await.0);
  assert!(pexp > 0, "expected positive pexpiretime, got {pexp}");
  assert_eq!(exp, pexp / 1000);

  // TOUCH counts the existing keys only.
  assert_eq!(
    run_str(&server, &mut s, &["HSET", "h", "f", "v"]).await.0,
    b":1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["TOUCH", "k", "h", "missing"])
      .await
      .0,
    b":2\r\n"
  );

  // BRPOPLPUSH moves the tail element and blocks until timeout otherwise.
  assert_eq!(
    run_str(&server, &mut s, &["RPUSH", "src", "a", "b", "c"])
      .await
      .0,
    b":3\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["BRPOPLPUSH", "src", "dst", "0"])
      .await
      .0,
    b"$1\r\nc\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["LRANGE", "dst", "0", "-1"])
      .await
      .0,
    b"*1\r\n$1\r\nc\r\n"
  );
  assert!(reply_is_null(
    &run_str(&server, &mut s, &["BRPOPLPUSH", "none", "dst", "0.05"])
      .await
      .0
  ));

  // BRPOPLPUSH wakes when a producer pushes to the blocked source key.
  let mut consumer = ValkeySession::new(RespVersion::Resp2, 2, [2; 16], 0);
  assert_eq!(
    run_str(&server, &mut consumer, &["AUTH", "default@anydb", ""])
      .await
      .0,
    b"+OK\r\n"
  );
  let (moved, pushed) = block_on(join(
    run_str(&server, &mut consumer, &["BRPOPLPUSH", "wait", "out", "1"]),
    run_str(&server, &mut s, &["RPUSH", "wait", "item"]),
  ));
  assert_eq!(pushed.0, b":1\r\n");
  assert_eq!(moved.0, b"$4\r\nitem\r\n");
}

#[hio::test]
async fn georadius_compat_and_errors() {
  let server = mock_server();
  let mut s = default_session(&server, 1).await;
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "GEOADD",
        "geo",
        "13.361389",
        "38.115556",
        "Palermo",
        "15.087269",
        "37.502669",
        "Catania",
      ]
    )
    .await
    .0,
    b":2\r\n"
  );

  let reply = text(
    &run_str(
      &server,
      &mut s,
      &["GEORADIUS", "geo", "15", "37", "200", "km"],
    )
    .await
    .0,
  );
  assert!(reply.contains("Palermo"), "GEORADIUS: {reply}");
  assert!(reply.contains("Catania"), "GEORADIUS: {reply}");

  let detailed = text(
    &run_str(
      &server,
      &mut s,
      &[
        "GEORADIUS",
        "geo",
        "15",
        "37",
        "200",
        "km",
        "WITHDIST",
        "WITHCOORD",
        "ASC",
        "COUNT",
        "1",
      ],
    )
    .await
    .0,
  );
  assert!(detailed.starts_with('*'), "detailed reply: {detailed}");

  let ro = text(
    &run_str(
      &server,
      &mut s,
      &["GEORADIUS_RO", "geo", "15", "37", "200", "km"],
    )
    .await
    .0,
  );
  assert!(ro.contains("Palermo"), "GEORADIUS_RO: {ro}");

  let by_member = text(
    &run_str(
      &server,
      &mut s,
      &["GEORADIUSBYMEMBER", "geo", "Palermo", "200", "km"],
    )
    .await
    .0,
  );
  assert!(
    by_member.contains("Catania"),
    "GEORADIUSBYMEMBER: {by_member}"
  );

  // STORE writes the destination and replies with the stored count.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["GEORADIUS", "geo", "15", "37", "200", "km", "STORE", "dst"],
    )
    .await
    .0,
    b":2\r\n"
  );
  assert!(text(&run_str(&server, &mut s, &["ZCARD", "dst"]).await.0).starts_with(':'));
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "GEORADIUS",
        "geo",
        "15",
        "37",
        "200",
        "km",
        "WITHDIST",
        "STORE",
        "dst2",
      ],
    )
    .await
    .0,
    b"-ERR STORE option in GEORADIUS is not compatible with WITHDIST, WITHHASH and WITHCOORD options\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "GEORADIUS_RO",
        "geo",
        "15",
        "37",
        "200",
        "km",
        "STORE",
        "dst"
      ],
    )
    .await
    .0,
    b"-ERR syntax error\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["GEORADIUS", "geo", "15", "37", "200", "km", "COUNT", "0"],
    )
    .await
    .0,
    b"-ERR COUNT must be > 0\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["GEORADIUS", "geo", "15", "37", "200", "km", "ANY"],
    )
    .await
    .0,
    b"-ERR the ANY argument requires COUNT argument\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["GEORADIUS", "missing", "15", "37", "200", "km"],
    )
    .await
    .0,
    b"*0\r\n"
  );

  // Wrong type fails with WRONGTYPE.
  assert_eq!(
    run_str(&server, &mut s, &["SET", "str", "v"]).await.0,
    b"+OK\r\n"
  );
  assert!(
    text(
      &run_str(
        &server,
        &mut s,
        &["GEORADIUS", "str", "15", "37", "200", "km"],
      )
      .await
      .0
    )
    .starts_with("-WRONGTYPE")
  );
}

#[hio::test]
async fn xsetid_validates_stream_bounds() {
  let server = mock_server();
  let mut s = default_session(&server, 1).await;
  assert_eq!(
    run_str(&server, &mut s, &["XADD", "st", "1-0", "f", "v"])
      .await
      .0,
    b"$3\r\n1-0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["XSETID", "st", "5-0"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["XADD", "st", "5-1", "f", "v"])
      .await
      .0,
    b"$3\r\n5-1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["XSETID", "missing", "1-0"])
      .await
      .0,
    b"-ERR no such key\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["XSETID", "st", "1-0"]).await.0,
    b"-ERR The ID specified in XSETID is smaller than the target stream top item\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["XSETID", "st", "6-0", "ENTRIESADDED", "0"],
    )
    .await
    .0,
    b"-ERR The entries_added specified in XSETID is smaller than the target stream length\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["XSETID", "st", "6-0", "ENTRIESADDED", "-1"],
    )
    .await
    .0,
    b"-ERR entries_added must be positive\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["XSETID", "st", "6-0", "MAXDELETEDID", "7-0"],
    )
    .await
    .0,
    b"-ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["XSETID", "st", "6-0", "BOGUS"])
      .await
      .0,
    b"-ERR syntax error\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["SET", "str", "v"]).await.0,
    b"+OK\r\n"
  );
  assert!(
    text(&run_str(&server, &mut s, &["XSETID", "str", "1-0"]).await.0).starts_with("-WRONGTYPE")
  );
}

#[hio::test]
async fn acl_and_multi_cover_classic_commands() {
  let server = server_from(auth(&["~allowed:*", "-@all", "+@read"]));
  let mut s = ValkeySession::new(RespVersion::Resp2, 1, [5; 16], 0);
  assert_eq!(
    run_str(&server, &mut s, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert!(
    !text(
      &run_str(&server, &mut s, &["LCS", "allowed:a", "allowed:b", "LEN"])
        .await
        .0
    )
    .starts_with("-NOPERM")
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["LCS", "allowed:a", "denied:b"])
        .await
        .0
    )
    .starts_with("-NOPERM")
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["GETSET", "allowed:k", "v"])
        .await
        .0
    )
    .starts_with("-NOPERM")
  );
  assert!(
    text(
      &run_str(
        &server,
        &mut s,
        &["GEORADIUS", "allowed:g", "15", "37", "10", "km"]
      )
      .await
      .0
    )
    .starts_with("-NOPERM")
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["XSETID", "allowed:s", "1-0"])
        .await
        .0
    )
    .starts_with("-NOPERM")
  );

  let server = mock_server();
  for cmd in [
    &["GETSET", "k", "v"][..],
    &["LCS", "a", "b", "LEN"],
    &["HSTRLEN", "h", "f"],
    &["EXPIRETIME", "k"],
    &["XSETID", "st", "1-0"],
  ] {
    let mut s = default_session(&server, 1).await;
    assert_eq!(
      run_str(&server, &mut s, &["MULTI"]).await.0,
      b"+OK\r\n",
      "MULTI for {cmd:?}"
    );
    assert_eq!(
      run_str(&server, &mut s, cmd).await.0,
      b"+QUEUED\r\n",
      "queue {cmd:?}"
    );
    let exec = text(&run_str(&server, &mut s, &["EXEC"]).await.0);
    assert!(exec.starts_with('*'), "EXEC {cmd:?}: {exec}");
  }
  let mut s = default_session(&server, 1).await;
  assert_eq!(run_str(&server, &mut s, &["MULTI"]).await.0, b"+OK\r\n");
  for cmd in [
    &["GETSET", "k", "v"][..],
    &["LCS", "a", "b", "LEN"],
    &["HSTRLEN", "h", "f"],
    &["EXPIRETIME", "k"],
    &["XSETID", "st", "1-0"],
  ] {
    assert_eq!(
      run_str(&server, &mut s, cmd).await.0,
      b"+QUEUED\r\n",
      "combined queue {cmd:?}"
    );
  }
  let exec = text(&run_str(&server, &mut s, &["EXEC"]).await.0);
  assert_eq!(exec.matches("*").count(), 1, "combined EXEC reply: {exec}");
  assert!(exec.starts_with("*5\r\n"), "combined EXEC reply: {exec}");
}
