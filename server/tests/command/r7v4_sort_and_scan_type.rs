//! Acceptance tests for `r7v4` (`SORT`/`SORT_RO`) and `r7v7` (`SCAN TYPE`).

use std::rc::Rc;

use anydb_valkey_proto::{RespFrame, RespVersion};
use anydb_valkey_server::ValkeySession;

use crate::support::{
  batch::{Metric, counting_server},
  command::{default_session, run_str, text},
  peer::decode_one,
  snapshot::{ORG, mock_server},
};

fn bulk_li(raw: &[u8]) -> Vec<Option<String>> {
  let RespFrame::Array(Some(item_li)) = decode_one(raw) else {
    panic!("expected RESP array, got {}", text(raw));
  };
  item_li
    .into_iter()
    .map(|item| match item {
      RespFrame::Bulk(Some(val)) => Some(String::from_utf8_lossy(val).into_owned()),
      RespFrame::Bulk(None) | RespFrame::Null => None,
      other => panic!("unexpected element {other:?}"),
    })
    .collect()
}

fn some_li(values: &[&str]) -> Vec<Option<String>> {
  values.iter().map(|v| Some((*v).to_owned())).collect()
}

#[hio::test]
async fn sort_list_set_zset_alpha_desc_limit_and_wrongtype() {
  let server = mock_server();
  let mut s = default_session(&server, 1).await;

  // Missing key returns empty array.
  let (out, _) = run_str(&server, &mut s, &["SORT", "missing:k"]).await;
  assert_eq!(out, b"*0\r\n");

  // List numeric, DESC, ALPHA, LIMIT.
  let (out, _) = run_str(&server, &mut s, &["RPUSH", "nums", "10", "2", "-5", "2.5"]).await;
  assert_eq!(out, b":4\r\n");
  let (out, _) = run_str(&server, &mut s, &["SORT", "nums"]).await;
  assert_eq!(bulk_li(&out), some_li(&["-5", "2", "2.5", "10"]));
  let (out, _) = run_str(&server, &mut s, &["SORT", "nums", "DESC"]).await;
  assert_eq!(bulk_li(&out), some_li(&["10", "2.5", "2", "-5"]));
  let (out, _) = run_str(&server, &mut s, &["SORT", "nums", "ALPHA"]).await;
  assert_eq!(bulk_li(&out), some_li(&["-5", "10", "2", "2.5"]));
  let (out, _) = run_str(&server, &mut s, &["SORT", "nums", "LIMIT", "1", "2"]).await;
  assert_eq!(bulk_li(&out), some_li(&["2", "2.5"]));
  let (out, _) = run_str(&server, &mut s, &["SORT", "nums", "LIMIT", "-3", "-1"]).await;
  assert_eq!(bulk_li(&out), some_li(&["-5", "2", "2.5", "10"]));
  let (out, _) = run_str(&server, &mut s, &["SORT", "nums", "LIMIT", "0", "0"]).await;
  assert_eq!(out, b"*0\r\n");

  // Set and ZSet sorting.
  let (out, _) = run_str(&server, &mut s, &["SADD", "myset", "30", "4", "100"]).await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_str(&server, &mut s, &["SORT", "myset"]).await;
  assert_eq!(bulk_li(&out), some_li(&["4", "30", "100"]));
  let (out, _) = run_str(&server, &mut s, &["SORT", "myset", "ALPHA", "DESC"]).await;
  assert_eq!(bulk_li(&out), some_li(&["4", "30", "100"]));

  let (out, _) = run_str(
    &server,
    &mut s,
    &["ZADD", "myzset", "99", "b", "1", "c", "5", "a"],
  )
  .await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_str(&server, &mut s, &["SORT", "myzset", "ALPHA"]).await;
  assert_eq!(bulk_li(&out), some_li(&["a", "b", "c"]));

  // WRONGTYPE on string and hash.
  assert_eq!(
    run_str(&server, &mut s, &["SET", "strk", "1"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["HSET", "hashk", "f", "1"])
      .await
      .0,
    b":1\r\n"
  );
  assert!(text(&run_str(&server, &mut s, &["SORT", "strk"]).await.0).starts_with("-WRONGTYPE"));
  assert!(text(&run_str(&server, &mut s, &["SORT", "hashk"]).await.0).starts_with("-WRONGTYPE"));

  // Non-numeric error.
  assert_eq!(
    run_str(&server, &mut s, &["RPUSH", "words", "b", "a"])
      .await
      .0,
    b":2\r\n"
  );
  let (err, _) = run_str(&server, &mut s, &["SORT", "words"]).await;
  assert!(
    text(&err).contains("converted into double"),
    "got {}",
    text(&err)
  );
}

#[hio::test]
async fn sort_by_get_and_store_overwrite_and_ttl_clear() {
  let server = mock_server();
  let mut s = default_session(&server, 1).await;

  assert_eq!(
    run_str(&server, &mut s, &["RPUSH", "uids", "1", "2", "3"])
      .await
      .0,
    b":3\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["MSET", "w:1", "30", "w:2", "10", "w:3", "20"]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["HSET", "u:1", "name", "alice", "score", "5"]
    )
    .await
    .0,
    b":2\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["HSET", "u:2", "name", "bob", "score", "9"]
    )
    .await
    .0,
    b":2\r\n"
  );
  // u:3 intentionally missing `score` (defaults to 0) and `name` (nil vs "" in STORE).

  // BY external string key + GET # and hash field.
  let (out, _) = run_str(
    &server,
    &mut s,
    &["SORT", "uids", "BY", "w:*", "GET", "#", "GET", "u:*->name"],
  )
  .await;
  assert_eq!(
    bulk_li(&out),
    vec![
      Some("2".to_owned()),
      Some("bob".to_owned()),
      Some("3".to_owned()),
      None,
      Some("1".to_owned()),
      Some("alice".to_owned()),
    ]
  );

  // BY external hash field + DESC.
  let (out, _) = run_str(
    &server,
    &mut s,
    &["SORT", "uids", "BY", "u:*->score", "DESC", "GET", "#"],
  )
  .await;
  assert_eq!(bulk_li(&out), some_li(&["2", "1", "3"]));

  // STORE overwrites existing key with TTL, clears TTL, and turns missing GETs into "".
  assert_eq!(
    run_str(&server, &mut s, &["SET", "dst:out", "stale", "PX", "60000"])
      .await
      .0,
    b"+OK\r\n"
  );
  let (out, _) = run_str(
    &server,
    &mut s,
    &[
      "SORT",
      "uids",
      "BY",
      "w:*",
      "GET",
      "#",
      "GET",
      "u:*->name",
      "STORE",
      "dst:out",
    ],
  )
  .await;
  assert_eq!(out, b":6\r\n");
  assert_eq!(
    run_str(&server, &mut s, &["PTTL", "dst:out"]).await.0,
    b":-1\r\n"
  );
  assert_eq!(
    bulk_li(
      &run_str(&server, &mut s, &["LRANGE", "dst:out", "0", "-1"])
        .await
        .0
    ),
    some_li(&["2", "bob", "3", "", "1", "alice"])
  );

  // STORE with empty result deletes existing destination and returns :0.
  let (out, _) = run_str(
    &server,
    &mut s,
    &["SORT", "missing:src", "STORE", "dst:out"],
  )
  .await;
  assert_eq!(out, b":0\r\n");
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "dst:out"]).await.0,
    b":0\r\n"
  );
}

#[hio::test]
async fn sort_ro_acl_and_lua_readonly_gating() {
  let server = mock_server();
  let mut admin = default_session(&server, 1).await;
  assert_eq!(
    run_str(&server, &mut admin, &["RPUSH", "app:items", "3", "1", "2"])
      .await
      .0,
    b":3\r\n"
  );
  assert_eq!(
    run_str(&server, &mut admin, &["SADD", "app:set", "c", "a", "b"])
      .await
      .0,
    b":3\r\n"
  );

  // SORT_RO succeeds without STORE, rejects STORE.
  let (out, _) = run_str(&server, &mut admin, &["SORT_RO", "app:items"]).await;
  assert_eq!(bulk_li(&out), some_li(&["1", "2", "3"]));
  let (err, _) = run_str(
    &server,
    &mut admin,
    &["SORT_RO", "app:items", "STORE", "app:dst"],
  )
  .await;
  assert!(text(&err).starts_with("-ERR"), "got {}", text(&err));

  // ACL user with `%R~*` allows SORT (read-only) & SORT_RO, denies SORT ... STORE.
  assert_eq!(
    run_str(
      &server,
      &mut admin,
      &[
        "ACL", "SETUSER", "ro_user", "reset", "on", "nopass", "+@all", "%R~*", "alldbs"
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  let mut ro = ValkeySession::new(RespVersion::Resp2, 2, [2; 16], 0);
  assert_eq!(
    run_str(&server, &mut ro, &["AUTH", &format!("ro_user@{ORG}"), ""])
      .await
      .0,
    b"+OK\r\n"
  );
  let (out, _) = run_str(&server, &mut ro, &["SORT_RO", "app:items"]).await;
  assert_eq!(bulk_li(&out), some_li(&["1", "2", "3"]));
  // Distinct weights prove the reader can access the external sort keys.
  assert_eq!(
    run_str(
      &server,
      &mut admin,
      &["MSET", "w:3", "1", "w:1", "2", "w:2", "3"]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  let (out, _) = run_str(&server, &mut ro, &["SORT", "app:items", "BY", "w:*"]).await;
  assert_eq!(bulk_li(&out), some_li(&["3", "1", "2"]));
  let (err, _) = run_str(&server, &mut ro, &["SORT", "app:items", "STORE", "app:dst"]).await;
  assert!(text(&err).starts_with("-NOPERM"), "got {}", text(&err));

  // ACL user scoped to `~app:*` allows `BY nosort GET #`, denies `BY ext:*` and `GET other:*`.
  assert_eq!(
    run_str(
      &server,
      &mut admin,
      &[
        "ACL", "SETUSER", "scoped", "reset", "on", "nopass", "+@all", "~app:*", "alldbs"
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  let mut scoped = ValkeySession::new(RespVersion::Resp2, 3, [3; 16], 0);
  assert_eq!(
    run_str(
      &server,
      &mut scoped,
      &["AUTH", &format!("scoped@{ORG}"), ""]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  let (out, _) = run_str(
    &server,
    &mut scoped,
    &["SORT", "app:items", "BY", "nosort", "GET", "#"],
  )
  .await;
  assert_eq!(bulk_li(&out), some_li(&["3", "1", "2"]));
  let (err, _) = run_str(&server, &mut scoped, &["SORT", "app:items", "BY", "ext:*"]).await;
  assert!(text(&err).starts_with("-NOPERM"), "got {}", text(&err));
  let (err, _) = run_str(
    &server,
    &mut scoped,
    &["SORT", "app:items", "GET", "other:*"],
  )
  .await;
  assert!(text(&err).starts_with("-NOPERM"), "got {}", text(&err));
  let (err, _) = run_str(
    &server,
    &mut scoped,
    &["SORT", "app:items", "STORE", "other:dst"],
  )
  .await;
  assert!(text(&err).starts_with("-NOPERM"), "got {}", text(&err));

  // Valkey classifies SORT as a write even without STORE in read-only scripts.
  let (err, _) = run_str(
    &server,
    &mut admin,
    &[
      "EVAL_RO",
      "return redis.call('SORT', KEYS[1])",
      "1",
      "app:items",
    ],
  )
  .await;
  assert!(
    text(&err).contains("Write commands are not allowed"),
    "got {}",
    text(&err)
  );
  let (out, _) = run_str(
    &server,
    &mut admin,
    &[
      "EVAL_RO",
      "return redis.call('SORT_RO', KEYS[1], 'ALPHA')",
      "1",
      "app:set",
    ],
  )
  .await;
  assert_eq!(bulk_li(&out), some_li(&["a", "b", "c"]));
  let (out, _) = run_str(
    &server,
    &mut admin,
    &[
      "EVAL_RO",
      "return redis.call('SORT_RO', KEYS[1])",
      "1",
      "app:items",
    ],
  )
  .await;
  assert_eq!(bulk_li(&out), some_li(&["1", "2", "3"]));
  let (err, _) = run_str(
    &server,
    &mut admin,
    &[
      "EVAL_RO",
      "return redis.call('SORT', KEYS[1], 'STORE', KEYS[2])",
      "2",
      "app:items",
      "app:dst",
    ],
  )
  .await;
  assert!(
    text(&err).contains("Write commands are not allowed"),
    "got {}",
    text(&err)
  );
}

#[hio::test]
async fn scan_type_validates_unknown_names_and_batches_in_snapshot() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let mut s = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  assert_eq!(
    run_str(&server, &mut s, &["AUTH", "alice@acme", "secret"])
      .await
      .0,
    b"+OK\r\n"
  );

  // Seed diverse Valkey types.
  for i in 0..20_u32 {
    assert_eq!(
      run_str(&server, &mut s, &["SET", &format!("k:str:{i}"), "v"])
        .await
        .0,
      b"+OK\r\n"
    );
    assert_eq!(
      run_str(&server, &mut s, &["HSET", &format!("k:hash:{i}"), "f", "v"])
        .await
        .0,
      b":1\r\n"
    );
    assert_eq!(
      run_str(&server, &mut s, &["SADD", &format!("k:set:{i}"), "m"])
        .await
        .0,
      b":1\r\n"
    );
  }
  assert_eq!(
    run_str(&server, &mut s, &["ZADD", "k:zset:0", "1", "m"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["RPUSH", "k:list:0", "x"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["XADD", "k:stream:0", "*", "a", "1"])
      .await
      .0[0],
    b'$'
  );
  assert_eq!(
    run_str(&server, &mut s, &["JSON.SET", "k:json:0", "$", "{\"a\":1}"])
      .await
      .0,
    b"+OK\r\n"
  );

  // Unknown type names fail immediately with an explicit error and zero storage reads.
  metric.reset();
  for bad in ["nonexistent", "zset2", "list_bad", "string_typo"] {
    let (err, _) = run_str(&server, &mut s, &["SCAN", "0", "TYPE", bad]).await;
    let msg = text(&err);
    assert!(
      msg.starts_with("-ERR unknown type name"),
      "expected unknown type name error for {bad}, got {msg}"
    );
  }
  assert_eq!(metric.get_call.get(), 0);
  assert_eq!(metric.scan_call.get(), 0);

  // Valid TYPE filters across snapshot with ZERO per-key `type_of` GET RPCs.
  metric.reset();
  let (out, _) = run_str(
    &server,
    &mut s,
    &["SCAN", "0", "TYPE", "HASH", "COUNT", "200"],
  )
  .await;
  assert_eq!(
    metric.get_call.get(),
    0,
    "SCAN TYPE must filter in snapshot without per-key GET calls"
  );
  assert_eq!(metric.scan_call.get(), 1);
  let RespFrame::Array(Some(top)) = decode_one(&out) else {
    panic!("expected SCAN array reply");
  };
  assert_eq!(top[0], RespFrame::Bulk(Some(b"0")));
  let RespFrame::Array(Some(key_li)) = &top[1] else {
    panic!("expected key array");
  };
  assert_eq!(key_li.len(), 20);
  for item in key_li {
    let RespFrame::Bulk(Some(key)) = item else {
      panic!("expected bulk key");
    };
    assert!(key.starts_with(b"k:hash:"));
  }

  // Case-insensitive `rejson-rl` type works cleanly.
  let (out, _) = run_str(
    &server,
    &mut s,
    &["SCAN", "0", "TYPE", "rejson-rl", "COUNT", "200"],
  )
  .await;
  let RespFrame::Array(Some(top)) = decode_one(&out) else {
    panic!("expected SCAN array reply");
  };
  let RespFrame::Array(Some(json_li)) = &top[1] else {
    panic!("expected json key array");
  };
  assert_eq!(json_li, &[RespFrame::Bulk(Some(b"k:json:0"))]);
}
