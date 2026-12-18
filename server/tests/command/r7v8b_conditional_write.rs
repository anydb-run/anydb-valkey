//! Integration tests for `r7v8b` Valkey 9.x conditional write and batch conditional commands.

use std::rc::Rc;

use anydb_valkey_proto::{RespFrame, RespVersion};
use anydb_valkey_server::ValkeySession;

use crate::support::{
  cluster::{attach, new_cluster, org_store},
  command::{default_session, run_str, text},
  peer::decode_one,
  snapshot::{mock_server, seeded_auth},
};

fn arr_li(raw: &[u8]) -> Vec<RespFrame<'_>> {
  let RespFrame::Array(Some(item_li)) = decode_one(raw) else {
    panic!("expected RESP array, got {}", text(raw));
  };
  item_li
}

fn bulk_li(raw: &[u8]) -> Vec<Option<String>> {
  arr_li(raw)
    .into_iter()
    .map(|item| match item {
      RespFrame::Bulk(Some(val)) => Some(String::from_utf8_lossy(val).into_owned()),
      RespFrame::Bulk(None) | RespFrame::Null => None,
      other => panic!("unexpected array element {other:?}"),
    })
    .collect()
}

fn int_reply(raw: &[u8]) -> i64 {
  let RespFrame::Integer(val) = decode_one(raw) else {
    panic!("expected integer, got {}", text(raw));
  };
  val
}

#[hio::test]
async fn set_ifeq_and_ifne_semantics_ttl_get_wrongtype_and_errors() {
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

  // Missing key: IFEQ fails, IFNE succeeds.
  assert_eq!(
    run_str(&server, &mut s, &["SET", "s:k", "v1", "IFEQ", "v0"])
      .await
      .0,
    b"$-1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["SET", "s:k", "v1", "IFEQ", "v0", "GET"])
      .await
      .0,
    b"$-1\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["SET", "s:k", "v1", "IFNE", "v0", "EX", "10"]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert!(int_reply(&run_str(&server, &mut s, &["TTL", "s:k"]).await.0) > 0);

  // Mismatch with GET returns old value without overwriting.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["SET", "s:k", "v2", "IFEQ", "wrong", "GET"]
    )
    .await
    .0,
    b"$2\r\nv1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "s:k"]).await.0,
    b"$2\r\nv1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["SET", "s:k", "v2", "IFNE", "v1"])
      .await
      .0,
    b"$-1\r\n"
  );

  // Match with KEEPTTL preserves existing TTL.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["SET", "s:k", "v2", "IFEQ", "v1", "GET", "KEEPTTL"]
    )
    .await
    .0,
    b"$2\r\nv1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "s:k"]).await.0,
    b"$2\r\nv2\r\n"
  );
  assert!(int_reply(&run_str(&server, &mut s, &["TTL", "s:k"]).await.0) > 0);

  // IFNE match updates value and TTL.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["SET", "s:k", "v3", "IFNE", "v1", "PX", "500"]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  cluster.advance_physical_ms(600);
  assert_eq!(
    run_str(&server, &mut s, &["GET", "s:k"]).await.0,
    b"$-1\r\n"
  );

  // WRONGTYPE on non-string key.
  assert_eq!(
    run_str(&server, &mut s, &["HSET", "s:hash", "f", "1"])
      .await
      .0,
    b":1\r\n"
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["SET", "s:hash", "x", "IFEQ", "y"])
        .await
        .0
    )
    .starts_with("-WRONGTYPE")
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["SET", "s:hash", "x", "IFNE", "y"])
        .await
        .0
    )
    .starts_with("-WRONGTYPE")
  );

  // Mutually exclusive / malformed options.
  for bad in [
    &["SET", "s:k", "v", "NX", "IFEQ", "a"][..],
    &["SET", "s:k", "v", "XX", "IFNE", "a"][..],
    &["SET", "s:k", "v", "IFEQ", "a", "IFNE", "b"][..],
    &["SET", "s:k", "v", "IFEQ", "a", "IFEQ", "a"][..],
    &["SET", "s:k", "v", "IFEQ"][..],
    &["SET", "s:k", "v", "KEEPTTL", "EX", "5"][..],
    &["SET", "s:k", "v", "EX", "5", "PX", "10"][..],
  ] {
    assert_eq!(
      run_str(&server, &mut s, bad).await.0,
      b"-ERR syntax error\r\n",
      "expected syntax error for {bad:?}"
    );
  }
}

#[hio::test]
async fn msetex_atomicity_nx_xx_keepttl_and_errors() {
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

  // XX fails if any key is missing, leaving nothing created.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["MSETEX", "2", "m:1", "a", "m:2", "b", "XX"]
    )
    .await
    .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "m:1", "m:2"]).await.0,
    b":0\r\n"
  );

  // NX succeeds when all missing, sets TTL atomically.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["MSETEX", "2", "m:1", "a", "m:2", "b", "NX", "PX", "2000"]
    )
    .await
    .0,
    b":1\r\n"
  );
  assert_eq!(
    bulk_li(&run_str(&server, &mut s, &["MGET", "m:1", "m:2"]).await.0),
    vec![Some("a".to_owned()), Some("b".to_owned())]
  );
  assert!(int_reply(&run_str(&server, &mut s, &["PTTL", "m:1"]).await.0) > 0);
  assert!(int_reply(&run_str(&server, &mut s, &["PTTL", "m:2"]).await.0) > 0);

  // NX fails atomically if at least one key exists; m:3 must not be written.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["MSETEX", "2", "m:1", "new1", "m:3", "c", "NX"]
    )
    .await
    .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "m:1"]).await.0,
    b"$1\r\na\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "m:3"]).await.0,
    b":0\r\n"
  );

  // XX + KEEPTTL succeeds when all keys exist and preserves TTL.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["MSETEX", "2", "m:1", "a2", "m:2", "b2", "XX", "KEEPTTL"]
    )
    .await
    .0,
    b":1\r\n"
  );
  assert!(int_reply(&run_str(&server, &mut s, &["PTTL", "m:1"]).await.0) > 0);
  cluster.advance_physical_ms(2500);
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "m:1", "m:2"]).await.0,
    b":0\r\n"
  );

  // Validation errors.
  assert!(
    text(&run_str(&server, &mut s, &["MSETEX", "0", "k", "v"]).await.0).contains("invalid numkeys")
  );
  assert_eq!(
    run_str(&server, &mut s, &["MSETEX", "2", "k", "v"]).await.0,
    b"-ERR syntax error\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["MSETEX", "1", "k", "v", "NX", "XX"])
      .await
      .0,
    b"-ERR syntax error\r\n"
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["MSETEX", "1", "k", "v", "EX", "0"])
        .await
        .0
    )
    .contains("invalid expire time in 'msetex'")
  );
}

#[hio::test]
async fn delex_and_delifeq_semantics() {
  let server = mock_server();
  let mut s = default_session(&server, 1).await;

  // Missing key returns 0 for both IFEQ and IFNE.
  assert_eq!(
    run_str(&server, &mut s, &["DELIFEQ", "d:missing", "x"])
      .await
      .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["DELEX", "d:missing", "IFNE", "x"])
      .await
      .0,
    b":0\r\n"
  );

  assert_eq!(
    run_str(&server, &mut s, &["SET", "d:k", "alpha"]).await.0,
    b"+OK\r\n"
  );
  // Mismatch returns 0 and preserves key.
  assert_eq!(
    run_str(&server, &mut s, &["DELIFEQ", "d:k", "beta"])
      .await
      .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["DELEX", "d:k", "IFNE", "alpha"])
      .await
      .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "d:k"]).await.0,
    b":1\r\n"
  );

  // Match deletes key and returns 1.
  assert_eq!(
    run_str(&server, &mut s, &["DELIFEQ", "d:k", "alpha"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "d:k"]).await.0,
    b":0\r\n"
  );

  assert_eq!(
    run_str(&server, &mut s, &["SET", "d:k2", "alpha"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["DELEX", "d:k2", "IFNE", "beta"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "d:k2"]).await.0,
    b":0\r\n"
  );

  // WRONGTYPE on non-string key.
  assert_eq!(
    run_str(&server, &mut s, &["RPUSH", "d:list", "a"]).await.0,
    b":1\r\n"
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["DELEX", "d:list", "IFEQ", "a"])
        .await
        .0
    )
    .starts_with("-WRONGTYPE")
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["DELIFEQ", "d:list", "a"])
        .await
        .0
    )
    .starts_with("-WRONGTYPE")
  );
  assert_eq!(
    run_str(&server, &mut s, &["DELEX", "d:list", "NX", "a"])
      .await
      .0,
    b"-ERR syntax error\r\n"
  );
}

#[hio::test]
async fn increx_int_float_bounds_saturate_enx_and_persist() {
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

  // XX on missing key returns [0, 0] and does not create key.
  assert_eq!(
    run_str(&server, &mut s, &["INCREX", "i:k", "XX"]).await.0,
    b"*2\r\n:0\r\n:0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "i:k"]).await.0,
    b":0\r\n"
  );

  // NX creates key with default +1 and EX.
  assert_eq!(
    run_str(&server, &mut s, &["INCREX", "i:k", "NX", "EX", "10"])
      .await
      .0,
    b"*2\r\n:1\r\n:1\r\n"
  );
  let ttl1 = int_reply(&run_str(&server, &mut s, &["TTL", "i:k"]).await.0);
  assert!(ttl1 > 0);

  // NX on existing key returns [1, 0].
  assert_eq!(
    run_str(&server, &mut s, &["INCREX", "i:k", "NX", "BYINT", "5"])
      .await
      .0,
    b"*2\r\n:1\r\n:0\r\n"
  );

  // ENX skips TTL update because key already has a TTL.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["INCREX", "i:k", "BYINT", "4", "EX", "1000", "ENX"]
    )
    .await
    .0,
    b"*2\r\n:5\r\n:4\r\n"
  );
  assert!(int_reply(&run_str(&server, &mut s, &["TTL", "i:k"]).await.0) <= 10);

  // PERSIST clears TTL, then ENX sets new TTL.
  assert_eq!(
    run_str(&server, &mut s, &["INCREX", "i:k", "PERSIST", "BYINT", "1"])
      .await
      .0,
    b"*2\r\n:6\r\n:1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["TTL", "i:k"]).await.0,
    b":-1\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["INCREX", "i:k", "EX", "50", "ENX", "BYINT", "2"]
    )
    .await
    .0,
    b"*2\r\n:8\r\n:2\r\n"
  );
  assert!(int_reply(&run_str(&server, &mut s, &["TTL", "i:k"]).await.0) > 10);

  // UBOUND without SATURATE rejects and returns [8, 0]; with SATURATE clamps to 10.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["INCREX", "i:k", "BYINT", "5", "UBOUND", "10"]
    )
    .await
    .0,
    b"*2\r\n:8\r\n:0\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["INCREX", "i:k", "BYINT", "5", "UBOUND", "10", "SATURATE"]
    )
    .await
    .0,
    b"*2\r\n:10\r\n:2\r\n"
  );

  // Float mode + LBOUND + SATURATE.
  assert_eq!(
    bulk_li(
      &run_str(
        &server,
        &mut s,
        &["INCREX", "i:f", "BYFLOAT", "2.5", "UBOUND", "5.0"]
      )
      .await
      .0
    ),
    vec![Some("2.5".to_owned()), Some("2.5".to_owned())]
  );
  assert_eq!(
    bulk_li(
      &run_str(
        &server,
        &mut s,
        &[
          "INCREX", "i:f", "BYFLOAT", "-10", "LBOUND", "0.5", "SATURATE"
        ]
      )
      .await
      .0
    ),
    vec![Some("0.5".to_owned()), Some("-2".to_owned())]
  );

  // Errors: ENX without expiry, LBOUND > UBOUND, WRONGTYPE.
  assert!(
    text(&run_str(&server, &mut s, &["INCREX", "i:k", "ENX"]).await.0)
      .contains("ENX flag requires an expiration")
  );
  assert!(
    text(
      &run_str(
        &server,
        &mut s,
        &["INCREX", "i:k", "LBOUND", "10", "UBOUND", "5"]
      )
      .await
      .0
    )
    .contains("LBOUND can't be greater than UBOUND")
  );
  assert_eq!(
    run_str(&server, &mut s, &["SADD", "i:set", "a"]).await.0,
    b":1\r\n"
  );
  assert!(text(&run_str(&server, &mut s, &["INCREX", "i:set"]).await.0).starts_with("-WRONGTYPE"));
}

#[hio::test]
async fn hsetex_hgetex_hgetdel_inline_and_external_hashes() {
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

  // HSETEX XX / FXX on missing key returns 0.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["HSETEX", "h:1", "XX", "FIELDS", "1", "f1", "v1"]
    )
    .await
    .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["HSETEX", "h:1", "FXX", "FIELDS", "1", "f1", "v1"]
    )
    .await
    .0,
    b":0\r\n"
  );

  // HSETEX NX with PX sets fields and TTLs.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "HSETEX", "h:1", "NX", "PX", "1000", "FIELDS", "2", "f1", "v1", "f2", "v2"
      ]
    )
    .await
    .0,
    b":1\r\n"
  );
  assert!(matches!(
    arr_li(
      &run_str(&server, &mut s, &["HPTTL", "h:1", "FIELDS", "1", "f1"])
        .await
        .0
    )[0],
    RespFrame::Integer(ttl) if ttl > 0
  ));

  // FNX fails if any field exists; FXX succeeds if all exist; KEEPTTL preserves TTL.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["HSETEX", "h:1", "FNX", "FIELDS", "2", "f1", "x", "f3", "v3"]
    )
    .await
    .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "HSETEX", "h:1", "XX", "FXX", "KEEPTTL", "FIELDS", "1", "f1", "v1b"
      ]
    )
    .await
    .0,
    b":1\r\n"
  );
  assert!(matches!(
    arr_li(
      &run_str(&server, &mut s, &["HPTTL", "h:1", "FIELDS", "1", "f1"])
        .await
        .0
    )[0],
    RespFrame::Integer(ttl) if ttl > 0
  ));

  // HGETEX PERSIST removes field TTL, HGETEX EX 0 expires immediately.
  assert_eq!(
    bulk_li(
      &run_str(
        &server,
        &mut s,
        &["HGETEX", "h:1", "PERSIST", "FIELDS", "2", "f1", "missing"]
      )
      .await
      .0
    ),
    vec![Some("v1b".to_owned()), None]
  );
  assert_eq!(
    run_str(&server, &mut s, &["HTTL", "h:1", "FIELDS", "1", "f1"])
      .await
      .0,
    b"*1\r\n:-1\r\n"
  );
  assert_eq!(
    bulk_li(
      &run_str(
        &server,
        &mut s,
        &["HGETEX", "h:1", "EX", "0", "FIELDS", "2", "f1", "f1"]
      )
      .await
      .0
    ),
    vec![Some("v1b".to_owned()), None]
  );
  assert_eq!(
    run_str(&server, &mut s, &["HGET", "h:1", "f1"]).await.0,
    b"$-1\r\n"
  );

  // HGETDEL reads & deletes in order and deletes empty hash key.
  assert_eq!(
    bulk_li(
      &run_str(
        &server,
        &mut s,
        &["HGETDEL", "h:1", "FIELDS", "2", "f2", "f2"]
      )
      .await
      .0
    ),
    vec![Some("v2".to_owned()), None]
  );
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "h:1"]).await.0,
    b":0\r\n"
  );

  // External hash (> INLINE_MAX_ITEMS = 64) exercises external row path.
  let mut hset_args: Vec<String> = vec![
    "HSETEX".into(),
    "h:big".into(),
    "EX".into(),
    "30".into(),
    "FIELDS".into(),
    "70".into(),
  ];
  for idx in 0..70 {
    hset_args.push(format!("f{idx}"));
    hset_args.push(format!("val{idx}"));
  }
  let refs: Vec<&str> = hset_args.iter().map(String::as_str).collect();
  assert_eq!(run_str(&server, &mut s, &refs).await.0, b":1\r\n");
  assert_eq!(
    run_str(&server, &mut s, &["HLEN", "h:big"]).await.0,
    b":70\r\n"
  );
  assert_eq!(
    bulk_li(
      &run_str(
        &server,
        &mut s,
        &["HGETEX", "h:big", "PERSIST", "FIELDS", "2", "f0", "f69"]
      )
      .await
      .0
    ),
    vec![Some("val0".to_owned()), Some("val69".to_owned())]
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["HTTL", "h:big", "FIELDS", "2", "f0", "f1"]
    )
    .await
    .0,
    b"*2\r\n:-1\r\n:30\r\n"
  );
  assert_eq!(
    bulk_li(
      &run_str(
        &server,
        &mut s,
        &["HGETDEL", "h:big", "FIELDS", "2", "f0", "f69"]
      )
      .await
      .0
    ),
    vec![Some("val0".to_owned()), Some("val69".to_owned())]
  );
  assert_eq!(
    run_str(&server, &mut s, &["HLEN", "h:big"]).await.0,
    b":68\r\n"
  );

  // WRONGTYPE on string key.
  assert_eq!(
    run_str(&server, &mut s, &["SET", "h:str", "abc"]).await.0,
    b"+OK\r\n"
  );
  for cmd in [
    &["HSETEX", "h:str", "FIELDS", "1", "f", "v"][..],
    &["HGETEX", "h:str", "FIELDS", "1", "f"][..],
    &["HGETDEL", "h:str", "FIELDS", "1", "f"][..],
  ] {
    assert!(
      text(&run_str(&server, &mut s, cmd).await.0).starts_with("-WRONGTYPE"),
      "expected WRONGTYPE for {cmd:?}"
    );
  }
}

#[hio::test]
async fn lua_multi_and_acl_compatibility_for_conditional_writes() {
  let server = mock_server();
  let mut s = default_session(&server, 1).await;

  // MULTI/EXEC executes conditional writes atomically.
  assert_eq!(
    run_str(&server, &mut s, &["SET", "tx:k", "init"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(run_str(&server, &mut s, &["MULTI"]).await.0, b"+OK\r\n");
  assert_eq!(
    run_str(&server, &mut s, &["SET", "tx:k", "next", "IFEQ", "init"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["DELIFEQ", "tx:k", "next"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["INCREX", "tx:cnt", "BYINT", "5"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  let exec = run_str(&server, &mut s, &["EXEC"]).await.0;
  assert_eq!(arr_li(&exec).len(), 3);
  assert_eq!(
    run_str(&server, &mut s, &["EXISTS", "tx:k"]).await.0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["GET", "tx:cnt"]).await.0,
    b"$1\r\n5\r\n"
  );

  // Lua EVAL can invoke conditional writes; EVAL_RO rejects them as write commands.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "EVAL",
        "return redis.call('MSETEX', 2, 'lua:a', '1', 'lua:b', '2', 'NX')",
        "0"
      ]
    )
    .await
    .0,
    b":1\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "EVAL",
        "return redis.call('DELEX', 'lua:a', 'IFEQ', '1')",
        "0"
      ]
    )
    .await
    .0,
    b":1\r\n"
  );
  for write_cmd in [
    &["EVAL_RO", "return redis.call('MSETEX', 1, 'k', 'v')", "0"][..],
    &[
      "EVAL_RO",
      "return redis.call('DELEX', 'k', 'IFEQ', 'v')",
      "0",
    ][..],
    &["EVAL_RO", "return redis.call('DELIFEQ', 'k', 'v')", "0"][..],
    &["EVAL_RO", "return redis.call('INCREX', 'k')", "0"][..],
    &[
      "EVAL_RO",
      "return redis.call('HSETEX', 'h', 'FIELDS', 1, 'f', 'v')",
      "0",
    ][..],
    &[
      "EVAL_RO",
      "return redis.call('HGETEX', 'h', 'FIELDS', 1, 'f')",
      "0",
    ][..],
    &[
      "EVAL_RO",
      "return redis.call('HGETDEL', 'h', 'FIELDS', 1, 'f')",
      "0",
    ][..],
  ] {
    let reply = text(&run_str(&server, &mut s, write_cmd).await.0);
    assert!(
      reply.contains("Write commands are not allowed"),
      "EVAL_RO must reject {write_cmd:?}, got {reply}"
    );
  }

  // ACL key-spec check for MSETEX (KeyNum step=2) and DELEX.
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &[
        "ACL",
        "SETUSER",
        "cond_user",
        "on",
        ">pw",
        "~ok:*",
        "+@write"
      ]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut s, &["AUTH", "cond_user", "pw"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(
      &server,
      &mut s,
      &["MSETEX", "2", "ok:1", "v1", "ok:2", "v2", "EX", "10"]
    )
    .await
    .0,
    b":1\r\n"
  );
  assert!(
    text(
      &run_str(
        &server,
        &mut s,
        &["MSETEX", "2", "ok:3", "v3", "secret:1", "bad"]
      )
      .await
      .0
    )
    .starts_with("-NOPERM")
  );
  assert!(
    text(
      &run_str(&server, &mut s, &["DELEX", "secret:1", "IFEQ", "x"])
        .await
        .0
    )
    .starts_with("-NOPERM")
  );
}
