//! Protocol regressions for blocking timeouts, zset, geo, pop and COUNT parsing.

use crate::support::{
  command::{default_session, run_str, text},
  snapshot::mock_server,
};

#[hio::test]
async fn blocking_commands_reject_non_finite_timeouts() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  for cmd in [
    &["BLPOP", "k", "inf"][..],
    &["BRPOP", "k", "+inf"][..],
    &["BZPOPMIN", "k", "1e30"][..],
    &["BLMPOP", "inf", "1", "k", "LEFT"][..],
  ] {
    let (out, _) = run_str(&server, &mut session, cmd).await;
    assert!(
      text(&out).starts_with("-ERR timeout is not a float or out of range"),
      "{cmd:?} must be rejected without panicking, got {}",
      text(&out)
    );
  }
}

#[hio::test]
async fn zrevrange_accepts_with_scores() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["ZADD", "z", "1", "a", "2", "b"]).await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZREVRANGE", "z", "0", "-1", "WITHSCORES"],
  )
  .await;
  assert_eq!(
    text(&out),
    "*4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\na\r\n$1\r\n1\r\n"
  );
}

#[hio::test]
async fn geosearch_without_options_returns_flat_members() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "GEOADD",
      "geo",
      "13.361389",
      "38.115556",
      "Palermo",
      "15.087269",
      "37.502669",
      "Catania",
    ],
  )
  .await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "GEOSEARCH",
      "geo",
      "FROMMEMBER",
      "Palermo",
      "BYRADIUS",
      "200",
      "km",
      "ASC",
    ],
  )
  .await;
  assert_eq!(text(&out), "*2\r\n$7\r\nPalermo\r\n$7\r\nCatania\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "GEOSEARCH",
      "geo",
      "FROMMEMBER",
      "Palermo",
      "BYRADIUS",
      "200",
      "km",
      "ASC",
      "WITHDIST",
    ],
  )
  .await;
  assert!(
    text(&out).starts_with("*2\r\n*2\r\n$7\r\nPalermo\r\n"),
    "WITHDIST keeps the nested form, got {}",
    text(&out)
  );
}

#[hio::test]
async fn zmpop_uses_nested_pair_reply() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["ZADD", "z", "1", "a", "2", "b"]).await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_str(&server, &mut session, &["ZMPOP", "1", "z", "MIN"]).await;
  assert_eq!(
    text(&out),
    "*2\r\n$1\r\nz\r\n*1\r\n*2\r\n$1\r\na\r\n$1\r\n1\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["ZMPOP", "1", "z", "MIN"]).await;
  assert_eq!(out, b"*2\r\n$1\r\nz\r\n*1\r\n*2\r\n$1\r\nb\r\n$1\r\n2\r\n");
  let (out, _) = run_str(&server, &mut session, &["ZMPOP", "1", "z", "MIN"]).await;
  assert_eq!(out, b"$-1\r\n");
}

#[hio::test]
async fn zintercard_rejects_negative_and_non_integer_limits() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["ZADD", "a", "1", "x", "2", "y"]).await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZINTERCARD", "1", "a", "LIMIT", "-1"],
  )
  .await;
  assert_eq!(text(&out), "-ERR LIMIT can't be negative\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZINTERCARD", "1", "a", "LIMIT", "abc"],
  )
  .await;
  assert_eq!(
    text(&out),
    "-ERR value is not an integer or out of range\r\n"
  );
  let (out, _) = run_str(
    &server,
    &mut session,
    &["ZINTERCARD", "1", "a", "LIMIT", "1"],
  )
  .await;
  assert_eq!(out, b":1\r\n");
}

#[hio::test]
async fn counted_pop_of_missing_key_is_null() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["LPOP", "none", "2"]).await;
  assert_eq!(out, b"$-1\r\n");
  let (out, _) = run_str(&server, &mut session, &["RPOP", "none", "2"]).await;
  assert_eq!(out, b"$-1\r\n");
  let (out, _) = run_str(&server, &mut session, &["LPUSH", "l", "x"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["LPOP", "l", "0"]).await;
  assert_eq!(out, b"*0\r\n");
}

#[hio::test]
async fn scan_and_stream_count_reject_negative_values() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["HSET", "h", "f", "v"]).await;
  assert_eq!(out, b":1\r\n");
  for cmd in [
    &["SCAN", "0", "COUNT", "-1"][..],
    &["HSCAN", "h", "0", "COUNT", "-1"][..],
    &["ZSCAN", "h", "0", "COUNT", "-1"][..],
    &["XRANGE", "h", "-", "+", "COUNT", "-1"][..],
    &["XREAD", "COUNT", "-1", "STREAMS", "h", "0"][..],
    &[
      "XREADGROUP",
      "GROUP",
      "g",
      "c",
      "COUNT",
      "-1",
      "STREAMS",
      "h",
      ">",
    ][..],
    &["XPENDING", "h", "g", "-", "+", "-1"][..],
  ] {
    let (out, _) = run_str(&server, &mut session, cmd).await;
    assert!(
      text(&out).starts_with("-ERR COUNT must be > 0"),
      "{cmd:?} must reject a negative COUNT, got {}",
      text(&out)
    );
  }
}

#[hio::test]
async fn blocking_detection_ignores_stream_key_region() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  // A stream key literally named `BLOCK` must not make XREAD block forever.
  let (out, _) = run_str(&server, &mut session, &["XADD", "BLOCK", "*", "f", "v"]).await;
  assert!(text(&out).contains('-'), "XADD: {}", text(&out));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XREAD", "COUNT", "1", "STREAMS", "BLOCK", "0"],
  )
  .await;
  assert!(
    text(&out).starts_with('*'),
    "XREAD must not treat a key as BLOCK, got {}",
    text(&out)
  );
}
