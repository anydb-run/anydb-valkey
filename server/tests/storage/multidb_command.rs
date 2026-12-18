//! Sparse multi-database `SELECT`, `MOVE`, `COPY DB`, `SWAPDB`, `FLUSH` and `INFO keyspace`.

use std::rc::Rc;

use anydb_base::KeyspaceId;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_server::{ValkeyBackend, ValkeyServer, ValkeySession};
use hio::join;

use crate::support::{
  block_on,
  command::run_cmd,
  snapshot::{MockServer, auth_default_nopass, server_from},
};

fn server_with_max(max_databases: u64) -> MockServer {
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).expect("ks");
  let client = MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey"));
  let backend = Rc::new(
    ValkeyBackend::from_parts_with_pd(client, keyspace_id, "valkey", 1_024, cluster)
      .with_max_databases(max_databases),
  );
  let auth = Rc::new(auth_default_nopass());
  ValkeyServer::with_backend(auth, backend)
}

fn mock_server() -> MockServer {
  server_from(auth_default_nopass())
}

async fn login(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0);
  let (out, _) = run_cmd(server, &mut session, &[b"AUTH", b"default@acme", b""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

fn bulk(raw: &[u8]) -> RespFrame<'_> {
  let mut decoder = RespDecoder::new(raw);
  decoder
    .next_frame()
    .expect("valid resp frame")
    .expect("complete resp frame")
}

#[hio::test]
async fn select_inside_multi_replays_and_keeps_the_final_database() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"MULTI"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"2"]).await;
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SET", b"k", b"v"]).await;
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"EXEC"]).await;
  assert!(out.starts_with(b"*2\r\n"), "EXEC reply {out:?}");
  // `EXEC` keeps the database reached by the replayed `SELECT`.
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"v")));
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
}

#[hio::test]
async fn discard_cancels_a_queued_select() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"MULTI"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"2"]).await;
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"DISCARD"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SET", b"k", b"v"]).await;
  assert_eq!(out, b"+OK\r\n");
  let mut other = login(&server, 2).await;
  let (out, _) = run_cmd(&server, &mut other, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut other, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"v")));
}

#[hio::test]
async fn max_databases_rejects_out_of_range_indexes() {
  let server = server_with_max(4);
  let mut session = login(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"3"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"4"]).await;
  assert_eq!(out, b"-ERR DB index is out of range\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SWAPDB", b"0", b"4"]).await;
  assert_eq!(out, b"-ERR DB index is out of range\r\n");
}

#[hio::test]
async fn move_and_copy_cross_databases() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"SET", b"k", b"v0"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"MOVE", b"k", b"15"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"15"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"v0")));
  // `MOVE` onto the source database is rejected.
  let (out, _) = run_cmd(&server, &mut session, &[b"MOVE", b"k", b"15"]).await;
  assert_eq!(out, b"-ERR source and destination objects are the same\r\n");
  // `COPY ... DB` duplicates without removing the source.
  let (out, _) = run_cmd(&server, &mut session, &[b"COPY", b"k", b"k2", b"DB", b"7"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"7"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k2"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"v0")));
}

#[hio::test]
async fn swapdb_swaps_values_and_aborts_a_concurrent_watch() {
  let server = mock_server();
  let mut first = login(&server, 1).await;
  let (..) = run_cmd(&server, &mut first, &[b"SET", b"k", b"zero"]).await;
  let (out, _) = run_cmd(&server, &mut first, &[b"SELECT", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (..) = run_cmd(&server, &mut first, &[b"SET", b"k", b"one"]).await;
  let (out, _) = run_cmd(&server, &mut first, &[b"SELECT", b"0"]).await;
  assert_eq!(out, b"+OK\r\n");

  let mut watcher = login(&server, 2).await;
  let (out, _) = run_cmd(&server, &mut watcher, &[b"WATCH", b"k"]).await;
  assert_eq!(out, b"+OK\r\n");

  let mut admin = login(&server, 3).await;
  let (out, _) = run_cmd(&server, &mut admin, &[b"SWAPDB", b"0", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_cmd(&server, &mut watcher, &[b"MULTI"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut watcher, &[b"GET", b"k"]).await;
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run_cmd(&server, &mut watcher, &[b"EXEC"]).await;
  assert_eq!(out, b"*-1\r\n");

  let (out, _) = run_cmd(&server, &mut first, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"one")));
}

#[hio::test]
async fn info_keyspace_reports_real_active_counts() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (..) = run_cmd(&server, &mut session, &[b"SET", b"a", b"1"]).await;
  let (..) = run_cmd(&server, &mut session, &[b"SET", b"b", b"2"]).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"3"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (..) = run_cmd(&server, &mut session, &[b"SET", b"c", b"3"]).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"INFO", b"keyspace"]).await;
  let text = String::from_utf8_lossy(&out);
  assert!(text.contains("db0:keys=2"), "INFO keyspace {text}");
  assert!(text.contains("db3:keys=1"), "INFO keyspace {text}");
}

#[hio::test]
async fn lua_select_switches_the_script_database() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let script = b"redis.call('SELECT', 15)\nredis.call('SET', KEYS[1], 'lua')\nreturn redis.call('GET', KEYS[1])";
  let (out, _) = run_cmd(&server, &mut session, &[b"EVAL", script, b"1", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"lua")));
  // The session database is not changed by the script.
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"15"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"lua")));
}

#[hio::test]
async fn select_errors_split_syntax_and_range() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  for (raw, expected) in [
    (
      b"abc".as_slice(),
      b"-ERR value is not an integer or out of range\r\n".as_slice(),
    ),
    (
      b"-0".as_slice(),
      b"-ERR value is not an integer or out of range\r\n".as_slice(),
    ),
    (
      b"-1".as_slice(),
      b"-ERR DB index is out of range\r\n".as_slice(),
    ),
    (
      b"-9223372036854775809".as_slice(),
      b"-ERR value is not an integer or out of range\r\n".as_slice(),
    ),
    (
      b"18446744073709551616".as_slice(),
      b"-ERR value is not an integer or out of range\r\n".as_slice(),
    ),
  ] {
    let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", raw]).await;
    assert_eq!(out, expected, "SELECT {}", String::from_utf8_lossy(raw));
  }
}

#[hio::test]
async fn swapdb_errors_name_the_offending_argument() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"SWAPDB", b"x", b"1"]).await;
  assert_eq!(out, b"-ERR invalid first DB index\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SWAPDB", b"0", b"x"]).await;
  assert_eq!(out, b"-ERR invalid second DB index\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"SWAPDB", b"-1", b"0"]).await;
  assert_eq!(out, b"-ERR DB index is out of range\r\n");
  // The SWAPDB parser shares the SELECT integer rules: `-0` and an
  // unrepresentable magnitude are invalid indexes, not range errors.
  let (out, _) = run_cmd(&server, &mut session, &[b"SWAPDB", b"-0", b"1"]).await;
  assert_eq!(out, b"-ERR invalid first DB index\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"SWAPDB", b"0", b"18446744073709551616"],
  )
  .await;
  assert_eq!(out, b"-ERR invalid second DB index\r\n");
}

#[hio::test]
async fn swapdb_with_one_database_is_a_noop() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (..) = run_cmd(&server, &mut session, &[b"SET", b"k", b"v"]).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"SWAPDB", b"7", b"7"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(Some(b"v")));
}

#[hio::test]
async fn missing_move_and_copy_sources_report_zero() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"MOVE", b"absent", b"3"]).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"COPY", b"absent", b"x"]).await;
  assert_eq!(out, b":0\r\n");
}

#[hio::test]
async fn watch_of_an_absent_key_aborts_on_a_swap() {
  let server = mock_server();
  let mut watcher = login(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut watcher, &[b"WATCH", b"absent"]).await;
  assert_eq!(out, b"+OK\r\n");
  let mut admin = login(&server, 2).await;
  let (out, _) = run_cmd(&server, &mut admin, &[b"SWAPDB", b"0", b"1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut watcher, &[b"MULTI"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut watcher, &[b"GET", b"absent"]).await;
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run_cmd(&server, &mut watcher, &[b"EXEC"]).await;
  assert_eq!(out, b"*-1\r\n");
}

#[hio::test]
async fn flush_sync_modes_rotate_and_clear() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (..) = run_cmd(&server, &mut session, &[b"SET", b"a", b"1"]).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"FLUSHDB", b"SYNC"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"a"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
  let (..) = run_cmd(&server, &mut session, &[b"SET", b"b", b"2"]).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"FLUSHALL", b"SYNC"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"DBSIZE"]).await;
  assert_eq!(out, b":0\r\n");
}

#[hio::test]
async fn lua_select_errors_split_syntax_and_range() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  for (db, expected) in [
    (
      b"'abc'".as_slice(),
      b"ERR value is not an integer or out of range".as_slice(),
    ),
    (b"-1".as_slice(), b"ERR DB index is out of range".as_slice()),
    (
      b"'-0'".as_slice(),
      b"ERR value is not an integer or out of range".as_slice(),
    ),
    (
      b"'18446744073709551616'".as_slice(),
      b"ERR value is not an integer or out of range".as_slice(),
    ),
  ] {
    let mut script = b"return redis.call('SELECT', ".to_vec();
    script.extend_from_slice(db);
    script.extend_from_slice(b")");
    let arg_li: Vec<&[u8]> = vec![b"EVAL", script.as_slice(), b"0"];
    let (out, _) = run_cmd(&server, &mut session, &arg_li).await;
    assert!(
      out.windows(expected.len()).any(|win| win == expected),
      "Lua SELECT {} reply {:?}",
      String::from_utf8_lossy(db),
      String::from_utf8_lossy(&out)
    );
  }
}

#[hio::test]
async fn lua_write_registers_a_nonzero_database() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let script = b"redis.call('SELECT', 9)\nreturn redis.call('SET', KEYS[1], 'lua')";
  let (out, _) = run_cmd(&server, &mut session, &[b"EVAL", script, b"1", b"k"]).await;
  assert_eq!(out, b"+OK\r\n");
  let mut other = login(&server, 2).await;
  let (out, _) = run_cmd(&server, &mut other, &[b"INFO", b"keyspace"]).await;
  let text = String::from_utf8_lossy(&out);
  assert!(text.contains("db9:keys=1"), "INFO keyspace {text}");
  let (out, _) = run_cmd(&server, &mut other, &[b"FLUSHALL"]).await;
  assert_eq!(out, b"+OK\r\n");
}

#[hio::test]
async fn flushdb_rotates_and_keeps_the_database_usable() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"SELECT", b"15"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (..) = run_cmd(&server, &mut session, &[b"SET", b"k", b"v"]).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"FLUSHDB", b"ASYNC"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k"]).await;
  assert_eq!(bulk(&out), RespFrame::Bulk(None));
  let (out, _) = run_cmd(&server, &mut session, &[b"SET", b"k", b"v2"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"DBSIZE"]).await;
  assert_eq!(out, b":1\r\n");
}

/// Parses the `avg_ttl` field of one `INFO keyspace` database line.
fn avg_ttl(text: &str, db: &str) -> Option<u64> {
  text
    .lines()
    .find(|line| line.starts_with(db))
    .and_then(|line| line.split("avg_ttl=").nth(1))
    .and_then(|raw| raw.trim().parse().ok())
}

#[hio::test]
async fn nonzero_json_and_search_write_is_discoverable_by_flushall() {
  let server = mock_server();
  let mut session = login(&server, 1).await;
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SELECT", b"4"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(
      &server,
      &mut session,
      &[b"JSON.SET", b"jd:1", b"$", br#"{"f":"x"}"#],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(
      &server,
      &mut session,
      &[
        b"FT.CREATE",
        b"jidx",
        b"ON",
        b"JSON",
        b"PREFIX",
        b"1",
        b"jd:",
        b"SCHEMA",
        b"$.f",
        b"AS",
        b"f",
        b"TEXT",
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(
      &server,
      &mut session,
      &[b"SET", b"ttl", b"v", b"PX", b"100000"]
    )
    .await
    .0,
    b"+OK\r\n"
  );
  let (out, _) = run_cmd(&server, &mut session, &[b"INFO", b"keyspace"]).await;
  let info = String::from_utf8_lossy(&out);
  assert!(info.contains("db4:keys="), "INFO keyspace {info}");
  let avg = avg_ttl(&info, "db4").expect("db4 avg_ttl");
  assert!(
    avg > 0,
    "INFO keyspace must report a real average TTL: {info}"
  );

  // `FLUSHALL` discovers the database through its identity map row even though
  // its only writes were `JSON.SET` and `FT.CREATE`.
  assert_eq!(
    run_cmd(&server, &mut session, &[b"FLUSHALL"]).await.0,
    b"+OK\r\n"
  );
  let (out, _) = run_cmd(&server, &mut session, &[b"INFO", b"keyspace"]).await;
  let info = String::from_utf8_lossy(&out);
  assert!(
    !info.contains("db4:keys="),
    "FLUSHALL must clear db4: {info}"
  );
}

#[hio::test]
async fn blocked_pop_wakes_on_a_rotated_database() {
  let server = mock_server();
  let mut rotator = login(&server, 1).await;
  let mut consumer = login(&server, 2).await;
  let mut producer = login(&server, 3).await;
  for session in [&mut rotator, &mut consumer, &mut producer] {
    assert_eq!(
      run_cmd(&server, session, &[b"SELECT", b"5"]).await.0,
      b"+OK\r\n"
    );
  }
  assert_eq!(
    run_cmd(&server, &mut rotator, &[b"SET", b"k", b"v"])
      .await
      .0,
    b"+OK\r\n"
  );
  // The database now lives in the rotation namespace; the queue engine binds
  // the rotated physical range and its waiters must still be woken.
  assert_eq!(
    run_cmd(&server, &mut rotator, &[b"FLUSHDB", b"ASYNC"])
      .await
      .0,
    b"+OK\r\n"
  );
  let (blpop, push) = block_on(join(
    run_cmd(&server, &mut consumer, &[b"BLPOP", b"q", b"1"]),
    run_cmd(&server, &mut producer, &[b"RPUSH", b"q", b"item"]),
  ));
  assert_eq!(push.0, b":1\r\n");
  assert_eq!(blpop.0, b"*2\r\n$1\r\nq\r\n$4\r\nitem\r\n");
}

#[hio::test]
async fn acl_checks_the_target_database_of_swapdb_and_queued_select() {
  let server = mock_server();
  let mut admin = login(&server, 1).await;
  for clause in [
    &[
      b"ACL".as_slice(),
      b"SETUSER",
      b"only0",
      b"reset",
      b"on",
      b">pw0",
      b"allkeys",
      b"db=0",
      b"+@all",
    ][..],
    &[
      b"ACL".as_slice(),
      b"SETUSER",
      b"dbs12",
      b"reset",
      b"on",
      b">pw12",
      b"allkeys",
      b"db=1,2",
      b"+@all",
    ][..],
  ] {
    assert_eq!(run_cmd(&server, &mut admin, clause).await.0, b"+OK\r\n");
  }

  let mut only0 = ValkeySession::new(RespVersion::Resp2, 2, [2; 16], 0);
  assert_eq!(
    run_cmd(&server, &mut only0, &[b"AUTH", b"only0@acme", b"pw0"])
      .await
      .0,
    b"+OK\r\n"
  );
  let (out, _) = run_cmd(&server, &mut only0, &[b"SWAPDB", b"1", b"2"]).await;
  assert!(
    out.starts_with(b"-NOPERM"),
    "SWAPDB must check both target databases: {out:?}"
  );

  // A queued `SELECT` is checked against its destination, not the database the
  // session still points at, and a denial marks the transaction dirty.
  assert_eq!(
    run_cmd(&server, &mut only0, &[b"SELECT", b"0"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut only0, &[b"MULTI"]).await.0,
    b"+OK\r\n"
  );
  let (out, _) = run_cmd(&server, &mut only0, &[b"SELECT", b"1"]).await;
  assert!(
    out.starts_with(b"-NOPERM"),
    "queued SELECT must reject a denied database: {out:?}"
  );
  let (out, _) = run_cmd(&server, &mut only0, &[b"EXEC"]).await;
  assert!(
    out.starts_with(b"-EXECABORT"),
    "a denied queued SELECT must mark the transaction dirty: {out:?}"
  );

  let mut dbs12 = ValkeySession::new(RespVersion::Resp2, 3, [3; 16], 0);
  assert_eq!(
    run_cmd(&server, &mut dbs12, &[b"AUTH", b"dbs12@acme", b"pw12"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut dbs12, &[b"SWAPDB", b"1", b"2"])
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut dbs12, &[b"MULTI"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut dbs12, &[b"SELECT", b"1"]).await.0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut dbs12, &[b"SET", b"k", b"v"]).await.0,
    b"+QUEUED\r\n"
  );
  let (out, _) = run_cmd(&server, &mut dbs12, &[b"EXEC"]).await;
  assert!(
    out.starts_with(b"*2\r\n"),
    "an allowed queued SELECT must replay: {out:?}"
  );
  let (out, _) = run_cmd(&server, &mut dbs12, &[b"CLIENT", b"LIST"]).await;
  let line = String::from_utf8_lossy(&out);
  assert!(
    line.contains("db=1"),
    "CLIENT LIST must report the selected database: {line}"
  );
}
