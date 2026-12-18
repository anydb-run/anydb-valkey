//! Conditional `NX`/`XX`/`GT`/`LT` options of the EXPIRE command family.

use anydb_base::{EngineKind, Result as BaseResult, Tso};
use anydb_cdc::{CdcChange, CdcPipeline, PipelineCfg};
use anydb_kv_mock::MockCluster;
use anydb_valkey_server::{SessionControl, ValkeySession};

use crate::support::{
  cluster::{attach, new_cluster},
  command::{default_session, run_str, run_text, text},
  snapshot::{MockServer, cluster_auth_nopass, mock_server},
};

async fn cmd(server: &MockServer, session: &mut ValkeySession, arg_li: &[&str]) -> Vec<u8> {
  run_str(server, session, arg_li).await.0
}

async fn pttl(server: &MockServer, session: &mut ValkeySession, key: &str) -> Vec<u8> {
  cmd(server, session, &["PTTL", key]).await
}

#[hio::test]
async fn conditional_expire_option_matrix_matches_valkey() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  assert_eq!(
    cmd(&server, &mut session, &["SET", "k", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":-1\r\n");

  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "100", "NX"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":100000\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "200", "NX"]).await,
    b":0\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":100000\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "200", "XX"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":200000\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "100", "GT"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "300", "GT"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":300000\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "400", "LT"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "250", "LT"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":250000\r\n");

  // XX combined with LT requires an existing TTL and a shorter deadline.
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "300", "LT", "XX"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "100", "XX", "LT"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":100000\r\n");
  // XX combined with GT matches GT because XX already rejects persistent keys.
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "50", "XX", "GT"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "200", "GT", "XX"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":200000\r\n");

  // Repeated flags and lowercase spellings stay accepted.
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["EXPIRE", "k", "150", "lt", "lt", "xx"]
    )
    .await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "200", "xx", "xx"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":200000\r\n");

  // A conditional negative expiry only deletes when the condition accepts it.
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "-10", "NX"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "-10", "GT"]).await,
    b":0\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":200000\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "k", "-10", "LT"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":-2\r\n");

  // Persistent keys act as an infinite TTL for GT/LT.
  assert_eq!(
    cmd(&server, &mut session, &["SET", "p", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "p", "100", "GT"]).await,
    b":0\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "p").await, b":-1\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "p", "100", "XX"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "p", "100", "LT", "XX"]).await,
    b":0\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "p").await, b":-1\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "p", "100", "NX", "NX"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "p").await, b":100000\r\n");

  assert_eq!(
    cmd(&server, &mut session, &["SET", "l", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "l", "100", "LT"]).await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "l").await, b":100000\r\n");

  for op_li in [
    &["NX"][..],
    &["XX"],
    &["GT"],
    &["LT"],
    &["XX", "LT"],
    &["XX", "GT"],
  ] {
    let mut arg_li = vec!["EXPIRE", "missing", "100"];
    arg_li.extend_from_slice(op_li);
    assert_eq!(
      cmd(&server, &mut session, &arg_li).await,
      b":0\r\n",
      "missing key with {op_li:?}"
    );
  }

  // Absolute future deadlines apply the same condition matrix.
  assert_eq!(
    cmd(&server, &mut session, &["SET", "a", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIREAT", "a", "2000000", "NX"]).await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIREAT", "a", "1500000", "GT"]).await,
    b":0\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "a").await, b":1000000\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIREAT", "a", "3000000", "GT"]).await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["PEXPIREAT", "a", "2500000", "LT", "XX"]
    )
    .await,
    b":1\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "a").await, b":1500000\r\n");

  // Past absolute deadlines delete only after the condition accepts.
  assert_eq!(
    cmd(&server, &mut session, &["SET", "p1", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIREAT", "p1", "1", "NX"]).await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXISTS", "p1"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["SET", "p2", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIREAT", "p2", "1", "XX"]).await,
    b":0\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "p2").await, b":-1\r\n");
  assert_eq!(
    cmd(&server, &mut session, &["SET", "p3", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIRE", "p3", "10000", "NX"]).await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIREAT", "p3", "1", "XX"]).await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXISTS", "p3"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["SET", "p4", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIREAT", "p4", "1", "GT"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["SET", "p5", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIREAT", "p5", "0", "LT"]).await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXISTS", "p5"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["SET", "p6", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["PEXPIREAT", "p6", "-1", "LT", "XX"]
    )
    .await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIREAT", "p6", "0", "LT"]).await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXISTS", "p6"]).await,
    b":0\r\n"
  );
}

#[hio::test]
async fn conditional_expire_reports_valkey_errors_and_bounds() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  assert_eq!(
    cmd(&server, &mut session, &["SET", "foo", "bar"]).await,
    b"+OK\r\n"
  );

  for arg_li in [
    &["EXPIRE", "foo", "abc"][..],
    &["EXPIRE", "foo", "", "NX"][..],
    &["PEXPIRE", "foo", "not-int", "XX"][..],
    &["EXPIREAT", "foo", "bad", "GT"][..],
    &["PEXPIREAT", "foo", "x", "LT"][..],
  ] {
    assert_eq!(
      cmd(&server, &mut session, arg_li).await,
      b"-ERR value is not an integer or out of range\r\n",
      "{arg_li:?}"
    );
  }

  for arg_li in [
    &["EXPIRE", "foo", "100", "NX", "XX"][..],
    &["EXPIRE", "foo", "100", "NX", "GT"][..],
    &["PEXPIRE", "foo", "100", "NX", "LT"][..],
    &["EXPIREAT", "foo", "100", "XX", "NX"][..],
    &["PEXPIREAT", "foo", "100", "GT", "NX"][..],
  ] {
    assert_eq!(
      cmd(&server, &mut session, arg_li).await,
      b"-ERR NX and XX, GT or LT options at the same time are not compatible\r\n",
      "{arg_li:?}"
    );
  }
  for arg_li in [
    &["EXPIRE", "foo", "100", "GT", "LT"][..],
    &["PEXPIRE", "foo", "100", "LT", "GT"][..],
    &["EXPIREAT", "foo", "100", "XX", "GT", "LT"][..],
    &["PEXPIREAT", "foo", "100", "LT", "XX", "GT"][..],
  ] {
    assert_eq!(
      cmd(&server, &mut session, arg_li).await,
      b"-ERR GT and LT options at the same time are not compatible\r\n",
      "{arg_li:?}"
    );
  }

  for arg_li in [
    &["EXPIRE", "foo", "100", "AB"][..],
    &["PEXPIRE", "foo", "100", "XX", "AB"][..],
    &["EXPIREAT", "foo", "abc", "AB"][..],
    &["PEXPIREAT", "foo", "100", "NX", "XX", "AB"][..],
  ] {
    assert_eq!(
      cmd(&server, &mut session, arg_li).await,
      b"-ERR Unsupported option AB\r\n",
      "{arg_li:?}"
    );
  }
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["EXPIRE", "foo", "100", "bad\r\nopt"]
    )
    .await,
    b"-ERR Unsupported option bad  opt\r\n"
  );

  // Second-based arguments outside LLONG_MIN/1000..=LLONG_MAX/1000 fail
  // before touching the key, matching Valkey's invalid-expire-time error.
  for arg_li in [
    &["EXPIRE", "foo", "9223372036854776"][..],
    &["EXPIRE", "foo", "-9223372036854776"][..],
  ] {
    assert_eq!(
      cmd(&server, &mut session, arg_li).await,
      b"-ERR invalid expire time in 'expire' command\r\n",
      "{arg_li:?}"
    );
  }
  for arg_li in [
    &["EXPIREAT", "foo", "9223372036854776"][..],
    &["EXPIREAT", "foo", "-9999999999999999"][..],
  ] {
    assert_eq!(
      cmd(&server, &mut session, arg_li).await,
      b"-ERR invalid expire time in 'expireat' command\r\n",
      "{arg_li:?}"
    );
  }
  // The mock clock starts at 1_000_000 ms, so the largest valid second value
  // overflows once the relative baseline is added.
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["EXPIRE", "foo", "9223372036854775", "NX"]
    )
    .await,
    b"-ERR invalid expire time in 'expire' command\r\n"
  );
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["PEXPIRE", "foo", "9223372036854775807"]
    )
    .await,
    b"-ERR invalid expire time in 'pexpire' command\r\n"
  );
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["PEXPIRE", "missing", "9223372036854775807"]
    )
    .await,
    b"-ERR invalid expire time in 'pexpire' command\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "foo").await, b":-1\r\n");

  // Absolute millisecond deadlines accept the full signed range and delete on
  // negative values.
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["PEXPIREAT", "foo", "9223372036854775807"]
    )
    .await,
    b":1\r\n"
  );
  assert_eq!(
    pttl(&server, &mut session, "foo").await,
    b":9223372036853775807\r\n"
  );
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["PEXPIREAT", "foo", "-9223372036854775808"]
    )
    .await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXISTS", "foo"]).await,
    b":0\r\n"
  );
}

#[hio::test]
async fn conditional_expire_cleans_search_indexes_with_hooks() {
  let cluster = new_cluster();
  let server = attach(&cluster, cluster_auth_nopass(&cluster, 1, 0), "valkey");
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "hidx",
      "PREFIX",
      "1",
      "doc:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE hidx: {}", text(&out));
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "jidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "jdoc:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE jidx: {}", text(&out));

  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["HSET", "doc:1", "title", "condhash"]
    )
    .await,
    b":1\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "condhash"]).await;
  assert!(text(&out).starts_with("*3\r\n:1\r\n"));
  assert_eq!(
    cmd(&server, &mut session, &["EXPIREAT", "doc:1", "1", "XX"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "doc:1", "100", "NX"]).await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIREAT", "doc:1", "1", "GT"]).await,
    b":0\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "condhash"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "rejected conditions must keep the index document: {}",
    text(&out)
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXPIREAT", "doc:1", "1", "LT"]).await,
    b":1\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "condhash"]).await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "conditional past delete must clear the hash index in the same txn: {}",
    text(&out)
  );

  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["JSON.SET", "jdoc:1", "$", r#"{"title":"condjson"}"#],
    )
    .await,
    b"+OK\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jidx", "condjson"]).await;
  assert!(text(&out).starts_with("*3\r\n:1\r\n"));
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIREAT", "jdoc:1", "1", "NX"]).await,
    b":1\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jidx", "condjson"]).await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "conditional past delete must clear the JSON index in the same txn: {}",
    text(&out)
  );

  // A condition on an already-expired key returns 0 and still cleans the
  // expired metadata and its index document in the same transaction.
  assert_eq!(
    cmd(
      &server,
      &mut session,
      &["HSET", "doc:2", "title", "expiredcond"]
    )
    .await,
    b":1\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["PEXPIRE", "doc:2", "100", "NX"]).await,
    b":1\r\n"
  );
  cluster.advance_physical_ms(200);
  assert_eq!(
    cmd(&server, &mut session, &["EXPIRE", "doc:2", "100", "NX"]).await,
    b":0\r\n"
  );
  assert_eq!(
    cmd(&server, &mut session, &["EXISTS", "doc:2"]).await,
    b":0\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "expiredcond"]).await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "expired conditional cleanup must clear the index in the same txn: {}",
    text(&out)
  );
}

#[hio::test]
async fn conditional_expire_executes_inside_multi() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  assert_eq!(
    cmd(&server, &mut session, &["SET", "k", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(cmd(&server, &mut session, &["MULTI"]).await, b"+OK\r\n");
  for arg_li in [
    &["EXPIRE", "k", "100", "NX"][..],
    &["EXPIRE", "k", "200", "NX"][..],
    &["EXPIRE", "k", "300", "GT"][..],
    &["PEXPIRE", "k", "1000", "NX"][..],
    &["EXPIRE", "k", "250", "LT", "XX"][..],
    &["SET", "m", "vm"][..],
    &["EXPIRE", "m", "100", "NX", "GT"][..],
    &["EXPIRE", "m", "100", "AB"][..],
    &["GET", "m"][..],
  ] {
    assert_eq!(
      cmd(&server, &mut session, arg_li).await,
      b"+QUEUED\r\n",
      "{arg_li:?}"
    );
  }
  assert_eq!(
    cmd(&server, &mut session, &["EXEC"]).await,
    b"*9\r\n:1\r\n:0\r\n:1\r\n:0\r\n:1\r\n+OK\r\n\
      -ERR NX and XX, GT or LT options at the same time are not compatible\r\n\
      -ERR Unsupported option AB\r\n$2\r\nvm\r\n"
  );
  assert_eq!(pttl(&server, &mut session, "k").await, b":250000\r\n");
  assert_eq!(pttl(&server, &mut session, "m").await, b":-1\r\n");
}

async fn pump_changes(
  tap: &impl Fn(&[CdcChange], u64) -> BaseResult<usize>,
  pipeline: &mut CdcPipeline<MockCluster>,
) -> usize {
  let mut applied = 0_usize;
  loop {
    let batch = pipeline.poll().await.expect("cdc poll");
    let done = batch.is_empty();
    applied += tap(&batch.change_li, batch.resolved_ts.get()).expect("outbound tap");
    if done {
      return applied;
    }
  }
}

fn repl_offset(info: &str) -> (String, u64) {
  let repl_id = info
    .lines()
    .find_map(|line| line.strip_prefix("master_replid:"))
    .expect("master_replid")
    .trim()
    .to_owned();
  let offset = info
    .lines()
    .find_map(|line| line.strip_prefix("master_repl_offset:"))
    .expect("master_repl_offset")
    .trim()
    .parse::<u64>()
    .expect("offset");
  (repl_id, offset)
}

#[hio::test]
async fn conditional_expire_replication_emits_absolute_deadline_and_delete() {
  let cluster = new_cluster();
  let server = attach(&cluster, cluster_auth_nopass(&cluster, 1, 0), "valkey");
  let mut admin = default_session(&server, 1).await;
  let mut replica = default_session(&server, 2).await;
  assert_eq!(
    cmd(
      &server,
      &mut replica,
      &["REPLCONF", "listening-port", "6380"]
    )
    .await,
    b"+OK\r\n"
  );
  assert_eq!(
    cmd(&server, &mut replica, &["REPLCONF", "capa", "eof"]).await,
    b"+OK\r\n"
  );
  let (out, control) = run_str(&server, &mut replica, &["PSYNC", "?", "-1"]).await;
  assert!(out.is_empty());
  assert_eq!(control, SessionControl::Replica);

  let codec = cluster.codec("valkey").expect("valkey codec");
  let mut pipeline = CdcPipeline::new(
    cluster.clone(),
    codec,
    PipelineCfg::new(EngineKind::Valkey, Tso::ZERO),
  );
  let tap = server.outbound_tap();

  assert_eq!(
    cmd(&server, &mut admin, &["SET", "k", "v"]).await,
    b"+OK\r\n"
  );
  assert!(pump_changes(&tap, &mut pipeline).await > 0);

  let (info, _) = run_text(&server, &mut admin, &["INFO", "replication"]).await;
  let (repl_id, base_offset) = repl_offset(&info);
  assert_eq!(
    cmd(&server, &mut admin, &["EXPIRE", "k", "100", "NX"]).await,
    b":1\r\n"
  );
  let (out, _) = run_str(&server, &mut admin, &["PTTL", "k"]).await;
  assert_eq!(out, b":100000\r\n");
  assert!(pump_changes(&tap, &mut pipeline).await > 0);
  let (out, control) = run_str(
    &server,
    &mut replica,
    &["PSYNC", &repl_id, &(base_offset + 1).to_string()],
  )
  .await;
  assert_eq!(control, SessionControl::Replica);
  let resume = text(&out);
  assert!(
    resume.starts_with("+CONTINUE "),
    "unexpected reply: {resume:?}"
  );
  assert!(
    resume.contains("PEXPIREAT") && resume.contains("1100000"),
    "conditional EXPIRE must replicate as PEXPIREAT 1100000: {resume:?}"
  );

  let (info, _) = run_text(&server, &mut admin, &["INFO", "replication"]).await;
  let (_, base_offset) = repl_offset(&info);
  assert_eq!(
    cmd(&server, &mut admin, &["EXPIRE", "k", "50", "NX"]).await,
    b":0\r\n"
  );
  assert_eq!(pump_changes(&tap, &mut pipeline).await, 0);
  let (info, _) = run_text(&server, &mut admin, &["INFO", "replication"]).await;
  let (_, after_reject) = repl_offset(&info);
  assert_eq!(
    after_reject, base_offset,
    "rejected condition must not replicate"
  );

  assert_eq!(
    cmd(&server, &mut admin, &["EXPIRE", "k", "-10", "LT"]).await,
    b":1\r\n"
  );
  assert!(pump_changes(&tap, &mut pipeline).await > 0);
  let (out, control) = run_str(
    &server,
    &mut replica,
    &["PSYNC", &repl_id, &(base_offset + 1).to_string()],
  )
  .await;
  assert_eq!(control, SessionControl::Replica);
  let resume = text(&out);
  assert!(
    resume.starts_with("+CONTINUE "),
    "unexpected reply: {resume:?}"
  );
  assert!(
    resume.contains("DEL") && resume.contains("k"),
    "conditional past delete must replicate as DEL: {resume:?}"
  );

  assert_eq!(
    cmd(&server, &mut admin, &["SET", "abs", "v"]).await,
    b"+OK\r\n"
  );
  assert!(pump_changes(&tap, &mut pipeline).await > 0);
  let (info, _) = run_text(&server, &mut admin, &["INFO", "replication"]).await;
  let (_, absolute_base) = repl_offset(&info);
  assert_eq!(
    cmd(&server, &mut admin, &["EXPIREAT", "abs", "2000", "NX"]).await,
    b":1\r\n"
  );
  let (out, _) = run_str(&server, &mut admin, &["PTTL", "abs"]).await;
  assert_eq!(out, b":1000000\r\n");
  assert!(pump_changes(&tap, &mut pipeline).await > 0);
  let (out, control) = run_str(
    &server,
    &mut replica,
    &["PSYNC", &repl_id, &(absolute_base + 1).to_string()],
  )
  .await;
  assert_eq!(control, SessionControl::Replica);
  let resume = text(&out);
  assert!(
    resume.starts_with("+CONTINUE "),
    "unexpected reply: {resume:?}"
  );
  assert!(
    resume.contains("PEXPIREAT") && resume.contains("2000000"),
    "conditional EXPIREAT must replicate as PEXPIREAT 2000000: {resume:?}"
  );
}
