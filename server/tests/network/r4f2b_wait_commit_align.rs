//! Commit-aligned `WAIT` and `WAITAOF` enforcement against per-session last writes.

use std::rc::Rc;

use anydb_base::{EngineKind, Tso};
use anydb_cdc::{CdcChange, CdcPipeline, PipelineCfg};
use anydb_engine_spi::IdleSessionSpi;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{NoopWake, SessionControl, ValkeyIdle, ValkeyServer, ValkeySession};

use crate::support::{
  cluster::{attach, new_cluster},
  command::run_text,
  snapshot::cluster_auth_nopass,
};

const NODE_ID: u32 = 1;
const CORE_ID: u32 = 0;

type TapFn = Box<dyn Fn(&[CdcChange], u64) -> anydb_base::Result<usize>>;

struct Harness {
  server: ValkeyServer<MockTiKvClient, NoopWake, MockCluster>,
  pipeline: CdcPipeline<MockCluster>,
  tap: TapFn,
}

impl Harness {
  fn new() -> Self {
    let cluster = new_cluster();
    let codec = cluster.codec("valkey").expect("valkey codec");
    let server = attach(
      &cluster,
      cluster_auth_nopass(&cluster, NODE_ID, CORE_ID),
      "valkey",
    );
    let tap: TapFn = Box::new(server.outbound_tap());
    let pipeline = CdcPipeline::new(
      cluster,
      codec,
      PipelineCfg::new(EngineKind::Valkey, Tso::ZERO),
    );
    Self {
      server,
      pipeline,
      tap,
    }
  }

  async fn pump(&mut self) -> usize {
    let mut applied = 0;
    loop {
      let batch = self.pipeline.poll().await.expect("cdc poll");
      let done = batch.is_empty();
      applied += (self.tap)(&batch.change_li, batch.resolved_ts.get()).expect("outbound tap");
      if done {
        return applied;
      }
    }
  }

  async fn run(&self, session: &mut ValkeySession, arg_li: &[&str]) -> (String, SessionControl) {
    run_text(&self.server, session, arg_li).await
  }

  async fn end_offset(&self, admin: &mut ValkeySession, db_id: &str) -> u64 {
    assert_eq!(self.run(admin, &["SELECT", db_id]).await.0, "+OK\r\n");
    let (info, _) = self.run(admin, &["INFO", "replication"]).await;
    info
      .lines()
      .find_map(|line| line.strip_prefix("master_repl_offset:"))
      .expect("master_repl_offset")
      .trim()
      .parse::<u64>()
      .expect("decimal offset")
  }

  async fn authed_session(&self, client_id: u64) -> ValkeySession {
    let mut sess = new_session(client_id);
    assert_eq!(
      self
        .run(&mut sess, &["AUTH", "alice@acme", "secret"])
        .await
        .0,
      "+OK\r\n"
    );
    sess
  }

  async fn attach_replica(&self, replica: &mut ValkeySession, db_id: &str) {
    assert_eq!(self.run(replica, &["SELECT", db_id]).await.0, "+OK\r\n");
    assert_eq!(
      self
        .run(replica, &["REPLCONF", "listening-port", "6380"])
        .await
        .0,
      "+OK\r\n"
    );
    assert_eq!(
      self.run(replica, &["REPLCONF", "capa", "eof"]).await.0,
      "+OK\r\n"
    );
    let (out, control) = self.run(replica, &["PSYNC", "?", "-1"]).await;
    assert_eq!(control, SessionControl::Replica);
    assert!(out.is_empty(), "expected deferred PSYNC, got {out:?}");
  }

  async fn ack_end(
    &self,
    replica: &mut ValkeySession,
    admin: &mut ValkeySession,
    db_id: &str,
  ) -> u64 {
    let offset = self.end_offset(admin, db_id).await;
    self.ack_at(replica, offset).await;
    offset
  }

  async fn ack_at(&self, replica: &mut ValkeySession, offset: u64) {
    let text = offset.to_string();
    let (out, _) = self.run(replica, &["REPLCONF", "ACK", &text]).await;
    assert!(out.is_empty(), "REPLCONF ACK has no reply, got {out:?}");
  }
}

fn new_session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0)
}

async fn assert_wait_pair(harness: &Harness, session: &mut ValkeySession, expected_cnt: usize) {
  let wait_expected = format!(":{expected_cnt}\r\n");
  let aof_replica_expected = format!("*2\r\n:1\r\n:{expected_cnt}\r\n");
  let aof_strict_expected = format!("*2\r\n:0\r\n:{expected_cnt}\r\n");
  assert_eq!(
    harness.run(session, &["WAIT", "1", "20"]).await.0,
    wait_expected
  );
  assert_eq!(
    harness.run(session, &["WAITAOF", "0", "1", "20"]).await.0,
    aof_replica_expected
  );
  assert_eq!(
    harness.run(session, &["WAITAOF", "1", "1", "20"]).await.0,
    aof_strict_expected
  );
}

async fn verify_write_ack_cycle(
  harness: &mut Harness,
  writer: &mut ValkeySession,
  replica: &mut ValkeySession,
  admin: &mut ValkeySession,
  db_id: &str,
  arg_li: &[&str],
) {
  let before_offset = harness.end_offset(admin, db_id).await;
  let (reply, _) = harness.run(writer, arg_li).await;
  assert!(
    !reply.starts_with('-'),
    "unexpected write failure for {arg_li:?}: {reply:?}"
  );

  // Projection frozen: old ACK must not cover the new write.
  assert_wait_pair(harness, writer, 0).await;

  // Projection caught up without new ACK: still returns 0.
  assert!(harness.pump().await > 0);
  let after_offset = harness.end_offset(admin, db_id).await;
  assert!(after_offset > before_offset);
  assert_wait_pair(harness, writer, 0).await;

  // One byte before end offset still returns 0.
  harness.ack_at(replica, after_offset - 1).await;
  assert_wait_pair(harness, writer, 0).await;

  // Exact end offset satisfies both WAIT and WAITAOF.
  harness.ack_at(replica, after_offset).await;
  assert_wait_pair(harness, writer, 1).await;
}

#[hio::test]
async fn frozen_projection_and_partial_ack_gate_wait_and_waitaof() {
  let mut harness = Harness::new();
  let mut replica = harness.authed_session(1).await;
  let mut admin = harness.authed_session(2).await;
  let mut writer = harness.authed_session(3).await;
  harness.attach_replica(&mut replica, "0").await;

  verify_write_ack_cycle(
    &mut harness,
    &mut writer,
    &mut replica,
    &mut admin,
    "0",
    &["SET", "k:first", "v1"],
  )
  .await;
  verify_write_ack_cycle(
    &mut harness,
    &mut writer,
    &mut replica,
    &mut admin,
    "0",
    &["SET", "k:second", "v2"],
  )
  .await;
}

#[hio::test]
async fn readonly_and_other_session_writes_do_not_require_new_ack() {
  let mut harness = Harness::new();
  let mut replica = harness.authed_session(11).await;
  let mut admin = harness.authed_session(12).await;
  let mut session_a = harness.authed_session(13).await;
  let mut session_b = harness.authed_session(14).await;
  let mut reader = harness.authed_session(15).await;
  harness.attach_replica(&mut replica, "0").await;

  verify_write_ack_cycle(
    &mut harness,
    &mut session_a,
    &mut replica,
    &mut admin,
    "0",
    &["SET", "iso:a", "1"],
  )
  .await;
  assert_eq!(
    harness
      .run(&mut session_a, &["RPUSH", "iso:list", "x"])
      .await
      .0,
    ":1\r\n"
  );
  assert!(harness.pump().await > 0);
  harness.ack_end(&mut replica, &mut admin, "0").await;
  assert_wait_pair(&harness, &mut session_a, 1).await;

  // Session B writes while CDC projection stays frozen; session A reads and waits.
  assert_eq!(
    harness.run(&mut session_b, &["SET", "iso:b", "2"]).await.0,
    "+OK\r\n"
  );
  assert_eq!(
    harness.run(&mut session_a, &["GET", "iso:a"]).await.0,
    "$1\r\n1\r\n"
  );
  assert_eq!(
    harness
      .run(&mut session_a, &["LRANGE", "iso:list", "0", "-1"])
      .await
      .0,
    "*1\r\n$1\r\nx\r\n"
  );
  assert_eq!(
    harness.run(&mut reader, &["GET", "iso:a"]).await.0,
    "$1\r\n1\r\n"
  );

  assert_wait_pair(&harness, &mut session_a, 1).await;
  assert_wait_pair(&harness, &mut reader, 1).await;
  assert_wait_pair(&harness, &mut session_b, 0).await;

  assert!(harness.pump().await > 0);
  harness.ack_end(&mut replica, &mut admin, "0").await;
  assert_wait_pair(&harness, &mut session_b, 1).await;
}

#[hio::test]
async fn noop_writes_do_not_advance_session_write_target() {
  let mut harness = Harness::new();
  let mut replica = harness.authed_session(21).await;
  let mut admin = harness.authed_session(22).await;
  let mut writer = harness.authed_session(23).await;
  harness.attach_replica(&mut replica, "0").await;

  assert_eq!(
    harness.run(&mut writer, &["SET", "noop:str", "v"]).await.0,
    "+OK\r\n"
  );
  assert_eq!(
    harness.run(&mut writer, &["SADD", "noop:set", "m"]).await.0,
    ":1\r\n"
  );
  assert_eq!(
    harness
      .run(&mut writer, &["HSET", "noop:hash", "f", "1"])
      .await
      .0,
    ":1\r\n"
  );
  assert_eq!(
    harness
      .run(&mut writer, &["JSON.SET", "noop:json", "$", "{\"a\":1}"])
      .await
      .0,
    "+OK\r\n"
  );
  assert!(harness.pump().await > 0);
  harness.ack_end(&mut replica, &mut admin, "0").await;
  assert_wait_pair(&harness, &mut writer, 1).await;

  // All of these are true no-ops and leave projection unpumped.
  assert_eq!(
    harness
      .run(&mut writer, &["SETNX", "noop:str", "v2"])
      .await
      .0,
    ":0\r\n"
  );
  assert_eq!(
    harness.run(&mut writer, &["DEL", "noop:missing"]).await.0,
    ":0\r\n"
  );
  assert_eq!(
    harness.run(&mut writer, &["SADD", "noop:set", "m"]).await.0,
    ":0\r\n"
  );
  assert_eq!(
    harness
      .run(&mut writer, &["HDEL", "noop:hash", "missing"])
      .await
      .0,
    ":0\r\n"
  );
  assert_eq!(
    harness
      .run(&mut writer, &["JSON.SET", "noop:json", "$.a", "2", "NX"])
      .await
      .0,
    "$-1\r\n"
  );

  assert_wait_pair(&harness, &mut writer, 1).await;
}

#[hio::test]
async fn batch_list_stream_and_json_writes_follow_commit_ack_contract() {
  let mut harness = Harness::new();
  let mut replica = harness.authed_session(31).await;
  let mut admin = harness.authed_session(32).await;
  let mut writer = harness.authed_session(33).await;
  harness.attach_replica(&mut replica, "0").await;

  verify_write_ack_cycle(
    &mut harness,
    &mut writer,
    &mut replica,
    &mut admin,
    "0",
    &["MSET", "b:1", "v1", "b:2", "v2", "b:3", "v3"],
  )
  .await;
  verify_write_ack_cycle(
    &mut harness,
    &mut writer,
    &mut replica,
    &mut admin,
    "0",
    &["LPUSH", "l:key", "item1", "item2"],
  )
  .await;
  verify_write_ack_cycle(
    &mut harness,
    &mut writer,
    &mut replica,
    &mut admin,
    "0",
    &["XADD", "s:key", "*", "field", "val"],
  )
  .await;
  verify_write_ack_cycle(
    &mut harness,
    &mut writer,
    &mut replica,
    &mut admin,
    "0",
    &["JSON.SET", "j:key", "$", "{\"nested\":[1,2,3]}"],
  )
  .await;
}

#[hio::test]
async fn select_db_isolation_tracks_each_db_separately() {
  let mut harness = Harness::new();
  let mut rep0 = harness.authed_session(41).await;
  let mut rep1 = harness.authed_session(42).await;
  let mut admin = harness.authed_session(43).await;
  let mut client = harness.authed_session(44).await;
  harness.attach_replica(&mut rep0, "0").await;
  harness.attach_replica(&mut rep1, "1").await;

  verify_write_ack_cycle(
    &mut harness,
    &mut client,
    &mut rep0,
    &mut admin,
    "0",
    &["SET", "db0:seed", "1"],
  )
  .await;

  // Write on DB 1 while frozen, then project and ack DB 1.
  assert_eq!(
    harness.run(&mut client, &["SELECT", "1"]).await.0,
    "+OK\r\n"
  );
  verify_write_ack_cycle(
    &mut harness,
    &mut client,
    &mut rep1,
    &mut admin,
    "1",
    &["SET", "db1:k1", "v1"],
  )
  .await;

  // Write on DB 0 (frozen), switch to DB 1 and write, then ack DB 1 only.
  assert_eq!(
    harness.run(&mut client, &["SELECT", "0"]).await.0,
    "+OK\r\n"
  );
  assert_eq!(
    harness
      .run(&mut client, &["SET", "db0:unacked", "x"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(
    harness.run(&mut client, &["SELECT", "1"]).await.0,
    "+OK\r\n"
  );
  assert_eq!(
    harness.run(&mut client, &["SET", "db1:k2", "v2"]).await.0,
    "+OK\r\n"
  );
  assert_wait_pair(&harness, &mut client, 0).await;

  assert!(harness.pump().await > 0);
  harness.ack_end(&mut rep1, &mut admin, "1").await;
  // DB 1 is confirmed while DB 0 replica never acked `db0:unacked`.
  assert_wait_pair(&harness, &mut client, 1).await;
  assert_eq!(
    harness.run(&mut client, &["SELECT", "0"]).await.0,
    "+OK\r\n"
  );
  assert_wait_pair(&harness, &mut client, 0).await;

  harness.ack_end(&mut rep0, &mut admin, "0").await;
  assert_wait_pair(&harness, &mut client, 1).await;
}

#[hio::test]
async fn lua_and_txn_rollbacks_leave_write_target_unchanged_until_exec() {
  let mut harness = Harness::new();
  let mut replica = harness.authed_session(51).await;
  let mut admin = harness.authed_session(52).await;
  let mut client = harness.authed_session(53).await;
  let mut contender = harness.authed_session(54).await;
  harness.attach_replica(&mut replica, "0").await;

  verify_write_ack_cycle(
    &mut harness,
    &mut client,
    &mut replica,
    &mut admin,
    "0",
    &["SET", "txn:k", "base"],
  )
  .await;

  // 1. Read-only script and failing script do not advance write target.
  assert_eq!(
    harness
      .run(
        &mut client,
        &["EVAL_RO", "return redis.call('GET', KEYS[1])", "1", "txn:k"]
      )
      .await
      .0,
    "$4\r\nbase\r\n"
  );
  let (err_reply, _) = harness
    .run(
      &mut client,
      &["EVAL", "return redis.call('NO_SUCH_CMD')", "0"],
    )
    .await;
  assert!(
    err_reply.starts_with('-'),
    "expected error, got {err_reply:?}"
  );
  assert_wait_pair(&harness, &mut client, 1).await;

  // 2. MULTI + write + DISCARD never commits.
  assert_eq!(harness.run(&mut client, &["MULTI"]).await.0, "+OK\r\n");
  assert_eq!(
    harness
      .run(&mut client, &["SET", "txn:discard", "1"])
      .await
      .0,
    "+QUEUED\r\n"
  );
  assert_eq!(harness.run(&mut client, &["DISCARD"]).await.0, "+OK\r\n");
  assert_wait_pair(&harness, &mut client, 1).await;

  // 3. MULTI + queued error -> EXECABORT never commits queued writes.
  assert_eq!(harness.run(&mut client, &["MULTI"]).await.0, "+OK\r\n");
  assert_eq!(
    harness.run(&mut client, &["SET", "txn:abort", "1"]).await.0,
    "+QUEUED\r\n"
  );
  let (q_err, _) = harness.run(&mut client, &["NO_SUCH_COMMAND"]).await;
  assert!(q_err.starts_with('-'), "got {q_err:?}");
  let (exec_err, _) = harness.run(&mut client, &["EXEC"]).await;
  assert!(exec_err.starts_with("-EXECABORT"), "got {exec_err:?}");
  assert_wait_pair(&harness, &mut client, 1).await;

  // 4. WATCH conflict aborts EXEC with null array without requiring ack on client.
  assert_eq!(
    harness.run(&mut client, &["WATCH", "txn:k"]).await.0,
    "+OK\r\n"
  );
  assert_eq!(
    harness
      .run(&mut contender, &["SET", "txn:k", "bumped"])
      .await
      .0,
    "+OK\r\n"
  );
  assert_eq!(harness.run(&mut client, &["MULTI"]).await.0, "+OK\r\n");
  assert_eq!(
    harness
      .run(&mut client, &["SET", "txn:watch_miss", "2"])
      .await
      .0,
    "+QUEUED\r\n"
  );
  assert_eq!(harness.run(&mut client, &["EXEC"]).await.0, "*-1\r\n");
  assert_wait_pair(&harness, &mut client, 1).await;

  // 5. Real Lua write and MULTI/EXEC write do advance write target.
  assert!(harness.pump().await > 0);
  harness.ack_end(&mut replica, &mut admin, "0").await;

  verify_write_ack_cycle(
    &mut harness,
    &mut client,
    &mut replica,
    &mut admin,
    "0",
    &[
      "EVAL",
      "return redis.call('SET', KEYS[1], ARGV[1])",
      "1",
      "txn:lua",
      "done",
    ],
  )
  .await;

  assert_eq!(harness.run(&mut client, &["MULTI"]).await.0, "+OK\r\n");
  assert_eq!(
    harness.run(&mut client, &["SET", "txn:exec", "ok"]).await.0,
    "+QUEUED\r\n"
  );
  let (exec_ok, _) = harness.run(&mut client, &["EXEC"]).await;
  assert_eq!(exec_ok, "*1\r\n+OK\r\n");
  assert_wait_pair(&harness, &mut client, 0).await;
  assert!(harness.pump().await > 0);
  harness.ack_end(&mut replica, &mut admin, "0").await;
  assert_wait_pair(&harness, &mut client, 1).await;
}

#[hio::test]
async fn idle_dehydrate_and_resume_preserve_session_write_target() {
  let mut harness = Harness::new();
  let mut replica = harness.authed_session(61).await;
  let mut admin = harness.authed_session(62).await;
  let mut client = harness.authed_session(63).await;
  harness.attach_replica(&mut replica, "0").await;

  assert_eq!(
    harness.run(&mut client, &["SET", "idle:k", "v1"]).await.0,
    "+OK\r\n"
  );
  let policy = Rc::new(client.policy.clone());
  let mut idle = ValkeyIdle::new(client, policy, None);
  let overlay = idle.dehydrate_overlay().expect("dehydrate overlay");
  idle
    .rehydrate_overlay(&overlay.payload)
    .expect("rehydrate overlay");
  let mut resumed = idle.rebuild_session().expect("rebuild session");

  assert_wait_pair(&harness, &mut resumed, 0).await;
  assert!(harness.pump().await > 0);
  assert_wait_pair(&harness, &mut resumed, 0).await;
  harness.ack_end(&mut replica, &mut admin, "0").await;
  assert_wait_pair(&harness, &mut resumed, 1).await;
}
