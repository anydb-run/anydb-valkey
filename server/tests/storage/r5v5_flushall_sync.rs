//! `FLUSHALL` org-generation integration tests for `ValkeyServer`.

use std::time::{Duration, Instant};

use anydb_base::{OrgId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{NoopWake, SessionControl, ValkeyServer, ValkeySession};
use anydb_valkey_store::{
  FLUSH_ALL_SYNC_WAIT_MS, GC_GRACE_MS, GcTask, PhysDb, ValkeyKeyspace, ValkeyMeta, ValkeyType,
  encode_meta, gc_key, gc_quarantine_key, gc_queue_prefix, meta_key, org_gen_key, parse_gc_key,
};
use hio::{join, time::sleep, yield_now};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  block_on,
  cluster::{attach, new_cluster, org_store},
  command::run_cmd,
  snapshot::{ORG_ID, cluster_auth_nopass, seeded_auth},
};

type MockServer = ValkeyServer<MockTiKvClient, NoopWake, MockCluster>;

fn org() -> OrgId {
  OrgId::new(ORG_ID)
}

fn node_server(cluster: &MockCluster, node_id: u64) -> MockServer {
  attach(
    cluster,
    cluster_auth_nopass(cluster, node_id as u32, 0),
    "valkey",
  )
  .with_node_id(node_id)
}

fn keyspace(cluster: &MockCluster) -> ValkeyKeyspace {
  let codec = cluster.codec("valkey").expect("valkey codec");
  ValkeyKeyspace::new(codec.id(), "valkey")
}

async fn login(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [9; 16], 0);
  let (out, control) = run_cmd(server, &mut session, &[b"AUTH", b"default@acme", b""]).await;
  assert_eq!(out, b"+OK\r\n");
  assert_eq!(control, SessionControl::Continue);
  session
}

fn old_meta_key(ks: &ValkeyKeyspace, key: &[u8]) -> Vec<u8> {
  ks.pack(&meta_key(org(), PhysDb::identity(0).with_gen(0), key))
}

fn has_org_generation_queue_row(cluster: &MockCluster, ks: &ValkeyKeyspace, org_gen: u64) -> bool {
  let prefix = gc_queue_prefix(org(), PhysDb::org_generation(org_gen));
  let ts = cluster.tso_one();
  cluster.key_li().into_iter().any(|physical| {
    ks.strip(&physical)
      .ok()
      .is_some_and(|logical| logical.starts_with(&prefix))
      && cluster.get_value(&physical, ts).is_some()
  })
}

fn generation_row(cluster: &MockCluster, ks: &ValkeyKeyspace) -> Option<Vec<u8>> {
  cluster.get_value(&ks.pack(&org_gen_key(org())), cluster.tso_one())
}

async fn open_outbound_stream(server: &MockServer, session: &mut ValkeySession) {
  assert_eq!(
    run_cmd(server, session, &[b"REPLCONF", b"listening-port", b"6380"],)
      .await
      .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(server, session, &[b"REPLCONF", b"capa", b"eof"])
      .await
      .0,
    b"+OK\r\n"
  );
  let (out, control) = run_cmd(server, session, &[b"PSYNC", b"?", b"-1"]).await;
  assert!(out.is_empty());
  assert_eq!(control, SessionControl::Replica);
}

fn meta_change(key: Vec<u8>, value: Vec<u8>, commit_ts: u64) -> CdcChange {
  CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(commit_ts),
    origin: CdcOrigin::Local,
  }
}

fn meta_value(version: u64, value: &[u8]) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: i64::try_from(value.len()).expect("length"),
    ext_header: value.to_vec(),
  })
  .expect("metadata")
}

#[hio::test]
async fn flush_all_sync_stops_at_wait_limit_and_global_gc_reclaims_after_barrier() {
  let cluster = new_cluster();
  let ks = keyspace(&cluster);
  let node_a = node_server(&cluster, 1);
  let node_b = node_server(&cluster, 2);
  let mut sess = login(&node_b, 10).await;
  assert_eq!(
    run_cmd(&node_b, &mut sess, &[b"SET", b"k", b"old"]).await.0,
    b"+OK\r\n"
  );
  let old_meta = old_meta_key(&ks, b"k");
  assert!(cluster.get_value(&old_meta, cluster.tso_one()).is_some());

  let read_ts = cluster.tso_one();
  let barrier = node_a
    .pin_read_barrier(501, read_ts)
    .await
    .expect("pin remote read barrier");
  let started = Instant::now();
  let (out, _) = run_cmd(&node_b, &mut sess, &[b"FLUSHALL", b"SYNC"]).await;
  let text = String::from_utf8_lossy(&out);
  assert!(
    text.starts_with("-ERR") && text.contains("FLUSHALL SYNC wait limit"),
    "expected explicit wait-limit error, got {text:?}"
  );
  assert!(
    started.elapsed() < Duration::from_millis(FLUSH_ALL_SYNC_WAIT_MS + 2_000),
    "FLUSHALL SYNC exceeded its bounded wait ceiling"
  );
  assert!(generation_row(&cluster, &ks).is_some());
  assert!(
    has_org_generation_queue_row(&cluster, &ks, 0),
    "the durable org-generation task must stay queued"
  );
  assert!(
    cluster.get_value(&old_meta, cluster.tso_one()).is_some(),
    "the blocked barrier must keep the retired range intact"
  );

  node_a
    .release_read_barrier(barrier)
    .await
    .expect("release remote read barrier");
  cluster.advance_physical_ms(GC_GRACE_MS + 200);
  let report = node_b.drain_all_gc_report(16).await;
  assert_eq!(report.failed_cnt, 0, "report: {report:?}");
  assert!(report.task_cnt >= 1, "report: {report:?}");
  assert!(
    cluster.get_value(&old_meta, cluster.tso_one()).is_none(),
    "global GC must reclaim the retired generation after release"
  );
  assert!(generation_row(&cluster, &ks).is_some());
}

#[hio::test]
async fn cancelled_flush_all_sync_cleans_local_state_and_keeps_task() {
  let cluster = new_cluster();
  let ks = keyspace(&cluster);
  let node_a = node_server(&cluster, 1);
  let node_b = node_server(&cluster, 2);
  let mut sess = login(&node_b, 11).await;
  let mut watcher = login(&node_b, 12).await;
  assert_eq!(
    run_cmd(&node_b, &mut sess, &[b"SET", b"k", b"old"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node_b, &mut watcher, &[b"WATCH", b"k"]).await.0,
    b"+OK\r\n"
  );
  let read_ts = cluster.tso_one();
  let barrier = node_a
    .pin_read_barrier(511, read_ts)
    .await
    .expect("pin remote read barrier");
  let source = AbortSource::new();
  let token = source.token();
  let mut out = LocalBufMut::new();
  let owned = vec![b"FLUSHALL".to_vec(), b"SYNC".to_vec()];
  let gen_phys = ks.pack(&org_gen_key(org()));
  let cluster_watch = cluster.clone();
  let (result, ()) = join(
    node_b.execute(&mut sess, &owned, &mut out, &token),
    async move {
      for _ in 0..500 {
        if cluster_watch
          .get_value(&gen_phys, cluster_watch.tso_one())
          .is_some()
        {
          break;
        }
        sleep(Duration::from_millis(1)).await;
      }
      source.abort();
    },
  )
  .await;
  assert!(result.is_err(), "cancelled command must abort: {result:?}");
  assert!(generation_row(&cluster, &ks).is_some());
  assert!(has_org_generation_queue_row(&cluster, &ks, 0));
  assert_eq!(
    run_cmd(&node_b, &mut sess, &[b"GET", b"k"]).await.0,
    b"$-1\r\n",
    "local cache must observe the committed generation even after cancel"
  );
  assert_eq!(
    run_cmd(&node_b, &mut watcher, &[b"MULTI"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node_b, &mut watcher, &[b"GET", b"k"]).await.0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_cmd(&node_b, &mut watcher, &[b"EXEC"]).await.0,
    b"*-1\r\n",
    "the commit must still abort org watches on cancel"
  );
  node_a
    .release_read_barrier(barrier)
    .await
    .expect("release barrier");
  cluster.advance_physical_ms(GC_GRACE_MS + 200);
  let report = node_b.drain_all_gc_report(16).await;
  assert_eq!(report.failed_cnt, 0, "report: {report:?}");
  assert!(report.task_cnt >= 1, "report: {report:?}");
  let old_meta = old_meta_key(&ks, b"k");
  assert!(cluster.get_value(&old_meta, cluster.tso_one()).is_none());
}

#[hio::test]
async fn statement_timeout_flush_all_sync_cleans_local_state_and_keeps_task() {
  let cluster = new_cluster();
  let ks = keyspace(&cluster);
  let node_a = node_server(&cluster, 1);
  let node_b = node_server(&cluster, 2);
  let mut sess = login(&node_b, 13).await;
  assert_eq!(
    run_cmd(&node_b, &mut sess, &[b"SET", b"k", b"old"]).await.0,
    b"+OK\r\n"
  );
  sess.effective.statement_ms = 500;
  sess.begin_batch(Instant::now());
  let read_ts = cluster.tso_one();
  let barrier = node_a
    .pin_read_barrier(521, read_ts)
    .await
    .expect("pin remote read barrier");
  let (out, _) = run_cmd(&node_b, &mut sess, &[b"FLUSHALL", b"SYNC"]).await;
  assert!(
    String::from_utf8_lossy(&out).contains("statement timeout"),
    "statement budget must yield a timeout reply, got {out:?}"
  );
  assert!(generation_row(&cluster, &ks).is_some());
  assert!(has_org_generation_queue_row(&cluster, &ks, 0));
  sess.begin_batch(Instant::now());
  assert_eq!(
    run_cmd(&node_b, &mut sess, &[b"GET", b"k"]).await.0,
    b"$-1\r\n",
    "local cache must be invalidated on statement timeout too"
  );
  node_a
    .release_read_barrier(barrier)
    .await
    .expect("release barrier");
  cluster.advance_physical_ms(GC_GRACE_MS + 200);
  let report = node_b.drain_all_gc_report(16).await;
  assert_eq!(report.failed_cnt, 0, "report: {report:?}");
  assert!(report.task_cnt >= 1, "report: {report:?}");
}

#[hio::test]
async fn failed_flush_all_before_commit_keeps_cache_and_watch() {
  let cluster = new_cluster();
  let node = node_server(&cluster, 1);
  let mut sess = login(&node, 14).await;
  let mut watcher = login(&node, 15).await;
  assert_eq!(
    run_cmd(&node, &mut sess, &[b"SET", b"k", b"old"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut watcher, &[b"WATCH", b"k"]).await.0,
    b"+OK\r\n"
  );
  cluster.inject_prewrite_error(KvError::DataNotReady);
  let (out, _) = run_cmd(&node, &mut sess, &[b"FLUSHALL"]).await;
  assert!(
    String::from_utf8_lossy(&out).starts_with("-ERR"),
    "failed flush must report an error, got {out:?}"
  );
  assert_eq!(
    run_cmd(&node, &mut sess, &[b"GET", b"k"]).await.0,
    b"$3\r\nold\r\n",
    "a pre-commit failure must not invalidate cached data"
  );
  assert_eq!(
    run_cmd(&node, &mut watcher, &[b"MULTI"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut watcher, &[b"GET", b"k"]).await.0,
    b"+QUEUED\r\n"
  );
  let exec = run_cmd(&node, &mut watcher, &[b"EXEC"]).await.0;
  assert!(
    exec.starts_with(b"*1\r\n"),
    "a pre-commit failure must not abort watches, got {exec:?}"
  );
}

#[hio::test]
async fn flushall_keeps_swap_move_copy_search_and_subscription_consistent() {
  let cluster = new_cluster();
  let node = node_server(&cluster, 1);
  let mut admin = login(&node, 16).await;
  let mut sub = login(&node, 17).await;
  assert_eq!(
    run_cmd(&node, &mut sub, &[b"SUBSCRIBE", b"news"]).await.0,
    b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SET", b"k", b"zero"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"1"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SET", b"k", b"one"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"5"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(
      &node,
      &mut admin,
      &[
        b"FT.CREATE",
        b"oldidx",
        b"PREFIX",
        b"1",
        b"doc:",
        b"SCHEMA",
        b"title",
        b"TEXT",
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"0"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"FLUSHALL"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"GET", b"k"]).await.0,
    b"$-1\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"1"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"GET", b"k"]).await.0,
    b"$-1\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"5"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"FT._LIST"]).await.0,
    b"*0\r\n",
    "search indexes live in the retired generation"
  );

  // Subscription plane is org-level and stays alive across FLUSHALL.
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"PUBLISH", b"news", b"after"])
      .await
      .0,
    b":1\r\n"
  );
  let sub_reply = run_cmd(&node, &mut sub, &[b"PING"]).await.0;
  assert!(
    String::from_utf8_lossy(&sub_reply).contains("after"),
    "subscription must survive FLUSHALL, got {sub_reply:?}"
  );

  // SWAPDB after FLUSHALL exchanges the new generation's ranges.
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"0"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SET", b"a", b"0"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"1"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SET", b"b", b"1"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SWAPDB", b"0", b"1"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"GET", b"a"]).await.0,
    b"$1\r\n0\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"GET", b"b"]).await.0,
    b"$-1\r\n"
  );

  // MOVE and COPY after FLUSHALL reach the new generation consistently.
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"0"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SET", b"m", b"mv"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"MOVE", b"m", b"2"]).await.0,
    b":1\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"COPY", b"m", b"m", b"DB", b"2"])
      .await
      .0,
    b":0\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"COPY", b"b", b"acopy", b"DB", b"3"])
      .await
      .0,
    b":1\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"2"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"GET", b"m"]).await.0,
    b"$2\r\nmv\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"3"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"GET", b"acopy"]).await.0,
    b"$1\r\n1\r\n"
  );

  // Search works again inside the new generation.
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SELECT", b"4"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(
      &node,
      &mut admin,
      &[
        b"FT.CREATE",
        b"idx",
        b"PREFIX",
        b"1",
        b"doc:",
        b"SCHEMA",
        b"title",
        b"TEXT",
      ],
    )
    .await
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"HSET", b"doc:1", b"title", b"hello"],)
      .await
      .0,
    b":1\r\n"
  );
  let search = run_cmd(&node, &mut admin, &[b"FT.SEARCH", b"idx", b"hello"])
    .await
    .0;
  assert!(
    String::from_utf8_lossy(&search).contains("doc:1"),
    "search must index rows in the new generation, got {search:?}"
  );
}

#[hio::test]
async fn stale_peer_command_replays_after_flushall_without_cdc() {
  let cluster = new_cluster();
  let peer_a = node_server(&cluster, 1);
  let peer_b = node_server(&cluster, 2);
  let mut a = login(&peer_a, 18).await;
  let mut b = login(&peer_b, 19).await;
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"SET", b"k", b"old"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(run_cmd(&peer_b, &mut b, &[b"FLUSHALL"]).await.0, b"+OK\r\n");
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"SET", b"k", b"new"]).await.0,
    b"+OK\r\n",
    "stale peer must replay once against the refreshed generation"
  );
  assert_eq!(
    run_cmd(&peer_b, &mut b, &[b"GET", b"k"]).await.0,
    b"$3\r\nnew\r\n"
  );
  assert_eq!(
    run_cmd(&peer_a, &mut a, &[b"GET", b"k"]).await.0,
    b"$3\r\nnew\r\n"
  );
  yield_now().await;
}

#[test]
fn global_drain_quarantines_invalid_org_generation_task() {
  let cluster = new_cluster();
  let ks = keyspace(&cluster);
  let task = GcTask::new(org(), PhysDb::org_generation(0), 1, cluster.tso_one());
  let queue_key = gc_key(org(), PhysDb::org_generation(0), cluster.tso_one(), 1);
  assert!(parse_gc_key(&queue_key).is_some());
  let write_li = vec![(ks.pack(&queue_key), Some(task.encode().to_vec()))];
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
  let auth = seeded_auth(8, org_store(&cluster, "valkey"), "acme", None, 1, 0);
  let server = attach(&cluster, auth.into(), "valkey");
  let report = block_on(server.drain_all_gc_report(16));
  assert_eq!(report.failed_cnt, 0, "report: {report:?}");
  assert_eq!(report.quarantined_cnt, 1, "report: {report:?}");
  assert_eq!(report.task_cnt, 0);
  assert!(
    cluster
      .get_value(&ks.pack(&queue_key), cluster.tso_one())
      .is_none()
  );
  let quarantine = gc_quarantine_key(&queue_key).expect("quarantine key");
  assert!(
    cluster
      .get_value(&ks.pack(&quarantine), cluster.tso_one())
      .is_some()
  );
}

#[hio::test]
async fn flushall_rebuilds_outbound_stream_for_new_generation() {
  let cluster = new_cluster();
  let node = node_server(&cluster, 1);
  let mut admin = login(&node, 20).await;
  let mut old_replica = login(&node, 21).await;
  open_outbound_stream(&node, &mut old_replica).await;
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"SET", b"k", b"old"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&node, &mut admin, &[b"FLUSHALL"]).await.0,
    b"+OK\r\n"
  );
  let mut new_replica = login(&node, 22).await;
  open_outbound_stream(&node, &mut new_replica).await;

  let tap = node.outbound_tap();
  let old_phys = PhysDb::identity(0).with_gen(0);
  let new_phys = PhysDb::identity(0).with_gen(1);
  let old_change = meta_change(meta_key(org(), old_phys, b"k"), meta_value(7, b"old"), 30);
  assert_eq!(
    tap(&[old_change], 30).expect("old generation tap"),
    0,
    "the old-generation stream must be dropped by FLUSHALL"
  );
  let new_change = meta_change(meta_key(org(), new_phys, b"k"), meta_value(8, b"new"), 31);
  assert_eq!(
    tap(&[new_change], 31).expect("new generation tap"),
    1,
    "the rebuilt stream must project rows of the new generation"
  );
}
