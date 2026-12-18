//! Queue tests share one mock runtime and one logical clock per test thread.
use core::{cell::Cell, future::Future};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, tso_physical_ms};
use anydb_kv::{TiKvTxn, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{KeyWakeInbox, QueueCfg, ValkeyQueue, encode_i64};
use anydb_valkey_store::{
  GC_GRACE_MS, GcDenyReason, GcPermitCtx, GcTask, PhysDb, SubTag, UnattachedGcPd, ValkeyKeyspace,
  ValkeyStore, gc_queue_end, gc_queue_prefix, sub_key,
};
use hio::MockRuntime;

pub(super) use super::proxy::{KvClientHook, ProxyKvClient};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
  static RT: MockRuntime = MockRuntime::new().expect("mock runtime");
}

pub(super) fn block_on<F: Future>(fut: F) -> F::Output {
  RT.with(|rt| rt.block_on(fut))
}

/// Give phase-two commits a turn before dropping the per-operation runtime.
pub(super) fn settle<F: Future>(fut: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

pub(super) fn join2<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
  block_on(hio::join(a, b))
}

pub(super) fn db() -> DatabaseId {
  DatabaseId::new(2)
}

pub(super) fn org() -> OrgId {
  OrgId::new(1)
}

pub(super) fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

pub(super) fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

pub(super) fn v(text: &str) -> Vec<u8> {
  text.as_bytes().to_vec()
}

pub(super) fn item(idx: usize) -> Vec<u8> {
  format!("v{idx}").into_bytes()
}

pub(super) fn set_now(ms: u64) {
  NOW_MS.with(|cell| cell.set(ms));
}

pub(super) fn setup_pair() -> (
  ValkeyQueue<MockTiKvClient>,
  ValkeyQueue<MockTiKvClient>,
  MockCluster,
  ValkeyKeyspace,
) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let first_inbox = Rc::new(KeyWakeInbox::new());
  let second_inbox = Rc::new(KeyWakeInbox::new());
  let first_handle = first_inbox.handle();
  let second_handle = second_inbox.handle();
  let first = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    org(),
    db(),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(now_ms)
  .with_wake_inbox(first_inbox)
  .with_wake_fanout(vec![second_handle]);
  let second = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(now_ms)
  .with_wake_inbox(second_inbox)
  .with_wake_fanout(vec![first_handle]);
  (first, second, cluster, keyspace)
}

pub(super) fn setup_with(
  cfg: QueueCfg,
) -> (ValkeyQueue<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(client, keyspace.clone(), org(), db(), cfg)
    .unwrap()
    .with_clock(now_ms);
  (queue, cluster, keyspace)
}

pub(super) fn setup() -> (ValkeyQueue<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  setup_with(QueueCfg::default())
}

/// Promote on the second append.
pub(super) fn autoid_queue() -> (ValkeyQueue<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  setup_with(QueueCfg {
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  })
}

pub(super) fn optimistic_txn(cluster: &MockCluster) -> TiKvTxn<MockTiKvClient> {
  let codec = cluster.codec("anydb").unwrap();
  let client = MockTiKvClient::new(cluster.clone(), codec);
  block_on(TiKvTxn::begin(
    client,
    TxnCfg::optimistic(),
    TimeoutBudget::empty(),
  ))
  .unwrap()
}

/// Builds the physical data row key of one list chunk sequence.
pub(super) fn chunk_key(
  keyspace: &ValkeyKeyspace,
  org_id: OrgId,
  phys_db: PhysDb,
  version: u64,
  seq: i64,
) -> Vec<u8> {
  keyspace.pack(&sub_key(
    org_id,
    phys_db,
    version,
    SubTag::Data,
    &encode_i64(seq),
  ))
}

/// Builds a queue and store pair without a deterministic clock so the real GC
/// lease window applies to enqueued tasks.
pub(super) fn setup_timed_with(
  cfg: QueueCfg,
) -> (
  ValkeyQueue<MockTiKvClient>,
  ValkeyStore<MockTiKvClient>,
  MockCluster,
  ValkeyKeyspace,
) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let queue_client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let store_client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(queue_client, keyspace.clone(), org(), db(), cfg).unwrap();
  let store = ValkeyStore::new(store_client, keyspace.clone(), org(), db()).unwrap();
  (queue, store, cluster, keyspace)
}

/// Decodes every GC task queued for the shared org and physical database.
pub(super) fn gc_task_li(cluster: &MockCluster, keyspace: &ValkeyKeyspace) -> Vec<GcTask> {
  let begin = keyspace.pack(&gc_queue_prefix(org(), phys()));
  let end = keyspace.pack(&gc_queue_end(org(), phys()));
  cluster
    .scan_range(&begin, &end, cluster.tso_one(), 256)
    .into_iter()
    .map(|(_, raw)| GcTask::decode(&raw).unwrap())
    .collect()
}

/// Asserts every queued task carries a complete TSO rather than milliseconds.
pub(super) fn assert_full_tso_task_li(cluster: &MockCluster, task_li: &[GcTask]) {
  let now = cluster.tso_one();
  assert!(!task_li.is_empty(), "fixture must queue at least one task");
  for task in task_li {
    assert!(
      task.enqueued_ts.get() <= now,
      "enqueue TSO must not exceed the observed TSO"
    );
    assert!(
      task.enqueued_ts.get() > tso_physical_ms(now),
      "enqueue stamp must be a complete TSO, not truncated milliseconds"
    );
  }
}

/// Asserts the queued task is denied by the grace window and then by both
/// local and remote active-read barriers once the window elapses.
pub(super) fn assert_grace_and_read_barrier_denied(
  store: &ValkeyStore<MockTiKvClient>,
  cluster: &MockCluster,
) {
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let report = block_on(store.drain_scope_gc_with_pd(64, &ctx)).unwrap();
  assert_eq!(report.task_cnt, 0);
  assert!(
    report.deny_reason_li.contains(&GcDenyReason::GraceWindow),
    "a just-enqueued full TSO must stay inside the lease window"
  );

  let guard = store.pin_active_read(1).expect("local read guard");
  cluster.advance_physical_ms(GC_GRACE_MS + 1);
  let report = block_on(store.drain_scope_gc_with_pd(64, &ctx)).unwrap();
  assert_eq!(report.task_cnt, 0);
  assert!(
    report
      .deny_reason_li
      .contains(&GcDenyReason::LocalReadActive),
    "an active local read must deny physical destruction"
  );

  drop(guard);
  let remote_ctx = GcPermitCtx::<UnattachedGcPd> {
    pd: None,
    remote_read_floor: Some(1),
    lock_proof: None,
    require_proof: false,
  };
  let report = block_on(store.drain_scope_gc_with_pd(64, &remote_ctx)).unwrap();
  assert_eq!(report.task_cnt, 0);
  assert!(
    report
      .deny_reason_li
      .contains(&GcDenyReason::RemoteReadActive),
    "a remote read barrier must deny physical destruction"
  );
}
