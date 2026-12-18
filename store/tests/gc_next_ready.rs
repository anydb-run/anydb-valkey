//! Earliest-ready wakeup reporting of the background store GC drain.

use core::future::Future;
use std::time::Duration;

use anydb_base::{DatabaseId, OrgId, Tso, tso_physical_ms};
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  GC_GRACE_MS, GcDenyReason, GcDrain, GcPermitCtx, GcTask, PhysDb, SetCfg, UnattachedGcPd,
  ValkeyKeyspace, ValkeyStore, decode_meta, meta_key,
};
use hio::MockRuntime;

mod support;

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn org() -> OrgId {
  OrgId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

/// Store without a deterministic clock, so the lease window applies.
fn timed_store() -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  (store, cluster, keyspace)
}

/// Store with a deterministic clock, so every queued task is immediately ready.
fn ready_store() -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let (store, cluster, keyspace) = timed_store();
  (store.with_clock(|| 1_700_000_000_000), cluster, keyspace)
}

fn large(byte: u8) -> Vec<u8> {
  vec![byte; 140_000]
}

fn version_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> u64 {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  decode_meta(&raw).unwrap().version
}

fn seed_tasks(cluster: &MockCluster, keyspace: &ValkeyKeyspace, task_li: &[GcTask]) {
  let write_li = task_li
    .iter()
    .map(|task| {
      (
        keyspace.pack(&task.key().unwrap()),
        Some(task.encode().to_vec()),
      )
    })
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

/// Current cluster physical millisecond composed with logical zero.
fn physical_zero(cluster: &MockCluster) -> u64 {
  let physical = tso_physical_ms(cluster.tso_one());
  Tso::compose(physical, 0).unwrap().get()
}

fn discarded_version(
  store: &ValkeyStore<MockTiKvClient>,
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  key: &[u8],
) -> u64 {
  block_on(store.set(key, &large(b'a'), SetCfg::default())).unwrap();
  version_of(cluster, keyspace, key)
}

#[test]
fn empty_queue_reports_no_pending_wake() {
  let (store, ..) = timed_store();
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain, GcDrain::default());
  assert_eq!(drain.next_ready_in, None);
}

#[test]
fn queued_task_reports_remaining_lease_window() {
  let (store, cluster, keyspace) = timed_store();
  let version = discarded_version(&store, &cluster, &keyspace, b"k");
  let enqueued = physical_zero(&cluster);
  seed_tasks(
    &cluster,
    &keyspace,
    &[GcTask::new(org(), phys(), version, enqueued)],
  );

  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 0);
  assert_eq!(
    drain.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );

  cluster.advance_physical_ms(1_500);
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 0);
  assert_eq!(
    drain.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS - 1_500))
  );

  cluster.advance_physical_ms(1_500);
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert_eq!(drain.next_ready_in, None);
}

#[test]
fn lease_window_boundary_becomes_ready_after_the_last_millisecond() {
  let (store, cluster, keyspace) = timed_store();
  let version = discarded_version(&store, &cluster, &keyspace, b"k");
  let enqueued = physical_zero(&cluster);
  seed_tasks(
    &cluster,
    &keyspace,
    &[GcTask::new(org(), phys(), version, enqueued)],
  );

  cluster.advance_physical_ms(GC_GRACE_MS - 1);
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 0);
  assert_eq!(drain.next_ready_in, Some(Duration::from_millis(1)));

  cluster.advance_physical_ms(1);
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert_eq!(drain.next_ready_in, None);
}

#[test]
fn max_task_truncation_reports_immediate_continuation() {
  let (store, cluster, keyspace) = ready_store();
  let first = discarded_version(&store, &cluster, &keyspace, b"a");
  let second = discarded_version(&store, &cluster, &keyspace, b"b");
  seed_tasks(
    &cluster,
    &keyspace,
    &[
      GcTask::new(org(), phys(), first, 0),
      GcTask::new(org(), phys(), second, 0),
    ],
  );

  let drain = block_on(store.drain_gc(1)).unwrap();
  assert_eq!(
    drain,
    GcDrain {
      task_cnt: 1,
      next_ready_in: Some(Duration::ZERO),
    }
  );
  let drain = block_on(store.drain_gc(1)).unwrap();
  assert_eq!(
    drain,
    GcDrain {
      task_cnt: 1,
      next_ready_in: None,
    }
  );
  assert_eq!(block_on(store.drain_gc(1)).unwrap(), GcDrain::default());
}

#[test]
fn denied_task_is_retried_and_keeps_earliest_wake() {
  let (store, cluster, keyspace) = timed_store();
  let denied = discarded_version(&store, &cluster, &keyspace, b"denied");
  let pending = discarded_version(&store, &cluster, &keyspace, b"pending");
  let pending_ts = physical_zero(&cluster);
  seed_tasks(
    &cluster,
    &keyspace,
    &[
      GcTask::new(org(), phys(), denied, 10),
      GcTask::new(org(), phys(), pending, pending_ts),
    ],
  );

  let guard = store.pin_active_read(5).expect("active read guard");
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let report = block_on(store.drain_scope_gc_with_pd(8, &ctx)).unwrap();
  assert_eq!(report.task_cnt, 0);
  assert!(
    report
      .deny_reason_li
      .contains(&GcDenyReason::LocalReadActive)
  );
  assert!(report.deny_reason_li.contains(&GcDenyReason::GraceWindow));
  assert_eq!(
    report.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );

  drop(guard);
  cluster.advance_physical_ms(GC_GRACE_MS);
  let report = block_on(store.drain_scope_gc_with_pd(8, &ctx)).unwrap();
  assert_eq!(report.task_cnt, 2);
  assert_eq!(report.next_ready_in, None);
}

#[test]
fn single_denied_task_reports_bounded_retry_wait() {
  let (store, cluster, keyspace) = timed_store();
  let denied = discarded_version(&store, &cluster, &keyspace, b"denied");
  seed_tasks(
    &cluster,
    &keyspace,
    &[GcTask::new(org(), phys(), denied, 10)],
  );

  let guard = store.pin_active_read(5).expect("active read guard");
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let report = block_on(store.drain_scope_gc_with_pd(8, &ctx)).unwrap();
  assert_eq!(report.task_cnt, 0);
  assert!(
    report
      .deny_reason_li
      .contains(&GcDenyReason::LocalReadActive)
  );
  let wait = report
    .next_ready_in
    .expect("a lone denied task must still arm a retry wake");
  assert!(wait > Duration::ZERO);
  assert!(wait <= Duration::from_millis(GC_GRACE_MS));

  drop(guard);
  let report = block_on(store.drain_scope_gc_with_pd(8, &ctx)).unwrap();
  assert_eq!(report.task_cnt, 1);
  assert_eq!(report.next_ready_in, None);
}

#[test]
fn retryable_stamp_repair_reports_bounded_retry_wait() {
  let (store, cluster, keyspace) = timed_store();
  discarded_version(&store, &cluster, &keyspace, b"k");
  let crashed = ValkeyStore::new(
    support::no_gc_finalise_client(MockTiKvClient::new(
      cluster.clone(),
      keyspace.codec().clone(),
    )),
    keyspace.clone(),
    org(),
    db(),
  )
  .unwrap();
  block_on(crashed.set(b"k", &large(b'b'), SetCfg::default())).unwrap();

  cluster.inject_prewrite_error(KvError::Conflict);
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let report = block_on(store.drain_scope_gc_with_pd(8, &ctx)).unwrap();
  assert_eq!(report.task_cnt, 0);
  assert_eq!(report.repaired_cnt, 0);
  assert!(
    report
      .deny_reason_li
      .contains(&GcDenyReason::UnfinalisedCommitBound)
  );
  let wait = report
    .next_ready_in
    .expect("a retryable stamp repair must arm a retry wake");
  assert!(wait > Duration::ZERO);
  assert!(wait <= Duration::from_millis(GC_GRACE_MS));

  let report = block_on(store.drain_scope_gc_with_pd(8, &ctx)).unwrap();
  assert_eq!(report.repaired_cnt, 1);
  assert!(
    report.task_cnt == 0 && report.next_ready_in.is_some(),
    "the repaired task must wait out its grace window: {report:?}"
  );
}

#[test]
fn scan_budget_on_only_denied_tasks_does_not_request_immediate_retry() {
  let (store, cluster, keyspace) = timed_store();
  let task_li: Vec<GcTask> = (1..=4_100_u64)
    .map(|version| GcTask::new(org(), phys(), version, 10))
    .collect();
  seed_tasks(&cluster, &keyspace, &task_li);

  let guard = store.pin_active_read(5).expect("active read guard");
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let report = block_on(store.drain_scope_gc_with_pd(8, &ctx)).unwrap();
  assert_eq!(report.task_cnt, 0);
  assert_eq!(report.deferred_cnt, 4_096);
  assert!(
    report
      .deny_reason_li
      .contains(&GcDenyReason::LocalReadActive)
  );
  let wait = report
    .next_ready_in
    .expect("a no-progress scan must not park forever");
  assert_ne!(wait, Duration::ZERO, "a no-progress scan must not spin");
  assert!(wait <= Duration::from_millis(GC_GRACE_MS));
  drop(guard);
}
