//! Durable GC queue ordering, atomic enqueue, budgets and poison isolation.

use core::{cell::Cell, future::Future, pin::Pin, slice::from_ref, time::Duration};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::{KvClient, KvError, TiKvTxn};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error as StoreError, Expire, GC_GRACE_MS, GcPermitCtx, GcQuarantineReason, GcTask, KeyValue,
  PhysDb, Result as StoreResult, STRING_CHUNK_BYTES, SYS_VALKEY_GC, SYS_VALKEY_GC_END,
  SYS_VALKEY_GC_QUARANTINE, SYS_VALKEY_GC_QUARANTINE_END, SetCfg, UnattachedGcPd, ValkeyKeyspace,
  ValkeyStore, decode_gc_quarantine_value, decode_meta, gc_commit_stamp_key, gc_key,
  gc_quarantine_key, gc_queue_end, meta_key, parse_gc_commit_stamp_key, parse_gc_key,
};
use hio::MockRuntime;

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn set_now(ms: u64) {
  NOW_MS.with(|cell| cell.set(ms));
}

type AttachFuture<'a> = Pin<Box<dyn Future<Output = StoreResult<Vec<Box<str>>>> + 'a>>;
type AfterFuture<'a> = Pin<Box<dyn Future<Output = StoreResult<()>> + 'a>>;

fn empty_attach<'a, B: KvClient + 'static>(
  _txn: &'a mut TiKvTxn<B>,
  _key_li: &'a [&'a [u8]],
) -> AttachFuture<'a> {
  Box::pin(async { Ok(Vec::new()) })
}

fn empty_after<'a>(_name_li: &'a [Box<str>]) -> AfterFuture<'a> {
  Box::pin(async { Ok(()) })
}

fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(async {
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

fn fixture() -> (MockCluster, ValkeyKeyspace, ValkeyStore<MockTiKvClient>) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db())
    .expect("store")
    .with_clock(now_ms);
  (cluster, keyspace, store)
}

fn seed_rows(cluster: &MockCluster, keyspace: &ValkeyKeyspace, row_li: Vec<KeyValue>) {
  let write_li = row_li
    .into_iter()
    .map(|(key, value)| (keyspace.pack(&key), Some(value)))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

fn row_exists(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> bool {
  cluster
    .get_value(&keyspace.pack(key), cluster.tso_one())
    .is_some()
}

fn task_row(version: u64, enqueued_ts: u64) -> (Vec<u8>, Vec<u8>) {
  let task = GcTask::new(org(), phys(), version, enqueued_ts);
  (task.key().expect("queue key"), task.encode().to_vec())
}

#[test]
fn queue_key_orders_shard_due_time_and_task_id() {
  let oid = OrgId::new(7);
  let first = PhysDb::identity(2);
  let second = PhysDb::identity(3);
  let due = gc_key(oid, first, 100, 9);
  let next_task = gc_key(oid, first, 100, 10);
  let later_due = gc_key(oid, first, 101, 1);
  let next_shard = gc_key(oid, second, 0, 1);
  assert!(due < next_task, "task id breaks equal due-time ties");
  assert!(next_task < later_due, "complete due time orders one shard");
  assert!(
    later_due < gc_queue_end(oid, first) && gc_queue_end(oid, first) <= next_shard,
    "shards stay ordered and disjoint"
  );
  assert_eq!(parse_gc_key(&due), Some((oid, first, 9)));

  // Quarantined rows sort outside the live queue range.
  let quarantine = gc_quarantine_key(&due).expect("quarantine key");
  assert!(quarantine.starts_with(SYS_VALKEY_GC_QUARANTINE));
  assert!(quarantine >= SYS_VALKEY_GC_END.to_vec());
  assert!(parse_gc_key(&quarantine).is_none());
}

#[test]
fn enqueue_is_atomic_with_its_drop_stamp() {
  let (cluster, keyspace, store) = fixture();
  let large = vec![b'a'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"k", &large, SetCfg::default())).expect("seed value");
  let meta_row = keyspace.pack(&meta_key(org(), phys(), b"k"));
  let old_version = decode_meta(
    &cluster
      .get_value(&meta_row, cluster.tso_one())
      .expect("meta row"),
  )
  .expect("meta decode")
  .version;

  cluster.inject_prewrite_error(KvError::Conflict);
  assert!(
    block_on(store.del(&[b"k".to_vec()])).is_err(),
    "injected prewrite failure must reject the delete"
  );
  let queue_after_fail: Vec<Vec<u8>> = cluster
    .key_li()
    .into_iter()
    .filter_map(|physical| {
      keyspace
        .strip(&physical)
        .ok()
        .filter(|logical| logical.starts_with(SYS_VALKEY_GC))
        .map(<[u8]>::to_vec)
    })
    .collect();
  assert!(
    queue_after_fail.is_empty(),
    "a failed delete must enqueue no GC row"
  );

  assert_eq!(block_on(store.del(&[b"k".to_vec()])).expect("delete"), 1);
  let ts = cluster.tso_one();
  let mut queue_key_li = Vec::new();
  let mut stamp_version_li = Vec::new();
  for physical in cluster.key_li() {
    let Ok(logical) = keyspace.strip(&physical) else {
      continue;
    };
    if logical.starts_with(SYS_VALKEY_GC) {
      let Some(raw) = cluster.get_value(&physical, ts) else {
        continue;
      };
      let (task_org, task_phys, version) = parse_gc_key(logical).expect("queue key");
      assert_eq!(task_org, org());
      assert_eq!(task_phys, phys());
      assert_eq!(version, old_version);
      let task = GcTask::decode(&raw).expect("task value");
      assert_eq!(task.version.get(), old_version);
      assert_eq!(task.key().expect("task key"), logical);
      queue_key_li.push(logical.to_vec());
    } else if let Some((stamp_org, stamp_phys, version)) = parse_gc_commit_stamp_key(logical) {
      if cluster.get_value(&physical, ts).is_none() {
        continue;
      }
      assert_eq!(stamp_org, org());
      assert_eq!(stamp_phys, phys());
      stamp_version_li.push(version);
    }
  }
  assert_eq!(queue_key_li.len(), 1);
  assert_eq!(stamp_version_li, vec![old_version]);
  let mut queue_end = queue_key_li[0].clone();
  queue_end.push(0);
  assert!(queue_key_li[0] >= SYS_VALKEY_GC.to_vec());
  assert!(queue_end <= SYS_VALKEY_GC_END.to_vec());
}

#[test]
fn page_drain_quarantines_poison_and_processes_normal_rows() {
  let (cluster, keyspace, store) = fixture();
  let poison_key = gc_key(org(), phys(), 0, 5);
  let poison_raw = vec![0_u8; 8];
  let normal_key = gc_key(org(), phys(), 0, 9);
  let normal_task = GcTask::new(org(), phys(), 9, 0);
  let mismatch_key = gc_key(org(), phys(), 1, 6);
  let mismatch_raw = GcTask::new(org(), phys(), 6, 2).encode().to_vec();
  let poison_stamp = gc_commit_stamp_key(org(), phys(), 5);
  let mismatch_stamp = gc_commit_stamp_key(org(), phys(), 6);
  let queue_li = vec![
    (poison_key.clone(), poison_raw.clone()),
    (normal_key.clone(), normal_task.encode().to_vec()),
    (mismatch_key.clone(), mismatch_raw.clone()),
  ];
  let mut row_li = queue_li.clone();
  row_li.extend([
    (poison_stamp.clone(), vec![1_u8; 9]),
    (mismatch_stamp.clone(), vec![1_u8; 9]),
  ]);
  seed_rows(&cluster, &keyspace, row_li);

  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let out = block_on(store.drain_gc_entries_with_pd(&queue_li, 16, &ctx)).expect("page drain");
  assert_eq!(out.report.task_cnt, 1);
  assert_eq!(out.report.deferred_cnt, 0);
  assert_eq!(out.quarantined_cnt, 2);
  assert_eq!(out.failed_cnt, 0);
  assert_eq!(out.consumed_cnt, 3);

  assert!(!row_exists(&cluster, &keyspace, &normal_key));
  assert!(!row_exists(&cluster, &keyspace, &poison_key));
  assert!(!row_exists(&cluster, &keyspace, &mismatch_key));
  assert!(!row_exists(&cluster, &keyspace, &poison_stamp));
  assert!(!row_exists(&cluster, &keyspace, &mismatch_stamp));
  let poison_quarantine = gc_quarantine_key(&poison_key).expect("poison quarantine key");
  let mismatch_quarantine = gc_quarantine_key(&mismatch_key).expect("mismatch quarantine key");
  let poison_stored = cluster
    .get_value(&keyspace.pack(&poison_quarantine), cluster.tso_one())
    .expect("poison quarantine row");
  let poison_entry =
    decode_gc_quarantine_value(&poison_stored).expect("poison quarantine metadata");
  assert_eq!(poison_entry.raw, poison_raw.as_slice());
  assert_eq!(poison_entry.reason, GcQuarantineReason::CorruptValue);
  let mismatch_stored = cluster
    .get_value(&keyspace.pack(&mismatch_quarantine), cluster.tso_one())
    .expect("mismatch quarantine row");
  let mismatch_entry =
    decode_gc_quarantine_value(&mismatch_stored).expect("mismatch quarantine metadata");
  assert_eq!(mismatch_entry.raw, mismatch_raw.as_slice());
  assert_eq!(mismatch_entry.reason, GcQuarantineReason::CorruptValue);
}

#[test]
fn poison_quarantine_commit_failure_keeps_queue_quarantine_and_stamp() {
  let (cluster, keyspace, store) = fixture();
  let poison_key = gc_key(org(), phys(), 0, 5);
  let stamp_key = gc_commit_stamp_key(org(), phys(), 5);
  let poison_raw = vec![0_u8; 8];
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      (poison_key.clone(), poison_raw.clone()),
      (stamp_key.clone(), vec![1_u8; 9]),
    ],
  );
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  cluster.inject_prewrite_error(KvError::Conflict);
  let out =
    block_on(store.drain_gc_entries_with_pd(&[(poison_key.clone(), poison_raw.clone())], 16, &ctx))
      .expect("page drain");
  assert_eq!(out.failed_cnt, 1);
  assert_eq!(out.quarantined_cnt, 0);
  assert_eq!(
    out.report.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert!(row_exists(&cluster, &keyspace, &poison_key));
  assert!(row_exists(&cluster, &keyspace, &stamp_key));
  let quarantine_key = gc_quarantine_key(&poison_key).expect("quarantine key");
  assert!(!row_exists(&cluster, &keyspace, &quarantine_key));
}

#[test]
fn page_drain_stops_at_task_budget_without_skipping_rows() {
  let (cluster, keyspace, store) = fixture();
  let row_li = vec![task_row(11, 0), task_row(12, 0), task_row(13, 0)];
  seed_rows(&cluster, &keyspace, row_li.clone());
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();

  let first = block_on(store.drain_gc_entries_with_pd(&row_li, 1, &ctx)).expect("first page");
  assert_eq!(first.report.task_cnt, 1);
  assert_eq!(first.consumed_cnt, 1);
  assert!(!row_exists(&cluster, &keyspace, &row_li[0].0));
  assert!(row_exists(&cluster, &keyspace, &row_li[1].0));
  assert!(row_exists(&cluster, &keyspace, &row_li[2].0));

  let second =
    block_on(store.drain_gc_entries_with_pd(&row_li[1..], 2, &ctx)).expect("resume page");
  assert_eq!(second.report.task_cnt, 2);
  assert_eq!(second.consumed_cnt, 2);
  assert!(!row_exists(&cluster, &keyspace, &row_li[1].0));
  assert!(!row_exists(&cluster, &keyspace, &row_li[2].0));
}

#[test]
fn injected_commit_failure_keeps_task_and_later_row_proceeds() {
  let (cluster, keyspace, store) = fixture();
  let row_li = vec![task_row(21, 0), task_row(22, 0)];
  seed_rows(&cluster, &keyspace, row_li.clone());
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  cluster.inject_prewrite_error(KvError::Conflict);

  let first = block_on(store.drain_gc_entries_with_pd(&row_li, 16, &ctx)).expect("injected pass");
  assert_eq!(first.failed_cnt, 1);
  assert_eq!(first.report.task_cnt, 1);
  assert_eq!(first.consumed_cnt, 2);
  assert_eq!(
    first.report.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert!(row_exists(&cluster, &keyspace, &row_li[0].0));
  assert!(!row_exists(&cluster, &keyspace, &row_li[1].0));

  let second =
    block_on(store.drain_gc_entries_with_pd(&row_li[..1], 16, &ctx)).expect("recovery pass");
  assert_eq!(second.failed_cnt, 0);
  assert_eq!(second.report.task_cnt, 1);
  assert!(!row_exists(&cluster, &keyspace, &row_li[0].0));
}

#[test]
fn page_drain_flushes_deferred_expiry_before_scanning() {
  let (cluster, keyspace, store) = fixture();
  store.install_expire_hook(empty_attach, empty_after);
  let base = now_ms();
  block_on(store.set(
    b"expired",
    &vec![b'x'; STRING_CHUNK_BYTES + 8],
    SetCfg {
      expire: Some(Expire::Px(1_000)),
      ..SetCfg::default()
    },
  ))
  .expect("seed expiring key");
  let meta_row = keyspace.pack(&meta_key(org(), phys(), b"expired"));
  let expired_version = decode_meta(
    &cluster
      .get_value(&meta_row, cluster.tso_one())
      .expect("expired meta row"),
  )
  .expect("meta decode")
  .version;
  let normal_key = task_row(77, 0);
  seed_rows(&cluster, &keyspace, vec![normal_key.clone()]);
  set_now(base + 1_001);
  assert_eq!(block_on(store.get(b"expired")).expect("expired read"), None);

  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let out =
    block_on(store.drain_gc_entries_with_pd(from_ref(&normal_key), 16, &ctx)).expect("page drain");
  assert_eq!(out.failed_cnt, 0);
  assert!(!row_exists(&cluster, &keyspace, &meta_row));
  assert!(!row_exists(&cluster, &keyspace, &normal_key.0));
  assert_eq!(out.report.next_ready_in, Some(Duration::ZERO));

  let ts = cluster.tso_one();
  let mut queued_expired = false;
  for physical in cluster.key_li() {
    let Ok(logical) = keyspace.strip(&physical) else {
      continue;
    };
    if !logical.starts_with(SYS_VALKEY_GC) {
      continue;
    }
    let Some(raw) = cluster.get_value(&physical, ts) else {
      continue;
    };
    let task = GcTask::decode(&raw).expect("queued task");
    if task.version.get() == expired_version {
      queued_expired = true;
    }
  }
  assert!(
    queued_expired,
    "flushed deferred expiry must enqueue its GC task"
  );
}

#[test]
fn page_drain_rejects_cross_org_rows_and_foreign_quarantine_keys() {
  let (cluster, keyspace, store) = fixture();
  let other_org = OrgId::new(9);
  let other_key = gc_key(other_org, phys(), 0, 5);
  let row_li = vec![(other_key.clone(), vec![0_u8; 8])];
  seed_rows(&cluster, &keyspace, row_li.clone());
  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let err = block_on(store.drain_gc_entries_with_pd(&row_li, 16, &ctx))
    .expect_err("cross-org row rejected");
  assert!(matches!(err, StoreError::Namespace));
  assert!(row_exists(&cluster, &keyspace, &other_key));

  assert!(gc_quarantine_key(SYS_VALKEY_GC_QUARANTINE).is_none());
  assert!(gc_quarantine_key(b"SYS_VALKEY_GD").is_none());
  let valid_key = gc_key(org(), phys(), 0, 5);
  let quarantine_key = gc_quarantine_key(&valid_key).expect("valid quarantine key");
  assert!(quarantine_key.as_slice() >= SYS_VALKEY_GC_QUARANTINE);
  assert!(quarantine_key.as_slice() < SYS_VALKEY_GC_QUARANTINE_END);
  assert!(keyspace.guard_system_key(org(), &quarantine_key).is_ok());
  assert!(matches!(
    keyspace.guard_system_key(OrgId::new(2), &quarantine_key),
    Err(StoreError::Namespace)
  ));
}
