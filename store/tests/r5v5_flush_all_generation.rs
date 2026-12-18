//! `r5v5` org-generation `FLUSHALL` tests for `ValkeyStore`.

use core::future::Future;
use std::{
  cell::Cell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  ActiveReadTracker, DbMapCache, DbMapEntry, DbSpace, Error, FLUSH_ALL_SYNC_WAIT_MS, GC_GRACE_MS,
  GcCommitStamp, GcPermitCtx, GcTask, PhysDb, SetCfg, UnattachedGcPd, ValkeyKeyspace, ValkeyStore,
  db_dir_key, db_map_encode, db_map_key, gc_commit_stamp_key, gc_key, gc_quarantine_key, meta_key,
  org_gen_decode, org_gen_key, storage_usage_log, track_storage_usage, usage_owner_key,
};
use hio::MockRuntime;

mod support;

type WriteList = Vec<(Vec<u8>, Option<Vec<u8>>)>;

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn org() -> OrgId {
  OrgId::new(1)
}

struct Fixture {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

impl Fixture {
  fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  fn client(&self) -> MockTiKvClient {
    MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone())
  }

  fn store(&self, db_id: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), org(), db_id)
      .expect("store")
      .with_clock(now_ms)
  }

  fn timed_store(
    &self,
    db_id: DatabaseId,
    tracker: Rc<ActiveReadTracker>,
  ) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), org(), db_id)
      .expect("store")
      .with_active_read(tracker)
  }

  fn store_at(&self, db_id: DatabaseId, entry: DbMapEntry) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), org(), db_id)
      .expect("store")
      .with_db_map(entry)
      .with_clock(now_ms)
  }

  async fn resolve(&self, db_id: DatabaseId) -> DbMapEntry {
    let cache = DbMapCache::new();
    cache
      .resolve(&self.client(), &self.keyspace, org(), db_id.get(), false)
      .await
      .expect("resolve")
  }

  fn physical(&self, logical: &[u8]) -> Vec<u8> {
    self.keyspace.pack(logical)
  }
}

#[test]
fn flush_all_switches_generation_with_constant_rows_and_no_map_scan() {
  let fx = Fixture::new();
  let mut store_li = Vec::new();
  for idx in 0..64_u64 {
    let db_id = DatabaseId::new(idx * 7);
    let store = fx.store(db_id);
    block_on(store.set(b"k", format!("v{idx}").as_bytes(), SetCfg::default())).unwrap();
    store_li.push(store);
  }
  let db7 = DatabaseId::new(7);
  let map_key = fx.physical(&db_map_key(org(), 7));
  let map_before = fx
    .cluster
    .get_value(&map_key, fx.cluster.tso_one())
    .expect("db7 map row");
  let scan_before = fx.cluster.scan_call_cnt();
  let key_before = fx.cluster.key_li();
  let expected_added = if key_before.contains(&fx.physical(&db_dir_key(org()))) {
    4
  } else {
    5
  };
  let store0 = fx.store(DatabaseId::new(0));
  let rotation_li = block_on(store0.flush_all_db()).unwrap();
  assert_eq!(rotation_li.len(), 1);
  assert_eq!(rotation_li[0].old, PhysDb::org_generation(0));
  assert_eq!(rotation_li[0].new, PhysDb::org_generation(1));
  assert_eq!(
    fx.cluster.scan_call_cnt(),
    scan_before,
    "FLUSHALL must not scan the logical database map rows"
  );
  let added_cnt = fx
    .cluster
    .key_li()
    .into_iter()
    .filter(|key| !key_before.contains(key))
    .count();
  assert_eq!(
    added_cnt, expected_added,
    "one generation switch adds only constant metadata and GC rows"
  );
  assert_eq!(
    fx.cluster.get_value(&map_key, fx.cluster.tso_one()),
    Some(map_before.clone()),
    "FLUSHALL must not rewrite logical map rows"
  );
  let gen_raw = fx
    .cluster
    .get_value(&fx.physical(&org_gen_key(org())), fx.cluster.tso_one())
    .expect("generation row");
  assert_eq!(org_gen_decode(Some(gen_raw.as_slice())).unwrap(), 1);
  assert!(
    fx.cluster
      .get_value(&fx.physical(&db_map_key(org(), 0)), fx.cluster.tso_one())
      .is_none(),
    "database zero keeps no bootstrap row"
  );

  let stale = &store_li[1];
  let err = block_on(stale.set(b"k", b"stale", SetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::DbEpochMismatch));
  let entry = block_on(fx.resolve(db7));
  assert_eq!(entry.phys.org_gen(), 1);
  assert_eq!(entry.phys.space(), DbSpace::Identity);
  assert_eq!(entry.db_epoch, 0);
  let fresh = fx.store_at(db7, entry);
  assert_eq!(block_on(fresh.get(b"k")).unwrap(), None);
  block_on(fresh.set(b"k", b"fresh", SetCfg::default())).unwrap();
  assert_eq!(block_on(fresh.get(b"k")).unwrap(), Some(b"fresh".to_vec()));
  assert_eq!(block_on(store0.get(b"k")).unwrap(), None);
  block_on(store0.set(b"zero", b"new", SetCfg::default())).unwrap();
  assert_eq!(
    block_on(store0.get(b"zero")).unwrap(),
    Some(b"new".to_vec())
  );

  let old_phys = PhysDb::identity(7);
  let old_meta_key = fx.physical(&meta_key(org(), old_phys, b"k"));
  assert!(
    fx.cluster
      .get_value(&old_meta_key, fx.cluster.tso_one())
      .is_some(),
    "retired generation stays readable until its durable GC task runs"
  );
  let gc_store = ValkeyStore::new(fx.client(), fx.keyspace.clone(), org(), DatabaseId::new(0))
    .expect("gc store")
    .with_db_map(DbMapEntry {
      phys: PhysDb::org_generation(0),
      db_epoch: 0,
    })
    .with_clock(now_ms);
  let drain = block_on(gc_store.drain_gc(16)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(
    fx.cluster
      .get_value(&old_meta_key, fx.cluster.tso_one())
      .is_none()
  );
  assert!(
    fx.cluster
      .get_value(&fx.physical(&org_gen_key(org())), fx.cluster.tso_one())
      .is_some(),
    "generation row is outside the destroyed user range"
  );
  assert_eq!(
    fx.cluster.get_value(&map_key, fx.cluster.tso_one()),
    Some(map_before)
  );
}

#[test]
fn flush_all_sync_timeout_keeps_generation_switch_and_durable_task() {
  let fx = Fixture::new();
  let tracker = Rc::new(ActiveReadTracker::new());
  let store = fx.timed_store(DatabaseId::new(0), Rc::clone(&tracker));
  block_on(store.set(b"k", b"old", SetCfg::default())).unwrap();
  let pin_ts = fx.cluster.tso_one();
  let guard = store.pin_active_read(pin_ts).expect("active read pin");
  let started = Instant::now();
  let err = block_on(store.flush_all_db_sync()).unwrap_err();
  assert!(matches!(err, Error::FlushAllSyncTimeout));
  assert!(started.elapsed() >= Duration::from_millis(FLUSH_ALL_SYNC_WAIT_MS - 100));
  assert!(
    store.active_read_floor().is_some(),
    "the timed wait never releases the caller pin"
  );
  drop(guard);

  let fresh = fx.store_at(DatabaseId::new(0), DbMapEntry::identity(0).with_org_gen(1));
  assert_eq!(block_on(fresh.get(b"k")).unwrap(), None);
  block_on(fresh.set(b"k", b"new", SetCfg::default())).unwrap();
  assert_eq!(block_on(fresh.get(b"k")).unwrap(), Some(b"new".to_vec()));

  let old_meta_key = fx.physical(&meta_key(org(), PhysDb::identity(0), b"k"));
  assert!(
    fx.cluster
      .get_value(&old_meta_key, fx.cluster.tso_one())
      .is_some(),
    "the timed-out foreground call must leave the retired range intact"
  );
  let gc_store = ValkeyStore::new(fx.client(), fx.keyspace.clone(), org(), DatabaseId::new(0))
    .expect("gc store")
    .with_db_map(DbMapEntry {
      phys: PhysDb::org_generation(0),
      db_epoch: 0,
    })
    .with_active_read(tracker)
    .with_clock(now_ms);
  let drain = block_on(gc_store.drain_gc(16)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(
    fx.cluster
      .get_value(&old_meta_key, fx.cluster.tso_one())
      .is_none()
  );
}

#[test]
fn flush_all_keeps_constant_rows_for_sparse_map_sizes() {
  let mut baseline_added = None;
  for count in [1_u64, 10_000, 1_000_000] {
    let fx = Fixture::new();
    let write_li: WriteList = (1..=count)
      .map(|db_id| {
        let key = fx.physical(&db_map_key(org(), db_id));
        (
          key,
          Some(db_map_encode(DbMapEntry::identity(db_id)).to_vec()),
        )
      })
      .collect();
    let start_ts = fx.cluster.tso_one();
    let commit_ts = fx.cluster.tso_one();
    fx.cluster.commit_write(write_li, start_ts, commit_ts, 0);
    let scan_before = fx.cluster.scan_call_cnt();
    let prewrite_before = fx.cluster.prewrite_call_cnt();
    let key_before = fx.cluster.key_li().len();
    let store0 = fx.store(DatabaseId::new(0));
    let rotation_li = block_on(store0.flush_all_db()).unwrap();
    assert_eq!(rotation_li.len(), 1, "count={count}");
    assert_eq!(
      fx.cluster.scan_call_cnt(),
      scan_before,
      "FLUSHALL must not scan {count} sparse map rows"
    );
    assert_eq!(
      fx.cluster.prewrite_call_cnt(),
      prewrite_before.saturating_add(2),
      "generation switch and stamp finalisation must commit twice for count={count}"
    );
    let key_after = fx.cluster.key_li().len();
    let added = key_after.saturating_sub(key_before);
    match baseline_added {
      Some(expected) => assert_eq!(added, expected, "row delta changed at count={count}"),
      None => baseline_added = Some(added),
    }
    let gen_raw = fx
      .cluster
      .get_value(&fx.physical(&org_gen_key(org())), fx.cluster.tso_one())
      .expect("generation row");
    assert_eq!(org_gen_decode(Some(gen_raw.as_slice())).unwrap(), 1);
  }
}

#[test]
fn flush_all_sync_deletes_queue_row_after_stamp_repair() {
  let fx = Fixture::new();
  let store = ValkeyStore::new(
    support::no_gc_finalise_client(fx.client()),
    fx.keyspace.clone(),
    org(),
    DatabaseId::new(0),
  )
  .expect("store")
  .with_clock(now_ms);
  block_on(store.set(b"k", b"old", SetCfg::default())).unwrap();
  let rotation_li = block_on(store.flush_all_db()).unwrap();
  let rotation = rotation_li[0];
  let old_phys = PhysDb::org_generation(0);
  let old_queue_key = fx.physical(&gc_key(org(), old_phys, rotation.enqueued_ts, 0));
  assert!(
    fx.cluster
      .get_value(&old_queue_key, fx.cluster.tso_one())
      .is_some(),
    "rotation task starts at the original enqueue timestamp"
  );

  let tracker = Rc::new(ActiveReadTracker::new());
  let guard = tracker.pin(rotation.enqueued_ts).expect("active read pin");
  let gc_store = ValkeyStore::new(fx.client(), fx.keyspace.clone(), org(), DatabaseId::new(0))
    .expect("gc store")
    .with_db_map(DbMapEntry {
      phys: old_phys,
      db_epoch: 0,
    })
    .with_active_read(Rc::clone(&tracker))
    .with_clock(now_ms);
  let drain = block_on(gc_store.drain_gc(16)).unwrap();
  assert_eq!(
    drain.task_cnt, 0,
    "active read keeps the repaired task queued"
  );
  drop(guard);

  let stamp_key = fx.physical(&gc_commit_stamp_key(org(), old_phys, 0));
  let stamp_raw = fx
    .cluster
    .get_value(&stamp_key, fx.cluster.tso_one())
    .expect("commit stamp");
  let stamp = GcCommitStamp::decode(&stamp_raw).unwrap();
  assert!(stamp.is_finalized());
  let repaired_ts = stamp.queue_ts.get();
  assert_ne!(repaired_ts, rotation.enqueued_ts);
  let repaired_queue_key = fx.physical(&gc_key(org(), old_phys, repaired_ts, 0));
  assert!(
    fx.cluster
      .get_value(&repaired_queue_key, fx.cluster.tso_one())
      .is_some(),
    "background repair re-indexes the queue row at the conservative TSO"
  );
  assert!(
    fx.cluster
      .get_value(&old_queue_key, fx.cluster.tso_one())
      .is_none()
  );

  let old_meta_key = fx.physical(&meta_key(org(), PhysDb::identity(0), b"k"));
  assert!(
    fx.cluster
      .get_value(&old_meta_key, fx.cluster.tso_one())
      .is_some()
  );
  block_on(
    store
      .flush_all_db_sync_after_commit(&rotation_li, &GcPermitCtx::<UnattachedGcPd>::unattached()),
  )
  .unwrap();
  assert!(
    fx.cluster
      .get_value(&repaired_queue_key, fx.cluster.tso_one())
      .is_none(),
    "sync destroy must delete the repaired queue key"
  );
  assert!(
    fx.cluster
      .get_value(&stamp_key, fx.cluster.tso_one())
      .is_none()
  );
  assert!(
    fx.cluster
      .get_value(&old_meta_key, fx.cluster.tso_one())
      .is_none()
  );
}

#[test]
fn flush_all_sync_refreshes_observed_tso_before_destroy() {
  let fx = Fixture::new();
  let store =
    ValkeyStore::new(fx.client(), fx.keyspace.clone(), org(), DatabaseId::new(0)).expect("store");
  block_on(store.set(b"k", b"old", SetCfg::default())).unwrap();
  let rotation_li = block_on(store.flush_all_db()).unwrap();
  let old_meta_key = fx.physical(&meta_key(org(), PhysDb::identity(0), b"k"));
  assert!(
    fx.cluster
      .get_value(&old_meta_key, fx.cluster.tso_one())
      .is_some()
  );
  fx.cluster.advance_physical_ms(GC_GRACE_MS + 200);
  block_on(
    store
      .flush_all_db_sync_after_commit(&rotation_li, &GcPermitCtx::<UnattachedGcPd>::unattached()),
  )
  .unwrap();
  assert!(
    !fx.cluster.destroy_li().is_empty(),
    "fresh TSO must allow the synchronous destroy after the grace window"
  );
  assert!(
    fx.cluster
      .get_value(&old_meta_key, fx.cluster.tso_one())
      .is_none()
  );
}

#[test]
fn missing_generation_row_is_zero_for_fence_and_lease() {
  let fx = Fixture::new();
  let db_id = DatabaseId::new(3);
  let store = fx.store_at(
    db_id,
    DbMapEntry {
      phys: PhysDb::identity(3).with_gen(1),
      db_epoch: 0,
    },
  );
  let err = block_on(store.set(b"k", b"v", SetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::DbEpochMismatch));
  let lease = block_on(store.acquire_db_map_lease()).unwrap();
  assert_eq!(lease.entry.phys.org_gen(), 0);
  assert_eq!(lease.entry.phys.id(), 3);
  assert_eq!(lease.entry.db_epoch, 0);
}

#[test]
fn org_generation_task_rejects_nonzero_version_and_local_drain_quarantines() {
  let fx = Fixture::new();
  let old_phys = PhysDb::org_generation(0);
  let ts = fx.cluster.tso_one();
  let invalid = GcTask::new(org(), old_phys, 1, ts);
  let valid = GcTask::new(org(), old_phys, 0, ts);
  let invalid_raw = invalid.encode();
  assert!(matches!(
    GcTask::decode(&invalid_raw),
    Err(Error::CorruptMeta)
  ));
  assert!(GcTask::decode(&valid.encode()).is_ok());
  let invalid_queue_key = gc_key(org(), old_phys, ts, 1);
  fx.cluster.commit_write(
    vec![(fx.physical(&invalid_queue_key), Some(invalid_raw.to_vec()))],
    ts,
    fx.cluster.tso_one(),
    0,
  );
  let gc_store = fx.store_at(
    DatabaseId::new(0),
    DbMapEntry {
      phys: old_phys,
      db_epoch: 0,
    },
  );
  let drain = block_on(gc_store.drain_gc(16)).unwrap();
  assert_eq!(drain.task_cnt, 0);
  assert!(
    fx.cluster
      .get_value(&fx.physical(&invalid_queue_key), fx.cluster.tso_one())
      .is_none(),
    "semantic corrupt OrgGeneration row must leave the live queue"
  );
  let quarantine_key = gc_quarantine_key(&invalid_queue_key).expect("quarantine key");
  assert!(
    fx.cluster
      .get_value(&fx.physical(&quarantine_key), fx.cluster.tso_one())
      .is_some(),
    "semantic corrupt row must be isolated in quarantine"
  );
}

#[test]
fn flush_all_without_observer_skips_owner_scan_and_gc_cleans_owner_rows() {
  let fx = Fixture::new();
  let store0 = fx.store(DatabaseId::new(0));
  let store1 = fx.store(DatabaseId::new(1));
  let create_log = storage_usage_log();
  block_on(track_storage_usage(Some(101), create_log, async {
    store0.set(b"k0", b"v0", SetCfg::default()).await.unwrap();
    store1.set(b"k1", b"v1", SetCfg::default()).await.unwrap();
  }));
  let owner0 = fx.physical(&usage_owner_key(&meta_key(
    org(),
    PhysDb::identity(0),
    b"k0",
  )));
  let owner1 = fx.physical(&usage_owner_key(&meta_key(
    org(),
    PhysDb::identity(1),
    b"k1",
  )));
  assert!(
    fx.cluster
      .get_value(&owner0, fx.cluster.tso_one())
      .is_some()
  );
  assert!(
    fx.cluster
      .get_value(&owner1, fx.cluster.tso_one())
      .is_some()
  );
  let scan_before = fx.cluster.scan_call_cnt();
  let rotation_li = block_on(store0.flush_all_db()).unwrap();
  assert_eq!(rotation_li.len(), 1);
  assert_eq!(
    fx.cluster.scan_call_cnt(),
    scan_before,
    "FLUSHALL without a usage observer must not scan owner records"
  );
  assert!(
    fx.cluster
      .get_value(&owner0, fx.cluster.tso_one())
      .is_some(),
    "retired generation keeps its owner rows until GC runs"
  );
  let gc_store = fx.store_at(
    DatabaseId::new(0),
    DbMapEntry {
      phys: PhysDb::org_generation(0),
      db_epoch: 0,
    },
  );
  let drain = block_on(gc_store.drain_gc(16)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(
    fx.cluster
      .get_value(&owner0, fx.cluster.tso_one())
      .is_none()
  );
  assert!(
    fx.cluster
      .get_value(&owner1, fx.cluster.tso_one())
      .is_none()
  );

  let fresh0 = fx.store_at(DatabaseId::new(0), DbMapEntry::identity(0).with_org_gen(1));
  let fresh1 = fx.store_at(DatabaseId::new(1), DbMapEntry::identity(1).with_org_gen(1));
  assert_eq!(block_on(fresh0.get(b"k0")).unwrap(), None);
  assert_eq!(block_on(fresh1.get(b"k1")).unwrap(), None);
  block_on(track_storage_usage(
    Some(101),
    storage_usage_log(),
    fresh0.set(b"k0", b"v0", SetCfg::default()),
  ))
  .unwrap();
  let fresh_owner = fx.physical(&usage_owner_key(&meta_key(
    org(),
    PhysDb::identity(0).with_gen(1),
    b"k0",
  )));
  assert_ne!(fresh_owner, owner0);
  assert!(
    fx.cluster
      .get_value(&fresh_owner, fx.cluster.tso_one())
      .is_some(),
    "new generation keeps its own owner row"
  );
}

#[test]
fn flush_all_with_usage_log_reports_every_retired_owner_once() {
  let fx = Fixture::new();
  let store0 = fx.store(DatabaseId::new(0));
  let store1 = fx.store(DatabaseId::new(1));
  let create_log = storage_usage_log();
  block_on(track_storage_usage(Some(101), create_log.clone(), async {
    store0.set(b"k0", b"v0", SetCfg::default()).await.unwrap();
    store1.set(b"k1", b"v1", SetCfg::default()).await.unwrap();
  }));
  let created = create_log.borrow().clone();
  assert_eq!(created.len(), 2);
  for transition in &created {
    let after = transition.after.expect("created owner");
    assert_eq!(after.owner, Some(101));
    assert!(after.byte > 0);
  }

  let flush_log = storage_usage_log();
  let rotation_li = block_on(track_storage_usage(
    Some(102),
    flush_log.clone(),
    store0.flush_all_db(),
  ))
  .unwrap();
  assert_eq!(rotation_li.len(), 1);
  let flushed = flush_log.borrow().clone();
  assert_eq!(flushed.len(), 2, "{flushed:?}");
  for transition in &flushed {
    let before = transition.before.expect("retired owner");
    assert_eq!(before.owner, Some(101));
    assert_eq!(transition.after, None);
  }
  let mut key_li: Vec<Vec<u8>> = flushed
    .iter()
    .map(|transition| transition.key.clone())
    .collect();
  key_li.sort();
  key_li.dedup();
  assert_eq!(key_li.len(), 2);
  assert!(key_li[0].ends_with(b"k0") || key_li[1].ends_with(b"k0"));
  assert!(key_li[0].ends_with(b"k1") || key_li[1].ends_with(b"k1"));
}
