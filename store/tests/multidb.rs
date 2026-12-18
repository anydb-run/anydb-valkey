//! Sparse multi-database map, rotation, swap, move and copy behaviour.

use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_kv::{MutationEntry, TiKvTxn, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  DbMapCache, DbMapEntry, DbSpace, Error, Expire, PhysDb, SetCfg, ValkeyKeyspace, ValkeyStore,
  db_map_decode, db_map_encode, db_map_key,
};
use hio::MockRuntime;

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
}

#[test]
fn sparse_database_ids_stay_isolated() {
  let fx = Fixture::new();
  let value_li = [0_u64, 15, 1_000_000, u64::MAX];
  for db_raw in value_li {
    let store = fx.store(DatabaseId::new(db_raw));
    block_on(store.set(b"k", format!("v{db_raw}").as_bytes(), SetCfg::default())).unwrap();
  }
  for db_raw in value_li {
    let store = fx.store(DatabaseId::new(db_raw));
    assert_eq!(
      block_on(store.get(b"k")).unwrap(),
      Some(format!("v{db_raw}").into_bytes())
    );
  }
}

#[test]
fn missing_map_row_is_identity_and_corruption_fails() {
  let fx = Fixture::new();
  assert_eq!(
    block_on(fx.resolve(DatabaseId::new(15))),
    DbMapEntry::identity(15)
  );
  let key = db_map_key(org(), 15);
  block_on(async {
    let mut txn = TiKvTxn::begin(fx.client(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .expect("begin");
    txn
      .record_mutation_li(vec![MutationEntry::put(&key, b"bad")], &key)
      .expect("record");
    txn.commit().await.expect("commit");
  });
  let cache = DbMapCache::new();
  let err =
    block_on(cache.resolve(&fx.client(), &fx.keyspace, org(), 15, false)).expect_err("corrupt row");
  assert!(matches!(err, Error::CorruptMeta));
}

#[test]
fn flush_db_rotates_the_map_and_increments_the_epoch() {
  let fx = Fixture::new();
  let db_id = DatabaseId::new(15);
  let store = fx.store(db_id);
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  block_on(store.flush_db()).unwrap();
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  let entry = block_on(fx.resolve(db_id));
  assert_eq!(entry.db_epoch, 1);
  assert_ne!(entry.phys.id(), db_id.get());
  // A fresh engine bound to the rotated entry sees the same empty database.
  let rotated = fx.store_at(db_id, entry);
  assert_eq!(block_on(rotated.get(b"k")).unwrap(), None);
  block_on(rotated.set(b"k", b"v2", SetCfg::default())).unwrap();
  assert_eq!(block_on(rotated.get(b"k")).unwrap(), Some(b"v2".to_vec()));
}

#[test]
fn swap_db_exchanges_physical_ranges_and_bumps_epochs() {
  let fx = Fixture::new();
  let db1 = DatabaseId::new(0);
  let db2 = DatabaseId::new(1_000_000);
  let first = fx.store(db1);
  let second = fx.store(db2);
  block_on(first.set(b"k", b"one", SetCfg::default())).unwrap();
  block_on(second.set(b"k", b"two", SetCfg::default())).unwrap();
  block_on(first.swap_db(db1, db2)).unwrap();
  let entry1 = block_on(fx.resolve(db1));
  let entry2 = block_on(fx.resolve(db2));
  assert_eq!(entry1.db_epoch, 1);
  assert_eq!(entry2.db_epoch, 1);
  let first = fx.store_at(db1, entry1);
  let second = fx.store_at(db2, entry2);
  assert_eq!(block_on(first.get(b"k")).unwrap(), Some(b"two".to_vec()));
  assert_eq!(block_on(second.get(b"k")).unwrap(), Some(b"one".to_vec()));
}

#[test]
fn move_db_carries_external_rows_and_ttl() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  let payload = vec![b'a'; 70_000];
  block_on(src.set(
    b"big",
    &payload,
    SetCfg {
      expire: Some(Expire::Px(600_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  let dst_db = DatabaseId::new(15);
  assert!(block_on(src.move_to_db(b"big", dst_db, b"big", false)).unwrap());
  assert_eq!(block_on(src.get(b"big")).unwrap(), None);
  let dst = fx.store(dst_db);
  assert_eq!(block_on(dst.get(b"big")).unwrap(), Some(payload));
  let ttl = block_on(dst.pttl(b"big")).unwrap();
  assert!(ttl > 0, "TTL must survive MOVE, got {ttl}");
}

#[test]
fn move_db_rejects_same_database_and_honours_replace() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  block_on(src.set(b"k", b"src", SetCfg::default())).unwrap();
  let err = block_on(src.move_to_db(b"k", DatabaseId::new(0), b"k", false)).unwrap_err();
  assert!(matches!(err, Error::SameObject));
  let dst_db = DatabaseId::new(15);
  let dst = fx.store(dst_db);
  block_on(dst.set(b"k", b"dst", SetCfg::default())).unwrap();
  assert!(!block_on(src.move_to_db(b"k", dst_db, b"k", false)).unwrap());
  assert_eq!(block_on(dst.get(b"k")).unwrap(), Some(b"dst".to_vec()));
  assert!(block_on(src.move_to_db(b"k", dst_db, b"k", true)).unwrap());
  assert_eq!(block_on(dst.get(b"k")).unwrap(), Some(b"src".to_vec()));
}

#[test]
fn copy_db_inherits_ttl_and_rows() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  let payload = vec![b'b'; 70_000];
  block_on(src.set(
    b"src",
    &payload,
    SetCfg {
      expire: Some(Expire::Px(600_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  let dst_db = DatabaseId::new(15);
  assert!(block_on(src.copy_to_db(b"src", dst_db, b"dst", false)).unwrap());
  let dst = fx.store(dst_db);
  assert_eq!(block_on(dst.get(b"dst")).unwrap(), Some(payload));
  let ttl = block_on(dst.pttl(b"dst")).unwrap();
  assert!(ttl > 0, "TTL must survive COPY, got {ttl}");
}

#[test]
fn copy_db_replace_overwrites_only_when_requested() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  block_on(src.set(b"src", b"new", SetCfg::default())).unwrap();
  let dst_db = DatabaseId::new(15);
  let dst = fx.store(dst_db);
  block_on(dst.set(b"dst", b"old", SetCfg::default())).unwrap();
  assert!(!block_on(src.copy_to_db(b"src", dst_db, b"dst", false)).unwrap());
  assert_eq!(block_on(dst.get(b"dst")).unwrap(), Some(b"old".to_vec()));
  assert!(block_on(src.copy_to_db(b"src", dst_db, b"dst", true)).unwrap());
  assert_eq!(block_on(dst.get(b"dst")).unwrap(), Some(b"new".to_vec()));
  assert_eq!(block_on(src.get(b"src")).unwrap(), Some(b"new".to_vec()));
}

#[test]
fn db_map_rows_are_org_scoped() {
  let fx = Fixture::new();
  let key = db_map_key(org(), 15);
  let entry = DbMapEntry {
    phys: PhysDb::identity(40),
    db_epoch: 2,
  };
  block_on(async {
    let mut txn = TiKvTxn::begin(fx.client(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .expect("begin");
    let value = db_map_encode(entry);
    txn
      .record_mutation_li(vec![MutationEntry::put(&key, &value)], &key)
      .expect("record");
    txn.commit().await.expect("commit");
  });
  let cache = DbMapCache::new();
  assert_eq!(
    block_on(cache.resolve(&fx.client(), &fx.keyspace, org(), 15, false)).unwrap(),
    entry
  );
  assert_eq!(
    block_on(cache.resolve(&fx.client(), &fx.keyspace, OrgId::new(2), 15, false)).unwrap(),
    DbMapEntry::identity(15)
  );
}

#[test]
fn db_map_value_roundtrip_is_zerocopy() {
  let entry = DbMapEntry {
    phys: PhysDb::identity(7),
    db_epoch: 3,
  };
  let raw = db_map_encode(entry);
  assert_eq!(db_map_decode(9, Some(&raw)).unwrap(), entry);
}

#[test]
fn rotation_namespace_never_aliases_a_logical_database() {
  let fx = Fixture::new();
  let db0 = DatabaseId::new(0);
  let store0 = fx.store(db0);
  block_on(store0.set(b"k", b"zero", SetCfg::default())).unwrap();
  block_on(store0.flush_db()).unwrap();
  let entry = block_on(fx.resolve(db0));
  assert_eq!(entry.phys.space(), DbSpace::Rotation);
  // The allocated TSO is also a legal logical database identifier. Writing to
  // that identity database must never reach database zero's rotated range.
  let logical_owner = fx.store(DatabaseId::new(entry.phys.id()));
  block_on(logical_owner.set(b"k", b"user", SetCfg::default())).unwrap();
  block_on(store0.set(b"k", b"after", SetCfg::default())).unwrap();
  assert_eq!(
    block_on(logical_owner.get(b"k")).unwrap(),
    Some(b"user".to_vec())
  );
  assert_eq!(block_on(store0.get(b"k")).unwrap(), Some(b"after".to_vec()));
  // The synchronous flush destroys only the rotated range, never the identity
  // database carrying the same numeric identifier.
  block_on(store0.flush_db_sync()).unwrap();
  assert_eq!(
    block_on(logical_owner.get(b"k")).unwrap(),
    Some(b"user".to_vec())
  );
}

#[test]
fn stale_engine_write_is_rejected_after_rotation() {
  let fx = Fixture::new();
  let db = DatabaseId::new(3);
  let stale = fx.store(db);
  block_on(stale.set(b"a", b"1", SetCfg::default())).unwrap();
  let rotator = fx.store(db);
  block_on(rotator.flush_db()).unwrap();
  let err = block_on(stale.set(b"b", b"2", SetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::DbEpochMismatch));
  block_on(rotator.set(b"c", b"3", SetCfg::default())).unwrap();
  assert_eq!(block_on(rotator.get(b"c")).unwrap(), Some(b"3".to_vec()));
}

#[test]
fn flush_all_rotates_registered_and_bound_databases() {
  let fx = Fixture::new();
  let db0 = DatabaseId::new(0);
  let db1 = DatabaseId::new(7);
  let db2 = DatabaseId::new(1_000_000);
  let first = fx.store(db0);
  let second = fx.store(db1);
  let third = fx.store(db2);
  block_on(first.set(b"k", b"0", SetCfg::default())).unwrap();
  block_on(second.set(b"k", b"7", SetCfg::default())).unwrap();
  block_on(third.set(b"k", b"big", SetCfg::default())).unwrap();
  let rotation_li = block_on(first.flush_all_db()).unwrap();
  assert_eq!(rotation_li.len(), 1);
  assert_eq!(rotation_li[0].old.space(), DbSpace::OrgGeneration);
  assert!(
    rotation_li
      .iter()
      .all(|rotation| rotation.old != rotation.new)
  );
  let second = fx.store_at(db1, block_on(fx.resolve(db1)));
  let third = fx.store_at(db2, block_on(fx.resolve(db2)));
  assert_eq!(block_on(first.get(b"k")).unwrap(), None);
  for store in [&second, &third] {
    assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  }
  // Every logical database remains writable after the batch rotation.
  block_on(first.set(b"k", b"0b", SetCfg::default())).unwrap();
  block_on(second.set(b"k", b"7b", SetCfg::default())).unwrap();
  block_on(third.set(b"k", b"bigb", SetCfg::default())).unwrap();
  assert_eq!(block_on(first.get(b"k")).unwrap(), Some(b"0b".to_vec()));
  assert_eq!(block_on(second.get(b"k")).unwrap(), Some(b"7b".to_vec()));
}

#[test]
fn flush_all_from_a_non_zero_database_clears_database_zero() {
  let fx = Fixture::new();
  let db0 = DatabaseId::new(0);
  let db7 = DatabaseId::new(7);
  let first = fx.store(db0);
  let second = fx.store(db7);
  block_on(first.set(b"k", b"zero", SetCfg::default())).unwrap();
  block_on(second.set(b"k", b"seven", SetCfg::default())).unwrap();
  // Database zero never records an identity row, so the generation switch must
  // clear it without needing a database map row to rewrite.
  let rotation_li = block_on(second.flush_all_db()).unwrap();
  assert_eq!(rotation_li.len(), 1);
  let fresh0 = fx.store_at(db0, block_on(fx.resolve(db0)));
  let fresh7 = fx.store_at(db7, block_on(fx.resolve(db7)));
  assert_eq!(block_on(fresh0.get(b"k")).unwrap(), None);
  assert_eq!(block_on(fresh7.get(b"k")).unwrap(), None);
}

#[test]
fn db_key_stat_reports_real_average_ttl() {
  let fx = Fixture::new();
  let store = fx.store(DatabaseId::new(4));
  block_on(store.set(b"persist", b"p", SetCfg::default())).unwrap();
  block_on(store.set(
    b"ttl",
    b"t",
    SetCfg {
      expire: Some(Expire::Px(600_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  let stat = block_on(store.db_key_stat()).unwrap();
  assert_eq!(stat.key_cnt, 2);
  assert_eq!(stat.expire_cnt, 1);
  assert!(stat.avg_ttl_ms > 0);
  assert!(stat.avg_ttl_ms <= 600_000);
}

#[test]
fn first_write_records_the_identity_row_of_a_non_zero_database() {
  let fx = Fixture::new();
  let db = DatabaseId::new(15);
  let store = fx.store(db);
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  let physical = fx.keyspace.pack(&db_map_key(org(), 15));
  assert!(
    fx.cluster
      .get_value(&physical, fx.cluster.tso_one())
      .is_some()
  );
  assert_eq!(block_on(fx.resolve(db)), DbMapEntry::identity(15));
}

#[test]
fn move_allocates_a_fresh_target_version() {
  let fx = Fixture::new();
  let src = fx.store(DatabaseId::new(0));
  let dst_db = DatabaseId::new(7);
  let dst = fx.store(dst_db);
  block_on(src.set(b"big", &vec![b'a'; 70_000], SetCfg::default())).unwrap();
  block_on(dst.set(b"big", b"old", SetCfg::default())).unwrap();
  let dst_view = block_on(dst.snapshot_view()).unwrap();
  let old_dst_version = block_on(dst.fetch_meta_view(&dst_view, &[b"big".to_vec()]))
    .unwrap()
    .pop()
    .flatten()
    .unwrap()
    .version;
  let src_view = block_on(src.snapshot_view()).unwrap();
  let src_version = block_on(src.fetch_meta_view(&src_view, &[b"big".to_vec()]))
    .unwrap()
    .pop()
    .flatten()
    .unwrap()
    .version;
  assert!(block_on(src.move_to_db(b"big", dst_db, b"big", true)).unwrap());
  let moved_view = block_on(dst.snapshot_view()).unwrap();
  let moved = block_on(dst.fetch_meta_view(&moved_view, &[b"big".to_vec()]))
    .unwrap()
    .pop()
    .flatten()
    .unwrap();
  assert!(moved.version > old_dst_version);
  assert!(moved.version > src_version);
  assert_eq!(block_on(src.get(b"big")).unwrap(), None);
}

#[test]
fn swap_db_with_the_same_database_is_a_noop() {
  let fx = Fixture::new();
  let db = DatabaseId::new(6);
  let store = fx.store(db);
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  block_on(store.swap_db(db, db)).unwrap();
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(b"v".to_vec()));
  assert_eq!(block_on(fx.resolve(db)), DbMapEntry::identity(6));
  let physical = fx.keyspace.pack(&db_map_key(org(), 6));
  let raw = fx
    .cluster
    .get_value(&physical, fx.cluster.tso_one())
    .expect("identity row");
  assert_eq!(
    db_map_decode(6, Some(&raw)).unwrap(),
    DbMapEntry::identity(6)
  );
}

#[test]
fn flush_never_collides_with_the_logical_database_named_by_the_next_tso() {
  // Calibrate how many TSOs the two writes and the rotation consume on the
  // deterministic mock stream, then write to the identity database whose
  // identifier equals the rotation TSO the flush will allocate.
  let calibration = Fixture::new();
  let probe = calibration.cluster.tso_one();
  let user = calibration.store(DatabaseId::new(1));
  block_on(user.set(b"k", b"user", SetCfg::default())).unwrap();
  let zero = calibration.store(DatabaseId::new(0));
  block_on(zero.set(b"k", b"zero", SetCfg::default())).unwrap();
  let span = calibration.cluster.tso_one() - probe - 1;

  let fx = Fixture::new();
  let probe = fx.cluster.tso_one();
  let colliding_logical = probe + 2 + span;
  let user = fx.store(DatabaseId::new(colliding_logical));
  block_on(user.set(b"k", b"user", SetCfg::default())).unwrap();
  let zero = fx.store(DatabaseId::new(0));
  block_on(zero.set(b"k", b"zero", SetCfg::default())).unwrap();
  block_on(zero.flush_db()).unwrap();
  let entry = block_on(fx.resolve(DatabaseId::new(0)));
  assert_eq!(entry.phys, PhysDb::rotation(colliding_logical));
  assert_eq!(block_on(zero.get(b"k")).unwrap(), None);
  // Writing to the identity database that shares the numeric identifier must
  // never reach database zero's rotated range, and vice versa.
  block_on(zero.set(b"k", b"after", SetCfg::default())).unwrap();
  assert_eq!(block_on(user.get(b"k")).unwrap(), Some(b"user".to_vec()));
  assert_eq!(block_on(zero.get(b"k")).unwrap(), Some(b"after".to_vec()));
}

#[test]
fn cold_identity_hit_does_not_repeat_registration() {
  let fx = Fixture::new();
  let client = fx.client();
  let lookup = |cache: &DbMapCache, record| {
    block_on(cache.resolve(&client, &fx.keyspace, org(), 7, record)).unwrap()
  };
  let entry = lookup(&DbMapCache::new(), true);
  let cold = DbMapCache::new();
  assert_eq!(lookup(&cold, false), entry);
  let before = fx.cluster.tso_batch_cnt();
  assert_eq!(lookup(&cold, true), entry);
  assert_eq!(fx.cluster.tso_batch_cnt(), before);
}

#[test]
fn committed_expiry_is_subtracted_on_replacement() {
  let fx = Fixture::new();
  let store = fx.store(DatabaseId::new(0));
  block_on(async {
    let expiring = SetCfg {
      expire: Some(Expire::Px(1)),
      ..SetCfg::default()
    };
    for key in [b"a", b"b", b"c"] {
      assert!(store.set(key, b"abcd", expiring).await.unwrap().applied);
    }
    NOW_MS.with(|now| now.set(now.get() + 2));
    let replaced = store.set(b"a", b"efgh", SetCfg::default()).await.unwrap();
    assert!(replaced.applied);
    let rejected = store
      .set(
        b"b",
        b"efgh",
        SetCfg {
          xx: true,
          ..SetCfg::default()
        },
      )
      .await
      .unwrap();
    assert!(!rejected.applied);
    assert_eq!(store.set_range(b"c", 1, b"!").await.unwrap(), 2);
  });
}
