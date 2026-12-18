use anydb_base::DatabaseId;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, ExpireCond, KeyValue, PhysDb, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, ValkeyStore,
};

use super::fixture::{block_on, db, now_ms, org, store};

#[test]
fn expire_conditions_and_absolute_deadline() {
  let store = store();
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  assert_eq!(block_on(store.expire_time(b"k")).unwrap(), -1);
  assert_eq!(block_on(store.pexpire_time(b"k")).unwrap(), -1);

  assert!(block_on(store.expire_cond(b"k", 10, ExpireCond::Nx)).unwrap());
  let first = block_on(store.expire_time(b"k")).unwrap();
  assert_eq!(first, i64::try_from((now_ms() + 10_000) / 1_000).unwrap());
  assert!(!block_on(store.expire_cond(b"k", 20, ExpireCond::Nx)).unwrap());
  assert!(block_on(store.expire_cond(b"k", 20, ExpireCond::Gt)).unwrap());
  assert!(!block_on(store.expire_cond(b"k", 5, ExpireCond::Gt)).unwrap());
  assert!(block_on(store.expire_cond(b"k", 5, ExpireCond::Lt)).unwrap());
  assert!(block_on(store.expire_cond(b"k", 5, ExpireCond::Xx)).unwrap());

  assert!(block_on(store.persist(b"k")).unwrap());
  assert_eq!(block_on(store.expire_time(b"k")).unwrap(), -1);
  assert!(!block_on(store.expire_cond(b"k", 10, ExpireCond::Gt)).unwrap());
  assert!(block_on(store.expire_cond(b"k", 10, ExpireCond::Lt)).unwrap());

  assert!(!block_on(store.expire_cond(b"missing", 10, ExpireCond::Always)).unwrap());
  assert_eq!(block_on(store.expire_time(b"missing")).unwrap(), -2);
  assert!(block_on(store.expire_cond(b"k", -1, ExpireCond::Always)).unwrap());
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
}

#[test]
fn conditional_absolute_expire_reuses_condition_matrix() {
  let store = store();
  let base = now_ms();
  let at = |offset: u64| i64::try_from(base + offset).unwrap();

  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  assert!(block_on(store.pexpire_at_cond(b"k", at(10_000), ExpireCond::Nx)).unwrap());
  assert_eq!(block_on(store.pexpire_time(b"k")).unwrap(), at(10_000));
  assert!(!block_on(store.pexpire_at_cond(b"k", at(20_000), ExpireCond::Nx)).unwrap());
  assert!(!block_on(store.pexpire_at_cond(b"k", at(5_000), ExpireCond::Gt)).unwrap());
  assert!(block_on(store.pexpire_at_cond(b"k", at(20_000), ExpireCond::Gt)).unwrap());
  assert_eq!(block_on(store.pexpire_time(b"k")).unwrap(), at(20_000));
  assert!(!block_on(store.pexpire_at_cond(b"k", at(30_000), ExpireCond::Lt)).unwrap());
  assert!(block_on(store.pexpire_at_cond(b"k", at(15_000), ExpireCond::Lt)).unwrap());
  assert!(block_on(store.pexpire_at_cond(b"k", at(12_000), ExpireCond::XxLt)).unwrap());
  assert!(!block_on(store.pexpire_at_cond(b"k", at(18_000), ExpireCond::XxLt)).unwrap());
  assert!(block_on(store.pexpire_at_cond(b"k", at(18_000), ExpireCond::Xx)).unwrap());
  assert_eq!(block_on(store.pexpire_time(b"k")).unwrap(), at(18_000));

  // A past absolute deadline still passes the condition on the live deadline,
  // then deletes the key immediately.
  assert!(!block_on(store.pexpire_at_cond(b"k", 1, ExpireCond::Gt)).unwrap());
  assert_eq!(block_on(store.pexpire_time(b"k")).unwrap(), at(18_000));
  assert!(block_on(store.pexpire_at_cond(b"k", 1, ExpireCond::Lt)).unwrap());
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);

  // Second-based absolute deadlines and persistent-key semantics.
  block_on(store.set(b"s", b"v", SetCfg::default())).unwrap();
  let sec = |offset: u64| i64::try_from((base + offset) / 1_000).unwrap();
  assert!(block_on(store.expire_at_cond(b"s", sec(10_000), ExpireCond::Nx)).unwrap());
  assert_eq!(block_on(store.expire_time(b"s")).unwrap(), sec(10_000));
  assert!(!block_on(store.expire_at_cond(b"s", sec(20_000), ExpireCond::Lt)).unwrap());
  assert!(block_on(store.expire_at_cond(b"s", sec(5_000), ExpireCond::Lt)).unwrap());

  block_on(store.set(b"p", b"v", SetCfg::default())).unwrap();
  assert!(!block_on(store.expire_at_cond(b"p", sec(10_000), ExpireCond::Gt)).unwrap());
  assert!(!block_on(store.expire_at_cond(b"p", sec(10_000), ExpireCond::Xx)).unwrap());
  assert!(!block_on(store.expire_at_cond(b"p", sec(10_000), ExpireCond::XxLt)).unwrap());
  assert!(block_on(store.expire_at_cond(b"p", sec(10_000), ExpireCond::Lt)).unwrap());

  for cond in [
    ExpireCond::Always,
    ExpireCond::Nx,
    ExpireCond::Xx,
    ExpireCond::Gt,
    ExpireCond::Lt,
    ExpireCond::XxLt,
  ] {
    assert!(!block_on(store.expire_at_cond(b"missing", sec(10_000), cond)).unwrap());
    assert!(!block_on(store.pexpire_at_cond(b"missing", at(10_000), cond)).unwrap());
  }

  block_on(store.set(b"neg", b"v", SetCfg::default())).unwrap();
  assert!(block_on(store.pexpire_at_cond(b"neg", -1, ExpireCond::Always)).unwrap());
  assert_eq!(block_on(store.get(b"neg")).unwrap(), None);

  block_on(store.set(b"ov", b"v", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.expire_at_cond(b"ov", i64::MAX, ExpireCond::Always)),
    Err(Error::Overflow)
  ));
  assert!(matches!(
    block_on(store.expire_cond(b"ov", i64::MAX, ExpireCond::Always)),
    Err(Error::Overflow)
  ));
  assert!(matches!(
    block_on(store.pexpire_cond(b"ov", i64::MAX, ExpireCond::Always)),
    Err(Error::Overflow)
  ));
  // Deadline validation happens before key lookup, matching Valkey.
  assert!(matches!(
    block_on(store.pexpire_cond(b"missing", i64::MAX, ExpireCond::Always)),
    Err(Error::Overflow)
  ));
}

#[test]
fn rename_and_copy_across_inline_and_external_values() {
  let store = store();
  block_on(store.set(b"src", b"hello", SetCfg::default())).unwrap();
  block_on(store.rename(b"src", b"dst")).unwrap();
  assert_eq!(block_on(store.get(b"src")).unwrap(), None);
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    Some(b"hello".to_vec())
  );

  assert!(block_on(store.rename_nx(b"dst", b"dst2")).unwrap());
  block_on(store.set(b"taken", b"x", SetCfg::default())).unwrap();
  assert!(!block_on(store.rename_nx(b"dst2", b"taken")).unwrap());
  assert!(matches!(
    block_on(store.rename(b"missing", b"nowhere")),
    Err(Error::NoSuchKey)
  ));

  assert!(block_on(store.copy(b"dst2", b"copy", false)).unwrap());
  assert_eq!(
    block_on(store.get(b"copy")).unwrap(),
    Some(b"hello".to_vec())
  );
  assert!(block_on(store.copy(b"dst2", b"copy", false)).is_ok());
  assert!(!block_on(store.copy(b"dst2", b"copy", false)).unwrap());
  assert!(block_on(store.copy(b"dst2", b"copy", true)).unwrap());

  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"big", &big, SetCfg::default())).unwrap();
  assert!(block_on(store.copy(b"big", b"bigcopy", false)).unwrap());
  assert_eq!(block_on(store.get(b"bigcopy")).unwrap(), Some(big));

  // A copy above one 256-row page commits its chunk rows in several bounded
  // transactions while keeping the source snapshot stable.
  let huge = vec![b'q'; STRING_CHUNK_BYTES * 300 + 7];
  block_on(store.set(b"huge", &huge, SetCfg::default())).unwrap();
  assert!(block_on(store.copy(b"huge", b"hugecopy", false)).unwrap());
  assert_eq!(block_on(store.get(b"hugecopy")).unwrap(), Some(huge));
}

#[test]
fn dbsize_keys_and_random_key_cover_live_containers() {
  let store = store();
  for key in [b"alpha".as_slice(), b"beta", b"gamma"] {
    block_on(store.set(key, b"v", SetCfg::default())).unwrap();
  }
  assert_eq!(block_on(store.db_size()).unwrap(), 3);
  let mut matched = block_on(store.keys(b"*a")).unwrap();
  matched.sort();
  assert_eq!(
    matched,
    vec![b"alpha".to_vec(), b"beta".to_vec(), b"gamma".to_vec()]
  );
  let random = block_on(store.random_key()).unwrap().unwrap();
  assert!([b"alpha".as_slice(), b"beta", b"gamma"].contains(&random.as_slice()));
  block_on(store.del(&[b"alpha".to_vec()])).unwrap();
  assert_eq!(block_on(store.db_size()).unwrap(), 2);
}

#[test]
fn binary_keys_and_values_keep_every_byte() {
  let store = store();
  let key = vec![b'k', 0, 0xFF, 0x80];
  let value = vec![0, 0xFF, 0x00, b'a', 0xFF];
  block_on(store.set(&key, &value, SetCfg::default())).unwrap();
  assert_eq!(block_on(store.get(&key)).unwrap(), Some(value.clone()));
  block_on(store.rename(&key, b"moved")).unwrap();
  assert_eq!(block_on(store.get(b"moved")).unwrap(), Some(value));
  assert_eq!(block_on(store.get(&key)).unwrap(), None);
}

fn store_in(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  db_id: DatabaseId,
) -> ValkeyStore<MockTiKvClient> {
  let client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  ValkeyStore::new(client, keyspace.clone(), org(), db_id)
    .unwrap()
    .with_clock(now_ms)
}

fn raw_value(cluster: &MockCluster, keyspace: &ValkeyKeyspace, logical: &[u8]) -> Option<Vec<u8>> {
  cluster.get_value(&keyspace.pack(logical), cluster.tso_one())
}

#[test]
fn copy_to_db_moves_inline_external_and_replaced_versions_atomically() {
  use anydb_valkey_store::{GcTask, decode_meta, gc_queue_end, gc_queue_prefix, meta_key};

  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let src_db = db();
  let dst_db = DatabaseId::new(3);
  let src = store_in(&cluster, &keyspace, src_db);
  let dst = store_in(&cluster, &keyspace, dst_db);

  block_on(src.set(b"inline", b"hello", SetCfg::default())).unwrap();
  assert!(block_on(src.copy_to_db(b"inline", dst_db, b"inline", false)).unwrap());
  assert_eq!(
    block_on(dst.get(b"inline")).unwrap(),
    Some(b"hello".to_vec())
  );
  assert_eq!(
    block_on(src.get(b"inline")).unwrap(),
    Some(b"hello".to_vec())
  );

  // A live destination is kept unless `replace` is requested.
  block_on(src.set(b"other", b"other", SetCfg::default())).unwrap();
  assert!(!block_on(src.copy_to_db(b"other", dst_db, b"inline", false)).unwrap());
  assert_eq!(
    block_on(dst.get(b"inline")).unwrap(),
    Some(b"hello".to_vec())
  );

  // Replacing an external destination queues its old version for GC.
  let big = vec![b'z'; STRING_CHUNK_BYTES + 16];
  block_on(src.set(b"big", &big, SetCfg::default())).unwrap();
  assert!(block_on(src.copy_to_db(b"big", dst_db, b"big", false)).unwrap());
  let old = decode_meta(
    &raw_value(
      &cluster,
      &keyspace,
      &meta_key(org(), PhysDb::identity(dst_db.get()), b"big"),
    )
    .unwrap(),
  )
  .unwrap();
  assert!(old.owns_external_rows());
  block_on(src.set(b"big2", b"second", SetCfg::default())).unwrap();
  assert!(block_on(src.copy_to_db(b"big2", dst_db, b"big", true)).unwrap());
  assert_eq!(block_on(dst.get(b"big")).unwrap(), Some(b"second".to_vec()));
  // The task is found by its version inside the time-ordered destination
  // queue, whose key carries the enqueue stamp the copy recorded.
  let dst_phys = PhysDb::identity(dst_db.get());
  let queue_prefix = keyspace.pack(&gc_queue_prefix(org(), dst_phys));
  let queue_end = keyspace.pack(&gc_queue_end(org(), dst_phys));
  assert!(
    cluster
      .scan_range(&queue_prefix, &queue_end, cluster.tso_one(), 64)
      .iter()
      .any(|(_, value)| GcTask::decode(value).is_ok_and(|task| task.version.get() == old.version))
  );

  // External hash fields are copied row by row into the destination version.
  let pair_li: Vec<KeyValue> = (0..200)
    .map(|idx| (format!("f{idx:03}").into_bytes(), b"value".to_vec()))
    .collect();
  block_on(src.hset(b"hash", &pair_li)).unwrap();
  assert!(block_on(src.copy_to_db(b"hash", dst_db, b"hash", false)).unwrap());
  assert_eq!(block_on(dst.hlen(b"hash")).unwrap(), 200);
  assert_eq!(
    block_on(dst.hget(b"hash", b"f199")).unwrap(),
    Some(b"value".to_vec())
  );

  assert!(!block_on(src.copy_to_db(b"absent", dst_db, b"nowhere", false)).unwrap());
  assert!(matches!(
    block_on(src.copy_to_db(b"inline", src_db, b"inline", false)),
    Err(Error::SameObject)
  ));
}

#[test]
fn write_paths_avoid_the_database_map_shared_lock() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store = store_in(&cluster, &keyspace, DatabaseId::new(0));
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  // The map fence stages no mutation, so one inline SET keeps the one-phase
  // commit fast path instead of a two-phase commit forced by a lock.
  assert_eq!(cluster.commit_call_cnt(), 0);
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(b"v".to_vec()));
}

#[test]
fn stale_binding_write_is_rejected_after_rotation() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let db_id = DatabaseId::new(5);
  let live = store_in(&cluster, &keyspace, db_id);
  block_on(live.set(b"k", b"v", SetCfg::default())).unwrap();
  let stale_entry = block_on(live.resolve_db_map(db_id.get())).unwrap();
  block_on(live.flush_db()).unwrap();

  let stale = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace,
    org(),
    db_id,
  )
  .unwrap()
  .with_clock(now_ms)
  .with_db_map(stale_entry);
  assert!(matches!(
    block_on(stale.set(b"k2", b"v2", SetCfg::default())),
    Err(Error::DbEpochMismatch)
  ));
}

#[test]
fn copy_to_db_pages_a_large_external_container_in_bounded_batches() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let src = store_in(&cluster, &keyspace, db());
  let dst_db = DatabaseId::new(3);
  let dst = store_in(&cluster, &keyspace, dst_db);

  // 300 external rows of 512 bytes both force the external promotion and
  // overflow one copy page, so the destination interval is filled by several
  // bounded pre-commits instead of one wide write set.
  let value = vec![b'v'; 512];
  let pair_li: Vec<KeyValue> = (0..300)
    .map(|idx| (format!("f{idx:03}").into_bytes(), value.clone()))
    .collect();
  block_on(src.hset(b"wide", &pair_li)).unwrap();

  assert!(block_on(src.copy_to_db(b"wide", dst_db, b"wide", false)).unwrap());
  assert_eq!(block_on(dst.hlen(b"wide")).unwrap(), 300);
  assert_eq!(block_on(dst.hget(b"wide", b"f299")).unwrap(), Some(value));
}
