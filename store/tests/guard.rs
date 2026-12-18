use anydb_base::{DatabaseId, KeyspaceId, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, Error, PhysDb, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType,
  counter_shard_key, counter_shard_of, db_end, db_prefix, decode_meta, encode_meta, gc_key,
  gc_queue_end, gc_queue_prefix, key_hash8, meta_db_end, meta_db_prefix, meta_key, sub_key,
  version_end, version_start,
};

fn scope() -> (OrgId, PhysDb) {
  (OrgId::new(1), PhysDb::identity(2))
}

fn keyspace() -> ValkeyKeyspace {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  ValkeyKeyspace::new(codec.id(), codec.name())
}

#[test]
fn rejects_zero_org() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  let result = ValkeyStore::new(client, keyspace, OrgId::new(0), DatabaseId::new(1));
  assert!(matches!(result, Err(Error::ZeroOrg)));
}

#[test]
fn rejects_foreign_key_and_range() {
  let keyspace = keyspace();
  let (org, db) = scope();
  assert!(keyspace.guard_user_key(org, db, b"SYS_META_TABLE").is_err());
  assert!(keyspace.guard_user_key(org, db, b"SYS_GC_TASK").is_err());
  let foreign = meta_key(OrgId::new(9), db, b"key");
  assert!(keyspace.guard_user_key(org, db, &foreign).is_err());
  let own = meta_key(org, db, b"key");
  assert!(keyspace.guard_user_key(org, db, &own).is_ok());

  let begin = meta_db_prefix(org, db);
  let end = meta_db_end(org, db);
  assert!(keyspace.guard_user_range(org, db, &begin, &end).is_ok());
  let foreign_end = db_end(org, PhysDb::identity(3));
  assert!(
    keyspace
      .guard_user_range(org, db, &begin, &foreign_end)
      .is_err()
  );
  assert!(
    keyspace
      .guard_user_range(org, db, &foreign, &foreign_end)
      .is_err()
  );
}

#[test]
fn rejects_foreign_sys_prefix_in_gc_queue() {
  let keyspace = keyspace();
  let (org, db) = scope();
  assert!(keyspace.guard_gc_key(org, db, b"SYS_VALKEY_GC").is_err());
  assert!(keyspace.guard_gc_key(org, db, b"SYS_META_TABLE").is_err());
  let task_key = gc_key(org, db, 7, 1);
  let mut task_end = task_key.clone();
  task_end.push(0);
  assert!(
    keyspace
      .guard_gc_range(org, db, &task_key, &task_end)
      .is_ok()
  );
  let begin = gc_queue_prefix(org, db);
  let end = gc_queue_end(org, db);
  assert!(keyspace.guard_gc_range(org, db, &begin, &end).is_ok());
  // The time-ordered task row carries the enqueue TSO and version tail.
  assert!(keyspace.guard_gc_key(org, db, &task_key).is_ok());
  let legacy_key = [gc_queue_prefix(org, db), vec![0_u8; 8]].concat();
  assert!(keyspace.guard_gc_key(org, db, &legacy_key).is_err());
  let cross_org_key = gc_key(OrgId::new(9), db, 7, 1);
  assert!(keyspace.guard_gc_key(org, db, &cross_org_key).is_err());
  let foreign_begin = gc_queue_prefix(OrgId::new(9), db);
  let foreign_end = gc_queue_end(OrgId::new(9), db);
  assert!(
    keyspace
      .guard_gc_range(org, db, &foreign_begin, &foreign_end)
      .is_err()
  );
  // A task row of this org never validates under another org's queue.
  let foreign_key = gc_key(org, db, 0, 1);
  let mut foreign_end = foreign_key.clone();
  foreign_end.push(0);
  assert!(
    keyspace
      .guard_gc_range(OrgId::new(9), db, &foreign_key, &foreign_end)
      .is_err()
  );
  assert!(
    keyspace
      .guard_gc_range(org, db, b"SYS_META_A", b"SYS_META_B")
      .is_err()
  );
}

#[test]
fn gc_guards_reject_zero_org() {
  let keyspace = keyspace();
  let zero = OrgId::new(0);
  let db = PhysDb::identity(2);
  let task_key = gc_key(zero, db, 0, 1);
  let mut task_end = task_key.clone();
  task_end.push(0);
  assert!(matches!(
    keyspace.guard_gc_range(zero, db, &task_key, &task_end),
    Err(Error::ZeroOrg)
  ));
  let begin = gc_queue_prefix(zero, db);
  let end = gc_queue_end(zero, db);
  assert!(matches!(
    keyspace.guard_gc_range(zero, db, &begin, &end),
    Err(Error::ZeroOrg)
  ));
}

#[test]
fn version_range_respects_namespace() {
  let keyspace = keyspace();
  let (org, db) = scope();
  let (begin, end) = keyspace.validate_version_range(org, db, 7).unwrap();
  assert_eq!(begin, version_start(org, db, 7));
  assert_eq!(end, version_end(org, db, 7));
  assert!(begin.starts_with(&db_prefix(org, db)));
  assert!(end <= db_end(org, db));
}

#[test]
fn counter_shard_is_stable_and_bounded() {
  let (org, db) = scope();
  let shard = counter_shard_of(b"field:1");
  assert!(shard < COUNTER_SHARD_CNT);
  assert_eq!(shard, counter_shard_of(b"field:1"));
  let key = counter_shard_key(org, db, 3, b"field:1");
  assert_eq!(key.last(), Some(&shard));
  assert_eq!(key, sub_key(org, db, 3, SubTag::Counter, &[shard]));
}

#[test]
fn bct_flag_round_trips_through_meta() {
  let mut meta = ValkeyMeta::new(ValkeyType::String, 3);
  assert!(!meta.bct_enabled());
  meta.set_bct_enabled(true);
  assert!(meta.bct_enabled());
  let raw = encode_meta(&meta).unwrap();
  let decoded = decode_meta(&raw).unwrap();
  assert!(decoded.bct_enabled());
  assert_eq!(decoded.encoding_tag(), meta.encoding_tag());
}

#[test]
fn hash_is_stable() {
  assert_eq!(key_hash8(b"hello"), key_hash8(b"hello"));
  assert_ne!(key_hash8(b"hello"), key_hash8(b"world"));
}

#[test]
fn empty_backend_keyspace_mismatch_is_rejected() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let other = ValkeyKeyspace::new(KeyspaceId::new(9).unwrap(), "other");
  let client = MockTiKvClient::new(cluster, codec);
  let result = ValkeyStore::new(client, other, OrgId::new(1), DatabaseId::new(1));
  assert!(matches!(result, Err(Error::Namespace)));
}
