use anydb_base::{KeyspaceId, OrgId, TimeoutBudget};
use anydb_kv::TxnCfg;
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_valkey_store::{
  DB_MAP_FLAG_HAS_EXTERNAL, DB_MAP_FORMAT_VER_V1, DbMapEntry, Error, PUBSUB_RETENTION_MS, PhysDb,
  SHA1_LEN, SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END, SYS_VALKEY_FUNC, SYS_VALKEY_FUNC_END,
  SYS_VALKEY_GC, SYS_VALKEY_GC_END, SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END, SYS_VALKEY_SCRIPT,
  SYS_VALKEY_SCRIPT_END, ValkeyKeyspace, ValkeyStore, db_map_decode, db_map_encode, db_map_key,
  db_map_org_range, func_key, gc_org_range, gc_queue_end, parse_db_map_key, parse_pubsub_key,
  pubsub_expired, pubsub_key, pubsub_key_ts, script_key,
};

use super::fixture::{block_on, db, org, phys};

fn fixture() -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  (store, cluster, keyspace)
}

#[test]
fn system_keys_use_fixed_zerocopy_layouts() {
  let sha1 = [7_u8; SHA1_LEN];
  let script = script_key(org(), &sha1, 9);
  assert!(script.starts_with(SYS_VALKEY_SCRIPT));
  assert_eq!(script.len(), SYS_VALKEY_SCRIPT.len() + 8 + SHA1_LEN + 8);
  assert_eq!(
    &script[SYS_VALKEY_SCRIPT.len()..][..8],
    &1_u64.to_be_bytes()
  );
  assert_eq!(&script[SYS_VALKEY_SCRIPT.len() + 8..][..SHA1_LEN], &sha1);

  let func = func_key(org(), b"lib");
  assert!(func.starts_with(SYS_VALKEY_FUNC));
  assert!(func.ends_with(b"lib"));
  assert_eq!(func.len(), SYS_VALKEY_FUNC.len() + 8 + 3);

  let pubsub = pubsub_key(org(), true, b"news", 42);
  assert!(pubsub.starts_with(SYS_VALKEY_PUBSUB));
  assert!(pubsub.ends_with(b"news"));
  assert_eq!(pubsub[SYS_VALKEY_PUBSUB.len() + 8], 0);
  assert_eq!(
    &pubsub[SYS_VALKEY_PUBSUB.len() + 9..SYS_VALKEY_PUBSUB.len() + 17],
    &42_u64.to_be_bytes()
  );
  assert_eq!(pubsub[SYS_VALKEY_PUBSUB.len() + 17], 1);
  assert_eq!(
    parse_pubsub_key(&pubsub),
    Some((org(), true, b"news".as_slice(), 42))
  );
  assert_eq!(pubsub_key_ts(&pubsub), Some(42));
  // A key shorter than the fixed head and tail must not read the org bytes
  // as a timestamp.
  let short = [SYS_VALKEY_PUBSUB, &org().get().to_be_bytes()[..]].concat();
  assert_eq!(pubsub_key_ts(&short), None);

  let map = db_map_key(org(), 5);
  assert!(map.starts_with(SYS_VALKEY_DB_MAP));
  assert_eq!(map.len(), SYS_VALKEY_DB_MAP.len() + 16);
  assert_eq!(db_map_encode(DbMapEntry::identity(5)).len(), 19);
  assert_eq!(parse_db_map_key(&map), Some((org(), 5)));
  let value = db_map_encode(DbMapEntry {
    phys: PhysDb::identity(11),
    db_epoch: 33,
  });
  assert_eq!(
    db_map_decode(5, Some(&value)).unwrap(),
    DbMapEntry {
      phys: PhysDb::identity(11),
      db_epoch: 33
    }
  );
  assert_eq!(db_map_decode(5, None).unwrap(), DbMapEntry::identity(5));
  // A present but truncated row is corrupt; it must not fall back to identity.
  assert!(matches!(
    db_map_decode(5, Some(&value[..15])),
    Err(Error::CorruptMeta)
  ));
  let mut bad_space = [0_u8; 17];
  bad_space[0] = 2;
  assert!(matches!(
    db_map_decode(5, Some(&bad_space)),
    Err(Error::CorruptMeta)
  ));
  // The registry key carries a raw PD TSO; its physical milliseconds are the
  // high bits, so the retention deadline is measured on the decoded value.
  let fresh_ts = (PUBSUB_RETENTION_MS - 1) << 18;
  assert!(!pubsub_expired(fresh_ts, PUBSUB_RETENTION_MS));
  assert!(pubsub_expired(0, PUBSUB_RETENTION_MS));
}

#[test]
fn system_prefixes_are_disjoint_from_user_keys() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(9).unwrap(), "valkey");
  let mut end_li = [
    (SYS_VALKEY_GC, SYS_VALKEY_GC_END),
    (SYS_VALKEY_SCRIPT, SYS_VALKEY_SCRIPT_END),
    (SYS_VALKEY_FUNC, SYS_VALKEY_FUNC_END),
    (SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END),
    (SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END),
  ];
  end_li.sort_unstable();
  for pair in end_li.windows(2) {
    assert!(pair[0].1 <= pair[1].0);
  }
  let map = db_map_key(org(), 1);
  assert!(keyspace.guard_user_key(org(), phys(), &map).is_err());
  assert!(keyspace.guard_system_key(org(), &map).is_ok());
  // An org range must stay inside `prefix || org_id`; the whole reserved
  // end would also cover every other org's rows.
  let range_end = db_map_key(org(), 2);
  assert!(
    keyspace
      .guard_system_range(org(), SYS_VALKEY_DB_MAP, &map, &range_end)
      .is_ok()
  );
  assert!(
    keyspace
      .guard_system_range(org(), SYS_VALKEY_FUNC, &map, &range_end)
      .is_err()
  );
  let foreign_map = db_map_key(OrgId::new(2), 1);
  assert!(
    keyspace
      .guard_system_range(
        org(),
        SYS_VALKEY_DB_MAP,
        &foreign_map,
        &db_map_key(OrgId::new(2), 2)
      )
      .is_err()
  );
  assert!(
    keyspace
      .guard_system_range(org(), SYS_VALKEY_DB_MAP, &map, SYS_VALKEY_DB_MAP_END)
      .is_err()
  );
}

#[test]
fn org_guards_reject_foreign_system_keys() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(9).unwrap(), "valkey");
  let foreign = OrgId::new(8);
  let sha1 = [1_u8; SHA1_LEN];
  assert!(
    keyspace
      .guard_script_key(org(), &script_key(org(), &sha1, 1))
      .is_ok()
  );
  assert!(
    keyspace
      .guard_script_key(org(), &script_key(foreign, &sha1, 1))
      .is_err()
  );
  assert!(
    keyspace
      .guard_func_key(org(), &func_key(org(), b"lib"))
      .is_ok()
  );
  assert!(
    keyspace
      .guard_func_key(org(), &func_key(foreign, b"lib"))
      .is_err()
  );
  assert!(
    keyspace
      .guard_pubsub_key(org(), &pubsub_key(org(), false, b"c", 1))
      .is_ok()
  );
  assert!(
    keyspace
      .guard_pubsub_key(org(), &pubsub_key(foreign, false, b"c", 1))
      .is_err()
  );
  assert!(
    keyspace
      .guard_db_map_key(org(), &db_map_key(org(), 3))
      .is_ok()
  );
  assert!(
    keyspace
      .guard_db_map_key(org(), &db_map_key(foreign, 3))
      .is_err()
  );
}

#[test]
fn db_map_falls_back_to_identity_and_reads_the_persisted_row() {
  let (store, cluster, keyspace) = fixture();
  assert_eq!(
    block_on(store.resolve_db_map(4)).unwrap(),
    DbMapEntry::identity(4)
  );
  let codec = cluster.codec("anydb").unwrap();
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    codec,
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  let key = db_map_key(org(), 4);
  let value = db_map_encode(DbMapEntry {
    phys: PhysDb::identity(40),
    db_epoch: 2,
  });
  txn.put(&key, &value).unwrap();
  block_on(txn.commit()).unwrap();
  assert_eq!(
    block_on(store.resolve_db_map(4)).unwrap(),
    DbMapEntry {
      phys: PhysDb::identity(40),
      db_epoch: 2
    }
  );
  let physical = keyspace.pack(&key);
  assert!(cluster.get_value(&physical, cluster.tso_one()).is_some());
}

#[test]
fn corrupt_db_map_row_is_reported_instead_of_mapping_to_identity() {
  let (store, cluster, keyspace) = fixture();
  let key = db_map_key(org(), 4);
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&key, &[0_u8; 15]).unwrap();
  block_on(txn.commit()).unwrap();
  assert!(matches!(
    block_on(store.resolve_db_map(4)),
    Err(Error::CorruptMeta)
  ));
  let physical = keyspace.pack(&key);
  assert!(cluster.get_value(&physical, cluster.tso_one()).is_some());
}

fn fixed_now() -> u64 {
  1_000_000
}

#[test]
fn pubsub_registry_rows_expire_by_retention() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(fixed_now);
  let old = pubsub_key(org(), false, b"old", 0);
  // A real registry key carries the raw PD TSO, whose physical half is the
  // retention clock; the deterministic test clock yields the same milliseconds.
  let fresh_ts = fixed_now() << 18;
  let fresh = pubsub_key(org(), false, b"new", fresh_ts);
  assert_eq!(pubsub_key_ts(&fresh), Some(fresh_ts));
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&old, b"payload").unwrap();
  txn.put(&fresh, b"payload").unwrap();
  block_on(txn.commit()).unwrap();

  assert_eq!(block_on(store.drain_pubsub_gc(8)).unwrap(), 1);
  assert!(
    cluster
      .get_value(&keyspace.pack(&old), cluster.tso_one())
      .is_none()
  );
  assert!(
    cluster
      .get_value(&keyspace.pack(&fresh), cluster.tso_one())
      .is_some()
  );
}

#[test]
fn corrupt_pubsub_row_is_reported_instead_of_skipped() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace, org(), db())
    .unwrap()
    .with_clock(fixed_now);
  // The fixed head without a timestamp tail is not a registry row.
  let mut corrupt = SYS_VALKEY_PUBSUB.to_vec();
  corrupt.extend_from_slice(&org().get().to_be_bytes());
  corrupt.push(0);
  let mut txn = block_on(begin_mock(
    cluster.clone(),
    cluster.codec("anydb").unwrap(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  ))
  .unwrap();
  txn.put(&corrupt, b"payload").unwrap();
  block_on(txn.commit()).unwrap();

  assert!(matches!(
    block_on(store.drain_pubsub_gc(8)),
    Err(Error::CorruptMeta)
  ));
  assert!(pubsub_key_ts(&corrupt).is_none());
}

#[test]
fn org_ranges_use_the_fixed_heads() {
  let org_id = org();
  let (map_begin, map_end) = db_map_org_range(org_id);
  assert!(map_begin.starts_with(SYS_VALKEY_DB_MAP));
  assert_eq!(
    &map_begin[SYS_VALKEY_DB_MAP.len()..],
    &org_id.get().to_be_bytes()
  );
  assert_eq!(
    &map_end[SYS_VALKEY_DB_MAP.len()..],
    &(org_id.get() + 1).to_be_bytes()
  );
  let (gc_begin, gc_end) = gc_org_range(org_id);
  assert!(gc_begin.starts_with(SYS_VALKEY_GC));
  assert_eq!(
    &gc_begin[SYS_VALKEY_GC.len()..],
    &org_id.get().to_be_bytes()
  );
  assert_eq!(
    &gc_end[SYS_VALKEY_GC.len()..],
    &(org_id.get() + 1).to_be_bytes()
  );
  let max = OrgId::new(u64::MAX);
  assert_eq!(db_map_org_range(max).1, SYS_VALKEY_DB_MAP_END.to_vec());
  assert_eq!(gc_org_range(max).1, SYS_VALKEY_GC_END.to_vec());
  // The queue end carries the org generation and the one-byte physical space marker.
  let end = gc_queue_end(org_id, PhysDb::rotation(9).with_gen(4));
  assert_eq!(end[..SYS_VALKEY_GC.len()], *SYS_VALKEY_GC);
  assert_eq!(
    &end[SYS_VALKEY_GC.len() + 8..SYS_VALKEY_GC.len() + 16],
    &4_u64.to_be_bytes()
  );
  assert_eq!(end[SYS_VALKEY_GC.len() + 16], 1);
}

#[test]
fn db_map_value_is_the_v1_baseline() {
  let rotated = DbMapEntry {
    phys: PhysDb::rotation(11),
    db_epoch: 3,
  };
  let raw = db_map_encode(rotated);
  assert_eq!(raw.len(), 19);
  assert_eq!(raw[0], DB_MAP_FORMAT_VER_V1);
  assert_eq!(raw[18], DB_MAP_FLAG_HAS_EXTERNAL);
  assert_eq!(db_map_decode(9, Some(&raw)).unwrap(), rotated);

  let mut bad_ver = raw;
  bad_ver[0] = DB_MAP_FORMAT_VER_V1 + 1;
  assert!(matches!(
    db_map_decode(9, Some(&bad_ver)),
    Err(Error::CorruptMeta)
  ));
  let mut bad_flags = raw;
  bad_flags[18] = 0;
  assert!(matches!(
    db_map_decode(9, Some(&bad_flags)),
    Err(Error::CorruptMeta)
  ));
}
