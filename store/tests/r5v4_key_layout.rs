use anydb_base::{
  DatabaseId, OrgId, VALKEY_DB_HEAD_LEN, VALKEY_GEN_PREFIX_LEN, VALKEY_SUB_PREFIX_LEN,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, GC_TASK_LEN, GcTask, PhysDb, SetCfg, SubTag, ValkeyKeyspace, ValkeyStore,
  gc_commit_stamp_key, gc_key, gc_queue_end, gc_queue_prefix, meta_key, org_gen_encode,
  org_gen_end, org_gen_key, org_gen_prefix, parse_gc_commit_stamp_key, parse_gc_key,
  parse_meta_key, parse_version_key, sub_key,
};
use hio::MockRuntime;

#[test]
fn r5v4_fixed_overhead_per_key_matches_design() {
  let oid = OrgId::new(7);
  let phys = PhysDb::identity(3).with_gen(11);
  assert_eq!(org_gen_prefix(oid, 11).len(), VALKEY_GEN_PREFIX_LEN);
  assert_eq!(VALKEY_GEN_PREFIX_LEN, 17);
  assert_eq!(VALKEY_DB_HEAD_LEN, 26);
  // Meta key: 26B head + 1B 'M' + 8B hash8 = 35B fixed overhead (+8B vs 27B).
  assert_eq!(meta_key(oid, phys, b"").len(), 35);
  // Versioned sub-key: 26B head + 1B 'V' + 8B biject64(ver) + 1B sub_tag = 36B fixed overhead (+8B vs 28B).
  assert_eq!(
    sub_key(oid, phys, 1, SubTag::Data, b"").len(),
    VALKEY_SUB_PREFIX_LEN
  );
  assert_eq!(VALKEY_SUB_PREFIX_LEN, 36);
  // Control-plane GC queue / stamp overhead with org_gen (+8B).
  assert_eq!(gc_queue_prefix(oid, phys).len(), 13 + 25);
  assert_eq!(gc_key(oid, phys, 100, 1).len(), 13 + 41);
  assert_eq!(gc_commit_stamp_key(oid, phys, 1).len(), 18 + 33);
  assert_eq!(GC_TASK_LEN, 41);
}

#[test]
fn gc_queue_and_stamp_preserve_org_gen_at_0xff_and_max_bounds() {
  let max_oid = OrgId::new(u64::MAX);
  let max_phys = PhysDb::rotation(u64::MAX).with_gen(u64::MAX);
  let prefix = gc_queue_prefix(max_oid, max_phys);
  let end = gc_queue_end(max_oid, max_phys);
  assert!(prefix < end);

  let row_key = gc_key(max_oid, max_phys, u64::MAX, u64::MAX);
  assert!(row_key >= prefix && row_key < end);
  assert_eq!(parse_gc_key(&row_key), Some((max_oid, max_phys, u64::MAX)));

  let stamp_key = gc_commit_stamp_key(max_oid, max_phys, u64::MAX);
  assert_eq!(
    parse_gc_commit_stamp_key(&stamp_key),
    Some((max_oid, max_phys, u64::MAX))
  );

  let task = GcTask::new(max_oid, max_phys, u64::MAX, 123);
  let decoded = GcTask::decode(&task.encode()).expect("gc task decodes");
  assert_eq!(decoded.phys_db().expect("phys_db"), max_phys);
}

#[test]
fn store_operations_isolate_generations_and_binary_keys() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let oid = OrgId::new(10);
    let db = DatabaseId::new(0);
    let gen_key = keyspace.pack(&org_gen_key(oid));
    let seed_gen = |org_gen: u64| {
      let ts = cluster.tso_one();
      cluster.commit_write(
        vec![(gen_key.clone(), Some(org_gen_encode(org_gen).to_vec()))],
        ts,
        ts,
        0,
      );
    };
    seed_gen(0);

    let store_g0 = ValkeyStore::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      keyspace.clone(),
      oid,
      db,
    )
    .expect("store g0")
    .with_org_gen(0);
    let store_g1 = ValkeyStore::new(
      MockTiKvClient::new(cluster.clone(), codec),
      keyspace.clone(),
      oid,
      db,
    )
    .expect("store g1")
    .with_org_gen(1);

    let binary_li: Vec<&[u8]> = vec![b"", b"\xFF\xFF", b"k\x00\xFFv", b"SYS_VALKEY_FAKE"];
    for (idx, user_key) in binary_li.iter().enumerate() {
      store_g0
        .set(user_key, format!("g0-{idx}").as_bytes(), SetCfg::default())
        .await
        .expect("set g0");
    }
    seed_gen(1);
    assert!(matches!(
      store_g0.set(b"stale", b"1", SetCfg::default()).await,
      Err(Error::DbEpochMismatch)
    ));
    for (idx, user_key) in binary_li.iter().enumerate() {
      store_g1
        .set(user_key, format!("g1-{idx}").as_bytes(), SetCfg::default())
        .await
        .expect("set g1");
    }

    seed_gen(0);
    for (idx, user_key) in binary_li.iter().enumerate() {
      assert_eq!(
        store_g0.get(user_key).await.expect("get g0").as_deref(),
        Some(format!("g0-{idx}").as_bytes())
      );
    }
    seed_gen(1);
    for (idx, user_key) in binary_li.iter().enumerate() {
      assert_eq!(
        store_g1.get(user_key).await.expect("get g1").as_deref(),
        Some(format!("g1-{idx}").as_bytes())
      );

      let mk0 = meta_key(oid, PhysDb::identity(0).with_gen(0), user_key);
      let mk1 = meta_key(oid, PhysDb::identity(0).with_gen(1), user_key);
      assert_eq!(parse_meta_key(&mk0).expect("mk0").phys_db.org_gen(), 0);
      assert_eq!(parse_meta_key(&mk1).expect("mk1").phys_db.org_gen(), 1);
      assert!(mk0 >= org_gen_prefix(oid, 0) && mk0 < org_gen_end(oid, 0));
      assert!(mk1 >= org_gen_prefix(oid, 1) && mk1 < org_gen_end(oid, 1));
      assert!(parse_version_key(&mk0).is_none());
    }
  });
}
