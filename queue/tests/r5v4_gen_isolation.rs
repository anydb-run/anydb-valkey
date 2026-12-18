use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_cdc::CdcChange;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, KeyWakeInbox, QueueCfg, ValkeyQueue};
use anydb_valkey_store::{
  Error as StoreError, PhysDb, ValkeyKeyspace, key_hash8, meta_key, org_gen_encode, org_gen_key,
};
use hio::MockRuntime;

#[test]
fn queue_and_cdc_wake_isolate_org_generations() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let oid = OrgId::new(11);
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

    let q_gen0 = ValkeyQueue::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      keyspace.clone(),
      oid,
      db,
      QueueCfg::default(),
    )
    .expect("q_gen0")
    .with_org_gen(0);
    let q_gen1 = ValkeyQueue::new(
      MockTiKvClient::new(cluster.clone(), codec),
      keyspace,
      oid,
      db,
      QueueCfg::default(),
    )
    .expect("q_gen1")
    .with_org_gen(1);

    assert_eq!(
      q_gen0
        .rpush(b"jobs", &[b"old-job".to_vec()])
        .await
        .expect("rpush g0"),
      1
    );
    seed_gen(1);
    assert!(matches!(
      q_gen0.rpush(b"jobs", &[b"stale-job".to_vec()]).await,
      Err(Error::Store(StoreError::DbEpochMismatch))
    ));
    assert_eq!(
      q_gen1
        .rpush(b"jobs", &[b"new-job".to_vec()])
        .await
        .expect("rpush g1"),
      1
    );
    assert_eq!(
      q_gen1.lpop(b"jobs", 1).await.expect("lpop g1"),
      vec![b"new-job".to_vec()]
    );
    seed_gen(0);
    assert_eq!(
      q_gen0.lpop(b"jobs", 1).await.expect("lpop g0"),
      vec![b"old-job".to_vec()]
    );

    let inbox = KeyWakeInbox::new();
    let gen0_phys = PhysDb::identity(0).with_gen(0);
    let gen1_phys = PhysDb::identity(0).with_gen(1);
    let change = CdcChange::put(
      meta_key(oid, gen1_phys, b"jobs"),
      b"meta".to_vec(),
      Tso::ZERO,
      Tso::ZERO,
    );
    assert!(inbox.apply_cdc_change(&change).expect("cdc wake"));
    let msg = inbox.pop_wake().expect("queued wake");
    assert_eq!(msg.org_id, oid);
    assert_eq!(msg.phys_db, gen1_phys);
    assert_ne!(msg.phys_db, gen0_phys);
    assert_eq!(msg.key_hash, key_hash8(b"jobs"));
  });
}
