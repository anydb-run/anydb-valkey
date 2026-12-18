//! `r4e2b3` DROP ORG Valkey reclaim: data generation and all reserved org system prefixes.

use std::error::Error as StdError;

use anydb_base::{DatabaseId, OrgId, TimeoutBudget};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  DbMapEntry, Error, GcCommitStamp, GcQuarantineReason, GcTask, PhysDb, SYS_VALKEY_DB_DIR,
  SYS_VALKEY_DB_MAP, SYS_VALKEY_DBMEM, SYS_VALKEY_DROP_TS, SYS_VALKEY_FUNC, SYS_VALKEY_GC,
  SYS_VALKEY_GC_QUARANTINE, SYS_VALKEY_MEM, SYS_VALKEY_PREFIX_LI, SYS_VALKEY_PUBSUB,
  SYS_VALKEY_SCRIPT, SYS_VALKEY_VMEM, SetCfg, ValkeyKeyspace, ValkeyStore, db_dir_encode,
  db_dir_key, db_map_encode, db_map_key, db_mem_key, encode_gc_quarantine_value, func_key,
  gc_commit_stamp_key, gc_key, gc_quarantine_key, mem_shard_encode, meta_key, org_gen_decode,
  org_gen_key, org_mem_key, pubsub_key, script_key, version_mem_encode, version_mem_key,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn StdError>>;
type WriteLi = Vec<(Vec<u8>, Option<Vec<u8>>)>;
type OrgSystemKey = (Vec<u8>, &'static [u8]);

fn org_id(raw: u64) -> OrgId {
  OrgId::new(raw)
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

  fn store(&self, org: OrgId, db: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), org, db).expect("store")
  }

  fn store_at(&self, org: OrgId, db: DatabaseId, entry: DbMapEntry) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), org, db)
      .expect("store")
      .with_db_map(entry)
  }

  fn physical(&self, logical: &[u8]) -> Vec<u8> {
    self.keyspace.pack(logical)
  }

  fn write_li(&self, write_li: WriteLi) {
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }

  fn system_key_li(&self, org: OrgId) -> Vec<OrgSystemKey> {
    let org_bytes = org.get().to_be_bytes();
    let ts = self.cluster.tso_one();
    let mut out = Vec::new();
    for physical in self.cluster.key_li() {
      if self.cluster.get_value(&physical, ts).is_none() {
        continue;
      }
      let Ok(logical) = self.keyspace.strip(&physical) else {
        continue;
      };
      for &prefix in &SYS_VALKEY_PREFIX_LI {
        if let Some(tail) = logical.strip_prefix(prefix)
          && tail.len() >= 8
          && tail[..8] == org_bytes
        {
          out.push((logical.to_vec(), prefix));
          break;
        }
      }
    }
    out
  }

  fn has(&self, logical: &[u8]) -> bool {
    self
      .cluster
      .get_value(&self.physical(logical), self.cluster.tso_one())
      .is_some()
  }
}

/// Seeds one row under every reserved Valkey org system prefix.
fn seed_org_system_rows(fx: &Fixture, org: OrgId) {
  let ts = fx.cluster.tso_one();
  let phys = PhysDb::identity(1);
  let gc_row_key = gc_key(org, phys, ts, 1);
  let gc_row_value = GcTask::new(org, phys, 1, ts).encode().to_vec();
  let quarantine_key = gc_quarantine_key(&gc_row_key).expect("quarantine key");
  let quarantine_value =
    encode_gc_quarantine_value(ts, GcQuarantineReason::CorruptValue, &gc_row_value);
  let write_li = vec![
    (fx.physical(&gc_row_key), Some(gc_row_value.clone())),
    (fx.physical(&quarantine_key), Some(quarantine_value)),
    (
      fx.physical(&gc_commit_stamp_key(org, phys, 1)),
      Some(GcCommitStamp::finalized(ts, ts, ts).encode().to_vec()),
    ),
    (
      fx.physical(&script_key(org, &[7; 20], 0)),
      Some(vec![1; 64]),
    ),
    (fx.physical(&func_key(org, b"lib")), Some(b"body".to_vec())),
    (
      fx.physical(&pubsub_key(org, false, b"chan", ts)),
      Some(b"payload".to_vec()),
    ),
    (
      fx.physical(&db_map_key(org, 2)),
      Some(db_map_encode(DbMapEntry::identity(2)).to_vec()),
    ),
    (
      fx.physical(&db_dir_key(org)),
      Some(db_dir_encode(3).to_vec()),
    ),
    (
      fx.physical(&org_mem_key(org, 0, 0)),
      Some(mem_shard_encode(10, 1).to_vec()),
    ),
    (
      fx.physical(&db_mem_key(org, phys, 0)),
      Some(mem_shard_encode(10, 1).to_vec()),
    ),
    (
      fx.physical(&version_mem_key(org, phys, 1, 0)),
      Some(version_mem_encode(10).to_vec()),
    ),
  ];
  fx.write_li(write_li);
}

#[test]
fn drop_org_reclaims_data_generation_and_all_system_org_subranges() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fx = Fixture::new();
    let victim = org_id(7);
    let neighbor = org_id(8);
    seed_org_system_rows(&fx, victim);
    seed_org_system_rows(&fx, neighbor);
    let victim_store = fx.store(victim, DatabaseId::new(0));
    victim_store
      .set(b"k", b"victim-value", SetCfg::default())
      .await?;
    let neighbor_store = fx.store(neighbor, DatabaseId::new(0));
    neighbor_store
      .set(b"k", b"neighbor-value", SetCfg::default())
      .await?;
    let old_meta = fx.physical(&meta_key(victim, PhysDb::identity(0), b"k"));
    let neighbor_meta = fx.physical(&meta_key(neighbor, PhysDb::identity(0), b"k"));
    assert!(fx.has(&meta_key(victim, PhysDb::identity(0), b"k")));

    // Preparing is idempotent and freezes the old generation before reclaim.
    let old_gen = victim_store
      .prepare_org_drop(TimeoutBudget::empty())
      .await?;
    assert_eq!(old_gen, 0);
    assert_eq!(
      victim_store
        .prepare_org_drop(TimeoutBudget::empty())
        .await?,
      old_gen,
      "a retried prepare must reserve the same generation"
    );
    let gen_raw = fx
      .cluster
      .get_value(&fx.physical(&org_gen_key(victim)), fx.cluster.tso_one())
      .expect("generation row");
    assert_eq!(org_gen_decode(Some(gen_raw.as_slice()))?, old_gen + 1);
    assert!(fx.has(&meta_key(victim, PhysDb::identity(0), b"k")));

    victim_store
      .finish_org_drop(old_gen, TimeoutBudget::empty())
      .await?;

    assert!(
      fx.cluster
        .get_value(&old_meta, fx.cluster.tso_one())
        .is_none(),
      "the retired generation data interval must be destroyed"
    );
    let gen_key = org_gen_key(victim);
    let mut remaining_li = fx.system_key_li(victim);
    remaining_li.retain(|(key, _)| key.as_slice() != gen_key.as_slice());
    assert!(
      remaining_li.is_empty(),
      "every SYS_VALKEY_* org sub-range row must be reclaimed, left: {remaining_li:?}"
    );
    let gen_raw = fx
      .cluster
      .get_value(&fx.physical(&gen_key), fx.cluster.tso_one())
      .expect("generation fence row stays for the next generation");
    assert_eq!(org_gen_decode(Some(gen_raw.as_slice()))?, old_gen + 1);

    assert!(
      fx.cluster
        .get_value(&neighbor_meta, fx.cluster.tso_one())
        .is_some(),
      "the adjacent org data must remain intact"
    );
    assert!(
      fx.system_key_li(neighbor).len() >= 8,
      "the adjacent org system rows must remain intact"
    );
    for prefix in [
      SYS_VALKEY_GC,
      SYS_VALKEY_GC_QUARANTINE,
      SYS_VALKEY_DROP_TS,
      SYS_VALKEY_SCRIPT,
      SYS_VALKEY_FUNC,
      SYS_VALKEY_PUBSUB,
      SYS_VALKEY_DB_MAP,
      SYS_VALKEY_DB_DIR,
      SYS_VALKEY_MEM,
      SYS_VALKEY_DBMEM,
      SYS_VALKEY_VMEM,
    ] {
      assert!(
        fx.system_key_li(neighbor)
          .iter()
          .any(|(_, owner)| *owner == prefix),
        "neighbor prefix {prefix:?} was removed"
      );
    }

    // Recreating the same org id uses a new generation; a retried drop of the
    // old generation must not touch it.
    let next_store = fx.store_at(
      victim,
      DatabaseId::new(0),
      DbMapEntry::identity(0).with_org_gen(old_gen + 1),
    );
    next_store
      .set(b"newk", b"new-value", SetCfg::default())
      .await?;
    let new_meta = meta_key(victim, PhysDb::identity(0).with_gen(old_gen + 1), b"newk");
    assert!(fx.has(&new_meta));
    victim_store
      .finish_org_drop(old_gen, TimeoutBudget::empty())
      .await?;
    assert!(
      fx.has(&new_meta),
      "a retried finish must not destroy the new generation"
    );
    assert_eq!(next_store.get(b"newk").await?, Some(b"new-value".to_vec()));
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

#[test]
fn finish_org_drop_retries_idempotently_without_leaking_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fx = Fixture::new();
    let org = org_id(11);
    seed_org_system_rows(&fx, org);
    let store = fx.store(org, DatabaseId::new(0));
    store.set(b"k", b"v", SetCfg::default()).await?;
    let old_gen = store.prepare_org_drop(TimeoutBudget::empty()).await?;
    // Two consecutive finishes model a retry after an interrupted cleanup.
    store
      .finish_org_drop(old_gen, TimeoutBudget::empty())
      .await?;
    store
      .finish_org_drop(old_gen, TimeoutBudget::empty())
      .await?;
    let gen_key = org_gen_key(org);
    let remaining_li: Vec<Vec<u8>> = fx
      .system_key_li(org)
      .into_iter()
      .map(|(key, _)| key)
      .filter(|key| key.as_slice() != gen_key.as_slice())
      .collect();
    assert!(remaining_li.is_empty(), "retry left rows: {remaining_li:?}");
    assert!(!fx.has(&meta_key(org, PhysDb::identity(0), b"k")));
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

#[test]
fn finish_org_drop_reclaims_generation_written_after_failed_delete() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fx = Fixture::new();
    let org = org_id(13);
    seed_org_system_rows(&fx, org);
    let store = fx.store(org, DatabaseId::new(0));
    store.set(b"k", b"v", SetCfg::default()).await?;
    let old_gen = store.prepare_org_drop(TimeoutBudget::empty()).await?;
    // The control-plane delete failed after prepare, so the still-visible org
    // keeps writing into the generation prepare advanced to.
    let next_store = fx.store_at(
      org,
      DatabaseId::new(0),
      DbMapEntry::identity(0).with_org_gen(old_gen + 1),
    );
    next_store
      .set(b"residual", b"stale", SetCfg::default())
      .await?;
    let old_meta = meta_key(org, PhysDb::identity(0), b"k");
    let residual_meta = meta_key(org, PhysDb::identity(0).with_gen(old_gen + 1), b"residual");
    assert!(fx.has(&residual_meta));
    // The retried drop of the prepared generation must also remove the
    // generation that received writes while the delete was pending.
    store
      .finish_org_drop(old_gen, TimeoutBudget::empty())
      .await?;
    assert!(!fx.has(&old_meta));
    assert!(
      !fx.has(&residual_meta),
      "the current generation written after prepare must be reclaimed"
    );
    let gen_key = org_gen_key(org);
    let remaining_li: Vec<Vec<u8>> = fx
      .system_key_li(org)
      .into_iter()
      .map(|(key, _)| key)
      .filter(|key| key.as_slice() != gen_key.as_slice())
      .collect();
    assert!(
      remaining_li.is_empty(),
      "drop retry left rows: {remaining_li:?}"
    );
    let gen_raw = fx
      .cluster
      .get_value(&fx.physical(&gen_key), fx.cluster.tso_one())
      .expect("generation fence row stays");
    assert_eq!(org_gen_decode(Some(gen_raw.as_slice()))?, old_gen + 1);
    // Recreating the same org id reuses the next generation only after the old
    // rows are gone, and a further stale retry must not touch the new data.
    next_store
      .set(b"residual", b"fresh", SetCfg::default())
      .await?;
    assert_eq!(next_store.get(b"residual").await?, Some(b"fresh".to_vec()));
    store
      .finish_org_drop(old_gen, TimeoutBudget::empty())
      .await?;
    assert_eq!(next_store.get(b"residual").await?, Some(b"fresh".to_vec()));
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

#[test]
fn prepare_restart_switches_generation_once_and_finish_rechecks_ownership() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fx = Fixture::new();
    let org = org_id(17);
    let store = fx.store(org, DatabaseId::new(0));
    store.set(b"k", b"v", SetCfg::default()).await?;
    let gen_key = org_gen_key(org);
    let physical_gen = fx.physical(&gen_key);
    // Before any durable intent or prepare, the original data stays readable
    // and no generation switch has happened.
    assert_eq!(store.get(b"k").await?, Some(b"v".to_vec()));
    assert_eq!(
      fx.cluster.get_value(&physical_gen, fx.cluster.tso_one()),
      None
    );

    let old_gen = store.prepare_org_drop(TimeoutBudget::empty()).await?;
    let gen_after_prepare = fx
      .cluster
      .get_value(&physical_gen, fx.cluster.tso_one())
      .expect("generation advanced");
    assert_eq!(
      org_gen_decode(Some(gen_after_prepare.as_slice()))?,
      old_gen + 1
    );

    // A restarted store replays the same prepared generation and must not
    // advance the generation a second time.
    let reopened = fx.store(org, DatabaseId::new(0));
    assert_eq!(
      reopened.prepare_org_drop(TimeoutBudget::empty()).await?,
      old_gen
    );
    let gen_after_retry = fx
      .cluster
      .get_value(&physical_gen, fx.cluster.tso_one())
      .expect("generation row");
    assert_eq!(
      org_gen_decode(Some(gen_after_retry.as_slice()))?,
      old_gen + 1,
      "a retry must switch the generation exactly once"
    );

    // A mismatched retired generation is rejected instead of touching data.
    assert!(matches!(
      reopened
        .finish_org_drop(old_gen + 1, TimeoutBudget::empty())
        .await,
      Err(Error::CorruptMeta)
    ));
    assert!(fx.has(&meta_key(org, PhysDb::identity(0), b"k")));

    reopened
      .finish_org_drop(old_gen, TimeoutBudget::empty())
      .await?;
    assert!(!fx.has(&meta_key(org, PhysDb::identity(0), b"k")));
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}

#[test]
fn finish_without_prepared_marker_rejects_live_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let fx = Fixture::new();
    let org = org_id(19);
    let store = fx.store(org, DatabaseId::new(0));
    store.set(b"live", b"value", SetCfg::default()).await?;
    // No prepare ran, so generation is still zero and no drop marker exists.
    assert!(matches!(
      store.finish_org_drop(0, TimeoutBudget::empty()).await,
      Err(Error::CorruptMeta)
    ));
    assert_eq!(store.get(b"live").await?, Some(b"value".to_vec()));
    Ok::<(), Box<dyn StdError>>(())
  })?;
  Ok(())
}
