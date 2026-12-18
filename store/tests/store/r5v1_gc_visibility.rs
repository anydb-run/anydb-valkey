//! `r5v1` physical GC visibility and commit-bound durability tests for `ValkeyStore`.

use core::cell::Cell;
use std::{cell::RefCell, rc::Rc};

use anydb_kv::{ConfirmedEnd, GcLockMetric, GcLockProof, GcPd, KeyspaceCodec};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  ActiveReadTracker, GC_GRACE_MS, GC_STAMP_FINALIZED, GC_STAMP_PENDING, GcCommitStamp,
  GcDenyReason, GcPermitCtx, PhysDb, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, ValkeyStore,
  chunk_key, decode_meta, gc_commit_stamp_key, meta_key,
};

use super::fixture::{block_on, db, org, phys};
use crate::support::{KvClientHook, ProxyKvClient};

fn timed_store() -> (
  ValkeyStore<MockTiKvClient>,
  MockCluster,
  ValkeyKeyspace,
  KeyspaceCodec,
) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("anydb keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).expect("store");
  (store, cluster, keyspace, codec)
}

fn large_val(byte: u8) -> Vec<u8> {
  vec![byte; STRING_CHUNK_BYTES * 2 + 17]
}

fn meta_version(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> u64 {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw = cluster
    .get_value(&physical, cluster.tso_one())
    .expect("meta exists");
  decode_meta(&raw).expect("valid meta").version
}

fn chunk_val(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  version: u64,
  idx: u32,
) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&chunk_key(org(), phys(), version, idx));
  cluster.get_value(&physical, cluster.tso_one())
}

fn load_stamp(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  phys_db: PhysDb,
  version: u64,
) -> Option<GcCommitStamp> {
  let physical = keyspace.pack(&gc_commit_stamp_key(org(), phys_db, version));
  cluster
    .get_value(&physical, cluster.tso_one())
    .map(|raw| GcCommitStamp::decode(&raw).expect("valid commit stamp"))
}

fn complete_proof(keyspace_id: u32, safe_point: u64) -> GcLockProof {
  GcLockProof {
    keyspace_id,
    lease_epoch: 1,
    owner_id: [0x11; 16],
    txn_safe_point: safe_point,
    max_version: safe_point.saturating_sub(1),
    range_start: Vec::new(),
    range_end: Vec::new(),
    confirmed_end: ConfirmedEnd::Complete,
    metric: GcLockMetric::default(),
  }
}

async fn advance_mock_safe_point(cluster: &MockCluster, keyspace_id: u32, target: u64) {
  let _ = cluster
    .advance_txn_safe_point(keyspace_id, target)
    .await
    .expect("advance txn safe point");
  cluster
    .advance_gc_safe_point(keyspace_id, target)
    .expect("advance gc safe point");
}

#[derive(Clone)]
struct LaggingRegionHook {
  lag_start: Rc<RefCell<Vec<u8>>>,
  lag_safe_ts: Rc<Cell<u64>>,
}

impl KvClientHook for LaggingRegionHook {
  fn store_safe_ts(&self, end: &[u8], base: u64) -> u64 {
    let lag = self.lag_start.borrow();
    let overlaps_lag = !lag.is_empty() && (end.is_empty() || end > lag.as_slice());
    if overlaps_lag {
      base.min(self.lag_safe_ts.get())
    } else {
      base
    }
  }
}

#[test]
fn post_commit_crash_before_finalise_recovers_with_conservative_tso() {
  let (store, cluster, keyspace, codec) = timed_store();
  let ks_id = keyspace.codec().id().get();
  block_on(async {
    store
      .set(b"victim", &large_val(b'a'), SetCfg::default())
      .await
      .expect("seed victim");
    store
      .set(b"adjacent", &large_val(b'b'), SetCfg::default())
      .await
      .expect("seed adjacent");
    let old_ver = meta_version(&cluster, &keyspace, b"victim");
    let adj_ver = meta_version(&cluster, &keyspace, b"adjacent");

    // Simulate crash right after delete commit before persisting commit_ts.
    let crashed = ValkeyStore::new(
      super::support::no_gc_finalise_client(MockTiKvClient::new(cluster.clone(), codec)),
      keyspace.clone(),
      org(),
      db(),
    )
    .expect("crashed store");
    crashed
      .set(b"victim", &large_val(b'c'), SetCfg::default())
      .await
      .expect("overwrite victim without finalise");
    let new_ver = meta_version(&cluster, &keyspace, b"victim");
    assert_ne!(new_ver, old_ver);

    let stamp_before = load_stamp(&cluster, &keyspace, phys(), old_ver).expect("pending stamp");
    assert_eq!(stamp_before.state, GC_STAMP_PENDING);
    assert_eq!(stamp_before.commit_ts.get(), 0);
    assert!(stamp_before.lower_ts.get() > 0);

    // Advance safe point only slightly past start_ts; recovery must observe
    // fresh TSO > pre_recovery_sp and refuse premature destruction.
    let pre_recovery_sp = cluster.tso_one();
    advance_mock_safe_point(&cluster, ks_id, pre_recovery_sp).await;
    let proof_low = complete_proof(ks_id, pre_recovery_sp);
    let ctx_low = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof_low),
      require_proof: true,
    };

    let rep1 = store
      .drain_gc_with_pd(16, &ctx_low)
      .await
      .expect("recovery pass");
    assert_eq!(rep1.repaired_cnt, 1, "pending stamp must be repaired once");
    assert_eq!(rep1.task_cnt, 0, "must not reclaim at pre-recovery SP");
    assert_eq!(rep1.deferred_cnt, 1);
    assert!(cluster.destroy_li().is_empty());
    assert!(chunk_val(&cluster, &keyspace, old_ver, 0).is_some());

    let stamp_after = load_stamp(&cluster, &keyspace, phys(), old_ver).expect("repaired stamp");
    assert_eq!(stamp_after.state, GC_STAMP_FINALIZED);
    let conservative_ts = stamp_after.commit_ts.get();
    assert!(
      conservative_ts > pre_recovery_sp,
      "conservative bound ({conservative_ts}) must exceed pre-recovery safe point ({pre_recovery_sp})"
    );

    // Wait out grace window and advance PD strictly past conservative_ts.
    cluster.advance_physical_ms(GC_GRACE_MS + 100);
    let sp_high = cluster.tso_one();
    assert!(sp_high > conservative_ts);
    advance_mock_safe_point(&cluster, ks_id, sp_high).await;
    let proof_high = complete_proof(ks_id, sp_high);
    let ctx_high = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof_high),
      require_proof: true,
    };

    let rep2 = store
      .drain_gc_with_pd(16, &ctx_high)
      .await
      .expect("reclaim pass");
    assert_eq!(rep2.task_cnt, 1);
    assert!(cluster.destroy_li().is_empty());
    assert!(chunk_val(&cluster, &keyspace, old_ver, 0).is_none());
    assert!(
      chunk_val(&cluster, &keyspace, new_ver, 0).is_some(),
      "new version must stay intact"
    );
    assert!(
      chunk_val(&cluster, &keyspace, adj_ver, 0).is_some(),
      "adjacent key version must stay intact"
    );
  });
}

#[test]
fn strict_boundary_equal_drop_ts_denied_and_after_advance_reclaimed() {
  let (store, cluster, keyspace, _) = timed_store();
  let ks_id = keyspace.codec().id().get();
  block_on(async {
    store
      .set(b"k1", &large_val(b'x'), SetCfg::default())
      .await
      .expect("seed k1");
    let old_ver = meta_version(&cluster, &keyspace, b"k1");
    store
      .set(b"k1", &large_val(b'y'), SetCfg::default())
      .await
      .expect("overwrite k1");

    let stamp = load_stamp(&cluster, &keyspace, phys(), old_ver).expect("finalized stamp");
    assert_eq!(stamp.state, GC_STAMP_FINALIZED);
    let drop_ts = stamp.commit_ts.get();
    assert!(drop_ts > 0);

    // Move wall clock past grace window while holding PD safe point at exact drop_ts.
    cluster.advance_physical_ms(GC_GRACE_MS + 200);
    advance_mock_safe_point(&cluster, ks_id, drop_ts).await;
    let proof_eq = complete_proof(ks_id, drop_ts);
    let ctx_eq = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof_eq),
      require_proof: true,
    };

    let rep_eq = store
      .drain_gc_with_pd(16, &ctx_eq)
      .await
      .expect("boundary check");
    assert_eq!(rep_eq.task_cnt, 0);
    assert_eq!(rep_eq.deferred_cnt, 1);
    assert_eq!(rep_eq.deny_reason_li, vec![GcDenyReason::SafePointLag]);
    assert!(cluster.destroy_li().is_empty());

    // Advance strictly past drop_ts (+1) -> reclamation proceeds.
    let sp_next = drop_ts + 1;
    advance_mock_safe_point(&cluster, ks_id, sp_next).await;
    let proof_gt = complete_proof(ks_id, sp_next);
    let ctx_gt = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof_gt),
      require_proof: true,
    };

    let rep_gt = store.drain_gc_with_pd(16, &ctx_gt).await.expect("reclaim");
    assert_eq!(rep_gt.task_cnt, 1);
    assert!(cluster.destroy_li().is_empty());
    assert!(chunk_val(&cluster, &keyspace, old_ver, 0).is_none());
  });
}

#[test]
fn multi_region_checks_every_region_on_same_store() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("anydb keyspace");
  let ks_id = codec.id().get();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let lag_safe_ts = Rc::new(Cell::new(u64::MAX));
  let lag_start = Rc::new(RefCell::new(Vec::new()));
  let wrapper = ProxyKvClient::new(
    MockTiKvClient::new(cluster.clone(), codec),
    LaggingRegionHook {
      lag_start: Rc::clone(&lag_start),
      lag_safe_ts: Rc::clone(&lag_safe_ts),
    },
  );
  let store = ValkeyStore::new(wrapper, keyspace.clone(), org(), db()).expect("store");

  block_on(async {
    store
      .set(b"rkey", &large_val(b'm'), SetCfg::default())
      .await
      .expect("seed rkey");
    let old_ver = meta_version(&cluster, &keyspace, b"rkey");
    // Split `[version_start(old_ver), version_end(old_ver))` across TWO regions
    // on the same store by splitting right at chunk 1.
    let split_physical = keyspace.pack(&chunk_key(org(), phys(), old_ver, 1));
    cluster
      .split_region(&split_physical)
      .expect("split version range across two regions on same store");
    *lag_start.borrow_mut() = split_physical;

    store
      .set(b"rkey", &large_val(b'n'), SetCfg::default())
      .await
      .expect("overwrite rkey");
    let drop_ts = load_stamp(&cluster, &keyspace, phys(), old_ver)
      .expect("stamp")
      .commit_ts
      .get();

    // Advance PD safe point and clock, while keeping second region safe_ts <= drop_ts.
    cluster.advance_physical_ms(GC_GRACE_MS + 200);
    let sp = cluster.tso_one();
    advance_mock_safe_point(&cluster, ks_id, sp).await;
    lag_safe_ts.set(drop_ts);

    let proof = complete_proof(ks_id, sp);
    let ctx = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof),
      require_proof: true,
    };

    let rep_lag = store.drain_gc_with_pd(16, &ctx).await.expect("drain lag");
    assert_eq!(rep_lag.task_cnt, 0);
    assert_eq!(rep_lag.deny_reason_li, vec![GcDenyReason::StoreSafeTsLag]);
    assert!(cluster.destroy_li().is_empty());

    // Advance lagging region strictly past drop_ts -> queued version drains.
    cluster.advance_physical_ms(GC_GRACE_MS + 200);
    let sp_ready = cluster.tso_one();
    advance_mock_safe_point(&cluster, ks_id, sp_ready).await;
    lag_safe_ts.set(sp_ready);
    let proof_ready = complete_proof(ks_id, sp_ready);
    let ctx_ready = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof_ready),
      require_proof: true,
    };

    let rep_ok = store
      .drain_scope_gc_with_pd(16, &ctx_ready)
      .await
      .expect("drain scope ok");
    assert_eq!(rep_ok.task_cnt, 1);
    assert!(cluster.destroy_li().is_empty());
    assert!(chunk_val(&cluster, &keyspace, old_ver, 0).is_none());
    assert!(chunk_val(&cluster, &keyspace, old_ver, 1).is_none());
  });
}

#[test]
fn sync_flush_and_drain_respect_local_and_remote_read_floor() {
  let (store, cluster, keyspace, codec) = timed_store();
  let tracker = Rc::new(ActiveReadTracker::new());
  let store = store.with_active_read(Rc::clone(&tracker));
  let old_scope_store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
  )
  .expect("old scope store")
  .with_active_read(Rc::clone(&tracker));
  let ks_id = keyspace.codec().id().get();
  block_on(async {
    store
      .set(b"live", &large_val(b'z'), SetCfg::default())
      .await
      .expect("seed live");
    let old_read_ts = cluster.tso_one();
    let guard = store.pin_active_read(old_read_ts).expect("local pin");

    cluster.advance_physical_ms(GC_GRACE_MS + 200);
    let sp = cluster.tso_one();
    advance_mock_safe_point(&cluster, ks_id, sp).await;
    let proof = complete_proof(ks_id, sp);
    let ctx = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof),
      require_proof: true,
    };

    // FLUSHDB SYNC must leave old range intact while local read is active.
    store
      .flush_db_sync_with_pd(&ctx)
      .await
      .expect("flush sync succeeds logically");
    assert!(cluster.destroy_li().is_empty());

    // Advance past the grace window and safe point past the flush drop_ts so
    // the local/remote read floors are the exact active blockers.
    cluster.advance_physical_ms(GC_GRACE_MS + 200);
    let sp_past = cluster.tso_one();
    advance_mock_safe_point(&cluster, ks_id, sp_past).await;
    let proof_past = complete_proof(ks_id, sp_past);
    let ctx_past = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof_past),
      require_proof: true,
    };

    let rep_local = old_scope_store
      .drain_scope_gc_with_pd(16, &ctx_past)
      .await
      .expect("drain local");
    assert_eq!(rep_local.task_cnt, 0);
    assert_eq!(
      rep_local.deny_reason_li,
      vec![GcDenyReason::LocalReadActive]
    );

    // Release local guard, but simulate an active remote read older than drop_ts.
    drop(guard);
    let ctx_remote = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: Some(old_read_ts),
      lock_proof: Some(&proof_past),
      require_proof: true,
    };
    let rep_remote = old_scope_store
      .drain_scope_gc_with_pd(16, &ctx_remote)
      .await
      .expect("drain remote");
    assert_eq!(rep_remote.task_cnt, 0);
    assert_eq!(
      rep_remote.deny_reason_li,
      vec![GcDenyReason::RemoteReadActive]
    );

    // Once both local and remote floors clear and safe point exceeds rotation,
    // destruction executes.
    let rep_done = old_scope_store
      .drain_scope_gc_with_pd(16, &ctx_past)
      .await
      .expect("drain clear");
    assert_eq!(rep_done.task_cnt, 1);
    assert_eq!(cluster.destroy_li().len(), 1);
  });
}

#[test]
fn flush_db_crash_before_finalise_blocks_sync_destroy_until_repaired() {
  let (store, cluster, keyspace, codec) = timed_store();
  let old_scope_store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    org(),
    db(),
  )
  .expect("old scope store");
  let ks_id = keyspace.codec().id().get();
  block_on(async {
    store
      .set(b"kept", &large_val(b'k'), SetCfg::default())
      .await
      .expect("seed kept");
    let crashed = ValkeyStore::new(
      super::support::no_gc_finalise_client(MockTiKvClient::new(cluster.clone(), codec)),
      keyspace.clone(),
      org(),
      db(),
    )
    .expect("crashed store");

    let pre_sp = cluster.tso_one();
    advance_mock_safe_point(&cluster, ks_id, pre_sp).await;
    let proof_pre = complete_proof(ks_id, pre_sp);
    let ctx_pre = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof_pre),
      require_proof: true,
    };

    crashed
      .flush_db_sync_with_pd(&ctx_pre)
      .await
      .expect("flush commits rotation even when finalise skipped");
    assert!(cluster.destroy_li().is_empty());

    let stamp_pending = load_stamp(&cluster, &keyspace, phys(), 0).expect("pending rotation stamp");
    assert_eq!(stamp_pending.state, GC_STAMP_PENDING);

    // Repair fills conservative obs_ts without destroying before safe point passes obs_ts.
    let rep_repair = old_scope_store
      .drain_scope_gc_with_pd(16, &ctx_pre)
      .await
      .expect("repair pass");
    assert_eq!(rep_repair.repaired_cnt, 1);
    assert_eq!(rep_repair.task_cnt, 0);
    assert!(cluster.destroy_li().is_empty());

    cluster.advance_physical_ms(GC_GRACE_MS + 200);
    let sp_final = cluster.tso_one();
    advance_mock_safe_point(&cluster, ks_id, sp_final).await;
    let proof_final = complete_proof(ks_id, sp_final);
    let ctx_final = GcPermitCtx {
      pd: Some(&cluster),
      remote_read_floor: None,
      lock_proof: Some(&proof_final),
      require_proof: true,
    };
    let rep_done = old_scope_store
      .drain_scope_gc_with_pd(16, &ctx_final)
      .await
      .expect("drain repaired");
    assert_eq!(rep_done.task_cnt, 1);
    assert_eq!(cluster.destroy_li().len(), 1);
  });
}
