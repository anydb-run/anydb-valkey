//! r5v11 review regressions: bounded small-ratio trims on large collections
//! and streamed rewrite lifecycle outcomes.

use std::rc::Rc;

use anydb_kv::KvError;
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, Error, GC_GRACE_MS, SubTag, ValkeyStore, ZAddCfg, ZLexBound, ZScoreBound,
};

use super::{
  commit_contract::{LeaseArm, StaleLeaseClient},
  fixture::{block_on, db, fixture, now_ms, org},
  r5v11_zset_trim::{drain_all, gc_task_li, promote_sharded, score_li},
};

const LARGE_CARD: usize = 16_384;
const SMALL_RATIO_REMOVED: usize = 1_024;
const ABSOLUTE_CAP_REMOVED: usize = 4_096;
const BOUNDED_PREWRITE_BATCH: usize = 1_024;

#[test]
fn large_cardinality_small_rank_trim_keeps_version() {
  let f = fixture();
  let item_li = score_li(LARGE_CARD);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebyrank(b"z", 0, SMALL_RATIO_REMOVED as i64 - 1)
    )
    .unwrap(),
    SMALL_RATIO_REMOVED as u64
  );
  let next = f.meta(b"z").unwrap();
  assert_eq!(next.version, old.version);
  let kept = LARGE_CARD - SMALL_RATIO_REMOVED;
  assert_eq!(next.exact_len, i64::try_from(kept).unwrap());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), kept as u64);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), kept);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Index).len(), kept);
  assert_eq!(block_on(f.store.zscore(b"z", b"q01023")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q01024")).unwrap(),
    Some(1_024.0)
  );
  let task_li = gc_task_li(&f);
  assert!(task_li.iter().all(|task| task.version.get() != old.version));
}

#[test]
fn large_cardinality_small_score_trim_keeps_version() {
  let f = fixture();
  let item_li = score_li(LARGE_CARD);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  let last = SMALL_RATIO_REMOVED as f64 - 1.0;
  assert_eq!(
    block_on(
      f.store
        .zremrangebyscore(b"z", ZScoreBound::Incl(0.0), ZScoreBound::Incl(last))
    )
    .unwrap(),
    SMALL_RATIO_REMOVED as u64
  );
  let next = f.meta(b"z").unwrap();
  assert_eq!(next.version, old.version);
  let kept = LARGE_CARD - SMALL_RATIO_REMOVED;
  assert_eq!(next.exact_len, i64::try_from(kept).unwrap());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), kept as u64);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), kept);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Index).len(), kept);
  assert_eq!(block_on(f.store.zscore(b"z", b"q01023")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q01024")).unwrap(),
    Some(1_024.0)
  );
}

#[test]
fn large_cardinality_small_lex_trim_keeps_version() {
  let f = fixture();
  let item_li = score_li(LARGE_CARD);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  let last_member = format!("q{:05}", SMALL_RATIO_REMOVED - 1).into_bytes();
  let first_member = b"q00000".to_vec();
  assert_eq!(
    block_on(f.store.zremrangebylex(
      b"z",
      &ZLexBound::Incl(first_member),
      &ZLexBound::Incl(last_member)
    ))
    .unwrap(),
    SMALL_RATIO_REMOVED as u64
  );
  let next = f.meta(b"z").unwrap();
  assert_eq!(next.version, old.version);
  let kept = LARGE_CARD - SMALL_RATIO_REMOVED;
  assert_eq!(next.exact_len, i64::try_from(kept).unwrap());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), kept as u64);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), kept);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Index).len(), kept);
  assert_eq!(block_on(f.store.zscore(b"z", b"q01023")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q01024")).unwrap(),
    Some(1_024.0)
  );
}

#[test]
fn sharded_large_trim_rewrites_and_retires_old_slots() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  promote_sharded(&f, b"z", &item_li);
  let old = f.meta(b"z").unwrap();
  assert_ne!(old.len_mode, 0);
  assert_eq!(old.exact_len, -1);
  assert_eq!(f.shard_sum(old.version), 3_000);
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z", 100, 2_099)).unwrap(),
    2_000
  );
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  assert_eq!(next.len_mode, 0);
  assert_eq!(next.exact_len, 1_000);
  assert!(!next.bct_enabled());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 1_000);
  for slot in 0..COUNTER_SHARD_CNT {
    assert_eq!(
      f.shard(old.version, slot),
      0,
      "old counter slot {slot} must be retired"
    );
  }
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), 3_000);
  let task_li = gc_task_li(&f);
  assert!(
    task_li.iter().any(|task| task.version.get() == old.version),
    "rewritten old version must be queued for GC"
  );
  assert_eq!(block_on(f.store.zscore(b"z", b"q00100")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q02100")).unwrap(),
    Some(2_100.0)
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q02100"))
      .unwrap()
      .unwrap()
      .rank,
    100
  );
}

#[test]
fn large_trim_commit_lease_expiry_keeps_published_version() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  let arm = Rc::new(LeaseArm::new(false));
  let inner = MockTiKvClient::new(f.cluster.clone(), f.keyspace.codec().clone());
  let client = StaleLeaseClient::armed(inner, Rc::clone(&arm));
  let stale = ValkeyStore::new(client, f.keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms);
  f.cluster.advance_physical_ms(GC_GRACE_MS * 3);
  arm.arm_stale_from(3);
  let res = block_on(stale.zremrangebyrank(b"z", 100, 2_099));
  arm.disarm();
  assert!(
    matches!(res, Err(Error::CommittedLeaseExpired)),
    "a stale commit stamp must report the committed lease error, got {res:?}"
  );
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  assert_eq!(next.exact_len, 1_000);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 1_000);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Data).len(), 1_000);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Index).len(), 1_000);
  let task_li = gc_task_li(&f);
  assert!(
    task_li
      .iter()
      .all(|task| task.version.get() != next.version),
    "a committed lease-expired version must never be queued for reclaim"
  );
  drain_all(&f);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Data).len(), 1_000);
  assert_eq!(block_on(f.store.zscore(b"z", b"q00100")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q02100")).unwrap(),
    Some(2_100.0)
  );
}

#[test]
fn large_trim_unknown_commit_keeps_published_version() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  f.cluster
    .inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
  f.cluster
    .inject_check_txn_status_error(KvError::RegionError("probe unavailable"));
  let res = block_on(f.store.zremrangebyrank(b"z", 100, 2_099));
  assert!(
    matches!(res, Err(Error::Kv(KvError::RegionError(_)))),
    "an unresolved commit must surface the backend error, got {res:?}"
  );
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  assert_eq!(next.exact_len, 1_000);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 1_000);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Data).len(), 1_000);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Index).len(), 1_000);
  let task_li = gc_task_li(&f);
  assert!(
    task_li
      .iter()
      .all(|task| task.version.get() != next.version),
    "an unresolved commit must not reclaim its maybe-published version"
  );
  drain_all(&f);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Data).len(), 1_000);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Index).len(), 1_000);
  assert_eq!(block_on(f.store.zscore(b"z", b"q00100")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q02100")).unwrap(),
    Some(2_100.0)
  );
}

#[test]
fn large_cardinality_absolute_cap_rewrites_with_bounded_batches() {
  let f = fixture();
  let item_li = score_li(LARGE_CARD);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  let (store_a, client_a) = f.tracing_store();
  let removed =
    block_on(store_a.zremrangebyrank(b"z", 100, 100 + ABSOLUTE_CAP_REMOVED as i64 - 1)).unwrap();
  assert_eq!(removed, ABSOLUTE_CAP_REMOVED as u64);
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  let kept = LARGE_CARD - ABSOLUTE_CAP_REMOVED;
  assert_eq!(next.exact_len, i64::try_from(kept).unwrap());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), kept as u64);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Data).len(), kept);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Index).len(), kept);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), LARGE_CARD);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q00099")).unwrap(),
    Some(99.0)
  );
  assert_eq!(block_on(f.store.zscore(b"z", b"q00100")).unwrap(), None);
  assert_eq!(block_on(f.store.zscore(b"z", b"q04195")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q04196")).unwrap(),
    Some(4_196.0)
  );
  let max_batch = client_a.max_prewrite_batch_cnt();
  assert!(
    max_batch <= BOUNDED_PREWRITE_BATCH,
    "rewrite materialized {max_batch} mutations in one prewrite"
  );
  assert!(
    max_batch < 2 * ABSOLUTE_CAP_REMOVED,
    "rewrite write set grew with the removed rows"
  );
  let task_li = gc_task_li(&f);
  assert!(task_li.iter().any(|task| task.version.get() == old.version));
}

#[test]
fn rewrite_threshold_cardinality_ratio_boundaries() {
  let f = fixture();
  let item_li = score_li(2_048);
  block_on(f.store.zadd(b"z1", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z1").unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z1", 0, 1_022)).unwrap(),
    1_023
  );
  let next = f.meta(b"z1").unwrap();
  assert_eq!(next.version, old.version);
  assert_eq!(next.exact_len, 1_025);

  let item_li = score_li(2_048);
  block_on(f.store.zadd(b"z2", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z2").unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z2", 0, 1_023)).unwrap(),
    1_024
  );
  let next = f.meta(b"z2").unwrap();
  assert_ne!(next.version, old.version);
  assert_eq!(next.exact_len, 1_024);
  assert_eq!(block_on(f.store.zcard(b"z2")).unwrap(), 1_024);

  let item_li = score_li(2_049);
  block_on(f.store.zadd(b"z3", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z3").unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z3", 0, 1_023)).unwrap(),
    1_024
  );
  let next = f.meta(b"z3").unwrap();
  assert_eq!(next.version, old.version);
  assert_eq!(next.exact_len, 1_025);
  assert_eq!(block_on(f.store.zcard(b"z3")).unwrap(), 1_025);
}
