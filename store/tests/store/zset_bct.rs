use anydb_base::TimeoutBudget;
use anydb_kv::{KvError, TiKvTxn, TxnCfg, TxnMode};
use anydb_kv_mock::{MockTiKvClient, begin_mock};
use anydb_valkey_store::{
  Error, GcDrain, SubTag, ValkeyStore, ZAddCfg, ZItem, ZRangeBy, ZRangeCfg, ZSET_BCT_LEAF_MAX,
  ZSET_BCT_LEVEL_ROOT, ZSET_BCT_MIN_CARD, ZScoreBound, meta_key,
};

use super::fixture::{Fixture, block_on, db, fixture, org, phys};

fn drain_all(store: &ValkeyStore<MockTiKvClient>) -> GcDrain {
  let mut total = GcDrain::default();
  for _ in 0..512 {
    let drain = block_on(store.drain_gc(16)).unwrap();
    total.task_cnt += drain.task_cnt;
    if drain.task_cnt == 0 {
      break;
    }
  }
  total
}

fn scale_li(cnt: usize) -> Vec<ZItem> {
  (0..cnt)
    .map(|idx| ZItem::new(idx as f64, format!("q{idx:05}").into_bytes()))
    .collect()
}

fn rank_of(item_li: &mut [ZItem], member: &[u8]) -> u64 {
  item_li.sort_by(|left, right| {
    left
      .score
      .total_cmp(&right.score)
      .then_with(|| left.member.cmp(&right.member))
  });
  u64::try_from(
    item_li
      .iter()
      .position(|item| item.member == member)
      .unwrap(),
  )
  .unwrap()
}

#[test]
fn queue_workload_keeps_the_tree_absent_until_a_rank_query() {
  let f = fixture();
  let seed_li = scale_li(8_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  assert!(!meta.bct_enabled());
  assert!(f.tag_pair_li(meta.version, SubTag::Bct).is_empty());

  let by_score = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::NegInf,
      max: ZScoreBound::PosInf,
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(by_score.len(), 8_200);
  let popped = block_on(f.store.zpopmin(b"z", Some(1))).unwrap();
  assert_eq!(popped[0].member, b"q00000");
  let meta = f.meta(b"z").unwrap();
  assert!(!meta.bct_enabled());
  assert!(f.tag_pair_li(meta.version, SubTag::Bct).is_empty());
}

#[test]
fn rank_queries_materialize_dynamic_leaf_anchors() {
  let f = fixture();
  let seed_li = scale_li(8_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  block_on(f.store.zpopmin(b"z", Some(1))).unwrap();

  assert_eq!(
    block_on(f.store.zrank(b"z", b"q00001"))
      .unwrap()
      .unwrap()
      .rank,
    0
  );
  let meta = f.meta(b"z").unwrap();
  assert!(meta.bct_enabled());
  let tree_li = f.tag_pair_li(meta.version, SubTag::Bct);
  // 8_199 elements split into buckets of at most 4_096 rows: two full leaves
  // plus the seven remaining elements, grouped under one root anchor. Every
  // bucket spreads its count over shard delta rows keyed by element score.
  let leaf_li: Vec<_> = tree_li.iter().filter(|(key, _)| key[36] == 0).collect();
  let root_li: Vec<_> = tree_li
    .iter()
    .filter(|(key, _)| key[36] == ZSET_BCT_LEVEL_ROOT)
    .collect();
  let start_li: ihash::HashSet<u64> = leaf_li
    .iter()
    .map(|(key, _)| u64::from_be_bytes(key[37..45].try_into().unwrap()))
    .collect();
  assert_eq!(start_li.len(), 3);
  assert!(leaf_li.len() >= start_li.len());
  assert!(leaf_li.len() <= 3 * 16);
  let root_start_li: ihash::HashSet<Vec<u8>> = root_li
    .iter()
    .map(|(key, _)| key[37..key.len() - 1].to_vec())
    .collect();
  assert_eq!(root_start_li.len(), 1);
  let mut count_sum = 0_u64;
  for (_, raw) in &leaf_li {
    let count = u64::from_be_bytes(raw[8..16].try_into().unwrap());
    assert!((1..=4_096).contains(&count));
    count_sum += count;
  }
  assert_eq!(count_sum, 8_199);
  let root_cnt: u64 = root_li
    .iter()
    .map(|(_, raw)| u64::from_be_bytes(raw[8..16].try_into().unwrap()))
    .sum();
  assert_eq!(root_cnt, 8_199);

  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 8_199);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q04000"))
      .unwrap()
      .unwrap()
      .rank,
    3_999
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q08199"))
      .unwrap()
      .unwrap()
      .rank,
    8_198
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", b"q00001"))
      .unwrap()
      .unwrap()
      .rank,
    8_198
  );
  assert_eq!(
    block_on(f.store.zrange(
      b"z",
      &ZRangeBy::Index { start: 0, stop: 2 },
      ZRangeCfg::default(),
    ))
    .unwrap()
    .iter()
    .map(|item| item.member.clone())
    .collect::<Vec<_>>(),
    vec![b"q00001".to_vec(), b"q00002".to_vec(), b"q00003".to_vec()]
  );
}

#[test]
fn first_rank_query_is_exact_after_materialization() {
  let f = fixture();
  let seed_li = scale_li(8_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  assert!(!f.meta(b"z").unwrap().bct_enabled());
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q05000"))
      .unwrap()
      .unwrap()
      .rank,
    5_000
  );
  assert!(f.meta(b"z").unwrap().bct_enabled());
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q05000"))
      .unwrap()
      .unwrap()
      .rank,
    5_000
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q08199"))
      .unwrap()
      .unwrap()
      .rank,
    8_199
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", b"q05000"))
      .unwrap()
      .unwrap()
      .rank,
    3_199
  );
}

#[test]
fn rank_trim_materializes_and_keeps_counts_exact() {
  let f = fixture();
  let seed_li = scale_li(8_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z", 100, 199)).unwrap(),
    100
  );
  assert!(f.meta(b"z").unwrap().bct_enabled());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 8_100);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q00099"))
      .unwrap()
      .unwrap()
      .rank,
    99
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q00200"))
      .unwrap()
      .unwrap()
      .rank,
    100
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q08199"))
      .unwrap()
      .unwrap()
      .rank,
    8_099
  );
  assert_eq!(
    block_on(f.store.zrem(b"z", &[b"q00200".to_vec()])).unwrap(),
    1
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q00201"))
      .unwrap()
      .unwrap()
      .rank,
    100
  );
}

#[test]
fn rank_stays_exact_across_add_update_remove_and_pop() {
  let f = fixture();
  let seed_li = scale_li(8_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  block_on(f.store.zpopmin(b"z", Some(1))).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q00001"))
      .unwrap()
      .unwrap()
      .rank,
    0
  );

  assert_eq!(
    block_on(f.store.zincrby(b"z", b"q00001", 100_000.0)).unwrap(),
    100_001.0
  );
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(5_000.5, b"q99999".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(
    block_on(f.store.zrem(b"z", &[b"q04000".to_vec()])).unwrap(),
    1
  );
  let popped = block_on(f.store.zpopmin(b"z", Some(1))).unwrap();
  assert_eq!(popped[0].member, b"q00002");
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 8_198);

  let mut expected: Vec<ZItem> = (1..8_200)
    .filter(|idx| *idx != 1 && *idx != 4_000 && *idx != 2)
    .map(|idx| ZItem::new(idx as f64, format!("q{idx:05}").into_bytes()))
    .collect();
  expected.push(ZItem::new(100_001.0, b"q00001".to_vec()));
  expected.push(ZItem::new(5_000.5, b"q99999".to_vec()));
  let sample_li: [&[u8]; 6] = [
    b"q00001", b"q00003", b"q04001", b"q05001", b"q08199", b"q99999",
  ];
  let card = block_on(f.store.zcard(b"z")).unwrap();
  for member in sample_li {
    let expected_rank = rank_of(&mut expected.clone(), member);
    let outcome = block_on(f.store.zrank(b"z", member)).unwrap().unwrap();
    assert_eq!(
      outcome.rank, expected_rank,
      "ascending rank of {:?}",
      member
    );
    let rev = block_on(f.store.zrevrank(b"z", member)).unwrap().unwrap();
    assert_eq!(
      rev.rank,
      card - 1 - expected_rank,
      "descending rank of {:?}",
      member
    );
  }

  let meta = f.meta(b"z").unwrap();
  assert!(meta.bct_enabled());
  let drained = {
    assert_eq!(block_on(f.store.del(&[b"z".to_vec()])).unwrap(), 1);
    drain_all(&f.store)
  };
  assert_eq!(drained.task_cnt, 1);
  assert!(f.tag_pair_li(meta.version, SubTag::Bct).is_empty());
  assert!(f.tag_pair_li(meta.version, SubTag::Index).is_empty());
}

#[test]
fn rank_trim_keeps_partial_bucket_counts_exact() {
  let f = fixture();
  let mut seed_li: Vec<ZItem> = (0..4_100)
    .map(|idx| ZItem::new(0.0, format!("a{idx:05}").into_bytes()))
    .collect();
  seed_li.extend((0..4_100).map(|idx| ZItem::new(1_000.0, format!("b{idx:05}").into_bytes())));
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();

  // Rank 16..31 removes a00016..a00031 only: every touched (level, bucket,
  // shard) row still holds many other members of the same score bucket.
  assert_eq!(block_on(f.store.zremrangebyrank(b"z", 16, 31)).unwrap(), 16);
  assert!(f.meta(b"z").unwrap().bct_enabled());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 8_184);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"a00015"))
      .unwrap()
      .unwrap()
      .rank,
    15
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"a00032"))
      .unwrap()
      .unwrap()
      .rank,
    16
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"b00000"))
      .unwrap()
      .unwrap()
      .rank,
    4_084
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"b02000"))
      .unwrap()
      .unwrap()
      .rank,
    6_084
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", b"b02000"))
      .unwrap()
      .unwrap()
      .rank,
    2_099
  );
  let page_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: 4_080,
      stop: 4_088,
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let member_li: Vec<&[u8]> = page_li.iter().map(|item| item.member.as_slice()).collect();
  assert_eq!(
    member_li,
    vec![
      b"a04096".as_slice(),
      b"a04097",
      b"a04098",
      b"a04099",
      b"b00000",
      b"b00001",
      b"b00002",
      b"b00003",
      b"b00004",
    ]
  );
}

#[test]
fn rebalance_keeps_splitting_an_oversized_left_half() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
  block_on(f.store.zrank(b"z", b"q00000")).unwrap();
  assert!(f.meta(b"z").unwrap().bct_enabled());

  // Nine thousand distinct scores inside the first bucket push it past
  // `2 * ZSET_BCT_LEAF_MAX`; one median split still leaves an oversized left
  // half that must keep splitting before the pass advances.
  let extra_li: Vec<ZItem> = (0..9_000)
    .map(|idx| {
      ZItem::new(
        f64::from(idx + 1) / 10_000.0,
        format!("x{idx:05}").into_bytes(),
      )
    })
    .collect();
  block_on(f.store.zadd(b"z", &extra_li, ZAddCfg::default())).unwrap();

  let meta = f.meta(b"z").unwrap();
  let tree_li = f.tag_pair_li(meta.version, SubTag::Bct);
  let mut count_sum = 0_u64;
  for (key, raw) in &tree_li {
    if key[36] != 0 {
      continue;
    }
    let count = u64::from_be_bytes(raw[8..16].try_into().unwrap());
    assert!(
      count <= ZSET_BCT_LEAF_MAX,
      "leaf still holds {count} elements"
    );
    count_sum += count;
  }
  assert_eq!(count_sum, 8_200 + 9_000);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 8_200 + 9_000);
}

#[test]
fn rebalance_merges_a_small_tail_into_its_left_neighbour() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
  block_on(f.store.zrank(b"z", b"q00000")).unwrap();

  // Leave 296 rows in each of the first two buckets; the third bucket keeps the
  // eight remaining rows. A left merge folds the tail into the first bucket.
  let drop_a: Vec<Vec<u8>> = (0..3_800)
    .map(|idx| format!("q{idx:05}").into_bytes())
    .collect();
  assert_eq!(block_on(f.store.zrem(b"z", &drop_a)).unwrap(), 3_800);
  let drop_b: Vec<Vec<u8>> = (4_096..7_896)
    .map(|idx| format!("q{idx:05}").into_bytes())
    .collect();
  assert_eq!(block_on(f.store.zrem(b"z", &drop_b)).unwrap(), 3_800);

  let meta = f.meta(b"z").unwrap();
  let tree_li = f.tag_pair_li(meta.version, SubTag::Bct);
  let leaf_li: Vec<_> = tree_li.iter().filter(|(key, _)| key[36] == 0).collect();
  // The merge folds every surviving element into one bucket whose count is
  // spread over at most one shard row per shard.
  let start_li: ihash::HashSet<u64> = leaf_li
    .iter()
    .map(|(key, _)| u64::from_be_bytes(key[37..45].try_into().unwrap()))
    .collect();
  assert_eq!(start_li.len(), 1);
  let count: u64 = leaf_li
    .iter()
    .map(|(_, raw)| u64::from_be_bytes(raw[8..16].try_into().unwrap()))
    .sum();
  assert_eq!(count, 600);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 600);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q07900"))
      .unwrap()
      .unwrap()
      .rank,
    300
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q08199"))
      .unwrap()
      .unwrap()
      .rank,
    599
  );
}

fn hold_meta_lock(f: &Fixture) -> TiKvTxn<MockTiKvClient> {
  let codec = f.cluster.codec("anydb").unwrap();
  let guard_key = meta_key(org(), phys(), b"z");
  let mut guard = block_on(begin_mock(
    f.cluster.clone(),
    codec,
    TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::new()
    },
    TimeoutBudget::empty(),
  ))
  .unwrap();
  guard.ensure_primary(&guard_key);
  block_on(guard.lock(&[guard_key], false)).unwrap();
  guard
}

#[test]
fn delayed_queue_zadd_keeps_tree_absent() {
  let f = fixture();
  let base = 1_700_000_000_000_f64;
  let cnt = usize::try_from(ZSET_BCT_MIN_CARD).unwrap() + 64;
  let item_li: Vec<ZItem> = (0..cnt)
    .map(|idx| ZItem::new(base + idx as f64, format!("job{idx:05}").into_bytes()))
    .collect();
  block_on(f.store.zadd(b"delayed", &item_li, ZAddCfg::default())).unwrap();
  let assert_absent = |stage: &str| {
    let meta = f.meta(b"delayed").unwrap();
    assert!(
      !meta.bct_enabled(),
      "delayed ZADD pattern materialized the BCT tree at {stage}"
    );
    assert!(
      f.tag_pair_li(meta.version, SubTag::Bct).is_empty(),
      "delayed ZADD pattern wrote BCT anchors at {stage}"
    );
  };
  assert_absent("initial enqueue");

  // BullMQ promotes due delayed jobs with a score range ending at the wall
  // clock, which never needs a rank seek.
  let due = block_on(f.store.zrange(
    b"delayed",
    &ZRangeBy::Score {
      min: ZScoreBound::NegInf,
      max: ZScoreBound::Incl(base + 99.0),
    },
    ZRangeCfg {
      limit: Some((0, 100)),
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(due.len(), 100);
  assert_absent("promotion range");

  // `changeDelay` re-adds an existing member with a later timestamp.
  let outcome = block_on(f.store.zadd(
    b"delayed",
    &[ZItem::new(base + 9_000.0, b"job00000".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(outcome.added, 0);
  assert_eq!(outcome.changed, 1);
  assert_absent("delay change");

  assert_eq!(
    block_on(f.store.zremrangebyscore(
      b"delayed",
      ZScoreBound::NegInf,
      ZScoreBound::Incl(base + 99.0),
    ))
    .unwrap(),
    99
  );
  let popped = block_on(f.store.zpopmin(b"delayed", Some(1))).unwrap();
  assert_eq!(popped[0].member, b"job00100");
  assert_absent("remove and pop");
  assert_eq!(
    block_on(f.store.zcard(b"delayed")).unwrap(),
    u64::try_from(cnt).unwrap() - 100
  );
}

#[test]
fn bct_enabled_writes_still_share_the_metadata_lock() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &scale_li(8_200), ZAddCfg::default())).unwrap();
  // Materialize the BCT tree, so later writes take the large-container path.
  block_on(f.store.zrank(b"z", b"q00001")).unwrap();
  assert!(f.meta(b"z").unwrap().bct_enabled());

  let guard = hold_meta_lock(&f);
  assert!(matches!(
    block_on(f.store.zadd(
      b"z",
      &[ZItem::new(9_000.0, b"fresh".to_vec())],
      ZAddCfg::default(),
    )),
    Err(Error::Kv(KvError::Conflict))
  ));
  assert!(matches!(
    block_on(f.store.zrem(b"z", &[b"q00001".to_vec()])),
    Err(Error::Kv(KvError::Conflict))
  ));
  block_on(guard.rollback()).unwrap();

  assert_eq!(
    block_on(f.store.zadd(
      b"z",
      &[ZItem::new(9_000.0, b"fresh".to_vec())],
      ZAddCfg::default(),
    ))
    .unwrap()
    .added,
    1
  );
}

#[test]
fn external_writes_conflict_with_uncommitted_materialization() {
  let f = fixture();
  let seed_li = scale_li(8_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  assert!(!f.meta(b"z").unwrap().bct_enabled());

  // An uncommitted materialization holds the metadata row exclusively.
  let guard = hold_meta_lock(&f);
  let zadd_out = block_on(f.store.zadd(
    b"z",
    &[ZItem::new(9_000.0, b"fresh".to_vec())],
    ZAddCfg::default(),
  ));
  assert!(matches!(zadd_out, Err(Error::Kv(KvError::Conflict))));
  block_on(guard.rollback()).unwrap();
  let out = block_on(f.store.zadd(
    b"z",
    &[ZItem::new(9_000.0, b"fresh".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(out.added, 1);

  let guard = hold_meta_lock(&f);
  assert!(matches!(
    block_on(f.store.zrem(b"z", &[b"q00000".to_vec()])),
    Err(Error::Kv(KvError::Conflict))
  ));
  block_on(guard.rollback()).unwrap();
  assert_eq!(
    block_on(f.store.zrem(b"z", &[b"q00000".to_vec()])).unwrap(),
    1
  );

  // Materializing after the retry must produce an exact tree.
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q00001"))
      .unwrap()
      .unwrap()
      .rank,
    0
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q05000"))
      .unwrap()
      .unwrap()
      .rank,
    4_999
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"fresh"))
      .unwrap()
      .unwrap()
      .rank,
    8_199
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", b"q00001"))
      .unwrap()
      .unwrap()
      .rank,
    8_199
  );
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 8_200);
}

#[test]
fn zrange_and_zrank_inline_and_indexed_use_single_tso_and_single_meta_read() {
  use core::cell::Cell;
  use std::rc::Rc;

  use anydb_kv::{GetReq, KvClient, KvResult};
  use anydb_kv_mock::{MockCluster, ValueLi};
  use anydb_valkey_store::ValkeyKeyspace;

  use crate::support::{KvClientHook, ProxyKvClient};

  #[derive(Default)]
  struct RpcMetrics {
    tso_cnt: Cell<u64>,
    meta_read_cnt: Cell<u64>,
  }

  #[derive(Clone)]
  struct CountingStoreHook {
    target_meta: Vec<u8>,
    metrics: Rc<RpcMetrics>,
  }

  impl KvClientHook for CountingStoreHook {
    async fn on_tso(&self, inner: &MockTiKvClient) -> KvResult<u64> {
      self.metrics.tso_cnt.set(self.metrics.tso_cnt.get() + 1);
      inner.tso().await
    }

    async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
      let hits = req
        .key_li
        .iter()
        .filter(|key| **key == self.target_meta)
        .count() as u64;
      self
        .metrics
        .meta_read_cnt
        .set(self.metrics.meta_read_cnt.get() + hits);
      inner.get(req).await
    }
  }

  let fixture_for = |key: &[u8]| {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let target_meta = meta_key(org(), phys(), key);
    let metrics = Rc::new(RpcMetrics::default());
    let client = ProxyKvClient::new(
      MockTiKvClient::new(cluster, codec),
      CountingStoreHook {
        target_meta,
        metrics: Rc::clone(&metrics),
      },
    );
    let store = ValkeyStore::new(client, keyspace, org(), db()).unwrap();
    (store, metrics)
  };

  let reset = |metrics: &RpcMetrics| {
    metrics.tso_cnt.set(0);
    metrics.meta_read_cnt.set(0);
  };

  // 1. Inline ZSet: ZRANGE and ZRANK must each use 1 TSO and 1 meta read.
  {
    let (store, metrics) = fixture_for(b"z_inline");
    block_on(store.zadd(b"z_inline", &scale_li(8), ZAddCfg::default())).unwrap();

    reset(&metrics);
    let out = block_on(store.zrange(
      b"z_inline",
      &ZRangeBy::Index { start: 0, stop: 3 },
      ZRangeCfg::default(),
    ))
    .unwrap();
    assert_eq!(out.len(), 4);
    assert_eq!(metrics.tso_cnt.get(), 1);
    assert_eq!(metrics.meta_read_cnt.get(), 1);

    reset(&metrics);
    let rank = block_on(store.zrank(b"z_inline", b"q00005"))
      .unwrap()
      .unwrap();
    assert_eq!(rank.rank, 5);
    assert_eq!(metrics.tso_cnt.get(), 1);
    assert_eq!(metrics.meta_read_cnt.get(), 1);
  }

  // 2. External already-BCT-indexed ZSet: ZRANGE and ZRANK must each use 1 TSO and 1 meta read.
  {
    let (store, metrics) = fixture_for(b"z_bct");
    block_on(store.zadd(
      b"z_bct",
      &scale_li(ZSET_BCT_MIN_CARD as usize + 50),
      ZAddCfg::default(),
    ))
    .unwrap();
    // Cold rank materializes the BCT index once.
    assert_eq!(
      block_on(store.zrank(b"z_bct", b"q00100"))
        .unwrap()
        .unwrap()
        .rank,
      100
    );

    reset(&metrics);
    let out = block_on(store.zrange(
      b"z_bct",
      &ZRangeBy::Index {
        start: 10,
        stop: 20,
      },
      ZRangeCfg::default(),
    ))
    .unwrap();
    assert_eq!(out.len(), 11);
    assert_eq!(metrics.tso_cnt.get(), 1);
    assert_eq!(metrics.meta_read_cnt.get(), 1);

    reset(&metrics);
    let rank = block_on(store.zrank(b"z_bct", b"q05000")).unwrap().unwrap();
    assert_eq!(rank.rank, 5_000);
    assert_eq!(metrics.tso_cnt.get(), 1);
    assert_eq!(metrics.meta_read_cnt.get(), 1);
  }
}
