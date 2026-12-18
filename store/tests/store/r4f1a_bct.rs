//! BCT correctness regressions of the r4f1a card.
//!
//! The tests build a real two-root tree and prove that a score transition
//! inside a later root group never touches the global first anchor, that a new
//! global minimum extends it exactly once, and that a hot bucket split keeps
//! every rank exact.

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  ValkeyKeyspace, ValkeyStore, ZAddCfg, ZItem, ZRangeBy, ZRangeCfg, zset_sortable_encode,
};

use super::fixture::{block_on, db, now_ms, org};

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  let store = ValkeyStore::new(client, keyspace, org(), db())
    .unwrap()
    .with_clock(now_ms);
  Fixture { store }
}

fn member(score: u64) -> Vec<u8> {
  format!("m{score}").into_bytes()
}

fn batch_zadd(store: &ValkeyStore<MockTiKvClient>, base: u64, cnt: u64) {
  let item_li: Vec<ZItem> = (base..base + cnt)
    .map(|score| ZItem::new(score as f64, member(score)))
    .collect();
  block_on(store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
}

/// Builds a set whose tree spans at least two root groups.
fn build_two_root_tree() -> Fixture {
  let fx = fixture();
  // One leaf holds at most 4096 elements and one root group covers 32 leaves,
  // so 140k distinct scores spread over at least two root groups.
  let mut base = 0_u64;
  while base < 140_000 {
    let cnt = 8_192.min(140_000 - base);
    batch_zadd(&fx.store, base, cnt);
    base += cnt;
  }
  // The first rank query materializes the tree.
  let first = block_on(fx.store.zrank(b"z", &member(0))).unwrap().unwrap();
  assert_eq!(first.rank, 0);
  fx
}

fn rank_of(fx: &Fixture, score: u64) -> u64 {
  block_on(fx.store.zrank(b"z", &member(score)))
    .unwrap()
    .unwrap()
    .rank
}

#[test]
fn local_change_inside_later_root_group_never_touches_the_first_anchor() {
  let fx = build_two_root_tree();
  let first = rank_of(&fx, 0);
  let mid = rank_of(&fx, 138_000);
  assert_eq!(first, 0);
  assert_eq!(mid, 138_000);

  // The transition stays inside the last root group, far away from the global
  // first anchor.
  block_on(fx.store.zincrby(b"z", &member(138_000), 0.5)).unwrap();
  assert_eq!(rank_of(&fx, 0), 0, "first anchor must stay exact");
  assert_eq!(rank_of(&fx, 138_000), 138_000);
  assert_eq!(rank_of(&fx, 1), 1);
  assert_eq!(rank_of(&fx, 139_999), 139_999);
  let page = block_on(fx.store.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: 4 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let expect: Vec<Vec<u8>> = (0..5).map(member).collect();
  let got: Vec<Vec<u8>> = page.into_iter().map(|item| item.member).collect();
  assert_eq!(got, expect, "seek must survive a later-group transition");
}

#[test]
fn new_global_minimum_extends_the_first_anchor_once() {
  let fx = build_two_root_tree();
  block_on(fx.store.zadd(
    b"z",
    &[ZItem::new(-1000.5, b"m_low".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(rank_of(&fx, 0), 1);
  assert_eq!(rank_of(&fx, 138_000), 138_001);
  let page = block_on(fx.store.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: 1 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(page.len(), 2);
  assert_eq!(page[0].member, b"m_low".to_vec());
  assert_eq!(page[1].member, member(0));
}

#[test]
fn hot_bucket_split_keeps_every_rank_exact() {
  let fx = build_two_root_tree();
  // 5000 extra elements land inside the first leaf, which then exceeds the
  // leaf maximum and splits at its local median during maintenance.
  for base in (0..5_000).step_by(2_500) {
    let item_li: Vec<ZItem> = (0..2_500)
      .map(|idx| {
        let score = 0.25 + (base + idx) as f64 / 10_000.0;
        ZItem::new(score, format!("f{}", base + idx).into_bytes())
      })
      .collect();
    block_on(fx.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  }
  assert_eq!(rank_of(&fx, 0), 0);
  assert_eq!(rank_of(&fx, 1), 5_001);
  assert_eq!(rank_of(&fx, 138_000), 143_000);
  // Every fractional element sits between score 0 and score 1 in score order.
  let page = block_on(fx.store.zrange(
    b"z",
    &ZRangeBy::Index { start: 1, stop: 3 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(page.len(), 3);
  for item in &page {
    let score = item.score;
    assert!(score > 0.0 && score < 1.0, "unexpected score {score}");
  }
  let rank = block_on(fx.store.zrank(b"z", b"f4999"))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(rank, 5_000, "the last fractional element is exact");
}

#[test]
fn score_move_inside_one_bucket_keeps_the_cardinality_counter() {
  let fx = build_two_root_tree();
  block_on(fx.store.zincrby(b"z", &member(50_000), 100.0)).unwrap();
  let card = block_on(fx.store.zcard(b"z")).unwrap();
  assert_eq!(card, 140_000, "card={card}");
  let score = block_on(fx.store.zscore(b"z", &member(50_000)))
    .unwrap()
    .unwrap();
  assert_eq!(score, 50_100.0);
  // The move vacates score 50000, so exactly 50099 members sort before the
  // moved one.
  assert_eq!(rank_of(&fx, 50_000), 50_099);
}

/// Sortable encoding sanity for the shard selection used by the tests.
#[test]
fn sortable_encoding_stays_monotonic_for_test_scores() {
  let low = zset_sortable_encode(0.25);
  let high = zset_sortable_encode(138_000.5);
  assert!(low < high);
}
