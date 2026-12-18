//! BCT correctness regressions of the r4f1ar card.
//!
//! The tests exercise the maintenance pass and the extend path of the sharded
//! anchor tree against raw row state: one pass that splits an oversized bucket
//! and merges the product with its undersized neighbour, a cross-group merge
//! that moves a root group start, and a new global minimum inserted after the
//! global first bucket has been emptied.

use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  SubTag, ValkeyStore, ZAddCfg, ZItem, ZRangeBy, ZRangeCfg, sub_key, version_end,
  zset_sortable_encode,
};

use super::fixture::{Fixture, block_on, fixture, org, phys};

impl Fixture {
  /// Folds the raw anchor rows of one level into one `(start, count)` per start.
  fn anchor_li(&self, version: u64, level: u8) -> Vec<(u64, u64)> {
    let begin = sub_key(org(), phys(), version, SubTag::Bct, b"");
    let end = version_end(org(), phys(), version);
    let physical_begin = self.keyspace.pack(&begin);
    let physical_end = self.keyspace.pack(&end);
    let mut out: Vec<(u64, u64)> = Vec::new();
    for (key, raw) in self.cluster.scan_range(
      &physical_begin,
      &physical_end,
      self.cluster.tso_one(),
      1_000_000,
    ) {
      let key = self.keyspace.strip(&key).unwrap();
      if key.get(35) != Some(&SubTag::Bct.tag()) || key.get(36) != Some(&level) {
        continue;
      }
      let start = u64::from_be_bytes(key[37..45].try_into().unwrap());
      let count = u64::from_be_bytes(raw[8..16].try_into().unwrap());
      match out.last_mut() {
        Some(last) if last.0 == start => last.1 += count,
        _ => out.push((start, count)),
      }
    }
    out
  }

  fn level_sum(&self, version: u64, level: u8) -> u64 {
    self
      .anchor_li(version, level)
      .iter()
      .map(|(_, count)| count)
      .sum()
  }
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

/// Builds a set whose tree spans two root groups of 32 and 3 leaves.
fn build_two_root_tree() -> Fixture {
  let fx = fixture();
  // One leaf holds at most 4096 elements and one root group covers 32 leaves,
  // so 140k distinct scores spread over two root groups.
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

/// Same-pass `split` into `merge of the product`: one write pushes the first
/// bucket past the leaf maximum and drops its neighbour below the leaf minimum,
/// so the ascending offender list makes the pass split the first bucket and
/// then merge the undersized neighbour into the split product.
#[test]
fn same_pass_split_then_merge_of_the_product_keeps_shard_rows_exact() {
  let fx = build_two_root_tree();
  assert_eq!(block_on(fx.store.zcard(b"z")).unwrap(), 140_000);
  // 3895 members of the second bucket move to distinct scores in (0, 0.5) and
  // 200 members to one shared score 0.5, so the split lands its boundary
  // between the shared run and score 1 and the product can absorb the survivor.
  let mut item_li: Vec<ZItem> = (0..3_895_usize)
    .map(|idx| ZItem::new(0.25 + idx as f64 / 20_000.0, member(4_096 + idx as u64)))
    .collect();
  item_li.extend((0..200_usize).map(|idx| ZItem::new(0.5, member(4_096 + 3_895 + idx as u64))));
  block_on(fx.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let version = fx.version(b"z");
  let card = block_on(fx.store.zcard(b"z")).unwrap();
  assert_eq!(card, 140_000);
  // The split products were staged, so merging the survivor into the product
  // kept every shard row: leaf rows and root rows fold to the exact total.
  assert_eq!(
    fx.level_sum(version, 0),
    card,
    "leaf shard rows must fold to the cardinality"
  );
  assert_eq!(
    fx.level_sum(version, 1),
    card,
    "root rows must fold to the cardinality"
  );
  // Ranks 4096..8190 hold the untouched integer members m1..m4095.
  let page = block_on(fx.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: 4_999,
      stop: 5_001,
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got: Vec<Vec<u8>> = page.into_iter().map(|item| item.member).collect();
  let expect: Vec<Vec<u8>> = (904..=906).map(member).collect();
  assert_eq!(
    got, expect,
    "seek must stay exact across the merged product"
  );
  let rank = block_on(fx.store.zrank(b"z", &member(8_192)))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(rank, 8_192);
}

/// Cross-group merge: the last leaf of the first root group drains below the
/// leaf minimum while the first leaf of the second group drains to one member,
/// so one maintenance pass merges the second group's first leaf across the
/// group boundary and the second group now starts at its second leaf. The stale
/// root row of the old group start must be deleted.
#[test]
fn cross_group_merge_leaves_one_root_row_per_group_start() {
  let fx = build_two_root_tree();
  // Leaf 31 keeps 500 members and leaf 32 keeps m135167, so both drain in one
  // write and the pass merges leaf 32 into leaf 31 across the group boundary.
  let mut drained: Vec<Vec<u8>> = (127_476..131_072).map(member).collect();
  drained.extend((131_072..135_167).map(member));
  let removed = block_on(fx.store.zrem(b"z", &drained)).unwrap();
  assert_eq!(removed, 7_691);
  assert_eq!(block_on(fx.store.zcard(b"z")).unwrap(), 132_309);
  let version = fx.version(b"z");
  let root_li = fx.anchor_li(version, 1);
  let expect = vec![
    (zset_sortable_encode(0.0), 127_477),
    (zset_sortable_encode(135_168.0), 4_832),
  ];
  assert_eq!(root_li, expect, "the old group start row must be deleted");
  // Every rank path that crosses the moved group start stays exact.
  let rank = block_on(fx.store.zrank(b"z", &member(135_168)))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(rank, 127_477);
  let rank = block_on(fx.store.zrank(b"z", &member(135_167)))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(rank, 127_476);
  let rank = block_on(fx.store.zrank(b"z", &member(139_999)))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(rank, 132_308);
}

/// New global minimum after the global first bucket has been emptied: the leaf
/// rows are gone while the first root row keeps the stale start, and the new
/// minimum must gain a bucket of its own instead of vanishing from the seek.
#[test]
fn new_global_minimum_after_the_first_bucket_vanished_stays_exact() {
  let fx = build_two_root_tree();
  let first_bucket: Vec<Vec<u8>> = (0..4_096).map(member).collect();
  let removed = block_on(fx.store.zrem(b"z", &first_bucket)).unwrap();
  assert_eq!(removed, 4_096);
  assert_eq!(block_on(fx.store.zcard(b"z")).unwrap(), 135_904);
  block_on(fx.store.zadd(
    b"z",
    &[ZItem::new(-1000.5, b"m_low".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(block_on(fx.store.zcard(b"z")).unwrap(), 135_905);
  let version = fx.version(b"z");
  // The first root row moved down to the new minimum and no stale row remains.
  let root_li = fx.anchor_li(version, 1);
  let expect = vec![
    (zset_sortable_encode(-1000.5), 126_977),
    (zset_sortable_encode(131_072.0), 8_928),
  ];
  assert_eq!(root_li, expect, "the first root start must move down once");
  assert_eq!(fx.level_sum(version, 0), 135_905);
  let page = block_on(fx.store.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: 3 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got: Vec<Vec<u8>> = page.into_iter().map(|item| item.member).collect();
  assert_eq!(got[0], b"m_low".to_vec(), "the new minimum must own rank 0");
  assert_eq!(got[1], member(4_096));
  assert_eq!(got[2], member(4_097));
  assert_eq!(got[3], member(4_098));
  let rank = block_on(fx.store.zrank(b"z", b"m_low"))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(rank, 0);
  let rank = block_on(fx.store.zrank(b"z", &member(4_096)))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(rank, 1);
}
