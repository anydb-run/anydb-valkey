//! r5v9 regressions: equal-score member split, dual limits and bounded rank.
//!
//! The tests build real trees for the 8193 same-score case and compare every
//! sampled rank and range against the reference `(score, member)` order. A
//! synthetic million-element directory proves the rank read path stays bounded
//! and changes with tree height, while a real tree proves a hot write touches
//! only its shard rows.

use anydb_valkey_store::{
  SubTag, ZAddCfg, ZItem, ZRangeBy, ZRangeCfg, ZSET_BCT_LEAF_BYTE_MAX, ZSET_BCT_LEAF_MAX,
  ZSET_BCT_LEVEL_LEAF, ZSET_BCT_LEVEL_ROOT, ZSET_ENC_EXTERNAL, ZScoreBound, encode_meta, meta_key,
  zset_bct_entry_key, zset_bct_order_key, zset_data_key, zset_index_key, zset_sortable_encode,
};
use ihash::HashMap;

use super::fixture::{Fixture, block_on, fixture, org, phys};

fn sorted_ref(mut item_li: Vec<ZItem>) -> Vec<ZItem> {
  item_li.sort_by(|left, right| {
    left
      .score
      .total_cmp(&right.score)
      .then_with(|| left.member.cmp(&right.member))
  });
  item_li
}

fn equal_item_li(cnt: usize, score: f64, prefix: &str) -> Vec<ZItem> {
  (0..cnt)
    .map(|idx| ZItem::new(score, format!("{prefix}{idx:05}").into_bytes()))
    .collect()
}

fn assert_rank_sample(f: &Fixture, key: &[u8], item_li: &[ZItem], sample_li: &[usize]) {
  let card = u64::try_from(item_li.len()).unwrap();
  for idx in sample_li {
    let item = item_li.get(*idx).unwrap();
    let outcome = block_on(f.store.zrank(key, &item.member)).unwrap().unwrap();
    assert_eq!(outcome.rank, *idx as u64, "rank of {:?}", item.member);
    let rev = block_on(f.store.zrevrank(key, &item.member))
      .unwrap()
      .unwrap();
    assert_eq!(
      rev.rank,
      card - 1 - *idx as u64,
      "revrank of {:?}",
      item.member
    );
  }
}

fn fold_leaf_map(f: &Fixture, version: u64) -> HashMap<Vec<u8>, (u64, u64)> {
  let mut out: HashMap<Vec<u8>, (u64, u64)> = HashMap::default();
  for (key, raw) in f.tag_pair_li(version, SubTag::Bct) {
    if key.get(36) != Some(&ZSET_BCT_LEVEL_LEAF) {
      continue;
    }
    let start = key[37..key.len() - 1].to_vec();
    let byte_cnt = u64::from_be_bytes(raw[..8].try_into().unwrap());
    let count = u64::from_be_bytes(raw[8..16].try_into().unwrap());
    let slot = out.entry(start).or_insert((0, 0));
    slot.0 = slot.0.saturating_add(count);
    slot.1 = slot.1.saturating_add(byte_cnt);
  }
  out
}

fn level_count_sum(f: &Fixture, version: u64, level: u8) -> u64 {
  f.tag_pair_li(version, SubTag::Bct)
    .iter()
    .filter(|(key, _)| key.get(36) == Some(&level))
    .map(|(_, raw)| u64::from_be_bytes(raw[8..16].try_into().unwrap()))
    .sum()
}

#[test]
fn equal_score_member_split_keeps_rank_and_range() {
  let f = fixture();
  let item_li = equal_item_li(8_193, 7.5, "m");
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m04096"))
      .unwrap()
      .unwrap()
      .rank,
    4_096
  );
  let version = f.version(b"z");
  assert!(f.meta(b"z").unwrap().bct_enabled());
  let leaf_map = fold_leaf_map(&f, version);
  assert!(leaf_map.len() >= 3, "equal scores split on member boundary");
  let sortable = zset_sortable_encode(7.5).to_be_bytes();
  let mut total_count = 0_u64;
  let mut total_byte_cnt = 0_u64;
  for (start, (count, byte_cnt)) in &leaf_map {
    assert_eq!(&start[..8], &sortable);
    assert!(*count <= ZSET_BCT_LEAF_MAX);
    assert!(*byte_cnt <= ZSET_BCT_LEAF_BYTE_MAX);
    total_count += *count;
    total_byte_cnt += *byte_cnt;
  }
  assert_eq!(total_count, 8_193);
  assert_eq!(total_byte_cnt, 8_193 * 14);
  assert_eq!(level_count_sum(&f, version, ZSET_BCT_LEVEL_ROOT), 8_193);
  let before = f.cluster.scan_call_cnt();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m07000"))
      .unwrap()
      .unwrap()
      .rank,
    7_000
  );
  let delta = f.cluster.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 10, "rank issued {delta} scans");
  assert_rank_sample(
    &f,
    b"z",
    &item_li,
    &[0, 1, 1_023, 1_024, 4_095, 4_096, 7_000, 8_192],
  );
  let page = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: 4_090,
      stop: 4_100,
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got: Vec<Vec<u8>> = page.into_iter().map(|item| item.member).collect();
  let expect: Vec<Vec<u8>> = item_li[4_090..=4_100]
    .iter()
    .map(|item| item.member.clone())
    .collect();
  assert_eq!(got, expect);
}

#[test]
fn equal_score_edge_member_and_score_order() {
  let f = fixture();
  let mut item_li = equal_item_li(8_300, 0.5, "f");
  let edge_li = [
    ZItem::new(f64::NEG_INFINITY, b"lo".to_vec()),
    ZItem::new(-10.0, b"".to_vec()),
    ZItem::new(-10.0, b"\x00".to_vec()),
    ZItem::new(-10.0, b"\x00\x00".to_vec()),
    ZItem::new(-10.0, b"a".to_vec()),
    ZItem::new(-10.0, b"a\x00".to_vec()),
    ZItem::new(-10.0, b"a\x00\x01".to_vec()),
    ZItem::new(-10.0, b"a\xff".to_vec()),
    ZItem::new(-0.0, b"negzero".to_vec()),
    ZItem::new(0.0, b"zero".to_vec()),
    ZItem::new(10.0, vec![b'g'; 70_000]),
    ZItem::new(10.0, b"big2".to_vec()),
    ZItem::new(f64::INFINITY, b"hi".to_vec()),
  ];
  item_li.extend(edge_li.iter().cloned());
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let ref_li = sorted_ref(item_li);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"a\x00"))
      .unwrap()
      .unwrap()
      .rank,
    5
  );
  let version = f.version(b"z");
  let leaf_map = fold_leaf_map(&f, version);
  for (count, byte_cnt) in leaf_map.values() {
    assert!(*count <= ZSET_BCT_LEAF_MAX);
    if *count > 1 {
      assert!(*byte_cnt <= ZSET_BCT_LEAF_BYTE_MAX);
    }
  }
  let sample_li: Vec<usize> = ref_li
    .iter()
    .enumerate()
    .filter(|(_, item)| item.member.len() != 70_000)
    .map(|(idx, _)| idx)
    .step_by(419)
    .collect();
  assert_rank_sample(&f, b"z", &ref_li, &sample_li);
  let huge_rank = ref_li
    .iter()
    .position(|item| item.member.len() == 70_000)
    .unwrap();
  let got = block_on(f.store.zrank(b"z", &vec![b'g'; 70_000]))
    .unwrap()
    .unwrap()
    .rank;
  assert_eq!(got, huge_rank as u64);
  let page = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::Incl(f64::INFINITY),
      max: ZScoreBound::Incl(f64::INFINITY),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(page.len(), 1);
  assert_eq!(page[0].member, b"hi");
}

#[test]
fn equal_score_add_change_delete_keep_rank() {
  let f = fixture();
  let item_li = equal_item_li(9_000, 1.0, "m");
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m00050"))
      .unwrap()
      .unwrap()
      .rank,
    50
  );
  let mut ref_li = sorted_ref(item_li.clone());
  let change_li: Vec<ZItem> = (0..80)
    .map(|idx| ZItem::new(f64::from(idx) - 40.0, format!("m{idx:05}").into_bytes()))
    .collect();
  block_on(f.store.zadd(b"z", &change_li, ZAddCfg::default())).unwrap();
  for change in &change_li {
    if let Some(slot) = ref_li.iter_mut().find(|item| item.member == change.member) {
      slot.score = change.score;
    }
  }
  ref_li = sorted_ref(ref_li);
  let drop_li: Vec<Vec<u8>> = (1_000..4_000)
    .map(|idx| format!("m{idx:05}").into_bytes())
    .collect();
  assert_eq!(block_on(f.store.zrem(b"z", &drop_li)).unwrap(), 3_000);
  ref_li.retain(|item| !drop_li.iter().any(|member| member == &item.member));
  let card = block_on(f.store.zcard(b"z")).unwrap();
  assert_eq!(card, ref_li.len() as u64);
  assert_rank_sample(
    &f,
    b"z",
    &ref_li,
    &[0, 1, 80, 1_024, 2_000, 4_000, ref_li.len() - 1],
  );
  let version = f.version(b"z");
  assert_eq!(level_count_sum(&f, version, ZSET_BCT_LEVEL_LEAF), card);
  assert_eq!(level_count_sum(&f, version, ZSET_BCT_LEVEL_ROOT), card);
  for (count, byte_cnt) in fold_leaf_map(&f, version).values() {
    assert!(*count <= ZSET_BCT_LEAF_MAX);
    assert!(*byte_cnt <= ZSET_BCT_LEAF_BYTE_MAX);
  }
  let page = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: 995,
      stop: 1_005,
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got: Vec<Vec<u8>> = page.into_iter().map(|item| item.member).collect();
  let expect: Vec<Vec<u8>> = ref_li[995..=1_005]
    .iter()
    .map(|item| item.member.clone())
    .collect();
  assert_eq!(got, expect);
}

#[test]
fn byte_limit_split_and_large_member() {
  let f = fixture();
  let item_li: Vec<ZItem> = (0..8_300)
    .map(|idx| ZItem::new(3.0, format!("longmember{idx:014}").into_bytes()))
    .collect();
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"longmember00000000000001"))
      .unwrap()
      .unwrap()
      .rank,
    1
  );
  let version = f.version(b"z");
  let leaf_map = fold_leaf_map(&f, version);
  assert!(leaf_map.len() >= 5);
  let mut total_byte_cnt = 0_u64;
  let mut saw_short_leaf = false;
  for (count, byte_cnt) in leaf_map.values() {
    assert!(*byte_cnt <= ZSET_BCT_LEAF_BYTE_MAX);
    if *count < ZSET_BCT_LEAF_MAX {
      saw_short_leaf = true;
    }
    total_byte_cnt += *byte_cnt;
  }
  assert!(saw_short_leaf);
  assert_eq!(total_byte_cnt, 8_300 * 32);
  let huge = vec![b'z'; 70_000];
  block_on(
    f.store
      .zadd(b"z", &[ZItem::new(3.0, huge.clone())], ZAddCfg::default()),
  )
  .unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", &huge)).unwrap().unwrap().rank,
    8_300
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", &huge))
      .unwrap()
      .unwrap()
      .rank,
    0
  );
  let after = fold_leaf_map(&f, version);
  let huge_leaf_li: Vec<u64> = after
    .values()
    .filter(|(count, byte_cnt)| *count == 1 && *byte_cnt > ZSET_BCT_LEAF_BYTE_MAX)
    .map(|(count, _)| *count)
    .collect();
  assert_eq!(huge_leaf_li, vec![1]);
}

#[test]
fn hot_bucket_write_updates_few_sharded_row() {
  let f = fixture();
  let item_li = equal_item_li(8_193, 7.5, "m");
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m00001"))
      .unwrap()
      .unwrap()
      .rank,
    1
  );
  let version = f.version(b"z");
  let before = f.tag_pair_li(version, SubTag::Bct);
  let root_row_cnt = before
    .iter()
    .filter(|(key, _)| key[36] == ZSET_BCT_LEVEL_ROOT)
    .count();
  assert!(root_row_cnt >= 8, "root count must be sharded");
  let before_map: HashMap<&[u8], &[u8]> = before
    .iter()
    .map(|(key, raw)| (key.as_slice(), raw.as_slice()))
    .collect();
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(7.5, b"m08193".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let after = f.tag_pair_li(version, SubTag::Bct);
  let changed = after
    .iter()
    .filter(|(key, raw)| {
      before_map
        .get(key.as_slice())
        .is_none_or(|old| *old != raw.as_slice())
    })
    .count();
  assert!(changed <= 4, "one hot write changed {changed} rows");
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m08193"))
      .unwrap()
      .unwrap()
      .rank,
    8_193
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m04096"))
      .unwrap()
      .unwrap()
      .rank,
    4_096
  );
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 8_194);
}

fn encode_cell(count: u64, byte_cnt: u64) -> [u8; 16] {
  let mut raw = [0_u8; 16];
  raw[..8].copy_from_slice(&byte_cnt.to_be_bytes());
  raw[8..].copy_from_slice(&count.to_be_bytes());
  raw
}

fn seed_synthetic_tree(f: &Fixture, leaf_cnt: u64, cap: u64) -> u64 {
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(-1.0, b"seed".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let mut meta = f.meta(b"z").unwrap();
  let version = meta.version;
  let score = 1.0_f64;
  let sortable = zset_sortable_encode(score);
  let total = leaf_cnt * cap;
  meta.encoding = ZSET_ENC_EXTERNAL;
  meta.set_bct_enabled(true);
  meta.exact_len = i64::try_from(total).unwrap();
  let mut child_li: Vec<(Vec<u8>, u64)> = Vec::new();
  let mut txn = block_on(f.store.begin_txn()).unwrap();
  for idx in 0..leaf_cnt {
    let member = format!("m{idx:07}").into_bytes();
    let order_key = zset_bct_order_key(sortable, &member);
    let key = zset_bct_entry_key(org(), phys(), version, 0, &order_key, 0);
    let raw = encode_cell(cap, cap * 16);
    txn.put(&key, &raw).unwrap();
    child_li.push((member, cap));
  }
  let mut level = 1_u8;
  let top;
  loop {
    let mut parent_li: Vec<(Vec<u8>, u64)> = Vec::new();
    for chunk in child_li.chunks(32) {
      let first = chunk[0].0.clone();
      let count: u64 = chunk.iter().map(|(_, count)| *count).sum();
      let order_key = zset_bct_order_key(sortable, &first);
      let key = zset_bct_entry_key(org(), phys(), version, level, &order_key, 0);
      let raw = encode_cell(count, count * 16);
      txn.put(&key, &raw).unwrap();
      parent_li.push((first, count));
    }
    if parent_li.len() <= 1 {
      top = level;
      break;
    }
    child_li = parent_li;
    level += 1;
  }
  let mut header = [0_u8; 16];
  header[..8].copy_from_slice(&leaf_cnt.to_be_bytes());
  header[8..].copy_from_slice(&u64::from(top).to_be_bytes());
  meta.ext_header = header.to_vec();
  txn
    .put(&meta_key(org(), phys(), b"z"), &encode_meta(&meta).unwrap())
    .unwrap();
  let target = b"z_target".to_vec();
  let index = zset_index_key(org(), phys(), version, sortable, &target);
  txn.put(&index, &[]).unwrap();
  let data = zset_data_key(org(), phys(), version, &target);
  txn.put(&data, &score.to_le_bytes()).unwrap();
  block_on(txn.commit()).unwrap();
  (leaf_cnt - 1) * cap
}

#[test]
fn rank_read_page_count_stays_bounded_and_tracks_height() {
  let flat = fixture();
  let flat_rank = seed_synthetic_tree(&flat, 245, 4_096);
  let before = flat.cluster.scan_call_cnt();
  let got = block_on(flat.store.zrank(b"z", b"z_target"))
    .unwrap()
    .unwrap()
    .rank;
  let flat_scan = flat.cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(got, flat_rank);
  assert!(flat_scan <= 8, "flat million rank scans={flat_scan}");

  let tall = fixture();
  let tall_rank = seed_synthetic_tree(&tall, 30_000, 4_096);
  let before = tall.cluster.scan_call_cnt();
  let got = block_on(tall.store.zrank(b"z", b"z_target"))
    .unwrap()
    .unwrap()
    .rank;
  let tall_scan = tall.cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(got, tall_rank);
  assert!(tall_scan <= 10, "tall rank scans={tall_scan}");
  assert!(
    tall_scan > flat_scan,
    "taller tree adds a directory level scan: flat={flat_scan} tall={tall_scan}"
  );
}

#[test]
fn same_snapshot_merge_keeps_equal_score_sum() {
  let f = fixture();
  let item_li = equal_item_li(8_193, 1.0, "m");
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m00001"))
      .unwrap()
      .unwrap()
      .rank,
    1
  );
  let mut drop_li: Vec<Vec<u8>> = (0..3_600)
    .map(|idx| format!("m{idx:05}").into_bytes())
    .collect();
  drop_li.extend((4_096..7_792).map(|idx| format!("m{idx:05}").into_bytes()));
  assert_eq!(block_on(f.store.zrem(b"z", &drop_li)).unwrap(), 7_296);
  let version = f.version(b"z");
  let card = block_on(f.store.zcard(b"z")).unwrap();
  assert_eq!(card, 897);
  let leaf_map = fold_leaf_map(&f, version);
  assert_eq!(leaf_map.len(), 1, "same pass folds every adjacent bucket");
  assert_eq!(leaf_map.values().next().unwrap().0, 897);
  assert_eq!(level_count_sum(&f, version, ZSET_BCT_LEVEL_LEAF), 897);
  assert_eq!(level_count_sum(&f, version, ZSET_BCT_LEVEL_ROOT), 897);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m03600"))
      .unwrap()
      .unwrap()
      .rank,
    0
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m07792"))
      .unwrap()
      .unwrap()
      .rank,
    496
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"m08192"))
      .unwrap()
      .unwrap()
      .rank,
    896
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", b"m03600"))
      .unwrap()
      .unwrap()
      .rank,
    896
  );
}
