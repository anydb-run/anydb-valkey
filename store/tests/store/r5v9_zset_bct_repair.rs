//! r5v9 second review fixes: stale directory starts repaired across a leaf
//! merge, pure delete top collapse and zero tombstone takeover on split.

use core::str;

use anydb_base::xxh3_64;
use anydb_kv::{KvClient, TiKvTxn};
use anydb_valkey_store::{
  SubTag, ZAddCfg, ZItem, ZLexBound, ZRangeBy, ZRangeCfg, ZSET_BCT_LEAF_BYTE_MAX,
  ZSET_BCT_LEAF_MAX, ZSET_BCT_ROOT_FANOUT, ZSET_ENC_EXTERNAL, ZScoreBound, encode_meta, meta_key,
  zset_bct_entry_key, zset_bct_order_key, zset_data_key, zset_index_key, zset_sortable_encode,
};
use ihash::HashMap;

use super::fixture::{Fixture, block_on, fixture, org, phys};

const INITIAL_CNT: usize = 11_000;
const SHARD_CNT_USIZE: usize = 16;

type Cell = [(u64, u64); SHARD_CNT_USIZE];

fn encode_cell(count: u64, byte_cnt: u64) -> [u8; 16] {
  let mut raw = [0_u8; 16];
  raw[..8].copy_from_slice(&byte_cnt.to_be_bytes());
  raw[8..].copy_from_slice(&count.to_be_bytes());
  raw
}

fn shard_of(sortable: u64, member: &[u8]) -> usize {
  let score = xxh3_64(&sortable.to_be_bytes());
  let member_hash = xxh3_64(member);
  let mixed = score ^ member_hash.rotate_left(17);
  (mixed % u64::try_from(SHARD_CNT_USIZE).unwrap()) as usize
}

fn long_member(idx: usize) -> Vec<u8> {
  let mut member = format!("m{idx:06}").into_bytes();
  member.extend_from_slice(&[b'x'; 192]);
  member
}

fn long_member_suffix(idx: usize, suffix: u8) -> Vec<u8> {
  let mut member = format!("m{idx:06}").into_bytes();
  member.extend_from_slice(&[b'x'; 192]);
  member.push(suffix);
  member
}

fn member_idx_of_order(order: &[u8]) -> usize {
  let member = str::from_utf8(&order[8..15]).unwrap();
  member[1..].parse::<usize>().unwrap()
}

fn fold_leaf_map(f: &Fixture, version: u64) -> HashMap<Vec<u8>, (u64, u64)> {
  let mut out: HashMap<Vec<u8>, (u64, u64)> = HashMap::default();
  for (key, raw) in f.tag_pair_li(version, SubTag::Bct) {
    if key.get(36) != Some(&0) {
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

fn leaf_start_li(f: &Fixture, version: u64) -> Vec<Vec<u8>> {
  let mut start_li: Vec<Vec<u8>> = fold_leaf_map(f, version).keys().cloned().collect();
  start_li.sort();
  start_li
}

fn level_start_li(f: &Fixture, version: u64, level: u8) -> Vec<Vec<u8>> {
  let mut start_li: Vec<Vec<u8>> = f
    .tag_pair_li(version, SubTag::Bct)
    .into_iter()
    .filter(|(key, _)| key.get(36) == Some(&level))
    .map(|(key, _)| key[37..key.len() - 1].to_vec())
    .collect();
  start_li.sort();
  start_li.dedup();
  start_li
}

fn level_count_sum(f: &Fixture, version: u64, level: u8) -> u64 {
  f.tag_pair_li(version, SubTag::Bct)
    .iter()
    .filter(|(key, _)| key.get(36) == Some(&level))
    .map(|(_, raw)| u64::from_be_bytes(raw[8..16].try_into().unwrap()))
    .sum()
}

fn child_start_li(f: &Fixture, version: u64, level: u8) -> Vec<Vec<u8>> {
  if level == 0 {
    leaf_start_li(f, version)
  } else {
    level_start_li(f, version, level)
  }
}

fn assert_directory_start_exact(f: &Fixture, version: u64) {
  let top = header_level(f, b"z");
  for level in 1..=top {
    let child_li = child_start_li(f, version, level - 1);
    let node_li = level_start_li(f, version, level);
    assert!(!node_li.is_empty(), "level {level} must not be empty");
    for (idx, start) in node_li.iter().enumerate() {
      let next = node_li.get(idx + 1);
      let first = child_li
        .iter()
        .find(|child| {
          child.as_slice() >= start.as_slice()
            && next.is_none_or(|next| child.as_slice() < next.as_slice())
        })
        .unwrap_or_else(|| panic!("level {level} start has no surviving child"));
      assert_eq!(first, start, "level {level} stale directory start");
    }
  }
}

fn leaf_row_cnt(f: &Fixture, version: u64) -> u64 {
  let cnt = f
    .tag_pair_li(version, SubTag::Bct)
    .iter()
    .filter(|(key, _)| key.get(36) == Some(&0))
    .count();
  u64::try_from(cnt).unwrap()
}

fn header_leaf_cnt(f: &Fixture, key: &[u8]) -> u64 {
  let meta = f.meta(key).unwrap();
  u64::from_be_bytes(meta.ext_header[..8].try_into().unwrap())
}

fn header_level(f: &Fixture, key: &[u8]) -> u8 {
  let meta = f.meta(key).unwrap();
  let level = u64::from_be_bytes(meta.ext_header[8..16].try_into().unwrap());
  u8::try_from(level).unwrap()
}

fn build_same_score_tree(f: &Fixture) -> u64 {
  let item_li: Vec<ZItem> = (0..INITIAL_CNT)
    .map(|idx| ZItem::new(5.0, long_member(idx)))
    .collect();
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", &long_member(0)))
      .unwrap()
      .unwrap()
      .rank,
    0
  );
  let version = f.version(b"z");
  assert_eq!(header_level(f, b"z"), 2);
  version
}

#[test]
fn stale_directory_start_repairs_across_leaf_merge() {
  let f = fixture();
  let version = build_same_score_tree(&f);
  let leaf_start = leaf_start_li(&f, version);
  let level_one_start = level_start_li(&f, version, 1);
  assert_eq!(leaf_start.len(), 35);
  assert_eq!(level_one_start.len(), 2);
  let a_pos = leaf_start
    .iter()
    .position(|start| start == &level_one_start[1])
    .unwrap();
  assert_eq!(a_pos, 32);
  let idx_l = member_idx_of_order(&leaf_start[a_pos - 1]);
  let idx_a = member_idx_of_order(&leaf_start[a_pos]);
  let idx_b = member_idx_of_order(&leaf_start[a_pos + 1]);
  let idx_c = member_idx_of_order(&leaf_start[a_pos + 2]);

  let drop_l_li: Vec<Vec<u8>> = ((idx_l + 60)..idx_a).map(long_member).collect();
  assert_eq!(
    block_on(f.store.zrem(b"z", &drop_l_li)).unwrap(),
    u64::try_from(idx_a - idx_l - 60).unwrap()
  );
  let drop_a_li: Vec<Vec<u8>> = (idx_a..idx_b).map(long_member).collect();
  assert_eq!(
    block_on(f.store.zrem(b"z", &drop_a_li)).unwrap(),
    u64::try_from(idx_b - idx_a).unwrap()
  );
  let level_one_after_second = level_start_li(&f, version, 1);
  assert_eq!(level_one_after_second.len(), 2);
  assert_eq!(
    level_one_after_second[1],
    leaf_start[a_pos + 1],
    "second delete must repair the directory head without a later merge"
  );
  let drop_b_li: Vec<Vec<u8>> = ((idx_b + 10)..idx_c).map(long_member).collect();
  assert_eq!(
    block_on(f.store.zrem(b"z", &drop_b_li)).unwrap(),
    u64::try_from(idx_c - idx_b - 10).unwrap()
  );

  let leaf_map = fold_leaf_map(&f, version);
  assert_eq!(leaf_map.len(), 33);
  let left_leaf = leaf_start[a_pos - 1].clone();
  assert_eq!(
    leaf_map.get(&left_leaf),
    Some(&(70, 60 * 207 + 10 * 207)),
    "underloaded leaf must merge across the directory boundary"
  );
  let level_one_after = level_start_li(&f, version, 1);
  assert_eq!(level_one_after.len(), 2);
  assert_eq!(
    level_one_after[1],
    leaf_start[a_pos + 2],
    "directory start must follow its first surviving leaf"
  );
  assert_directory_start_exact(&f, version);
  let kept_head = idx_l + 60;
  let kept_b = 10_usize;
  let kept_tail = INITIAL_CNT - idx_c;
  let remaining = kept_head + kept_b + kept_tail;
  let remaining_member = |rank: usize| -> Vec<u8> {
    if rank < kept_head {
      long_member(rank)
    } else if rank < kept_head + kept_b {
      long_member(idx_b + (rank - kept_head))
    } else {
      long_member(idx_c + (rank - (kept_head + kept_b)))
    }
  };
  let sample_li = [
    0,
    idx_l,
    kept_head - 1,
    kept_head,
    kept_head + kept_b - 1,
    kept_head + kept_b,
    kept_head + kept_b + 100,
    remaining - 1,
  ];
  for rank in sample_li {
    let member = remaining_member(rank);
    let outcome = block_on(f.store.zrank(b"z", &member)).unwrap().unwrap();
    assert_eq!(outcome.rank, u64::try_from(rank).unwrap());
    let rev = block_on(f.store.zrevrank(b"z", &member)).unwrap().unwrap();
    assert_eq!(
      rev.rank,
      u64::try_from(remaining - 1 - rank).unwrap(),
      "revrank of rank {rank}"
    );
  }
  assert_eq!(level_count_sum(&f, version, 0), remaining as u64);
  assert_eq!(level_count_sum(&f, version, 1), remaining as u64);
  assert_eq!(level_count_sum(&f, version, 2), remaining as u64);
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));

  let page_start = idx_l + 50;
  let page_stop = idx_l + 75;
  let page_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: i64::try_from(page_start).unwrap(),
      stop: i64::try_from(page_stop).unwrap(),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got_li: Vec<Vec<u8>> = page_li.into_iter().map(|item| item.member).collect();
  let expect_li: Vec<Vec<u8>> = (page_start..=page_stop).map(remaining_member).collect();
  assert_eq!(got_li, expect_li);

  let score_page = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::Incl(5.0),
      max: ZScoreBound::Incl(5.0),
    },
    ZRangeCfg {
      limit: Some((page_start, page_stop - page_start + 1)),
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  let score_got: Vec<Vec<u8>> = score_page.into_iter().map(|item| item.member).collect();
  assert_eq!(score_got, expect_li);

  let rev_page = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::Incl(5.0),
      max: ZScoreBound::Incl(5.0),
    },
    ZRangeCfg {
      rev: true,
      limit: Some((0, 10)),
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  let rev_got: Vec<Vec<u8>> = rev_page.into_iter().map(|item| item.member).collect();
  let rev_expect: Vec<Vec<u8>> = (0..10)
    .map(|idx| remaining_member(remaining - 1 - idx))
    .collect();
  assert_eq!(rev_got, rev_expect);
}

#[test]
fn pure_delete_collapses_redundant_top_level() {
  let f = fixture();
  let version = build_same_score_tree(&f);
  let level_one_start = level_start_li(&f, version, 1);
  assert_eq!(level_one_start.len(), 2);
  let q_start = member_idx_of_order(&level_one_start[1]);
  let drop_li: Vec<Vec<u8>> = (q_start..INITIAL_CNT).map(long_member).collect();
  assert_eq!(
    block_on(f.store.zrem(b"z", &drop_li)).unwrap(),
    u64::try_from(INITIAL_CNT - q_start).unwrap()
  );
  assert_eq!(header_level(&f, b"z"), 1, "empty subtree must collapse top");
  let level_one_after = level_start_li(&f, version, 1);
  assert_eq!(level_one_after.len(), 1);
  assert!(level_start_li(&f, version, 2).is_empty());
  let leaf_map = fold_leaf_map(&f, version);
  assert_eq!(leaf_map.len(), 32);
  assert_eq!(level_count_sum(&f, version, 0), q_start as u64);
  assert_eq!(level_count_sum(&f, version, 1), q_start as u64);
  assert_eq!(level_count_sum(&f, version, 2), 0);
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));
  let last = long_member(q_start - 1);
  assert_eq!(
    block_on(f.store.zrank(b"z", &last)).unwrap().unwrap().rank,
    u64::try_from(q_start - 1).unwrap()
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", &last))
      .unwrap()
      .unwrap()
      .rank,
    0
  );
  let page_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: i64::try_from(q_start - 5).unwrap(),
      stop: i64::try_from(q_start - 1).unwrap(),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got_li: Vec<Vec<u8>> = page_li.into_iter().map(|item| item.member).collect();
  let expect_li: Vec<Vec<u8>> = ((q_start - 5)..q_start).map(long_member).collect();
  assert_eq!(got_li, expect_li);
  let score_page = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::Incl(5.0),
      max: ZScoreBound::Incl(5.0),
    },
    ZRangeCfg {
      limit: Some((q_start - 5, 5)),
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  let score_got: Vec<Vec<u8>> = score_page.into_iter().map(|item| item.member).collect();
  assert_eq!(score_got, expect_li);
}

fn cell_add(dst: &mut Cell, src: &Cell) {
  for (slot, (count, byte_cnt)) in dst.iter_mut().zip(src.iter()) {
    slot.0 = slot.0.saturating_add(*count);
    slot.1 = slot.1.saturating_add(*byte_cnt);
  }
}

fn put_node<B: KvClient>(txn: &mut TiKvTxn<B>, version: u64, level: u8, start: &[u8], cell: &Cell) {
  for (shard, (count, byte_cnt)) in cell.iter().enumerate() {
    if *count == 0 && *byte_cnt == 0 {
      continue;
    }
    let key = zset_bct_entry_key(org(), phys(), version, level, start, shard as u8);
    txn.put(&key, &encode_cell(*count, *byte_cnt)).unwrap();
  }
}

fn seed_split_collision_tree(f: &Fixture) -> u64 {
  let seed_score = -1.0_f64;
  let seed_member = b"seed".to_vec();
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(seed_score, seed_member.clone())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let mut meta = f.meta(b"z").unwrap();
  let version = meta.version;
  let sortable = zset_sortable_encode(1.0);
  let mut txn = block_on(f.store.begin_txn()).unwrap();
  txn
    .delete(&zset_data_key(org(), phys(), version, &seed_member))
    .unwrap();
  let seed_index = zset_index_key(
    org(),
    phys(),
    version,
    zset_sortable_encode(seed_score),
    &seed_member,
  );
  txn.delete(&seed_index).unwrap();
  let mut p_cell: Cell = [(0, 0); SHARD_CNT_USIZE];
  let mut p_start = Vec::new();
  let mut leaf_row_cnt = 0_u64;
  for idx in 0..32_usize {
    let member = format!("a{idx:05}").into_bytes();
    let order_key = zset_bct_order_key(sortable, &member);
    if idx == 0 {
      p_start = order_key.clone();
    }
    let (count, byte_cnt) = if idx == 0 { (10, 100) } else { (1_024, 16_384) };
    let mut cell: Cell = [(0, 0); SHARD_CNT_USIZE];
    cell[0] = (count, byte_cnt);
    put_node(&mut txn, version, 0, &order_key, &cell);
    cell_add(&mut p_cell, &cell);
    leaf_row_cnt += 1;
  }
  let mut z_cell: Cell = [(0, 0); SHARD_CNT_USIZE];
  let mut z_start = Vec::new();
  for idx in 0..4_100_usize {
    let member = format!("z{idx:05}").into_bytes();
    let order_key = zset_bct_order_key(sortable, &member);
    if idx == 0 {
      z_start = order_key;
    }
    let shard = shard_of(sortable, &member);
    let weight = u64::try_from(8 + member.len()).unwrap();
    z_cell[shard].0 = z_cell[shard].0.saturating_add(1);
    z_cell[shard].1 = z_cell[shard].1.saturating_add(weight);
    let index_key = zset_index_key(org(), phys(), version, sortable, &member);
    txn.put(&index_key, &[]).unwrap();
  }
  put_node(&mut txn, version, 0, &z_start, &z_cell);
  leaf_row_cnt += u64::try_from(
    z_cell
      .iter()
      .filter(|(count, byte_cnt)| *count != 0 || *byte_cnt != 0)
      .count(),
  )
  .unwrap();
  put_node(&mut txn, version, 1, &p_start, &p_cell);
  put_node(&mut txn, version, 1, &z_start, &z_cell);
  let mut root_cell = p_cell;
  cell_add(&mut root_cell, &z_cell);
  put_node(&mut txn, version, 2, &p_start, &root_cell);
  let total = p_cell
    .iter()
    .chain(z_cell.iter())
    .map(|(count, _)| *count)
    .sum::<u64>();
  meta.encoding = ZSET_ENC_EXTERNAL;
  meta.set_bct_enabled(true);
  meta.exact_len = i64::try_from(total).unwrap();
  let mut header = [0_u8; 16];
  header[..8].copy_from_slice(&leaf_row_cnt.to_be_bytes());
  header[8..].copy_from_slice(&2_u64.to_be_bytes());
  meta.ext_header = header.to_vec();
  txn
    .put(&meta_key(org(), phys(), b"z"), &encode_meta(&meta).unwrap())
    .unwrap();
  block_on(txn.commit()).unwrap();
  version
}

#[test]
fn split_after_merge_takes_over_zero_node_state() {
  let f = fixture();
  let version = seed_split_collision_tree(&f);
  let added_a = b"a00000x".to_vec();
  let added_z = b"z04100".to_vec();
  let out = block_on(f.store.zadd(
    b"z",
    &[
      ZItem::new(1.0, added_a.clone()),
      ZItem::new(1.0, added_z.clone()),
    ],
    ZAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(out.added, 2);
  let meta = f.meta(b"z").unwrap();
  assert!(
    meta.bct_enabled(),
    "maintenance must not quarantine the tree"
  );
  assert_eq!(header_level(&f, b"z"), 2);
  assert_eq!(level_start_li(&f, version, 1).len(), 2);
  assert_eq!(level_start_li(&f, version, 2).len(), 1);
  let total = 35_856_u64;
  for level in 0..=2_u8 {
    assert_eq!(level_count_sum(&f, version, level), total);
  }
  let leaf_map = fold_leaf_map(&f, version);
  assert_eq!(leaf_map.len(), 33);
  for (count, byte_cnt) in leaf_map.values() {
    assert!(*count <= ZSET_BCT_LEAF_MAX);
    assert!(*byte_cnt <= ZSET_BCT_LEAF_BYTE_MAX);
  }
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));
}

#[test]
fn one_zrem_emptying_two_directory_head_repairs_every_level() {
  let f = fixture();
  let version = build_same_score_tree(&f);
  let leaf_start = leaf_start_li(&f, version);
  let level_one_start = level_start_li(&f, version, 1);
  assert_eq!(leaf_start.len(), 35);
  assert_eq!(level_one_start.len(), 2);
  let idx_leaf_one = member_idx_of_order(&leaf_start[1]);
  let idx_leaf_32 = member_idx_of_order(&level_one_start[1]);
  let idx_leaf_33 = member_idx_of_order(&leaf_start[33]);
  let mut drop_li: Vec<Vec<u8>> = (0..idx_leaf_one).map(long_member).collect();
  drop_li.extend((idx_leaf_32..idx_leaf_33).map(long_member));
  assert_eq!(
    block_on(f.store.zrem(b"z", &drop_li)).unwrap(),
    u64::try_from(drop_li.len()).unwrap()
  );
  assert_eq!(header_level(&f, b"z"), 2);
  assert_directory_start_exact(&f, version);
  let leaf_after = leaf_start_li(&f, version);
  assert_eq!(leaf_after.len(), 33);
  let level_one_after = level_start_li(&f, version, 1);
  assert_eq!(
    level_one_after,
    vec![leaf_after[0].clone(), leaf_start[33].clone()]
  );
  let dropped_leaf_32 = idx_leaf_33 - idx_leaf_32;
  let remaining_cnt = INITIAL_CNT - idx_leaf_one - dropped_leaf_32;
  for original in [
    idx_leaf_one,
    idx_leaf_one + 1,
    idx_leaf_32 - 1,
    idx_leaf_33,
    INITIAL_CNT - 1,
  ] {
    let rank = if original < idx_leaf_32 {
      original - idx_leaf_one
    } else {
      original - idx_leaf_one - dropped_leaf_32
    };
    let member = long_member(original);
    assert_eq!(
      block_on(f.store.zrank(b"z", &member))
        .unwrap()
        .unwrap()
        .rank,
      u64::try_from(rank).unwrap()
    );
    assert_eq!(
      block_on(f.store.zrevrank(b"z", &member))
        .unwrap()
        .unwrap()
        .rank,
      u64::try_from(remaining_cnt - 1 - rank).unwrap()
    );
  }
  let remaining_member = |rank: usize| -> Vec<u8> {
    let original = if rank < idx_leaf_32 - idx_leaf_one {
      rank + idx_leaf_one
    } else {
      rank + idx_leaf_one + dropped_leaf_32
    };
    long_member(original)
  };
  let page_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: i64::try_from(idx_leaf_32 - idx_leaf_one - 2).unwrap(),
      stop: i64::try_from(idx_leaf_32 - idx_leaf_one + 2).unwrap(),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got_li: Vec<Vec<u8>> = page_li.into_iter().map(|item| item.member).collect();
  let expect_li: Vec<Vec<u8>> = ((idx_leaf_32 - idx_leaf_one - 2)
    ..=(idx_leaf_32 - idx_leaf_one + 2))
    .map(remaining_member)
    .collect();
  assert_eq!(got_li, expect_li);
  for level in 0..=2_u8 {
    assert_eq!(
      level_count_sum(&f, version, level),
      u64::try_from(remaining_cnt).unwrap()
    );
  }
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));
}

#[test]
fn zremrangebylex_repairs_directory_head_across_score_regions() {
  let f = fixture();
  let cluster_one = 9_900_usize;
  let cluster_two = 600_usize;
  let mut item_li: Vec<ZItem> = (0..cluster_one)
    .map(|idx| ZItem::new(1.0, long_member_suffix(idx, b'a')))
    .collect();
  item_li.extend((0..cluster_two).map(|idx| ZItem::new(2.0, long_member_suffix(idx, b'b'))));
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", &long_member_suffix(0, b'a')))
      .unwrap()
      .unwrap()
      .rank,
    0
  );
  let version = f.version(b"z");
  assert_eq!(header_level(&f, b"z"), 2);
  let leaf_start = leaf_start_li(&f, version);
  let level_one_start = level_start_li(&f, version, 1);
  assert_eq!(leaf_start.len(), 34);
  assert_eq!(level_one_start.len(), 2);
  assert_eq!(level_one_start[1], leaf_start[32]);
  let leaf_one_idx = member_idx_of_order(&leaf_start[1]);
  let min = ZLexBound::Incl(long_member_suffix(0, b'a'));
  let max = ZLexBound::Excl(long_member_suffix(leaf_one_idx, b'a'));
  assert_eq!(
    block_on(f.store.zremrangebylex(b"z", &min, &max)).unwrap(),
    u64::try_from(leaf_one_idx * 2).unwrap()
  );
  assert_directory_start_exact(&f, version);
  let remaining_one = cluster_one - leaf_one_idx;
  let remaining_two = cluster_two - leaf_one_idx;
  let remaining_cnt = remaining_one + remaining_two;
  for (member, rank) in [
    (long_member_suffix(leaf_one_idx, b'a'), 0_usize),
    (long_member_suffix(leaf_one_idx, b'b'), remaining_one),
    (long_member_suffix(cluster_one - 1, b'a'), remaining_one - 1),
    (long_member_suffix(cluster_two - 1, b'b'), remaining_cnt - 1),
  ] {
    assert_eq!(
      block_on(f.store.zrank(b"z", &member))
        .unwrap()
        .unwrap()
        .rank,
      u64::try_from(rank).unwrap()
    );
    assert_eq!(
      block_on(f.store.zrevrank(b"z", &member))
        .unwrap()
        .unwrap()
        .rank,
      u64::try_from(remaining_cnt - 1 - rank).unwrap()
    );
  }
  let page_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: i64::try_from(remaining_one - 2).unwrap(),
      stop: i64::try_from(remaining_one + 1).unwrap(),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got_li: Vec<Vec<u8>> = page_li.into_iter().map(|item| item.member).collect();
  let expect_li = vec![
    long_member_suffix(cluster_one - 2, b'a'),
    long_member_suffix(cluster_one - 1, b'a'),
    long_member_suffix(leaf_one_idx, b'b'),
    long_member_suffix(leaf_one_idx + 1, b'b'),
  ];
  assert_eq!(got_li, expect_li);
  let top = header_level(&f, b"z");
  for level in 0..=top {
    assert_eq!(
      level_count_sum(&f, version, level),
      u64::try_from(remaining_cnt).unwrap()
    );
  }
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));
}

#[test]
fn stale_directory_start_after_two_step_leaf_delete_is_repaired() {
  let f = fixture();
  let version = build_same_score_tree(&f);
  let leaf_start = leaf_start_li(&f, version);
  let level_one_start = level_start_li(&f, version, 1);
  assert_eq!(leaf_start.len(), 35);
  assert_eq!(level_one_start.len(), 2);
  let leaf_pos = 32_usize;
  assert_eq!(level_one_start[1], leaf_start[leaf_pos]);
  let idx_leaf = member_idx_of_order(&leaf_start[leaf_pos]);
  let idx_next = member_idx_of_order(&leaf_start[leaf_pos + 1]);

  // First delete only the first element of the directory head leaf. The leaf
  // keeps its anchor count above the lower bound, so its start stays the
  // deleted key instead of moving to the next surviving member.
  assert_eq!(
    block_on(f.store.zrem(b"z", &[long_member(idx_leaf)])).unwrap(),
    1
  );
  let leaf_after_first = leaf_start_li(&f, version);
  assert_eq!(leaf_after_first.len(), 35);
  assert_eq!(
    leaf_after_first[leaf_pos], leaf_start[leaf_pos],
    "leaf start must still be the deleted first key before rebalance"
  );
  assert_eq!(
    level_start_li(&f, version, 1)[1],
    leaf_start[leaf_pos],
    "directory head must still name the stale leaf start"
  );

  // Then delete the rest of that leaf together with one non-head member of an
  // earlier directory node, whose key sorts before the stale directory start.
  let idx_k = member_idx_of_order(&leaf_start[5]).saturating_add(10);
  let mut drop_li: Vec<Vec<u8>> = ((idx_leaf + 1)..idx_next).map(long_member).collect();
  drop_li.push(long_member(idx_k));
  assert_eq!(
    block_on(f.store.zrem(b"z", &drop_li)).unwrap(),
    u64::try_from(drop_li.len()).unwrap()
  );

  assert_directory_start_exact(&f, version);
  let level_one_after = level_start_li(&f, version, 1);
  assert_eq!(level_one_after[1], leaf_start[leaf_pos + 1]);
  let remaining = INITIAL_CNT - (idx_next - idx_leaf) - 1;
  let remaining_u64 = u64::try_from(remaining).unwrap();
  for level in 0..=header_level(&f, b"z") {
    assert_eq!(level_count_sum(&f, version, level), remaining_u64);
  }
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));
  let next_member = long_member(idx_next);
  assert_eq!(
    block_on(f.store.zrank(b"z", &next_member))
      .unwrap()
      .unwrap()
      .rank,
    u64::try_from(idx_leaf - 1).unwrap()
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", &next_member))
      .unwrap()
      .unwrap()
      .rank,
    remaining_u64 - u64::try_from(idx_leaf).unwrap()
  );
}

#[test]
fn batch_delete_bounds_directory_maintenance_scan() {
  let f = fixture();
  let version = build_same_score_tree(&f);
  let leaf_start = leaf_start_li(&f, version);
  assert_eq!(leaf_start.len(), 35);
  let drop_leaf_pos_li = [2_usize, 6, 10, 14, 18, 22, 26, 29, 32, 34];
  let mut drop_li: Vec<Vec<u8>> = Vec::new();
  for leaf_pos in drop_leaf_pos_li {
    let from = member_idx_of_order(&leaf_start[leaf_pos]);
    let to = leaf_start
      .get(leaf_pos + 1)
      .map_or(INITIAL_CNT, |next| member_idx_of_order(next));
    drop_li.extend((from..to).map(long_member));
  }
  let removed = u64::try_from(drop_li.len()).unwrap();
  let before = f.cluster.scan_call_cnt();
  assert_eq!(block_on(f.store.zrem(b"z", &drop_li)).unwrap(), removed);
  let scan_cnt = f.cluster.scan_call_cnt().saturating_sub(before);
  let fanout = ZSET_BCT_ROOT_FANOUT;
  assert!(
    scan_cnt <= 16 * fanout,
    "batch delete maintenance scans {scan_cnt} exceed fanout bound"
  );
  assert!(
    f.meta(b"z").unwrap().bct_enabled(),
    "bounded maintenance must not quarantine the tree"
  );
  assert_directory_start_exact(&f, version);
  let remaining = u64::try_from(INITIAL_CNT).unwrap() - removed;
  for level in 0..=header_level(&f, b"z") {
    assert_eq!(level_count_sum(&f, version, level), remaining);
  }
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));
  let last_idx = member_idx_of_order(&leaf_start[34]) - 1;
  assert_eq!(
    block_on(f.store.zrank(b"z", &long_member(last_idx)))
      .unwrap()
      .unwrap()
      .rank,
    remaining - 1
  );
}
