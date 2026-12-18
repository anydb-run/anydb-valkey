//! r5v9 review fixes: directory maintenance, legacy migration, leaf count and
//! left-half rechecks over real and seeded trees.

use core::str;

use anydb_base::xxh3_64;
use anydb_valkey_store::{
  SubTag, ZAddCfg, ZItem, ZSET_BCT_LEAF_BYTE_MAX, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEVEL_ROOT,
  ZSET_BCT_ROOT_FANOUT, ZSET_ENC_EXTERNAL, encode_meta, meta_key, zset_bct_entry_key,
  zset_bct_order_key, zset_data_key, zset_index_key, zset_sortable_encode,
};
use ihash::HashMap;

use super::fixture::{Fixture, block_on, fixture, org, phys};

const TEST_SHARD_CNT: u8 = 16;
const TEST_SHARD_CNT_USIZE: usize = TEST_SHARD_CNT as usize;

fn shard_of(sortable: u64, member: &[u8]) -> u8 {
  let score = xxh3_64(&sortable.to_be_bytes());
  let member_hash = xxh3_64(member);
  let mixed = score ^ member_hash.rotate_left(17);
  (mixed % u64::from(TEST_SHARD_CNT)) as u8
}

fn encode_cell(count: u64, byte_cnt: u64) -> [u8; 16] {
  let mut raw = [0_u8; 16];
  raw[..8].copy_from_slice(&byte_cnt.to_be_bytes());
  raw[8..].copy_from_slice(&count.to_be_bytes());
  raw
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

fn level_count_sum(f: &Fixture, version: u64, level: u8) -> u64 {
  f.tag_pair_li(version, SubTag::Bct)
    .iter()
    .filter(|(key, _)| key.get(36) == Some(&level))
    .map(|(_, raw)| u64::from_be_bytes(raw[8..16].try_into().unwrap()))
    .sum()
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

fn long_member(idx: usize) -> Vec<u8> {
  let mut member = format!("m{idx:06}").into_bytes();
  member.extend_from_slice(&[b'x'; 192]);
  member
}

#[test]
fn real_split_raises_directory_height_and_bounds_rank_scan() {
  let f = fixture();
  let item_li: Vec<ZItem> = (0..8_193)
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
  assert_eq!(header_level(&f, b"z"), 1);
  let fanout = usize::try_from(ZSET_BCT_ROOT_FANOUT).unwrap();
  let leaf_before = fold_leaf_map(&f, version).len();
  assert!(leaf_before > 1 && leaf_before <= fanout);

  let mut total = 8_193_usize;
  for _ in 0..10 {
    let batch_li: Vec<ZItem> = (0..1_000)
      .map(|offset| ZItem::new(5.0, long_member(total + offset)))
      .collect();
    total += 1_000;
    block_on(f.store.zadd(b"z", &batch_li, ZAddCfg::default())).unwrap();
    assert!(f.meta(b"z").unwrap().bct_enabled());
    if header_level(&f, b"z") >= 2 {
      break;
    }
  }
  let top = header_level(&f, b"z");
  assert!(top >= 2, "directory level did not grow: top={top}");
  for level in 0..=top {
    assert_eq!(
      level_count_sum(&f, version, level),
      u64::try_from(total).unwrap(),
      "level {level} count mismatch"
    );
  }
  for (count, byte_cnt) in fold_leaf_map(&f, version).values() {
    assert!(*count <= ZSET_BCT_LEAF_MAX);
    assert!(*byte_cnt <= ZSET_BCT_LEAF_BYTE_MAX);
  }
  let target = long_member(total - 1);
  let before = f.cluster.scan_call_cnt();
  let rank = block_on(f.store.zrank(b"z", &target))
    .unwrap()
    .unwrap()
    .rank;
  let scan_cnt = f.cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(rank, u64::try_from(total - 1).unwrap());
  assert!(
    scan_cnt <= 12,
    "rank scan = {scan_cnt} top={top} leaf = {}",
    fold_leaf_map(&f, version).len()
  );
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));

  let mut start_li: Vec<Vec<u8>> = fold_leaf_map(&f, version).keys().cloned().collect();
  start_li.sort();
  let parse_start = |order: &[u8]| -> usize {
    let start = str::from_utf8(&order[8..15]).unwrap();
    start[1..].parse::<usize>().unwrap()
  };
  let s0 = parse_start(start_li.first().unwrap());
  let s1 = parse_start(start_li.get(1).unwrap());
  let s2 = parse_start(start_li.get(2).unwrap());
  let mut drop_li = Vec::new();
  for idx in (s0 + 20)..s1 {
    drop_li.push(long_member(idx));
  }
  for idx in (s1 + 20)..s2 {
    drop_li.push(long_member(idx));
  }
  let dropped = u64::try_from(drop_li.len()).unwrap();
  assert_eq!(block_on(f.store.zrem(b"z", &drop_li)).unwrap(), dropped);
  assert_eq!(header_level(&f, b"z"), 1, "directory top must collapse");
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));
  let remaining = u64::try_from(total).unwrap() - dropped;
  assert_eq!(
    block_on(f.store.zrank(b"z", &long_member(total - 1)))
      .unwrap()
      .unwrap()
      .rank,
    remaining - 1
  );
  assert!(
    f.tag_pair_li(version, SubTag::Bct)
      .iter()
      .all(|(key, _)| key[36] <= 1)
  );
}

fn seed_small_leaf(f: &Fixture, key: &[u8], leaf_cnt: usize) -> u64 {
  let seed_score = -1.0_f64;
  let seed_member = b"seed".to_vec();
  block_on(f.store.zadd(
    key,
    &[ZItem::new(seed_score, seed_member.clone())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let mut meta = f.meta(key).unwrap();
  let version = meta.version;
  let sortable = zset_sortable_encode(0.0);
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
  let mut first_order = None;
  for idx in 0..leaf_cnt {
    let member = format!("m{idx:07}").into_bytes();
    let order_key = zset_bct_order_key(sortable, &member);
    if first_order.is_none() {
      first_order = Some(order_key.clone());
    }
    for shard in 0..4_u8 {
      let row_key = zset_bct_entry_key(org(), phys(), version, 0, &order_key, shard);
      txn.put(&row_key, &encode_cell(1, 9)).unwrap();
    }
  }
  let root_order = first_order.expect("first leaf order key");
  let root_key = zset_bct_entry_key(org(), phys(), version, ZSET_BCT_LEVEL_ROOT, &root_order, 0);
  let total = u64::try_from(leaf_cnt * 4).unwrap();
  txn.put(&root_key, &encode_cell(total, total * 9)).unwrap();
  meta.encoding = ZSET_ENC_EXTERNAL;
  meta.set_bct_enabled(true);
  meta.exact_len = i64::try_from(total).unwrap();
  let mut header = [0_u8; 16];
  header[..8].copy_from_slice(&total.to_be_bytes());
  header[8..].copy_from_slice(&1_u64.to_be_bytes());
  meta.ext_header = header.to_vec();
  txn
    .put(&meta_key(org(), phys(), key), &encode_meta(&meta).unwrap())
    .unwrap();
  block_on(txn.commit()).unwrap();
  version
}

#[test]
fn leaf_cnt_stays_exact_when_primary_write_and_sweep_are_bounded() {
  let f = fixture();
  let leaf_cnt = 300_usize;
  let _version = seed_small_leaf(&f, b"z", leaf_cnt);
  let sortable = zset_sortable_encode(0.0);
  let mut idx = 0_usize;
  let trigger = loop {
    let member = format!("t{idx:06}").into_bytes();
    if shard_of(sortable, &member) >= 4 {
      break member;
    }
    idx += 1;
  };
  block_on(
    f.store
      .zadd(b"z", &[ZItem::new(0.0, trigger)], ZAddCfg::default()),
  )
  .unwrap();
  let meta = f.meta(b"z").unwrap();
  assert!(meta.bct_enabled());
  let version = meta.version;
  let actual = leaf_row_cnt(&f, version);
  assert!(actual > 0);
  assert_eq!(header_leaf_cnt(&f, b"z"), actual);
  assert!(
    fold_leaf_map(&f, version).len() < leaf_cnt,
    "maintenance should merge offenders within budget"
  );
}

#[test]
fn split_rechecks_and_merges_an_undersized_left_half() {
  let f = fixture();
  let score = 0.0_f64;
  let sortable = zset_sortable_encode(score);
  let member_a = b"a".to_vec();
  let member_b = b"b".to_vec();
  let member_c = vec![b'c'; 70_000];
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
  let order_a = zset_bct_order_key(sortable, &member_a);
  let order_b = zset_bct_order_key(sortable, &member_b);
  let order_c = zset_bct_order_key(sortable, &member_c);
  let weight_a = u64::try_from(member_a.len() + 8).unwrap();
  let weight_b = u64::try_from(member_b.len() + 8).unwrap();
  let weight_c = u64::try_from(member_c.len() + 8).unwrap();
  let mut leaf_a = [0_u32; TEST_SHARD_CNT_USIZE];
  leaf_a[usize::from(shard_of(sortable, &member_a))] += 1;
  let mut leaf_b = [0_u32; TEST_SHARD_CNT_USIZE];
  leaf_b[usize::from(shard_of(sortable, &member_b))] += 1;
  leaf_b[usize::from(shard_of(sortable, &member_c))] += 1;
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
  let leaf_row_total = u64::try_from(
    leaf_a.iter().filter(|cnt| **cnt > 0).count() + leaf_b.iter().filter(|cnt| **cnt > 0).count(),
  )
  .unwrap();
  for (shard, cnt) in leaf_a.iter().enumerate() {
    if *cnt > 0 {
      let key = zset_bct_entry_key(org(), phys(), version, 0, &order_a, shard as u8);
      txn
        .put(&key, &encode_cell(u64::from(*cnt), weight_a))
        .unwrap();
    }
  }
  for (shard, cnt) in leaf_b.iter().enumerate() {
    if *cnt > 0 {
      let key = zset_bct_entry_key(org(), phys(), version, 0, &order_b, shard as u8);
      let mut byte_cnt = 0_u64;
      if shard == usize::from(shard_of(sortable, &member_b)) {
        byte_cnt = byte_cnt.saturating_add(weight_b);
      }
      if shard == usize::from(shard_of(sortable, &member_c)) {
        byte_cnt = byte_cnt.saturating_add(weight_c);
      }
      txn
        .put(&key, &encode_cell(u64::from(*cnt), byte_cnt))
        .unwrap();
    }
  }
  let mut root_cell: HashMap<u8, (u64, u64)> = HashMap::default();
  for (shard, cnt) in leaf_a.iter().enumerate() {
    if *cnt > 0 {
      let slot = root_cell.entry(shard as u8).or_insert((0, 0));
      slot.0 += u64::from(*cnt);
      slot.1 += weight_a;
    }
  }
  let shard_b = shard_of(sortable, &member_b);
  let shard_c = shard_of(sortable, &member_c);
  let slot = root_cell.entry(shard_b).or_insert((0, 0));
  slot.0 += 1;
  slot.1 += weight_b;
  let slot = root_cell.entry(shard_c).or_insert((0, 0));
  slot.0 += 1;
  slot.1 += weight_c;
  for (shard, (cnt, byte_cnt)) in root_cell {
    let key = zset_bct_entry_key(org(), phys(), version, ZSET_BCT_LEVEL_ROOT, &order_a, shard);
    txn.put(&key, &encode_cell(cnt, byte_cnt)).unwrap();
  }
  for member in [&member_a, &member_b, &member_c] {
    let index = zset_index_key(org(), phys(), version, sortable, member);
    txn.put(&index, &[]).unwrap();
    let data = zset_data_key(org(), phys(), version, member);
    txn.put(&data, &score.to_le_bytes()).unwrap();
  }
  meta.encoding = ZSET_ENC_EXTERNAL;
  meta.set_bct_enabled(true);
  meta.exact_len = 3;
  let mut header = [0_u8; 16];
  header[..8].copy_from_slice(&leaf_row_total.to_be_bytes());
  header[8..].copy_from_slice(&1_u64.to_be_bytes());
  meta.ext_header = header.to_vec();
  txn
    .put(&meta_key(org(), phys(), b"z"), &encode_meta(&meta).unwrap())
    .unwrap();
  block_on(txn.commit()).unwrap();

  let member_d = b"d".to_vec();
  block_on(
    f.store
      .zadd(b"z", &[ZItem::new(score, member_d)], ZAddCfg::default()),
  )
  .unwrap();
  let leaf_map = fold_leaf_map(&f, version);
  assert!(
    !leaf_map.contains_key(&order_b),
    "undersized left half must be requeued and merged"
  );
  assert_eq!(leaf_map.get(&order_a), Some(&(2, weight_a + weight_b)));
  assert_eq!(leaf_map.get(&order_c), Some(&(1, weight_c)));
  assert!(f.meta(b"z").unwrap().bct_enabled());
  assert_eq!(
    block_on(f.store.zrank(b"z", b"b")).unwrap().unwrap().rank,
    1
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", &member_c))
      .unwrap()
      .unwrap()
      .rank,
    2
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"d")).unwrap().unwrap().rank,
    3
  );
  assert_eq!(header_leaf_cnt(&f, b"z"), leaf_row_cnt(&f, version));
}
