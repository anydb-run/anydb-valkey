//! Multi-level BCT regression at a synthetic hundred-million-element scale.
//!
//! Writing one index row per element is not feasible in a unit test, but the
//! rank path only reads the top level, one bounded group per level and the leaf
//! bucket that contains the target. The test therefore seeds a real three-level
//! anchor directory for a 120-million-element set and keeps a single real index
//! bucket, which exercises exactly the rows a rank query touches.

use anydb_valkey_store::{
  Error, SubTag, ZAddCfg, ZItem, ZRangeBy, ZRangeCfg, ZSET_BCT_ROOT_FANOUT, ZSET_ENC_EXTERNAL,
  encode_meta, meta_key, zset_bct_entry_key, zset_bct_key, zset_bct_order_key, zset_data_key,
  zset_index_key, zset_meta_empty, zset_sortable_encode,
};

use super::fixture::{Fixture, block_on, fixture, org, phys};

fn encode_cell(count: u64, byte_cnt: u64) -> [u8; 16] {
  let mut raw = [0_u8; 16];
  raw[..8].copy_from_slice(&byte_cnt.to_be_bytes());
  raw[8..].copy_from_slice(&count.to_be_bytes());
  raw
}

#[test]
fn rank_seek_reads_a_root_level_of_a_hundred_million_element_tree() {
  const LEAF_CNT: u64 = 30_000;
  const LEAF_CAP: u64 = 4_000;
  let f = fixture();
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(0.0, b"seed".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let mut meta = f.meta(b"z").unwrap();
  meta.encoding = ZSET_ENC_EXTERNAL;
  meta.set_bct_enabled(true);
  meta.exact_len = i64::try_from(LEAF_CNT * LEAF_CAP).unwrap();

  let total = LEAF_CNT * LEAF_CAP;
  let target_leaf = LEAF_CNT - 1;
  let target_score = 2.0_f64;
  let target_sortable = zset_sortable_encode(target_score);
  let target = b"target".to_vec();
  let fanout = usize::try_from(ZSET_BCT_ROOT_FANOUT).unwrap();
  let mut txn = block_on(f.store.begin_txn()).unwrap();
  let leaf_sortable = zset_sortable_encode(1.0);
  let mut child_li: Vec<(Vec<u8>, u64)> = Vec::with_capacity(usize::try_from(LEAF_CNT).unwrap());
  for idx in 0..LEAF_CNT {
    let member = format!("leaf{idx:07}").into_bytes();
    let order_key = zset_bct_order_key(leaf_sortable, &member);
    let anchor = zset_bct_entry_key(org(), phys(), meta.version, 0, &order_key, 0);
    txn
      .put(&anchor, &encode_cell(LEAF_CAP, LEAF_CAP * 16))
      .unwrap();
    child_li.push((order_key, LEAF_CAP));
  }
  let mut level = 1_u8;
  let mut node_cnt_li: Vec<usize> = Vec::new();
  node_cnt_li.push(usize::try_from(LEAF_CNT).unwrap());
  let top = loop {
    let mut parent_li: Vec<(Vec<u8>, u64)> = Vec::new();
    for chunk in child_li.chunks(fanout) {
      let first = chunk.first().unwrap().0.clone();
      let cnt: u64 = chunk.iter().map(|(_, count)| *count).sum();
      let anchor = zset_bct_entry_key(org(), phys(), meta.version, level, &first, 0);
      txn.put(&anchor, &encode_cell(cnt, cnt * 16)).unwrap();
      parent_li.push((first, cnt));
    }
    node_cnt_li.push(parent_li.len());
    if parent_li.len() <= 1 {
      break level;
    }
    child_li = parent_li;
    level += 1;
  };
  let mut header = [0_u8; 16];
  header[..8].copy_from_slice(&LEAF_CNT.to_be_bytes());
  header[8..].copy_from_slice(&u64::from(top).to_be_bytes());
  meta.ext_header = header.to_vec();
  txn
    .put(&meta_key(org(), phys(), b"z"), &encode_meta(&meta).unwrap())
    .unwrap();
  let index = zset_index_key(org(), phys(), meta.version, target_sortable, &target);
  txn.put(&index, &[]).unwrap();
  let data = zset_data_key(org(), phys(), meta.version, &target);
  txn.put(&data, &target_score.to_le_bytes()).unwrap();
  block_on(txn.commit()).unwrap();

  let bct_li = f.tag_pair_li(meta.version, SubTag::Bct);
  assert_eq!(top, 3, "30000 leaves need three directory levels");
  assert_eq!(node_cnt_li, vec![30_000, 938, 30, 1]);
  assert_eq!(u64::from(top), u64::from(header_level(&f, b"z")));
  assert_eq!(node_cnt_li[usize::from(top)], 1);
  for lvl in 1..=top {
    let child_cnt = node_cnt_li[usize::from(lvl - 1)];
    let parent_cnt = node_cnt_li[usize::from(lvl)];
    assert!(
      child_cnt <= parent_cnt.saturating_mul(fanout),
      "level {lvl} breaks fanout: parent={parent_cnt} child={child_cnt}"
    );
    let row_cnt = bct_li.iter().filter(|(key, _)| key[36] == lvl).count();
    assert_eq!(row_cnt, parent_cnt, "level {lvl} anchor count");
  }
  let leaf_row_cnt = bct_li.iter().filter(|(key, _)| key[36] == 0).count();
  assert_eq!(leaf_row_cnt, usize::try_from(LEAF_CNT).unwrap());
  for lvl in 0..=top {
    let sum: u64 = bct_li
      .iter()
      .filter(|(key, _)| key[36] == lvl)
      .map(|(_, raw)| u64::from_be_bytes(raw[8..16].try_into().unwrap()))
      .sum();
    assert_eq!(sum, total, "level {lvl} count sum");
  }

  let before = f.cluster.scan_call_cnt();
  let rank = block_on(f.store.zrank(b"z", &target))
    .unwrap()
    .unwrap()
    .rank;
  let scan_cnt = f.cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(rank, target_leaf * LEAF_CAP);
  assert_eq!(rank, total - LEAF_CAP);
  let scan_bound = u64::try_from(2 * (usize::from(top) + 1) + 2).unwrap();
  assert!(scan_cnt <= scan_bound, "rank scans={scan_cnt} top={top}");

  let page_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index {
      start: i64::try_from(rank).unwrap(),
      stop: i64::try_from(rank).unwrap(),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(page_li.len(), 1);
  assert_eq!(page_li[0].member, target);
}

fn header_level(f: &Fixture, key: &[u8]) -> u8 {
  let meta = f.meta(key).unwrap();
  let level = u64::from_be_bytes(meta.ext_header[8..16].try_into().unwrap());
  u8::try_from(level).unwrap()
}

#[test]
fn legacy_plain_leaf_anchor_is_rejected() {
  let f = fixture();
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(0.0, b"seed".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let mut meta = f.meta(b"z").unwrap();
  meta.encoding = ZSET_ENC_EXTERNAL;
  meta.set_bct_enabled(true);
  meta.exact_len = 1;
  meta.ext_header = zset_meta_empty();
  let sortable = zset_sortable_encode(0.0);
  let mut txn = block_on(f.store.begin_txn()).unwrap();
  txn
    .put(&meta_key(org(), phys(), b"z"), &encode_meta(&meta).unwrap())
    .unwrap();
  let old_anchor = zset_bct_key(org(), phys(), meta.version, 0, sortable);
  let mut value = [0_u8; 16];
  value[..8].copy_from_slice(&sortable.to_be_bytes());
  value[8..].copy_from_slice(&1_u64.to_be_bytes());
  txn.put(&old_anchor, &value).unwrap();
  txn
    .put(
      &zset_index_key(org(), phys(), meta.version, sortable, b"seed"),
      &[],
    )
    .unwrap();
  txn
    .put(
      &zset_data_key(org(), phys(), meta.version, b"seed"),
      &0.0_f64.to_le_bytes(),
    )
    .unwrap();
  block_on(txn.commit()).unwrap();

  let err = block_on(f.store.zrank(b"z", b"seed")).unwrap_err();
  assert!(matches!(err, Error::CorruptZSet));
}
