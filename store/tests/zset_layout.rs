use anydb_base::OrgId;
use anydb_valkey_store::{
  PhysDb, SubTag, ZSET_BCT_LEVEL_LEAF, version_key_byte, zset_bct_key, zset_data_end,
  zset_data_key, zset_data_start, zset_index_end, zset_index_key, zset_index_start,
  zset_sortable_decode, zset_sortable_encode,
};

fn org() -> OrgId {
  OrgId::new(5)
}

fn db() -> PhysDb {
  PhysDb::identity(7)
}

fn version() -> u64 {
  0x0102_0304_0506_0708
}

#[test]
fn sortable_encoding_preserves_total_order() {
  let score_li = [
    f64::NEG_INFINITY,
    -1.0e308,
    -2.5,
    -1.0,
    -f64::MIN_POSITIVE,
    -0.0,
    0.0,
    f64::MIN_POSITIVE,
    1.0,
    2.5,
    1.0e308,
    f64::INFINITY,
  ];
  for pair in score_li.windows(2) {
    let left = zset_sortable_encode(pair[0]);
    let right = zset_sortable_encode(pair[1]);
    assert!(left < right, "{:?} must sort before {:?}", pair[0], pair[1]);
  }
  for score in score_li {
    let decoded = zset_sortable_decode(zset_sortable_encode(score));
    assert_eq!(decoded.to_bits(), score.to_bits());
  }
}

#[test]
fn sortable_bytes_order_like_members() {
  let mut sortable_li: Vec<u64> = [3.0, -7.5, 0.0, 2.25, f64::INFINITY, f64::NEG_INFINITY]
    .iter()
    .map(|score| zset_sortable_encode(*score))
    .collect();
  sortable_li.sort_unstable();
  let score_li: Vec<f64> = sortable_li
    .iter()
    .map(|sortable| zset_sortable_decode(*sortable))
    .collect();
  assert_eq!(
    score_li,
    vec![f64::NEG_INFINITY, -7.5, 0.0, 2.25, 3.0, f64::INFINITY]
  );
}

#[test]
fn score_and_member_rows_share_the_versioned_layout() {
  let sortable = zset_sortable_encode(1.5);
  let data = zset_data_key(org(), db(), version(), b"member");
  assert_eq!(data[0], b'v');
  assert_eq!(&data[1..9], &5_u64.to_be_bytes());
  assert_eq!(&data[9..17], &0_u64.to_be_bytes());
  assert_eq!(data[17], 0);
  assert_eq!(&data[18..26], &7_u64.to_be_bytes());
  assert_eq!(data[26], b'V');
  assert_eq!(&data[27..35], &version_key_byte(version()).to_be_bytes());
  assert_eq!(data[35], SubTag::Data.tag());
  assert_eq!(&data[36..], b"member");

  let index = zset_index_key(org(), db(), version(), sortable, b"member");
  assert_eq!(index[35], SubTag::Index.tag());
  assert_eq!(&index[36..44], &sortable.to_be_bytes());
  assert_eq!(&index[44..], b"member");
}

#[test]
fn score_order_keys_sort_by_score_then_member() {
  let low = zset_index_key(org(), db(), version(), zset_sortable_encode(1.0), b"z");
  let high = zset_index_key(org(), db(), version(), zset_sortable_encode(2.0), b"a");
  assert!(low < high);
  let first = zset_index_key(org(), db(), version(), zset_sortable_encode(2.0), b"a");
  let second = zset_index_key(org(), db(), version(), zset_sortable_encode(2.0), b"b");
  assert!(first < second);
}

#[test]
fn family_ranges_are_disjoint_and_ordered() {
  let data_start = zset_data_start(org(), db(), version());
  let data_end = zset_data_end(org(), db(), version());
  let index_start = zset_index_start(org(), db(), version());
  let index_end = zset_index_end(org(), db(), version());
  let tree = zset_bct_key(org(), db(), version(), ZSET_BCT_LEVEL_LEAF, 0);
  assert!(data_start < data_end);
  assert!(data_end <= index_start);
  assert!(index_start < index_end);
  assert!(index_end < tree);
  assert_eq!(tree[35], SubTag::Bct.tag());
  assert_eq!(&tree[36], &ZSET_BCT_LEVEL_LEAF);
  assert_eq!(tree.len(), 36 + 9);
}

#[test]
fn tree_rows_are_ordered_by_level_and_start() {
  let first = zset_bct_key(org(), db(), version(), ZSET_BCT_LEVEL_LEAF, 0);
  let second = zset_bct_key(org(), db(), version(), ZSET_BCT_LEVEL_LEAF, 1);
  let next_level = zset_bct_key(org(), db(), version(), ZSET_BCT_LEVEL_LEAF + 1, 0);
  assert!(first < second);
  assert!(second < next_level);
}
