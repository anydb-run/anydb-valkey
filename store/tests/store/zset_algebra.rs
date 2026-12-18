use anydb_valkey_store::{
  Error, KeyValue, SetCfg, ValkeyType, ZAggregate, ZItem, ZRangeBy, ZRangeCfg,
};

use super::fixture::{block_on, item, seed, store};

fn zip(item_li: &[ZItem]) -> Vec<(Vec<u8>, f64)> {
  item_li
    .iter()
    .map(|entry| (entry.member.clone(), entry.score))
    .collect()
}

#[test]
fn union_applies_weights_and_aggregates() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1"), item(2.0, b"a2")]);
  seed(&s, b"b", &[item(3.0, b"a1"), item(4.0, b"b1")]);
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let sum = block_on(s.zunion(&key_li, &[2.0, 0.5], ZAggregate::Sum)).unwrap();
  assert_eq!(
    zip(&sum),
    vec![
      (b"b1".to_vec(), 2.0),
      (b"a1".to_vec(), 3.5),
      (b"a2".to_vec(), 4.0)
    ]
  );
  let min = block_on(s.zunion(&key_li, &[2.0, 0.5], ZAggregate::Min)).unwrap();
  assert_eq!(
    zip(&min),
    vec![
      (b"a1".to_vec(), 1.5),
      (b"b1".to_vec(), 2.0),
      (b"a2".to_vec(), 4.0)
    ]
  );
  let max = block_on(s.zunion(&key_li, &[2.0, 0.5], ZAggregate::Max)).unwrap();
  assert_eq!(
    zip(&max),
    vec![
      (b"a1".to_vec(), 2.0),
      (b"b1".to_vec(), 2.0),
      (b"a2".to_vec(), 4.0)
    ]
  );
  let default_weight = block_on(s.zunion(&key_li, &[], ZAggregate::Sum)).unwrap();
  assert_eq!(default_weight.len(), 3);
  assert!(matches!(
    block_on(s.zunion(&key_li, &[1.0], ZAggregate::Sum)),
    Err(Error::BadOption)
  ));
}

#[test]
fn intersection_and_difference_follow_membership() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1"), item(2.0, b"a2")]);
  seed(&s, b"b", &[item(3.0, b"a1"), item(4.0, b"b1")]);
  let ab = vec![b"a".to_vec(), b"b".to_vec()];
  let inter = block_on(s.zinter(&ab, &[2.0, 0.5], ZAggregate::Sum)).unwrap();
  assert_eq!(zip(&inter), vec![(b"a1".to_vec(), 3.5)]);
  let diff = block_on(s.zdiff(&ab)).unwrap();
  assert_eq!(zip(&diff), vec![(b"a2".to_vec(), 2.0)]);
  let reverse = vec![b"b".to_vec(), b"a".to_vec()];
  let reverse_diff = block_on(s.zdiff(&reverse)).unwrap();
  assert_eq!(zip(&reverse_diff), vec![(b"b1".to_vec(), 4.0)]);
  let missing = vec![b"a".to_vec(), b"absent".to_vec()];
  assert!(
    block_on(s.zinter(&missing, &[], ZAggregate::Sum))
      .unwrap()
      .is_empty()
  );
}

#[test]
fn store_forms_overwrite_a_string_destination() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1"), item(2.0, b"a2")]);
  seed(&s, b"b", &[item(3.0, b"a1"), item(4.0, b"b1")]);
  block_on(s.set(b"dst", b"plain", SetCfg::default())).unwrap();
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  assert_eq!(
    block_on(s.zunionstore(b"dst", &key_li, &[], ZAggregate::Sum)).unwrap(),
    3
  );
  assert_eq!(block_on(s.type_of(b"dst")).unwrap(), Some(ValkeyType::ZSet));
  assert_eq!(block_on(s.zcard(b"dst")).unwrap(), 3);
  assert_eq!(block_on(s.zscore(b"dst", b"a1")).unwrap(), Some(4.0));
  let external = vec![b'x'; 400];
  block_on(s.set(b"dst", &external, SetCfg::default())).unwrap();
  assert_eq!(
    block_on(s.zinterstore(b"dst", &key_li, &[1.0, 1.0], ZAggregate::Max)).unwrap(),
    1
  );
  assert_eq!(block_on(s.zscore(b"dst", b"a1")).unwrap(), Some(3.0));
}

#[test]
fn store_forms_overwrite_a_hash_destination() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1")]);
  let pair_li: Vec<KeyValue> = (0..16)
    .map(|idx| (format!("f{idx:02}").into_bytes(), b"value".to_vec()))
    .collect();
  block_on(s.hset(b"dst", &pair_li)).unwrap();
  let key_li = vec![b"a".to_vec()];
  assert_eq!(block_on(s.zdiffstore(b"dst", &key_li)).unwrap(), 1);
  assert_eq!(block_on(s.type_of(b"dst")).unwrap(), Some(ValkeyType::ZSet));
  assert_eq!(block_on(s.zcard(b"dst")).unwrap(), 1);
}

#[test]
fn empty_store_result_deletes_the_destination() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1")]);
  seed(&s, b"b", &[item(2.0, b"b1")]);
  block_on(s.set(b"dst", b"plain", SetCfg::default())).unwrap();
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  assert_eq!(
    block_on(s.zinterstore(b"dst", &key_li, &[], ZAggregate::Sum)).unwrap(),
    0
  );
  assert_eq!(block_on(s.type_of(b"dst")).unwrap(), None);
}

#[test]
fn wrong_type_is_raised_on_sources_only() {
  let s = store();
  seed(&s, b"a", &[item(1.0, b"a1")]);
  block_on(s.set(b"str", b"v", SetCfg::default())).unwrap();
  block_on(s.set(b"dst", b"plain", SetCfg::default())).unwrap();
  let key_li = vec![b"a".to_vec(), b"str".to_vec()];
  assert!(matches!(
    block_on(s.zunion(&key_li, &[], ZAggregate::Sum)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(s.zunionstore(b"dst", &key_li, &[], ZAggregate::Sum)),
    Err(Error::WrongType)
  ));
  assert_eq!(
    block_on(s.type_of(b"dst")).unwrap(),
    Some(ValkeyType::String)
  );
}

#[test]
fn intercard_counts_inline_members_against_an_external_base() {
  let s = store();
  let huge = |tag: u8| vec![tag; 22_000];
  let (a, b, c) = (huge(b'a'), huge(b'b'), huge(b'c'));
  // Three large members exceed the inline budget, so this set is external
  // with cardinality three.
  seed(
    &s,
    b"external",
    &[item(1.0, &a), item(2.0, &b), item(3.0, &c)],
  );
  // Two shared large members plus small ones stay inline with a larger
  // cardinality, so the external set becomes the streamed base.
  let mut inline_li = vec![item(1.0, &a), item(2.0, &b)];
  for idx in 0..40_u32 {
    inline_li.push(item(f64::from(idx), format!("s{idx}").as_bytes()));
  }
  seed(&s, b"inline", &inline_li);

  let key_li = vec![b"external".to_vec(), b"inline".to_vec()];
  assert_eq!(block_on(s.zcard(b"external")).unwrap(), 3);
  assert_eq!(block_on(s.zintercard(&key_li, 0)).unwrap(), 2);
  // `LIMIT` stops as soon as the requested cardinality is reached.
  assert_eq!(block_on(s.zintercard(&key_li, 1)).unwrap(), 1);

  let reverse = vec![b"inline".to_vec(), b"external".to_vec()];
  assert_eq!(block_on(s.zintercard(&reverse, 0)).unwrap(), 2);

  // Two inline sources intersect without touching a version row.
  seed(&s, b"inline2", &[item(1.0, &a), item(2.0, b"missing")]);
  let inline_key_li = vec![b"inline".to_vec(), b"inline2".to_vec()];
  assert_eq!(block_on(s.zintercard(&inline_key_li, 0)).unwrap(), 1);
}

/// Three overlapping external sources push the summed cardinality past the
/// streaming threshold, so the store pass runs the paged merge: weights,
/// `Min` and `Max` aggregation, member ordering and a missing source must all
/// match the in-memory semantics.
#[test]
fn streamed_intersect_applies_weights_aggregates_and_missing_sources() {
  let s = store();
  let seed_range = |key: &[u8], lo: usize, hi: usize, base: u32| {
    let item_li: Vec<ZItem> = (lo..hi)
      .map(|idx| {
        item(
          (base + (idx - lo) as u32) as f64,
          format!("kx{idx:04}").as_bytes(),
        )
      })
      .collect();
    seed(&s, key, &item_li);
  };
  // Source a owns kx0000..kx2499, b owns kx1000..kx3499 and c owns
  // kx1200..kx3699, so exactly kx1200..kx2499 sit in all three.
  seed_range(b"a", 0, 2_500, 100);
  seed_range(b"b", 1_000, 3_500, 200);
  seed_range(b"c", 1_200, 3_700, 10);
  let expect_li: Vec<(Vec<u8>, f64)> = (1_200_usize..2_500)
    .map(|idx| {
      let weighted_a = 2.0 * (100 + idx) as f64;
      let weighted_b = 0.5 * (idx - 800) as f64;
      let weighted_c = 1.5 * (idx - 1_190) as f64;
      (
        format!("kx{idx:04}").into_bytes(),
        weighted_a.min(weighted_b).min(weighted_c),
      )
    })
    .collect();
  assert_eq!(expect_li.len(), 1_300);
  let key_li = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
  assert_eq!(
    block_on(s.zinterstore(b"dst", &key_li, &[2.0, 0.5, 1.5], ZAggregate::Min)).unwrap(),
    1_300
  );
  let page = block_on(s.zrange(
    b"dst",
    &ZRangeBy::Index {
      start: 0,
      stop: 1_299,
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got: Vec<(Vec<u8>, f64)> = page
    .into_iter()
    .map(|item| (item.member, item.score))
    .collect();
  assert_eq!(got, expect_li, "min aggregate must match the weights");
  assert_eq!(
    block_on(s.zinterstore(b"dst", &key_li, &[2.0, 0.5, 1.5], ZAggregate::Max)).unwrap(),
    1_300
  );
  let expect_max: Vec<(Vec<u8>, f64)> = (1_200_usize..2_500)
    .map(|idx| (format!("kx{idx:04}").into_bytes(), (200 + 2 * idx) as f64))
    .collect();
  let page = block_on(s.zrange(
    b"dst",
    &ZRangeBy::Index {
      start: 0,
      stop: 1_299,
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let got: Vec<(Vec<u8>, f64)> = page
    .into_iter()
    .map(|item| (item.member, item.score))
    .collect();
  assert_eq!(got, expect_max, "max aggregate must match the weights");
  // A missing source empties the intersection and deletes the destination.
  let missing_li = vec![b"a".to_vec(), b"b".to_vec(), b"absent".to_vec()];
  assert_eq!(
    block_on(s.zinterstore(b"dst2", &missing_li, &[], ZAggregate::Sum)).unwrap(),
    0
  );
  assert_eq!(block_on(s.type_of(b"dst2")).unwrap(), None);
}
