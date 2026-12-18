use core::{slice::from_ref, str};

use anydb_base::TimeoutBudget;
use anydb_kv::{KvError, TxnCfg, TxnMode};
use anydb_kv_mock::begin_mock;
use anydb_valkey_store::{
  Error, SubTag, ZAddCfg, ZItem, ZRangeBy, ZRangeCfg, ZScoreBound, counter_shard_of,
  counter_slot_key, encode_meta, meta_key, zset_sortable_decode, zset_sortable_encode,
};
use ihash::HashMap;

use super::fixture::{Fixture, block_on, fixture, org, phys};

impl Fixture {
  fn anchor_map(&self, version: u64) -> HashMap<Vec<u8>, u64> {
    let mut out = HashMap::default();
    for (key, raw) in self.tag_pair_li(version, SubTag::Bct) {
      if key.get(36) != Some(&0) {
        continue;
      }
      let start = key[37..key.len() - 1].to_vec();
      let count = u64::from_be_bytes(raw[8..16].try_into().unwrap());
      // One bucket spreads its count over shard delta rows sharing the start.
      let slot = out.entry(start).or_insert(0);
      *slot += count;
    }
    out
  }

  /// Writes one counter shard of one container version.
  fn seed_shard(&self, version: u64, slot: u8, value: i64) {
    let write_li = vec![(
      self
        .keyspace
        .pack(&counter_slot_key(org(), phys(), version, slot)),
      Some(value.to_be_bytes().to_vec()),
    )];
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }

  /// Promotes the metadata of one external sorted set to sharded cardinality.
  fn promote_meta(&self, key: &[u8]) {
    let Some(mut meta) = self.meta(key) else {
      panic!("missing metadata");
    };
    meta.len_mode = 1;
    meta.exact_len = -1;
    let write_li = vec![(
      self.keyspace.pack(&meta_key(org(), phys(), key)),
      Some(encode_meta(&meta).unwrap()),
    )];
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }
}

fn score_li(start: usize, end: usize) -> Vec<ZItem> {
  (start..end)
    .map(|idx| ZItem::new(idx as f64, format!("q{idx:05}").into_bytes()))
    .collect()
}

fn range_cfg(rev: bool) -> ZRangeCfg {
  ZRangeCfg {
    rev,
    limit: None,
    with_score: false,
  }
}

#[test]
fn inline_and_external_score_codec_is_little_endian() {
  let f = fixture();
  // More than `INLINE_MAX_ITEMS` elements promote the set to external rows.
  let item_li = score_li(1, 66);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let version = f.meta(b"z").unwrap().version;
  let data_li = f.tag_pair_li(version, SubTag::Data);
  assert_eq!(data_li.len(), item_li.len());
  let one_raw = data_li
    .iter()
    .find(|(key, _)| key.ends_with(b"q00001"))
    .map(|(_, raw)| raw.clone())
    .expect("q00001 primary row");
  for (key, raw) in &data_li {
    let member = key.get(36..).unwrap();
    let idx: usize = str::from_utf8(&member[1..]).unwrap().parse().unwrap();
    // Every primary row uses the shared little-endian score encoding.
    assert_eq!(raw, &(idx as f64).to_le_bytes().to_vec());
  }

  // The inline payload lays out one little-endian score after its member, so it
  // matches the primary row of the same element byte for byte.
  let inline_li = [ZItem::new(1.0, b"q00001".to_vec())];
  block_on(f.store.zadd(b"zi", &inline_li, ZAddCfg::default())).unwrap();
  let inline_meta = f.meta(b"zi").unwrap();
  assert_eq!(inline_meta.encoding_tag(), 0);
  let raw = inline_meta.ext_header.as_slice();
  let member_len = u32::from_be_bytes(raw.get(4..8).unwrap().try_into().unwrap());
  let member_len = usize::try_from(member_len).unwrap();
  assert_eq!(raw.get(8..8 + member_len), Some(b"q00001".as_slice()));
  let score_raw = raw.get(8 + member_len..16 + member_len).unwrap();
  assert_eq!(score_raw, one_raw.as_slice());
}

#[test]
fn dynamic_split_keeps_ranks_exact_without_whole_tree_rebuild() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &score_li(0, 9_000), ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q05000"))
      .unwrap()
      .unwrap()
      .rank,
    5_000
  );
  let version = f.meta(b"z").unwrap().version;
  let before = f.anchor_map(version);
  assert_eq!(before.len(), 3);
  assert_eq!(before.values().sum::<u64>(), 9_000);

  let extra_li: Vec<ZItem> = (0..200)
    .map(|idx| {
      ZItem::new(
        100.5 + f64::from(idx) * 0.001,
        format!("x{idx:03}").into_bytes(),
      )
    })
    .collect();
  block_on(f.store.zadd(b"z", &extra_li, ZAddCfg::default())).unwrap();
  let after = f.anchor_map(version);
  // The touched bucket split at its local median; the untouched buckets kept
  // their original start and count.
  assert_eq!(after.len(), before.len() + 1);
  assert_eq!(after.values().sum::<u64>(), 9_200);
  for (start, count) in &before {
    let raw: [u8; 8] = start[..8].try_into().unwrap();
    let sortable = u64::from_be_bytes(raw);
    if zset_sortable_decode(sortable) > 4_096.0 {
      assert_eq!(after.get(start), Some(count));
    }
  }
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 9_200);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q00100"))
      .unwrap()
      .unwrap()
      .rank,
    100
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"x000"))
      .unwrap()
      .unwrap()
      .rank,
    101
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"x199"))
      .unwrap()
      .unwrap()
      .rank,
    300
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q04096"))
      .unwrap()
      .unwrap()
      .rank,
    4_296
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q08999"))
      .unwrap()
      .unwrap()
      .rank,
    9_199
  );

  let drop_li: Vec<Vec<u8>> = extra_li.iter().map(|item| item.member.clone()).collect();
  assert_eq!(block_on(f.store.zrem(b"z", &drop_li)).unwrap(), 200);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 9_000);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q04096"))
      .unwrap()
      .unwrap()
      .rank,
    4_096
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", b"q08999"))
      .unwrap()
      .unwrap()
      .rank,
    0
  );
}

#[test]
fn aggregated_float_scores_keep_rank_order() {
  let f = fixture();
  let mut seed_li = Vec::with_capacity(12_000);
  for idx in 0..4_000 {
    seed_li.push(ZItem::new(1.5, format!("a{idx:04}").into_bytes()));
    seed_li.push(ZItem::new(2.5, format!("b{idx:04}").into_bytes()));
    seed_li.push(ZItem::new(3.5, format!("c{idx:04}").into_bytes()));
  }
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrank(b"z", b"a3999"))
      .unwrap()
      .unwrap()
      .rank,
    3_999
  );
  let version = f.meta(b"z").unwrap().version;
  let before = f.anchor_map(version);
  assert_eq!(before.values().sum::<u64>(), 12_000);

  let extra_li: Vec<ZItem> = (0..500)
    .map(|idx| ZItem::new(2.0, format!("n{idx:03}").into_bytes()))
    .collect();
  block_on(f.store.zadd(b"z", &extra_li, ZAddCfg::default())).unwrap();
  let after = f.anchor_map(version);
  assert_eq!(after.values().sum::<u64>(), 12_500);
  assert_eq!(after.len(), before.len() + 1);
  // The bucket holding the 1.5 run split at a member boundary inside the
  // equal-score run; the two untouched later score runs keep their anchors.
  let score_prefix = |map: &HashMap<Vec<u8>, u64>, score: f64| -> Vec<(Vec<u8>, u64)> {
    let prefix = zset_sortable_encode(score).to_be_bytes();
    let mut out: Vec<(Vec<u8>, u64)> = map
      .iter()
      .filter(|(key, _)| key.starts_with(&prefix))
      .map(|(key, count)| (key.clone(), *count))
      .collect();
    out.sort();
    out
  };
  assert_eq!(score_prefix(&after, 2.5), score_prefix(&before, 2.5));
  assert_eq!(score_prefix(&after, 3.5), score_prefix(&before, 3.5));
  assert_eq!(
    block_on(f.store.zrank(b"z", b"a3999"))
      .unwrap()
      .unwrap()
      .rank,
    3_999
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"n000"))
      .unwrap()
      .unwrap()
      .rank,
    4_000
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"n499"))
      .unwrap()
      .unwrap()
      .rank,
    4_499
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"b0000"))
      .unwrap()
      .unwrap()
      .rank,
    4_500
  );
  assert_eq!(
    block_on(f.store.zrank(b"z", b"c3999"))
      .unwrap()
      .unwrap()
      .rank,
    12_499
  );
  assert_eq!(
    block_on(f.store.zrevrank(b"z", b"n000"))
      .unwrap()
      .unwrap()
      .rank,
    8_499
  );
}

#[test]
fn pop_and_reverse_range_walk_the_index_backwards() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &score_li(0, 20_000), ZAddCfg::default())).unwrap();
  let before = f.cluster.scan_call_cnt();
  let popped = block_on(f.store.zpopmax(b"z", Some(3))).unwrap();
  let member_li: Vec<&[u8]> = popped.iter().map(|item| item.member.as_slice()).collect();
  assert_eq!(member_li, vec![b"q19999".as_slice(), b"q19998", b"q19997"]);
  let delta = f.cluster.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 3, "zpopmax issued {delta} scans");

  let before = f.cluster.scan_call_cnt();
  let cfg = ZRangeCfg {
    rev: true,
    limit: Some((0, 5)),
    with_score: false,
  };
  let page_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::NegInf,
      max: ZScoreBound::PosInf,
    },
    cfg,
  ))
  .unwrap();
  let page_member_li: Vec<&[u8]> = page_li.iter().map(|item| item.member.as_slice()).collect();
  assert_eq!(
    page_member_li,
    vec![
      b"q19996".as_slice(),
      b"q19995",
      b"q19994",
      b"q19993",
      b"q19992"
    ]
  );
  let delta = f.cluster.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 3, "reverse range issued {delta} scans");

  let popped = block_on(f.store.zpopmin(b"z", Some(2))).unwrap();
  let member_li: Vec<&[u8]> = popped.iter().map(|item| item.member.as_slice()).collect();
  assert_eq!(member_li, vec![b"q00000".as_slice(), b"q00001"]);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 19_995);
}

#[test]
fn duplicate_zadd_pairs_follow_nx_xx_gt_lt_in_order() {
  let f = fixture();
  let dup = b"a".to_vec();
  let nx_out = block_on(f.store.zadd(
    b"i",
    &[ZItem::new(1.0, dup.clone()), ZItem::new(2.0, dup.clone())],
    ZAddCfg {
      nx: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(nx_out.added, 1);
  assert_eq!(block_on(f.store.zscore(b"i", &dup)).unwrap(), Some(1.0));

  let gt_out = block_on(f.store.zadd(
    b"i",
    &[ZItem::new(3.0, dup.clone()), ZItem::new(10.0, dup.clone())],
    ZAddCfg {
      gt: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(gt_out.changed, 1);
  assert_eq!(block_on(f.store.zscore(b"i", &dup)).unwrap(), Some(10.0));

  block_on(f.store.zadd(
    b"i",
    &[ZItem::new(3.0, dup.clone()), ZItem::new(10.0, dup.clone())],
    ZAddCfg {
      lt: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(block_on(f.store.zscore(b"i", &dup)).unwrap(), Some(3.0));

  // The external path applies the same sequential evaluation.
  block_on(f.store.zadd(b"e", &score_li(0, 65), ZAddCfg::default())).unwrap();
  let ext_dup = b"dup".to_vec();
  block_on(f.store.zadd(
    b"e",
    &[ZItem::new(5.0, ext_dup.clone())],
    ZAddCfg::default(),
  ))
  .unwrap();
  block_on(f.store.zadd(
    b"e",
    &[
      ZItem::new(3.0, ext_dup.clone()),
      ZItem::new(10.0, ext_dup.clone()),
    ],
    ZAddCfg {
      gt: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(
    block_on(f.store.zscore(b"e", &ext_dup)).unwrap(),
    Some(10.0)
  );
  block_on(f.store.zadd(
    b"e",
    &[
      ZItem::new(3.0, ext_dup.clone()),
      ZItem::new(10.0, ext_dup.clone()),
    ],
    ZAddCfg {
      lt: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(block_on(f.store.zscore(b"e", &ext_dup)).unwrap(), Some(3.0));
  block_on(f.store.zadd(
    b"e",
    &[
      ZItem::new(7.0, ext_dup.clone()),
      ZItem::new(8.0, ext_dup.clone()),
    ],
    ZAddCfg {
      nx: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(block_on(f.store.zscore(b"e", &ext_dup)).unwrap(), Some(3.0));

  let fresh = block_on(f.store.zadd(
    b"e",
    &[
      ZItem::new(1.0, b"fresh".to_vec()),
      ZItem::new(2.0, b"fresh".to_vec()),
    ],
    ZAddCfg {
      nx: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(fresh.added, 1);
  assert_eq!(block_on(f.store.zscore(b"e", b"fresh")).unwrap(), Some(1.0));

  let xx_out = block_on(f.store.zadd(
    b"e",
    &[
      ZItem::new(1.0, b"absent".to_vec()),
      ZItem::new(2.0, b"absent".to_vec()),
    ],
    ZAddCfg {
      xx: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(xx_out.added, 0);
  assert_eq!(block_on(f.store.zscore(b"e", b"absent")).unwrap(), None);
}

#[test]
fn score_bounds_admit_stored_infinities() {
  let f = fixture();
  let inf_li = [
    ZItem::new(f64::NEG_INFINITY, b"lo".to_vec()),
    ZItem::new(0.0, b"mid".to_vec()),
    ZItem::new(f64::INFINITY, b"hi".to_vec()),
    ZItem::new(f64::INFINITY, vec![b'x'; 70_000]),
  ];
  block_on(f.store.zadd(b"z", &inf_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zrange(
      b"z",
      &ZRangeBy::Score {
        min: ZScoreBound::NegInf,
        max: ZScoreBound::NegInf,
      },
      range_cfg(false),
    ))
    .unwrap()
    .iter()
    .map(|item| item.member.clone())
    .collect::<Vec<_>>(),
    vec![b"lo".to_vec()]
  );
  let high_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::PosInf,
      max: ZScoreBound::PosInf,
    },
    range_cfg(false),
  ))
  .unwrap();
  assert_eq!(high_li.len(), 2);
  assert_eq!(
    block_on(
      f.store
        .zcount(b"z", ZScoreBound::NegInf, ZScoreBound::PosInf)
    )
    .unwrap(),
    4
  );
  assert_eq!(
    block_on(f.store.zcount(
      b"z",
      ZScoreBound::Incl(f64::NEG_INFINITY),
      ZScoreBound::Incl(f64::INFINITY)
    ))
    .unwrap(),
    4
  );
  let below_li = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::NegInf,
      max: ZScoreBound::Incl(0.0),
    },
    range_cfg(false),
  ))
  .unwrap();
  let below: Vec<&[u8]> = below_li.iter().map(|item| item.member.as_slice()).collect();
  assert_eq!(below, vec![b"lo".as_slice(), b"mid"]);
}

#[test]
fn intercard_rangestore_and_zmpop_cover_the_remaining_commands() {
  let f = fixture();
  block_on(f.store.zadd(b"a", &score_li(0, 1_500), ZAddCfg::default())).unwrap();
  block_on(
    f.store
      .zadd(b"b", &score_li(500, 2_000), ZAddCfg::default()),
  )
  .unwrap();
  assert_eq!(
    block_on(f.store.zintercard(&[b"a".to_vec(), b"b".to_vec()], 0)).unwrap(),
    1_000
  );
  assert_eq!(
    block_on(f.store.zintercard(&[b"a".to_vec(), b"b".to_vec()], 7)).unwrap(),
    7
  );
  assert_eq!(
    block_on(f.store.zrange_store(
      b"dst",
      b"a",
      &ZRangeBy::Score {
        min: ZScoreBound::Incl(10.0),
        max: ZScoreBound::Incl(20.0),
      },
      range_cfg(false),
    ))
    .unwrap(),
    11
  );
  assert_eq!(block_on(f.store.zcard(b"dst")).unwrap(), 11);
  assert_eq!(
    block_on(f.store.zrange(
      b"dst",
      &ZRangeBy::Index { start: 0, stop: -1 },
      range_cfg(false),
    ))
    .unwrap()
    .first()
    .map(|item| item.score),
    Some(10.0)
  );

  let Some((key, popped)) = block_on(f.store.zmpop(
    &[b"missing".to_vec(), b"a".to_vec(), b"b".to_vec()],
    true,
    Some(2),
  ))
  .unwrap() else {
    panic!("expected one populated key");
  };
  assert_eq!(key, b"a".to_vec());
  let member_li: Vec<&[u8]> = popped.iter().map(|item| item.member.as_slice()).collect();
  assert_eq!(member_li, vec![b"q00000".as_slice(), b"q00001"]);
  assert_eq!(block_on(f.store.zcard(b"a")).unwrap(), 1_498);
  assert!(
    block_on(f.store.zmpop(&[b"missing".to_vec()], true, Some(1)))
      .unwrap()
      .is_none()
  );
}

#[test]
fn external_row_write_avoids_the_exclusive_metadata_lock() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &score_li(0, 65), ZAddCfg::default())).unwrap();
  let version = f.meta(b"z").unwrap().version;
  f.promote_meta(b"z");
  let q0_slot = counter_shard_of(b"q00000");
  f.seed_shard(version, q0_slot, 100);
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
  block_on(guard.lock_shared(from_ref(&guard_key), false)).unwrap();
  // Sharded additions and non-zero-crossing removals write only their touched
  // counter shards and do not contend on the container metadata lock.
  assert_eq!(
    block_on(f.store.zadd(
      b"z",
      &[ZItem::new(9_000.0, b"unblocked".to_vec())],
      ZAddCfg::default(),
    ))
    .unwrap()
    .added,
    1
  );
  assert_eq!(
    block_on(f.store.zrem(b"z", &[b"q00000".to_vec()])).unwrap(),
    1
  );
  // A pure score update (`delta_by_slot.is_empty()`) and container delete
  // still conflict on the metadata row.
  assert!(matches!(
    block_on(f.store.zadd(
      b"z",
      &[ZItem::new(9_001.0, b"unblocked".to_vec())],
      ZAddCfg::default(),
    )),
    Err(Error::Kv(KvError::Conflict))
  ));
  assert!(matches!(
    block_on(f.store.del(&[b"z".to_vec()])),
    Err(Error::Kv(KvError::Conflict))
  ));
  block_on(guard.rollback()).unwrap();
  assert_eq!(block_on(f.store.del(&[b"z".to_vec()])).unwrap(), 1);
}

#[test]
fn sharded_external_write_keeps_the_one_phase_commit_path() {
  let f = fixture();
  block_on(f.store.zadd(b"z", &score_li(0, 65), ZAddCfg::default())).unwrap();
  f.promote_meta(b"z");
  let before = f.cluster.commit_call_cnt();
  let added = block_on(f.store.zadd(
    b"z",
    &[ZItem::new(100.0, b"one".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap()
  .added;
  assert_eq!(added, 1);
  // The exclusive metadata lock rides in the same prewrite, so a small
  // external write still fuses prewrite and commit instead of paying for the
  // two-phase commit a shared lock used to force.
  assert_eq!(f.cluster.commit_call_cnt(), before);
}
