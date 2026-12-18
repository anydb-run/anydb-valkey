use anydb_valkey_store::{
  Error, ZItem, ZLexBound, ZRandMember, ZRangeBy, ZRangeCfg, ZScanCfg, ZScanCursor, ZScoreBound,
};

use super::fixture::{block_on, item, seed, store};

fn member_li(item_li: &[ZItem]) -> Vec<Vec<u8>> {
  item_li.iter().map(|entry| entry.member.clone()).collect()
}

fn byte_li(value_li: &[&[u8]]) -> Vec<Vec<u8>> {
  value_li.iter().map(|value| value.to_vec()).collect()
}

#[test]
fn index_range_supports_reverse_and_limit() {
  let s = store();
  seed(
    &s,
    b"z",
    &[
      item(1.0, b"a"),
      item(2.0, b"b"),
      item(3.0, b"c"),
      item(4.0, b"d"),
      item(5.0, b"e"),
    ],
  );
  let all = block_on(s.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: -1 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(member_li(&all), byte_li(&[b"a", b"b", b"c", b"d", b"e"]));
  let rev = block_on(s.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: 1 },
    ZRangeCfg {
      rev: true,
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(member_li(&rev), byte_li(&[b"e", b"d"]));
  let lim = block_on(s.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: -1 },
    ZRangeCfg {
      limit: Some((2, 2)),
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(member_li(&lim), byte_li(&[b"c", b"d"]));
}

#[test]
fn score_range_honors_inclusive_and_exclusive_bounds() {
  let s = store();
  seed(
    &s,
    b"z",
    &[
      item(1.0, b"a"),
      item(2.0, b"b"),
      item(2.0, b"c"),
      item(3.0, b"d"),
    ],
  );
  let both = block_on(s.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::Incl(2.0),
      max: ZScoreBound::Incl(2.0),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(member_li(&both), byte_li(&[b"b", b"c"]));
  let open = block_on(s.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::Excl(2.0),
      max: ZScoreBound::Incl(3.0),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(member_li(&open), byte_li(&[b"d"]));
  let all = block_on(s.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::NegInf,
      max: ZScoreBound::PosInf,
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(member_li(&all), byte_li(&[b"a", b"b", b"c", b"d"]));
  assert_eq!(
    block_on(s.zcount(b"z", ZScoreBound::Excl(1.0), ZScoreBound::Incl(3.0))).unwrap(),
    3
  );
  let rev = block_on(s.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::Incl(1.0),
      max: ZScoreBound::Incl(3.0),
    },
    ZRangeCfg {
      rev: true,
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(member_li(&rev), byte_li(&[b"d", b"c", b"b", b"a"]));
}

#[test]
fn lex_range_and_count_use_member_order() {
  let s = store();
  seed(
    &s,
    b"z",
    &[
      item(5.0, b"a"),
      item(1.0, b"b"),
      item(4.0, b"c"),
      item(2.0, b"d"),
    ],
  );
  let range = block_on(s.zrange(
    b"z",
    &ZRangeBy::Lex {
      min: ZLexBound::Incl(b"a".to_vec()),
      max: ZLexBound::Excl(b"c".to_vec()),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(member_li(&range), byte_li(&[b"a", b"b"]));
  assert_eq!(
    block_on(s.zlexcount(b"z", &ZLexBound::Incl(b"b".to_vec()), &ZLexBound::PosInf)).unwrap(),
    3
  );
  let rev = block_on(s.zrange(
    b"z",
    &ZRangeBy::Lex {
      min: ZLexBound::NegInf,
      max: ZLexBound::PosInf,
    },
    ZRangeCfg {
      rev: true,
      limit: Some((1, 2)),
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(member_li(&rev), byte_li(&[b"c", b"b"]));
}

#[test]
fn rank_and_reverse_rank_resolve_ties_by_member() {
  let s = store();
  seed(
    &s,
    b"z",
    &[
      item(1.0, b"a"),
      item(2.0, b"b"),
      item(2.0, b"c"),
      item(3.0, b"d"),
    ],
  );
  assert_eq!(block_on(s.zrank(b"z", b"a")).unwrap().unwrap().rank, 0);
  assert_eq!(block_on(s.zrank(b"z", b"b")).unwrap().unwrap().rank, 1);
  assert_eq!(block_on(s.zrank(b"z", b"c")).unwrap().unwrap().rank, 2);
  assert_eq!(block_on(s.zrank(b"z", b"d")).unwrap().unwrap().rank, 3);
  assert_eq!(block_on(s.zrevrank(b"z", b"d")).unwrap().unwrap().rank, 0);
  assert_eq!(block_on(s.zrevrank(b"z", b"c")).unwrap().unwrap().rank, 1);
  assert_eq!(block_on(s.zrevrank(b"z", b"a")).unwrap().unwrap().rank, 3);
  assert!(block_on(s.zrank(b"z", b"missing")).unwrap().is_none());
}

#[test]
fn remove_ranges_by_score_lex_and_rank() {
  let s = store();
  let seed_li = vec![
    item(1.0, b"a"),
    item(2.0, b"b"),
    item(3.0, b"c"),
    item(4.0, b"d"),
    item(5.0, b"e"),
    item(6.0, b"f"),
  ];
  seed(&s, b"z", &seed_li);
  assert_eq!(
    block_on(s.zremrangebyscore(b"z", ZScoreBound::Incl(2.0), ZScoreBound::Incl(3.0))).unwrap(),
    2
  );
  assert_eq!(
    block_on(s.zremrangebylex(b"z", &ZLexBound::Incl(b"e".to_vec()), &ZLexBound::PosInf)).unwrap(),
    2
  );
  assert_eq!(block_on(s.zremrangebyrank(b"z", 0, 0)).unwrap(), 1);
  let left = block_on(s.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: -1 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(member_li(&left), byte_li(&[b"d"]));
  assert_eq!(block_on(s.zremrangebyrank(b"z", 0, -1)).unwrap(), 1);
  assert_eq!(block_on(s.zcard(b"z")).unwrap(), 0);
}

#[test]
fn pop_min_and_max_respect_count_and_order() {
  let s = store();
  seed(
    &s,
    b"z",
    &[
      item(1.0, b"a"),
      item(2.0, b"b"),
      item(3.0, b"c"),
      item(4.0, b"d"),
    ],
  );
  let low = block_on(s.zpopmin(b"z", Some(2))).unwrap();
  assert_eq!(member_li(&low), byte_li(&[b"a", b"b"]));
  let high = block_on(s.zpopmax(b"z", Some(2))).unwrap();
  assert_eq!(member_li(&high), byte_li(&[b"d", b"c"]));
  assert_eq!(block_on(s.zcard(b"z")).unwrap(), 0);
  assert!(matches!(
    block_on(s.zpopmin(b"z", Some(-1))),
    Err(Error::BadCount)
  ));
}

#[test]
fn rand_member_never_repeats_for_positive_counts() {
  let s = store();
  let seed_li: Vec<ZItem> = (0..10)
    .map(|idx| item(idx as f64, format!("m{idx:02}").as_bytes()))
    .collect();
  seed(&s, b"z", &seed_li);
  let picked = match block_on(s.zrandmember(b"z", Some(4))).unwrap() {
    ZRandMember::ItemList(item_li) => item_li,
    ZRandMember::Item(_) => Vec::new(),
  };
  assert_eq!(picked.len(), 4);
  let mut unique: Vec<Vec<u8>> = picked.iter().map(|entry| entry.member.clone()).collect();
  unique.sort();
  unique.dedup();
  assert_eq!(unique.len(), 4);
  let repeated = match block_on(s.zrandmember(b"z", Some(-25))).unwrap() {
    ZRandMember::ItemList(item_li) => item_li,
    ZRandMember::Item(_) => Vec::new(),
  };
  assert_eq!(repeated.len(), 25);
  let single = block_on(s.zrandmember(b"z", None)).unwrap();
  assert!(matches!(single, ZRandMember::Item(Some(_))));
}

#[test]
fn zrandmember_distinct_count_fills_the_reply_when_the_cursor_wraps() {
  let s = store();
  let seed_li: Vec<ZItem> = (0..256)
    .map(|idx| item(idx as f64, format!("m{idx:03}").as_bytes()))
    .collect();
  seed(&s, b"z", &seed_li);
  for _ in 0..32 {
    let ZRandMember::ItemList(item_li) = block_on(s.zrandmember(b"z", Some(255))).unwrap() else {
      panic!("expected an item list");
    };
    assert_eq!(item_li.len(), 255, "wrapped sample returned a short reply");
    let mut unique: Vec<Vec<u8>> = item_li.iter().map(|entry| entry.member.clone()).collect();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), 255);
  }
}

#[test]
fn infinite_score_bounds_match_inline_and_external_sets() {
  let s = store();
  let small = vec![
    item(f64::NEG_INFINITY, b"neg"),
    item(0.0, b"zero"),
    item(f64::INFINITY, b"pos"),
  ];
  seed(&s, b"small", &small);
  let mut large = small.clone();
  large.extend((0..70).map(|idx| item(f64::from(idx), format!("f{idx:02}").as_bytes())));
  seed(&s, b"large", &large);
  for key in [b"small".as_slice(), b"large".as_slice()] {
    let pos = block_on(s.zrange(
      key,
      &ZRangeBy::Score {
        min: ZScoreBound::PosInf,
        max: ZScoreBound::PosInf,
      },
      ZRangeCfg::default(),
    ))
    .unwrap();
    assert_eq!(member_li(&pos), byte_li(&[b"pos"]));
    let neg = block_on(s.zrange(
      key,
      &ZRangeBy::Score {
        min: ZScoreBound::NegInf,
        max: ZScoreBound::NegInf,
      },
      ZRangeCfg::default(),
    ))
    .unwrap();
    assert_eq!(member_li(&neg), byte_li(&[b"neg"]));
  }
}

#[test]
fn scan_paginates_and_matches_patterns() {
  let s = store();
  let seed_li: Vec<ZItem> = (0..25)
    .map(|idx| item(idx as f64, format!("m{idx:03}").as_bytes()))
    .collect();
  seed(&s, b"z", &seed_li);
  let mut cursor = ZScanCursor::start();
  let mut seen = Vec::new();
  loop {
    let page = block_on(s.zscan(
      b"z",
      &cursor,
      &ZScanCfg {
        pattern: None,
        count: 6,
      },
    ))
    .unwrap();
    seen.extend(page.item_li.iter().map(|entry| entry.member.clone()));
    if page.cursor.is_start() {
      break;
    }
    cursor = page.cursor;
  }
  seen.sort();
  assert_eq!(seen.len(), 25);
  assert_eq!(seen.first().unwrap().as_slice(), b"m000");
  let page = block_on(s.zscan(
    b"z",
    &ZScanCursor::start(),
    &ZScanCfg {
      pattern: Some(b"m00?".to_vec()),
      count: 32,
    },
  ))
  .unwrap();
  assert_eq!(page.item_li.len(), 10);
  assert!(page.cursor.is_start());
}

#[test]
fn external_rows_back_every_range_command() {
  let s = store();
  let seed_li: Vec<ZItem> = (0..40)
    .map(|idx| item(idx as f64, format!("member{idx:03}").as_bytes()))
    .collect();
  seed(&s, b"z", &seed_li);
  assert_eq!(block_on(s.zcard(b"z")).unwrap(), 40);
  let slice = block_on(s.zrange(
    b"z",
    &ZRangeBy::Index { start: 5, stop: -1 },
    ZRangeCfg {
      limit: Some((0, 3)),
      ..ZRangeCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(
    member_li(&slice),
    byte_li(&[b"member005", b"member006", b"member007"])
  );
  let by_score = block_on(s.zrange(
    b"z",
    &ZRangeBy::Score {
      min: ZScoreBound::Incl(5.0),
      max: ZScoreBound::Incl(10.0),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(
    member_li(&by_score),
    byte_li(&[
      b"member005",
      b"member006",
      b"member007",
      b"member008",
      b"member009",
      b"member010"
    ])
  );
  let by_lex = block_on(s.zrange(
    b"z",
    &ZRangeBy::Lex {
      min: ZLexBound::Excl(b"member005".to_vec()),
      max: ZLexBound::Incl(b"member010".to_vec()),
    },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(
    member_li(&by_lex),
    byte_li(&[
      b"member006",
      b"member007",
      b"member008",
      b"member009",
      b"member010"
    ])
  );
  assert_eq!(
    block_on(s.zcount(b"z", ZScoreBound::Incl(10.0), ZScoreBound::Excl(20.0))).unwrap(),
    10
  );
  assert_eq!(
    block_on(s.zlexcount(
      b"z",
      &ZLexBound::Incl(b"member010".to_vec()),
      &ZLexBound::Incl(b"member019".to_vec())
    ))
    .unwrap(),
    10
  );
  assert_eq!(
    block_on(s.zrank(b"z", b"member039")).unwrap().unwrap().rank,
    39
  );
  assert_eq!(
    block_on(s.zremrangebyscore(b"z", ZScoreBound::Incl(30.0), ZScoreBound::Incl(31.0))).unwrap(),
    2
  );
  assert_eq!(
    block_on(s.zremrangebylex(
      b"z",
      &ZLexBound::Excl(b"member020".to_vec()),
      &ZLexBound::Incl(b"member022".to_vec())
    ))
    .unwrap(),
    2
  );
  let popped = block_on(s.zpopmax(b"z", Some(2))).unwrap();
  assert_eq!(member_li(&popped), byte_li(&[b"member039", b"member038"]));
  assert_eq!(block_on(s.zremrangebyrank(b"z", 0, 4)).unwrap(), 5);
  assert_eq!(block_on(s.zcard(b"z")).unwrap(), 29);
}
