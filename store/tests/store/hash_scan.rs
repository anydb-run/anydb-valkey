use anydb_valkey_store::{
  Error, FieldExpireCond, HRandField, HRandFieldCfg, HScanCfg, HScanCursor, KeyValue, SetCfg,
  hash_field_key,
};

use super::fixture::{Fixture, block_on, field_pair_li, fixture, now_ms, org, pair, phys, set_now};

fn collect(f: &Fixture, key: &[u8], cfg: &HScanCfg) -> Vec<KeyValue> {
  let mut cursor = HScanCursor::start();
  let mut out = Vec::new();
  for _ in 0..10_000 {
    let page = block_on(f.store.hscan(key, &cursor, cfg)).unwrap();
    out.extend(page.pair_li);
    if page.cursor.is_start() {
      return out;
    }
    cursor = page.cursor;
  }
  panic!("hscan did not finish");
}

fn sorted(mut pair_li: Vec<KeyValue>) -> Vec<KeyValue> {
  pair_li.sort();
  pair_li
}

#[test]
fn hscan_pages_every_external_field_once() {
  let f = fixture();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let cfg = HScanCfg {
    pattern: None,
    count: 7,
    no_value: false,
  };
  assert_eq!(sorted(collect(&f, b"h", &cfg)), pair_li);

  let key_only = HScanCfg {
    pattern: None,
    count: 100,
    no_value: true,
  };
  let page = block_on(f.store.hscan(b"h", &HScanCursor::start(), &key_only)).unwrap();
  assert_eq!(page.pair_li.len(), 65);
  assert!(page.pair_li.iter().all(|(_, value)| value.is_empty()));
}

#[test]
fn hscan_match_and_count_on_inline_hash() {
  let f = fixture();
  let pair_li = vec![
    pair(b"user:1", b"a"),
    pair(b"user:2", b"b"),
    pair(b"user:abc", b"c"),
    pair(b"order:1", b"d"),
  ];
  block_on(f.store.hset(b"h", &pair_li)).unwrap();

  let matched = collect(
    &f,
    b"h",
    &HScanCfg {
      pattern: Some(b"user:[0-9]".to_vec()),
      count: 1,
      no_value: false,
    },
  );
  assert_eq!(
    sorted(matched),
    vec![pair(b"user:1", b"a"), pair(b"user:2", b"b")]
  );

  let star = collect(
    &f,
    b"h",
    &HScanCfg {
      pattern: Some(b"user:*".to_vec()),
      count: 64,
      no_value: false,
    },
  );
  assert_eq!(star.len(), 3);
}

#[test]
fn hscan_selective_match_is_bounded_and_resumes() {
  let f = fixture();
  let mut pair_li: Vec<KeyValue> = (0..64)
    .map(|idx| pair(format!("noise:{idx:03}").into_bytes().as_slice(), b"v"))
    .collect();
  pair_li.push(pair(b"target:1", b"v"));
  block_on(f.store.hset(b"h", &pair_li)).unwrap();

  let absent = HScanCfg {
    pattern: Some(b"absent:*".to_vec()),
    count: 2,
    no_value: false,
  };
  let page = block_on(f.store.hscan(b"h", &HScanCursor::start(), &absent)).unwrap();
  assert!(page.pair_li.is_empty());
  assert!(!page.cursor.is_start());

  let target = HScanCfg {
    pattern: Some(b"target:*".to_vec()),
    count: 2,
    no_value: false,
  };
  assert_eq!(collect(&f, b"h", &target), vec![pair(b"target:1", b"v")]);
}

#[test]
fn hscan_skips_expired_fields() {
  let f = fixture();
  let base = now_ms();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let version = f.version(b"h");
  block_on(
    f.store
      .hpexpire(b"h", &[b"f00".to_vec()], 1_000, FieldExpireCond::Always),
  )
  .unwrap();
  set_now(base + 1_001);
  let cfg = HScanCfg {
    pattern: None,
    count: 16,
    no_value: false,
  };
  let scanned = collect(&f, b"h", &cfg);
  assert_eq!(scanned.len(), 64);
  assert!(!scanned.iter().any(|(field, _)| field == b"f00"));
  assert!(f.hash_row(version, b"f00").is_none());
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 64);
}

#[test]
fn hrandfield_returns_valid_samples() {
  let f = fixture();
  let pair_li = field_pair_li("f", 10);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let field_set: Vec<&[u8]> = pair_li.iter().map(|(field, _)| field.as_slice()).collect();

  let single = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: None,
      with_value: false,
    },
  ))
  .unwrap();
  let HRandField::Field(Some(field)) = single else {
    panic!("expected one field");
  };
  assert!(field_set.contains(&field.as_slice()));

  let distinct = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(3),
      with_value: false,
    },
  ))
  .unwrap();
  let HRandField::FieldList(field_li) = distinct else {
    panic!("expected a field list");
  };
  assert_eq!(field_li.len(), 3);
  let mut sorted_field_li = field_li;
  sorted_field_li.sort();
  assert!(sorted_field_li.windows(2).all(|pair| pair[0] != pair[1]));
  assert!(
    sorted_field_li
      .iter()
      .all(|field| field_set.contains(&field.as_slice()))
  );

  let repeated = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(-5),
      with_value: false,
    },
  ))
  .unwrap();
  let HRandField::FieldList(field_li) = repeated else {
    panic!("expected a field list");
  };
  assert_eq!(field_li.len(), 5);
  assert!(
    field_li
      .iter()
      .all(|field| field_set.contains(&field.as_slice()))
  );

  let with_value = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(4),
      with_value: true,
    },
  ))
  .unwrap();
  let HRandField::PairList(pair_li) = with_value else {
    panic!("expected a pair list");
  };
  assert_eq!(pair_li.len(), 4);
  for (field, value) in pair_li {
    assert_eq!(block_on(f.store.hget(b"h", &field)).unwrap(), Some(value));
  }

  assert_eq!(
    block_on(f.store.hrandfield(
      b"h",
      &HRandFieldCfg {
        count: Some(0),
        with_value: false,
      }
    ))
    .unwrap(),
    HRandField::FieldList(Vec::new())
  );
  let once = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: None,
      with_value: false,
    },
  ))
  .unwrap();
  let HRandField::Field(Some(field)) = once else {
    panic!("expected one field");
  };
  assert!(field_set.contains(&field.as_slice()));
}

#[test]
fn hrandfield_missing_key_and_bad_options() {
  let f = fixture();
  assert_eq!(
    block_on(f.store.hrandfield(
      b"missing",
      &HRandFieldCfg {
        count: None,
        with_value: false,
      }
    ))
    .unwrap(),
    HRandField::Field(None)
  );
  assert_eq!(
    block_on(f.store.hrandfield(
      b"missing",
      &HRandFieldCfg {
        count: Some(3),
        with_value: false,
      }
    ))
    .unwrap(),
    HRandField::FieldList(Vec::new())
  );
  assert!(matches!(
    block_on(f.store.hrandfield(
      b"missing",
      &HRandFieldCfg {
        count: None,
        with_value: true,
      }
    )),
    Err(Error::BadOption)
  ));
}

#[test]
fn hrandfield_samples_external_hash() {
  let f = fixture();
  let pair_li = field_pair_li("f", 65);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let field_set: Vec<&[u8]> = pair_li.iter().map(|(field, _)| field.as_slice()).collect();
  let HRandField::FieldList(field_li) = block_on(f.store.hrandfield(
    b"h",
    &HRandFieldCfg {
      count: Some(5),
      with_value: false,
    },
  ))
  .unwrap() else {
    panic!("expected a field list");
  };
  assert_eq!(field_li.len(), 5);
  let mut field_li = field_li;
  field_li.sort();
  assert!(field_li.windows(2).all(|pair| pair[0] != pair[1]));
  assert!(
    field_li
      .iter()
      .all(|field| field_set.contains(&field.as_slice()))
  );
}

#[test]
fn hrandfield_large_distinct_sample_reaches_the_dictionary_tail() {
  let f = fixture();
  let pair_li = field_pair_li("f", 80);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  // With a reply of half the cardinality the sweep path materializes every
  // field; the truncation must not always keep the dictionary-order prefix.
  let mut saw_tail = false;
  for _ in 0..8 {
    let HRandField::FieldList(field_li) = block_on(f.store.hrandfield(
      b"h",
      &HRandFieldCfg {
        count: Some(40),
        with_value: false,
      },
    ))
    .unwrap() else {
      panic!("expected a field list");
    };
    assert_eq!(field_li.len(), 40);
    if field_li
      .iter()
      .any(|field| field.as_slice() > b"f39".as_slice())
    {
      saw_tail = true;
    }
  }
  assert!(
    saw_tail,
    "large samples never reached the dictionary-order tail"
  );
}

#[test]
fn hscan_and_hrandfield_reject_other_types() {
  let f = fixture();
  block_on(f.store.set(b"str", b"v", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(
      f.store
        .hscan(b"str", &HScanCursor::start(), &HScanCfg::default())
    ),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.hrandfield(
      b"str",
      &HRandFieldCfg {
        count: None,
        with_value: false,
      }
    )),
    Err(Error::WrongType)
  ));
}

/// Builds the card case: every `x` field sorts before every `n` field.
fn selective_pair_li(x_cnt: usize, n_cnt: usize) -> Vec<KeyValue> {
  let mut out = Vec::with_capacity(x_cnt + n_cnt);
  for idx in 0..x_cnt {
    out.push(pair(format!("a{idx:05}x").into_bytes().as_slice(), b"v"));
  }
  for idx in 0..n_cnt {
    out.push(pair(format!("b{idx:05}n").into_bytes().as_slice(), b"v"));
  }
  out
}

#[test]
fn hscan_selective_match_batches_instead_of_row_by_row() {
  let f = fixture();
  block_on(f.store.hset(b"h", &selective_pair_li(4_095, 36_865))).unwrap();
  let before = f.cluster.scan_call_cnt();
  let cfg = HScanCfg {
    pattern: Some(b"*x".to_vec()),
    count: 4_096,
    no_value: false,
  };
  let page = block_on(f.store.hscan(b"h", &HScanCursor::start(), &cfg)).unwrap();
  let calls = f.cluster.scan_call_cnt() - before;
  assert_eq!(page.pair_li.len(), 4_095);
  assert!(
    calls <= 40,
    "a single missing match degraded into {calls} serial scans"
  );
}

#[test]
fn hscan_unfiltered_small_count_reads_a_small_page() {
  let f = fixture();
  block_on(f.store.hset(b"h", &field_pair_li("f", 1_000))).unwrap();
  let before = f.cluster.scan_limit_li().len();
  let cfg = HScanCfg {
    pattern: None,
    count: 10,
    no_value: false,
  };
  let page = block_on(f.store.hscan(b"h", &HScanCursor::start(), &cfg)).unwrap();
  assert_eq!(page.pair_li.len(), 10);
  let limit_li = f.cluster.scan_limit_li();
  let new_li = &limit_li[before.min(limit_li.len())..];
  assert!(
    new_li.iter().all(|&limit| limit <= 10),
    "unfiltered small count read a large page: {new_li:?}"
  );
}

#[test]
fn hscan_short_page_fills_quota_without_skipping() {
  let f = fixture();
  let pair_li: Vec<KeyValue> = (0..14)
    .map(|idx| pair(format!("m{idx:02}").into_bytes().as_slice(), b"v"))
    .collect();
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let cfg = HScanCfg {
    pattern: Some(b"m0[17]".to_vec()),
    count: 2,
    no_value: false,
  };
  let before = f.cluster.scan_call_cnt();
  let page = block_on(f.store.hscan(b"h", &HScanCursor::start(), &cfg)).unwrap();
  let calls = f.cluster.scan_call_cnt() - before;
  assert_eq!(page.pair_li.len(), 2);
  assert!(
    !page.cursor.is_start(),
    "a short page that filled the quota must not finish the scan"
  );
  assert!(calls <= 2, "short page took {calls} serial reads");
  let rest = block_on(f.store.hscan(b"h", &page.cursor, &cfg)).unwrap();
  assert!(rest.pair_li.is_empty());
  assert!(rest.cursor.is_start());
}

#[test]
fn hscan_novalues_keeps_large_values_out_of_the_reply() {
  let f = fixture();
  let value = vec![0x5a; 1_024];
  let pair_li: Vec<KeyValue> = (0..2_000)
    .map(|idx| {
      pair(
        format!("f{idx:04}").into_bytes().as_slice(),
        value.as_slice(),
      )
    })
    .collect();
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let got = collect(
    &f,
    b"h",
    &HScanCfg {
      pattern: Some(b"f*".to_vec()),
      count: 64,
      no_value: true,
    },
  );
  assert_eq!(got.len(), 2_000);
  assert!(got.iter().all(|(_, value)| value.is_empty()));
}

#[test]
fn hscan_binary_prefix_pages_cover_every_field_once() {
  let f = fixture();
  let mut pair_li = Vec::with_capacity(600);
  for idx in 0..300_u16 {
    let mut field = vec![0xff, 0x00];
    field.extend_from_slice(&idx.to_be_bytes());
    field.push(0);
    pair_li.push(pair(field.as_slice(), b"v"));
  }
  for idx in 0..300_u16 {
    let mut field = vec![0x00, 0xff];
    field.extend_from_slice(&idx.to_be_bytes());
    pair_li.push(pair(field.as_slice(), b"v"));
  }
  block_on(f.store.hset(b"h", &pair_li)).unwrap();

  let got = sorted(collect(
    &f,
    b"h",
    &HScanCfg {
      pattern: None,
      count: 37,
      no_value: false,
    },
  ));
  assert_eq!(got, sorted(pair_li.clone()));

  let matched = sorted(collect(
    &f,
    b"h",
    &HScanCfg {
      pattern: Some(vec![0xff, b'*']),
      count: 29,
      no_value: false,
    },
  ));
  let expected: Vec<KeyValue> = pair_li
    .into_iter()
    .filter(|(field, _)| field[0] == 0xff)
    .collect();
  assert_eq!(matched, sorted(expected));
}

#[test]
fn hscan_mixed_expired_fields_are_removed_once() {
  let f = fixture();
  let base = now_ms();
  let pair_li = field_pair_li("f", 200);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let version = f.version(b"h");
  let expired_li: Vec<Vec<u8>> = (0..20)
    .map(|idx| format!("f{idx:02}").into_bytes())
    .collect();
  block_on(
    f.store
      .hpexpire(b"h", &expired_li, 1_000, FieldExpireCond::Always),
  )
  .unwrap();
  set_now(base + 1_001);
  let got = collect(
    &f,
    b"h",
    &HScanCfg {
      pattern: Some(b"f*".to_vec()),
      count: 37,
      no_value: false,
    },
  );
  assert_eq!(got.len(), 180);
  assert!(
    got.iter().all(|(field, _)| !expired_li.contains(field)),
    "an expired field leaked into the reply"
  );
  for field in &expired_li {
    assert!(f.hash_row(version, field).is_none(), "expired row survived");
  }
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 180);
}

#[test]
fn hscan_region_split_and_stale_retry_keep_cursor_and_hlen() {
  let f = fixture();
  let base = now_ms();
  let pair_li = field_pair_li("f", 100);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let version = f.version(b"h");
  let split_key = f
    .keyspace
    .pack(&hash_field_key(org(), phys(), version, b"f50"));
  assert!(f.cluster.split_region(&split_key).is_some());
  block_on(f.store.hpexpire(
    b"h",
    &[b"f10".to_vec(), b"f50".to_vec()],
    1_000,
    FieldExpireCond::Always,
  ))
  .unwrap();
  set_now(base + 1_001);

  // A stale read falls back to the leader, exercising the retry path.
  f.cluster.set_stale_not_ready(true);
  let cfg = HScanCfg {
    pattern: Some(b"f*".to_vec()),
    count: 40,
    no_value: false,
  };
  let first = block_on(f.store.hscan(b"h", &HScanCursor::start(), &cfg)).unwrap();
  f.cluster.set_stale_not_ready(false);
  assert_eq!(first.pair_li.len(), 40);
  assert!(!first.cursor.is_start());
  assert!(
    first
      .pair_li
      .iter()
      .all(|(field, _)| field != b"f10" && field != b"f50")
  );
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 98);

  let mut got = first.pair_li;
  let mut cursor = first.cursor;
  for _ in 0..100 {
    if cursor.is_start() {
      break;
    }
    let page = block_on(f.store.hscan(b"h", &cursor, &cfg)).unwrap();
    got.extend(page.pair_li);
    cursor = page.cursor;
  }
  assert!(cursor.is_start());
  let mut fields: Vec<Vec<u8>> = got.into_iter().map(|(field, _)| field).collect();
  let total = fields.len();
  fields.sort();
  fields.dedup();
  assert_eq!(fields.len(), total, "hscan returned a duplicate field");
  let expected: Vec<Vec<u8>> = (0..100)
    .map(|idx| format!("f{idx:02}").into_bytes())
    .filter(|field| field.as_slice() != b"f10" && field.as_slice() != b"f50")
    .collect();
  assert_eq!(fields, expected);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 98);
}
