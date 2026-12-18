use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  Expire, FieldExpireCond, KeyValue, ScanCfg, ScanCursor, SetCfg, ValkeyStore, ValkeyType,
};

use super::fixture::{block_on, now_ms, set_now, store};

fn insert(store: &ValkeyStore<MockTiKvClient>, key_li: &[&[u8]]) {
  for key in key_li {
    block_on(store.set(key, b"v", SetCfg::default())).unwrap();
  }
}

fn collect(store: &ValkeyStore<MockTiKvClient>, cfg: &ScanCfg) -> Vec<Vec<u8>> {
  let mut cursor = ScanCursor::start();
  let mut out = Vec::new();
  loop {
    let page = block_on(store.scan(&cursor, cfg)).unwrap();
    out.extend(page.key_li);
    if page.cursor.is_start() {
      break;
    }
    cursor = page.cursor;
  }
  out.sort();
  out
}

type GlobCase<'a> = (&'a [u8], &'a [&'a [u8]]);

fn sorted(key_li: &[&[u8]]) -> Vec<Vec<u8>> {
  let mut out: Vec<Vec<u8>> = key_li.iter().map(|key| key.to_vec()).collect();
  out.sort();
  out
}

#[test]
fn paged_scan_covers_every_key_once() {
  let store = store();
  let key_li: [&[u8]; 7] = [
    b"alpha", b"beta", b"gamma", b"delta", b"epsilon", b"zeta", b"eta",
  ];
  insert(&store, &key_li);
  let cfg = ScanCfg {
    pattern: None,
    count: 2,
    ..ScanCfg::default()
  };
  assert_eq!(collect(&store, &cfg), sorted(&key_li));
}

#[test]
fn scan_match_supports_star_question_and_class() {
  let store = store();
  let key_li: [&[u8]; 7] = [
    b"user:1",
    b"user:2",
    b"user:abc",
    b"order:1",
    b"a*b",
    b"plain",
    b"m",
  ];
  insert(&store, &key_li);

  let case_li: [GlobCase; 6] = [
    (
      b"user:*",
      &[
        b"user:1".as_slice(),
        b"user:2".as_slice(),
        b"user:abc".as_slice(),
      ],
    ),
    (b"user:[0-9]", &[b"user:1".as_slice(), b"user:2".as_slice()]),
    (b"user:[^0-9]*", &[b"user:abc".as_slice()]),
    (b"order:?", &[b"order:1".as_slice()]),
    (b"a\\*b", &[b"a*b".as_slice()]),
    (b"[z-a]", &[b"m".as_slice()]),
  ];
  for (pattern, want) in case_li {
    let cfg = ScanCfg {
      pattern: Some(pattern.to_vec()),
      count: 64,
      ..ScanCfg::default()
    };
    assert_eq!(collect(&store, &cfg), sorted(want), "{pattern:?}");
  }
}

#[test]
fn huge_count_is_capped_without_panic() {
  let store = store();
  let key_li: [&[u8]; 3] = [b"a", b"b", b"c"];
  insert(&store, &key_li);
  let cfg = ScanCfg {
    pattern: None,
    count: usize::MAX,
    ..ScanCfg::default()
  };
  assert_eq!(collect(&store, &cfg), sorted(&key_li));
}

#[test]
fn scan_skips_and_purges_expired_key() {
  let store = store();
  let base = now_ms();
  let key_li: [&[u8]; 2] = [b"live", b"dead"];
  insert(&store, &key_li);
  block_on(store.set(
    b"dead",
    b"v",
    SetCfg {
      expire: Some(Expire::Px(1_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  set_now(base + 1_001);

  let cfg = ScanCfg {
    pattern: None,
    count: 32,
    ..ScanCfg::default()
  };
  assert_eq!(collect(&store, &cfg), sorted(&[b"live".as_slice()]));
  assert_eq!(block_on(store.get(b"dead")).unwrap(), None);
}

#[test]
fn zero_count_falls_back_to_the_default_page() {
  let store = store();
  let key_li: [&[u8]; 3] = [b"a", b"b", b"c"];
  insert(&store, &key_li);
  let cfg = ScanCfg {
    pattern: None,
    count: 0,
    ..ScanCfg::default()
  };
  assert_eq!(collect(&store, &cfg), sorted(&key_li));
}

#[test]
fn selective_match_is_bounded_and_resumes() {
  let store = store();
  let noise: Vec<Vec<u8>> = (0..64)
    .map(|idx| format!("noise:{idx:03}").into_bytes())
    .collect();
  let mut key_li: Vec<&[u8]> = noise.iter().map(|key| key.as_slice()).collect();
  key_li.push(b"target:1");
  insert(&store, &key_li);

  let absent = ScanCfg {
    pattern: Some(b"absent:*".to_vec()),
    count: 2,
    ..ScanCfg::default()
  };
  let page = block_on(store.scan(&ScanCursor::start(), &absent)).unwrap();
  assert!(page.key_li.is_empty());
  assert!(
    !page.cursor.is_start(),
    "a selective match must not exhaust the whole database in one call"
  );

  let target = ScanCfg {
    pattern: Some(b"target:*".to_vec()),
    count: 2,
    ..ScanCfg::default()
  };
  assert_eq!(collect(&store, &target), sorted(&[b"target:1"]));
}

#[test]
fn cursor_resumes_after_the_last_examined_row() {
  let store = store();
  let key_li: [&[u8]; 5] = [b"k1", b"k2", b"k3", b"k4", b"k5"];
  insert(&store, &key_li);
  let cfg = ScanCfg {
    pattern: None,
    count: 2,
    ..ScanCfg::default()
  };
  let first = block_on(store.scan(&ScanCursor::start(), &cfg)).unwrap();
  assert_eq!(first.key_li.len(), 2);
  assert!(!first.cursor.is_start());

  let second = block_on(store.scan(&first.cursor, &cfg)).unwrap();
  assert_eq!(second.key_li.len(), 2);
  let mut seen = Vec::new();
  seen.extend(first.key_li);
  seen.extend(second.key_li);
  seen.extend(block_on(store.scan(&second.cursor, &cfg)).unwrap().key_li);
  seen.sort();
  assert_eq!(seen, sorted(&key_li));
}

#[test]
fn scan_hides_a_hash_whose_fields_all_expired() {
  let store = store();
  let base = now_ms();
  let pair_li: Vec<KeyValue> = (0..65)
    .map(|idx| (format!("f{idx:02}").into_bytes(), b"v".to_vec()))
    .collect();
  block_on(store.hset(b"dead", &pair_li)).unwrap();
  insert(&store, &[b"live"]);
  let field_li: Vec<Vec<u8>> = pair_li.iter().map(|(field, _)| field.clone()).collect();
  assert_eq!(
    block_on(store.hpexpire(b"dead", &field_li, 1_000, FieldExpireCond::Always)).unwrap(),
    vec![1; 65]
  );
  set_now(base + 1_001);
  let cfg = ScanCfg {
    pattern: None,
    count: 64,
    ..ScanCfg::default()
  };
  assert_eq!(collect(&store, &cfg), vec![b"live".to_vec()]);
}

#[test]
fn scan_type_filter_matches_in_snapshot() {
  let store = store();
  insert(&store, &[b"s1", b"s2"]);
  block_on(store.hset(b"h1", &[(b"f".to_vec(), b"v".to_vec())])).unwrap();
  block_on(store.sadd(b"set1", &[b"m".to_vec()])).unwrap();
  let cfg = ScanCfg {
    pattern: None,
    count: 64,
    type_filter: Some(ValkeyType::Hash),
  };
  assert_eq!(collect(&store, &cfg), vec![b"h1".to_vec()]);
  let str_cfg = ScanCfg {
    pattern: None,
    count: 64,
    type_filter: Some(ValkeyType::String),
  };
  assert_eq!(collect(&store, &str_cfg), sorted(&[b"s1", b"s2"]));
}
