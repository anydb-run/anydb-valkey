use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  Error, PhysDb, SRandMember, SScanCfg, SScanCursor, ValkeyStore, set_data_key,
};

use super::fixture::{block_on, db, fixture, org};

fn store() -> ValkeyStore<MockTiKvClient> {
  fixture().store
}

fn member_li(prefix: &str, cnt: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| format!("{prefix}{idx:03}").into_bytes())
    .collect()
}

fn scan_all(store: &ValkeyStore<MockTiKvClient>, key: &[u8], cfg: &SScanCfg) -> Vec<Vec<u8>> {
  let mut cursor = SScanCursor::start();
  let mut out = Vec::new();
  for _ in 0..10_000 {
    let page = block_on(store.sscan(key, &cursor, cfg)).unwrap();
    out.extend(page.member_li);
    if page.cursor.is_start() {
      break;
    }
    cursor = page.cursor;
  }
  out
}

fn single(result: SRandMember) -> Option<Vec<u8>> {
  match result {
    SRandMember::Member(member) => member,
    SRandMember::MemberList(_) => None,
  }
}

fn list(result: SRandMember) -> Vec<Vec<u8>> {
  match result {
    SRandMember::Member(member) => member.into_iter().collect(),
    SRandMember::MemberList(member_li) => member_li,
  }
}

#[test]
fn sscan_inline_pages_cover_every_member_once() {
  let store = store();
  let expected = member_li("m", 20);
  block_on(store.sadd(b"s", &expected)).unwrap();
  let cfg = SScanCfg {
    pattern: None,
    count: 7,
  };
  let mut got = scan_all(&store, b"s", &cfg);
  got.sort();
  assert_eq!(got, expected);
}

#[test]
fn sscan_inline_applies_the_pattern() {
  let store = store();
  let expected = member_li("m", 20);
  block_on(store.sadd(b"s", &expected)).unwrap();
  let cfg = SScanCfg {
    pattern: Some(b"m01*".to_vec()),
    count: 100,
  };
  let mut got = scan_all(&store, b"s", &cfg);
  got.sort();
  let expected: Vec<Vec<u8>> = (10..20)
    .map(|idx| format!("m{idx:03}").into_bytes())
    .collect();
  assert_eq!(got, expected);
}

#[test]
fn sscan_external_pages_cover_every_member_once() {
  let store = store();
  let expected = member_li("m", 200);
  block_on(store.sadd(b"s", &expected)).unwrap();
  let cfg = SScanCfg {
    pattern: None,
    count: 37,
  };
  let mut got = scan_all(&store, b"s", &cfg);
  got.sort();
  assert_eq!(got, expected);
}

#[test]
fn sscan_external_applies_the_pattern() {
  let store = store();
  block_on(store.sadd(b"s", &member_li("m", 200))).unwrap();
  let cfg = SScanCfg {
    pattern: Some(b"m1*".to_vec()),
    count: 50,
  };
  let mut got = scan_all(&store, b"s", &cfg);
  got.sort();
  let expected: Vec<Vec<u8>> = (100..200)
    .map(|idx| format!("m{idx:03}").into_bytes())
    .collect();
  assert_eq!(got, expected);
}

#[test]
fn sscan_missing_key_finishes_immediately() {
  let store = store();
  let page =
    block_on(store.sscan(b"missing", &SScanCursor::start(), &SScanCfg::default())).unwrap();
  assert!(page.cursor.is_start());
  assert!(page.member_li.is_empty());
}

#[test]
fn srandmember_inline_shapes() {
  let store = store();
  let seed_li = member_li("m", 5);
  block_on(store.sadd(b"s", &seed_li)).unwrap();

  let one = single(block_on(store.srandmember(b"s", None)).unwrap()).unwrap();
  assert!(seed_li.contains(&one));
  assert!(list(block_on(store.srandmember(b"s", Some(0))).unwrap()).is_empty());

  let three = list(block_on(store.srandmember(b"s", Some(3))).unwrap());
  assert_eq!(three.len(), 3);
  let mut unique = three.clone();
  unique.sort();
  unique.dedup();
  assert_eq!(unique.len(), 3);
  assert!(three.iter().all(|member| seed_li.contains(member)));

  let mut all = list(block_on(store.srandmember(b"s", Some(10))).unwrap());
  all.sort();
  assert_eq!(all, seed_li);

  let repeated = list(block_on(store.srandmember(b"s", Some(-7))).unwrap());
  assert_eq!(repeated.len(), 7);
  assert!(repeated.iter().all(|member| seed_li.contains(member)));

  assert_eq!(
    single(block_on(store.srandmember(b"missing", None)).unwrap()),
    None
  );
  assert!(list(block_on(store.srandmember(b"missing", Some(3))).unwrap()).is_empty());
}

#[test]
fn srandmember_external_single_draws_stay_inside_the_set() {
  let store = store();
  let seed_li = member_li("m", 256);
  block_on(store.sadd(b"s", &seed_li)).unwrap();

  let mut ordered = Vec::with_capacity(4_096);
  for _ in 0..4_096 {
    let member = single(block_on(store.srandmember(b"s", None)).unwrap()).unwrap();
    assert!(seed_li.contains(&member));
    ordered.push(member);
  }
  ordered.sort();
  let mut unique = ordered.clone();
  unique.dedup();
  assert!(
    unique.len() >= 180,
    "only {} distinct members were drawn",
    unique.len()
  );

  let mut cnt_li = Vec::new();
  let mut idx = 0;
  while idx < ordered.len() {
    let member = &ordered[idx];
    let mut cnt = 0;
    while idx < ordered.len() && &ordered[idx] == member {
      cnt += 1;
      idx += 1;
    }
    cnt_li.push(cnt);
  }
  let max_cnt = cnt_li.iter().copied().max().unwrap_or(0);
  assert!(max_cnt <= 400, "one member dominated the draws");
}

#[test]
fn srandmember_external_count_shapes() {
  let store = store();
  let seed_li = member_li("m", 256);
  block_on(store.sadd(b"s", &seed_li)).unwrap();

  let hundred = list(block_on(store.srandmember(b"s", Some(100))).unwrap());
  assert_eq!(hundred.len(), 100);
  let mut unique = hundred.clone();
  unique.sort();
  unique.dedup();
  assert_eq!(unique.len(), 100);
  assert!(hundred.iter().all(|member| seed_li.contains(member)));

  let mut all = list(block_on(store.srandmember(b"s", Some(1_000))).unwrap());
  all.sort();
  assert_eq!(all, seed_li);

  let repeated = list(block_on(store.srandmember(b"s", Some(-50))).unwrap());
  assert_eq!(repeated.len(), 50);
  assert!(repeated.iter().all(|member| seed_li.contains(member)));
}

#[test]
fn srandmember_distinct_count_fills_the_reply_when_the_cursor_wraps() {
  let store = store();
  let seed_li = member_li("m", 256);
  block_on(store.sadd(b"s", &seed_li)).unwrap();
  // A random cursor past the first two rows makes the first scan short, so the
  // continuation must wrap to the rows before it and still fill the reply.
  for _ in 0..32 {
    let sample = list(block_on(store.srandmember(b"s", Some(255))).unwrap());
    assert_eq!(sample.len(), 255, "wrapped sample returned a short reply");
    let mut unique = sample.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), 255);
    assert!(sample.iter().all(|member| seed_li.contains(member)));
  }
}

#[test]
fn srandmember_positive_count_above_the_negative_cap_returns_every_member() {
  let store = store();
  let seed_li = member_li("m", 5);
  block_on(store.sadd(b"s", &seed_li)).unwrap();
  let mut all = list(block_on(store.srandmember(b"s", Some(2_000_000))).unwrap());
  all.sort();
  assert_eq!(all, seed_li);

  let large_li = member_li("x", 200);
  block_on(store.sadd(b"ext", &large_li)).unwrap();
  let mut all = list(block_on(store.srandmember(b"ext", Some(2_000_000))).unwrap());
  all.sort();
  assert_eq!(all, large_li);

  assert!(list(block_on(store.srandmember(b"missing", Some(2_000_000))).unwrap()).is_empty());
  assert!(matches!(
    block_on(store.srandmember(b"s", Some(-1_000_001))),
    Err(Error::TooLarge)
  ));
}

#[test]
fn spop_removes_every_member_exactly_once() {
  let store = store();
  let seed_li = member_li("m", 100);
  block_on(store.sadd(b"s", &seed_li)).unwrap();

  let mut popped = Vec::new();
  for _ in 0..200 {
    if block_on(store.scard(b"s")).unwrap() == 0 {
      break;
    }
    popped.extend(list(block_on(store.spop(b"s", Some(7))).unwrap()));
  }
  popped.sort();
  let mut unique = popped.clone();
  unique.dedup();
  assert_eq!(unique.len(), popped.len());
  assert_eq!(popped, seed_li);
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 0);
}

#[test]
fn spop_count_zero_and_full_and_negative() {
  let store = store();
  block_on(store.sadd(b"s", &member_li("m", 50))).unwrap();
  assert!(list(block_on(store.spop(b"s", Some(0))).unwrap()).is_empty());
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 50);
  assert!(matches!(
    block_on(store.spop(b"s", Some(-1))),
    Err(Error::BadCount)
  ));

  let all = list(block_on(store.spop(b"s", Some(500))).unwrap());
  assert_eq!(all.len(), 50);
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 0);

  assert_eq!(
    single(block_on(store.spop(b"missing", None)).unwrap()),
    None
  );
  assert!(list(block_on(store.spop(b"missing", Some(3))).unwrap()).is_empty());
}

#[test]
fn spop_single_removes_the_returned_member() {
  let store = store();
  let seed_li = member_li("m", 5);
  block_on(store.sadd(b"s", &seed_li)).unwrap();
  let member = single(block_on(store.spop(b"s", None)).unwrap()).unwrap();
  assert!(!block_on(store.sismember(b"s", &member)).unwrap());
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 4);
}

/// Builds the card case: every `x` member sorts before every `n` member.
fn selective_member_li(x_cnt: usize, n_cnt: usize) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(x_cnt + n_cnt);
  for idx in 0..x_cnt {
    out.push(format!("a{idx:05}x").into_bytes());
  }
  for idx in 0..n_cnt {
    out.push(format!("b{idx:05}n").into_bytes());
  }
  out
}

#[test]
fn sscan_selective_match_batches_instead_of_row_by_row() {
  let f = fixture();
  block_on(f.store.sadd(b"s", &selective_member_li(4_095, 36_865))).unwrap();
  let before = f.cluster.scan_call_cnt();
  let cfg = SScanCfg {
    pattern: Some(b"*x".to_vec()),
    count: 4_096,
  };
  let page = block_on(f.store.sscan(b"s", &SScanCursor::start(), &cfg)).unwrap();
  let calls = f.cluster.scan_call_cnt() - before;
  assert_eq!(page.member_li.len(), 4_095);
  assert!(
    calls <= 40,
    "a single missing match degraded into {calls} serial scans"
  );
}

#[test]
fn sscan_unfiltered_small_count_reads_a_small_page() {
  let f = fixture();
  block_on(f.store.sadd(b"s", &member_li("m", 1_000))).unwrap();
  let before = f.cluster.scan_limit_li().len();
  let cfg = SScanCfg {
    pattern: None,
    count: 10,
  };
  let page = block_on(f.store.sscan(b"s", &SScanCursor::start(), &cfg)).unwrap();
  assert_eq!(page.member_li.len(), 10);
  let limit_li = f.cluster.scan_limit_li();
  let new_li = &limit_li[before.min(limit_li.len())..];
  assert!(
    new_li.iter().all(|&limit| limit <= 10),
    "unfiltered small count read a large page: {new_li:?}"
  );
}

#[test]
fn sscan_short_page_fills_quota_without_skipping() {
  let f = fixture();
  let seed_li: Vec<Vec<u8>> = (0..14)
    .map(|idx| format!("m{idx:02}").into_bytes())
    .collect();
  block_on(f.store.sadd(b"s", &seed_li)).unwrap();
  let cfg = SScanCfg {
    pattern: Some(b"m0[17]".to_vec()),
    count: 2,
  };
  let before = f.cluster.scan_call_cnt();
  let page = block_on(f.store.sscan(b"s", &SScanCursor::start(), &cfg)).unwrap();
  let calls = f.cluster.scan_call_cnt() - before;
  assert_eq!(page.member_li.len(), 2);
  assert!(
    !page.cursor.is_start(),
    "a short page that filled the quota must not finish the scan"
  );
  assert!(calls <= 2, "short page took {calls} serial reads");
  let rest = block_on(f.store.sscan(b"s", &page.cursor, &cfg)).unwrap();
  assert!(rest.member_li.is_empty());
  assert!(rest.cursor.is_start());
}

#[test]
fn sscan_binary_prefix_pages_cover_every_member_once() {
  let f = fixture();
  let mut seed_li = Vec::with_capacity(600);
  for idx in 0..300_u16 {
    let mut member = vec![0xff, 0x00];
    member.extend_from_slice(&idx.to_be_bytes());
    member.push(0);
    seed_li.push(member);
  }
  for idx in 0..300_u16 {
    let mut member = vec![0x00, 0xff];
    member.extend_from_slice(&idx.to_be_bytes());
    seed_li.push(member);
  }
  block_on(f.store.sadd(b"s", &seed_li)).unwrap();

  let mut got = scan_all(
    &f.store,
    b"s",
    &SScanCfg {
      pattern: None,
      count: 37,
    },
  );
  got.sort();
  let mut expected = seed_li.clone();
  expected.sort();
  assert_eq!(got, expected);

  let mut matched = scan_all(
    &f.store,
    b"s",
    &SScanCfg {
      pattern: Some(vec![0xff, b'*']),
      count: 29,
    },
  );
  matched.sort();
  let mut expected: Vec<Vec<u8>> = expected.into_iter().filter(|m| m[0] == 0xff).collect();
  expected.sort();
  assert_eq!(matched, expected);
}

#[test]
fn sscan_around_region_split_keeps_cursor_order() {
  let f = fixture();
  let seed_li = member_li("m", 500);
  block_on(f.store.sadd(b"s", &seed_li)).unwrap();
  let version = f.version(b"s");
  let phys = PhysDb::identity(db().get());
  let split_key = f
    .keyspace
    .pack(&set_data_key(org(), phys, version, b"m250"));
  assert!(f.cluster.split_region(&split_key).is_some());
  let mut got = scan_all(
    &f.store,
    b"s",
    &SScanCfg {
      pattern: None,
      count: 61,
    },
  );
  got.sort();
  assert_eq!(got, seed_li);
}
