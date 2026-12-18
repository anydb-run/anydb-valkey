//! Regression tests for mixed persistent and expiring hash fields.

use core::{result::Result as CoreResult, slice::from_ref};

use anydb_kv::{KvError, TiKvTxn};
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, CounterDelta, Error, FieldExpireCond, GcDrain, HASH_ENC_EXTERNAL,
  HASH_EXPIRY_LEVEL_BASE, HASH_EXPIRY_LEVEL_CNT, HScanCfg, HScanCursor, KeyValue, Result, TxnHook,
  ValkeyStore, counter_shard_of, counter_slot_key, encode_meta, hash_expiry_key, hash_meta_empty,
  meta_key,
};

use super::fixture::{Fixture, block_on, fixture, now_ms, org, phys, set_now};

/// Model slot of one hash field: optional deadline and value.
type FieldSlot = Option<(u64, Vec<u8>)>;
/// Number of HLEN reads measured by one scan-cost sample.
const HLEN_SCAN_REPEAT: u64 = 4;
/// Upper bound on scan pages issued by one bounded HLEN read.
const HLEN_SCAN_PAGE_PER_READ_MAX: u64 = 8;
/// Upper bound on scan limits summed by one bounded HLEN read.
const HLEN_SCAN_ROW_PER_READ_MAX: u64 = 2_048;

/// Scan cost observed while repeating one HLEN read.
#[derive(Debug, PartialEq, Eq)]
struct ScanCost {
  page_cnt: u64,
  row_bound: u64,
}

fn pair(field: &[u8], value: &[u8]) -> KeyValue {
  (field.to_vec(), value.to_vec())
}

fn field_pair_li(prefix: &str, cnt: usize) -> Vec<KeyValue> {
  (0..cnt)
    .map(|idx| pair(format!("{prefix}{idx:04}").into_bytes().as_slice(), b"v"))
    .collect()
}

/// Encodes the fixed external hash metadata record.
fn expiry_meta(persist: u64, min: u64, max: u64) -> Vec<u8> {
  let empty = hash_meta_empty();
  assert_eq!(empty.len(), 25);
  let mut out = empty;
  out[0] = u8::from(max != 0);
  out[1..9].copy_from_slice(&persist.to_be_bytes());
  out[9..17].copy_from_slice(&min.to_be_bytes());
  out[17..25].copy_from_slice(&max.to_be_bytes());
  out
}

/// Writes the ordered expiry count tree of a synthetic deadline list.
///
/// `deadline_li` must be sorted by deadline and contain distinct deadlines; the
/// helper merges consecutive entries sharing a prefix, so one level emits one
/// row per distinct prefix.
fn push_expiry_tree(txn: &mut TiKvTxn<MockTiKvClient>, version: u64, deadline_li: &[(u64, u64)]) {
  for level in HASH_EXPIRY_LEVEL_BASE..=HASH_EXPIRY_LEVEL_CNT {
    let prefix_len = usize::from(level);
    let mut idx = 0_usize;
    while idx < deadline_li.len() {
      let bytes = deadline_li[idx].0.to_be_bytes();
      let prefix = &bytes[..prefix_len];
      let mut cnt = 0_u64;
      let mut next = idx;
      while next < deadline_li.len() {
        let other = deadline_li[next].0.to_be_bytes();
        if &other[..prefix_len] != prefix {
          break;
        }
        cnt = cnt
          .checked_add(deadline_li[next].1)
          .expect("synthetic count fits");
        next += 1;
      }
      let key = hash_expiry_key(org(), phys(), version, level, prefix);
      txn.put(&key, &cnt.to_be_bytes()).unwrap();
      idx = next;
    }
  }
}

/// Seeds a mixed external hash with synthetic field counts.
fn seed_mixed_external(
  f: &Fixture,
  persist: u64,
  min: u64,
  max: u64,
  deadline_li: &[(u64, u64)],
) -> (Vec<u8>, u64) {
  block_on(
    f.store
      .hset(b"h", &[pair(b"persist", vec![b'x'; 70_000].as_slice())]),
  )
  .unwrap();
  let mut meta = f.meta(b"h").unwrap();
  assert_eq!(meta.encoding_tag(), HASH_ENC_EXTERNAL);
  let timed: u64 = deadline_li
    .iter()
    .map(|(_, cnt)| *cnt)
    .fold(0_u64, u64::saturating_add);
  meta.exact_len = i64::try_from(persist.saturating_add(timed)).unwrap();
  meta.ext_header = expiry_meta(persist, min, max);
  let version = meta.version;
  let key = meta_key(org(), phys(), b"h");
  let mut txn = block_on(f.store.begin_txn()).unwrap();
  txn.put(&key, &encode_meta(&meta).unwrap()).unwrap();
  push_expiry_tree(&mut txn, version, deadline_li);
  block_on(txn.commit()).unwrap();
  (key, version)
}

/// Measures scan pages and the scan-limit sum of repeated HLEN reads.
fn measure_hlen_scan(f: &Fixture, expected: u64, repeat_cnt: u64) -> ScanCost {
  let before_cnt = f.cluster.scan_call_cnt();
  let limit_before = f.cluster.scan_limit_li().len();
  for _ in 0..repeat_cnt {
    assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), expected);
  }
  let page_cnt = f.cluster.scan_call_cnt().saturating_sub(before_cnt);
  let limit_li = f.cluster.scan_limit_li();
  let new_li = &limit_li[limit_before.min(limit_li.len())..];
  let row_bound = new_li
    .iter()
    .map(|&limit| u64::from(limit))
    .fold(0_u64, u64::saturating_add);
  ScanCost {
    page_cnt,
    row_bound,
  }
}

/// Seeds one external hash whose expired field count is split across shared
/// deadlines and whose metadata keeps one persistent plus one future field so
/// the all-expired fast path is bypassed.
fn seed_expired_scale(
  f: &Fixture,
  deadline_cnt: usize,
  field_per_deadline: u64,
  span_ms: u64,
) -> u64 {
  let base = now_ms();
  let stride = span_ms / u64::try_from(deadline_cnt).unwrap();
  assert!(stride > 0);
  let future = base + span_ms + 10_000;
  let mut deadline_li: Vec<(u64, u64)> = (0..deadline_cnt)
    .map(|idx| (base + idx as u64 * stride, field_per_deadline))
    .collect();
  deadline_li.push((future, 1));
  seed_mixed_external(f, 1, base, future, &deadline_li);
  base + span_ms + 1
}

#[test]
fn mixed_persistent_and_expired_hlen_reads_do_not_scale_with_expiry() {
  let f = fixture();
  let deadline = now_ms();
  let (_key, _version) = seed_mixed_external(&f, 1, deadline, deadline, &[(deadline, 1_000_000)]);
  // Freeze the background cleaner and repeat the read a fixed number of times.
  let before = f.cluster.scan_call_cnt();
  for _ in 0..8 {
    assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 1);
  }
  let delta = f.cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(
    delta, 0,
    "all-expired fast path scanned {delta} expiry pages"
  );
}

#[test]
fn partial_expiry_prefix_count_stays_bounded_for_scale() {
  let small = fixture();
  let small_now = seed_expired_scale(&small, 1_000, 10, 100_000);
  set_now(small_now);
  let small_cost = measure_hlen_scan(&small, 2, HLEN_SCAN_REPEAT);
  assert!(
    small_cost.page_cnt > 0,
    "small scale must execute the bounded prefix query"
  );
  assert!(small_cost.page_cnt <= HLEN_SCAN_REPEAT * HLEN_SCAN_PAGE_PER_READ_MAX);
  assert!(small_cost.row_bound <= HLEN_SCAN_REPEAT * HLEN_SCAN_ROW_PER_READ_MAX);

  let large = fixture();
  let large_now = seed_expired_scale(&large, 10_000, 100, 100_000);
  set_now(large_now);
  let large_cost = measure_hlen_scan(&large, 2, HLEN_SCAN_REPEAT);
  assert!(
    large_cost.page_cnt > 0,
    "million-field scale must not use the all-expired fast path"
  );
  assert!(large_cost.page_cnt <= HLEN_SCAN_REPEAT * HLEN_SCAN_PAGE_PER_READ_MAX);
  assert!(large_cost.row_bound <= HLEN_SCAN_REPEAT * HLEN_SCAN_ROW_PER_READ_MAX);
  assert!(large_cost.row_bound <= large_cost.page_cnt * 256);
}

#[test]
fn million_expired_field_read_stays_bounded_without_fast_path() {
  let f = fixture();
  let expired_cnt = 1_000_000_u64;
  let deadline_cnt = 10_000_usize;
  let field_per_deadline = expired_cnt / u64::try_from(deadline_cnt).unwrap();
  assert_eq!(
    field_per_deadline * u64::try_from(deadline_cnt).unwrap(),
    expired_cnt
  );
  let now = seed_expired_scale(&f, deadline_cnt, field_per_deadline, 100_000);
  set_now(now);
  let meta = f.meta(b"h").unwrap();
  let record = &meta.ext_header;
  assert_eq!(record[0] & 1, 1);
  assert!(u64::from_be_bytes(record[9..17].try_into().unwrap()) <= now);
  assert!(u64::from_be_bytes(record[17..25].try_into().unwrap()) > now);
  let cost = measure_hlen_scan(&f, 2, HLEN_SCAN_REPEAT);
  assert!(
    cost.page_cnt > 0,
    "million expired fields must query the prefix count tree"
  );
  assert!(cost.page_cnt <= HLEN_SCAN_REPEAT * HLEN_SCAN_PAGE_PER_READ_MAX);
  assert!(cost.row_bound <= HLEN_SCAN_REPEAT * HLEN_SCAN_ROW_PER_READ_MAX);
}

#[test]
fn old_deadline_crossing_level_base_boundary_is_counted() {
  let f = fixture();
  let now = now_ms();
  set_now(now);
  let old = now.saturating_sub(60 * 24 * 3_600 * 1_000);
  let future = now + 1_000;
  seed_mixed_external(&f, 1, old, future, &[(old, 3), (future, 2)]);
  let cost = measure_hlen_scan(&f, 3, HLEN_SCAN_REPEAT);
  assert!(cost.page_cnt <= HLEN_SCAN_REPEAT * HLEN_SCAN_PAGE_PER_READ_MAX);
  assert!(cost.row_bound <= HLEN_SCAN_REPEAT * HLEN_SCAN_ROW_PER_READ_MAX);
}

#[test]
fn mixed_external_reads_agree_at_one_logical_time() {
  let f = fixture();
  let base = now_ms();
  set_now(base);
  block_on(f.store.hset(b"h", &field_pair_li("f", 70))).unwrap();
  let field_li: Vec<Vec<u8>> = (0..70)
    .map(|idx| format!("f{idx:04}").into_bytes())
    .collect();
  // f000 expired before the read instant, f001 expires exactly at it, f002
  // expires just after it and f003 stays live far in the future.
  for (idx, deadline) in [
    (0_usize, base + 100),
    (1, base + 200),
    (2, base + 201),
    (3, base + 10_000),
  ] {
    assert_eq!(
      block_on(f.store.hpexpire_at(
        b"h",
        &[field_li[idx].clone()],
        i64::try_from(deadline).unwrap(),
        FieldExpireCond::Always
      ))
      .unwrap(),
      vec![1]
    );
  }
  set_now(base + 200);

  let live_cnt = 68_usize;
  assert_eq!(
    block_on(f.store.hlen(b"h")).unwrap(),
    u64::try_from(live_cnt).unwrap()
  );
  for idx in [0_usize, 1] {
    assert!(!block_on(f.store.hexists(b"h", &field_li[idx])).unwrap());
    assert_eq!(block_on(f.store.hget(b"h", &field_li[idx])).unwrap(), None);
    assert_eq!(
      block_on(f.store.hpttl(b"h", from_ref(&field_li[idx]))).unwrap(),
      vec![-2]
    );
    assert_eq!(
      block_on(f.store.hpexpiretime(b"h", from_ref(&field_li[idx]))).unwrap(),
      vec![-2]
    );
  }
  assert!(block_on(f.store.hexists(b"h", &field_li[2])).unwrap());
  assert_eq!(
    block_on(f.store.hget(b"h", &field_li[2])).unwrap(),
    Some(b"v".to_vec())
  );
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[field_li[2].clone()])).unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hpexpiretime(b"h", &[field_li[3].clone()])).unwrap(),
    vec![i64::try_from(base + 10_000).unwrap()]
  );
  assert_eq!(
    block_on(f.store.hpttl(b"h", &[field_li[4].clone()])).unwrap(),
    vec![-1]
  );
  let hgetall = block_on(f.store.hgetall(b"h")).unwrap();
  assert_eq!(hgetall.len(), live_cnt);
  assert!(!hgetall.iter().any(|(field, _)| field == &field_li[0]));
  assert!(!hgetall.iter().any(|(field, _)| field == &field_li[1]));
  assert_eq!(block_on(f.store.hkeys(b"h")).unwrap().len(), live_cnt);
  assert_eq!(block_on(f.store.hvals(b"h")).unwrap().len(), live_cnt);
  let mut cursor = HScanCursor::start();
  let mut scanned = 0_usize;
  let cfg = HScanCfg {
    pattern: None,
    count: 17,
    no_value: false,
  };
  loop {
    let page = block_on(f.store.hscan(b"h", &cursor, &cfg)).unwrap();
    scanned += page.pair_li.len();
    if page.cursor.is_start() {
      break;
    }
    cursor = page.cursor;
  }
  assert_eq!(scanned, live_cnt);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), live_cnt as u64);
  set_now(base + 201);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), live_cnt as u64 - 1);
  for _ in 0..8 {
    if block_on(f.store.drain_gc(8)).unwrap() == GcDrain::default() {
      break;
    }
  }
}

#[test]
fn renew_cancel_and_expired_cleanup_keep_counts_exact() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &field_pair_li("f", 70))).unwrap();
  let field_li = |idx: usize| vec![format!("f{idx:04}").into_bytes()];
  for (idx, deadline) in [
    (0_usize, base + 1_000),
    (1, base + 2_000),
    (2, base + 5_000),
  ] {
    assert_eq!(
      block_on(f.store.hpexpire_at(
        b"h",
        &field_li(idx),
        i64::try_from(deadline).unwrap(),
        FieldExpireCond::Always
      ))
      .unwrap(),
      vec![1]
    );
  }
  set_now(base + 1_001);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 69);
  // Renew f0001 while it is still live.
  assert_eq!(
    block_on(f.store.hpexpire_at(
      b"h",
      &field_li(1),
      i64::try_from(base + 4_000).unwrap(),
      FieldExpireCond::Gt
    ))
    .unwrap(),
    vec![1]
  );
  set_now(base + 2_001);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 69);
  set_now(base + 4_001);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 68);
  // Cancel the deadline of f0002 before it expires.
  assert_eq!(
    block_on(f.store.hpersist(b"h", &field_li(2))).unwrap(),
    vec![1]
  );
  set_now(base + 5_001);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 68);
  assert_eq!(
    block_on(f.store.hpttl(b"h", &field_li(2))).unwrap(),
    vec![-1]
  );
  // A past deadline deletes one more persistent field.
  assert_eq!(
    block_on(
      f.store
        .hexpire(b"h", &field_li(3), -1, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![2]
  );
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 67);
}

#[test]
fn inline_promotion_builds_expiry_tree_and_preserves_deadlines() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1"), pair(b"b", b"2")])).unwrap();
  assert_eq!(
    block_on(f.store.hpexpire_at(
      b"h",
      &[b"a".to_vec()],
      i64::try_from(base + 1_000).unwrap(),
      FieldExpireCond::Always
    ))
    .unwrap(),
    vec![1]
  );
  assert_eq!(
    block_on(f.store.hpexpire_at(
      b"h",
      &[b"b".to_vec()],
      i64::try_from(base + 5_000).unwrap(),
      FieldExpireCond::Always
    ))
    .unwrap(),
    vec![1]
  );
  let big = vec![b'x'; 70_000];
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"c", big.as_slice())])).unwrap(),
    1
  );
  let meta = f.meta(b"h").unwrap();
  assert_eq!(meta.encoding_tag(), HASH_ENC_EXTERNAL);
  assert_eq!(meta.exact_len, 3);
  set_now(base + 1_001);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 2);
  assert_eq!(block_on(f.store.hget(b"h", b"a")).unwrap(), None);
  assert_eq!(
    block_on(f.store.hget(b"h", b"b")).unwrap(),
    Some(b"2".to_vec())
  );
  assert_eq!(
    block_on(f.store.hget(b"h", b"c")).unwrap(),
    Some(big.clone())
  );
  set_now(base + 5_001);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 1);
}

#[test]
fn inline_promotion_drops_expired_fields_before_building_external_version() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &[pair(b"a", b"1"), pair(b"p", b"2")])).unwrap();
  assert_eq!(
    block_on(f.store.hpexpire_at(
      b"h",
      &[b"a".to_vec()],
      i64::try_from(base + 1_000).unwrap(),
      FieldExpireCond::Always
    ))
    .unwrap(),
    vec![1]
  );
  set_now(base + 1_001);
  let big = vec![b'x'; 70_000];
  assert_eq!(
    block_on(f.store.hset(b"h", &[pair(b"c", big.as_slice())])).unwrap(),
    1
  );
  let meta = f.meta(b"h").unwrap();
  assert_eq!(meta.encoding_tag(), HASH_ENC_EXTERNAL);
  assert_eq!(meta.exact_len, 2);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 2);
  assert_eq!(block_on(f.store.hget(b"h", b"a")).unwrap(), None);
  assert_eq!(
    block_on(f.store.hget(b"h", b"p")).unwrap(),
    Some(b"2".to_vec())
  );
}

#[test]
fn conflicting_expiry_write_retries_without_double_counting() {
  let f = fixture();
  let base = now_ms();
  block_on(f.store.hset(b"h", &field_pair_li("f", 70))).unwrap();
  let field_li = |idx: usize| vec![format!("f{idx:04}").into_bytes()];
  assert_eq!(
    block_on(f.store.hpexpire_at(
      b"h",
      &field_li(0),
      i64::try_from(base + 1_000).unwrap(),
      FieldExpireCond::Always
    ))
    .unwrap(),
    vec![1]
  );
  f.cluster.inject_prewrite_conflict();
  let deadline = i64::try_from(base + 10_000).unwrap();
  assert!(matches!(
    block_on(
      f.store
        .hpexpire_at(b"h", &field_li(1), deadline, FieldExpireCond::Always)
    ),
    Err(Error::Kv(KvError::Conflict))
  ));
  assert_eq!(
    block_on(
      f.store
        .hpexpire_at(b"h", &field_li(1), deadline, FieldExpireCond::Always)
    )
    .unwrap(),
    vec![1]
  );
  set_now(base + 1_001);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 69);
  assert_eq!(
    block_on(f.store.hpttl(b"h", &field_li(1))).unwrap(),
    vec![8_999]
  );
}

#[test]
fn randomized_mutation_match_a_live_field_model() {
  let f = fixture();
  let base = now_ms();
  set_now(base);
  block_on(f.store.hset(b"h", &field_pair_li("f", 70))).unwrap();
  let mut model: Vec<FieldSlot> = vec![Some((0, b"v".to_vec())); 70];
  let mut seed = 0x1234_5678_9abc_def0_u64;
  let mut next = || {
    seed = seed
      .wrapping_mul(6_364_136_223_846_793_005)
      .wrapping_add(1_442_695_040_888_963_407);
    (seed >> 33) as usize
  };
  let field_of = |idx: usize| format!("f{idx:04}").into_bytes();
  let live_of = |field: Option<&(u64, Vec<u8>)>, now: u64| match field {
    Some((deadline, _)) => *deadline == 0 || *deadline > now,
    None => false,
  };
  for step in 0..160_u64 {
    let now = base + step * 25;
    set_now(now);
    let idx = next() % model.len();
    let field = field_of(idx);
    match next() % 5 {
      0 => {
        // HSET clears any stored deadline.
        let value = format!("v{step}").into_bytes();
        let was_absent = !live_of(model[idx].as_ref(), now);
        let inserted = block_on(f.store.hset(b"h", &[pair(&field, value.as_slice())])).unwrap();
        assert_eq!(inserted, u64::from(was_absent));
        model[idx] = Some((0, value));
      }
      1 => {
        let deadline = now + 1 + (next() % 500) as u64;
        let status = block_on(f.store.hpexpire_at(
          b"h",
          from_ref(&field),
          i64::try_from(deadline).unwrap(),
          FieldExpireCond::Always,
        ))
        .unwrap();
        match status[0] {
          1 => {
            let (_, value) = model[idx].clone().expect("live field");
            model[idx] = Some((deadline, value));
          }
          -2 => model[idx] = None,
          other => panic!("unexpected status {other}"),
        }
      }
      2 => {
        let status = block_on(f.store.hpersist(b"h", from_ref(&field))).unwrap();
        match status[0] {
          1 => {
            let (_, value) = model[idx].clone().expect("live field");
            model[idx] = Some((0, value));
          }
          -1 => {}
          -2 => model[idx] = None,
          other => panic!("unexpected status {other}"),
        }
      }
      3 => {
        let removed = block_on(f.store.hdel(b"h", from_ref(&field))).unwrap();
        let expected = u64::from(live_of(model[idx].as_ref(), now));
        assert_eq!(removed, expected);
        model[idx] = None;
      }
      _ => {
        let expected = u64::from(live_of(model[idx].as_ref(), now));
        let found = block_on(f.store.hexists(b"h", &field)).unwrap();
        assert_eq!(u64::from(found), expected);
        let value = block_on(f.store.hget(b"h", &field)).unwrap();
        let expected_value = model[idx]
          .as_ref()
          .filter(|(deadline, _)| *deadline == 0 || *deadline > now)
          .map(|(_, value)| value.clone());
        assert_eq!(value, expected_value);
      }
    }
    if step % 16 == 15 {
      let live_cnt = model
        .iter()
        .filter(|entry| live_of(entry.as_ref(), now))
        .count() as u64;
      assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), live_cnt);
      let pair_li = block_on(f.store.hgetall(b"h")).unwrap();
      assert_eq!(pair_li.len() as u64, live_cnt);
      for entry in &mut model {
        if !live_of(entry.as_ref(), now) {
          *entry = None;
        }
      }
      assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), live_cnt);
    }
  }
}

/// Seeds a sharded metadata row plus exact per-slot counter rows.
fn promote_sharded_seeded(f: &Fixture, key: &[u8], pair_li: &[KeyValue]) {
  let mut meta = f.meta(key).unwrap();
  let version = meta.version;
  meta.len_mode = 1;
  meta.exact_len = -1;
  let mut shard_cnt = vec![0_i64; usize::from(COUNTER_SHARD_CNT)];
  for (field, _) in pair_li {
    shard_cnt[usize::from(counter_shard_of(field))] += 1;
  }
  let mut write_li = vec![(
    f.keyspace.pack(&meta_key(org(), phys(), key)),
    Some(encode_meta(&meta).unwrap()),
  )];
  for (slot, &cnt) in shard_cnt.iter().enumerate() {
    if cnt == 0 {
      continue;
    }
    let slot_key = counter_slot_key(org(), phys(), version, u8::try_from(slot).unwrap());
    write_li.push((
      f.keyspace.pack(&slot_key),
      Some(CounterDelta::encode(cnt).to_vec()),
    ));
  }
  let start_ts = f.cluster.tso_one();
  let commit_ts = f.cluster.tso_one();
  f.cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

/// Picks two field indices in distinct slots that each hold another field.
fn pick_conflict_pair(pair_li: &[KeyValue]) -> (usize, usize) {
  let mut shard_cnt = vec![0_usize; usize::from(COUNTER_SHARD_CNT)];
  for (field, _) in pair_li {
    shard_cnt[usize::from(counter_shard_of(field))] += 1;
  }
  let mut first: Option<(usize, u8)> = None;
  for (idx, (field, _)) in pair_li.iter().enumerate() {
    let slot = counter_shard_of(field);
    if shard_cnt[usize::from(slot)] < 2 {
      continue;
    }
    match first {
      Some((_, first_slot)) if first_slot == slot => {}
      Some((first_idx, _)) => return (first_idx, idx),
      None => first = Some((idx, slot)),
    }
  }
  panic!("expected two distinct slots with repeated fields");
}

/// Hook that commits one independent expiry-field delete before the outer
/// transaction reaches prewrite, forcing a real shared-node conflict.
struct InterleaveHook<'a> {
  store: &'a ValkeyStore<MockTiKvClient>,
  key: &'a [u8],
  field: &'a [u8],
}

impl TxnHook<MockTiKvClient> for InterleaveHook<'_> {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, Self::Error> {
    let removed = self.store.hdel(self.key, &[self.field.to_vec()]).await?;
    assert_eq!(removed, 1);
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> CoreResult<(), Self::Error> {
    Ok(())
  }
}

#[test]
fn concurrent_expiry_field_delete_conflicts_and_stays_exact() {
  let f = fixture();
  let base = now_ms();
  let pair_li = field_pair_li("f", 200);
  block_on(f.store.hset(b"h", &pair_li)).unwrap();
  let (first_idx, second_idx) = pick_conflict_pair(&pair_li);
  let sentinel_min_idx = (0..pair_li.len())
    .find(|&idx| idx != first_idx && idx != second_idx)
    .unwrap();
  let sentinel_max_idx = (0..pair_li.len())
    .find(|&idx| idx != first_idx && idx != second_idx && idx != sentinel_min_idx)
    .unwrap();
  for (idx, deadline) in [
    (sentinel_min_idx, base + 1_000),
    (first_idx, base + 2_000),
    (second_idx, base + 3_000),
    (sentinel_max_idx, base + 4_000),
  ] {
    assert_eq!(
      block_on(f.store.hpexpire_at(
        b"h",
        &[pair_li[idx].0.clone()],
        i64::try_from(deadline).unwrap(),
        FieldExpireCond::Always,
      ))
      .unwrap(),
      vec![1]
    );
  }
  promote_sharded_seeded(&f, b"h", &pair_li);
  let first_field = pair_li[first_idx].0.clone();
  let second_field = pair_li[second_idx].0.clone();
  let hook = InterleaveHook {
    store: &f.store,
    key: b"h",
    field: &second_field,
  };
  let outcome: Result<u64> = block_on(f.store.hdel_with_hook(b"h", from_ref(&first_field), &hook));
  assert!(matches!(outcome, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(
    block_on(f.store.hget(b"h", &first_field)).unwrap(),
    Some(b"v".to_vec())
  );
  assert_eq!(block_on(f.store.hget(b"h", &second_field)).unwrap(), None);
  assert_eq!(block_on(f.store.hdel(b"h", &[first_field])).unwrap(), 1);
  let version = f.meta(b"h").unwrap().version;
  assert_eq!(f.shard_sum(version), 198);
  for deadline in [base + 2_000, base + 3_000] {
    let leaf = hash_expiry_key(
      org(),
      phys(),
      version,
      HASH_EXPIRY_LEVEL_CNT,
      &deadline.to_be_bytes(),
    );
    let physical = f.keyspace.pack(&leaf);
    assert_eq!(f.cluster.get_value(&physical, f.cluster.tso_one()), None);
  }
  set_now(base + 2_500);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 197);
}
