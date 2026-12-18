use core::slice;

use anydb_valkey_store::{
  ADAPTIVE_COUNTER_SHARD_CNT, ADAPTIVE_COUNTER_SPLIT_THRESHOLD, AdaptiveCounter, COUNTER_SHARD_CNT,
  CounterDelta, CounterPlan, KeyValue, ONE_PC_MAX_MUTATION_CNT, ValkeyMeta, ValkeyType, ZAddCfg,
  ZItem, counter_shard_of, counter_slot_key, encode_meta, hash_meta_empty, meta_key,
  zset_meta_empty,
};

use super::fixture::{Fixture, block_on, fixture, org, phys};

impl Fixture {
  /// Writes a promoted metadata row plus the given signed shard values.
  fn seed_sharded(&self, key: &[u8], kind: ValkeyType, version: u64, shard_li: &[(u8, i64)]) {
    let mut meta = ValkeyMeta::new(kind, version);
    meta.encoding = 1;
    meta.len_mode = 1;
    meta.exact_len = -1;
    meta.ext_header = match kind {
      // Promotion keeps the fixed hash record, so the persistent field count
      // still describes the rows the container already owns.
      ValkeyType::Hash => self
        .meta(key)
        .map_or_else(hash_meta_empty, |current| current.ext_header),
      ValkeyType::ZSet => zset_meta_empty(),
      _ => Vec::new(),
    };
    let mut write_li = vec![(
      self.keyspace.pack(&meta_key(org(), phys(), key)),
      Some(encode_meta(&meta).unwrap()),
    )];
    for (slot, value) in shard_li {
      write_li.push((
        self
          .keyspace
          .pack(&counter_slot_key(org(), phys(), version, *slot)),
        Some(CounterDelta::encode(*value).to_vec()),
      ));
    }
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }

  /// Writes one external metadata row whose counter is still inline.
  fn seed_cold(&self, key: &[u8], kind: ValkeyType, version: u64, len: i64) {
    let mut meta = ValkeyMeta::new(kind, version);
    meta.encoding = 1;
    meta.len_mode = 0;
    meta.exact_len = len;
    meta.ext_header = match kind {
      ValkeyType::Hash => hash_meta_empty(),
      ValkeyType::ZSet => zset_meta_empty(),
      _ => Vec::new(),
    };
    let write_li = vec![(
      self.keyspace.pack(&meta_key(org(), phys(), key)),
      Some(encode_meta(&meta).unwrap()),
    )];
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }
}

/// Distinct keys that cover shard zero and `cnt - 1` further shards.
fn multi_shard_key_li(prefix: &str, cnt: usize) -> Vec<Vec<u8>> {
  let mut out = Vec::with_capacity(cnt);
  let mut idx = 0_u32;
  while out.is_empty() {
    let key = format!("{prefix}{idx}").into_bytes();
    idx += 1;
    if counter_shard_of(&key) == 0 {
      out.push(key);
    }
  }
  let mut slot_li = vec![0_u8];
  while out.len() < cnt {
    let key = format!("{prefix}{idx}").into_bytes();
    idx += 1;
    let slot = counter_shard_of(&key);
    if slot_li.contains(&slot) {
      continue;
    }
    slot_li.push(slot);
    out.push(key);
  }
  out
}

#[test]
fn cold_counter_stays_inline_with_one_mutation() {
  let mut counter = AdaptiveCounter::cold(0);
  for expected in 1..=32 {
    let plan = counter.apply(b"field", 1).unwrap();
    assert_eq!(plan, CounterPlan::Inline { len: expected });
    assert_eq!(plan.mutation_cnt(), 1);
    assert!(plan.mutation_cnt() <= 3);
    assert!(!counter.sharded());
  }
  assert_eq!(counter.len(), 32);
  let plan = counter.apply(b"field", 1).unwrap();
  assert!(plan.mutation_cnt() <= ONE_PC_MAX_MUTATION_CNT);
}

#[test]
fn meta_round_trips_the_inline_length_and_sharded_mode() {
  let mut meta = ValkeyMeta::new(ValkeyType::Hash, 1);
  meta.exact_len = 9;
  let counter = AdaptiveCounter::from_meta(&meta);
  assert_eq!(counter.len(), 9);
  assert!(!counter.sharded());
  meta.len_mode = 1;
  meta.exact_len = -1;
  let counter = AdaptiveCounter::from_meta(&meta);
  assert!(counter.sharded());
}

#[test]
fn threshold_and_conflict_promote_to_sixty_four_shards() {
  let mut counter = AdaptiveCounter::cold(ADAPTIVE_COUNTER_SPLIT_THRESHOLD);
  let plan = counter.apply(b"field", 1).unwrap();
  let CounterPlan::Promote { base, slot, delta } = plan else {
    panic!("expected promotion");
  };
  assert_eq!(base, ADAPTIVE_COUNTER_SPLIT_THRESHOLD);
  assert_eq!(slot, AdaptiveCounter::shard_of(b"field"));
  assert_eq!(delta, 1);
  assert_eq!(plan.mutation_cnt(), 2);
  assert!(counter.sharded());

  let next = counter.apply(b"other", 3).unwrap();
  assert_eq!(
    next,
    CounterPlan::Shard {
      slot: AdaptiveCounter::shard_of(b"other"),
      delta: 3
    }
  );
  assert_eq!(next.mutation_cnt(), 1);

  let mut cold = AdaptiveCounter::cold(7);
  assert!(cold.promote_on_conflict());
  assert!(cold.sharded());
  assert!(!cold.promote_on_conflict());
  assert_eq!(ADAPTIVE_COUNTER_SHARD_CNT, 64);
}

#[test]
fn shard_selection_is_stable_and_bounded() {
  let slot = AdaptiveCounter::shard_of(b"member:1");
  assert!(slot < ADAPTIVE_COUNTER_SHARD_CNT);
  assert_eq!(slot, AdaptiveCounter::shard_of(b"member:1"));
  assert!(AdaptiveCounter::shard_of(b"member:2") < ADAPTIVE_COUNTER_SHARD_CNT);
}

#[test]
fn plan_writes_only_the_target_shard_row() {
  let slot = AdaptiveCounter::shard_of(b"field");
  let plan = CounterPlan::Shard { slot, delta: -7 };
  let mut shard_li = [0_i64; 64];
  shard_li[usize::from(slot)] = 10;
  let mut mutation_li = Vec::new();
  AdaptiveCounter::cold(0).push_mutation_li(
    (org(), phys(), 11),
    plan,
    &mut shard_li,
    &mut mutation_li,
  );
  assert_eq!(mutation_li.len(), 1);
  assert_eq!(
    mutation_li[0].key,
    counter_slot_key(org(), phys(), 11, slot)
  );
  // The stored shard value is accumulated, not overwritten by the delta.
  assert_eq!(mutation_li[0].value, CounterDelta::encode(3));
  assert_eq!(shard_li[usize::from(slot)], 3);

  let promote = CounterPlan::Promote {
    base: 5,
    slot: 3,
    delta: 2,
  };
  let mut shard_li = [0_i64; 64];
  let mut mutation_li = Vec::new();
  AdaptiveCounter::cold(0).push_mutation_li(
    (org(), phys(), 11),
    promote,
    &mut shard_li,
    &mut mutation_li,
  );
  assert_eq!(mutation_li.len(), 2);
  // The inline total seeds shard zero, and the promoting delta lands on its
  // own shard.
  assert_eq!(mutation_li[0].key, counter_slot_key(org(), phys(), 11, 0));
  assert_eq!(mutation_li[0].value, CounterDelta::encode(5));
  assert_eq!(mutation_li[1].key, counter_slot_key(org(), phys(), 11, 3));
  assert_eq!(mutation_li[1].value, CounterDelta::encode(2));
}

#[test]
fn promotion_into_shard_zero_merges_the_seed_and_delta() {
  let mut shard_li = [0_i64; 64];
  shard_li[0] = 10;
  let mut mutation_li = Vec::new();
  AdaptiveCounter::cold(0).push_mutation_li(
    (org(), phys(), 11),
    CounterPlan::Promote {
      base: 5,
      slot: 0,
      delta: 2,
    },
    &mut shard_li,
    &mut mutation_li,
  );
  assert_eq!(mutation_li.len(), 1);
  assert_eq!(mutation_li[0].key, counter_slot_key(org(), phys(), 11, 0));
  assert_eq!(mutation_li[0].value, CounterDelta::encode(7));
  assert_eq!(shard_li[0], 7);
}

#[test]
fn promotion_survives_a_later_shard_zero_increment() {
  let scope = (org(), phys(), 11);
  let counter = AdaptiveCounter::cold(0);
  let mut shard_li = [0_i64; 64];
  let mut mutation_li = Vec::new();
  // An unordered batch visits a non-zero shard first: crossing the threshold
  // seeds shard zero with the inline total.
  counter.push_mutation_li(
    scope,
    CounterPlan::Promote {
      base: 100,
      slot: 3,
      delta: 1,
    },
    &mut shard_li,
    &mut mutation_li,
  );
  // Shard zero is visited afterwards and must accumulate onto that seed
  // instead of replacing it with its bare delta.
  counter.push_mutation_li(
    scope,
    CounterPlan::Shard { slot: 0, delta: 4 },
    &mut shard_li,
    &mut mutation_li,
  );
  assert_eq!(shard_li[0], 104);
  assert_eq!(shard_li[3], 1);
  let zero_key = counter_slot_key(org(), phys(), 11, 0);
  let zero_li: Vec<_> = mutation_li
    .iter()
    .filter(|entry| entry.key == zero_key)
    .collect();
  assert_eq!(zero_li.len(), 1);
  assert_eq!(zero_li[0].value, CounterDelta::encode(104));
}

#[test]
fn shard_snapshot_sums_to_the_container_total() {
  let mut shard_li = [0_i64; 64];
  shard_li[3] = 7;
  shard_li[17] = 5;
  assert_eq!(AdaptiveCounter::total(&shard_li), 12);
  shard_li[0] = -2;
  assert_eq!(AdaptiveCounter::total(&shard_li), 10);
}

#[test]
fn a_cross_threshold_batch_keeps_shard_zero_and_exact_totals() {
  let f = fixture();
  let base = ADAPTIVE_COUNTER_SPLIT_THRESHOLD;
  let batch_cnt = 5_i64;
  let key_li = multi_shard_key_li("m", usize::try_from(batch_cnt).unwrap());
  let total = base + batch_cnt;
  let seed0 = base + 1;
  // The first visited shard crosses the threshold. Including shard zero and
  // several other shards in one batch exercises the promotion seed path for
  // every map iteration order.

  f.seed_cold(b"h", ValkeyType::Hash, 41, base);
  let pair_li: Vec<KeyValue> = key_li
    .iter()
    .map(|field| (field.clone(), b"v".to_vec()))
    .collect();
  assert_eq!(
    block_on(f.store.hset(b"h", &pair_li)).unwrap(),
    u64::try_from(batch_cnt).unwrap()
  );
  let meta = f.meta(b"h").unwrap();
  assert_eq!(meta.len_mode, 1);
  assert_eq!(meta.exact_len, -1);
  assert_eq!(
    block_on(f.store.hlen(b"h")).unwrap(),
    u64::try_from(total).unwrap()
  );
  assert_eq!(f.shard(41, 0), seed0);
  assert_eq!(f.shard_sum(41), total);

  f.seed_cold(b"s", ValkeyType::Set, 42, base);
  assert_eq!(
    block_on(f.store.sadd(b"s", &key_li)).unwrap(),
    u64::try_from(batch_cnt).unwrap()
  );
  let meta = f.meta(b"s").unwrap();
  assert_eq!(meta.len_mode, 1);
  assert_eq!(
    block_on(f.store.scard(b"s")).unwrap(),
    u64::try_from(total).unwrap()
  );
  assert_eq!(f.shard(42, 0), seed0);
  assert_eq!(f.shard_sum(42), total);

  f.seed_cold(b"z", ValkeyType::ZSet, 43, base);
  let item_li: Vec<ZItem> = key_li
    .iter()
    .map(|member| ZItem::new(1.0, member.clone()))
    .collect();
  let outcome = block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(outcome.added, u64::try_from(batch_cnt).unwrap());
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.len_mode, 1);
  assert_eq!(
    block_on(f.store.zcard(b"z")).unwrap(),
    u64::try_from(total).unwrap()
  );
  assert_eq!(f.shard(43, 0), seed0);
  assert_eq!(f.shard_sum(43), total);
}

#[test]
fn deleting_promoted_elements_in_any_shard_reaches_zero() {
  let f = fixture();
  let field_li = multi_shard_key_li("d", usize::from(COUNTER_SHARD_CNT));
  // One kibibyte per value keeps the whole container external, so every field
  // row exists before the counter promotes.
  let pair_li: Vec<KeyValue> = field_li
    .iter()
    .map(|field| (field.clone(), vec![b'v'; 1_024]))
    .collect();
  let cnt = u64::try_from(field_li.len()).unwrap();
  assert_eq!(block_on(f.store.hset(b"h", &pair_li)).unwrap(), cnt);
  let meta = f.meta(b"h").unwrap();
  let version = meta.version;
  assert_eq!(meta.len_mode, 0);
  // Promotion seeds the whole historical base into shard zero, leaving every
  // other shard empty even though the old fields hash across all of them.
  f.seed_sharded(
    b"h",
    ValkeyType::Hash,
    version,
    &[(0, i64::try_from(cnt).unwrap())],
  );
  assert_eq!(f.shard_sum(version), i64::try_from(cnt).unwrap());

  let mut delete_li: Vec<&Vec<u8>> = field_li
    .iter()
    .filter(|field| counter_shard_of(field.as_slice()) != 0)
    .collect();
  delete_li.extend(
    field_li
      .iter()
      .filter(|field| counter_shard_of(field.as_slice()) == 0),
  );
  let mut remaining = i64::try_from(cnt).unwrap();
  for field in delete_li {
    let slot = counter_shard_of(field);
    let before = f.shard(version, slot);
    remaining -= 1;
    assert_eq!(
      block_on(f.store.hdel(b"h", slice::from_ref(field))).unwrap(),
      1
    );
    if remaining == 0 {
      break;
    }
    // Removing a pre-promotion field that hashes to an empty shard drives that
    // shard negative, keeping the summed total one lower per removal.
    assert_eq!(f.shard(version, slot), before - 1);
    assert_eq!(f.shard_sum(version), remaining);
    assert_eq!(
      block_on(f.store.hlen(b"h")).unwrap(),
      u64::try_from(remaining).unwrap()
    );
  }
  // The last removal zeroes the total and drops the container metadata.
  assert!(f.meta(b"h").is_none());
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 0);
}
