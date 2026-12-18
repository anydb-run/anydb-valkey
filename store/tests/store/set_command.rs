use core::{slice, slice::from_ref};

use anydb_base::TimeoutBudget;
use anydb_kv::{KvError, TiKvTxn, TxnCfg, TxnMode};
use anydb_kv_mock::{MockTiKvClient, begin_mock};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, Error, GcDrain, KeyValue, SRandMember, SetCfg, ValkeyStore, counter_shard_of,
  meta_key, set_data_end, set_data_key, set_data_start, set_index_end, set_index_key,
  set_index_member_end, set_index_start, set_pos_decode, set_slot_len_key,
};

use super::fixture::{Fixture, block_on, fixture, now_ms, org, phys, set_now};

impl Fixture {
  fn row(&self, version: u64, member: &[u8]) -> Option<Vec<u8>> {
    let physical = self
      .keyspace
      .pack(&set_data_key(org(), phys(), version, member));
    self.cluster.get_value(&physical, self.cluster.tso_one())
  }

  fn index_pair_li(&self, version: u64) -> Vec<KeyValue> {
    let begin = self.keyspace.pack(&set_index_start(org(), phys(), version));
    let end = self.keyspace.pack(&set_index_end(org(), phys(), version));
    self
      .cluster
      .scan_range(&begin, &end, self.cluster.tso_one(), 4_096)
      .into_iter()
      .map(|(key, value)| (self.keyspace.strip(&key).unwrap().to_vec(), value))
      .collect()
  }

  fn member_index_pair_li(&self, version: u64) -> Vec<KeyValue> {
    let begin = self.keyspace.pack(&set_index_start(org(), phys(), version));
    let end = self
      .keyspace
      .pack(&set_index_member_end(org(), phys(), version));
    self
      .cluster
      .scan_range(&begin, &end, self.cluster.tso_one(), 4_096)
      .into_iter()
      .map(|(key, value)| (self.keyspace.strip(&key).unwrap().to_vec(), value))
      .collect()
  }

  fn data_pair_li(&self, version: u64) -> Vec<KeyValue> {
    let begin = self.keyspace.pack(&set_data_start(org(), phys(), version));
    let end = self.keyspace.pack(&set_data_end(org(), phys(), version));
    self
      .cluster
      .scan_range(&begin, &end, self.cluster.tso_one(), 4_096)
      .into_iter()
      .map(|(key, value)| (self.keyspace.strip(&key).unwrap().to_vec(), value))
      .collect()
  }

  fn assert_bidirectional_slot_map(&self, key: &[u8]) {
    let meta = self.meta(key).unwrap();
    let version = meta.version;
    let data_li = self.data_pair_li(version);
    let data_prefix = set_data_start(org(), phys(), version);
    let mut slot_len_li = [0_u64; COUNTER_SHARD_CNT as usize];
    for slot in 0..COUNTER_SHARD_CNT {
      let physical = self
        .keyspace
        .pack(&set_slot_len_key(org(), phys(), version, slot));
      slot_len_li[usize::from(slot)] = self
        .cluster
        .get_value(&physical, self.cluster.tso_one())
        .map(|raw| set_pos_decode(&raw).unwrap())
        .unwrap_or(0);
    }
    let total_slot_len: u64 = slot_len_li.iter().sum();
    assert_eq!(total_slot_len, u64::try_from(data_li.len()).unwrap());
    let index_li = self.member_index_pair_li(version);
    assert_eq!(index_li.len(), data_li.len());
    for (data_key, raw_pos) in &data_li {
      let member = data_key.strip_prefix(data_prefix.as_slice()).unwrap();
      let pos = set_pos_decode(raw_pos).unwrap();
      let slot = counter_shard_of(member);
      assert!(pos < slot_len_li[usize::from(slot)]);
      let expected_index_key = set_index_key(org(), phys(), version, slot, pos);
      let found = index_li
        .iter()
        .find(|(idx_key, _)| idx_key == &expected_index_key)
        .expect("reverse slot-pos index row must exist");
      assert_eq!(found.1.as_slice(), member);
    }
  }
}

/// Holds the exclusive metadata lock of one key until rolled back.
fn hold_meta_lock(f: &Fixture, key: &[u8]) -> TiKvTxn<MockTiKvClient> {
  let codec = f.cluster.codec("anydb").unwrap();
  let guard_key = meta_key(org(), phys(), key);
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
  block_on(guard.lock(&[guard_key], false)).unwrap();
  guard
}

fn drain_all(store: &ValkeyStore<MockTiKvClient>) -> GcDrain {
  let mut total = GcDrain::default();
  for _ in 0..64 {
    let drain = block_on(store.drain_gc(16)).unwrap();
    total.task_cnt += drain.task_cnt;
    if drain.task_cnt == 0 {
      break;
    }
  }
  total
}

fn member_li(prefix: &str, cnt: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| format!("{prefix}{idx:03}").into_bytes())
    .collect()
}

/// Forty-two distinct members that fit the 8 KiB inline cap, leaving room for
/// exactly one more member before the container must promote.
fn wide_member_li() -> Vec<Vec<u8>> {
  (0..42)
    .map(|idx| {
      let mut member = vec![b'w'; 192];
      member[..4].copy_from_slice(format!("{idx:04}").as_bytes());
      member
    })
    .collect()
}

#[test]
fn sadd_srem_membership_and_cardinality() {
  let f = fixture();
  let a = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
  assert_eq!(block_on(f.store.sadd(b"s", &a)).unwrap(), 3);
  assert_eq!(block_on(f.store.sadd(b"s", &a)).unwrap(), 0);
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 3);
  assert!(block_on(f.store.sismember(b"s", b"a")).unwrap());
  assert!(!block_on(f.store.sismember(b"s", b"x")).unwrap());
  assert_eq!(
    block_on(
      f.store
        .smismember(b"s", &[b"a".to_vec(), b"x".to_vec(), b"c".to_vec()])
    )
    .unwrap(),
    vec![true, false, true]
  );
  let mut live = block_on(f.store.smembers(b"s")).unwrap();
  live.sort();
  assert_eq!(live, a);
  assert_eq!(
    block_on(f.store.srem(b"s", &[b"a".to_vec(), b"x".to_vec()])).unwrap(),
    1
  );
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 2);
}

#[test]
fn inline_set_promotes_past_the_byte_threshold() {
  let f = fixture();
  let small = wide_member_li();
  assert_eq!(block_on(f.store.sadd(b"s", &small)).unwrap(), 42);
  let meta = f.meta(b"s").unwrap();
  assert_eq!(meta.encoding_tag(), 0);
  assert_eq!(meta.exact_len, 42);

  let mut extra = vec![b'p'; 64];
  extra[..7].copy_from_slice(b"promote");
  let extra_li = [extra.clone()];
  assert_eq!(block_on(f.store.sadd(b"s", &extra_li)).unwrap(), 1);
  let meta = f.meta(b"s").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  // The external set keeps its cardinality inline until the split threshold.
  assert_eq!(meta.exact_len, 43);
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 43);
  let extra_pos = set_pos_decode(&f.row(meta.version, &extra).unwrap()).unwrap();
  let extra_slot = counter_shard_of(&extra);
  let extra_index_key = set_index_key(org(), phys(), meta.version, extra_slot, extra_pos);
  let index_li = f.member_index_pair_li(meta.version);
  assert_eq!(index_li.len(), 43);
  assert!(
    index_li
      .iter()
      .any(|(key, value)| key == &extra_index_key && value == &extra)
  );
  f.assert_bidirectional_slot_map(b"s");
  assert_eq!(
    block_on(
      f.store
        .smismember(b"s", &[extra.clone(), small[0].clone(), b"absent".to_vec()])
    )
    .unwrap(),
    vec![true, true, false]
  );
}

#[test]
fn oversized_member_promotes_without_a_u16_cast_error() {
  let f = fixture();
  let small = [b"small".to_vec()];
  assert_eq!(block_on(f.store.sadd(b"big", &small)).unwrap(), 1);
  assert_eq!(f.meta(b"big").unwrap().encoding_tag(), 0);

  let big = vec![b'x'; 70_000];
  let big_li = [big.clone()];
  assert_eq!(block_on(f.store.sadd(b"big", &big_li)).unwrap(), 1);
  let meta = f.meta(b"big").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  assert_eq!(block_on(f.store.scard(b"big")).unwrap(), 2);
  assert!(block_on(f.store.sismember(b"big", &big)).unwrap());
  assert!(block_on(f.store.sismember(b"big", b"small")).unwrap());
  let big_pos = set_pos_decode(&f.row(meta.version, &big).unwrap()).unwrap();
  let big_slot = counter_shard_of(&big);
  let big_index_key = set_index_key(org(), phys(), meta.version, big_slot, big_pos);
  let index_li = f.member_index_pair_li(meta.version);
  assert_eq!(index_li.len(), 2);
  assert!(
    index_li
      .iter()
      .any(|(key, value)| key == &big_index_key && value == &big)
  );
  f.assert_bidirectional_slot_map(b"big");

  let mut got = block_on(f.store.smembers(b"big")).unwrap();
  got.sort();
  let mut expected = vec![b"small".to_vec(), big.clone()];
  expected.sort();
  assert_eq!(got, expected);
  assert_eq!(block_on(f.store.srem(b"big", &big_li)).unwrap(), 1);
  assert_eq!(block_on(f.store.scard(b"big")).unwrap(), 1);
  assert!(block_on(f.store.sismember(b"big", b"small")).unwrap());
}

#[test]
fn wrong_type_is_rejected_on_every_command() {
  let f = fixture();
  block_on(f.store.set(b"str", b"v", SetCfg::default())).unwrap();
  let pair = [b"a".to_vec()];
  assert!(matches!(
    block_on(f.store.sadd(b"str", &pair)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.srem(b"str", &pair)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.sismember(b"str", b"a")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.smismember(b"str", &pair)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.scard(b"str")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.smembers(b"str")),
    Err(Error::WrongType)
  ));

  block_on(f.store.sadd(b"set", &pair)).unwrap();
  assert!(matches!(
    block_on(f.store.smove(b"set", b"str", b"a")),
    Err(Error::WrongType)
  ));
}

#[test]
fn ttl_expiry_drops_the_container_and_queues_gc() {
  let f = fixture();
  let seed_li = member_li("t", 70);
  block_on(f.store.sadd(b"s", &seed_li)).unwrap();
  let meta = f.meta(b"s").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  assert!(block_on(f.store.expire(b"s", 1)).unwrap());

  set_now(now_ms() + 2_000);
  // The read path reports zero but leaves cleanup to the bounded GC drain.
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 0);
  assert!(f.meta(b"s").is_some());

  drain_all(&f.store);
  assert!(f.meta(b"s").is_none());
  assert!(f.index_pair_li(meta.version).is_empty());
  set_now(1_700_000_000_000);
}

#[test]
fn removing_the_last_member_drops_an_external_set() {
  let f = fixture();
  let seed_li = member_li("e", 70);
  block_on(f.store.sadd(b"s", &seed_li)).unwrap();
  let meta = f.meta(b"s").unwrap();
  assert_eq!(block_on(f.store.srem(b"s", &seed_li)).unwrap(), 70);
  assert!(f.meta(b"s").is_none());
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 0);

  drain_all(&f.store);
  assert!(f.index_pair_li(meta.version).is_empty());
}

#[test]
fn smove_moves_atomically_between_sets() {
  let f = fixture();
  block_on(f.store.sadd(b"src", &[b"a".to_vec(), b"b".to_vec()])).unwrap();
  block_on(f.store.sadd(b"dst", &[b"c".to_vec()])).unwrap();

  assert!(block_on(f.store.smove(b"src", b"dst", b"a")).unwrap());
  assert!(!block_on(f.store.sismember(b"src", b"a")).unwrap());
  assert!(block_on(f.store.sismember(b"dst", b"a")).unwrap());
  assert_eq!(block_on(f.store.scard(b"src")).unwrap(), 1);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 2);

  assert!(!block_on(f.store.smove(b"src", b"dst", b"missing")).unwrap());
  assert!(!block_on(f.store.smove(b"gone", b"dst", b"a")).unwrap());
  assert!(block_on(f.store.smove(b"src", b"src", b"b")).unwrap());
  assert!(!block_on(f.store.smove(b"src", b"src", b"missing")).unwrap());

  assert!(block_on(f.store.smove(b"src", b"dst", b"b")).unwrap());
  assert!(f.meta(b"src").is_none());
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 3);
}

#[test]
fn smove_pins_both_sharded_metadata_rows() {
  let f = fixture();
  block_on(f.store.sadd(b"src", &member_li("m", 65))).unwrap();
  block_on(f.store.sadd(b"dst", &[b"keep".to_vec()])).unwrap();
  f.promote_sharded(b"src");
  f.promote_sharded(b"dst");

  let guard = hold_meta_lock(&f, b"src");
  assert!(matches!(
    block_on(f.store.smove(b"src", b"dst", b"m000")),
    Err(Error::Kv(KvError::Conflict))
  ));
  block_on(guard.rollback()).unwrap();

  let guard = hold_meta_lock(&f, b"dst");
  assert!(matches!(
    block_on(f.store.smove(b"src", b"dst", b"m000")),
    Err(Error::Kv(KvError::Conflict))
  ));
  block_on(guard.rollback()).unwrap();

  assert!(block_on(f.store.smove(b"src", b"dst", b"m000")).unwrap());
}

#[test]
fn smove_promotes_the_destination_when_needed() {
  let f = fixture();
  let fill = wide_member_li();
  block_on(f.store.sadd(b"dst", &fill)).unwrap();
  assert_eq!(f.meta(b"dst").unwrap().encoding_tag(), 0);
  let moved = vec![b'm'; 64];
  block_on(f.store.sadd(b"src", slice::from_ref(&moved))).unwrap();
  assert!(block_on(f.store.smove(b"src", b"dst", &moved)).unwrap());
  let meta = f.meta(b"dst").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 43);
  assert!(block_on(f.store.sismember(b"dst", &moved)).unwrap());
}

#[test]
fn bidirectional_slot_mapping_survives_sadd_srem_spop_and_srandmember() {
  let f = fixture();
  let seed_li = member_li("m", 100);
  block_on(f.store.sadd(b"s", &seed_li)).unwrap();
  let meta = f.meta(b"s").unwrap();
  assert_eq!(meta.encoding_tag(), 1);

  f.assert_bidirectional_slot_map(b"s");
  let first = seed_li[0].clone();
  let second = seed_li[1].clone();
  let first_slot = counter_shard_of(&first);
  let second_slot = counter_shard_of(&second);
  let first_pos = set_pos_decode(&f.row(meta.version, &first).unwrap()).unwrap();
  let second_pos = set_pos_decode(&f.row(meta.version, &second).unwrap()).unwrap();
  let index_li = f.member_index_pair_li(meta.version);
  assert_eq!(index_li.len(), seed_li.len());
  assert!(index_li.iter().any(|(key, value)| key
    == &set_index_key(org(), phys(), meta.version, first_slot, first_pos)
    && value == &first));
  assert!(index_li.iter().any(|(key, value)| key
    == &set_index_key(org(), phys(), meta.version, second_slot, second_pos)
    && value == &second));

  let sampled = match block_on(f.store.srandmember(b"s", Some(200))).unwrap() {
    SRandMember::MemberList(member_li) => member_li,
    SRandMember::Member(_) => Vec::new(),
  };
  assert_eq!(sampled.len(), seed_li.len());

  assert_eq!(block_on(f.store.srem(b"s", from_ref(&first))).unwrap(), 1);
  f.assert_bidirectional_slot_map(b"s");
  let index_li = f.member_index_pair_li(meta.version);
  assert_eq!(index_li.len(), seed_li.len() - 1);
  assert!(!index_li.iter().any(|(_, value)| value == &first));
  assert!(index_li.iter().any(|(_, value)| value == &second));
  assert!(block_on(f.store.sismember(b"s", &second)).unwrap());
  assert!(!block_on(f.store.sismember(b"s", &first)).unwrap());

  assert_eq!(block_on(f.store.sadd(b"s", from_ref(&first))).unwrap(), 1);
  f.assert_bidirectional_slot_map(b"s");
  let popped = match block_on(f.store.spop(b"s", Some(1))).unwrap() {
    SRandMember::MemberList(member_li) => member_li,
    SRandMember::Member(_) => Vec::new(),
  };
  assert_eq!(popped.len(), 1);
  f.assert_bidirectional_slot_map(b"s");
  let index_li = f.member_index_pair_li(meta.version);
  assert_eq!(index_li.len(), seed_li.len() - 1);
  assert!(!index_li.iter().any(|(_, value)| value == &popped[0]));
}

#[test]
fn del_keeps_rows_until_the_bounded_gc_runs() {
  let f = fixture();
  let seed_li = member_li("d", 70);
  block_on(f.store.sadd(b"s", &seed_li)).unwrap();
  let meta = f.meta(b"s").unwrap();
  assert_eq!(block_on(f.store.del(&[b"s".to_vec()])).unwrap(), 1);
  assert!(f.meta(b"s").is_none());
  assert!(!f.index_pair_li(meta.version).is_empty());

  let drain = drain_all(&f.store);
  assert_eq!(drain.task_cnt, 1);
  assert!(f.index_pair_li(meta.version).is_empty());
  assert!(f.row(meta.version, &seed_li[0]).is_none());
}

#[test]
fn inline_batch_add_hashes_members_once() {
  let f = fixture();
  let seed_li: Vec<Vec<u8>> = (0..40)
    .map(|idx| format!("m{idx:04}").into_bytes())
    .collect();
  assert_eq!(block_on(f.store.sadd(b"s", &seed_li)).unwrap(), 40);
  assert_eq!(f.meta(b"s").unwrap().encoding_tag(), 0);

  let mut batch_li: Vec<Vec<u8>> = (0..20)
    .map(|idx| format!("m{idx:04}").into_bytes())
    .collect();
  batch_li.extend((40..50).map(|idx| format!("m{idx:04}").into_bytes()));
  assert_eq!(block_on(f.store.sadd(b"s", &batch_li)).unwrap(), 10);
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 50);
  assert!(block_on(f.store.sismember(b"s", b"m0049")).unwrap());
  assert_eq!(f.meta(b"s").unwrap().encoding_tag(), 0);
}
