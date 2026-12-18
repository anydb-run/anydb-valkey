use core::slice;

use anydb_valkey_store::{
  COUNTER_SHARD_CNT, KeyValue, ValkeyMeta, ValkeyType, ZAddCfg, ZItem, counter_shard_of,
  counter_slot_key, encode_meta, hash_meta_empty, meta_key, zset_meta_empty,
};

use super::fixture::{Fixture, block_on, fixture, org, phys};

impl Fixture {
  /// Writes a promoted metadata row plus the given shard values.
  fn seed_raw_shards(&self, key: &[u8], kind: ValkeyType, version: u64, shard_li: &[(u8, u64)]) {
    let mut meta = ValkeyMeta::new(kind, version);
    meta.encoding = 1;
    meta.len_mode = 1;
    meta.exact_len = -1;
    meta.ext_header = match kind {
      ValkeyType::Hash => hash_meta_empty(),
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
        Some(value.to_be_bytes().to_vec()),
      ));
    }
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  }
}

fn wide_hash_pair_li(cnt: usize) -> Vec<KeyValue> {
  (0..cnt)
    .map(|idx| {
      let field = format!("f{idx:03}").into_bytes();
      (field, vec![b'v'; 1_024])
    })
    .collect()
}

fn wide_member_li(cnt: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| {
      let mut member = vec![b'w'; 1_024];
      member[..3].copy_from_slice(format!("{idx:03}").as_bytes());
      member
    })
    .collect()
}

fn wide_item_li(cnt: usize) -> Vec<ZItem> {
  (0..cnt)
    .map(|idx| {
      let mut member = vec![b'z'; 1_024];
      member[..3].copy_from_slice(format!("{idx:03}").as_bytes());
      ZItem::new(1.0, member)
    })
    .collect()
}

/// Two distinct members that map onto the same counter shard.
fn same_slot_pair() -> (Vec<u8>, Vec<u8>, u8) {
  let mut seen: Vec<Option<Vec<u8>>> = vec![None; usize::from(COUNTER_SHARD_CNT)];
  for idx in 0..10_000_u32 {
    let member = format!("member:{idx}").into_bytes();
    let slot = counter_shard_of(&member);
    match &seen[usize::from(slot)] {
      Some(prev) => return (prev.clone(), member, slot),
      None => seen[usize::from(slot)] = Some(member),
    }
  }
  unreachable!("sixty-four shards must collide within ten thousand members")
}

#[test]
fn cold_external_containers_keep_their_counter_inline() {
  let f = fixture();

  block_on(f.store.hset(b"h", &wide_hash_pair_li(65))).unwrap();
  let meta = f.meta(b"h").unwrap();
  assert_eq!(meta.len_mode, 0);
  assert_eq!(meta.exact_len, 65);
  assert_eq!(f.shard_sum(meta.version), 0);
  block_on(
    f.store
      .hset(b"h", &[(b"extra".to_vec(), vec![b'v'; 1_024])]),
  )
  .unwrap();
  let meta = f.meta(b"h").unwrap();
  assert_eq!(meta.len_mode, 0);
  assert_eq!(meta.exact_len, 66);
  assert_eq!(f.shard_sum(meta.version), 0);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 66);

  let members = wide_member_li(65);
  block_on(f.store.sadd(b"s", &members)).unwrap();
  let meta = f.meta(b"s").unwrap();
  assert_eq!(meta.len_mode, 0);
  assert_eq!(meta.exact_len, 65);
  assert_eq!(f.shard_sum(meta.version), 0);
  block_on(f.store.sadd(b"s", &[vec![b'x'; 1_024]])).unwrap();
  let meta = f.meta(b"s").unwrap();
  assert_eq!(meta.exact_len, 66);
  assert_eq!(f.shard_sum(meta.version), 0);
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 66);

  let items = wide_item_li(65);
  block_on(f.store.zadd(b"z", &items, ZAddCfg::default())).unwrap();
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.len_mode, 0);
  assert_eq!(meta.exact_len, 65);
  assert_eq!(f.shard_sum(meta.version), 0);
  let extra = [ZItem::new(1.0, vec![b'y'; 1_024])];
  block_on(f.store.zadd(b"z", &extra, ZAddCfg::default())).unwrap();
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.exact_len, 66);
  assert_eq!(f.shard_sum(meta.version), 0);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 66);
}

#[test]
fn promoted_counters_accumulate_onto_the_stored_shard() {
  let f = fixture();
  let member = b"a".to_vec();
  let slot = counter_shard_of(&member);

  f.seed_raw_shards(b"h", ValkeyType::Hash, 11, &[(slot, 10)]);
  block_on(f.store.hset(b"h", &[(member.clone(), b"v".to_vec())])).unwrap();
  assert_eq!(f.shard(11, slot), 11);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 11);
  assert_eq!(
    block_on(f.store.hdel(b"h", slice::from_ref(&member))).unwrap(),
    1
  );
  assert_eq!(f.shard(11, slot), 10);

  f.seed_raw_shards(b"s", ValkeyType::Set, 12, &[(slot, 10)]);
  block_on(f.store.sadd(b"s", slice::from_ref(&member))).unwrap();
  assert_eq!(f.shard(12, slot), 11);
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 11);
  assert_eq!(
    block_on(f.store.srem(b"s", slice::from_ref(&member))).unwrap(),
    1
  );
  assert_eq!(f.shard(12, slot), 10);

  f.seed_raw_shards(b"z", ValkeyType::ZSet, 13, &[(slot, 10)]);
  block_on(
    f.store
      .zadd(b"z", &[ZItem::new(1.0, member.clone())], ZAddCfg::default()),
  )
  .unwrap();
  assert_eq!(f.shard(13, slot), 11);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 11);
  assert_eq!(block_on(f.store.zrem(b"z", &[member])).unwrap(), 1);
  assert_eq!(f.shard(13, slot), 10);
}

#[test]
fn concurrent_writers_accumulate_on_the_same_shard() {
  let f = fixture();
  let (first, second, slot) = same_slot_pair();
  f.seed_raw_shards(b"h", ValkeyType::Hash, 21, &[(slot, 10)]);
  block_on(f.store.hset(b"h", &[(first, b"1".to_vec())])).unwrap();
  block_on(f.store.hset(b"h", &[(second, b"2".to_vec())])).unwrap();
  assert_eq!(f.shard(21, slot), 12);
  assert_eq!(block_on(f.store.hlen(b"h")).unwrap(), 12);
}

#[test]
fn sharded_reads_do_not_rewrite_the_metadata_row() {
  let f = fixture();
  let member = b"read".to_vec();
  let slot = counter_shard_of(&member);
  f.seed_raw_shards(b"s", ValkeyType::Set, 31, &[(slot, 4)]);
  block_on(f.store.sadd(b"s", slice::from_ref(&member))).unwrap();
  let before = f.meta(b"s").unwrap();
  assert!(block_on(f.store.sismember(b"s", &member)).unwrap());
  assert_eq!(block_on(f.store.scard(b"s")).unwrap(), 5);
  assert_eq!(f.meta(b"s").unwrap(), before);
  // A read never touches the shard rows either.
  assert_eq!(f.shard(31, slot), 5);
}
