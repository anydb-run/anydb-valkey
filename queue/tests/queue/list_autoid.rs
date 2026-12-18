use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, ValkeyKeyspace, ValkeyMeta, counter_slot_key, decode_meta, meta_key,
};

use super::support::{autoid_queue, block_on, chunk_key, db, item, join2, now_ms, org, phys};

fn meta_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  cluster
    .get_value(&physical, cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn shard_sum(cluster: &MockCluster, keyspace: &ValkeyKeyspace, version: u64) -> u64 {
  (0..COUNTER_SHARD_CNT)
    .map(|slot| {
      let logical = counter_slot_key(org(), phys(), version, slot);
      let physical = keyspace.pack(&logical);
      cluster
        .get_value(&physical, cluster.tso_one())
        .map(|raw| {
          let arr: [u8; 8] = raw.try_into().unwrap();
          u64::from_be_bytes(arr)
        })
        .unwrap_or(0)
    })
    .fold(0_u64, u64::saturating_add)
}

#[test]
fn hot_queue_promotes_to_autoid_and_uses_shards() {
  let (queue, cluster, keyspace) = autoid_queue();
  let first: Vec<Vec<u8>> = (0..70).map(item).collect();
  block_on(queue.rpush(b"q", &first)).unwrap();
  assert_eq!(
    meta_of(&cluster, &keyspace, b"q").unwrap().encoding_tag(),
    1
  );
  let second: Vec<Vec<u8>> = (70..140).map(item).collect();
  assert_eq!(block_on(queue.rpush(b"q", &second)).unwrap(), 140);
  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  assert_eq!(meta.len_mode, 1);
  assert_eq!(meta.exact_len, -1);
  assert_eq!(shard_sum(&cluster, &keyspace, meta.version), 140);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 140);
  let first_chunk = chunk_key(&keyspace, org(), phys(), meta.version, 1);
  assert!(cluster.get_value(&first_chunk, cluster.tso_one()).is_some());
}

#[test]
fn autoid_pops_update_the_64_shards() {
  let (queue, cluster, keyspace) = autoid_queue();
  let item_li: Vec<Vec<u8>> = (0..140).map(item).collect();
  block_on(queue.rpush(b"q", &item_li)).unwrap();
  block_on(queue.rpush(b"q", &item_li)).unwrap();
  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  let popped = block_on(queue.lpop(b"q", 10)).unwrap();
  assert_eq!(popped.len(), 10);
  assert_eq!(popped.first(), Some(&item(0)));
  assert_eq!(shard_sum(&cluster, &keyspace, meta.version), 270);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 270);
  let tail = block_on(queue.rpop(b"q", 5)).unwrap();
  assert_eq!(tail.len(), 5);
  assert_eq!(tail.first(), Some(&item(139)));
  assert_eq!(shard_sum(&cluster, &keyspace, meta.version), 265);
}

#[test]
fn autoid_lpush_places_newest_element_first() {
  let (queue, ..) = autoid_queue();
  let item_li: Vec<Vec<u8>> = (0..100).map(item).collect();
  block_on(queue.rpush(b"q", &item_li)).unwrap();
  block_on(queue.rpush(b"q", &item_li)).unwrap();
  assert_eq!(
    block_on(queue.lpush(b"q", &[b"new".to_vec()])).unwrap(),
    201
  );
  let head = block_on(queue.lrange(b"q", 0, 2)).unwrap();
  assert_eq!(head, vec![b"new".to_vec(), item(0), item(1)]);
  let all = block_on(queue.lrange(b"q", 0, -1)).unwrap();
  assert_eq!(all.len(), 201);
  assert_eq!(all.last(), Some(&item(99)));
}

#[test]
fn autoid_mode_survives_random_access_rewrites() {
  let (queue, cluster, keyspace) = autoid_queue();
  let item_li: Vec<Vec<u8>> = (0..140).map(item).collect();
  block_on(queue.rpush(b"q", &item_li)).unwrap();
  block_on(queue.rpush(b"q", &item_li)).unwrap();
  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 280);

  block_on(queue.lset(b"q", 0, b"head")).unwrap();
  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  assert_eq!(
    block_on(queue.lindex(b"q", 0)).unwrap(),
    Some(b"head".to_vec())
  );
  assert_eq!(shard_sum(&cluster, &keyspace, meta.version), 280);

  assert_eq!(
    block_on(queue.linsert(b"q", true, &item(1), b"ins")).unwrap(),
    281
  );
  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  assert_eq!(block_on(queue.lrem(b"q", 1, b"ins")).unwrap(), 1);
  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 280);

  block_on(queue.ltrim(b"q", 0, 99)).unwrap();
  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 100);
  assert_eq!(shard_sum(&cluster, &keyspace, meta.version), 100);

  assert_eq!(
    block_on(queue.lmove(b"q", b"q", true, false)).unwrap(),
    Some(b"head".to_vec())
  );
  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 100);
}

#[test]
fn two_engines_reserve_disjoint_autoid_windows() {
  let cfg = QueueCfg {
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  };
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let first = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    org(),
    db(),
    cfg.clone(),
  )
  .unwrap()
  .with_clock(now_ms);
  let second = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
    cfg,
  )
  .unwrap()
  .with_clock(now_ms);

  let seed_li: Vec<Vec<u8>> = (0..70).map(item).collect();
  block_on(first.rpush(b"q", &seed_li)).unwrap();
  block_on(first.rpush(b"q", &seed_li)).unwrap();
  assert_eq!(
    meta_of(&cluster, &keyspace, b"q").unwrap().encoding_tag(),
    2
  );

  let first_li: Vec<Vec<u8>> = (0..70).map(|idx| format!("a{idx}").into_bytes()).collect();
  let second_li: Vec<Vec<u8>> = (0..70).map(|idx| format!("b{idx}").into_bytes()).collect();
  let (first_len, second_len) = join2(first.rpush(b"q", &first_li), second.rpush(b"q", &second_li));
  first_len.unwrap();
  second_len.unwrap();

  let meta = meta_of(&cluster, &keyspace, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), 2);
  assert_eq!(shard_sum(&cluster, &keyspace, meta.version), 280);
  assert_eq!(block_on(first.llen(b"q")).unwrap(), 280);
  let all = block_on(second.lrange(b"q", 0, -1)).unwrap();
  assert_eq!(all.len(), 280);
  assert_eq!(
    all.iter().filter(|item| item.as_slice() == b"a0").count(),
    1
  );
  assert_eq!(
    all.iter().filter(|item| item.as_slice() == b"b0").count(),
    1
  );
}
