//! Pending index key bytes stay constant across short and long stream names.

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, GroupReadId, GroupStart, QueueCfg, StreamId, ValkeyQueue, XAddCfg, XReadGroupCfg,
};
use anydb_valkey_store::{
  SubTag, ValkeyKeyspace, ValkeyStore, group_meta_version_li, parse_version_key, sub_key,
  version_end, version_start,
};

use super::support::{block_on, db, now_ms, org, phys};

/// Message count compared between short and long names.
const PENDING_CNT: u64 = 10_000;
/// Default TiKV key size limit asserted by this test.
const TIKV_KEY_MAX: usize = 8_192;

fn measure(group: &[u8], consumer: &[u8]) -> (u64, usize, usize, usize) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(client, keyspace.clone(), org(), db(), QueueCfg::default())
    .expect("queue")
    .with_clock(now_ms);
  for idx in 1..=PENDING_CNT {
    block_on(queue.xadd(
      b"s",
      AddId::Explicit(StreamId::new(idx, 0)),
      &[b"f".to_vec(), b"v".to_vec()],
      &XAddCfg::default(),
    ))
    .expect("xadd");
  }
  assert!(
    block_on(queue.xgroup_create(b"s", group, GroupStart::Id(StreamId::ZERO), false, None,))
      .expect("xgroup_create")
  );
  let entry_li = block_on(queue.xreadgroup(
    group,
    consumer,
    &[b"s".to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg {
      count: Some(usize::try_from(PENDING_CNT).expect("count")),
      block: None,
      noack: false,
    },
  ))
  .expect("xreadgroup")
  .expect("delivered")
  .into_iter()
  .next()
  .expect("stream")
  .entry_li;
  assert_eq!(entry_li.len(), usize::try_from(PENDING_CNT).expect("count"));

  let store_codec = cluster.codec("anydb").expect("keyspace codec");
  let store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), store_codec),
    keyspace.clone(),
    org(),
    db(),
  )
  .expect("store")
  .with_clock(now_ms);
  let view = block_on(store.snapshot_view()).expect("snapshot");
  let meta = block_on(store.fetch_meta_view(&view, &[b"s".to_vec()]))
    .expect("meta")
    .pop()
    .flatten()
    .expect("stream meta");
  let begin = sub_key(org(), phys(), meta.version, SubTag::Group, b"");
  let mut end = begin.clone();
  end.pop();
  end.push(SubTag::Group.tag() + 1);
  let pair_li = block_on(store.view_scan_phys(&view, phys(), &begin, &end, 1_024)).expect("scan");
  let mut group_version = 0_u64;
  let mut consumer_version = 0_u64;
  for (key, raw) in pair_li {
    let parsed = parse_version_key(&key).expect("group key");
    if parsed.payload.first() == Some(&b'M') {
      let (group, consumer_li) = group_meta_version_li(&raw).expect("group meta");
      group_version = group;
      consumer_version = *consumer_li.first().expect("consumer version");
    }
  }
  assert_ne!(group_version, 0);
  assert_ne!(consumer_version, 0);

  let mut count = 0_u64;
  let mut key_bytes = 0_usize;
  let mut value_bytes = 0_usize;
  let mut max_key = 0_usize;
  let scan_version = |version: u64, tag: u8| -> (u64, usize, usize, usize) {
    let begin = keyspace.pack(&version_start(org(), phys(), version));
    let end = keyspace.pack(&version_end(org(), phys(), version));
    let pair_li = cluster.scan_range(&begin, &end, cluster.tso_one(), 50_000);
    let mut row_cnt = 0_u64;
    let mut row_key_byte = 0_usize;
    let mut row_val_byte = 0_usize;
    let mut row_max = 0_usize;
    for (key, value) in pair_li {
      let logical = keyspace.strip(&key).expect("strip");
      let parsed = parse_version_key(logical).expect("version key");
      if parsed.payload.first() != Some(&tag) {
        continue;
      }
      row_cnt = row_cnt.saturating_add(1);
      row_key_byte = row_key_byte.saturating_add(key.len());
      row_val_byte = row_val_byte.saturating_add(value.len());
      row_max = row_max.max(key.len());
    }
    (row_cnt, row_key_byte, row_val_byte, row_max)
  };
  let group_stat = scan_version(group_version, b'P');
  let consumer_stat = scan_version(consumer_version, b'U');
  count = count
    .saturating_add(group_stat.0)
    .saturating_add(consumer_stat.0);
  key_bytes = key_bytes
    .saturating_add(group_stat.1)
    .saturating_add(consumer_stat.1);
  value_bytes = value_bytes
    .saturating_add(group_stat.2)
    .saturating_add(consumer_stat.2);
  max_key = group_stat.3.max(consumer_stat.3).max(max_key);
  assert_eq!(group_stat.0, PENDING_CNT);
  assert_eq!(consumer_stat.0, PENDING_CNT);
  (count, key_bytes, value_bytes, max_key)
}

#[test]
fn pending_index_key_bytes_stay_constant_with_long_names() {
  let short_group = b"g";
  let short_consumer = b"c";
  let long_group = vec![b'g'; 4_096];
  let long_consumer = vec![b'c'; 4_096];
  let short = measure(short_group, short_consumer);
  let long = measure(&long_group, &long_consumer);
  assert_eq!(short.0, PENDING_CNT * 2);
  assert_eq!(long.0, PENDING_CNT * 2);
  assert_eq!(
    short.1, long.1,
    "pending index key bytes grew with name length"
  );
  assert_eq!(long.1.saturating_sub(short.1), 0);
  assert!(short.3 < TIKV_KEY_MAX);
  assert!(long.3 < TIKV_KEY_MAX);
  let name_delta = long_consumer.len().saturating_sub(short_consumer.len());
  let expect_value_delta = usize::try_from(PENDING_CNT).expect("count") * name_delta;
  assert_eq!(
    long.2.saturating_sub(short.2),
    expect_value_delta,
    "pending record values keep the owning consumer name"
  );
}
