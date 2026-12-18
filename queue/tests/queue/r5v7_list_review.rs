//! Review regressions of the r5v7 list edit and encoding convergence card.

use std::collections::BTreeMap;

use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, QueueCfg, ValkeyQueue, decode_list_chunk};
use anydb_valkey_store::{
  LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, SubTag, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, ValkeyType, decode_meta, encode_meta, meta_key, sub_key,
};

use super::support::{block_on, db, item, now_ms, org, phys, setup_with};

type RowSnapshot = BTreeMap<Vec<u8>, Vec<u8>>;

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn fixture_with(cfg: QueueCfg) -> Fixture {
  let (queue, cluster, keyspace) = setup_with(cfg);
  let codec = cluster.codec("anydb").unwrap();
  let store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
  )
  .unwrap()
  .with_clock(now_ms);
  Fixture {
    queue,
    store,
    cluster,
    keyspace,
  }
}

fn meta_of(fixture: &Fixture, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = fixture.keyspace.pack(&meta_key(org(), phys(), key));
  fixture
    .cluster
    .get_value(&physical, fixture.cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn data_row_map(fixture: &Fixture, version: u64) -> RowSnapshot {
  let prefix = fixture
    .keyspace
    .pack(&sub_key(org(), phys(), version, SubTag::Data, b""));
  let ts = fixture.cluster.tso_one();
  let mut out = BTreeMap::new();
  for key in fixture.cluster.key_li() {
    if !key.starts_with(&prefix) {
      continue;
    }
    if let Some(raw) = fixture.cluster.get_value(&key, ts) {
      out.insert(key, raw);
    }
  }
  out
}

fn data_prefix_len(fixture: &Fixture, version: u64) -> usize {
  fixture
    .keyspace
    .pack(&sub_key(org(), phys(), version, SubTag::Data, b""))
    .len()
}

#[test]
fn hotspot_insert_keep_chunk_payload_and_key_bounded() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 2,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  block_on(fixture.queue.rpush(b"hot", &[item(0), item(1)])).unwrap();
  for idx in 0..48_usize {
    let pivot = item(0);
    let value = format!("hot-insert-{idx}").into_bytes();
    block_on(fixture.queue.linsert(b"hot", true, &pivot, &value)).unwrap();
  }
  let meta = meta_of(&fixture, b"hot").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_CHUNKED);
  let prefix_len = data_prefix_len(&fixture, meta.version);
  let row_map = data_row_map(&fixture, meta.version);
  assert!(row_map.len() >= 16);
  for row_key in row_map.keys() {
    let payload_len = row_key.len().saturating_sub(prefix_len);
    assert!(
      payload_len == 8 || payload_len == 16,
      "chunk payload must stay fixed width, got {payload_len}"
    );
  }
  assert_eq!(block_on(fixture.queue.llen(b"hot")).unwrap(), 50);
  assert_eq!(
    block_on(fixture.queue.lrange(b"hot", 0, -1)).unwrap().len(),
    50
  );
}

#[test]
fn format_version_one_metadata_is_rejected() {
  let fixture = fixture_with(QueueCfg::default());
  let meta = ValkeyMeta {
    kind: ValkeyType::List,
    version: 77,
    expire_at_ms: 0,
    encoding: LIST_ENC_CHUNKED,
    len_mode: 0,
    exact_len: 2,
    ext_header: vec![0, 4, 1, 0],
  };
  let physical = fixture.keyspace.pack(&meta_key(org(), phys(), b"old"));
  let ts = fixture.cluster.tso_one();
  fixture.cluster.commit_write(
    vec![(physical, Some(encode_meta(&meta).unwrap()))],
    ts,
    ts,
    0,
  );
  let err = block_on(fixture.queue.lrange(b"old", 0, -1)).unwrap_err();
  assert!(matches!(err, Error::CorruptList));
}

#[test]
fn directory_locate_middle_and_tail_range_without_row_scan() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 1,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..1_100).map(item).collect();
  block_on(fixture.queue.rpush(b"lr", &item_li)).unwrap();
  let before_lrange = fixture.cluster.scan_call_cnt();
  assert_eq!(
    block_on(fixture.queue.lrange(b"lr", -2, -1)).unwrap(),
    vec![item(1_098), item(1_099)]
  );
  assert!(
    fixture
      .cluster
      .scan_call_cnt()
      .saturating_sub(before_lrange)
      <= 2,
    "tail LRANGE must seek a bounded directory page instead of scanning all chunks"
  );
  let before_lset = fixture.cluster.scan_call_cnt();
  assert!(block_on(fixture.queue.lset(b"lr", 550, b"mid")).unwrap());
  assert!(
    fixture.cluster.scan_call_cnt().saturating_sub(before_lset) <= 12,
    "LSET must seek bounded directory pages"
  );
  assert_eq!(
    block_on(fixture.queue.lindex(b"lr", 550)).unwrap(),
    Some(b"mid".to_vec())
  );

  let before_insert = fixture.cluster.scan_call_cnt();
  let tail = item(1_099);
  assert_eq!(
    block_on(fixture.queue.linsert(b"lr", true, &tail, b"tail-ins")).unwrap(),
    1_101
  );
  let insert_scan = fixture
    .cluster
    .scan_call_cnt()
    .saturating_sub(before_insert);
  assert!(
    insert_scan > 0 && insert_scan <= 64,
    "tail LINSERT must page in bounded batches, got {insert_scan}"
  );
  let before_rem = fixture.cluster.scan_call_cnt();
  assert_eq!(
    block_on(fixture.queue.lrem(b"lr", -1, b"tail-ins")).unwrap(),
    1
  );
  let rem_scan = fixture.cluster.scan_call_cnt().saturating_sub(before_rem);
  assert!(
    rem_scan <= 6,
    "tail LREM must stop at the last page, got {rem_scan}"
  );
}

#[test]
fn head_single_delete_never_rewrites_untouched_neighbour_chunk() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 8,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..16).map(item).collect();
  block_on(fixture.queue.rpush(b"adj", &item_li)).unwrap();
  let meta = meta_of(&fixture, b"adj").unwrap();
  let before = data_row_map(&fixture, meta.version);
  assert_eq!(before.len(), 2);
  let target_value = item(0);
  let target = before
    .iter()
    .find(|(_, raw)| {
      decode_list_chunk(raw)
        .unwrap()
        .item_li
        .iter()
        .any(|value| value.as_slice() == target_value.as_slice())
    })
    .map(|(key, _)| key.clone())
    .unwrap();
  assert_eq!(
    block_on(fixture.queue.lrem(b"adj", 1, &item(0))).unwrap(),
    1
  );
  let after = data_row_map(&fixture, meta.version);
  assert_eq!(
    after.len(),
    2,
    "untouched neighbour must not be merged away"
  );
  for (row_key, raw) in &before {
    if row_key != &target {
      assert_eq!(after.get(row_key), Some(raw));
    }
  }
  assert_eq!(block_on(fixture.queue.llen(b"adj")).unwrap(), 15);
}

#[test]
fn chunked_trim_uses_actual_chunk_count_instead_of_width_estimate() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 64,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let payload = vec![b'x'; 33_000];
  let item_li = vec![payload; 200];
  block_on(fixture.queue.rpush(b"tc", &item_li)).unwrap();
  let old_meta = meta_of(&fixture, b"tc").unwrap();
  assert_eq!(old_meta.encoding_tag(), LIST_ENC_CHUNKED);
  assert_eq!(data_row_map(&fixture, old_meta.version).len(), 200);
  block_on(fixture.queue.ltrim(b"tc", 1, 69)).unwrap();
  let next = meta_of(&fixture, b"tc").unwrap();
  assert_ne!(
    next.version, old_meta.version,
    "131 actual deleted chunks must switch to a new version"
  );
  assert_eq!(block_on(fixture.queue.llen(b"tc")).unwrap(), 69);
  let drain = block_on(fixture.store.drain_gc(16)).unwrap();
  assert!(drain.task_cnt >= 1);
  assert!(data_row_map(&fixture, old_meta.version).is_empty());
}

#[test]
fn autoid_large_trim_rewrites_through_the_shared_version_path() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 1,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..200).map(item).collect();
  block_on(fixture.queue.rpush(b"ta", &item_li[..100])).unwrap();
  block_on(fixture.queue.rpush(b"ta", &item_li[100..])).unwrap();
  let old_meta = meta_of(&fixture, b"ta").unwrap();
  assert_eq!(old_meta.encoding_tag(), LIST_ENC_AUTOID);
  block_on(fixture.queue.ltrim(b"ta", 0, 69)).unwrap();
  let next = meta_of(&fixture, b"ta").unwrap();
  assert_ne!(next.version, old_meta.version);
  assert_eq!(next.encoding_tag(), LIST_ENC_AUTOID);
  assert_eq!(block_on(fixture.queue.llen(b"ta")).unwrap(), 70);
  let kept = block_on(fixture.queue.lrange(b"ta", 0, -1)).unwrap();
  assert_eq!(kept, item_li[..70]);
  let drain = block_on(fixture.store.drain_gc(16)).unwrap();
  assert!(drain.task_cnt >= 1);
  assert!(data_row_map(&fixture, old_meta.version).is_empty());
}

#[test]
fn failed_autoid_edit_preserves_content_and_retry_succeeds() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 4,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..40).map(item).collect();
  block_on(fixture.queue.rpush(b"fa", &item_li[..20])).unwrap();
  block_on(fixture.queue.rpush(b"fa", &item_li[20..])).unwrap();
  let meta = meta_of(&fixture, b"fa").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_AUTOID);
  let pivot = item(20);
  fixture.cluster.inject_prewrite_error(KvError::Conflict);
  let err = block_on(fixture.queue.linsert(b"fa", true, &pivot, b"ins")).unwrap_err();
  assert!(matches!(err, Error::Kv(KvError::Conflict)));
  assert_eq!(meta_of(&fixture, b"fa").unwrap(), meta);
  assert_eq!(
    block_on(fixture.queue.lrange(b"fa", 0, -1)).unwrap(),
    item_li
  );
  assert_eq!(
    block_on(fixture.queue.linsert(b"fa", true, &pivot, b"ins")).unwrap(),
    41
  );
  assert_eq!(block_on(fixture.queue.llen(b"fa")).unwrap(), 41);
  assert_eq!(
    block_on(fixture.queue.lrange(b"fa", 19, 21)).unwrap(),
    vec![item(19), b"ins".to_vec(), item(20)]
  );
}

#[test]
fn inline_injection_failure_preserves_content_and_retry_succeeds() {
  let fixture = fixture_with(QueueCfg::default());
  let item_li: Vec<Vec<u8>> = (0..6).map(item).collect();
  block_on(fixture.queue.rpush(b"in", &item_li)).unwrap();
  let meta = meta_of(&fixture, b"in").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_INLINE);
  fixture.cluster.inject_prewrite_error(KvError::Conflict);
  let err = block_on(fixture.queue.linsert(b"in", true, &item(2), b"ins")).unwrap_err();
  assert!(matches!(err, Error::Kv(KvError::Conflict)));
  assert_eq!(
    block_on(fixture.queue.lrange(b"in", 0, -1)).unwrap(),
    item_li
  );
  assert_eq!(
    block_on(fixture.queue.linsert(b"in", true, &item(2), b"ins")).unwrap(),
    7
  );
  let observed = block_on(fixture.queue.lrange(b"in", 0, -1)).unwrap();
  assert_eq!(observed.len(), 7);
  assert_eq!(observed[2], b"ins");
}

#[test]
fn autoid_edit_cross_scan_page_without_corrupting_directory() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 1,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..1_100).map(item).collect();
  block_on(fixture.queue.rpush(b"pa", &item_li[..550])).unwrap();
  block_on(fixture.queue.rpush(b"pa", &item_li[550..])).unwrap();
  let meta = meta_of(&fixture, b"pa").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_AUTOID);
  let tail = item(1_099);
  assert_eq!(
    block_on(fixture.queue.linsert(b"pa", true, &tail, b"tail-ins")).unwrap(),
    1_101
  );
  assert_eq!(
    block_on(fixture.queue.lindex(b"pa", 1_099)).unwrap(),
    Some(b"tail-ins".to_vec())
  );
  assert_eq!(
    block_on(fixture.queue.lrem(b"pa", -1, b"tail-ins")).unwrap(),
    1
  );
  assert_eq!(block_on(fixture.queue.llen(b"pa")).unwrap(), 1_100);
  assert_eq!(
    block_on(fixture.queue.lrange(b"pa", -2, -1)).unwrap(),
    vec![item(1_098), tail]
  );
}
