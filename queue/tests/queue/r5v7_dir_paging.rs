//! Paged list directory regressions: append isolation, bounded rows, tail seek
//! budgets and tampered count validation.

use std::{
  collections::BTreeMap,
  time::{Duration, Instant},
};

use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, QueueCfg, ValkeyQueue};
use anydb_valkey_store::{
  LIST_ENC_AUTOID, LIST_ENC_CHUNKED, SubTag, ValkeyKeyspace, ValkeyMeta, decode_meta, meta_key,
  parse_version_key, sub_key,
};

use super::support::{block_on, db, item, join2, now_ms, org, phys, setup_with};

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn cfg_chunked(chunk_item_max: usize, promote: u64) -> QueueCfg {
  QueueCfg {
    chunk_item_max,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: promote,
    ..QueueCfg::default()
  }
}

fn fixture_with(cfg: QueueCfg) -> Fixture {
  let (queue, cluster, keyspace) = setup_with(cfg);
  Fixture {
    queue,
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

type RowSnapshot = BTreeMap<Vec<u8>, Vec<u8>>;

fn index_row_map(fixture: &Fixture, version: u64) -> RowSnapshot {
  let mut out = BTreeMap::new();
  let ts = fixture.cluster.tso_one();
  for physical in fixture.cluster.key_li() {
    let Ok(logical) = fixture.keyspace.strip(&physical) else {
      continue;
    };
    let Some(parsed) = parse_version_key(logical) else {
      continue;
    };
    if parsed.org_id != org()
      || parsed.phys_db != phys()
      || parsed.version != version
      || parsed.sub_tag != SubTag::ListDir
    {
      continue;
    }
    if let Some(raw) = fixture.cluster.get_value(&physical, ts) {
      out.insert(parsed.payload.to_vec(), raw);
    }
  }
  out
}

fn overwrite_row(fixture: &Fixture, logical: Vec<u8>, raw: Vec<u8>) {
  let physical = fixture.keyspace.pack(&logical);
  let start = fixture.cluster.tso_one();
  let commit = fixture.cluster.tso_one();
  fixture
    .cluster
    .commit_write(vec![(physical, Some(raw))], start, commit, 0);
}

fn fill(fixture: &Fixture, key: &[u8], promote: u64, item_li: &[Vec<u8>]) {
  if promote == u64::MAX {
    block_on(fixture.queue.rpush(key, item_li)).unwrap();
  } else {
    let mid = item_li.len() / 2;
    block_on(fixture.queue.rpush(key, &item_li[..mid])).unwrap();
    block_on(fixture.queue.rpush(key, &item_li[mid..])).unwrap();
  }
}

#[test]
fn autoid_append_only_writes_new_bounded_directory_row() {
  let fixture = fixture_with(cfg_chunked(4, 2));
  let init: Vec<Vec<u8>> = (0..20).map(item).collect();
  fill(&fixture, b"q", 2, &init);
  let meta = meta_of(&fixture, b"q").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_AUTOID);
  let before = index_row_map(&fixture, meta.version);

  for idx in 0..24_usize {
    block_on(
      fixture
        .queue
        .rpush(b"q", &[format!("new{idx}").into_bytes()]),
    )
    .unwrap();
    let now_row = index_row_map(&fixture, meta.version);
    assert!(now_row.len() > before.len());
    for (payload, raw) in &before {
      assert_eq!(
        now_row.get(payload),
        Some(raw),
        "an AutoID append rewrote a shared directory row"
      );
    }
    for (payload, raw) in &now_row {
      let chunk_len = payload.len();
      assert!(
        chunk_len == 8 || chunk_len == 16,
        "directory key must carry one fixed chunk payload"
      );
      assert_eq!(
        raw.len(),
        4,
        "directory row value must stay a single bounded count"
      );
    }
  }
  assert_eq!(block_on(fixture.queue.llen(b"q")).unwrap(), 44);
  assert_eq!(
    block_on(fixture.queue.lrange(b"q", 0, -1)).unwrap().len(),
    44
  );
}

#[test]
fn boundary_push_and_pop_touch_only_boundary_directory_row() {
  let fixture = fixture_with(cfg_chunked(4, u64::MAX));
  let item_li: Vec<Vec<u8>> = (0..40).map(item).collect();
  block_on(fixture.queue.rpush(b"c", &item_li)).unwrap();
  let meta = meta_of(&fixture, b"c").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_CHUNKED);
  let before = index_row_map(&fixture, meta.version);
  assert_eq!(before.len(), 10);

  block_on(fixture.queue.rpush(b"c", &[b"tail".to_vec()])).unwrap();
  block_on(fixture.queue.lpop(b"c", 1)).unwrap();
  let after = index_row_map(&fixture, meta.version);
  for (payload, raw) in &before {
    let is_boundary =
      payload == before.keys().next().unwrap() || payload == before.keys().next_back().unwrap();
    if !is_boundary {
      assert_eq!(
        after.get(payload),
        Some(raw),
        "interior directory row changed on a boundary push/pop"
      );
    }
  }
  for raw in after.values() {
    assert_eq!(raw.len(), 4);
  }
  assert!(index_row_map(&fixture, meta.version).len() <= before.len() + 2);
}

#[test]
fn concurrent_autoid_appends_do_not_conflict_on_a_shared_row() {
  let cfg = cfg_chunked(4, 2);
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
  let init: Vec<Vec<u8>> = (0..20).map(item).collect();
  block_on(first.rpush(b"q", &init[..10])).unwrap();
  block_on(first.rpush(b"q", &init[10..])).unwrap();
  let mut conflict_cnt = 0_usize;
  for idx in 0..16_usize {
    let left_item = vec![format!("a{idx}").into_bytes()];
    let right_item = vec![format!("b{idx}").into_bytes()];
    let left = first.rpush(b"q", &left_item);
    let right = second.rpush(b"q", &right_item);
    let (left_out, right_out) = join2(left, right);
    for out in [left_out, right_out] {
      if let Err(err) = out {
        assert!(
          matches!(err, Error::Kv(KvError::Conflict)),
          "unexpected append error: {err}"
        );
        conflict_cnt += 1;
      }
    }
  }
  assert_eq!(conflict_cnt, 0, "lock-free appends must not conflict");
  assert_eq!(block_on(first.llen(b"q")).unwrap(), 52);
}

#[test]
fn tail_read_and_write_seek_bounded_directory_page() {
  let fixture = fixture_with(cfg_chunked(1, u64::MAX));
  let total = 10_000_usize;
  let item_li: Vec<Vec<u8>> = (0..total).map(item).collect();
  block_on(fixture.queue.rpush(b"big", &item_li)).unwrap();

  let started = Instant::now();
  let before = fixture.cluster.scan_call_cnt();
  assert_eq!(
    block_on(fixture.queue.lindex(b"big", -1)).unwrap(),
    Some(item(total - 1))
  );
  assert!(
    fixture.cluster.scan_call_cnt().saturating_sub(before) <= 2,
    "tail LINDEX scanned the full directory"
  );

  let before = fixture.cluster.scan_call_cnt();
  assert_eq!(
    block_on(fixture.queue.lrange(b"big", -2, -1)).unwrap(),
    vec![item(total - 2), item(total - 1)]
  );
  assert!(
    fixture.cluster.scan_call_cnt().saturating_sub(before) <= 2,
    "tail LRANGE scanned the full directory"
  );

  let before = fixture.cluster.scan_call_cnt();
  assert!(block_on(fixture.queue.lset(b"big", -1, b"tail")).unwrap());
  assert!(
    fixture.cluster.scan_call_cnt().saturating_sub(before) <= 2,
    "tail LSET scanned the full directory"
  );
  assert!(
    started.elapsed() < Duration::from_secs(10),
    "tail seeks exceeded the large-list CPU budget"
  );
  assert_eq!(
    block_on(fixture.queue.lindex(b"big", -1)).unwrap(),
    Some(b"tail".to_vec())
  );
}

fn tamper_first_index_row(fixture: &Fixture, version: u64) {
  let row_map = index_row_map(fixture, version);
  let (payload, raw) = row_map.iter().next().unwrap();
  let mut raw = raw.clone();
  let cnt: [u8; 4] = raw.as_slice().try_into().unwrap();
  let cnt = u32::from_be_bytes(cnt) + 1;
  raw.copy_from_slice(&cnt.to_be_bytes());
  let logical = sub_key(org(), phys(), version, SubTag::ListDir, payload);
  overwrite_row(fixture, logical, raw);
}

fn assert_tampered_directory_rejected(fixture: &Fixture, key: &[u8], version: u64) {
  tamper_first_index_row(fixture, version);
  let err = block_on(fixture.queue.linsert(key, true, &item(2), b"ins")).unwrap_err();
  assert!(matches!(err, Error::CorruptList));
  let err = block_on(fixture.queue.lrem(key, 1, &item(2))).unwrap_err();
  assert!(matches!(err, Error::CorruptList));
  let err = block_on(fixture.queue.ltrim(key, 0, 5)).unwrap_err();
  assert!(matches!(err, Error::CorruptList));
}

#[test]
fn partial_edit_reject_tampered_directory_count() {
  let fixture = fixture_with(cfg_chunked(4, u64::MAX));
  let item_li: Vec<Vec<u8>> = (0..20).map(item).collect();
  fill(&fixture, b"chunk", u64::MAX, &item_li);
  let meta = meta_of(&fixture, b"chunk").unwrap();
  assert_tampered_directory_rejected(&fixture, b"chunk", meta.version);

  let auto = fixture_with(cfg_chunked(4, 2));
  let item_li: Vec<Vec<u8>> = (0..40).map(item).collect();
  fill(&auto, b"auto", 2, &item_li);
  let meta = meta_of(&auto, b"auto").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_AUTOID);
  assert_tampered_directory_rejected(&auto, b"auto", meta.version);
}

#[test]
fn local_delete_ltrim_rejects_tampered_directory_count() {
  let chunked = fixture_with(cfg_chunked(4, u64::MAX));
  let item_li: Vec<Vec<u8>> = (0..200).map(item).collect();
  fill(&chunked, b"chunk", u64::MAX, &item_li);
  let meta = meta_of(&chunked, b"chunk").unwrap();
  tamper_first_index_row(&chunked, meta.version);
  let index_before = index_row_map(&chunked, meta.version);
  let err = block_on(chunked.queue.ltrim(b"chunk", 100, -1)).unwrap_err();
  assert!(matches!(err, Error::CorruptList));
  assert_eq!(meta_of(&chunked, b"chunk").unwrap(), meta);
  assert_eq!(index_row_map(&chunked, meta.version), index_before);

  let auto = fixture_with(cfg_chunked(4, 2));
  fill(&auto, b"auto", 2, &item_li);
  let meta = meta_of(&auto, b"auto").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_AUTOID);
  tamper_first_index_row(&auto, meta.version);
  let index_before = index_row_map(&auto, meta.version);
  let err = block_on(auto.queue.ltrim(b"auto", 100, -1)).unwrap_err();
  assert!(matches!(err, Error::CorruptList));
  assert_eq!(meta_of(&auto, b"auto").unwrap(), meta);
  assert_eq!(index_row_map(&auto, meta.version), index_before);
}
