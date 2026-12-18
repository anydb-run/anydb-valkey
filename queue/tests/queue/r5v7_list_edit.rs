//! Local list edit regressions of the r5v7 card.

use std::collections::BTreeMap;

use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, QueueCfg, ValkeyQueue, decode_list_chunk};
use anydb_valkey_store::{
  LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, STRING_CHUNK_BYTES, SubTag, ValkeyKeyspace,
  ValkeyMeta, ValkeyStore, decode_meta, meta_key, sub_key,
};

use super::support::{block_on, db, item, join2, now_ms, org, phys, setup_with};

type RowSnapshot = BTreeMap<Vec<u8>, Vec<u8>>;
type HitModel = (Vec<Vec<u8>>, Vec<Vec<u8>>, u64);

#[derive(Clone, Copy)]
enum Encoding {
  Inline,
  Chunked,
  AutoId,
}

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn cfg_of(encoding: Encoding) -> QueueCfg {
  match encoding {
    Encoding::Inline => QueueCfg {
      autoid_promote_append_cnt: u64::MAX,
      ..QueueCfg::default()
    },
    Encoding::Chunked => QueueCfg {
      chunk_item_max: 4,
      inline_max_bytes: 1,
      autoid_promote_append_cnt: u64::MAX,
      ..QueueCfg::default()
    },
    Encoding::AutoId => QueueCfg {
      chunk_item_max: 4,
      inline_max_bytes: 1,
      autoid_promote_append_cnt: 2,
      ..QueueCfg::default()
    },
  }
}

fn fixture_of(encoding: Encoding) -> Fixture {
  let (queue, cluster, keyspace) = setup_with(cfg_of(encoding));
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

fn fill(fixture: &Fixture, key: &[u8], encoding: Encoding, item_li: &[Vec<u8>]) {
  match encoding {
    Encoding::AutoId => {
      let mid = item_li.len() / 2;
      block_on(fixture.queue.rpush(key, &item_li[..mid])).unwrap();
      block_on(fixture.queue.rpush(key, &item_li[mid..])).unwrap();
    }
    Encoding::Inline | Encoding::Chunked => {
      block_on(fixture.queue.rpush(key, item_li)).unwrap();
    }
  }
}

fn meta_of(fixture: &Fixture, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = fixture.keyspace.pack(&meta_key(org(), phys(), key));
  fixture
    .cluster
    .get_value(&physical, fixture.cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn version_row(fixture: &Fixture, version: u64) -> RowSnapshot {
  let prefix = fixture
    .keyspace
    .pack(&sub_key(org(), phys(), version, SubTag::Data, b""));
  let ts = fixture.cluster.tso_one();
  let mut out = BTreeMap::new();
  for key in fixture.cluster.key_li() {
    if !key.starts_with(&prefix) {
      continue;
    }
    let Some(raw) = fixture.cluster.get_value(&key, ts) else {
      continue;
    };
    out.insert(key, raw);
  }
  out
}

fn find_chunk_row(fixture: &Fixture, version: u64, pivot: &[u8]) -> (Vec<u8>, RowSnapshot) {
  let before = version_row(fixture, version);
  let key = before
    .iter()
    .find(|(_, raw)| {
      decode_list_chunk(raw)
        .unwrap()
        .item_li
        .iter()
        .any(|item| item.as_slice() == pivot)
    })
    .map(|(key, _)| key.clone())
    .expect("pivot chunk missing");
  (key, before)
}

fn exercise_local_edit(fixture: &Fixture, key: &[u8], encoding: Encoding) {
  let item_li: Vec<Vec<u8>> = (0..40).map(item).collect();
  fill(fixture, key, encoding, &item_li);
  let meta = meta_of(fixture, key).unwrap();
  assert_eq!(
    meta.encoding_tag(),
    match encoding {
      Encoding::Inline => LIST_ENC_INLINE,
      Encoding::Chunked => LIST_ENC_CHUNKED,
      Encoding::AutoId => LIST_ENC_AUTOID,
    }
  );
  let version = meta.version;
  let pivot = item(10);
  let (target, before) = find_chunk_row(fixture, version, &pivot);
  assert_eq!(
    block_on(fixture.queue.linsert(key, true, &pivot, b"ins")).unwrap(),
    41
  );
  assert_eq!(meta_of(fixture, key).unwrap().version, version);
  let after_insert = version_row(fixture, version);
  for (row_key, raw) in &before {
    if row_key != &target {
      assert_eq!(after_insert.get(row_key), Some(raw));
    }
  }
  assert_ne!(after_insert.get(&target), before.get(&target));
  assert_eq!(
    block_on(fixture.queue.lrange(key, 10, 10)).unwrap(),
    vec![b"ins".to_vec()]
  );
  assert_eq!(block_on(fixture.queue.lrem(key, 1, b"ins")).unwrap(), 1);
  assert_eq!(block_on(fixture.queue.lrange(key, 0, -1)).unwrap(), item_li);
  let after_remove = version_row(fixture, version);
  for (row_key, raw) in &before {
    if row_key != &target {
      assert_eq!(after_remove.get(row_key), Some(raw));
    }
  }

  let before_miss = fixture.cluster.prewrite_call_cnt();
  assert_eq!(block_on(fixture.queue.lrem(key, 0, b"absent")).unwrap(), 0);
  assert_eq!(fixture.cluster.prewrite_call_cnt(), before_miss);
  assert_eq!(block_on(fixture.queue.llen(key)).unwrap(), 40);

  let tail = item(39);
  let (tail_target, before_tail) = find_chunk_row(fixture, version, &tail);
  assert_eq!(block_on(fixture.queue.lrem(key, -1, &tail)).unwrap(), 1);
  let after_tail = version_row(fixture, version);
  for (row_key, raw) in &before_tail {
    if row_key != &tail_target {
      assert_eq!(after_tail.get(row_key), Some(raw));
    }
  }
  assert_eq!(block_on(fixture.queue.llen(key)).unwrap(), 39);

  let head = item(0);
  let (head_target, before_head) = find_chunk_row(fixture, version, &head);
  assert_eq!(block_on(fixture.queue.lrem(key, 1, &head)).unwrap(), 1);
  let after_head = version_row(fixture, version);
  for (row_key, raw) in &before_head {
    if row_key != &head_target {
      assert_eq!(after_head.get(row_key), Some(raw));
    }
  }
  assert_eq!(block_on(fixture.queue.llen(key)).unwrap(), 38);
}

#[test]
fn local_insert_and_remove_keep_unaffected_chunk_row() {
  let fixture = fixture_of(Encoding::Chunked);
  exercise_local_edit(&fixture, b"lc", Encoding::Chunked);
  let fixture = fixture_of(Encoding::AutoId);
  exercise_local_edit(&fixture, b"la", Encoding::AutoId);
}

fn exercise_basic_edit(encoding: Encoding, key: &[u8], item_li: Vec<Vec<u8>>) {
  let fixture = fixture_of(encoding);
  fill(&fixture, key, encoding, &item_li);
  let mut model = item_li;
  let len = model.len();
  assert_eq!(
    meta_of(&fixture, key).unwrap().encoding_tag(),
    match encoding {
      Encoding::Inline => LIST_ENC_INLINE,
      Encoding::Chunked => LIST_ENC_CHUNKED,
      Encoding::AutoId => LIST_ENC_AUTOID,
    }
  );

  let head = model[0].clone();
  assert_eq!(
    block_on(fixture.queue.linsert(key, true, &head, b"ih")).unwrap(),
    i64::try_from(len).unwrap() + 1
  );
  model.insert(0, b"ih".to_vec());
  let tail = model.last().unwrap().clone();
  assert_eq!(
    block_on(fixture.queue.linsert(key, false, &tail, b"it")).unwrap(),
    i64::try_from(len).unwrap() + 2
  );
  model.push(b"it".to_vec());
  let mid = model.len() / 2;
  let pivot = model[mid].clone();
  let len_before = model.len();
  assert_eq!(
    block_on(fixture.queue.linsert(key, true, &pivot, b"im")).unwrap(),
    i64::try_from(len_before).unwrap() + 1
  );
  model.insert(mid, b"im".to_vec());
  assert_eq!(
    block_on(fixture.queue.linsert(key, true, b"missing", b"x")).unwrap(),
    -1
  );
  assert_eq!(block_on(fixture.queue.lrem(key, 1, b"ih")).unwrap(), 1);
  model.retain(|item| item.as_slice() != b"ih");
  assert_eq!(block_on(fixture.queue.lrem(key, -1, b"it")).unwrap(), 1);
  model.retain(|item| item.as_slice() != b"it");
  assert_eq!(block_on(fixture.queue.lrem(key, 1, b"im")).unwrap(), 1);
  model.retain(|item| item.as_slice() != b"im");
  assert_eq!(block_on(fixture.queue.lrem(key, 0, b"absent")).unwrap(), 0);

  assert!(block_on(fixture.queue.lset(key, 0, b"first")).unwrap());
  model[0] = b"first".to_vec();
  let middle = model.len() / 2;
  assert!(
    block_on(
      fixture
        .queue
        .lset(key, i64::try_from(middle).unwrap(), b"middle")
    )
    .unwrap()
  );
  model[middle] = b"middle".to_vec();
  assert!(block_on(fixture.queue.lset(key, -1, b"last")).unwrap());
  let last = model.len() - 1;
  model[last] = b"last".to_vec();
  assert_eq!(block_on(fixture.queue.lrange(key, 0, -1)).unwrap(), model);
  assert_eq!(
    block_on(fixture.queue.llen(key)).unwrap(),
    u64::try_from(model.len()).unwrap()
  );
}

#[test]
fn head_middle_tail_edit_cover_all_encoding() {
  exercise_basic_edit(Encoding::Inline, b"li", (0..6).map(item).collect());
  exercise_basic_edit(Encoding::Chunked, b"lc", (0..24).map(item).collect());
  exercise_basic_edit(Encoding::AutoId, b"la", (0..24).map(item).collect());
}

fn exercise_duplicate_removal(encoding: Encoding, key: &[u8]) {
  let fixture = fixture_of(encoding);
  let item_li: Vec<Vec<u8>> = (0..24)
    .map(|idx| {
      if idx % 3 == 0 {
        b"x".to_vec()
      } else {
        item(idx)
      }
    })
    .collect();
  fill(&fixture, key, encoding, &item_li);
  let mut model = item_li;
  assert_eq!(block_on(fixture.queue.lrem(key, -1, b"x")).unwrap(), 1);
  let last = model
    .iter()
    .rposition(|item| item.as_slice() == b"x")
    .unwrap();
  model.remove(last);
  assert_eq!(block_on(fixture.queue.lrange(key, 0, -1)).unwrap(), model);
  assert_eq!(block_on(fixture.queue.lrem(key, 2, b"x")).unwrap(), 2);
  let mut removed = 0_usize;
  model.retain(|item| {
    if removed < 2 && item.as_slice() == b"x" {
      removed += 1;
      false
    } else {
      true
    }
  });
  assert_eq!(block_on(fixture.queue.lrange(key, 0, -1)).unwrap(), model);
  let expect_all = model.iter().filter(|item| item.as_slice() == b"x").count();
  assert_eq!(
    block_on(fixture.queue.lrem(key, 0, b"x")).unwrap(),
    u64::try_from(expect_all).unwrap()
  );
  model.retain(|item| item.as_slice() != b"x");
  assert_eq!(block_on(fixture.queue.lrange(key, 0, -1)).unwrap(), model);
}

fn exercise_oversized_edit(encoding: Encoding, key: &[u8]) {
  let fixture = fixture_of(encoding);
  let item_li: Vec<Vec<u8>> = (0..12).map(item).collect();
  fill(&fixture, key, encoding, &item_li);
  let mut model = item_li;
  let big = vec![b'X'; STRING_CHUNK_BYTES + 1];
  let pivot = model[5].clone();
  assert_eq!(
    block_on(fixture.queue.linsert(key, true, &pivot, &big)).unwrap(),
    13
  );
  model.insert(5, big.clone());
  assert_eq!(block_on(fixture.queue.lrange(key, 0, -1)).unwrap(), model);
  assert_eq!(
    block_on(fixture.queue.lindex(key, 5)).unwrap(),
    Some(big.clone())
  );
  assert_eq!(block_on(fixture.queue.lrem(key, 1, &big)).unwrap(), 1);
  model.remove(5);
  assert_eq!(block_on(fixture.queue.lrange(key, 0, -1)).unwrap(), model);
}

#[test]
fn duplicate_count_and_oversized_element_cover_all_encoding() {
  for (encoding, key) in [
    (Encoding::Inline, b"di".as_slice()),
    (Encoding::Chunked, b"dc".as_slice()),
    (Encoding::AutoId, b"da".as_slice()),
  ] {
    exercise_duplicate_removal(encoding, key);
    exercise_oversized_edit(encoding, key);
  }
}

fn large_hit_model(n: usize) -> HitModel {
  let mut full = Vec::with_capacity(n);
  let mut kept = Vec::with_capacity(n);
  let mut hit_cnt = 0_u64;
  for idx in 0..n {
    if idx % 5 == 0 {
      full.push(b"hit".to_vec());
      hit_cnt += 1;
    } else {
      let value = item(idx);
      kept.push(value.clone());
      full.push(value);
    }
  }
  (full, kept, hit_cnt)
}

#[test]
fn large_removal_builds_a_new_version_and_projects_a_complete_read() {
  let fixture = fixture_of(Encoding::Chunked);
  let (full, kept, hit_cnt) = large_hit_model(600);
  fill(&fixture, b"lr", Encoding::Chunked, &full);
  let old_meta = meta_of(&fixture, b"lr").unwrap();
  let (removed, observed) = join2(
    fixture.queue.lrem(b"lr", 0, b"hit"),
    fixture.queue.lrange(b"lr", 0, -1),
  );
  assert_eq!(removed.unwrap(), hit_cnt);
  let observed = observed.unwrap();
  assert!(observed == full || observed == kept);
  assert_eq!(block_on(fixture.queue.lrange(b"lr", 0, -1)).unwrap(), kept);
  let next = meta_of(&fixture, b"lr").unwrap();
  assert_ne!(next.version, old_meta.version);
  assert_eq!(next.encoding_tag(), LIST_ENC_CHUNKED);
  let drain = block_on(fixture.store.drain_gc(16)).unwrap();
  assert!(drain.task_cnt >= 1);
  assert!(version_row(&fixture, old_meta.version).is_empty());
}

#[test]
fn autoid_large_removal_rewrites_the_version_and_its_length_shard() {
  let fixture = fixture_of(Encoding::AutoId);
  let (full, kept, hit_cnt) = large_hit_model(600);
  fill(&fixture, b"la", Encoding::AutoId, &full);
  let old_meta = meta_of(&fixture, b"la").unwrap();
  assert_eq!(old_meta.encoding_tag(), LIST_ENC_AUTOID);
  assert_eq!(
    block_on(fixture.queue.lrem(b"la", 0, b"hit")).unwrap(),
    hit_cnt
  );
  assert_eq!(block_on(fixture.queue.lrange(b"la", 0, -1)).unwrap(), kept);
  assert_eq!(
    block_on(fixture.queue.llen(b"la")).unwrap(),
    u64::try_from(kept.len()).unwrap()
  );
  let next = meta_of(&fixture, b"la").unwrap();
  assert_ne!(next.version, old_meta.version);
  assert_eq!(next.encoding_tag(), LIST_ENC_AUTOID);
  let drain = block_on(fixture.store.drain_gc(16)).unwrap();
  assert!(drain.task_cnt >= 1);
}

#[test]
fn removing_every_element_drops_the_list() {
  for (encoding, key) in [
    (Encoding::Inline, b"ei".as_slice()),
    (Encoding::Chunked, b"ec".as_slice()),
    (Encoding::AutoId, b"ea".as_slice()),
  ] {
    let fixture = fixture_of(encoding);
    let item_li = vec![b"x".to_vec(); 40];
    fill(&fixture, key, encoding, &item_li);
    assert_eq!(block_on(fixture.queue.lrem(key, 0, b"x")).unwrap(), 40);
    assert_eq!(block_on(fixture.queue.llen(key)).unwrap(), 0);
    assert!(meta_of(&fixture, key).is_none());
    assert!(
      block_on(fixture.queue.lrange(key, 0, -1))
        .unwrap()
        .is_empty()
    );
  }
  let fixture = fixture_of(Encoding::Chunked);
  let item_li = vec![b"x".to_vec(); 200];
  fill(&fixture, b"el", Encoding::Chunked, &item_li);
  let old_meta = meta_of(&fixture, b"el").unwrap();
  assert_eq!(block_on(fixture.queue.lrem(b"el", 0, b"x")).unwrap(), 200);
  assert!(meta_of(&fixture, b"el").is_none());
  let drain = block_on(fixture.store.drain_gc(16)).unwrap();
  assert!(drain.task_cnt >= 1);
  assert!(version_row(&fixture, old_meta.version).is_empty());
  assert!(
    block_on(fixture.queue.lrange(b"el", 0, -1))
      .unwrap()
      .is_empty()
  );
}

#[test]
fn failed_large_removal_keeps_the_old_version_and_retry_succeeds() {
  let fixture = fixture_of(Encoding::Chunked);
  let (full, kept, hit_cnt) = large_hit_model(300);
  fill(&fixture, b"lf", Encoding::Chunked, &full);
  let old_meta = meta_of(&fixture, b"lf").unwrap();
  fixture.cluster.inject_prewrite_error(KvError::Conflict);
  let err = block_on(fixture.queue.lrem(b"lf", 0, b"hit")).unwrap_err();
  assert!(matches!(err, Error::Kv(KvError::Conflict)));
  assert_eq!(block_on(fixture.queue.lrange(b"lf", 0, -1)).unwrap(), full);
  assert_eq!(meta_of(&fixture, b"lf").unwrap(), old_meta);
  assert_eq!(
    block_on(fixture.queue.lrem(b"lf", 0, b"hit")).unwrap(),
    hit_cnt
  );
  assert_eq!(block_on(fixture.queue.lrange(b"lf", 0, -1)).unwrap(), kept);
}

#[test]
fn list_edit_cross_scan_page() {
  let cfg = QueueCfg {
    chunk_item_max: 1,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  };
  let (queue, cluster, _keyspace) = setup_with(cfg);
  let item_li: Vec<Vec<u8>> = (0..1_100).map(item).collect();
  block_on(queue.rpush(b"lp", &item_li)).unwrap();
  let tail = item(1_099);
  assert_eq!(
    block_on(queue.linsert(b"lp", true, &tail, b"tail-ins")).unwrap(),
    1_101
  );
  assert_eq!(
    block_on(queue.lindex(b"lp", 1_099)).unwrap(),
    Some(b"tail-ins".to_vec())
  );
  assert_eq!(block_on(queue.lrem(b"lp", -1, b"tail-ins")).unwrap(), 1);
  assert_eq!(block_on(queue.llen(b"lp")).unwrap(), 1_100);
  let before_miss = cluster.prewrite_call_cnt();
  assert_eq!(block_on(queue.lrem(b"lp", 0, b"absent")).unwrap(), 0);
  assert_eq!(cluster.prewrite_call_cnt(), before_miss);
  assert_eq!(
    block_on(queue.lrange(b"lp", -2, -1)).unwrap(),
    vec![item(1_098), tail]
  );
}

#[test]
fn missed_list_insert_pivot_never_prewrites() {
  for encoding in [Encoding::Inline, Encoding::Chunked, Encoding::AutoId] {
    let fixture = fixture_of(encoding);
    let item_li: Vec<Vec<u8>> = (0..20).map(item).collect();
    fill(&fixture, b"mi", encoding, &item_li);
    let before = fixture.cluster.prewrite_call_cnt();
    assert_eq!(
      block_on(fixture.queue.linsert(b"mi", true, b"absent", b"new")).unwrap(),
      -1
    );
    assert_eq!(
      fixture.cluster.prewrite_call_cnt(),
      before,
      "a missed LINSERT pivot must not issue a prewrite"
    );
  }
}
