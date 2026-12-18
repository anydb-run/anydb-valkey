//! Regressions for LPOS scanning, adaptive edit probes and directory decoding.

use std::collections::BTreeMap;

use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, QueueCfg, ValkeyQueue};
use anydb_valkey_store::{
  LIST_ENC_CHUNKED, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyType, decode_meta, meta_key, sub_key,
};

use super::support::{block_on, item, org, phys, setup_with};

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn cfg_chunked() -> QueueCfg {
  QueueCfg {
    chunk_item_max: 2,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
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

fn dir_row_li(fixture: &Fixture, version: u64) -> Vec<Vec<u8>> {
  let prefix = fixture
    .keyspace
    .pack(&sub_key(org(), phys(), version, SubTag::ListDir, b""));
  let mut out = Vec::new();
  for key in fixture.cluster.key_li() {
    if key.starts_with(&prefix) && key.len() > prefix.len() {
      out.push(key);
    }
  }
  out.sort();
  out
}

fn real_dir_key(fixture: &Fixture, version: u64) -> Vec<u8> {
  dir_row_li(fixture, version)
    .into_iter()
    .next()
    .expect("real directory row")
}

fn dir_entry_key(fixture: &Fixture, version: u64, payload: &[u8]) -> Vec<u8> {
  fixture
    .keyspace
    .pack(&sub_key(org(), phys(), version, SubTag::ListDir, payload))
}

type RowMap = BTreeMap<Vec<u8>, Vec<u8>>;

fn chunk_row_li(fixture: &Fixture, version: u64) -> RowMap {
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

fn overwrite_row(fixture: &Fixture, physical: Vec<u8>, raw: Vec<u8>) {
  let start = fixture.cluster.tso_one();
  let commit = fixture.cluster.tso_one();
  fixture
    .cluster
    .commit_write(vec![(physical, Some(raw))], start, commit, 0);
}

#[test]
fn lpos_large_list_scan_chunk_once_and_ignore_the_directory() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 1,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let total = 8_192_usize;
  let mut item_li: Vec<Vec<u8>> = (0..total).map(item).collect();
  for idx in [0_usize, 4_095, total - 1] {
    item_li[idx] = b"hit".to_vec();
  }
  block_on(fixture.queue.rpush(b"lp", &item_li)).unwrap();
  let meta = meta_of(&fixture, b"lp").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_CHUNKED);
  // Corrupting a real directory row proves the scan never decodes it per page.
  let corrupt = vec![0_u8, 0, 0, 1, 1];
  overwrite_row(&fixture, real_dir_key(&fixture, meta.version), corrupt);

  let before = fixture.cluster.scan_call_cnt();
  assert_eq!(
    block_on(fixture.queue.lpos(b"lp", b"hit", 1, Some(0), 0)).unwrap(),
    vec![0, 4_095, total - 1]
  );
  let forward_scan = fixture.cluster.scan_call_cnt().saturating_sub(before);
  assert!(
    (total / 64..=total / 64 + 2).contains(&usize::try_from(forward_scan).unwrap()),
    "LPOS must page through chunks once, got {forward_scan} scans"
  );
  let limit_li = fixture.cluster.scan_limit_li();
  assert!(
    limit_li
      .iter()
      .rev()
      .take(forward_scan as usize)
      .all(|limit| *limit == 64),
    "every full LPOS page must request a bounded chunk page"
  );

  let before_rev = fixture.cluster.scan_call_cnt();
  assert_eq!(
    block_on(fixture.queue.lpos(b"lp", b"hit", -1, Some(0), 0)).unwrap(),
    vec![total - 1, 4_095, 0]
  );
  let reverse_scan = fixture.cluster.scan_call_cnt().saturating_sub(before_rev);
  assert!(
    (total / 64..=total / 64 + 2).contains(&usize::try_from(reverse_scan).unwrap()),
    "reverse LPOS must page through chunks once, got {reverse_scan} scans"
  );
}

#[test]
fn directory_decode_rejects_corrupt_header_without_giant_preallocation() {
  let fixture = fixture_with(cfg_chunked());
  let item_li: Vec<Vec<u8>> = (0..8).map(item).collect();
  block_on(fixture.queue.rpush(b"bad", &item_li)).unwrap();
  let meta = meta_of(&fixture, b"bad").unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_CHUNKED);
  let row_li = dir_row_li(&fixture, meta.version);
  assert_eq!(row_li.len(), 4, "chunked list must own one row per chunk");
  let row = row_li.first().cloned().unwrap();

  overwrite_row(&fixture, row.clone(), vec![0_u8, 0, 0, 1, 1]);
  let err = block_on(fixture.queue.lrange(b"bad", 0, -1)).unwrap_err();
  assert!(matches!(err, Error::CorruptList));

  let huge = u32::MAX.to_be_bytes().to_vec();
  overwrite_row(&fixture, row.clone(), huge);
  let err = block_on(fixture.queue.lrange(b"bad", 0, -1)).unwrap_err();
  assert!(matches!(err, Error::CorruptList));

  // LPOS scans the chunk rows and must stay unaffected by a corrupt directory.
  assert_eq!(
    block_on(fixture.queue.lpos(b"bad", &item(3), 1, Some(0), 0)).unwrap(),
    vec![3]
  );

  let invalid = vec![0_u8, 1, 2, 3, 4];
  let bad_key = fixture.keyspace.pack(&sub_key(
    org(),
    phys(),
    meta.version,
    SubTag::ListDir,
    &invalid,
  ));
  overwrite_row(&fixture, bad_key, 2_u32.to_be_bytes().to_vec());
  let err = block_on(fixture.queue.lrange(b"bad", 0, -1)).unwrap_err();
  assert!(matches!(err, Error::CorruptList));
}

#[test]
fn head_insert_and_tail_rem_probe_a_single_boundary_chunk() {
  let fixture = fixture_with(cfg_chunked());
  let item_li: Vec<Vec<u8>> = (0..128).map(item).collect();
  block_on(fixture.queue.rpush(b"probe", &item_li)).unwrap();

  let before = fixture.cluster.scan_limit_li().len();
  assert_eq!(
    block_on(fixture.queue.linsert(b"probe", true, &item(0), b"hdr")).unwrap(),
    129
  );
  let limit_li = fixture.cluster.scan_limit_li();
  assert_eq!(
    &limit_li[before..],
    &[1, 1, 1],
    "head LINSERT must probe one boundary chunk and bounded directory rows"
  );

  let before = fixture.cluster.scan_limit_li().len();
  assert_eq!(
    block_on(fixture.queue.lrem(b"probe", -1, &item(127))).unwrap(),
    1
  );
  let limit_li = fixture.cluster.scan_limit_li();
  assert_eq!(
    &limit_li[before..],
    &[1, 1],
    "tail LREM must probe only one boundary chunk without a directory scan"
  );

  let head = block_on(fixture.queue.lrange(b"probe", 0, 2)).unwrap();
  assert_eq!(head, vec![b"hdr".to_vec(), item(0), item(1)]);

  let fresh = fixture_with(cfg_chunked());
  block_on(fresh.queue.rpush(b"grow", &item_li)).unwrap();
  let before = fresh.cluster.scan_limit_li().len();
  assert_eq!(
    block_on(fresh.queue.linsert(b"grow", true, &item(2), b"second")).unwrap(),
    129
  );
  let limit_li = fresh.cluster.scan_limit_li();
  assert_eq!(
    &limit_li[before..],
    &[1, 2, 1, 1],
    "a miss must grow the next probe page instead of reading 64 rows"
  );
}

#[test]
fn lset_rebalance_failure_is_atomic_and_retry_succeeds() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 2,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let version = 77_u64;
  let base = anydb_valkey_queue::encode_i64(0).to_vec();
  let mut payload_one = base.clone();
  payload_one.extend_from_slice(&1_u64.to_be_bytes());
  let mut payload_two = base;
  payload_two.extend_from_slice(&2_u64.to_be_bytes());
  let chunk_one = anydb_valkey_queue::encode_chunk(&[b"a".to_vec(), b"b".to_vec()]).unwrap();
  let chunk_two = anydb_valkey_queue::encode_chunk(&[b"c".to_vec(), b"d".to_vec()]).unwrap();

  let dir_raw = 2_u32.to_be_bytes().to_vec();

  let mut meta = ValkeyMeta::new(ValkeyType::List, version);
  meta.encoding = LIST_ENC_CHUNKED;
  meta.exact_len = 4;
  meta.ext_header = vec![0, 2, 2, 0];

  let write_li = vec![
    (
      fixture.keyspace.pack(&meta_key(org(), phys(), b"reb")),
      Some(anydb_valkey_store::encode_meta(&meta).unwrap()),
    ),
    (
      dir_entry_key(&fixture, version, &payload_one),
      Some(dir_raw.clone()),
    ),
    (
      dir_entry_key(&fixture, version, &payload_two),
      Some(dir_raw.clone()),
    ),
    (
      fixture
        .keyspace
        .pack(&sub_key(org(), phys(), version, SubTag::Data, &payload_one)),
      Some(chunk_one),
    ),
    (
      fixture
        .keyspace
        .pack(&sub_key(org(), phys(), version, SubTag::Data, &payload_two)),
      Some(chunk_two),
    ),
  ];
  let start = fixture.cluster.tso_one();
  let commit = fixture.cluster.tso_one();
  fixture.cluster.commit_write(write_li, start, commit, 0);
  let before = chunk_row_li(&fixture, version);

  let big = vec![b'z'; 65_537];
  fixture.cluster.inject_prewrite_error(KvError::Conflict);
  let err = block_on(fixture.queue.lset(b"reb", 0, &big)).unwrap_err();
  assert!(matches!(err, Error::Kv(KvError::Conflict)));
  assert_eq!(chunk_row_li(&fixture, version), before);
  assert_eq!(
    block_on(fixture.queue.lrange(b"reb", 0, -1)).unwrap(),
    vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
  );

  assert!(block_on(fixture.queue.lset(b"reb", 0, &big)).unwrap());
  assert_eq!(
    block_on(fixture.queue.lrange(b"reb", 0, -1)).unwrap(),
    vec![big, b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
  );
  let mut total = 0_u32;
  for raw in fixture.cluster.key_li().into_iter().filter_map(|key| {
    let prefix = fixture
      .keyspace
      .pack(&sub_key(org(), phys(), version, SubTag::ListDir, b""));
    key
      .starts_with(&prefix)
      .then(|| fixture.cluster.get_value(&key, fixture.cluster.tso_one()))
      .flatten()
  }) {
    let arr: [u8; 4] = raw.try_into().unwrap();
    total += u32::from_be_bytes(arr);
  }
  assert_eq!(
    total, 4,
    "directory counts must track the rewritten chunk split"
  );
}

#[test]
fn large_list_head_edit_and_miss_never_scan_directory_page() {
  let fixture = fixture_with(QueueCfg {
    chunk_item_max: 1,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let total = 6_000_usize;
  let item_li: Vec<Vec<u8>> = (0..total).map(item).collect();
  block_on(fixture.queue.rpush(b"wide", &item_li)).unwrap();
  let before = fixture.cluster.scan_limit_li().len();
  assert_eq!(
    block_on(fixture.queue.linsert(b"wide", true, &item(0), b"hdr")).unwrap(),
    i64::try_from(total + 1).unwrap()
  );
  let limit_li = fixture.cluster.scan_limit_li();
  assert!(
    limit_li[before..].iter().all(|limit| *limit <= 64),
    "head LINSERT scanned a directory page: {:?}",
    &limit_li[before..]
  );
  let before = fixture.cluster.scan_limit_li().len();
  assert_eq!(block_on(fixture.queue.lrem(b"wide", 1, b"hdr")).unwrap(), 1);
  let limit_li = fixture.cluster.scan_limit_li();
  assert!(
    limit_li[before..].iter().all(|limit| *limit <= 64),
    "head LREM scanned a directory page: {:?}",
    &limit_li[before..]
  );
  let before = fixture.cluster.scan_limit_li().len();
  assert_eq!(
    block_on(fixture.queue.lrem(b"wide", 0, b"absent")).unwrap(),
    0
  );
  let limit_li = fixture.cluster.scan_limit_li();
  let scan_cnt = limit_li.len() - before;
  assert!(
    limit_li[before..].iter().all(|limit| *limit <= 64),
    "missed LREM scanned a directory page: {:?}",
    &limit_li[before..]
  );
  assert!(
    scan_cnt <= total / 32 + 8,
    "missed LREM scan count {scan_cnt} exceeded the chunk page bound"
  );
}

#[test]
fn ltrim_rejects_a_tampered_boundary_count_before_mutating() {
  let fixture = fixture_with(cfg_chunked());
  let item_li: Vec<Vec<u8>> = (0..80).map(item).collect();
  block_on(fixture.queue.rpush(b"tb", &item_li)).unwrap();
  let meta = meta_of(&fixture, b"tb").unwrap();
  let row = real_dir_key(&fixture, meta.version);
  overwrite_row(&fixture, row, 3_u32.to_be_bytes().to_vec());
  let err = block_on(fixture.queue.ltrim(b"tb", 1, -1)).unwrap_err();
  assert!(matches!(err, Error::CorruptList));
}

fn seed_same_base_rank(fixture: &Fixture, key: &[u8], version: u64, rank: u64) -> Vec<u8> {
  let base = anydb_valkey_queue::encode_i64(0).to_vec();
  let mut payload_ext = base.clone();
  payload_ext.extend_from_slice(&rank.to_be_bytes());
  let chunk_base = anydb_valkey_queue::encode_chunk(&[b"a".to_vec(), b"b".to_vec()]).unwrap();
  let chunk_ext = anydb_valkey_queue::encode_chunk(&[b"c".to_vec()]).unwrap();
  let mut meta = ValkeyMeta::new(ValkeyType::List, version);
  meta.encoding = LIST_ENC_CHUNKED;
  meta.exact_len = 3;
  meta.ext_header = vec![0, 2, 2, 0];
  let write_li = vec![
    (
      fixture.keyspace.pack(&meta_key(org(), phys(), key)),
      Some(anydb_valkey_store::encode_meta(&meta).unwrap()),
    ),
    (
      dir_entry_key(fixture, version, &base),
      Some(2_u32.to_be_bytes().to_vec()),
    ),
    (
      dir_entry_key(fixture, version, &payload_ext),
      Some(1_u32.to_be_bytes().to_vec()),
    ),
    (
      fixture
        .keyspace
        .pack(&sub_key(org(), phys(), version, SubTag::Data, &base)),
      Some(chunk_base),
    ),
    (
      fixture
        .keyspace
        .pack(&sub_key(org(), phys(), version, SubTag::Data, &payload_ext)),
      Some(chunk_ext),
    ),
  ];
  let start = fixture.cluster.tso_one();
  let commit = fixture.cluster.tso_one();
  fixture.cluster.commit_write(write_li, start, commit, 0);
  payload_ext
}

#[test]
fn linsert_split_does_not_overwrite_same_base_extended_chunk() {
  let fixture = fixture_with(cfg_chunked());
  let version = 91_u64;
  let payload_ext = seed_same_base_rank(&fixture, b"collide", version, u64::MAX / 4);
  let ext_key = fixture
    .keyspace
    .pack(&sub_key(org(), phys(), version, SubTag::Data, &payload_ext));
  let ext_before = fixture
    .cluster
    .get_value(&ext_key, fixture.cluster.tso_one())
    .unwrap();

  assert_eq!(
    block_on(fixture.queue.linsert(b"collide", true, b"a", b"ins")).unwrap(),
    4
  );
  assert_eq!(
    block_on(fixture.queue.lrange(b"collide", 0, -1)).unwrap(),
    vec![b"ins".to_vec(), b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
  );
  assert_eq!(
    fixture
      .cluster
      .get_value(&ext_key, fixture.cluster.tso_one()),
    Some(ext_before),
    "the existing extended chunk row must stay untouched"
  );
}

#[test]
fn linsert_split_conflict_is_atomic_and_retry_preserves_chunks() {
  let fixture = fixture_with(cfg_chunked());
  let version = 92_u64;
  let _ = seed_same_base_rank(&fixture, b"clash", version, u64::MAX / 4);
  let before = chunk_row_li(&fixture, version);
  fixture.cluster.inject_prewrite_error(KvError::Conflict);
  let err = block_on(fixture.queue.linsert(b"clash", true, b"a", b"ins")).unwrap_err();
  assert!(matches!(err, Error::Kv(KvError::Conflict)));
  assert_eq!(chunk_row_li(&fixture, version), before);
  assert_eq!(
    block_on(fixture.queue.lrange(b"clash", 0, -1)).unwrap(),
    vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
  );

  assert_eq!(
    block_on(fixture.queue.linsert(b"clash", true, b"a", b"ins")).unwrap(),
    4
  );
  assert_eq!(
    block_on(fixture.queue.lrange(b"clash", 0, -1)).unwrap(),
    vec![b"ins".to_vec(), b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
  );
}

#[test]
fn linsert_split_rebalances_same_base_without_rank_gap() {
  let fixture = fixture_with(cfg_chunked());
  let version = 93_u64;
  let payload_ext = seed_same_base_rank(&fixture, b"rebal", version, 1);
  let ext_key = fixture
    .keyspace
    .pack(&sub_key(org(), phys(), version, SubTag::Data, &payload_ext));
  let ext_before = fixture
    .cluster
    .get_value(&ext_key, fixture.cluster.tso_one())
    .unwrap();

  assert_eq!(
    block_on(fixture.queue.linsert(b"rebal", true, b"a", b"ins")).unwrap(),
    4
  );
  assert_eq!(
    block_on(fixture.queue.lrange(b"rebal", 0, -1)).unwrap(),
    vec![b"ins".to_vec(), b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
  );
  assert!(
    fixture
      .cluster
      .key_li()
      .into_iter()
      .filter_map(|key| fixture.cluster.get_value(&key, fixture.cluster.tso_one()))
      .any(|raw| raw == ext_before),
    "the existing extended chunk must survive the base rebalance"
  );
}
