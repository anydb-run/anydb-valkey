//! Review regressions: multi-track slice boundaries, bounded open-transaction
//! staging, single-slice JSON and orphan limits, ordered commit identity and
//! redacted digest keys.

use anydb_base::{EngineKind, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{LogicalBatch, LogicalMutation};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::encode_i64;
use anydb_valkey_repl::{Error, OutboundPlane, ReplScope, ValkeyCdcEncoder};
use anydb_valkey_store::ValkeyType;

use crate::support::{
  batch, body_meta, data_key, db, decode_command_li, encoder, external_meta, json_blob_key,
  json_blob_meta, json_chunk_key, meta_key_of, meta_with_expire, org, phys, put,
};

const SLICE_LIMIT: usize = 1_024;
type OwnedRow = (Vec<u8>, Vec<u8>);

fn new_plane() -> (OutboundPlane, ReplScope) {
  let scope = ReplScope::new(org(), db());
  let mut plane = OutboundPlane::new();
  plane
    .ensure(scope, phys(), RespVersion::Resp2)
    .expect("outbound stream");
  (plane, scope)
}

fn slice_batch<'a>(resolved_ts: Tso, mutation_li: &'a [LogicalMutation<'a>]) -> LogicalBatch<'a> {
  LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts,
    mutation_li,
  }
}

fn put_commit<'a>(key: &'a [u8], value: &'a [u8], commit_ts: u64) -> LogicalMutation<'a> {
  let mut mutation = put(key, value);
  mutation.commit_ts = Tso::new(commit_ts);
  mutation
}

fn cdc_put(key: Vec<u8>, value: Vec<u8>, start_ts: u64, commit_ts: u64) -> CdcChange {
  CdcChange::put(key, value, Tso::new(start_ts), Tso::new(commit_ts))
}

fn inline_string_meta(version: u64, value: &[u8]) -> Vec<u8> {
  body_meta(
    ValkeyType::String,
    version,
    0,
    i64::try_from(value.len()).expect("value len"),
    value.to_vec(),
  )
}

fn has_set(command_li: &[Vec<Vec<u8>>], key: &[u8]) -> bool {
  command_li.iter().any(|command| {
    command.first().is_some_and(|name| name == b"SET")
      && command.get(1).is_some_and(|candidate| candidate == key)
  })
}

#[test]
fn meta_track_rejects_duplicate_and_tampered_metadata_without_offset_change() {
  let commit_ts = 90_u64;
  let version = 71_u64;
  let meta_key = meta_key_of(b"blob");
  let meta_v1 = inline_string_meta(version, b"v1");
  let meta_v2 = inline_string_meta(version, b"v2");
  let data0 = json_chunk_key(version, 0);
  let data1 = json_chunk_key(version, 1);
  let prefix = vec![cdc_put(meta_key.clone(), meta_v1.clone(), 1, commit_ts)];
  let duplicate_mixed = vec![
    cdc_put(meta_key.clone(), meta_v1.clone(), 1, commit_ts),
    cdc_put(data0.clone(), b"v0".to_vec(), 1, commit_ts),
  ];
  let tampered_mixed = vec![
    cdc_put(meta_key.clone(), meta_v2.clone(), 1, commit_ts),
    cdc_put(data0.clone(), b"v0".to_vec(), 1, commit_ts),
  ];

  let (mut plane, scope) = new_plane();
  plane
    .append_batch_prog(0, &prefix)
    .expect("metadata prefix slice");
  let offset = plane.identity(scope).expect("identity").0;
  assert!(offset > 0);
  for slice in [&duplicate_mixed, &tampered_mixed] {
    assert!(matches!(
      plane.append_batch_prog(0, slice),
      Err(Error::Protocol(_))
    ));
    assert_eq!(plane.identity(scope).expect("identity").0, offset);
  }

  let (mut mixed_plane, mixed_scope) = new_plane();
  mixed_plane
    .append_batch_prog(0, &duplicate_mixed)
    .expect("mixed slice");
  let mixed_offset = mixed_plane.identity(mixed_scope).expect("identity").0;
  let tampered_next = vec![
    cdc_put(meta_key, meta_v2, 1, commit_ts),
    cdc_put(data1, b"v1".to_vec(), 1, commit_ts),
  ];
  assert!(matches!(
    mixed_plane.append_batch_prog(0, &tampered_next),
    Err(Error::Protocol(_))
  ));
  assert_eq!(
    mixed_plane.identity(mixed_scope).expect("identity").0,
    mixed_offset
  );
}

#[test]
fn meta_track_interval_overlap_with_different_start_is_rejected() {
  let commit_ts = 95_u64;
  let mut row_li: Vec<OwnedRow> = (0..3_u64)
    .map(|idx| {
      (
        meta_key_of(format!("meta{idx}").as_bytes()),
        inline_string_meta(70_000 + idx, b"x"),
      )
    })
    .collect();
  row_li.sort_by(|left, right| left.0.cmp(&right.0));
  let version = 80_u64;
  let data0 = json_chunk_key(version, 0);
  let interval_slice = vec![
    cdc_put(row_li[0].0.clone(), row_li[0].1.clone(), 1, commit_ts),
    cdc_put(row_li[2].0.clone(), row_li[2].1.clone(), 1, commit_ts),
  ];
  let middle_overlap = vec![
    cdc_put(row_li[1].0.clone(), row_li[1].1.clone(), 1, commit_ts),
    cdc_put(data0, b"x".to_vec(), 1, commit_ts),
  ];
  let (mut plane, scope) = new_plane();
  plane
    .append_batch_prog(0, &interval_slice)
    .expect("metadata interval slice");
  let offset = plane.identity(scope).expect("identity").0;
  assert!(matches!(
    plane.append_batch_prog(0, &middle_overlap),
    Err(Error::Protocol(_))
  ));
  assert_eq!(plane.identity(scope).expect("identity").0, offset);
}

#[test]
fn open_txn_slice_count_bound_rejects_without_advancing_offset() {
  let commit_ts = 100_u64;
  let mut row_li: Vec<OwnedRow> = (0..SLICE_LIMIT + 1)
    .map(|idx| {
      (
        meta_key_of(format!("slice{idx}").as_bytes()),
        inline_string_meta(10_000 + idx as u64, b"x"),
      )
    })
    .collect();
  row_li.sort_by(|left, right| left.0.cmp(&right.0));
  let change_li: Vec<CdcChange> = row_li
    .into_iter()
    .map(|(key, value)| cdc_put(key, value, 1, commit_ts))
    .collect();
  let (mut plane, scope) = new_plane();
  for idx in 0..SLICE_LIMIT {
    plane
      .append_batch_prog(0, &change_li[idx..=idx])
      .expect("projected slice");
  }
  let offset = plane.identity(scope).expect("identity").0;
  let resolved = plane.resolved_ts(scope).expect("resolved watermark");
  assert!(offset > 0);
  assert!(matches!(
    plane.append_batch_prog(0, &change_li[SLICE_LIMIT..=SLICE_LIMIT]),
    Err(Error::Protocol(_))
  ));
  assert_eq!(plane.identity(scope).expect("identity").0, offset);
  assert_eq!(plane.resolved_ts(scope), Some(resolved));
}

fn external_ttl_meta(version: u64, expire_at_ms: u64) -> Vec<u8> {
  meta_with_expire(ValkeyType::String, version, expire_at_ms, 1, 0, vec![0])
}

fn large_user_key(idx: usize, len: usize) -> Vec<u8> {
  let mut key = format!("ttl{idx}").into_bytes();
  key.resize(len, b'x');
  key
}

#[test]
fn streaming_inline_expire_flushes_per_slice_without_staging() {
  let commit_ts = 45_u64;
  let row_cnt = SLICE_LIMIT + 1;
  let mut row_li: Vec<OwnedRow> = (0..row_cnt)
    .map(|idx| {
      (
        meta_key_of(format!("ttl{idx}").as_bytes()),
        meta_with_expire(
          ValkeyType::String,
          20_000 + idx as u64,
          5_000 + idx as u64,
          0,
          1,
          b"x".to_vec(),
        ),
      )
    })
    .collect();
  row_li.sort_by(|left, right| left.0.cmp(&right.0));
  let mutation_li: Vec<LogicalMutation<'_>> = row_li
    .iter()
    .map(|(key, value)| put_commit(key, value, commit_ts))
    .collect();
  let mut encoder = encoder();
  let frame = encoder
    .encode_batch(&slice_batch(Tso::new(0), &mutation_li))
    .expect("streaming inline ttl slice")
    .expect("frame");
  assert!(encoder.tracked_txn_byte_cnt() > 0);
  assert!(encoder.tracked_txn_byte_cnt() <= ValkeyCdcEncoder::TXN_EXPIRE_BYTE_MAX);
  let command_li = decode_command_li(&frame.bytes);
  let expire_cnt = command_li
    .iter()
    .filter(|command| command.first().is_some_and(|name| name == b"PEXPIREAT"))
    .count();
  assert_eq!(expire_cnt, row_cnt);
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(commit_ts), &[]))
      .expect("finish open ttl slice")
      .is_none()
  );
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
}

#[test]
fn deferred_external_expire_byte_bound_rejects_and_rolls_back_staging() {
  let commit_ts = 40_u64;
  let key_len = 4_096_usize;
  let mut encoder = encoder();
  let first_key = meta_key_of(&large_user_key(0, key_len));
  let first_value = external_ttl_meta(20_000, 5_000);
  let first_mutation = [put_commit(&first_key, &first_value, commit_ts)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(0), &first_mutation))
      .expect("deferred external ttl slice")
      .is_none()
  );
  let offset = encoder.offset();
  let tracked = encoder.tracked_txn_byte_cnt();
  assert!(tracked > key_len);
  let row_li: Vec<OwnedRow> = (1..1_025)
    .map(|idx| {
      (
        meta_key_of(&large_user_key(idx, key_len)),
        external_ttl_meta(20_000 + idx as u64, 5_000 + idx as u64),
      )
    })
    .collect();
  let mutation_li: Vec<LogicalMutation<'_>> = row_li
    .iter()
    .map(|(key, value)| put_commit(key, value, commit_ts))
    .collect();
  assert!(matches!(
    encoder.encode_batch(&slice_batch(Tso::new(0), &mutation_li)),
    Err(Error::Protocol(_))
  ));
  assert_eq!(encoder.offset(), offset);
  assert_eq!(encoder.tracked_txn_byte_cnt(), tracked);
}

#[test]
fn deferred_list_meta_accepts_beyond_batch_max_slices() {
  let commit_ts = 60_u64;
  let mut encoder = encoder();
  for idx in 0..SLICE_LIMIT + 1 {
    let row_li = list_meta_slice(idx);
    let mutation_li: Vec<LogicalMutation<'_>> = row_li
      .iter()
      .map(|(key, value)| put_commit(key, value, commit_ts))
      .collect();
    assert!(
      encoder
        .encode_batch(&slice_batch(Tso::new(0), &mutation_li))
        .expect("deferred list metadata slice")
        .is_some()
    );
  }
  assert!(encoder.tracked_txn_byte_cnt() > 0);
}

fn list_meta_row_li(start: usize, cnt: usize) -> Vec<OwnedRow> {
  (start..start + cnt)
    .map(|idx| {
      (
        meta_key_of(format!("lst{idx}").as_bytes()),
        external_meta(ValkeyType::List, 40_000 + idx as u64),
      )
    })
    .collect()
}

#[test]
fn deferred_list_meta_count_bound_rejects_and_rolls_back_staging() {
  let commit_ts = 61_u64;
  let limit = ValkeyCdcEncoder::TXN_LIST_META_MAX;
  let mut encoder = encoder();
  let row_li = list_meta_row_li(0, limit);
  let mutation_li: Vec<LogicalMutation<'_>> = row_li
    .iter()
    .map(|(key, value)| put_commit(key, value, commit_ts))
    .collect();
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(0), &mutation_li))
      .expect("list metadata at the count bound")
      .is_none()
  );
  let offset = encoder.offset();
  let tracked = encoder.tracked_txn_byte_cnt();
  assert!(tracked > 0);
  let extra_li = list_meta_row_li(limit, 1);
  let mutation_li: Vec<LogicalMutation<'_>> = extra_li
    .iter()
    .map(|(key, value)| put_commit(key, value, commit_ts))
    .collect();
  assert!(matches!(
    encoder.encode_batch(&slice_batch(Tso::new(0), &mutation_li)),
    Err(Error::Protocol(_))
  ));
  assert_eq!(encoder.offset(), offset);
  assert_eq!(encoder.tracked_txn_byte_cnt(), tracked);
}

fn list_meta_slice(idx: usize) -> Vec<OwnedRow> {
  let mut row_li = vec![
    (
      meta_key_of(format!("str{idx}").as_bytes()),
      inline_string_meta(30_000 + idx as u64, b"s"),
    ),
    (
      meta_key_of(format!("lst{idx}").as_bytes()),
      external_meta(ValkeyType::List, 40_000 + idx as u64),
    ),
  ];
  row_li.sort_by(|left, right| left.0.cmp(&right.0));
  row_li
}

#[test]
fn single_slice_json_total_byte_bound_rejects() {
  let per_doc = ValkeyCdcEncoder::TXN_JSON_BYTE_MAX / 2 + 4_096;
  let exact_len = i64::try_from(per_doc).expect("document len");
  let mut row_li: Vec<OwnedRow> = Vec::new();
  for idx in 0..2_u64 {
    let version = 50_000 + idx;
    row_li.push((
      meta_key_of(format!("doc{idx}").as_bytes()),
      json_blob_meta(version, exact_len),
    ));
    row_li.push((json_blob_key(version, 0), vec![b'x'; per_doc]));
  }
  let mutation_li: Vec<LogicalMutation<'_>> =
    row_li.iter().map(|(key, value)| put(key, value)).collect();
  let mut encoder = encoder();
  assert!(matches!(
    encoder.encode_batch(&batch(EngineKind::Valkey, &mutation_li)),
    Err(Error::Protocol(_))
  ));
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
  assert_eq!(encoder.offset(), 0);
}

#[test]
fn orphan_subrow_bound_accepts_1024_and_rejects_1025() {
  let version = 77_u64;
  let mut row_li: Vec<OwnedRow> = (0..SLICE_LIMIT)
    .map(|idx| {
      (
        data_key(version, &encode_i64(i64::try_from(idx).expect("index"))),
        vec![b'x'],
      )
    })
    .collect();
  let mutation_li: Vec<LogicalMutation<'_>> =
    row_li.iter().map(|(key, value)| put(key, value)).collect();
  let mut accepted = encoder();
  assert!(
    accepted
      .encode_batch(&slice_batch(Tso::new(1), &mutation_li))
      .expect("1024 orphan rows")
      .is_none()
  );
  assert!(accepted.tracked_txn_byte_cnt() > 0);
  assert_eq!(accepted.offset(), 0);

  row_li.push((
    data_key(
      version,
      &encode_i64(i64::try_from(SLICE_LIMIT).expect("index")),
    ),
    vec![b'x'],
  ));
  let mutation_li: Vec<LogicalMutation<'_>> =
    row_li.iter().map(|(key, value)| put(key, value)).collect();
  let mut rejected = encoder();
  assert!(matches!(
    rejected.encode_batch(&slice_batch(Tso::new(1), &mutation_li)),
    Err(Error::Protocol(_))
  ));
  assert_eq!(rejected.tracked_txn_byte_cnt(), 0);
}

#[test]
fn same_commit_different_start_transactions_are_both_projected() {
  let commit_ts = 120_u64;
  let key_a = meta_key_of(b"same_commit_a");
  let key_b = meta_key_of(b"same_commit_b");
  let val_a = inline_string_meta(60_001, b"a");
  let val_b = inline_string_meta(60_002, b"b");
  let first = cdc_put(key_a, val_a, 1, commit_ts);
  let second = cdc_put(key_b, val_b, 2, commit_ts);

  let (mut plane, scope) = new_plane();
  let (applied, _) = plane
    .append_batch_prog(commit_ts, &[first.clone(), second.clone()])
    .expect("same batch transactions");
  assert_eq!(applied, 2);
  let command_li = decode_command_li(&plane.slice_from(scope, 0).expect("backlog"));
  assert!(has_set(&command_li, b"same_commit_a"));
  assert!(has_set(&command_li, b"same_commit_b"));

  let (mut plane, scope) = new_plane();
  plane
    .append_batch_prog(commit_ts, &[first])
    .expect("first transaction");
  plane
    .append_batch_prog(commit_ts, &[second])
    .expect("second transaction");
  let command_li = decode_command_li(&plane.slice_from(scope, 0).expect("backlog"));
  assert!(has_set(&command_li, b"same_commit_a"));
  assert!(has_set(&command_li, b"same_commit_b"));
}

#[test]
fn same_commit_higher_start_marks_progress_and_changed_scope() {
  let commit_ts = 121_u64;
  let first = cdc_put(
    meta_key_of(b"same_commit_start_a"),
    inline_string_meta(60_101, b"a"),
    1,
    commit_ts,
  );
  let second = cdc_put(
    meta_key_of(b"same_commit_start_b"),
    inline_string_meta(60_102, b"b"),
    2,
    commit_ts,
  );
  let (mut plane, scope) = new_plane();
  assert!(plane.attach(scope, 7, "127.0.0.1", 6379));
  let (applied, changed) = plane
    .append_batch_prog(commit_ts, &[first])
    .expect("first transaction");
  assert_eq!(applied, 1);
  assert_eq!(changed, vec![scope]);
  let (applied, changed) = plane
    .append_batch_prog(commit_ts, &[second])
    .expect("second transaction");
  assert_eq!(applied, 1);
  assert_eq!(changed, vec![scope], "higher start_ts must report progress");
}

#[test]
fn outbound_debug_redacts_slice_digest_key() {
  let (plane, _) = new_plane();
  let text = format!("{plane:?}");
  assert!(text.contains("SliceDigestKey(<redacted>)"));
}
