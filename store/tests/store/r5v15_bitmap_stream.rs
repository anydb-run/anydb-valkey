//! Streaming, batching and publication contracts of `BITOP`.
//!
//! The tests pin metadata batching, byte-bounded chunk windows, invisible new
//! version publication, lazy GC reclamation of failed versions, destination as
//! source with TTL expiry and atomic CDC visibility of streamed chunks.

use anydb_kv::{CdcClient, CdcOp, KvError};
use anydb_valkey_store::{
  BitOp, Error, STRING_CHUNK_BYTES, SYS_VALKEY_GC, SetCfg, SubTag, ValkeyMeta, ValkeyType,
  chunk_key, decode_meta, encode_meta, meta_key, parse_meta_key, parse_version_key,
};

use super::{
  fixture::{block_on, now_ms, org, phys, set_now},
  probe_support::{
    PROBE_BYTE_LIMIT, ProbeFixture, drain_all, probe_fixture, raw_key, raw_meta, version_key_li,
  },
};

/// Total bytes of one dense twenty-chunk bitmap source.
const STREAM_LEN: usize = 20 * STRING_CHUNK_BYTES + 97;
/// Maximum chunk rows carried by one bounded probe window.
const PROBE_ROW_MAX: usize = PROBE_BYTE_LIMIT / STRING_CHUNK_BYTES;
/// Maximum metadata rows carried by one bounded metadata probe.
const META_ROW_MAX: usize = 1_024;

/// Deterministic non-zero bytes for the selected chunks of one bitmap.
fn pattern_bytes(chunk_li: &[(usize, u32)], total_len: usize) -> Vec<u8> {
  let mut bytes = vec![0_u8; total_len];
  for &(chunk, seed) in chunk_li {
    let start = chunk * STRING_CHUNK_BYTES;
    if start >= total_len {
      continue;
    }
    let end = (start + STRING_CHUNK_BYTES).min(total_len);
    let mut state = seed.wrapping_mul(0x9E37_79B9).wrapping_add(1);
    for byte in &mut bytes[start..end] {
      state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
      *byte = (state >> 24) as u8;
    }
  }
  bytes
}

/// Writes one string through the normal `SET` chunk layout.
fn seed(f: &ProbeFixture, key: &[u8], value: &[u8]) {
  block_on(f.store.set(key, value, SetCfg::default())).unwrap();
}

/// Reference implementation of one `BITOP` byte result.
fn combine(op: BitOp, src_li: &[&[u8]]) -> Vec<u8> {
  let max_len = src_li.iter().fold(0_usize, |cur, src| cur.max(src.len()));
  let init = if op == BitOp::And { 0xFF } else { 0 };
  let mut out = vec![init; max_len];
  for src in src_li {
    for (idx, byte) in out.iter_mut().enumerate() {
      let src_byte = match src.get(idx) {
        Some(byte) => *byte,
        None => 0,
      };
      match op {
        BitOp::And => *byte &= src_byte,
        BitOp::Or => *byte |= src_byte,
        BitOp::Xor => *byte ^= src_byte,
        BitOp::Not => *byte = !src_byte,
      }
    }
  }
  out
}

/// Decoded metadata of one user key.
fn meta(f: &ProbeFixture, key: &[u8]) -> Option<ValkeyMeta> {
  raw_meta(f, key).map(|raw| decode_meta(&raw).unwrap())
}

/// Stored chunk row of one version.
fn chunk_of(f: &ProbeFixture, version: u64, idx: u32) -> Option<Vec<u8>> {
  raw_key(f, &chunk_key(org(), phys(), version, idx))
}

/// Dense multi-chunk sources for streaming tests.
fn seed_sources(f: &ProbeFixture, chunk_cnt: usize) -> (Vec<u8>, Vec<u8>) {
  let total_len = chunk_cnt * STRING_CHUNK_BYTES + 97;
  let chunk_li: Vec<(usize, u32)> = (0..chunk_cnt).map(|idx| (idx, idx as u32 + 1)).collect();
  let a = pattern_bytes(&chunk_li, total_len);
  let b = pattern_bytes(&chunk_li, total_len - STRING_CHUNK_BYTES / 2);
  seed(f, b"a", &a);
  seed(f, b"b", &b);
  (a, b)
}

/// Dense twenty-chunk sources for streaming tests.
fn seed_stream_sources(f: &ProbeFixture) -> (Vec<u8>, Vec<u8>) {
  seed_sources(f, 20)
}

#[test]
fn bitop_streams_large_target_with_bounded_probes_and_writes() {
  let f = probe_fixture();
  let (a, b) = seed_stream_sources(&f);
  let old = pattern_bytes(&[(0, 7), (2, 7)], 2 * STRING_CHUNK_BYTES + 3);
  seed(&f, b"dst", &old);
  let old_version = meta(&f, b"dst").unwrap().version;
  let expected = combine(BitOp::Or, &[&a, &b]);
  let total_chunk = expected.len().div_ceil(STRING_CHUNK_BYTES);
  f.client.reset();
  let len = block_on(
    f.store
      .bit_op(BitOp::Or, b"dst", &[b"a".to_vec(), b"b".to_vec()]),
  )
  .unwrap();
  assert_eq!(len as usize, expected.len());
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(expected));
  let next = meta(&f, b"dst").unwrap();
  assert_ne!(next.version, old_version);
  assert_eq!(next.exact_len as usize, STREAM_LEN);
  assert_eq!(next.expire_at_ms, 0);
  let state = f.client.state.borrow();
  assert!(
    state.get_req_cnt <= 8,
    "bitmap round trips were not batched: {}",
    state.get_req_cnt
  );
  assert!(
    state.get_req_cnt < total_chunk as u64,
    "chunk probes outnumbered output chunks"
  );
  assert!(
    state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT,
    "one probe carried {} key bytes",
    state.max_get_key_byte_cnt
  );
  assert!(
    state.max_get_value_byte_cnt <= PROBE_BYTE_LIMIT,
    "one probe buffered {} value bytes",
    state.max_get_value_byte_cnt
  );
  assert!(
    state
      .max_get_key_byte_cnt
      .saturating_add(state.max_get_value_byte_cnt)
      <= PROBE_BYTE_LIMIT,
    "one probe exceeded the byte budget: {} key + {} value bytes",
    state.max_get_key_byte_cnt,
    state.max_get_value_byte_cnt
  );
  assert!(
    state.flush_req_cnt >= 2,
    "large target was not flushed in batches"
  );
  assert!(
    state.max_flush_mutation_cnt <= PROBE_ROW_MAX,
    "one flush carried {} mutations",
    state.max_flush_mutation_cnt
  );
  assert!(
    state.max_flush_mutation_byte_cnt <= PROBE_BYTE_LIMIT,
    "one flush carried {} mutation bytes",
    state.max_flush_mutation_byte_cnt
  );
  assert_eq!(state.commit_req_cnt, 1, "target published more than once");
  let meta_logical = meta_key(org(), phys(), b"dst");
  assert!(
    state
      .flush_key_li
      .iter()
      .all(|key| key.as_slice() != meta_logical.as_slice()),
    "metadata row was flushed before the final publication"
  );
  assert!(
    state
      .flush_key_li
      .iter()
      .all(|key| !key.starts_with(SYS_VALKEY_GC)),
    "old-version GC task was flushed before the final publication"
  );
  assert!(
    state
      .prewrite_key_li
      .iter()
      .any(|key| key.as_slice() == meta_logical.as_slice()),
    "metadata row was missing from the final commit"
  );
  assert!(
    state
      .prewrite_key_li
      .iter()
      .any(|key| key.starts_with(SYS_VALKEY_GC)),
    "old-version GC task was missing from the final commit"
  );
  drop(state);
  assert!(chunk_of(&f, old_version, 0).is_some());
  let drain = block_on(f.store.drain_gc(16)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(chunk_of(&f, old_version, 0).is_none());
  assert!(chunk_of(&f, next.version, 0).is_some());
  assert!(chunk_of(&f, next.version, 19).is_some());
}

#[test]
fn bitop_omits_middle_zero_chunk_and_keeps_tail_chunk() {
  let f = probe_fixture();
  let total_len = 4 * STRING_CHUNK_BYTES + 37;
  let a = pattern_bytes(&[(0, 3), (2, 5)], total_len);
  let b = pattern_bytes(&[(0, 6), (2, 8)], total_len);
  seed(&f, b"a", &a);
  seed(&f, b"b", &b);
  let expected = combine(BitOp::Or, &[&a, &b]);
  let len = block_on(
    f.store
      .bit_op(BitOp::Or, b"sparse", &[b"a".to_vec(), b"b".to_vec()]),
  )
  .unwrap();
  assert_eq!(len as usize, total_len);
  assert_eq!(block_on(f.store.get(b"sparse")).unwrap(), Some(expected));
  let sparse = meta(&f, b"sparse").unwrap();
  assert!(chunk_of(&f, sparse.version, 0).is_some());
  assert!(chunk_of(&f, sparse.version, 1).is_none());
  assert!(chunk_of(&f, sparse.version, 2).is_some());
  assert!(chunk_of(&f, sparse.version, 3).is_none());
  assert_eq!(
    chunk_of(&f, sparse.version, 4),
    Some(vec![0_u8; 37]),
    "the all-zero tail chunk must cover exact_len for CDC replay"
  );

  let disjoint_a = pattern_bytes(&[(0, 9)], total_len);
  let disjoint_b = pattern_bytes(&[(1, 11)], total_len);
  seed(&f, b"x", &disjoint_a);
  seed(&f, b"y", &disjoint_b);
  let len = block_on(
    f.store
      .bit_op(BitOp::And, b"zero", &[b"x".to_vec(), b"y".to_vec()]),
  )
  .unwrap();
  assert_eq!(len as usize, total_len);
  assert_eq!(
    block_on(f.store.get(b"zero")).unwrap(),
    Some(vec![0_u8; total_len])
  );
  let zero = meta(&f, b"zero").unwrap();
  assert_eq!(zero.exact_len as usize, total_len);
  let zero_cnt = usize::try_from(zero.exact_len)
    .unwrap()
    .div_ceil(STRING_CHUNK_BYTES);
  assert_eq!(zero_cnt, 5);
  for idx in 0..4 {
    assert!(chunk_of(&f, zero.version, idx).is_none());
  }
  assert_eq!(
    chunk_of(&f, zero.version, 4),
    Some(vec![0_u8; 37]),
    "an all-zero result must retain its tail chunk"
  );

  let inverted = combine(BitOp::Not, &[&disjoint_a]);
  let len = block_on(f.store.bit_op(BitOp::Not, b"inv", &[b"x".to_vec()])).unwrap();
  assert_eq!(len as usize, total_len);
  assert_eq!(block_on(f.store.get(b"inv")).unwrap(), Some(inverted));
}

#[test]
fn bitop_keeps_trailing_zero_chunk_and_all_zero_result_tail() {
  let f = probe_fixture();
  let total_len = 7 * STRING_CHUNK_BYTES + 19;
  let a = pattern_bytes(&[(0, 3)], total_len);
  let b = pattern_bytes(&[(1, 5)], total_len);
  seed(&f, b"a", &a);
  seed(&f, b"b", &b);
  let expected = combine(BitOp::Or, &[&a, &b]);
  let len = block_on(
    f.store
      .bit_op(BitOp::Or, b"trail", &[b"a".to_vec(), b"b".to_vec()]),
  )
  .unwrap();
  assert_eq!(len as usize, total_len);
  assert_eq!(block_on(f.store.get(b"trail")).unwrap(), Some(expected));
  let trail = meta(&f, b"trail").unwrap();
  assert_eq!(trail.exact_len as usize, total_len);
  assert!(chunk_of(&f, trail.version, 0).is_some());
  assert!(chunk_of(&f, trail.version, 1).is_some());
  for idx in 2..7 {
    assert!(chunk_of(&f, trail.version, idx).is_none());
  }
  assert_eq!(
    chunk_of(&f, trail.version, 7),
    Some(vec![0_u8; 19]),
    "the last of several trailing zero chunks must stay written"
  );

  let disjoint_a = pattern_bytes(&[(0, 7)], total_len);
  let disjoint_b = pattern_bytes(&[(1, 9)], total_len);
  seed(&f, b"x", &disjoint_a);
  seed(&f, b"y", &disjoint_b);
  let len = block_on(
    f.store
      .bit_op(BitOp::And, b"zero_absent", &[b"x".to_vec(), b"y".to_vec()]),
  )
  .unwrap();
  assert_eq!(len as usize, total_len);
  let zero_absent = meta(&f, b"zero_absent").unwrap();
  assert_eq!(zero_absent.exact_len as usize, total_len);
  for idx in 0..7 {
    assert!(chunk_of(&f, zero_absent.version, idx).is_none());
  }
  assert_eq!(
    chunk_of(&f, zero_absent.version, 7),
    Some(vec![0_u8; 19]),
    "a fresh all-zero result must retain its tail chunk"
  );
  assert_eq!(
    block_on(f.store.get(b"zero_absent")).unwrap(),
    Some(vec![0_u8; total_len])
  );

  let old_len = 2 * STRING_CHUNK_BYTES + 5;
  let old_value = pattern_bytes(&[(0, 11), (1, 11)], old_len);
  seed(&f, b"dst", &old_value);
  let old_version = meta(&f, b"dst").unwrap().version;
  let len = block_on(
    f.store
      .bit_op(BitOp::And, b"dst", &[b"x".to_vec(), b"y".to_vec()]),
  )
  .unwrap();
  assert_eq!(len as usize, total_len);
  let zero_dst = meta(&f, b"dst").unwrap();
  assert_ne!(zero_dst.version, old_version);
  assert_eq!(zero_dst.exact_len as usize, total_len);
  assert!(chunk_of(&f, old_version, 0).is_some());
  assert!(chunk_of(&f, zero_dst.version, 0).is_none());
  assert_eq!(
    chunk_of(&f, zero_dst.version, 7),
    Some(vec![0_u8; 19]),
    "replacing a live destination with zeros must retain its tail chunk"
  );
  assert_eq!(
    block_on(f.store.get(b"dst")).unwrap(),
    Some(vec![0_u8; total_len])
  );
  assert_eq!(block_on(f.store.drain_gc(16)).unwrap().task_cnt, 1);
  assert!(chunk_of(&f, old_version, 0).is_none());
  assert!(chunk_of(&f, zero_dst.version, 7).is_some());
}

#[test]
fn bitop_meta_batch_stays_inside_probe_budget() {
  let f = probe_fixture();
  let value_len = 60 * 1_024;
  let value = pattern_bytes(&[(0, 1)], value_len);
  let key_cnt = 33_usize;
  let mut src_li = Vec::with_capacity(key_cnt);
  for idx in 0..key_cnt {
    let key = format!("bit{idx:02}").into_bytes();
    seed(&f, &key, &value);
    src_li.push(key);
  }
  f.client.reset();
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap();
  assert_eq!(len as usize, value_len);
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(value));
  let state = f.client.state.borrow();
  assert!(
    state.get_req_cnt >= 3,
    "metadata reads were not split: {} requests",
    state.get_req_cnt
  );
  assert!(
    state.max_get_row_cnt <= META_ROW_MAX,
    "one metadata probe carried {} rows",
    state.max_get_row_cnt
  );
  assert!(
    state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT,
    "one metadata probe carried {} key bytes",
    state.max_get_key_byte_cnt
  );
  assert!(
    state.max_get_value_byte_cnt <= PROBE_BYTE_LIMIT,
    "one metadata probe buffered {} value bytes",
    state.max_get_value_byte_cnt
  );
  assert!(
    state
      .max_get_key_byte_cnt
      .saturating_add(state.max_get_value_byte_cnt)
      <= PROBE_BYTE_LIMIT,
    "one metadata probe exceeded the byte budget: {} key + {} value bytes",
    state.max_get_key_byte_cnt,
    state.max_get_value_byte_cnt
  );
}

#[test]
fn bitop_small_meta_keys_keep_worst_case_probe_bound() {
  let f = probe_fixture();
  let key_cnt = 1_000_usize;
  let value = vec![0xA5_u8; 24];
  let mut write_li = Vec::with_capacity(key_cnt);
  let mut src_li = Vec::with_capacity(key_cnt);
  for idx in 0..key_cnt {
    let key = format!("small{idx:04}").into_bytes();
    let version = u64::try_from(idx.saturating_add(1)).unwrap();
    let mut meta = ValkeyMeta::new(ValkeyType::String, version);
    meta.exact_len = i64::try_from(value.len()).unwrap();
    meta.ext_header = value.clone();
    let physical = f.keyspace.pack(&meta_key(org(), phys(), &key));
    write_li.push((physical, Some(encode_meta(&meta).unwrap())));
    src_li.push(key);
  }
  let start_ts = f.cluster.tso_one();
  let commit_ts = f.cluster.tso_one();
  f.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  f.client.reset();
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap();
  assert_eq!(len as usize, value.len());
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(value));
  let state = f.client.state.borrow();
  let min_req_cnt = u64::try_from(key_cnt.div_ceil(16)).unwrap();
  assert!(
    state.get_req_cnt >= min_req_cnt,
    "small metadata probes widened past the worst-case bound: {} requests for {key_cnt} keys",
    state.get_req_cnt
  );
  assert!(
    state.max_get_row_cnt <= 16,
    "one metadata probe carried {} rows",
    state.max_get_row_cnt
  );
  assert!(
    state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT,
    "one metadata probe carried {} key bytes",
    state.max_get_key_byte_cnt
  );
  assert!(
    state.max_get_value_byte_cnt <= PROBE_BYTE_LIMIT,
    "one metadata probe buffered {} value bytes",
    state.max_get_value_byte_cnt
  );
  assert!(
    state
      .max_get_key_byte_cnt
      .saturating_add(state.max_get_value_byte_cnt)
      <= PROBE_BYTE_LIMIT,
    "one metadata probe exceeded the byte budget: {} key + {} value bytes",
    state.max_get_key_byte_cnt,
    state.max_get_value_byte_cnt
  );
}

#[test]
fn bitop_supports_multi_length_duplicates_and_missing_sources() {
  let f = probe_fixture();
  let long_len = 2 * STRING_CHUNK_BYTES + 19;
  let long = pattern_bytes(&[(0, 2), (1, 4), (2, 6)], long_len);
  let short = pattern_bytes(&[(0, 8)], 17);
  seed(&f, b"long", &long);
  seed(&f, b"short", &short);
  let src_li = vec![b"long".to_vec(), b"short".to_vec(), b"missing".to_vec()];
  let expected = combine(BitOp::Xor, &[&long, &short, &[]]);
  let len = block_on(f.store.bit_op(BitOp::Xor, b"dst", &src_li)).unwrap();
  assert_eq!(len as usize, long_len);
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(expected));

  let expected = combine(BitOp::And, &[&long, &[]]);
  let len = block_on(
    f.store
      .bit_op(BitOp::And, b"and", &[b"long".to_vec(), b"missing".to_vec()]),
  )
  .unwrap();
  assert_eq!(len as usize, long_len);
  assert_eq!(block_on(f.store.get(b"and")).unwrap(), Some(expected));

  let len = block_on(
    f.store
      .bit_op(BitOp::Xor, b"dup", &[b"long".to_vec(), b"long".to_vec()]),
  )
  .unwrap();
  assert_eq!(len as usize, long_len);
  assert_eq!(
    block_on(f.store.get(b"dup")).unwrap(),
    Some(vec![0_u8; long_len])
  );

  // A shorter chunked source must zero the tail chunks of AND.
  let short_chunked = pattern_bytes(&[(0, 5)], STRING_CHUNK_BYTES + 3);
  seed(&f, b"short_chunk", &short_chunked);
  let expected = combine(BitOp::And, &[&long, &short_chunked]);
  let len = block_on(f.store.bit_op(
    BitOp::And,
    b"and_chunk",
    &[b"long".to_vec(), b"short_chunk".to_vec()],
  ))
  .unwrap();
  assert_eq!(len as usize, long_len);
  assert_eq!(block_on(f.store.get(b"and_chunk")).unwrap(), Some(expected));
}

#[test]
fn bitop_dst_as_source_clears_live_ttl() {
  let f = probe_fixture();
  let len_byte = 3 * STRING_CHUNK_BYTES + 11;
  let value = pattern_bytes(&[(0, 1), (1, 2), (2, 3)], len_byte);
  seed(&f, b"dst", &value);
  let old_version = meta(&f, b"dst").unwrap().version;
  block_on(f.store.pexpire(b"dst", 10_000)).unwrap();
  assert!(meta(&f, b"dst").unwrap().expire_at_ms != 0);
  let expected = combine(BitOp::Not, &[&value]);
  let len = block_on(f.store.bit_op(BitOp::Not, b"dst", &[b"dst".to_vec()])).unwrap();
  assert_eq!(len as usize, len_byte);
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(expected));
  let next = meta(&f, b"dst").unwrap();
  assert_ne!(next.version, old_version);
  assert_eq!(next.expire_at_ms, 0);
  let drain = block_on(f.store.drain_gc(16)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert!(chunk_of(&f, old_version, 0).is_none());
}

#[test]
fn bitop_handles_expired_dst_and_expired_sources() {
  let f = probe_fixture();
  let base = now_ms();
  let dst_len = 4 * STRING_CHUNK_BYTES + 5;
  let old_dst = pattern_bytes(&[(0, 9), (3, 9)], dst_len);
  seed(&f, b"dst", &old_dst);
  let old_version = meta(&f, b"dst").unwrap().version;
  block_on(f.store.pexpire(b"dst", 1)).unwrap();
  let expired_len = 2 * STRING_CHUNK_BYTES + 13;
  let expired_src = pattern_bytes(&[(0, 4), (1, 4)], expired_len);
  seed(&f, b"gone", &expired_src);
  let gone_version = meta(&f, b"gone").unwrap().version;
  block_on(f.store.pexpire(b"gone", 1)).unwrap();
  let live_len = STRING_CHUNK_BYTES + 7;
  let live = pattern_bytes(&[(0, 12), (1, 12)], live_len);
  seed(&f, b"live", &live);
  set_now(base + 2);
  let src_li = vec![b"dst".to_vec(), b"gone".to_vec(), b"live".to_vec()];
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap();
  assert_eq!(len as usize, live_len);
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(live));
  assert!(meta(&f, b"gone").is_none(), "expired source row survived");
  let next = meta(&f, b"dst").unwrap();
  assert_ne!(next.version, old_version);
  assert_eq!(next.expire_at_ms, 0);
  let drained = drain_all(&f.store);
  assert!(drained.task_cnt >= 2, "expired versions were not reclaimed");
  assert!(chunk_of(&f, old_version, 0).is_none());
  assert!(chunk_of(&f, gone_version, 0).is_none());
  assert!(chunk_of(&f, next.version, 0).is_some());
}

#[test]
fn bitop_expired_dst_as_only_source_removes_the_key() {
  let f = probe_fixture();
  let base = now_ms();
  let value = pattern_bytes(&[(0, 1), (1, 1)], 2 * STRING_CHUNK_BYTES + 9);
  seed(&f, b"dst", &value);
  let old_version = meta(&f, b"dst").unwrap().version;
  block_on(f.store.pexpire(b"dst", 1)).unwrap();
  set_now(base + 2);
  let len = block_on(f.store.bit_op(BitOp::Not, b"dst", &[b"dst".to_vec()])).unwrap();
  assert_eq!(len, 0);
  assert!(raw_meta(&f, b"dst").is_none());
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert!(chunk_of(&f, old_version, 0).is_none());
}

#[test]
fn bitop_flush_failure_rolls_back_and_reclaims_unpublished_version() {
  let f = probe_fixture();
  let (a, b) = seed_sources(&f, 70);
  let before_row_li = version_key_li(&f);
  let checkpoint = f.cluster.tso_one();
  let mut cdc = CdcClient::subscribe(
    f.cluster.clone(),
    f.keyspace.codec().clone(),
    checkpoint,
    false,
    true,
  );
  f.client.reset();
  f.client.state.borrow_mut().fail_flush_at = 1;
  let src_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert!(f.client.state.borrow().flush_req_cnt >= 4);
  assert!(f.client.state.borrow().rollback_req_cnt >= 1);
  assert!(raw_meta(&f, b"dst").is_none());
  assert!(block_on(f.store.get(b"dst")).unwrap().is_none());
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
  let batch = block_on(cdc.poll()).unwrap();
  assert!(
    batch
      .event_li
      .iter()
      .all(|event| parse_version_key(&event.key).is_none()),
    "failed stream exposed unpublished version rows"
  );
  assert_eq!(combine(BitOp::Or, &[&a, &b]).len(), a.len());
}

#[test]
fn bitop_precommit_failure_reclaims_unpublished_version() {
  let f = probe_fixture();
  seed_stream_sources(&f);
  let before_row_li = version_key_li(&f);
  f.client.reset();
  f.cluster.inject_prewrite_error(KvError::Conflict);
  let src_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert!(f.client.state.borrow().flush_req_cnt >= 2);
  assert!(raw_meta(&f, b"dst").is_none());
  assert!(block_on(f.store.get(b"dst")).unwrap().is_none());
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
}

#[test]
fn bitop_unresolved_commit_never_reclaims_published_version() {
  let f = probe_fixture();
  let (a, b) = seed_stream_sources(&f);
  let expected = combine(BitOp::Or, &[&a, &b]);
  f.client.reset();
  f.cluster
    .inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
  f.cluster
    .inject_check_txn_status_error(KvError::RegionError("probe unavailable"));
  let src_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li));
  assert!(matches!(res, Err(Error::Kv(KvError::RegionError(_)))));
  let got = block_on(f.store.mget(&[b"dst".to_vec()])).unwrap();
  assert_eq!(got, vec![Some(expected)]);
  let published_row_li = version_key_li(&f);
  assert!(!published_row_li.is_empty());
  assert_eq!(drain_all(&f.store).task_cnt, 0);
  assert_eq!(version_key_li(&f), published_row_li);
}

#[test]
fn bitop_cleanup_failure_keeps_original_error() {
  let f = probe_fixture();
  seed_sources(&f, 70);
  f.client.reset();
  f.client.state.borrow_mut().fail_flush_at = 1;
  f.cluster
    .inject_prewrite_error(KvError::RegionError("gc commit prewrite lost"));
  let src_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li));
  let (original, cleanup) = match res {
    Err(Error::Cleanup { original, cleanup }) => (original, cleanup),
    Err(other) => panic!("expected a cleanup error, got {other:?}"),
    Ok(_) => panic!("expected the failing store to error"),
  };
  assert!(matches!(*original, Error::Kv(KvError::Conflict)));
  assert!(matches!(*cleanup, Error::Kv(KvError::RegionError(_))));
}

#[test]
fn bitop_concurrent_dst_update_conflicts_and_reclaims() {
  let f = probe_fixture();
  let total_len = 4 * STRING_CHUNK_BYTES + 17;
  let value = pattern_bytes(&[(0, 2), (1, 2), (2, 2), (3, 3)], total_len);
  seed(&f, b"dst", &value);
  f.client.reset();
  f.client.race_set_at_flush(1, b"dst", b"concurrent");
  let res = block_on(f.store.bit_op(BitOp::Not, b"dst", &[b"dst".to_vec()]));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(
    block_on(f.store.get(b"dst")).unwrap(),
    Some(b"concurrent".to_vec())
  );
  let drained = drain_all(&f.store);
  assert!(
    drained.task_cnt >= 2,
    "old and unpublished versions were not reclaimed"
  );
  assert!(
    version_key_li(&f).is_empty(),
    "unpublished stream rows survived GC"
  );
}

#[test]
fn bitop_concurrent_expiry_delete_conflicts_and_reclaims() {
  let f = probe_fixture();
  let total_len = 4 * STRING_CHUNK_BYTES + 17;
  let value = pattern_bytes(&[(0, 2), (1, 2), (2, 2), (3, 3)], total_len);
  seed(&f, b"dst", &value);
  f.client.reset();
  f.client.race_del_at_flush(1, b"dst");
  let res = block_on(f.store.bit_op(BitOp::Not, b"dst", &[b"dst".to_vec()]));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert!(raw_meta(&f, b"dst").is_none());
  assert!(block_on(f.store.get(b"dst")).unwrap().is_none());
  let drained = drain_all(&f.store);
  assert!(drained.task_cnt >= 2);
  assert!(
    version_key_li(&f).is_empty(),
    "expired or unpublished stream rows survived GC"
  );
}

#[test]
fn bitop_publishes_sparse_chunks_atomically_for_cdc_projection() {
  let f = probe_fixture();
  let total_len = 19 * STRING_CHUNK_BYTES + 100;
  let a = pattern_bytes(&[(0, 1), (2, 2), (19, 3)], total_len);
  let b = pattern_bytes(&[(5, 4)], 6 * STRING_CHUNK_BYTES + 11);
  seed(&f, b"a", &a);
  seed(&f, b"b", &b);
  seed(&f, b"dst", b"stale");
  let old_version = meta(&f, b"dst").unwrap().version;
  let expected = combine(BitOp::Or, &[&a, &b]);
  let nonzero_li: Vec<u32> = expected
    .chunks(STRING_CHUNK_BYTES)
    .enumerate()
    .filter(|(_, chunk)| chunk.iter().any(|byte| *byte != 0))
    .map(|(idx, _)| idx as u32)
    .collect();
  assert_eq!(nonzero_li, vec![0, 2, 5, 19]);
  let checkpoint = f.cluster.tso_one();
  let mut cdc = CdcClient::subscribe(
    f.cluster.clone(),
    f.keyspace.codec().clone(),
    checkpoint,
    false,
    true,
  );
  let src_li = vec![b"a".to_vec(), b"b".to_vec()];
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap();
  assert_eq!(len as usize, expected.len());
  assert_eq!(
    block_on(f.store.get(b"dst")).unwrap(),
    Some(expected.clone())
  );
  let next = meta(&f, b"dst").unwrap();
  assert_ne!(next.version, old_version);
  let batch = block_on(cdc.poll()).unwrap();
  assert!(!batch.event_li.is_empty());
  let meta_event_li: Vec<_> = batch
    .event_li
    .iter()
    .filter(|event| parse_meta_key(&event.key).is_some_and(|parsed| parsed.key == b"dst"))
    .collect();
  assert_eq!(meta_event_li.len(), 1);
  let meta_event = meta_event_li[0];
  assert_eq!(meta_event.op, CdcOp::Update);
  let old_meta = decode_meta(meta_event.old_value.as_deref().unwrap()).unwrap();
  assert_eq!(old_meta.version, old_version);
  let new_meta = decode_meta(&meta_event.value).unwrap();
  assert_eq!(new_meta.version, next.version);
  assert_eq!(new_meta.exact_len as usize, expected.len());
  let mut row_li: Vec<(u32, Vec<u8>)> = Vec::new();
  for event in &batch.event_li {
    if let Some(parsed) = parse_version_key(&event.key) {
      assert_eq!(parsed.version, next.version, "orphan version row exposed");
      assert_eq!(parsed.sub_tag, SubTag::Data);
      assert_eq!(
        event.commit_ts, meta_event.commit_ts,
        "chunk row published outside the metadata commit"
      );
      assert_eq!(event.start_ts, meta_event.start_ts);
      let raw_idx: [u8; 4] = parsed.payload.try_into().unwrap();
      row_li.push((u32::from_be_bytes(raw_idx), event.value.clone()));
    }
  }
  let idx_li: Vec<u32> = row_li.iter().map(|(idx, _)| *idx).collect();
  assert_eq!(idx_li, nonzero_li, "chunk projection order differs");
  let mut projected = vec![0_u8; expected.len()];
  for (idx, value) in &row_li {
    let start = *idx as usize * STRING_CHUNK_BYTES;
    projected[start..start + value.len()].copy_from_slice(value);
  }
  assert_eq!(projected, expected, "CDC projected bitmap bytes differ");
}
