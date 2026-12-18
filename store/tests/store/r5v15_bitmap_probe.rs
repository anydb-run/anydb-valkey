//! Probe byte budget of inline bitmap metadata rows.
//!
//! A single-chunk `BITOP` and `BITFIELD` result stays inline even when the
//! configured string inline bound is lower, so the metadata probe budget must
//! cover one full 64 KiB payload per row and the physical keyspace prefix.

use anydb_valkey_store::{BitOp, STRING_CHUNK_BYTES, SetCfg, decode_meta};

use super::{
  fixture::block_on,
  probe_support::{
    PROBE_BYTE_LIMIT, ProbeFixture, probe_fixture, probe_fixture_with_inline_max_byte, raw_meta,
  },
};

/// User key length chosen so the physical keyspace prefix plus the worst-case
/// metadata frame admits fourteen 64 KiB inline rows per probe instead of
/// fifteen.
const LONG_KEY_LEN: usize = 4_300;
/// Maximum chunk rows carried by one bounded probe window.
const PROBE_ROW_MAX: usize = PROBE_BYTE_LIMIT / STRING_CHUNK_BYTES;

/// Deterministic incompressible bytes so the metadata frame keeps full width.
fn noise(seed: u64, len: usize) -> Vec<u8> {
  let mut out = Vec::with_capacity(len);
  let mut state = seed.wrapping_mul(0x9E37_79B9).wrapping_add(1);
  for _ in 0..len {
    state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
    out.push((state >> 24) as u8);
  }
  out
}

/// Asserts one stored key is an inline metadata row of `len` bytes.
fn assert_inline(f: &ProbeFixture, key: &[u8], len: usize) {
  let raw = raw_meta(f, key).expect("metadata row");
  let meta = decode_meta(&raw).expect("decode metadata");
  assert_eq!(meta.exact_len as usize, len);
  assert_eq!(meta.ext_header.len(), len);
}

/// Builds a unique user key of `LONG_KEY_LEN` bytes.
fn long_key(idx: usize) -> Vec<u8> {
  let mut key = format!("inline{idx:02}").into_bytes();
  key.resize(LONG_KEY_LEN, b'k');
  key
}

/// Applies one OR source to the expected output bytes.
fn or_into(out: &mut [u8], src: &[u8]) {
  for (dst, val) in out.iter_mut().zip(src) {
    *dst |= *val;
  }
}

#[test]
fn bitop_inline_meta_budget_covers_64k_rows_and_physical_key_prefix() {
  let f = probe_fixture_with_inline_max_byte(1_024);
  let seed_value = noise(7, STRING_CHUNK_BYTES);
  block_on(f.store.set(b"seed", &seed_value, SetCfg::default())).unwrap();
  let mut src_li = Vec::with_capacity(16);
  for idx in 0..16_usize {
    let key = long_key(idx);
    let len = block_on(f.store.bit_op(BitOp::Not, &key, &[b"seed".to_vec()])).unwrap();
    assert_eq!(len as usize, STRING_CHUNK_BYTES);
    assert_inline(&f, &key, STRING_CHUNK_BYTES);
    src_li.push(key);
  }
  assert_eq!(f.store.inline_max_byte(), 1_024);
  let dst = src_li.first().expect("inline source").clone();
  f.client.reset();
  let len = block_on(f.store.bit_op(BitOp::Or, &dst, &src_li)).unwrap();
  assert_eq!(len as usize, STRING_CHUNK_BYTES);
  let state = f.client.state.borrow();
  assert!(
    state.get_req_cnt >= 2,
    "sixteen 64 KiB inline rows fit one probe request: {}",
    state.get_req_cnt
  );
  assert_eq!(
    state.max_get_row_cnt, 14,
    "the metadata probe budget did not split at fourteen 64 KiB rows"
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
  drop(state);
  let expected: Vec<u8> = seed_value.iter().map(|byte| !byte).collect();
  assert_eq!(block_on(f.store.get(&dst)).unwrap(), Some(expected));
}

#[test]
fn bitop_mixed_meta_width_keeps_each_probe_under_one_mib() {
  let f = probe_fixture();
  let mut src_li = Vec::with_capacity(48);
  let mut expected = vec![0_u8; STRING_CHUNK_BYTES + 8];
  for idx in 0..8_usize {
    let key = format!("small{idx:02}").into_bytes();
    let value = noise(u64::try_from(idx).unwrap().saturating_add(11), 16);
    block_on(f.store.set(&key, &value, SetCfg::default())).unwrap();
    or_into(&mut expected, &value);
    src_li.push(key);
  }
  for idx in 0..8_usize {
    let key = format!("chunk{idx:02}").into_bytes();
    let value = noise(
      u64::try_from(idx).unwrap().saturating_add(31),
      STRING_CHUNK_BYTES + 8,
    );
    block_on(f.store.set(&key, &value, SetCfg::default())).unwrap();
    or_into(&mut expected, &value);
    src_li.push(key);
  }
  for idx in 0..32_usize {
    let key = format!("large{idx:02}").into_bytes();
    let value = noise(
      u64::try_from(idx).unwrap().saturating_add(67),
      STRING_CHUNK_BYTES,
    );
    block_on(f.store.set(&key, &value, SetCfg::default())).unwrap();
    or_into(&mut expected, &value);
    src_li.push(key);
  }
  f.client.reset();
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap();
  assert_eq!(len as usize, STRING_CHUNK_BYTES + 8);
  let state = f.client.state.borrow();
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
  drop(state);
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(expected));
}

#[test]
fn bitop_flush_boundary_keeps_staged_mutations_bounded() {
  let f = probe_fixture();
  let total_len = 16 * STRING_CHUNK_BYTES + 7;
  let mut src_li = Vec::with_capacity(2);
  for (idx, key) in [b"a".as_slice(), b"b".as_slice()].into_iter().enumerate() {
    let value = noise(u64::try_from(idx).unwrap().saturating_add(101), total_len);
    block_on(f.store.set(key, &value, SetCfg::default())).unwrap();
    src_li.push(key.to_vec());
  }
  f.client.reset();
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap();
  assert_eq!(len as usize, total_len);
  let state = f.client.state.borrow();
  assert!(state.flush_req_cnt >= 1, "target was not flushed");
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
  drop(state);
  assert!(block_on(f.store.get(b"dst")).unwrap().is_some());
}
