//! Source position mapping of large unique-key `BITOP` sets.

use anydb_valkey_store::{BitOp, ValkeyMeta, ValkeyType, encode_meta, meta_key};

use super::{
  fixture::{block_on, org, phys},
  probe_support::probe_fixture,
};

#[test]
fn bitop_key_position_map_keeps_duplicate_and_missing() {
  const KEY_CNT: usize = 512;
  const VALUE_LEN: usize = 8;
  let f = probe_fixture();
  let mut write_li = Vec::with_capacity(KEY_CNT);
  let mut value_li = Vec::with_capacity(KEY_CNT);
  let mut key_li = Vec::with_capacity(KEY_CNT);
  for idx in 0..KEY_CNT {
    let key = format!("map{idx:04}").into_bytes();
    let value: Vec<u8> = (0..VALUE_LEN)
      .map(|byte_idx| ((idx * 37 + byte_idx * 19 + 0x51) & 0xFF) as u8)
      .collect();
    let version = u64::try_from(idx.saturating_add(1)).unwrap();
    let mut meta = ValkeyMeta::new(ValkeyType::String, version);
    meta.exact_len = i64::try_from(VALUE_LEN).unwrap();
    meta.ext_header = value.clone();
    let physical = f.keyspace.pack(&meta_key(org(), phys(), &key));
    write_li.push((physical, Some(encode_meta(&meta).unwrap())));
    value_li.push(value);
    key_li.push(key);
  }
  let start_ts = f.cluster.tso_one();
  let commit_ts = f.cluster.tso_one();
  f.cluster.commit_write(write_li, start_ts, commit_ts, 0);
  let mut src_li = Vec::new();
  let mut expected = vec![0_u8; VALUE_LEN];
  for (idx, key) in key_li.iter().enumerate() {
    src_li.push(key.clone());
    for (dst, val) in expected.iter_mut().zip(&value_li[idx]) {
      *dst ^= *val;
    }
    if idx % 5 == 0 {
      src_li.push(key.clone());
      for (dst, val) in expected.iter_mut().zip(&value_li[idx]) {
        *dst ^= *val;
      }
    }
    if idx % 7 == 0 {
      src_li.push(format!("absent{idx:04}").into_bytes());
    }
    if idx % 13 == 0 {
      src_li.push(b"dst".to_vec());
    }
  }
  let len = block_on(f.store.bit_op(BitOp::Xor, b"dst", &src_li)).unwrap();
  assert_eq!(len as usize, VALUE_LEN);
  assert_eq!(
    block_on(f.store.get(b"dst")).unwrap(),
    Some(expected),
    "source position mapping lost a unique key or duplicate source"
  );
}
