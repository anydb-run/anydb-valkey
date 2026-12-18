//! Inline value projections: int64 strings, JSON, HyperLogLog and bitmaps.

use anydb_base::EngineKind;
use anydb_valkey_repl::Error;
use anydb_valkey_store::{
  Error as AnydbValkeyStoreError, HLL_DENSE_BYTES, HLL_ENC_DENSE, HLL_ENC_SPARSE, JSON_ENC_INLINE,
  STRING_ENC_INT64, ValkeyType,
};

use crate::support::{
  batch, body_meta, cmd, decode_command_li, dense_hll, encoder, expected_hll_wire, external_meta,
  inline_zset_meta, json_payload, meta_key_of, put, put_with_old, sparse_hll, string_meta,
  zset_key,
};

#[test]
fn projects_infinite_and_negative_zero_scores() {
  let mut encoder = encoder();
  let key = meta_key_of(b"zset");
  let value = inline_zset_meta(
    12,
    &[
      (b"pos", f64::INFINITY),
      (b"neg", f64::NEG_INFINITY),
      (b"zero", -0.0),
    ],
  );
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"zset"]),
      cmd(&[
        b"ZADD", b"zset", b"inf", b"pos", b"-inf", b"neg", b"0", b"zero"
      ]),
    ]
  );
}

#[test]
fn projects_external_infinite_scores() {
  let mut encoder = encoder();
  let key = meta_key_of(b"zset");
  let value = external_meta(ValkeyType::ZSet, 8);
  let member = zset_key(8, b"m");
  let score = f64::NEG_INFINITY.to_le_bytes();
  let mutation_li = [put(&key, &value), put(&member, &score)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"ZADD", b"zset", b"-inf", b"m"]),
    ]
  );
}

#[test]
fn rejects_nan_scores() {
  let mut encoder = encoder();
  let key = meta_key_of(b"zset");
  let value = inline_zset_meta(12, &[(b"m", f64::NAN)]);
  let result = encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &value)]));
  assert!(matches!(
    result,
    Err(Error::Store(AnydbValkeyStoreError::CorruptZSet))
  ));
}

#[test]
fn projects_int64_json_hll_and_bitmap_bodies() {
  let mut encoder = encoder();
  let int_key = meta_key_of(b"counter");
  let int_value = body_meta(
    ValkeyType::String,
    3,
    STRING_ENC_INT64,
    0,
    (-42_i64).to_be_bytes().to_vec(),
  );
  let json_key = meta_key_of(b"doc");
  let json_value = body_meta(
    ValkeyType::Json,
    4,
    JSON_ENC_INLINE,
    8,
    json_payload("{\"a\":1}"),
  );
  let dense = dense_hll(&[(0, 5)]);
  let hll_key = meta_key_of(b"hll");
  let hll_value = body_meta(ValkeyType::Hll, 5, HLL_ENC_DENSE, 0, dense.clone());
  let bitmap_key = meta_key_of(b"bitmap");
  let bitmap_value = string_meta(6, &[0x00, 0xFF, 0x80], 0);
  let mutation_li = [
    put(&int_key, &int_value),
    put(&json_key, &json_value),
    put(&hll_key, &hll_value),
    put(&bitmap_key, &bitmap_value),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"counter"]),
      cmd(&[b"SET", b"counter", b"-42"]),
      cmd(&[b"DEL", b"doc"]),
      cmd(&[b"JSON.SET", b"doc", b"$", b"{\"a\":1}"]),
      cmd(&[b"DEL", b"hll"]),
      cmd(&[b"SET", b"hll", &expected_hll_wire(&dense)]),
      cmd(&[b"DEL", b"bitmap"]),
      cmd(&[b"SET", b"bitmap", &[0x00, 0xFF, 0x80]]),
    ]
  );
}

#[test]
fn dense_hll_projects_the_valkey_wire_form() {
  let mut encoder = encoder();
  let key = meta_key_of(b"hll");
  let dense = dense_hll(&[(0, 5), (1, 3), (HLL_DENSE_BYTES as u16, 1)]);
  let value = body_meta(ValkeyType::Hll, 5, HLL_ENC_DENSE, 0, dense.clone());
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[put(&key, &value)]))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"hll"]),
      cmd(&[b"SET", b"hll", &expected_hll_wire(&dense)]),
    ]
  );
}

#[test]
fn sparse_hll_expands_to_the_dense_wire_form() {
  let mut encoder = encoder();
  let key = meta_key_of(b"hll");
  let register = [(0, 5), (1, 3), (16_383, 63)];
  let sparse = sparse_hll(&register);
  let value = body_meta(ValkeyType::Hll, 6, HLL_ENC_SPARSE, 0, sparse);
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[put(&key, &value)]))
    .unwrap()
    .unwrap();
  let dense = dense_hll(&register);
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"hll"]),
      cmd(&[b"SET", b"hll", &expected_hll_wire(&dense)]),
    ]
  );
}

#[test]
fn malformed_hll_payloads_are_rejected() {
  let mut encoder = encoder();
  let key = meta_key_of(b"hll");
  for value in [
    body_meta(ValkeyType::Hll, 7, HLL_ENC_DENSE, 0, vec![0; 4]),
    body_meta(ValkeyType::Hll, 7, 9, 0, vec![0; 16]),
    body_meta(ValkeyType::Hll, 7, HLL_ENC_SPARSE, 0, b"short".to_vec()),
  ] {
    assert!(matches!(
      encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &value)])),
      Err(Error::Corrupt)
    ));
  }
}

#[test]
fn unknown_inline_encodings_are_corrupt() {
  let key = meta_key_of(b"value");
  for (kind, old) in [
    (ValkeyType::String, string_meta(9, b"old", 0)),
    (ValkeyType::Json, string_meta(9, b"old", 0)),
  ] {
    let value = body_meta(kind, 7, 9, 0, b"opaque".to_vec());
    let mut rebuilt = encoder();
    assert!(matches!(
      rebuilt.encode_batch(&batch(
        EngineKind::Valkey,
        &[put_with_old(&key, &value, &old)]
      )),
      Err(Error::Corrupt)
    ));
    let mut fresh = encoder();
    assert!(matches!(
      fresh.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &value)])),
      Err(Error::Corrupt)
    ));
  }
}
