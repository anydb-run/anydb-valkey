//! Cross-slice and same-slice key deadline ordering regressions.

use anydb_base::{EngineKind, Tso};
use anydb_engine_spi::{LogicalBatch, LogicalMutation};
use anydb_valkey_queue::encode_i64;
use anydb_valkey_repl::ValkeyCdcEncoder;
use anydb_valkey_store::ValkeyType;

use crate::support::{
  cmd, data_key, decode_command_li, encoder, external_meta, meta_key_of, meta_with_expire, put,
  put_with_old,
};

const COMMIT_TS: u64 = 40;
const OLD_TTL: u64 = 5_000;
const NEW_TTL: u64 = 9_000;

fn slice_batch<'a>(resolved_ts: Tso, mutation_li: &'a [LogicalMutation<'a>]) -> LogicalBatch<'a> {
  LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts,
    mutation_li,
  }
}

fn put_at<'a>(key: &'a [u8], value: &'a [u8]) -> LogicalMutation<'a> {
  let mut mutation = put(key, value);
  mutation.commit_ts = Tso::new(COMMIT_TS);
  mutation
}

fn put_old_at<'a>(key: &'a [u8], value: &'a [u8], old_value: &'a [u8]) -> LogicalMutation<'a> {
  let mut mutation = put_with_old(key, value, old_value);
  mutation.commit_ts = Tso::new(COMMIT_TS);
  mutation
}

fn old_container_meta(version: u64) -> Vec<u8> {
  meta_with_expire(ValkeyType::String, version, OLD_TTL, 1, 0, vec![0])
}

fn inline_meta(version: u64, expire_at_ms: u64, value: &[u8]) -> Vec<u8> {
  meta_with_expire(
    ValkeyType::String,
    version,
    expire_at_ms,
    0,
    i64::try_from(value.len()).expect("value len"),
    value.to_vec(),
  )
}

fn encode_slice(
  encoder: &mut ValkeyCdcEncoder,
  resolved_ts: u64,
  mutation_li: &[LogicalMutation<'_>],
) -> Vec<Vec<Vec<u8>>> {
  let batch = slice_batch(Tso::new(resolved_ts), mutation_li);
  match encoder.encode_batch(&batch).expect("slice encode") {
    Some(frame) => decode_command_li(&frame.bytes),
    None => Vec::new(),
  }
}

fn assert_deadline_order(command_li: &[Vec<Vec<u8>>], key: &[u8], expire_at_ms: u64) {
  let old_cmd = cmd(&[b"PEXPIREAT", key, b"5000"]);
  let body_cmd = cmd(&[b"SET", key, b"new"]);
  let expire_text = expire_at_ms.to_string();
  let new_cmd = if expire_at_ms > 0 {
    cmd(&[b"PEXPIREAT", key, expire_text.as_bytes()])
  } else {
    cmd(&[b"PERSIST", key])
  };
  let old_idx = command_li
    .iter()
    .position(|command| command == &old_cmd)
    .expect("older deferred deadline");
  let body_idx = command_li
    .iter()
    .position(|command| command == &body_cmd)
    .expect("new inline body");
  let new_idx = command_li
    .iter()
    .position(|command| command == &new_cmd)
    .expect("new deadline");
  assert!(
    old_idx < body_idx,
    "older deadline must precede the new inline body"
  );
  assert!(
    old_idx < new_idx && new_idx == command_li.len() - 1,
    "new deadline must be the last projected command"
  );
}

fn assert_cross_slice_deadline(expire_at_ms: u64) {
  let key = b"ttlkey";
  let meta_key = meta_key_of(key);
  let old_meta = old_container_meta(10);
  let new_meta = inline_meta(11, expire_at_ms, b"new");
  let old_row = [put_at(&meta_key, &old_meta)];
  let new_row = [put_old_at(&meta_key, &new_meta, &old_meta)];
  let mut encoder = encoder();
  let mut command_li = Vec::new();
  command_li.extend(encode_slice(&mut encoder, 0, &old_row));
  assert!(encoder.tracked_txn_byte_cnt() > key.len());
  command_li.extend(encode_slice(&mut encoder, 0, &new_row));
  command_li.extend(encode_slice(&mut encoder, COMMIT_TS, &[]));
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
  assert_deadline_order(&command_li, key, expire_at_ms);
}

fn assert_same_slice_deadline(expire_at_ms: u64) {
  let key = b"ttlkey";
  let meta_key = meta_key_of(key);
  let old_meta = old_container_meta(10);
  let new_meta = inline_meta(11, expire_at_ms, b"new");
  let mutation_li = [
    put_at(&meta_key, &old_meta),
    put_old_at(&meta_key, &new_meta, &old_meta),
  ];
  let mut encoder = encoder();
  let mut command_li = Vec::new();
  command_li.extend(encode_slice(&mut encoder, 0, &mutation_li));
  command_li.extend(encode_slice(&mut encoder, COMMIT_TS, &[]));
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
  assert_deadline_order(&command_li, key, expire_at_ms);
}

#[test]
fn cross_slice_new_ttl_overrides_deferred_deadline() {
  assert_cross_slice_deadline(NEW_TTL);
}

#[test]
fn cross_slice_persist_overrides_deferred_deadline() {
  assert_cross_slice_deadline(0);
}

#[test]
fn same_slice_new_ttl_overrides_deferred_deadline() {
  assert_same_slice_deadline(NEW_TTL);
}

#[test]
fn same_slice_persist_overrides_deferred_deadline() {
  assert_same_slice_deadline(0);
}

#[test]
fn cross_slice_persist_after_flushed_ttl_without_old_value() {
  let key = b"ttlkey";
  let meta_key = meta_key_of(key);
  let first_meta = inline_meta(11, OLD_TTL, b"new");
  let clear_meta = external_meta(ValkeyType::String, 11);
  let first_row = [put_at(&meta_key, &first_meta)];
  let clear_row = [put_at(&meta_key, &clear_meta)];
  let mut encoder = encoder();
  let mut command_li = Vec::new();
  command_li.extend(encode_slice(&mut encoder, 0, &first_row));
  assert!(encoder.tracked_txn_byte_cnt() > key.len());
  assert!(encode_slice(&mut encoder, 0, &clear_row).is_empty());
  command_li.extend(encode_slice(&mut encoder, COMMIT_TS, &[]));
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
  let persist_cmd = cmd(&[b"PERSIST", key]);
  assert!(
    command_li.iter().any(|command| command == &persist_cmd),
    "clearing a flushed deadline without old value must emit PERSIST"
  );
}

#[test]
fn failed_slice_rolls_back_resolved_deadline() {
  let key = b"ttlkey";
  let meta_key = meta_key_of(key);
  let old_meta = old_container_meta(10);
  let new_meta = inline_meta(11, NEW_TTL, b"new");
  let old_row = [put_at(&meta_key, &old_meta)];
  let new_row = [put_old_at(&meta_key, &new_meta, &old_meta)];
  let mut encoder = encoder();
  let mut command_li = Vec::new();
  command_li.extend(encode_slice(&mut encoder, 0, &old_row));
  let tracked = encoder.tracked_txn_byte_cnt();
  let orphan_key = data_key(99, &encode_i64(0));
  let bad_row = [
    put_old_at(&meta_key, &new_meta, &old_meta),
    put_at(&orphan_key, b"x"),
  ];
  let batch = slice_batch(Tso::new(COMMIT_TS), &bad_row);
  assert!(encoder.encode_batch(&batch).is_err());
  assert_eq!(encoder.tracked_txn_byte_cnt(), tracked);
  command_li.extend(encode_slice(&mut encoder, COMMIT_TS, &new_row));
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
  assert_deadline_order(&command_li, key, NEW_TTL);
}
