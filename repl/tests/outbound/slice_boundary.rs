//! Boundary, clearing and single-slice bound regressions of the outbound CDC
//! projector.

use anydb_base::{EngineKind, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{LogicalBatch, LogicalMutation};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::encode_i64;
use anydb_valkey_repl::{Error, OutboundPlane, ReplScope};
use anydb_valkey_store::{LIST_ENC_CHUNKED, ValkeyType};

use crate::support::{
  batch, body_meta, cmd, data_key, db, decode_command_li, delete, encoder, external_meta,
  json_blob_key, json_blob_meta, json_chunk_key, list_chunk, meta_key_of, meta_with_expire, org,
  phys, put,
};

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

fn put_at<'a>(key: &'a [u8], value: &'a [u8], commit_ts: u64) -> LogicalMutation<'a> {
  let mut mutation = put(key, value);
  mutation.commit_ts = Tso::new(commit_ts);
  mutation
}

fn chunked_string_change(version: u64, commit_ts: u64) -> Vec<CdcChange> {
  let mut change_li = vec![CdcChange::put(
    meta_key_of(b"blob"),
    external_meta(ValkeyType::String, version),
    Tso::new(1),
    Tso::new(commit_ts),
  )];
  for idx in 0..7_u32 {
    change_li.push(CdcChange::put(
      json_chunk_key(version, idx),
      format!("v{idx}").into_bytes(),
      Tso::new(1),
      Tso::new(commit_ts),
    ));
  }
  change_li
}

fn mutations_of(row_li: &[OwnedRow]) -> Vec<LogicalMutation<'_>> {
  row_li.iter().map(|(key, value)| put(key, value)).collect()
}

fn has_command(command_li: &[Vec<Vec<u8>>], expected: &[&[u8]]) -> bool {
  let target = cmd(expected);
  command_li.iter().any(|command| command == &target)
}

#[test]
fn middle_slice_replay_is_skipped_without_duplicate_projection() {
  let commit_ts = 40_u64;
  let change_li = chunked_string_change(7, commit_ts);
  let slice_li: Vec<&[CdcChange]> = change_li.chunks(2).collect();
  assert_eq!(slice_li.len(), 4);
  let (mut plane, scope) = new_plane();
  let (mut clean, clean_scope) = new_plane();
  for slice in &slice_li[..3] {
    plane.append_batch_prog(0, slice).expect("projected slice");
    clean.append_batch_prog(0, slice).expect("clean slice");
  }
  let offset = plane.identity(scope).expect("identity").0;
  plane
    .append_batch_prog(0, slice_li[1])
    .expect("middle slice replay");
  plane
    .append_batch_prog(0, slice_li[0])
    .expect("prefix slice replay");
  assert_eq!(plane.identity(scope).expect("identity").0, offset);
  plane
    .append_batch_prog(commit_ts, slice_li[3])
    .expect("final slice");
  clean
    .append_batch_prog(commit_ts, slice_li[3])
    .expect("clean final slice");
  assert_eq!(plane.slice_from(scope, 0), clean.slice_from(clean_scope, 0));
  let command_li = decode_command_li(&plane.slice_from(scope, 0).expect("backlog"));
  let setrange_cnt = command_li
    .iter()
    .filter(|command| command.first().is_some_and(|name| name == b"SETRANGE"))
    .count();
  assert_eq!(setrange_cnt, 7);
}

#[test]
fn overlapping_and_out_of_order_slices_are_rejected() {
  let commit_ts = 41_u64;
  let change_li = chunked_string_change(8, commit_ts);
  let slice_li: Vec<&[CdcChange]> = change_li.chunks(2).collect();
  let (mut plane, scope) = new_plane();
  plane
    .append_batch_prog(0, slice_li[0])
    .expect("first slice");
  let offset = plane.identity(scope).expect("identity").0;
  // Same first key with a different length.
  assert!(plane.append_batch_prog(0, &change_li[0..3]).is_err());
  assert_eq!(plane.identity(scope).expect("identity").0, offset);
  // Partial content overlap at the shared boundary key.
  assert!(plane.append_batch_prog(0, &change_li[1..3]).is_err());
  assert_eq!(plane.identity(scope).expect("identity").0, offset);

  plane
    .append_batch_prog(0, slice_li[1])
    .expect("second slice");
  let offset = plane.identity(scope).expect("identity").0;
  // Same boundaries and length but different mid-slice content must not be
  // mistaken for an exact replay.
  let mut tampered = slice_li[1].to_vec();
  tampered[1].value = Some(b"tampered".to_vec());
  assert!(plane.append_batch_prog(0, &tampered).is_err());
  assert_eq!(plane.identity(scope).expect("identity").0, offset);
  // Same first key as slice one with an extended boundary.
  assert!(plane.append_batch_prog(0, &change_li[2..5]).is_err());
  assert_eq!(plane.identity(scope).expect("identity").0, offset);

  plane
    .append_batch_prog(0, slice_li[2])
    .expect("third slice");
  let offset = plane.identity(scope).expect("identity").0;
  // A slice whose first key falls between the projected intervals.
  assert!(plane.append_batch_prog(0, &change_li[3..5]).is_err());
  assert_eq!(plane.identity(scope).expect("identity").0, offset);
}

#[test]
fn new_list_clearing_all_chunks_emits_del() {
  let mut encoder = encoder();
  let version = 31_u64;
  let key = meta_key_of(b"clear");
  let meta = external_meta(ValkeyType::List, version);
  let meta_row = [put(&key, &meta)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &meta_row))
      .expect("meta slice")
      .is_none()
  );
  let row = data_key(version, &encode_i64(0));
  let chunk = list_chunk(&[b"a", b"b"]);
  let push_row = [put(&row, &chunk)];
  let frame = encoder
    .encode_batch(&slice_batch(Tso::new(1), &push_row))
    .expect("push slice")
    .expect("push frame");
  assert!(has_command(
    &decode_command_li(&frame.bytes),
    &[b"RPUSH", b"clear", b"a", b"b"]
  ));
  let delete_row = [delete(&row)];
  let frame = encoder
    .encode_batch(&slice_batch(Tso::new(2), &delete_row))
    .expect("clear slice")
    .expect("clear frame");
  let command_li = decode_command_li(&frame.bytes);
  assert!(has_command(&command_li, &[b"DEL", b"clear"]));
  assert!(
    !command_li
      .iter()
      .any(|command| command.first().is_some_and(|name| name == b"RPUSH"))
  );
}

#[test]
fn multi_slice_new_list_prepend_uses_lpush_in_logical_order() {
  let mut encoder = encoder();
  let version = 32_u64;
  let key = meta_key_of(b"prepend");
  let meta = external_meta(ValkeyType::List, version);
  let meta_row = [put(&key, &meta)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &meta_row))
      .expect("meta slice")
      .is_none()
  );
  let row2 = data_key(version, &encode_i64(2));
  let chunk2 = list_chunk(&[b"e", b"f"]);
  let frame = encoder
    .encode_batch(&slice_batch(Tso::new(1), &[put(&row2, &chunk2)]))
    .expect("tail slice")
    .expect("tail frame");
  assert!(has_command(
    &decode_command_li(&frame.bytes),
    &[b"RPUSH", b"prepend", b"e", b"f"]
  ));
  let row0 = data_key(version, &encode_i64(0));
  let row1 = data_key(version, &encode_i64(1));
  let chunk0 = list_chunk(&[b"a", b"b"]);
  let chunk1 = list_chunk(&[b"c", b"d"]);
  let head_row = [put(&row0, &chunk0), put(&row1, &chunk1)];
  let frame = encoder
    .encode_batch(&slice_batch(Tso::new(1), &head_row))
    .expect("head slice")
    .expect("head frame");
  assert!(has_command(
    &decode_command_li(&frame.bytes),
    &[b"LPUSH", b"prepend", b"d", b"c", b"b", b"a"]
  ));
  let row3 = data_key(version, &encode_i64(3));
  let chunk3 = list_chunk(&[b"g", b"h"]);
  let frame = encoder
    .encode_batch(&slice_batch(Tso::new(2), &[put(&row3, &chunk3)]))
    .expect("final slice")
    .expect("final frame");
  assert!(has_command(
    &decode_command_li(&frame.bytes),
    &[b"RPUSH", b"prepend", b"g", b"h"]
  ));
}

#[test]
fn multi_slice_new_list_rejects_incomplete_chunked_content() {
  let mut encoder = encoder();
  let version = 33_u64;
  let key = meta_key_of(b"broken");
  let meta = body_meta(ValkeyType::List, version, LIST_ENC_CHUNKED, 4, vec![0]);
  let meta_row = [put(&key, &meta)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &meta_row))
      .expect("meta slice")
      .is_none()
  );
  let row0 = data_key(version, &encode_i64(0));
  let row1 = data_key(version, &encode_i64(1));
  let chunk0 = list_chunk(&[b"a", b"b"]);
  let chunk1 = list_chunk(&[b"c"]);
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &[put(&row0, &chunk0)]))
      .expect("first chunk")
      .is_some()
  );
  let result = encoder.encode_batch(&slice_batch(Tso::new(2), &[put(&row1, &chunk1)]));
  assert!(matches!(result, Err(Error::Protocol(_))));
}

#[test]
fn single_slice_json_rejects_chunk_and_document_limits() {
  let mut key_li: Vec<Vec<u8>> = Vec::new();
  let mut value_li: Vec<Vec<u8>> = Vec::new();
  let version = 44_u64;
  key_li.push(meta_key_of(b"too_many_chunks"));
  value_li.push(json_blob_meta(version, 1_025));
  for idx in 0..1_025_u32 {
    key_li.push(json_blob_key(version, idx));
    value_li.push(vec![b'x']);
  }
  let row_li: Vec<OwnedRow> = key_li.into_iter().zip(value_li).collect();
  let mutation_li = mutations_of(&row_li);
  let mut second_encoder = encoder();
  assert!(matches!(
    second_encoder.encode_batch(&batch(EngineKind::Valkey, &mutation_li)),
    Err(Error::Protocol(_))
  ));

  let mut key_li: Vec<Vec<u8>> = Vec::new();
  let mut value_li: Vec<Vec<u8>> = Vec::new();
  for idx in 0..257_u64 {
    let version = 1_000 + idx;
    key_li.push(meta_key_of(format!("doc{idx}").as_bytes()));
    value_li.push(json_blob_meta(version, 1));
    key_li.push(json_blob_key(version, 0));
    value_li.push(b"0".to_vec());
  }
  let row_li: Vec<OwnedRow> = key_li.into_iter().zip(value_li).collect();
  let mutation_li = mutations_of(&row_li);
  let mut first_encoder = encoder();
  assert!(matches!(
    first_encoder.encode_batch(&batch(EngineKind::Valkey, &mutation_li)),
    Err(Error::Protocol(_))
  ));
}

#[test]
fn orphan_subrow_count_bound_rejects_and_rolls_back() {
  let version = 77_u64;
  let mut row_li = Vec::with_capacity(1_025);
  for idx in 0..1_025_i64 {
    row_li.push((data_key(version, &encode_i64(idx)), vec![b'x']));
  }
  let mutation_li = mutations_of(&row_li);
  let mut encoder = encoder();
  let result = encoder.encode_batch(&slice_batch(Tso::new(1), &mutation_li));
  assert!(matches!(result, Err(Error::Protocol(_))));
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
}

#[test]
fn encode_batch_completion_uses_highest_commit_timestamp() {
  let key = meta_key_of(b"ttl");
  let meta = meta_with_expire(ValkeyType::String, 5, 1_234, 1, 3, vec![0]);
  let chunk_key = json_chunk_key(5, 0);
  let chunk_value = b"val";
  for (resolved, expect_persist) in [(4_u64, false), (5_u64, true), (6_u64, true)] {
    let mut encoder = encoder();
    let meta_row = put_at(&key, &meta, 5);
    let chunk_row = put_at(&chunk_key, chunk_value, 5);
    let mutation_li = [meta_row, chunk_row];
    let logical = slice_batch(Tso::new(resolved), &mutation_li);
    let frame = encoder
      .encode_batch(&logical)
      .expect("encode")
      .expect("frame");
    let command_li = decode_command_li(&frame.bytes);
    let persisted = command_li
      .iter()
      .any(|command| command.first().is_some_and(|name| name == b"PEXPIREAT"));
    assert_eq!(persisted, expect_persist, "resolved {resolved}");
  }

  let key_a = meta_key_of(b"multi_a");
  let key_b = meta_key_of(b"multi_b");
  let meta_a = body_meta(ValkeyType::String, 11, 0, 1, b"a".to_vec());
  let meta_b = body_meta(ValkeyType::String, 12, 0, 1, b"b".to_vec());
  let first = put_at(&key_a, &meta_a, 5);
  let second = put_at(&key_b, &meta_b, 8);
  let partial = [first, second];
  let mut partial_encoder = encoder();
  assert!(matches!(
    partial_encoder.encode_batch(&slice_batch(Tso::new(6), &partial)),
    Err(Error::Protocol(_))
  ));
  let reversed = [second, first];
  let mut reversed_encoder = encoder();
  assert!(matches!(
    reversed_encoder.encode_batch(&slice_batch(Tso::new(6), &reversed)),
    Err(Error::Protocol(_))
  ));
  let mut incomplete_encoder = encoder();
  assert!(
    incomplete_encoder
      .encode_batch(&slice_batch(Tso::new(4), &partial))
      .is_ok()
  );
  let mut complete_encoder = encoder();
  let frame = complete_encoder
    .encode_batch(&slice_batch(Tso::new(8), &partial))
    .expect("complete multi-transaction batch")
    .expect("frame");
  let command_li = decode_command_li(&frame.bytes);
  let set_cnt = command_li
    .iter()
    .filter(|command| command.first().is_some_and(|name| name == b"SET"))
    .count();
  assert_eq!(set_cnt, 2);
}
