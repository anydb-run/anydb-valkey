//! Round-four review regressions: ZSet index separation, rewrite marker
//! integrity and missing baseline rejection.

use anydb_base::EngineKind;
use anydb_valkey_queue::encode_i64;
use anydb_valkey_repl::Error;
use anydb_valkey_store::{
  LIST_ENC_AUTOID, LIST_ENC_CHUNKED, ValkeyType, zset_data_key, zset_index_key, zset_score_decode,
  zset_sortable_encode,
};

use super::support::{
  batch, body_meta, cmd, data_key, decode_command_li, delete, encoder, list_chunk, list_dir_key,
  list_dir_payload_key, list_marker_key, marker_value, meta_key_of, org, phys, put, put_with_old,
};

fn ordered_row(version: u64, seq: i64) -> Vec<u8> {
  data_key(version, &encode_i64(seq))
}

#[test]
fn zset_negative_score_index_is_not_a_list_directory() {
  let mut encoder = encoder();
  let key = meta_key_of(b"zs");
  let score = -1e-62_f64;
  let sortable = zset_sortable_encode(score);
  assert_eq!(
    sortable.to_be_bytes()[0],
    0x4C,
    "fixture score must exercise an 0x4C index payload"
  );
  let version = 77_u64;
  let member = b"member";
  let meta = body_meta(ValkeyType::ZSet, version, 1, 1, vec![0]);
  let data = zset_data_key(org(), phys(), version, member);
  let index = zset_index_key(org(), phys(), version, sortable, member);
  let score_raw = score.to_le_bytes().to_vec();
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&key, &meta),
        put(&data, &score_raw),
        put(&index, &score_raw),
      ],
    ))
    .unwrap()
    .unwrap();
  let command_li = decode_command_li(&frame.bytes);
  assert_eq!(command_li[0], cmd(&[b"SELECT", b"2"]));
  assert_eq!(command_li[1][0], b"ZADD");
  assert_eq!(command_li[1][1], b"zs");
  assert_eq!(command_li[1][3], member);
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[delete(&index), delete(&data)]))
    .unwrap()
    .unwrap();
  let command_li = decode_command_li(&frame.bytes);
  assert_eq!(
    command_li,
    vec![cmd(&[b"ZREM", b"zs", member])],
    "a ZSet index delete must not be swallowed as a list directory row"
  );
}

fn live_list_setup(
  encoder: &mut anydb_valkey_repl::ValkeyCdcEncoder,
  key_name: &[u8],
) -> (Vec<u8>, Vec<u8>) {
  let key = meta_key_of(key_name);
  let meta_raw = body_meta(ValkeyType::List, 80, LIST_ENC_CHUNKED, 2, vec![0, 4, 2, 0]);
  let dir = list_dir_key(80);
  let row = ordered_row(80, 0);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&key, &meta_raw),
        put(&dir, b"\0\0\0\x02"),
        put(&row, &list_chunk(&[b"a", b"b"])),
      ],
    ))
    .unwrap()
    .unwrap();
  (key, meta_raw)
}

#[test]
fn unpublished_rewrite_requires_its_marker() {
  let mut encoder = encoder();
  let dir = list_dir_key(33);
  assert!(matches!(
    encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&dir, b"x")])),
    Err(Error::Protocol(_))
  ));
  let row = ordered_row(33, 0);
  assert!(matches!(
    encoder.encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&row, &list_chunk(&[b"x"]))]
    )),
    Err(Error::Protocol(_))
  ));
}

#[test]
fn incomplete_pending_rewrite_publish_is_rejected_for_both_encoding() {
  let mut encoder = encoder();
  let (key, meta_raw) = live_list_setup(&mut encoder, b"inc");
  let marker = list_marker_key(91, b"inc");
  let dir = list_dir_payload_key(91, &encode_i64(0));
  let chunked_meta = body_meta(ValkeyType::List, 91, LIST_ENC_CHUNKED, 2, vec![0, 4, 2, 0]);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&marker, &marker_value(3, 1, 1)),
        put(&dir, b"\0\0\0\x01"),
        put(&ordered_row(91, 0), &list_chunk(&[b"x", b"y"])),
      ],
    ))
    .unwrap();
  assert!(
    matches!(
      encoder.encode_batch(&batch(
        EngineKind::Valkey,
        &[put_with_old(&key, &chunked_meta, &meta_raw)],
      )),
      Err(Error::Protocol(_))
    ),
    "CHUNKED pending publish must reject a short expected item total"
  );

  let mut auto_encoder = super::support::encoder();
  let (auto_key, auto_meta_raw) = live_list_setup(&mut auto_encoder, b"ainc");
  let marker = list_marker_key(92, b"ainc");
  let dir = list_dir_payload_key(92, &encode_i64(0));
  let auto_meta = body_meta(ValkeyType::List, 92, LIST_ENC_AUTOID, -1, vec![0]);
  auto_encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&marker, &marker_value(2, 2, 2)),
        put(&dir, b"\0\0\0\x01"),
        put(&ordered_row(92, 0), &list_chunk(&[b"z"])),
      ],
    ))
    .unwrap();
  assert!(
    matches!(
      auto_encoder.encode_batch(&batch(
        EngineKind::Valkey,
        &[put_with_old(&auto_key, &auto_meta, &auto_meta_raw)],
      )),
      Err(Error::Protocol(_))
    ),
    "AUTOID pending publish must reject missing chunks and directory rows"
  );
}

#[test]
fn complete_pending_rewrite_publish_validates_and_clears_pending_state() {
  let mut encoder = encoder();
  let (key, meta_raw) = live_list_setup(&mut encoder, b"ok");
  let marker = list_marker_key(93, b"ok");
  let dir = list_dir_payload_key(93, &encode_i64(0));
  let row = ordered_row(93, 0);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&marker, &marker_value(2, 1, 1)),
        put(&dir, b"\0\0\0\x02"),
        put(&row, &list_chunk(&[b"n1", b"n2"])),
      ],
    ))
    .unwrap();
  assert!(encoder.tracked_list_byte_cnt() > 0);
  let meta = body_meta(ValkeyType::List, 93, LIST_ENC_CHUNKED, 2, vec![0, 4, 2, 0]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&key, &meta, &meta_raw), delete(&marker)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"DEL", b"ok"]), cmd(&[b"RPUSH", b"ok", b"n1", b"n2"]),]
  );
  assert_eq!(encoder.tracked_list_byte_cnt(), 4);
}

#[test]
fn marker_delete_retires_pending_list_projection() {
  let mut encoder = encoder();
  let marker = list_marker_key(94, b"gone");
  let dir = list_dir_payload_key(94, &encode_i64(0));
  let row = ordered_row(94, 0);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&marker, &marker_value(2, 1, 1)),
        put(&dir, b"\0\0\0\x02"),
        put(&row, &list_chunk(&[b"g1", b"g2"])),
      ],
    ))
    .unwrap();
  assert!(frame.is_none());
  assert!(encoder.tracked_list_byte_cnt() > 0);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[delete(&marker), delete(&dir), delete(&row)],
    ))
    .unwrap();
  assert!(frame.is_none());
  assert_eq!(
    encoder.tracked_list_byte_cnt(),
    0,
    "marker tombstone must drop pending chunk content"
  );
  let late = ordered_row(94, 9);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&late, &list_chunk(&[b"late"]))],
    ))
    .unwrap();
  assert!(frame.is_none());
}

#[test]
fn cold_encoder_publish_without_chunk_is_rejected_not_silently_deleted() {
  let mut encoder = encoder();
  let key = meta_key_of(b"lost");
  let meta = body_meta(ValkeyType::List, 95, LIST_ENC_AUTOID, -1, vec![0]);
  assert!(matches!(
    encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &meta)])),
    Err(Error::Protocol(_))
  ));
  let raw = vec![0_u8; 8];
  assert_eq!(zset_score_decode(&raw).unwrap(), 0.0);
}
