//! Chunked JSON, chunked strings and external list chunks.

use anydb_base::{EngineKind, JsonbDoc};
use anydb_valkey_queue::encode_i64;
use anydb_valkey_repl::Error;
use anydb_valkey_store::{
  JSON_ENC_CHUNKED, JsonLayout, LIST_ENC_AUTOID, STRING_CHUNK_BYTES, ValkeyType,
};

use crate::support::{
  batch, body_meta, cmd, data_key, decode_command_li, delete, encoder, external_meta,
  json_blob_key, json_blob_meta, json_chunk_key, json_member_key, json_object_meta, json_payload,
  list_chunk, list_dir_key, list_marker_key, marker_value, meta_key_of, meta_with_expire, put,
  put_with_old,
};

#[test]
fn project_chunked_json_from_ordered_blob_rows() {
  let mut encoder = encoder();
  let key = meta_key_of(b"doc");
  let text = format!("[\"{}\",123]", "x".repeat(STRING_CHUNK_BYTES + 128));
  let doc = JsonbDoc::from_json_str(&text).unwrap();
  let raw = doc.as_bytes();
  let value = json_blob_meta(77, i64::try_from(raw.len()).unwrap());
  let second = json_blob_key(77, 1);
  let first = json_blob_key(77, 0);
  let split = STRING_CHUNK_BYTES;
  let mutation_li = [
    put(&key, &value),
    put(&second, &raw[split..]),
    put(&first, &raw[..split]),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"doc"]),
      cmd(&[b"JSON.SET", b"doc", b"$", doc.to_json_string().as_bytes()]),
    ]
  );
}

#[test]
fn project_object_json_from_member_rows() {
  let mut encoder = encoder();
  let key = meta_key_of(b"doc");
  let doc = JsonbDoc::from_json_str(r#"{"a":1,"b":"中"}"#).unwrap();
  let raw = doc.as_bytes();
  let value = json_object_meta(78, i64::try_from(raw.len()).unwrap(), 2);
  let member_b = json_member_key(78, "b");
  let member_a = json_member_key(78, "a");
  let val_b = json_payload("\"中\"");
  let val_a = json_payload("1");
  let mutation_li = [
    put(&key, &value),
    put(&member_b, &val_b),
    put(&member_a, &val_a),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"doc"]),
      cmd(&[b"JSON.SET", b"doc", b"$", doc.to_json_string().as_bytes()]),
    ]
  );
}

#[test]
fn incomplete_chunked_json_is_rejected() {
  let key = meta_key_of(b"doc");
  let raw = json_payload("{\"a\":1}");
  let missing = json_object_meta(78, i64::try_from(raw.len()).unwrap(), 1);
  let mut projector = encoder();
  assert!(matches!(
    projector.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &missing)])),
    Err(Error::Corrupt)
  ));

  let short = json_object_meta(79, i64::try_from(raw.len() + 1).unwrap(), 1);
  let member = json_member_key(79, "a");
  let member_value = json_payload("1");
  let mut projector = encoder();
  assert!(matches!(
    projector.encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &short), put(&member, &member_value)]
    )),
    Err(Error::Corrupt)
  ));

  let gap = json_blob_meta(80, i64::try_from(raw.len()).unwrap());
  let second = json_blob_key(80, 1);
  let mut projector = encoder();
  assert!(matches!(
    projector.encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &gap), put(&second, &raw)]
    )),
    Err(Error::Corrupt)
  ));
}

#[test]
fn chunked_json_metadata_update_only_emits_the_deadline() {
  let mut encoder = encoder();
  let key = meta_key_of(b"doc");
  let raw = json_payload("{\"a\":1}");
  let value = json_object_meta(81, i64::try_from(raw.len()).unwrap(), 1);
  let member = json_member_key(81, "a");
  let member_value = json_payload("1");
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &value), put(&member, &member_value)],
    ))
    .unwrap()
    .unwrap();

  let ttl = meta_with_expire(
    ValkeyType::Json,
    81,
    500,
    JSON_ENC_CHUNKED,
    i64::try_from(raw.len()).unwrap(),
    JsonLayout::Object { member_cnt: 1 }.ext_header(),
  );
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[put(&key, &ttl)]))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"PEXPIREAT", b"doc", b"500"])],
    "a TTL-only metadata update must not delete or empty the document"
  );
}

#[test]
fn chunked_strings_use_byte_offset_setrange() {
  let mut encoder = encoder();
  let key = meta_key_of(b"blob");
  let value = external_meta(ValkeyType::String, 5);
  let second = json_chunk_key(5, 1);
  let first = json_chunk_key(5, 0);
  let offset = STRING_CHUNK_BYTES.to_string();
  let mutation_li = [put(&key, &value), put(&second, b"def"), put(&first, b"abc")];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"SETRANGE", b"blob", offset.as_bytes(), b"def"]),
      cmd(&[b"SETRANGE", b"blob", b"0", b"abc"]),
    ],
    "an index-zero rewrite must not truncate the chunks that follow it"
  );
}

#[test]
fn empty_index_zero_string_is_created_with_set() {
  let mut encoder = encoder();
  let key = meta_key_of(b"blob");
  let value = external_meta(ValkeyType::String, 6);
  let first = json_chunk_key(6, 0);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &value), put(&first, b"")],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"SET", b"blob", b""]),]
  );
}

#[test]
fn list_chunk_rewrite_emit_only_the_appended_element() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let row = data_key(9, &0_u64.to_be_bytes());
  let meta = external_meta(ValkeyType::List, 9);
  let first = list_chunk(&[b"a", b"b"]);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &meta), put(&row, &first)],
    ))
    .unwrap()
    .unwrap();

  let tail = list_chunk(&[b"a", b"b", b"c"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&row, &tail, &first)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"RPUSH", b"list", b"c"])]
  );

  let head = list_chunk(&[b"y", b"x", b"a", b"b", b"c"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&row, &head, &tail)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"LPUSH", b"list", b"x", b"y"])],
    "LPUSH arguments must be reversed so the logical order survives"
  );
}

#[test]
fn list_chunk_in_place_rewrites_and_deletes_rebuild_the_replica() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let row = data_key(9, &0_u64.to_be_bytes());
  let meta = external_meta(ValkeyType::List, 9);
  let first = list_chunk(&[b"a", b"b"]);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &meta), put(&row, &first)],
    ))
    .unwrap()
    .unwrap();

  let rewritten = list_chunk(&[b"a", b"c"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&row, &rewritten, &first)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"DEL", b"list"]),
      cmd(&[b"RPUSH", b"list", b"a", b"c"]),
    ]
  );
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[delete(&row)]))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"DEL", b"list"])]
  );
}

fn ordered_list_row(version: u64, seq: i64) -> Vec<u8> {
  data_key(version, &encode_i64(seq))
}

#[test]
fn list_chunk_rebuild_keeps_payload_order_across_row() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let meta = external_meta(ValkeyType::List, 11);
  let first = ordered_list_row(11, 0);
  let second = ordered_list_row(11, 1);
  let third = ordered_list_row(11, 2);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&key, &meta),
        put(&third, &list_chunk(&[b"e", b"f"])),
        put(&first, &list_chunk(&[b"a", b"b"])),
        put(&second, &list_chunk(&[b"c", b"d"])),
      ],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"RPUSH", b"list", b"a", b"b", b"c", b"d", b"e", b"f"]),
    ]
  );

  let autoid_meta = body_meta(ValkeyType::List, 12, LIST_ENC_AUTOID, -1, vec![0]);
  let autoid_key = meta_key_of(b"auto");
  let autoid_row = ordered_list_row(12, 8);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&autoid_key, &autoid_meta),
        put(&autoid_row, &list_chunk(&[b"q", b"r"])),
      ],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"RPUSH", b"auto", b"q", b"r"])]
  );
}

#[test]
fn unpublished_list_chunk_project_after_metadata_publish() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let row = ordered_list_row(21, 0);
  let dir = list_dir_key(21);
  let marker = list_marker_key(21, b"list");
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&marker, &marker_value(2, 1, 1)),
        put(&dir, b"registered"),
        put(&row, &list_chunk(&[b"a", b"b"])),
      ],
    ))
    .unwrap();
  assert!(frame.is_none());
  let meta = external_meta(ValkeyType::List, 21);
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[put(&key, &meta)]))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"RPUSH", b"list", b"a", b"b"]),
    ]
  );
}

#[test]
fn local_list_chunk_edit_projects_push_or_rebuild_consistently() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let meta = external_meta(ValkeyType::List, 31);
  let first = ordered_list_row(31, 0);
  let second = ordered_list_row(31, 1);
  let base_first = list_chunk(&[b"a", b"b"]);
  let base_second = list_chunk(&[b"c", b"d"]);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&key, &meta),
        put(&first, &base_first),
        put(&second, &base_second),
      ],
    ))
    .unwrap()
    .unwrap();

  let head = list_chunk(&[b"z", b"a", b"b"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&first, &head, &base_first)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"LPUSH", b"list", b"z"])]
  );

  let tail = list_chunk(&[b"c", b"d", b"y"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&second, &tail, &base_second)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"RPUSH", b"list", b"y"])]
  );

  let inserted = list_chunk(&[b"z", b"a", b"x", b"b"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&first, &inserted, &head)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"DEL", b"list"]),
      cmd(&[b"RPUSH", b"list", b"z", b"a", b"x", b"b", b"c", b"d", b"y"]),
    ]
  );
}

#[test]
fn version_switch_publishes_the_new_list_chunk() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let old_meta = external_meta(ValkeyType::List, 41);
  let old_row = ordered_list_row(41, 0);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &old_meta), put(&old_row, &list_chunk(&[b"old"]))],
    ))
    .unwrap()
    .unwrap();
  let new_meta = external_meta(ValkeyType::List, 42);
  let new_row = ordered_list_row(42, 0);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put_with_old(&key, &new_meta, &old_meta),
        put(&new_row, &list_chunk(&[b"new", b"list"])),
      ],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"DEL", b"list"]),
      cmd(&[b"RPUSH", b"list", b"new", b"list"]),
    ]
  );
}

#[test]
fn object_json_partial_update_emits_complete_document() {
  let mut encoder = encoder();
  let key = meta_key_of(b"doc");
  let version = 82_u64;
  let old = JsonbDoc::from_json_str(r#"{"a":1,"b":2}"#).unwrap();
  let old_meta = json_object_meta(version, i64::try_from(old.as_bytes().len()).unwrap(), 2);
  let member_a = json_member_key(version, "a");
  let member_b = json_member_key(version, "b");
  let val_a = json_payload("1");
  let val_b = json_payload("2");
  let first = [
    put(&key, &old_meta),
    put(&member_a, &val_a),
    put(&member_b, &val_b),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &first))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"doc"]),
      cmd(&[b"JSON.SET", b"doc", b"$", old.to_json_string().as_bytes()]),
    ]
  );

  let new = JsonbDoc::from_json_str(r#"{"a":1,"c":3}"#).unwrap();
  let new_meta = json_object_meta(version, i64::try_from(new.as_bytes().len()).unwrap(), 2);
  let member_c = json_member_key(version, "c");
  let val_c = json_payload("3");
  let second = [
    put(&key, &new_meta),
    delete(&member_b),
    put(&member_c, &val_c),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &second))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"DEL", b"doc"]),
      cmd(&[b"JSON.SET", b"doc", b"$", new.to_json_string().as_bytes()]),
    ]
  );
}
