//! Metadata rows, container learning and anti-loop filtering.

use anydb_base::{EngineKind, OrgId, Tso};
use anydb_engine_spi::{CdcOrigin, LogicalMutation, MutationChange};
use anydb_valkey_queue::encode_chunk;
use anydb_valkey_repl::{Error, source_tag};
use anydb_valkey_store::{Error as StoreError, PhysDb, ValkeyType};

use crate::support::{
  batch, body_meta, cmd, data_key, decode_command_li, delete, encoder, external_meta, hash_key,
  inline_hash_meta, inline_hash_ttl_meta, inline_list_meta, inline_set_meta, inline_zset_meta,
  json_member_key, json_object_meta, json_payload, list_chunk, meta_key_of, put, put_with_old,
  set_key, string_meta, zset_key,
};

#[test]
fn filters_foreign_scope_and_emits_select_once() {
  let mut encoder = encoder();
  let owner_key = meta_key_of(b"user:1");
  let foreign_key = anydb_valkey_store::meta_key(OrgId::new(9), PhysDb::identity(2), b"user:1");
  let system_key = b"SYS_VALKEY_GC\x00\x00\x00\x00\x00\x00\x00\x01";
  let owner_value = string_meta(5, b"hello", 0);
  let foreign_value = string_meta(5, b"foreign", 0);
  let mutation_li = [
    put(&foreign_key, &foreign_value),
    put(system_key, &foreign_value),
    put(&owner_key, &owner_value),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(frame.mutation_cnt, 2);
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"user:1"]),
      cmd(&[b"SET", b"user:1", b"hello"]),
    ]
  );
  assert_eq!(encoder.offset(), frame.bytes.len() as u64);
  assert!(encoder.is_selected());

  let next_key = meta_key_of(b"user:2");
  let next_value = string_meta(6, b"world", 0);
  let mutation_li = [put(&next_key, &next_value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"DEL", b"user:2"]),
      cmd(&[b"SET", b"user:2", b"world"]),
    ]
  );
}

#[test]
fn orders_inline_hash_and_key_expiry_after_del() {
  let mut encoder = encoder();
  let key = meta_key_of(b"hash");
  let value = inline_hash_meta(7, 123, &[(b"f1", b"v1"), (b"f2", b"v2")]);
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"hash"]),
      cmd(&[b"HSET", b"hash", b"f1", b"v1", b"f2", b"v2"]),
      cmd(&[b"PEXPIREAT", b"hash", b"123"]),
    ]
  );
}

#[test]
fn resolves_external_rows_through_metadata() {
  let mut encoder = encoder();
  let meta = meta_key_of(b"user:h");
  let meta_value = external_meta(ValkeyType::Hash, 42);
  let field_one = hash_key(42, b"f1");
  let field_two = hash_key(42, b"f2");
  let field_three = hash_key(42, b"f3");
  let mut value_one = 0_u64.to_be_bytes().to_vec();
  value_one.extend_from_slice(b"v1");
  let mut value_two = 999_u64.to_be_bytes().to_vec();
  value_two.extend_from_slice(b"v2");
  let mutation_li = [
    put(&meta, &meta_value),
    put(&field_one, &value_one),
    put(&field_two, &value_two),
    delete(&field_three),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"HSET", b"user:h", b"f1", b"v1"]),
      cmd(&[b"HSET", b"user:h", b"f2", b"v2"]),
      cmd(&[b"HPEXPIREAT", b"user:h", b"999", b"FIELDS", b"1", b"f2"]),
      cmd(&[b"HDEL", b"user:h", b"f3"]),
    ]
  );
}

#[test]
fn projects_set_zset_list_and_stream_rows() {
  let mut encoder = encoder();
  let set_meta = meta_key_of(b"set");
  let zset_meta = meta_key_of(b"zset");
  let list_meta = meta_key_of(b"list");
  let stream_meta = meta_key_of(b"stream");
  let set_value = external_meta(ValkeyType::Set, 7);
  let zset_value = external_meta(ValkeyType::ZSet, 8);
  let list_value = external_meta(ValkeyType::List, 9);
  let stream_value = external_meta(ValkeyType::Stream, 10);
  let set_member = set_key(7, b"m1");
  let zset_member = zset_key(8, b"m2");
  let list_row = data_key(9, &0_u32.to_be_bytes());
  let mut entry_id = Vec::with_capacity(16);
  entry_id.extend_from_slice(&1_u64.to_be_bytes());
  entry_id.extend_from_slice(&0_u64.to_be_bytes());
  let stream_row = data_key(10, &entry_id);
  let score = 2.5_f64.to_le_bytes();
  let list_body = list_chunk(&[b"element"]);
  let stream_body = encode_chunk(&[b"field".to_vec(), b"entry".to_vec()]).unwrap();
  let mutation_li = [
    put(&set_meta, &set_value),
    put(&zset_meta, &zset_value),
    put(&list_meta, &list_value),
    put(&stream_meta, &stream_value),
    put(&set_member, b""),
    put(&zset_member, &score),
    put(&list_row, &list_body),
    put(&stream_row, &stream_body),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"SADD", b"set", b"m1"]),
      cmd(&[b"ZADD", b"zset", b"2.5", b"m2"]),
      cmd(&[b"RPUSH", b"list", b"element"]),
      cmd(&[b"XADD", b"stream", b"1-0", b"field", b"entry"]),
    ]
  );
}

#[test]
fn projects_inline_set_and_zset_bodies() {
  let mut encoder = encoder();
  let set_meta = meta_key_of(b"set");
  let set_value = inline_set_meta(11, &[b"a", b"b"]);
  let zset_meta = meta_key_of(b"zset");
  let zset_value = inline_zset_meta(12, &[(b"m", 3.5)]);
  let mutation_li = [put(&set_meta, &set_value), put(&zset_meta, &zset_value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"set"]),
      cmd(&[b"SADD", b"set", b"a", b"b"]),
      cmd(&[b"DEL", b"zset"]),
      cmd(&[b"ZADD", b"zset", b"3.5", b"m"]),
    ]
  );
}

#[test]
fn inline_hash_field_deadlines_are_replicated() {
  let mut encoder = encoder();
  let key = meta_key_of(b"hash");
  let value = inline_hash_ttl_meta(7, &[(b"f1", b"v1", 0), (b"f2", b"v2", 123)]);
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"hash"]),
      cmd(&[b"HSET", b"hash", b"f1", b"v1", b"f2", b"v2"]),
      cmd(&[b"HPEXPIREAT", b"hash", b"123", b"FIELDS", b"1", b"f2"]),
    ]
  );
}

#[test]
fn projects_inline_list_bodies() {
  let mut encoder = encoder();
  let key = meta_key_of(b"list");
  let value = inline_list_meta(9, &[b"a", b"b"]);
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"list"]),
      cmd(&[b"RPUSH", b"list", b"a", b"b"]),
    ]
  );
}

#[test]
fn truncated_inline_headers_are_corrupt() {
  for kind in [
    ValkeyType::Hash,
    ValkeyType::List,
    ValkeyType::Set,
    ValkeyType::ZSet,
  ] {
    let mut encoder = encoder();
    let key = meta_key_of(b"broken");
    let value = body_meta(kind, 7, 0, 0, vec![0]);
    let result = encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&key, &value)]));
    let corrupt = match kind {
      ValkeyType::Hash => matches!(result, Err(Error::Store(StoreError::CorruptHash))),
      ValkeyType::List => matches!(result, Err(Error::Corrupt)),
      ValkeyType::Set => matches!(result, Err(Error::Store(StoreError::CorruptSet))),
      ValkeyType::ZSet => matches!(result, Err(Error::Store(StoreError::CorruptZSet))),
      _ => false,
    };
    assert!(corrupt, "kind {kind:?}");
  }
}

#[test]
fn metadata_delete_and_foreign_engine_are_handled() {
  let mut encoder = encoder();
  let key = meta_key_of(b"gone");
  let mutation_li = [delete(&key)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"DEL", b"gone"])]
  );
  assert!(
    encoder
      .encode_batch(&batch(EngineKind::Pg, &mutation_li))
      .unwrap()
      .is_none()
  );
  assert!(
    encoder
      .encode_batch(&batch(EngineKind::Valkey, &[]))
      .unwrap()
      .is_none()
  );
}

#[test]
fn cold_start_metadata_delete_with_old_value_emits_del_for_every_kind() {
  for kind in [
    ValkeyType::String,
    ValkeyType::Hash,
    ValkeyType::Set,
    ValkeyType::ZSet,
    ValkeyType::List,
    ValkeyType::Stream,
    ValkeyType::Hll,
    ValkeyType::Json,
  ] {
    let mut encoder = encoder();
    let key = meta_key_of(b"history");
    let old_value = external_meta(kind, 77);
    let mutation = LogicalMutation {
      key: &key,
      change: MutationChange::Delete,
      old_value: Some(&old_value),
      start_ts: Tso::new(1),
      commit_ts: Tso::new(2),
      origin: CdcOrigin::Local,
    };
    let frame = encoder
      .encode_batch(&batch(EngineKind::Valkey, &[mutation]))
      .unwrap()
      .unwrap();
    assert_eq!(
      decode_command_li(&frame.bytes),
      vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"DEL", b"history"])],
      "kind {kind:?} suppressed a delete of an unknown key"
    );
  }
}

#[test]
fn metadata_only_updates_keep_the_external_body() {
  let mut encoder = encoder();
  let key = meta_key_of(b"hash");
  let old = external_meta(ValkeyType::Hash, 42);
  let ttl = body_meta(ValkeyType::Hash, 42, 1, 0, vec![0]);
  let ttl = {
    let mut meta = anydb_valkey_store::decode_meta(&ttl).unwrap();
    meta.expire_at_ms = 500;
    anydb_valkey_store::encode_meta(&meta).unwrap()
  };
  let mutation_li = [put_with_old(&key, &ttl, &old)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"PEXPIREAT", b"hash", b"500"]),
    ],
    "a metadata-only TTL update must not delete the container"
  );
  let clear = external_meta(ValkeyType::Hash, 42);
  let mutation_li = [put_with_old(&key, &clear, &ttl)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"PERSIST", b"hash"])]
  );
}

#[test]
fn superseded_versions_are_forgotten() {
  let mut encoder = encoder();
  let key = meta_key_of(b"hash");
  let version_one = external_meta(ValkeyType::Hash, 41);
  let version_two = external_meta(ValkeyType::Hash, 42);
  let stale_row = hash_key(41, b"f");
  let mutation_li = [
    put(&key, &version_one),
    put(&key, &version_two),
    delete(&stale_row),
  ];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"DEL", b"hash"])],
    "only the proven version change resets the container and the stale row is dropped"
  );
}

#[test]
fn an_inline_empty_string_is_replicated_as_set() {
  let mut encoder = encoder();
  let key = meta_key_of(b"empty");
  let value = string_meta(3, b"", 0);
  let mutation_li = [put(&key, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"empty"]),
      cmd(&[b"SET", b"empty", b""]),
    ]
  );
}

#[test]
fn replica_origin_rows_are_not_echoed() {
  let mut encoder = encoder();
  let key = meta_key_of(b"user:1");
  let value = string_meta(5, b"hello", 0);
  let mutation = LogicalMutation {
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Replica(source_tag()),
  };
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[mutation]))
    .unwrap();
  assert!(frame.is_none());
}

#[test]
fn same_batch_delete_then_put_keeps_the_new_container_sub_rows() {
  let mut encoder = encoder();
  let meta = meta_key_of(b"user:h");
  let meta_value = external_meta(ValkeyType::Hash, 42);
  let field = hash_key(42, b"f1");
  let mut value = 0_u64.to_be_bytes().to_vec();
  value.extend_from_slice(b"v1");
  let mutation_li = [delete(&meta), put(&meta, &meta_value), put(&field, &value)];
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"user:h"]),
      cmd(&[b"HSET", b"user:h", b"f1", b"v1"]),
    ],
    "a recreated external container must keep its sub-rows in the same batch"
  );
}

#[test]
fn cold_start_sub_rows_without_metadata_are_rejected() {
  let mut encoder = encoder();
  let row = hash_key(4242, b"field");
  let mut value = 0_u64.to_be_bytes().to_vec();
  value.extend_from_slice(b"v");
  assert!(matches!(
    encoder.encode_batch(&batch(EngineKind::Valkey, &[put(&row, &value)])),
    Err(Error::Protocol(_))
  ));
}

#[test]
fn replica_origin_metadata_never_teaches_the_projector() {
  let mut encoder = encoder();
  let meta = meta_key_of(b"user:h");
  let meta_value = external_meta(ValkeyType::Hash, 42);
  let field = hash_key(42, b"f1");
  let replica = CdcOrigin::Replica(source_tag());
  let meta_row = LogicalMutation {
    origin: replica,
    ..put(&meta, &meta_value)
  };
  assert!(
    encoder
      .encode_batch(&batch(EngineKind::Valkey, &[meta_row]))
      .unwrap()
      .is_none()
  );

  // Without the replica metadata the version is unknown, so a later local
  // sub-row cannot resolve through it. The projector rejects the row instead of
  // silently dropping a valid write.
  let mut value = 0_u64.to_be_bytes().to_vec();
  value.extend_from_slice(b"v1");
  let field_row = put(&field, &value);
  assert!(matches!(
    encoder.encode_batch(&batch(EngineKind::Valkey, &[field_row])),
    Err(Error::Protocol(_))
  ));
}

#[test]
fn chunk_rows_from_another_org_never_reach_a_chunked_document() {
  let mut encoder = encoder();
  let key = meta_key_of(b"doc");
  let doc = json_payload("{\"a\":1}");
  let value = json_object_meta(77, doc.len() as i64, 1);
  let first = json_member_key(77, "a");
  let member_value = json_payload("1");
  let foreign =
    anydb_valkey_store::json_member_row_key(OrgId::new(9), PhysDb::identity(2), 77, "a");
  let mutation_li = [
    put(&key, &value),
    put(&first, &member_value),
    put(&foreign, b"foreign"),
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
      cmd(&[b"JSON.SET", b"doc", b"$", b"{\"a\":1}"]),
    ]
  );
}
