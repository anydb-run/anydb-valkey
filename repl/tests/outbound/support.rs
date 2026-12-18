//! Shared fixtures of the outbound CDC projector tests.

use anydb_base::{DatabaseId, EngineKind, JsonbDoc, OrgId, Tso};
use anydb_engine_spi::{CdcOrigin, LogicalBatch, LogicalMutation, MutationChange};
use anydb_frame::Frame;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_queue::{
  ListRewriteMarker, QueueCfg, ValkeyQueue, encode_i64, encode_list_rewrite_marker_lease,
  list_rewrite_marker_key,
};
use anydb_valkey_repl::{OutboundCfg, ReplPos, ValkeyCdcEncoder, ValkeyStoreApply};
use anydb_valkey_store::{
  HLL_DENSE_BYTES, JSON_ENC_CHUNKED, JsonLayout, PhysDb, SubTag, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, ValkeyType, chunk_key, encode_meta, hash_field_key, json_blob_row_key,
  json_member_row_key, meta_key, set_data_key, sub_key, zset_data_key,
};

pub(crate) const VERSION: RespVersion = RespVersion::Resp2;

pub(crate) fn org() -> OrgId {
  OrgId::new(1)
}

pub(crate) fn db() -> DatabaseId {
  DatabaseId::new(2)
}

pub(crate) fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

pub(crate) fn encoder() -> ValkeyCdcEncoder {
  ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), VERSION))
}

pub(crate) fn source_store(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
) -> ValkeyStore<MockTiKvClient> {
  let client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap()
}

pub(crate) fn store_applier(cluster: &MockCluster) -> ValkeyStoreApply<MockTiKvClient> {
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store_client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let queue_client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(store_client, keyspace.clone(), org(), db()).unwrap();
  let queue = ValkeyQueue::new(queue_client, keyspace, org(), db(), QueueCfg::default()).unwrap();
  ValkeyStoreApply::new(store, queue, ReplPos::default()).unwrap()
}

/// Encodes one framed list chunk with the given element sequence.
pub(crate) fn list_chunk(item_li: &[&[u8]]) -> Vec<u8> {
  let mut body = Vec::new();
  body.extend_from_slice(&(item_li.len() as u32).to_be_bytes());
  for item in item_li {
    body.extend_from_slice(&(item.len() as u32).to_be_bytes());
    body.extend_from_slice(item);
  }
  Frame::pack_adaptive(&body).unwrap()
}

pub(crate) type FieldPair<'a> = (&'a [u8], &'a [u8]);
pub(crate) type FieldDeadline<'a> = (&'a [u8], &'a [u8], u64);

pub(crate) fn string_meta(version: u64, value: &[u8], expire_at_ms: u64) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms,
    encoding: 0,
    len_mode: 0,
    exact_len: value.len() as i64,
    ext_header: value.to_vec(),
  })
  .unwrap()
}

pub(crate) fn external_meta(kind: ValkeyType, version: u64) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind,
    version,
    expire_at_ms: 0,
    encoding: 1,
    len_mode: 0,
    exact_len: 0,
    ext_header: vec![0],
  })
  .unwrap()
}

pub(crate) fn body_meta(
  kind: ValkeyType,
  version: u64,
  encoding: u8,
  exact_len: i64,
  ext_header: Vec<u8>,
) -> Vec<u8> {
  meta_with_expire(kind, version, 0, encoding, exact_len, ext_header)
}

pub(crate) fn meta_with_expire(
  kind: ValkeyType,
  version: u64,
  expire_at_ms: u64,
  encoding: u8,
  exact_len: i64,
  ext_header: Vec<u8>,
) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind,
    version,
    expire_at_ms,
    encoding,
    len_mode: 0,
    exact_len,
    ext_header,
  })
  .unwrap()
}

pub(crate) fn inline_hash_meta(
  version: u64,
  expire_at_ms: u64,
  field_li: &[FieldPair<'_>],
) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(field_li.len() as u16).to_be_bytes());
  for (field, value) in field_li {
    ext_header.extend_from_slice(&0_u64.to_be_bytes());
    ext_header.extend_from_slice(&(field.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(field);
    ext_header.extend_from_slice(&(value.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(value);
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::Hash,
    version,
    expire_at_ms,
    encoding: 0,
    len_mode: 0,
    exact_len: field_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

pub(crate) fn inline_hash_ttl_meta(version: u64, field_li: &[FieldDeadline<'_>]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(field_li.len() as u16).to_be_bytes());
  for (field, value, expire_at_ms) in field_li {
    ext_header.extend_from_slice(&expire_at_ms.to_be_bytes());
    ext_header.extend_from_slice(&(field.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(field);
    ext_header.extend_from_slice(&(value.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(value);
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::Hash,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: field_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

pub(crate) fn inline_list_meta(version: u64, item_li: &[&[u8]]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(item_li.len() as u32).to_be_bytes());
  for item in item_li {
    ext_header.extend_from_slice(&(item.len() as u32).to_be_bytes());
    ext_header.extend_from_slice(item);
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::List,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: item_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

pub(crate) fn inline_set_meta(version: u64, member_li: &[&[u8]]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(member_li.len() as u16).to_be_bytes());
  for member in member_li {
    ext_header.extend_from_slice(&(member.len() as u16).to_be_bytes());
    ext_header.extend_from_slice(member);
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::Set,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: member_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

pub(crate) fn inline_zset_meta(version: u64, item_li: &[(&[u8], f64)]) -> Vec<u8> {
  let mut ext_header = Vec::new();
  ext_header.extend_from_slice(&(item_li.len() as u32).to_be_bytes());
  for (member, score) in item_li {
    ext_header.extend_from_slice(&(member.len() as u32).to_be_bytes());
    ext_header.extend_from_slice(member);
    ext_header.extend_from_slice(&score.to_bits().to_le_bytes());
  }
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::ZSet,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: item_li.len() as i64,
    ext_header,
  })
  .unwrap()
}

/// Encodes one UTF-8 JSON document into its validated binary form.
pub(crate) fn json_payload(text: &str) -> Vec<u8> {
  JsonbDoc::from_json_str(text).unwrap().as_bytes().to_vec()
}

/// Builds one dense HyperLogLog sketch of the store layout.
pub(crate) fn dense_hll(register: &[(u16, u8)]) -> Vec<u8> {
  let mut raw = vec![0_u8; HLL_DENSE_BYTES];
  for (index, value) in register {
    let bit = usize::from(*index) * 6;
    let byte = bit / 8;
    let shift = bit % 8;
    let value = u16::from(*value & 0x3F);
    raw[byte] &= !((0x3F_u16 << shift) as u8);
    raw[byte] |= (value << shift) as u8;
    let high = 8 - shift;
    if let Some(slot) = raw.get_mut(byte + 1) {
      *slot &= !((0x3F_u16 >> high) as u8);
      *slot |= (value >> high) as u8;
    }
  }
  raw
}

/// Builds one sparse HyperLogLog sketch of the store layout.
pub(crate) fn sparse_hll(register: &[(u16, u8)]) -> Vec<u8> {
  let mut raw = Vec::with_capacity(4 + register.len() * 3);
  raw.extend_from_slice(&(register.len() as u32).to_be_bytes());
  for (index, value) in register {
    raw.extend_from_slice(&index.to_be_bytes());
    raw.push(*value);
  }
  raw
}

/// Expected Valkey 9 dense HyperLogLog wire bytes.
pub(crate) fn expected_hll_wire(dense: &[u8]) -> Vec<u8> {
  let mut wire = Vec::with_capacity(16 + HLL_DENSE_BYTES);
  wire.extend_from_slice(b"HYLL");
  wire.push(0);
  wire.extend_from_slice(&[0_u8; 3]);
  wire.extend_from_slice(&(1_u64 << 63).to_le_bytes());
  wire.extend_from_slice(dense);
  wire
}

pub(crate) fn meta_key_of(key: &[u8]) -> Vec<u8> {
  meta_key(org(), phys(), key)
}

pub(crate) fn hash_key(version: u64, field: &[u8]) -> Vec<u8> {
  hash_field_key(org(), phys(), version, field)
}

pub(crate) fn set_key(version: u64, member: &[u8]) -> Vec<u8> {
  set_data_key(org(), phys(), version, member)
}

pub(crate) fn zset_key(version: u64, member: &[u8]) -> Vec<u8> {
  zset_data_key(org(), phys(), version, member)
}

pub(crate) fn data_key(version: u64, payload: &[u8]) -> Vec<u8> {
  sub_key(org(), phys(), version, SubTag::Data, payload)
}

pub(crate) fn list_dir_key(version: u64) -> Vec<u8> {
  sub_key(org(), phys(), version, SubTag::ListDir, &encode_i64(0))
}

pub(crate) fn list_dir_payload_key(version: u64, payload: &[u8]) -> Vec<u8> {
  sub_key(org(), phys(), version, SubTag::ListDir, payload)
}

pub(crate) fn list_marker_key(version: u64, key: &[u8]) -> Vec<u8> {
  list_rewrite_marker_key(org(), phys(), version, key)
}

pub(crate) fn marker_value(total_item_cnt: u64, chunk_cnt: u64, dir_cnt: u64) -> Vec<u8> {
  encode_list_rewrite_marker_lease(
    ListRewriteMarker::new(total_item_cnt, chunk_cnt, dir_cnt),
    1,
  )
}

pub(crate) fn json_chunk_key(version: u64, index: u32) -> Vec<u8> {
  chunk_key(org(), phys(), version, index)
}

pub(crate) fn json_member_key(version: u64, name: &str) -> Vec<u8> {
  json_member_row_key(org(), phys(), version, name)
}

pub(crate) fn json_blob_key(version: u64, index: u32) -> Vec<u8> {
  json_blob_row_key(org(), phys(), version, index)
}

pub(crate) fn json_object_meta(version: u64, exact_len: i64, member_cnt: u32) -> Vec<u8> {
  body_meta(
    ValkeyType::Json,
    version,
    JSON_ENC_CHUNKED,
    exact_len,
    JsonLayout::Object { member_cnt }.ext_header(),
  )
}

pub(crate) fn json_blob_meta(version: u64, exact_len: i64) -> Vec<u8> {
  body_meta(
    ValkeyType::Json,
    version,
    JSON_ENC_CHUNKED,
    exact_len,
    JsonLayout::Blob.ext_header(),
  )
}

pub(crate) fn put<'a>(key: &'a [u8], value: &'a [u8]) -> LogicalMutation<'a> {
  LogicalMutation {
    key,
    change: MutationChange::Put(value),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }
}

pub(crate) fn put_with_old<'a>(
  key: &'a [u8],
  value: &'a [u8],
  old_value: &'a [u8],
) -> LogicalMutation<'a> {
  LogicalMutation {
    key,
    change: MutationChange::Put(value),
    old_value: Some(old_value),
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }
}

pub(crate) fn delete<'a>(key: &'a [u8]) -> LogicalMutation<'a> {
  LogicalMutation {
    key,
    change: MutationChange::Delete,
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }
}

pub(crate) fn batch<'a>(
  engine: EngineKind,
  mutation_li: &'a [LogicalMutation<'a>],
) -> LogicalBatch<'a> {
  LogicalBatch {
    engine,
    resolved_ts: Tso::new(9),
    mutation_li,
  }
}

pub(crate) fn decode_command_li(raw: &[u8]) -> Vec<Vec<Vec<u8>>> {
  let mut decoder = RespDecoder::new(raw);
  let mut out = Vec::new();
  while let Some(frame) = decoder.next_frame().unwrap() {
    let RespFrame::Array(Some(element_li)) = frame else {
      panic!("every command must be a RESP array");
    };
    let mut arg_li = Vec::with_capacity(element_li.len());
    for element in element_li {
      let RespFrame::Bulk(Some(arg)) = element else {
        panic!("every command argument must be a bulk string");
      };
      arg_li.push(arg.to_vec());
    }
    out.push(arg_li);
  }
  out
}

pub(crate) fn cmd(arg_li: &[&[u8]]) -> Vec<Vec<u8>> {
  arg_li.iter().map(|arg| arg.to_vec()).collect()
}
