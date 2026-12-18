//! Persisted expectation of one unpublished list rewrite version.
//!
//! A rewrite allocates a fresh version and writes its chunks across several
//! transactions before publishing the metadata row. The marker row binds that
//! version to its expected content shape so the outbound CDC projector can
//! reject a partial publish and a background sweep can reclaim a crash orphan.

use anydb_base::OrgId;
use anydb_valkey_store::{PhysDb, SubTag, db_prefix, sub_key};

use crate::error::{Error, Result};

/// Encoded width of one rewrite marker value carrying its lease timestamp.
pub const LIST_REWRITE_MARKER_LEASE_LEN: usize = 32;
/// Lease window in milliseconds during which an active rewrite owns its marker.
pub const LIST_REWRITE_LEASE_MS: u64 = SubTag::LIST_REWRITE_LEASE_MS;

/// Expected content counts of one unpublished list rewrite version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListRewriteMarker {
  /// Expected total number of logical elements.
  pub total_item_cnt: u64,
  /// Expected number of chunk data rows.
  pub chunk_cnt: u64,
  /// Expected number of directory rows.
  pub dir_cnt: u64,
}

impl ListRewriteMarker {
  /// Builds one marker expectation.
  #[must_use]
  pub const fn new(total_item_cnt: u64, chunk_cnt: u64, dir_cnt: u64) -> Self {
    Self {
      total_item_cnt,
      chunk_cnt,
      dir_cnt,
    }
  }
}

/// Encodes one rewrite marker value carrying its lease renewal timestamp.
#[must_use]
pub fn encode_list_rewrite_marker_lease(marker: ListRewriteMarker, renew_ms: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(LIST_REWRITE_MARKER_LEASE_LEN);
  out.extend_from_slice(&marker.total_item_cnt.to_be_bytes());
  out.extend_from_slice(&marker.chunk_cnt.to_be_bytes());
  out.extend_from_slice(&marker.dir_cnt.to_be_bytes());
  out.extend_from_slice(&renew_ms.to_be_bytes());
  out
}

/// Decodes the lease renewal timestamp of one rewrite marker value.
pub fn decode_list_rewrite_marker_lease(raw: &[u8]) -> Result<u64> {
  if raw.len() != LIST_REWRITE_MARKER_LEASE_LEN {
    return Err(Error::CorruptList);
  }
  decode_u64(&raw[24..32])
}

/// Decodes one rewrite marker value.
pub fn decode_list_rewrite_marker(raw: &[u8]) -> Result<ListRewriteMarker> {
  if raw.len() != LIST_REWRITE_MARKER_LEASE_LEN {
    return Err(Error::CorruptList);
  }
  let total_item_cnt = decode_u64(&raw[..8])?;
  let chunk_cnt = decode_u64(&raw[8..16])?;
  let dir_cnt = decode_u64(&raw[16..24])?;
  if chunk_cnt == 0 || dir_cnt == 0 || total_item_cnt == 0 {
    return Err(Error::CorruptList);
  }
  Ok(ListRewriteMarker::new(total_item_cnt, chunk_cnt, dir_cnt))
}

fn decode_u64(raw: &[u8]) -> Result<u64> {
  let arr: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptList)?;
  Ok(u64::from_be_bytes(arr))
}

/// Logical marker key of one unpublished list rewrite version.
#[must_use]
pub fn list_rewrite_marker_key(org_id: OrgId, phys: PhysDb, version: u64, key: &[u8]) -> Vec<u8> {
  sub_key(org_id, phys, version, SubTag::ListRewrite, key)
}

/// Logical recovery index key of one unpublished list rewrite version.
#[must_use]
pub fn list_rewrite_index_key(org_id: OrgId, phys: PhysDb, version: u64, key: &[u8]) -> Vec<u8> {
  let mut out = db_prefix(org_id, phys);
  out.push(SubTag::LIST_REWRITE_INDEX_TAG);
  out.extend_from_slice(&version.to_be_bytes());
  out.extend_from_slice(key);
  out
}
