//! Per-core queue configuration and physical key projection.

use anydb_autoid::{AutoIdCfg, AutoIdKey, AutoIdKind};
use anydb_base::OrgId;
use anydb_valkey_store::{CONTAINER_INLINE_MAX_BYTES, PhysDb, STRING_CHUNK_BYTES, SubTag, sub_key};
pub(crate) use anydb_valkey_store::{
  LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE, LIST_LEN_MODE_SHARDED,
};

use crate::{Error, Result};

/// Default number of list or stream rows stored in one chunk.
pub const DEFAULT_CHUNK_ITEM_MAX: usize = 64;

/// Largest encoded element payload kept in one list chunk.
///
/// A single oversized element is still isolated in its own chunk, so this
/// bound only constrains how many normal elements share one row.
pub const LIST_CHUNK_BYTE_MAX: usize = STRING_CHUNK_BYTES;

/// Largest number of items one command may carry, bounding pre-allocation.
pub const DEFAULT_MAX_ITEM_CNT: usize = 1 << 20;

/// Default append count after which a hot queue is promoted to AutoID mode.
pub const DEFAULT_AUTOID_PROMOTE_APPEND_CNT: u64 = 1_024;

/// Runtime tunables of the queue subsystem on one worker core.
#[derive(Debug, Clone)]
pub struct QueueCfg {
  /// Auto-increment windows used by the lock-free concurrent enqueue path.
  pub autoid: AutoIdCfg,
  /// Rows packed into one frame chunk.
  pub chunk_item_max: usize,
  /// Largest inline list payload kept in the metadata row.
  pub inline_max_bytes: usize,
  /// Largest item count accepted by one list command.
  pub max_item_cnt: usize,
  /// Append count after which a queue promotes to AutoID mode.
  pub autoid_promote_append_cnt: u64,
}

impl Default for QueueCfg {
  fn default() -> Self {
    Self {
      autoid: AutoIdCfg::default(),
      chunk_item_max: DEFAULT_CHUNK_ITEM_MAX,
      inline_max_bytes: CONTAINER_INLINE_MAX_BYTES,
      max_item_cnt: DEFAULT_MAX_ITEM_CNT,
      autoid_promote_append_cnt: DEFAULT_AUTOID_PROMOTE_APPEND_CNT,
    }
  }
}

impl QueueCfg {
  /// Rejects values that would break chunk or pre-allocation invariants.
  pub fn validate(&self) -> Result<()> {
    if self.chunk_item_max == 0 || self.chunk_item_max > DEFAULT_CHUNK_ITEM_MAX {
      return Err(Error::BadOption);
    }
    if self.inline_max_bytes == 0 || self.inline_max_bytes > STRING_CHUNK_BYTES {
      return Err(Error::BadOption);
    }
    if self.max_item_cnt == 0 {
      return Err(Error::BadOption);
    }
    if self.autoid_promote_append_cnt == 0 {
      return Err(Error::BadOption);
    }
    self.autoid.validate()?;
    Ok(())
  }
}

/// Identity of the auto-increment sequence backing one queue.
///
/// Uses the dedicated [`AutoIdKind::Queue`] domain so queue sequence keys never
/// collide with user columns or system identifier domains. Bit 63 of the
/// AutoID database field carries the physical space, keeping the identity and
/// rotation namespaces separate.
#[inline]
#[must_use]
pub fn queue_seq_key(org_id: OrgId, phys: PhysDb, queue_seq: u64) -> AutoIdKey {
  AutoIdKey::domain(
    AutoIdKind::Queue,
    org_id.get(),
    autoid_db_id(phys),
    queue_seq,
    0,
  )
}

/// Identity of the AutoID sequence feeding the left side of one queue.
#[inline]
#[must_use]
pub fn queue_head_seq_key(org_id: OrgId, phys: PhysDb, queue_seq: u64) -> AutoIdKey {
  AutoIdKey::domain(
    AutoIdKind::Queue,
    org_id.get(),
    autoid_db_id(phys),
    queue_seq,
    1,
  )
}

/// AutoID database field of one physical database including its space bit.
#[inline]
fn autoid_db_id(phys: PhysDb) -> u64 {
  phys.id() | (u64::from(phys.space().tag()) << 63)
}

/// Logical chunk key with an arbitrary order-preserving payload.
///
/// A chunk payload starts with the big-endian comparable base sequence and may
/// carry a fractional extension after a local split, so the raw payload bytes
/// define the logical chunk order.
#[inline]
#[must_use]
pub(crate) fn list_chunk_payload_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  payload: &[u8],
) -> Vec<u8> {
  sub_key(org_id, phys, version, SubTag::Data, payload)
}

/// Order-preserving big-endian encoding of a signed 64-bit value.
///
/// Delegates to the shared TiKV comparable codec so the queue, SQL keys and
/// the storage plane cannot drift apart.
#[inline]
#[must_use]
pub fn encode_i64(value: i64) -> [u8; 8] {
  anydb_tuple::encode_i64(value)
}

/// Decodes a sequence produced by [`encode_i64`].
///
/// Returns `None` for a short payload instead of surfacing a codec error to
/// callers that only need to reject a corrupt chunk key.
#[inline]
#[must_use]
pub fn decode_i64(raw: &[u8]) -> Option<i64> {
  anydb_tuple::decode_i64(raw).ok()
}
