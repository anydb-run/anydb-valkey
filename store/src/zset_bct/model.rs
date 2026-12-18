//! Anchor records, order-key encoding and shard-row codecs of the tree.
//!
//! A node start is a prefix-free `(sortable score, member)` order key so equal
//! score members split on member boundaries and appended shard bytes never
//! interleave with a neighbouring member key. Every stored row carries both the
//! element count and the weighted index byte total of its shard, which lets a
//! bucket enforce count and byte limits independently.

use anydb_base::{OrgId, xxh3_64};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  Error, Result,
  key::{SubTag, sub_key},
  phys_db::PhysDb,
  zset::{
    ZSET_ANCHOR_BYTES, ZSET_BCT_LEAF_BYTE_MAX, ZSET_BCT_LEAF_BYTE_MIN, ZSET_BCT_LEAF_MAX,
    ZSET_BCT_LEAF_MIN, ZSET_BCT_LEVEL_MAX, ZSET_BCT_SHARD_CNT, ZSET_BCT_SHARD_CNT_USIZE,
    zset_bct_entry_key, zset_bct_order_decode, zset_index_key,
  },
};

/// Encoded width of one shard cell: byte weight followed by element count.
pub(crate) const BCT_CELL_BYTES: usize = ZSET_ANCHOR_BYTES;

/// Encoded shard cell carrying both metric dimensions.
#[repr(C)]
#[derive(
  Debug,
  Clone,
  Copy,
  Default,
  PartialEq,
  Eq,
  FromBytes,
  Immutable,
  IntoBytes,
  KnownLayout,
  Unaligned,
)]
pub(crate) struct ZBctRecord {
  /// Weighted index bytes contributed by this shard.
  pub byte_cnt: U64,
  /// Element count contributed by this shard.
  pub count: U64,
}

impl ZBctRecord {
  /// Encodes one shard cell.
  #[must_use]
  pub(crate) fn encode(cell: ZBctMetric) -> [u8; BCT_CELL_BYTES] {
    let record = Self {
      byte_cnt: U64::new(cell.byte_cnt),
      count: U64::new(cell.count),
    };
    let mut raw = [0_u8; BCT_CELL_BYTES];
    raw.copy_from_slice(record.as_bytes());
    raw
  }

  /// Decodes one stored shard cell.
  pub(crate) fn decode(raw: &[u8]) -> Result<ZBctMetric> {
    let (record, rest) = Self::read_from_prefix(raw).map_err(|_| Error::CorruptZSet)?;
    if !rest.is_empty() || raw.len() != BCT_CELL_BYTES {
      return Err(Error::CorruptZSet);
    }
    Ok(ZBctMetric {
      count: record.count.get(),
      byte_cnt: record.byte_cnt.get(),
    })
  }
}

/// One node metric pair carried in memory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ZBctMetric {
  /// Element count.
  pub count: u64,
  /// Weighted index byte total.
  pub byte_cnt: u64,
}

impl ZBctMetric {
  /// Whether both dimensions are zero.
  #[inline]
  #[must_use]
  pub(crate) fn is_zero(self) -> bool {
    self.count == 0 && self.byte_cnt == 0
  }

  /// Adds another metric pair without wrapping.
  #[inline]
  pub(crate) fn add(&mut self, other: Self) {
    self.count = self.count.saturating_add(other.count);
    self.byte_cnt = self.byte_cnt.saturating_add(other.byte_cnt);
  }

  /// Subtracts another metric pair without wrapping below zero.
  #[inline]
  pub(crate) fn sub(&mut self, other: Self) {
    self.count = self.count.saturating_sub(other.count);
    self.byte_cnt = self.byte_cnt.saturating_sub(other.byte_cnt);
  }

  /// Applies one signed delta to both dimensions without wrapping below zero.
  #[inline]
  pub(crate) fn shift(&mut self, count: i64, byte_cnt: i64) {
    self.count = shift_value(self.count, count);
    self.byte_cnt = shift_value(self.byte_cnt, byte_cnt);
  }
}

/// Shifts one unsigned metric by a signed delta without wrapping below zero.
#[inline]
pub(crate) fn shift_value(cur: u64, delta: i64) -> u64 {
  if delta >= 0 {
    cur.saturating_add(delta as u64)
  } else {
    cur.saturating_sub(delta.unsigned_abs())
  }
}

/// One node with its per-shard decomposition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ZBctNode {
  /// Encoded order key of the node start.
  pub start: Vec<u8>,
  /// Per-shard metric cells.
  pub cell: [ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
}

impl ZBctNode {
  /// Builds one zeroed node at a start key.
  #[must_use]
  pub(crate) fn new(start: Vec<u8>) -> Self {
    Self {
      start,
      cell: [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE],
    }
  }

  /// Total element count of this node.
  #[must_use]
  pub(crate) fn total_count(&self) -> u64 {
    self
      .cell
      .iter()
      .fold(0_u64, |acc, cell| acc.saturating_add(cell.count))
  }

  /// Total weighted bytes of this node.
  #[must_use]
  pub(crate) fn total_byte_cnt(&self) -> u64 {
    self
      .cell
      .iter()
      .fold(0_u64, |acc, cell| acc.saturating_add(cell.byte_cnt))
  }

  /// Number of nonzero shard rows owned by this node.
  #[must_use]
  pub(crate) fn row_cnt(&self) -> u64 {
    self.cell.iter().filter(|cell| !cell.is_zero()).count() as u64
  }

  /// Adds another node's metric cells into this one.
  pub(crate) fn add_node(&mut self, other: &Self) {
    for (slot, cell) in self.cell.iter_mut().zip(other.cell.iter()) {
      slot.add(*cell);
    }
  }
}

/// Builds one shard row key from an encoded order key.
#[must_use]
pub(crate) fn zset_bct_entry_key_order(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  level: u8,
  order_key: &[u8],
  shard: u8,
) -> Vec<u8> {
  zset_bct_entry_key(org_id, phys, version, level, order_key, shard)
}

/// Decoded anchor row key.
pub(crate) struct ZBctRowKey {
  /// Directory level tag.
  pub level: u8,
  /// Encoded order key of the node start.
  pub order_key: Vec<u8>,
  /// Shard index inside the node.
  pub shard: u8,
}

/// Decoded index row: order key, shard and byte weight.
pub(crate) struct ZBctIndexRow {
  /// Encoded `(score, member)` order key.
  pub order_key: Vec<u8>,
  /// Shard index selected by the element hash.
  pub shard: u8,
  /// Weighted byte size of the index row.
  pub weight: u64,
}

/// Identity of one node for a row diff write.
pub(crate) struct ZBctNodeKey<'a> {
  /// Container version.
  pub version: u64,
  /// Directory level tag.
  pub level: u8,
  /// Node start key.
  pub start: &'a [u8],
}

/// Builds the lower range key of one level at an encoded order-key bound.
#[must_use]
pub(crate) fn zset_bct_level_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  level: u8,
  order_key: Option<&[u8]>,
) -> Vec<u8> {
  match order_key {
    Some(order_key) => {
      let mut payload = Vec::with_capacity(1 + order_key.len());
      payload.push(level);
      payload.extend_from_slice(order_key);
      sub_key(org_id, phys, version, SubTag::Bct, &payload)
    }
    None => sub_key(org_id, phys, version, SubTag::Bct, &[level]),
  }
}

/// Exclusive end key of one complete level.
#[must_use]
pub(crate) fn zset_bct_level_end_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  level: u8,
) -> Vec<u8> {
  let next = level.saturating_add(1);
  sub_key(org_id, phys, version, SubTag::Bct, &[next])
}

/// Decodes one row key into its level, encoded order key and shard byte.
///
/// Every level uses the prefix-free `(score, member)` order key followed by
/// the shard byte. Legacy score-only keys are rejected as corruption instead of
/// being mixed with the current record layout.
pub(crate) fn zset_bct_cell_decode(prefix: &[u8], key: &[u8]) -> Result<ZBctRowKey> {
  let payload = key.strip_prefix(prefix).ok_or(Error::CorruptZSet)?;
  let level = *payload.first().ok_or(Error::CorruptZSet)?;
  if level > ZSET_BCT_LEVEL_MAX {
    return Err(Error::CorruptZSet);
  }
  let rest = payload.get(1..).ok_or(Error::CorruptZSet)?;
  if rest.len() < 11 {
    return Err(Error::CorruptZSet);
  }
  let shard = *rest.last().ok_or(Error::CorruptZSet)?;
  if shard >= ZSET_BCT_SHARD_CNT {
    return Err(Error::CorruptZSet);
  }
  let order_key = rest.get(..rest.len() - 1).ok_or(Error::CorruptZSet)?;
  zset_bct_order_decode(order_key)?;
  Ok(ZBctRowKey {
    level,
    order_key: order_key.to_vec(),
    shard,
  })
}

/// Selects the shard row of one element from its score and raw member bytes.
///
/// Both dimensions contribute to the hash so an equal-score run spreads across
/// the shard rows by member bytes instead of serializing on one score shard.
#[inline]
#[must_use]
pub(crate) fn zset_bct_shard_of(sortable: u64, member: &[u8]) -> u8 {
  let score = xxh3_64(&sortable.to_be_bytes());
  let member_hash = xxh3_64(member);
  let mixed = score ^ member_hash.rotate_left(17);
  (mixed % u64::from(ZSET_BCT_SHARD_CNT)) as u8
}

/// Weighted byte size of one raw index row: eight score bytes and the member.
#[inline]
#[must_use]
pub(crate) fn zset_bct_elem_byte_cnt(member: &[u8]) -> u64 {
  member.len().saturating_add(8) as u64
}

/// Builds the index row key that starts at an encoded order key.
pub(crate) fn zset_bct_order_index_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  order_key: &[u8],
) -> Result<Vec<u8>> {
  let (sortable, member) = zset_bct_order_decode(order_key)?;
  Ok(zset_index_key(org_id, phys, version, sortable, &member))
}

/// Whether one leaf metric is outside its count or byte bounds.
#[must_use]
pub(crate) fn zset_bct_metric_bad(metric: ZBctMetric) -> bool {
  metric.count > ZSET_BCT_LEAF_MAX
    || metric.byte_cnt > ZSET_BCT_LEAF_BYTE_MAX
    || (metric.count < ZSET_BCT_LEAF_MIN && metric.byte_cnt < ZSET_BCT_LEAF_BYTE_MIN)
}
