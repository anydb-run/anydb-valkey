//! Stream identifiers, entries, consumer-group rows and physical key layout.
//!
//! Stream entries live under the versioned `D` data family keyed by a
//! 16-byte big-endian `(milliseconds, sequence)` identifier, so a plain range
//! scan visits entries in logical order. Consumer groups, their consumers and
//! both pending-entry indexes live under the `G` sub-key family. Group and
//! consumer metadata use fixed-width name buckets inside the row value, while
//! pending keys carry only the isolated version, category tag and identifier.

use core::{
  fmt::{self, Display, Formatter},
  mem::size_of,
  time::Duration,
};

use ihash::{HashMap, HashSet, HashSetExt};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I64, U32, U64},
};

pub(crate) use crate::stream_state::StreamState;
pub use crate::stream_state::stream_trim_floor;
use crate::{
  error::{Error, Result},
  stream_key::encode_bucket_record,
};

/// Byte width of one encoded stream identifier.
pub const STREAM_ID_LEN: usize = 16;
/// Byte width of the fixed head of one group metadata row.
pub(crate) const GROUP_META_LEN: usize = 48;
/// Byte width of one encoded consumer metadata row.
pub(crate) const CONSUMER_META_LEN: usize = 32;
/// `active_ms` value of a consumer that has never delivered an entry.
pub const CONSUMER_INACTIVE_NONE: u64 = u64::MAX;

/// Fixed big-endian wire form of one stream identifier.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct StreamIdWire {
  ms: U64,
  seq: U64,
}

/// Fixed big-endian group metadata row.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct GroupMetaWire {
  version: U64,
  last_ms: U64,
  last_seq: U64,
  entries_read: I64,
  pel_cnt: U64,
  consumer_cnt: U64,
}

/// Fixed big-endian consumer metadata row.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ConsumerMetaWire {
  version: U64,
  seen_ms: U64,
  active_ms: U64,
  pel_cnt: U64,
}

/// Fixed big-endian consumer-name length of one pending row.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PendingLen {
  len: U32,
}

/// Fixed big-endian delivery metadata of one pending row.
///
/// `consumer_version` pins the row to the PEL index version of the consumer
/// that owned it, so deleting a consumer and recreating one with the same name
/// can never revive the old rows.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PendingDelivery {
  delivery_ms: U64,
  delivery_cnt: U64,
  consumer_version: U64,
}

/// One millisecond-sequence stream identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct StreamId {
  /// Milliseconds part.
  pub ms: u64,
  /// Sequence part inside the millisecond.
  pub seq: u64,
}

impl StreamId {
  /// Smallest identifier.
  pub const ZERO: Self = Self { ms: 0, seq: 0 };
  /// Largest identifier.
  pub const MAX: Self = Self {
    ms: u64::MAX,
    seq: u64::MAX,
  };

  /// Builds one identifier.
  #[inline]
  #[must_use]
  pub const fn new(ms: u64, seq: u64) -> Self {
    Self { ms, seq }
  }

  /// Parses a textual `ms-seq` identifier.
  ///
  /// A bare milliseconds part is shorthand for a zero sequence number, so
  /// `XADD key 0 field value` parses as `0-0` just like Valkey.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    match raw.iter().position(|byte| *byte == b'-') {
      Some(dash) => {
        let ms = parse_u64(raw.get(..dash).ok_or(Error::InvalidId)?)?;
        let seq = parse_u64(raw.get(dash + 1..).ok_or(Error::InvalidId)?)?;
        Ok(Self { ms, seq })
      }
      None => Ok(Self {
        ms: parse_u64(raw)?,
        seq: 0,
      }),
    }
  }

  /// Encodes the identifier into its 16-byte ordered key payload.
  #[inline]
  #[must_use]
  pub fn encode(&self) -> [u8; STREAM_ID_LEN] {
    encode_id(*self)
  }

  /// Decodes one ordered key payload.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let (wire, rest) = StreamIdWire::ref_from_prefix(raw).map_err(|_| Error::CorruptStream)?;
    if !rest.is_empty() {
      return Err(Error::CorruptStream);
    }
    Ok(Self {
      ms: wire.ms.get(),
      seq: wire.seq.get(),
    })
  }

  /// Successor identifier, or `None` at the maximum.
  #[inline]
  #[must_use]
  pub fn succ(&self) -> Option<Self> {
    if self.seq != u64::MAX {
      return Some(Self::new(self.ms, self.seq + 1));
    }
    if self.ms != u64::MAX {
      return Some(Self::new(self.ms + 1, 0));
    }
    None
  }
}

impl Display for StreamId {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
    write!(formatter, "{}-{}", self.ms, self.seq)
  }
}

/// One inclusive or exclusive range endpoint of a stream identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdBound {
  /// The smallest identifier, `-`.
  Minus,
  /// The largest identifier, `+`.
  Plus,
  /// Inclusive `id`.
  Included(StreamId),
  /// Exclusive `(id`.
  Excluded(StreamId),
}

impl IdBound {
  /// Parses one textual range endpoint.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b"-" {
      return Ok(Self::Minus);
    }
    if raw == b"+" {
      return Ok(Self::Plus);
    }
    if let Some(rest) = raw.strip_prefix(b"(") {
      return Ok(Self::Excluded(StreamId::parse(rest)?));
    }
    Ok(Self::Included(StreamId::parse(raw)?))
  }
}

/// Identifier supplied to `XADD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AddId {
  /// Fully automatic `*`.
  Auto,
  /// Partial automatic `<ms>-*`.
  AutoSeq(u64),
  /// Explicit `ms-seq`.
  Explicit(StreamId),
}

impl AddId {
  /// Parses one textual `XADD` identifier.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b"*" {
      return Ok(Self::Auto);
    }
    if let Some(ms_raw) = raw.strip_suffix(b"-*") {
      return Ok(Self::AutoSeq(parse_u64(ms_raw)?));
    }
    Ok(Self::Explicit(StreamId::parse(raw)?))
  }
}

/// Identifier supplied to `XREAD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamReadId {
  /// Read entries strictly after this identifier.
  Id(StreamId),
  /// Read only entries appended after the command starts, `$`.
  Last,
}

impl StreamReadId {
  /// Parses one textual read identifier.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b"$" {
      return Ok(Self::Last);
    }
    Ok(Self::Id(StreamId::parse(raw)?))
  }
}

/// Initial last-delivered identifier of a new consumer group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupStart {
  /// Current stream tail, `$`.
  Last,
  /// Explicit identifier.
  Id(StreamId),
}

impl GroupStart {
  /// Parses one textual group start.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b"$" {
      return Ok(Self::Last);
    }
    Ok(Self::Id(StreamId::parse(raw)?))
  }
}

/// Identifier supplied to `XREADGROUP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupReadId {
  /// New entries after the group tail, `>`.
  New,
  /// History of the consumer pending list after one identifier.
  History(StreamId),
}

impl GroupReadId {
  /// Parses one textual read identifier.
  pub fn parse(raw: &[u8]) -> Result<Self> {
    if raw == b">" {
      return Ok(Self::New);
    }
    Ok(Self::History(StreamId::parse(raw)?))
  }
}

/// One stream entry: identifier plus its flat field/value sequence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamEntry {
  /// Entry identifier.
  pub id: StreamId,
  /// Flat field/value sequence; empty when the entry row was deleted.
  pub field_li: Vec<Vec<u8>>,
  /// Whether the pending identifier no longer has a stored entry row.
  ///
  /// `XREADGROUP` history reports such an identifier with a `nil` field list,
  /// exactly like Valkey, instead of silently skipping it and spending the
  /// caller's count on a hidden identifier.
  pub deleted: bool,
}

/// Entries returned for one stream key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRead {
  /// Stream key.
  pub key: Vec<u8>,
  /// Entries in stream order.
  pub entry_li: Vec<StreamEntry>,
}

/// Trimming criterion of `XADD` and `XTRIM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrimBy {
  /// Keep at most this many entries.
  MaxLen(u64),
  /// Drop every entry older than this identifier.
  MinId(StreamId),
}

/// One bounded trimming request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TrimCfg {
  /// Trimming criterion.
  pub by: TrimBy,
  /// Approximate mode, `~`.
  pub approx: bool,
  /// Explicit work bound, valid only in approximate mode; zero means no
  /// explicit limit.
  pub limit: Option<usize>,
}

/// Options of `XADD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XAddCfg {
  /// Do not create a missing stream, `NOMKSTREAM`.
  pub nomkstream: bool,
  /// Trimming request applied after the append.
  pub trim: Option<TrimCfg>,
}

/// Snapshot of the `XINFO STREAM` fields.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamInfo {
  /// Number of live entries.
  pub len: u64,
  /// Oldest live entry.
  pub first: Option<StreamEntry>,
  /// Newest live entry.
  pub last: Option<StreamEntry>,
  /// Last generated identifier.
  pub last_id: StreamId,
  /// Largest identifier deleted so far.
  pub max_deleted_id: StreamId,
  /// Total number of entries ever added.
  pub entries_added: u64,
  /// Number of consumer groups.
  pub group_cnt: u64,
}

/// Snapshot of one `XINFO GROUPS` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupInfo {
  /// Group name.
  pub name: Vec<u8>,
  /// Number of consumers.
  pub consumer_cnt: u64,
  /// Number of pending entries.
  pub pending: u64,
  /// Last delivered identifier.
  pub last_delivered_id: StreamId,
  /// Number of entries read by the group, or `-1` when unknown.
  pub entries_read: i64,
  /// Entries added but not delivered yet.
  pub lag: u64,
}

/// Snapshot of one `XINFO CONSUMERS` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerInfo {
  /// Consumer name.
  pub name: Vec<u8>,
  /// Number of pending entries owned by the consumer.
  pub pending: u64,
  /// Milliseconds since the last attempted interaction.
  pub idle_ms: u64,
  /// Milliseconds since the last successful interaction, or
  /// [`CONSUMER_INACTIVE_NONE`] when the consumer never delivered an entry.
  pub inactive_ms: u64,
}

/// One `XPENDING` summary row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerPending {
  /// Consumer name.
  pub name: Vec<u8>,
  /// Pending entries owned by the consumer.
  pub cnt: u64,
}

/// Summary returned by `XPENDING` without a range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingSummary {
  /// Total pending entries.
  pub cnt: u64,
  /// Smallest pending identifier.
  pub min_id: Option<StreamId>,
  /// Largest pending identifier.
  pub max_id: Option<StreamId>,
  /// Per-consumer pending counts.
  pub consumer_pending_li: Vec<ConsumerPending>,
}

/// One extended `XPENDING` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingEntry {
  /// Pending identifier.
  pub id: StreamId,
  /// Consumer currently owning the entry.
  pub consumer: Vec<u8>,
  /// Milliseconds since the last delivery.
  pub idle_ms: u64,
  /// Delivery counter.
  pub delivery_cnt: u64,
}

/// Extended `XPENDING` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingRangeCfg {
  /// Minimum idle time filter.
  pub idle_ms: Option<u64>,
  /// Inclusive or exclusive lower identifier.
  pub start: IdBound,
  /// Inclusive or exclusive upper identifier.
  pub end: IdBound,
  /// Maximum number of rows.
  pub count: usize,
  /// Optional consumer filter.
  pub consumer: Option<Vec<u8>>,
}

/// Options of `XCLAIM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XClaimCfg {
  /// Minimum idle time a pending entry must have before it can be claimed.
  pub min_idle_ms: u64,
  /// Reset the idle time relative to now.
  pub idle_ms: Option<u64>,
  /// Set the absolute last-delivery time.
  pub time_ms: Option<u64>,
  /// Set the delivery counter instead of incrementing it.
  pub retry_count: Option<u64>,
  /// Create a pending row for an identifier that is not pending yet.
  pub force: bool,
  /// Return identifiers only, without entry payloads.
  pub justid: bool,
  /// Optionally advance the group last-delivered identifier.
  pub last_id: Option<StreamId>,
}

/// One entry returned by `XCLAIM` or `XAUTOCLAIM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClaimedEntry {
  /// Claimed identifier.
  pub id: StreamId,
  /// Entry payload, absent under `JUSTID` or when the entry was deleted.
  pub entry: Option<StreamEntry>,
}

/// Options of `XAUTOCLAIM`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XAutoClaimCfg {
  /// Maximum number of claimed entries.
  pub count: usize,
  /// Minimum idle time a pending entry must have before it can be claimed.
  pub min_idle_ms: u64,
  /// Return identifiers only, without entry payloads.
  pub justid: bool,
}

/// Result of `XAUTOCLAIM`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XAutoClaimOutcome {
  /// Cursor to resume the next scan from.
  pub next_start: StreamId,
  /// Claimed entries in identifier order.
  pub entry_li: Vec<ClaimedEntry>,
  /// Identifiers removed from the pending list because their entry is gone.
  pub deleted_id_li: Vec<StreamId>,
}

/// Options of `XREAD`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XReadCfg {
  /// Maximum entries returned per key.
  pub count: Option<usize>,
  /// Optional client deadline; zero blocks forever.
  pub block: Option<Duration>,
}

/// Options of `XREADGROUP`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct XReadGroupCfg {
  /// Maximum entries returned per key.
  pub count: Option<usize>,
  /// Optional client deadline; zero blocks forever.
  pub block: Option<Duration>,
  /// Skip pending-entry creation, `NOACK`.
  pub noack: bool,
}

/// Group metadata row.
///
/// The row carries the independent version of every consumer PEL index, so
/// `XGROUP DESTROY` and stream deletion can hand every consumer version to the
/// shared GC queue without scanning the consumer rows one by one.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GroupMeta {
  /// Version owning every consumer, pending and index row of this group.
  pub version: u64,
  /// Last delivered identifier.
  pub last_id: StreamId,
  /// Number of entries read by the group.
  pub entries_read: i64,
  /// Number of pending entries owned by the group.
  pub pel_cnt: u64,
  /// Number of consumers.
  pub consumer_cnt: u64,
  /// Version owning the PEL index rows of every live consumer.
  pub consumer_version_li: Vec<u64>,
  /// Bucket page owning this row; zero for the head row.
  pub page: u32,
  /// Highest collision page recorded by the head row.
  pub bucket_cnt: u32,
}

impl GroupMeta {
  /// Serializes the group row together with its stored name.
  pub(crate) fn encode_named(&self, name: &[u8]) -> Result<Vec<u8>> {
    let body = self.encode()?;
    encode_bucket_record(name, &body)
  }

  /// Serializes the group row body.
  pub(crate) fn encode(&self) -> Result<Vec<u8>> {
    let wire = GroupMetaWire {
      version: U64::new(self.version),
      last_ms: U64::new(self.last_id.ms),
      last_seq: U64::new(self.last_id.seq),
      entries_read: I64::new(self.entries_read),
      pel_cnt: U64::new(self.pel_cnt),
      consumer_cnt: U64::new(self.consumer_cnt),
    };
    let cnt = u32::try_from(self.consumer_version_li.len()).map_err(|_| Error::BadCount)?;
    let mut out = Vec::with_capacity(GROUP_META_LEN + 4 + self.consumer_version_li.len() * 8);
    out.extend_from_slice(wire.as_bytes());
    out.extend_from_slice(U32::new(cnt).as_bytes());
    for version in &self.consumer_version_li {
      out.extend_from_slice(U64::new(*version).as_bytes());
    }
    Ok(out)
  }

  /// Reads one group row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let (wire, rest) = GroupMetaWire::ref_from_prefix(raw).map_err(|_| Error::CorruptStream)?;
    let (cnt_wire, version_raw) = U32::ref_from_prefix(rest).map_err(|_| Error::CorruptStream)?;
    let want = usize::try_from(cnt_wire.get())
      .map_err(|_| Error::CorruptStream)?
      .checked_mul(8)
      .ok_or(Error::CorruptStream)?;
    if version_raw.len() != want {
      return Err(Error::CorruptStream);
    }
    let (chunk_li, rest) = version_raw.as_chunks::<8>();
    if !rest.is_empty() {
      return Err(Error::CorruptStream);
    }
    let mut consumer_version_li = Vec::with_capacity(chunk_li.len());
    for chunk in chunk_li {
      consumer_version_li.push(
        U64::read_from_bytes(chunk)
          .map_err(|_| Error::CorruptStream)?
          .get(),
      );
    }
    Ok(Self {
      version: wire.version.get(),
      last_id: StreamId::new(wire.last_ms.get(), wire.last_seq.get()),
      entries_read: wire.entries_read.get(),
      pel_cnt: wire.pel_cnt.get(),
      consumer_cnt: wire.consumer_cnt.get(),
      consumer_version_li,
      page: 0,
      bucket_cnt: 0,
    })
  }
}

/// Consumer metadata row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ConsumerMeta {
  /// Version owning the PEL index rows of this consumer.
  pub version: u64,
  /// Last attempted interaction.
  pub seen_ms: u64,
  /// Last successful interaction, or [`CONSUMER_INACTIVE_NONE`].
  pub active_ms: u64,
  /// Number of pending entries owned by the consumer.
  pub pel_cnt: u64,
  /// Bucket page owning this row; [`crate::stream_key::NAME_PAGE_NONE`] when
  /// not inserted yet.
  pub page: u32,
  /// Highest collision page recorded by the head row.
  pub bucket_cnt: u32,
}

impl ConsumerMeta {
  /// Serializes the consumer row together with its stored name.
  pub(crate) fn encode_named(&self, name: &[u8]) -> Result<Vec<u8>> {
    encode_bucket_record(name, &self.encode())
  }

  /// Serializes the consumer row body.
  pub(crate) fn encode(&self) -> [u8; CONSUMER_META_LEN] {
    let wire = ConsumerMetaWire {
      version: U64::new(self.version),
      seen_ms: U64::new(self.seen_ms),
      active_ms: U64::new(self.active_ms),
      pel_cnt: U64::new(self.pel_cnt),
    };
    let mut out = [0_u8; CONSUMER_META_LEN];
    out.copy_from_slice(wire.as_bytes());
    out
  }

  /// Reads one consumer row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let (wire, rest) = ConsumerMetaWire::ref_from_prefix(raw).map_err(|_| Error::CorruptStream)?;
    if !rest.is_empty() {
      return Err(Error::CorruptStream);
    }
    Ok(Self {
      version: wire.version.get(),
      seen_ms: wire.seen_ms.get(),
      active_ms: wire.active_ms.get(),
      pel_cnt: wire.pel_cnt.get(),
      page: 0,
      bucket_cnt: 0,
    })
  }
}

/// One group-wide pending entry row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PendingMeta {
  /// Consumer currently owning the entry.
  pub consumer: Vec<u8>,
  /// PEL index version of the owning consumer at write time.
  pub consumer_version: u64,
  /// Last delivery time.
  pub delivery_ms: u64,
  /// Delivery counter.
  pub delivery_cnt: u64,
}

impl PendingMeta {
  /// Serializes the pending row.
  pub(crate) fn encode(&self) -> Result<Vec<u8>> {
    let len = u32::try_from(self.consumer.len()).map_err(|_| Error::BadOption)?;
    let delivery = PendingDelivery {
      delivery_ms: U64::new(self.delivery_ms),
      delivery_cnt: U64::new(self.delivery_cnt),
      consumer_version: U64::new(self.consumer_version),
    };
    let capacity = size_of::<PendingLen>() + self.consumer.len() + size_of::<PendingDelivery>();
    let mut out = Vec::with_capacity(capacity);
    out.extend_from_slice(PendingLen { len: U32::new(len) }.as_bytes());
    out.extend_from_slice(&self.consumer);
    out.extend_from_slice(delivery.as_bytes());
    Ok(out)
  }

  /// Reads one pending row.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    let (head, body) = PendingLen::ref_from_prefix(raw).map_err(|_| Error::CorruptStream)?;
    let len = usize::try_from(head.len.get()).map_err(|_| Error::CorruptStream)?;
    let consumer = body.get(..len).ok_or(Error::CorruptStream)?.to_vec();
    let tail = body.get(len..).ok_or(Error::CorruptStream)?;
    let (delivery, rest) =
      PendingDelivery::ref_from_prefix(tail).map_err(|_| Error::CorruptStream)?;
    if !rest.is_empty() {
      return Err(Error::CorruptStream);
    }
    Ok(Self {
      consumer,
      consumer_version: delivery.consumer_version.get(),
      delivery_ms: delivery.delivery_ms.get(),
      delivery_cnt: delivery.delivery_cnt.get(),
    })
  }
}

/// Encodes one identifier into its ordered 16-byte payload.
#[inline]
pub(crate) fn encode_id(id: StreamId) -> [u8; STREAM_ID_LEN] {
  let wire = StreamIdWire {
    ms: U64::new(id.ms),
    seq: U64::new(id.seq),
  };
  let mut out = [0_u8; STREAM_ID_LEN];
  out.copy_from_slice(wire.as_bytes());
  out
}

/// Saturates an unsigned counter into the signed wire representation.
pub(crate) fn saturate_i64(value: u64) -> i64 {
  if value > i64::MAX.unsigned_abs() {
    i64::MAX
  } else {
    value as i64
  }
}

/// Bounds one count argument against the configured ceiling.
pub(crate) fn check_count(count: Option<usize>, max: usize) -> Result<usize> {
  let limit = match count {
    Some(count) => count,
    None => max,
  };
  if limit > max {
    return Err(Error::BadCount);
  }
  Ok(limit)
}

/// Deduplicates one identifier sequence while preserving its order.
pub(crate) fn unique_id_li(id_li: &[StreamId]) -> Vec<StreamId> {
  let mut seen = HashSet::with_capacity(id_li.len());
  let mut out = Vec::with_capacity(id_li.len());
  for id in id_li {
    if seen.insert(*id) {
      out.push(*id);
    }
  }
  out
}

/// Deduplicates one identifier sequence up to a configured item budget.
///
/// Stops as soon as the unique count would exceed `max`, so a rejecting
/// command never builds the full over-limit set.
pub(crate) fn unique_id_li_bounded(id_li: &[StreamId], max: usize) -> Result<Vec<StreamId>> {
  let cap = id_li.len().min(max.saturating_add(1));
  let mut seen = HashSet::with_capacity(cap);
  let mut out = Vec::with_capacity(cap);
  for id in id_li {
    if seen.insert(*id) {
      if out.len() >= max {
        return Err(Error::BadCount);
      }
      out.push(*id);
    }
  }
  Ok(out)
}

/// Accumulates one signed pending-count delta per consumer.
pub(crate) fn add_consumer_delta(delta: &mut HashMap<Vec<u8>, i64>, consumer: &[u8], value: i64) {
  let slot = delta.entry(consumer.to_vec()).or_insert(0);
  *slot = slot.saturating_add(value);
}

fn parse_u64(raw: &[u8]) -> Result<u64> {
  anydb_base::parse_u64(raw).ok_or(Error::InvalidId)
}
