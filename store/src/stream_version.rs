//! Version references of stream consumer-group rows.
//!
//! A stream keeps its group metadata and consumer metadata under the stream
//! version, while every group pending list and every consumer pending index
//! owns an independent version interval. Group and consumer metadata values
//! carry their original name bytes behind a fixed record head, so relocation
//! preserves the name and bucket page count without inspecting the key.
//! A cross-database move or copy relocates those intervals onto fresh
//! versions, so this module reads and rewrites the fixed version references
//! without depending on the queue crate.

use core::mem::size_of;

use anydb_kv::KvClient;
use ihash::HashMap;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I64, U32, U64},
};

use crate::{Error, Result, ValkeyStore, key::group_range, phys_db::PhysDb, store::View};

/// Rows read per page while scanning one stream group family.
const GROUP_SCAN_PAGE: u32 = 256;
/// Version byte of one named metadata record value.
const META_RECORD_VERSION: u8 = 1;
/// Fixed head width of one named metadata record value.
const META_RECORD_HEAD_LEN: usize = 5;
/// Byte width of the short name locator embedded in bucket keys.
const BUCKET_HASH_LEN: usize = 2;
/// Byte width of the collision page embedded in bucket keys.
const BUCKET_PAGE_LEN: usize = 4;

/// Payload tag of one group metadata row.
pub const GROUP_META_TAG: u8 = b'M';
/// Payload tag of one consumer metadata row.
pub const CONSUMER_META_TAG: u8 = b'C';
/// Payload tag of one stream segment descriptor row.
pub const STREAM_SEGMENT_TAG: u8 = b'S';
/// Encoded byte width of one stream segment descriptor value.
pub const STREAM_SEGMENT_ROW_LEN: usize = 32;

/// Fixed head of one group metadata value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct GroupMetaHead {
  version: U64,
  last_ms: U64,
  last_seq: U64,
  entries_read: I64,
  pel_cnt: U64,
  consumer_cnt: U64,
}

/// Fixed head of one consumer metadata value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ConsumerMetaHead {
  version: U64,
  seen_ms: U64,
  active_ms: U64,
  pel_cnt: U64,
}

/// Fixed consumer-name length prefix of one pending value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PendingLen {
  len: U32,
}

/// Fixed delivery tail of one pending value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct PendingDelivery {
  delivery_ms: U64,
  delivery_cnt: U64,
  consumer_version: U64,
}

/// Independent versions owned by one relocated stream.
#[derive(Debug, Clone, Default)]
pub struct StreamVersionPlan {
  /// Old group pending-list version to its relocated version.
  pub group_map: HashMap<u64, u64>,
  /// Old consumer pending-index version to its relocated version.
  pub consumer_map: HashMap<u64, u64>,
  /// Old stream entry-segment version to its relocated version.
  pub segment_map: HashMap<u64, u64>,
}

impl StreamVersionPlan {
  /// Every relocated version, used to reclaim a failed copy.
  #[must_use]
  pub fn relocated_li(&self) -> Vec<u64> {
    let mut out =
      Vec::with_capacity(self.group_map.len() + self.consumer_map.len() + self.segment_map.len());
    out.extend(self.group_map.values().copied());
    out.extend(self.consumer_map.values().copied());
    out.extend(self.segment_map.values().copied());
    out
  }

  /// Relocated consumer version of one old version.
  #[must_use]
  pub(crate) fn consumer_version(&self, old: u64) -> Option<u64> {
    self.consumer_map.get(&old).copied()
  }

  /// Relocated entry-segment version of one old segment version.
  pub(crate) fn segment_version(&self, old: u64) -> Option<u64> {
    self.segment_map.get(&old).copied()
  }
}

/// Reads the group version and consumer versions of one group metadata value.
pub fn group_meta_version_li(raw: &[u8]) -> Result<(u64, Vec<u64>)> {
  let body = split_meta_record(raw)?.body;
  let (head, rest) = GroupMetaHead::ref_from_prefix(body).map_err(|_| Error::CorruptMeta)?;
  let (cnt, version_raw) = U32::ref_from_prefix(rest).map_err(|_| Error::CorruptMeta)?;
  let want = usize::try_from(cnt.get())
    .map_err(|_| Error::CorruptMeta)?
    .checked_mul(8)
    .ok_or(Error::CorruptMeta)?;
  if version_raw.len() != want {
    return Err(Error::CorruptMeta);
  }
  let mut consumer_version_li = Vec::with_capacity(want / 8);
  for chunk in version_raw.as_chunks::<8>().0 {
    let version = U64::read_from_bytes(chunk).map_err(|_| Error::CorruptMeta)?;
    consumer_version_li.push(version.get());
  }
  Ok((head.version.get(), consumer_version_li))
}

/// Reads the pending-index version of one consumer metadata value.
pub fn consumer_meta_version(raw: &[u8]) -> Result<u64> {
  // Exact-length decoding rejects a row with appended bytes instead of
  // silently reading only its fixed head.
  let body = split_meta_record(raw)?.body;
  let head = ConsumerMetaHead::read_from_bytes(body).map_err(|_| Error::CorruptMeta)?;
  Ok(head.version.get())
}

/// Rewrites the version references of one group metadata value.
pub(crate) fn group_meta_relocate(
  raw: &[u8],
  new_version: u64,
  plan: &StreamVersionPlan,
) -> Result<Vec<u8>> {
  let record = split_meta_record(raw)?;
  let (name, body) = (record.name, record.body);
  let (head, rest) = GroupMetaHead::ref_from_prefix(body).map_err(|_| Error::CorruptMeta)?;
  let (cnt, version_raw) = U32::ref_from_prefix(rest).map_err(|_| Error::CorruptMeta)?;
  let want = usize::try_from(cnt.get())
    .map_err(|_| Error::CorruptMeta)?
    .checked_mul(8)
    .ok_or(Error::CorruptMeta)?;
  if version_raw.len() != want {
    return Err(Error::CorruptMeta);
  }
  let rebuilt = GroupMetaHead {
    version: U64::new(new_version),
    last_ms: head.last_ms,
    last_seq: head.last_seq,
    entries_read: head.entries_read,
    pel_cnt: head.pel_cnt,
    consumer_cnt: head.consumer_cnt,
  };
  let mut out = Vec::with_capacity(body.len());
  out.extend_from_slice(rebuilt.as_bytes());
  out.extend_from_slice(cnt.as_bytes());
  for chunk in version_raw.as_chunks::<8>().0 {
    let version = U64::read_from_bytes(chunk).map_err(|_| Error::CorruptMeta)?;
    let old = version.get();
    // A consumer without a pending index keeps version zero.
    let mapped = if old == 0 {
      0
    } else {
      plan.consumer_version(old).ok_or(Error::CorruptMeta)?
    };
    out.extend_from_slice(U64::new(mapped).as_bytes());
  }
  encode_meta_record(name, &out)
}

/// Rewrites the pending-index version of one consumer metadata value.
pub(crate) fn consumer_meta_relocate(raw: &[u8], new_version: u64) -> Result<Vec<u8>> {
  let record = split_meta_record(raw)?;
  let (name, body) = (record.name, record.body);
  let head = ConsumerMetaHead::read_from_bytes(body).map_err(|_| Error::CorruptMeta)?;
  let rebuilt = ConsumerMetaHead {
    version: U64::new(new_version),
    seen_ms: head.seen_ms,
    active_ms: head.active_ms,
    pel_cnt: head.pel_cnt,
  };
  encode_meta_record(name, rebuilt.as_bytes())
}

/// Rewrites the owning consumer version of one pending value.
///
/// A tombstone whose consumer no longer exists keeps its recorded version: its
/// consumer index was already reclaimed, so it stays invisible after the move.
pub(crate) fn pending_relocate(raw: &[u8], plan: &StreamVersionPlan) -> Result<Vec<u8>> {
  let (head, body) = PendingLen::ref_from_prefix(raw).map_err(|_| Error::CorruptMeta)?;
  let len = usize::try_from(head.len.get()).map_err(|_| Error::CorruptMeta)?;
  let want = len
    .checked_add(size_of::<PendingDelivery>())
    .ok_or(Error::CorruptMeta)?;
  // The value is exactly one length prefix, the consumer name and one fixed
  // delivery tail; appended bytes are corruption, not a second payload.
  if body.len() != want {
    return Err(Error::CorruptMeta);
  }
  let (consumer, tail) = body.split_at(len);
  let delivery = PendingDelivery::read_from_bytes(tail).map_err(|_| Error::CorruptMeta)?;
  let old = delivery.consumer_version.get();
  let mapped = match plan.consumer_version(old) {
    Some(version) => version,
    None => old,
  };
  let rebuilt = PendingDelivery {
    delivery_ms: delivery.delivery_ms,
    delivery_cnt: delivery.delivery_cnt,
    consumer_version: U64::new(mapped),
  };
  let mut out = Vec::with_capacity(4 + len + size_of::<PendingDelivery>());
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(consumer);
  out.extend_from_slice(rebuilt.as_bytes());
  Ok(out)
}

/// Borrowed parts of one named metadata record value.
struct MetaRecord<'a> {
  /// Original group or consumer name bytes.
  name: &'a [u8],
  /// Fixed metadata wire body.
  body: &'a [u8],
}

/// Splits one named metadata record into name and body bytes.
fn split_meta_record(raw: &[u8]) -> Result<MetaRecord<'_>> {
  if raw.first() != Some(&META_RECORD_VERSION) {
    return Err(Error::CorruptMeta);
  }
  let head = raw.get(1..META_RECORD_HEAD_LEN).ok_or(Error::CorruptMeta)?;
  let len = usize::try_from(
    U32::read_from_bytes(head)
      .map_err(|_| Error::CorruptMeta)?
      .get(),
  )
  .map_err(|_| Error::CorruptMeta)?;
  let name_end = META_RECORD_HEAD_LEN
    .checked_add(len)
    .ok_or(Error::CorruptMeta)?;
  let name = raw
    .get(META_RECORD_HEAD_LEN..name_end)
    .ok_or(Error::CorruptMeta)?;
  let body = raw.get(name_end..).ok_or(Error::CorruptMeta)?;
  Ok(MetaRecord { name, body })
}

/// Encodes one named metadata record preserving its version and name.
fn encode_meta_record(name: &[u8], body: &[u8]) -> Result<Vec<u8>> {
  let len = u32::try_from(name.len()).map_err(|_| Error::CorruptMeta)?;
  let mut out = Vec::with_capacity(META_RECORD_HEAD_LEN + name.len() + body.len());
  out.push(META_RECORD_VERSION);
  out.extend_from_slice(U32::new(len).as_bytes());
  out.extend_from_slice(name);
  out.extend_from_slice(body);
  Ok(out)
}

/// Whether one `G` payload is a bucket extra page-count row.
#[inline]
#[must_use]
pub(crate) fn is_bucket_extra_row(payload: &[u8]) -> bool {
  if payload.len() != 1 + BUCKET_HASH_LEN + BUCKET_PAGE_LEN {
    return false;
  }
  payload
    .get(1 + BUCKET_HASH_LEN..)
    .is_some_and(|tail| tail.iter().all(|byte| *byte == 0))
}

/// Whether one `G` payload is a group metadata row.
#[inline]
#[must_use]
pub(crate) fn is_group_meta_row(payload: &[u8]) -> bool {
  payload.first() == Some(&GROUP_META_TAG) && !is_bucket_extra_row(payload)
}

/// Whether one `G` payload is a consumer metadata row.
#[inline]
#[must_use]
pub(crate) fn is_consumer_meta_row(payload: &[u8]) -> bool {
  payload.first() == Some(&CONSUMER_META_TAG) && !is_bucket_extra_row(payload)
}

/// Whether one `G` payload is a stream segment descriptor row.
#[inline]
#[must_use]
pub(crate) fn is_segment_row(payload: &[u8]) -> bool {
  payload.first() == Some(&STREAM_SEGMENT_TAG)
}

/// Reads the owning version of one segment descriptor value.
pub fn segment_row_version(raw: &[u8]) -> Result<u64> {
  if raw.len() != STREAM_SEGMENT_ROW_LEN {
    return Err(Error::CorruptMeta);
  }
  let version = raw.get(..8).ok_or(Error::CorruptMeta)?;
  let bytes: [u8; 8] = version.try_into().map_err(|_| Error::CorruptMeta)?;
  Ok(u64::from_be_bytes(bytes))
}

/// Rewrites the owning version of one segment descriptor value.
pub(crate) fn segment_row_relocate(raw: &[u8], new_version: u64) -> Result<Vec<u8>> {
  if raw.len() != STREAM_SEGMENT_ROW_LEN {
    return Err(Error::CorruptMeta);
  }
  let mut out = raw.to_vec();
  let header = out.get_mut(..8).ok_or(Error::CorruptMeta)?;
  header.copy_from_slice(&new_version.to_be_bytes());
  Ok(out)
}

/// Scans the `G` family of one stream version through `view`.
pub(crate) async fn scan_group_family<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  view: &View<'_, B>,
  phys: PhysDb,
  version: u64,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let (begin, end) = group_range(store.org_id(), phys, version);
  let mut cursor = begin;
  let mut out = Vec::new();
  loop {
    let pair_li = store
      .view_scan_phys(view, phys, &cursor, &end, GROUP_SCAN_PAGE)
      .await?;
    if pair_li.is_empty() {
      break;
    }
    let page_len = pair_li.len();
    for (key, value) in pair_li {
      cursor = key.clone();
      cursor.push(0);
      out.push((key, value));
    }
    if page_len < GROUP_SCAN_PAGE as usize {
      break;
    }
  }
  Ok(out)
}
