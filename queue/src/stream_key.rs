//! Physical key layout of stream entries, consumer groups and pending lists.
//!
//! Entries share the versioned `D` data family keyed by their ordered
//! identifier. Group and consumer metadata live in fixed-width hash buckets
//! keyed by a short name locator and collision page, while the original name
//! bytes are stored only inside the metadata value for exact identity checks.
//! Pending rows are organized by the isolated group or consumer version, one
//! category tag and the ordered identifier, so their key length never depends
//! on a group or consumer name.

use anydb_base::{OrgId, cpu, prefix_end_or_empty, xxh3_64};
use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::{
  ByteRange, PhysDb, STREAM_SEGMENT_TAG, SubTag, ValkeyStore, View, hash_data_end, sub_key,
};

use crate::{
  error::{Error, Result},
  stream::{IdBound, STREAM_ID_LEN, StreamId, encode_id},
};

/// Tag of one group metadata bucket row.
pub(crate) const GROUP_META_TAG: u8 = b'M';
/// Exclusive end tag of the group metadata family.
pub(crate) const GROUP_META_END_TAG: u8 = b'N';
/// Tag of one consumer metadata bucket row.
pub(crate) const GROUP_CONSUMER_TAG: u8 = b'C';
/// Tag of one group-wide pending entry row, ordered by identifier.
pub(crate) const GROUP_PEL_TAG: u8 = b'P';
/// Tag of one consumer-scoped pending entry index row.
pub(crate) const GROUP_CONSUMER_PEL_TAG: u8 = b'U';

/// Byte width of the short name locator embedded in bucket keys.
const NAME_HASH_LEN: usize = 2;
/// Byte width of the collision page embedded in bucket page keys.
const NAME_PAGE_LEN: usize = 4;
/// Version byte of one name bucket metadata record.
pub(crate) const BUCKET_RECORD_VERSION: u8 = 1;
/// Fixed head of one name bucket metadata record: version and name length.
pub(crate) const BUCKET_RECORD_HEAD_LEN: usize = 5;
/// Minimum collision bucket pages read by one lookup scan step.
pub(crate) const NAME_BUCKET_SCAN_PAGE: u32 = 4;
/// Maximum collision bucket pages read by one lookup scan step.
pub(crate) const NAME_BUCKET_SCAN_BATCH_MAX: u32 = 16;
/// Largest collision page one name bucket may allocate.
pub(crate) const NAME_BUCKET_PAGE_MAX: u32 = 64;
/// Sentinel page of a consumer row that has not been inserted yet.
pub(crate) const NAME_PAGE_NONE: u32 = u32::MAX;
// The bucket scan bounds and corruption checks below reuse `Error::BadCount`
// because `error.rs` is outside this card's allowed change scope; a dedicated
// error variant for corrupt or over-limit name buckets can replace these
// returns once `error.rs` may be edited.

/// Borrowed identity of one name bucket under a versioned group family.
#[derive(Debug, Clone, Copy)]
pub(crate) struct BucketRef<'a> {
  /// Org owning the row.
  pub org_id: OrgId,
  /// Physical database owning the row.
  pub phys: PhysDb,
  /// Version owning the bucket rows.
  pub version: u64,
  /// Row family tag.
  pub tag: u8,
  /// Original group or consumer name bytes.
  pub name: &'a [u8],
}

/// Borrowed parts of one bucket record value.
pub(crate) struct BucketRecord<'a> {
  /// Original group or consumer name bytes.
  pub name: &'a [u8],
  /// Fixed metadata wire body.
  pub body: &'a [u8],
}

/// One bucket mutation staged by a name lookup or removal.
pub(crate) struct BucketWrite {
  /// Physical row key.
  pub key: Vec<u8>,
  /// New value, or `None` to delete the row.
  pub value: Option<Vec<u8>>,
}

/// Ordered data key of one stream entry.
pub(crate) fn entry_key(org_id: OrgId, phys: PhysDb, version: u64, id: StreamId) -> Vec<u8> {
  sub_key(org_id, phys, version, SubTag::Data, &encode_id(id))
}

/// Inclusive start of every entry row of one version.
pub(crate) fn entry_low(org_id: OrgId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(org_id, phys, version, SubTag::Data, b"")
}

/// Exclusive end of every entry row of one version.
pub(crate) fn entry_high(org_id: OrgId, phys: PhysDb, version: u64) -> Vec<u8> {
  hash_data_end(org_id, phys, version)
}

/// Prefix shared by every segment descriptor row of one stream version.
pub(crate) fn segment_prefix(org_id: OrgId, phys: PhysDb, version: u64) -> Vec<u8> {
  sub_key(org_id, phys, version, SubTag::Group, &[STREAM_SEGMENT_TAG])
}

/// Inclusive and exclusive bounds of every segment descriptor row.
pub(crate) fn segment_range(org_id: OrgId, phys: PhysDb, version: u64) -> ByteRange {
  let begin = segment_prefix(org_id, phys, version);
  let end = prefix_end_or_empty(&begin);
  (begin, end)
}

/// Ordered descriptor key of one segment anchored at its first identifier.
pub(crate) fn segment_key(org_id: OrgId, phys: PhysDb, version: u64, anchor: StreamId) -> Vec<u8> {
  let mut payload = [0_u8; 1 + STREAM_ID_LEN];
  payload[0] = STREAM_SEGMENT_TAG;
  payload[1..].copy_from_slice(&anchor.encode());
  sub_key(org_id, phys, version, SubTag::Group, &payload)
}

/// Parses the anchor identifier out of one segment descriptor key.
pub(crate) fn segment_anchor_of_key(raw: &[u8], prefix_len: usize) -> Result<StreamId> {
  let payload = raw.get(prefix_len..).ok_or(Error::CorruptStream)?;
  let anchor = payload.get(..STREAM_ID_LEN).ok_or(Error::CorruptStream)?;
  if payload.len() != STREAM_ID_LEN {
    return Err(Error::CorruptStream);
  }
  StreamId::decode(anchor)
}

/// Inclusive lower key of one range endpoint.
pub(crate) fn bound_low(org_id: OrgId, phys: PhysDb, version: u64, bound: IdBound) -> Vec<u8> {
  match bound {
    IdBound::Minus => entry_low(org_id, phys, version),
    IdBound::Plus => entry_high(org_id, phys, version),
    IdBound::Included(id) => entry_key(org_id, phys, version, id),
    IdBound::Excluded(id) => match id.succ() {
      Some(next) => entry_key(org_id, phys, version, next),
      None => entry_high(org_id, phys, version),
    },
  }
}

/// Exclusive upper key of one range endpoint.
pub(crate) fn bound_high(org_id: OrgId, phys: PhysDb, version: u64, bound: IdBound) -> Vec<u8> {
  match bound {
    IdBound::Minus => entry_low(org_id, phys, version),
    IdBound::Plus => entry_high(org_id, phys, version),
    IdBound::Included(id) => match id.succ() {
      Some(next) => entry_key(org_id, phys, version, next),
      None => entry_high(org_id, phys, version),
    },
    IdBound::Excluded(id) => entry_key(org_id, phys, version, id),
  }
}

/// Head key of one group metadata bucket.
pub(crate) fn group_meta_head_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  group: &[u8],
) -> Vec<u8> {
  bucket_head_key(org_id, phys, version, GROUP_META_TAG, group)
}

/// Collision page key of one group metadata bucket.
pub(crate) fn group_meta_page_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  group: &[u8],
  page: u32,
) -> Vec<u8> {
  bucket_page_key(org_id, phys, version, GROUP_META_TAG, group, page)
}

/// Inclusive and exclusive bounds of every group metadata row.
pub(crate) fn group_meta_range(org_id: OrgId, phys: PhysDb, version: u64) -> ByteRange {
  (
    sub_key(org_id, phys, version, SubTag::Group, &[GROUP_META_TAG]),
    sub_key(org_id, phys, version, SubTag::Group, &[GROUP_META_END_TAG]),
  )
}

/// Head key of one consumer metadata bucket under its group version.
pub(crate) fn consumer_head_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  consumer: &[u8],
) -> Vec<u8> {
  bucket_head_key(org_id, phys, version, GROUP_CONSUMER_TAG, consumer)
}

/// Collision page key of one consumer metadata bucket under its group version.
pub(crate) fn consumer_page_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  consumer: &[u8],
  page: u32,
) -> Vec<u8> {
  bucket_page_key(org_id, phys, version, GROUP_CONSUMER_TAG, consumer, page)
}

/// Inclusive and exclusive bounds of every consumer row of one group version.
pub(crate) fn consumer_range(org_id: OrgId, phys: PhysDb, version: u64) -> ByteRange {
  let begin = sub_key(org_id, phys, version, SubTag::Group, &[GROUP_CONSUMER_TAG]);
  let end = prefix_end_or_empty(&begin);
  (begin, end)
}

/// Group-wide pending row key of one identifier under the group version.
pub(crate) fn pel_key(org_id: OrgId, phys: PhysDb, version: u64, id: StreamId) -> Vec<u8> {
  pel_key_with_tag(org_id, phys, version, GROUP_PEL_TAG, id)
}

/// Inclusive and exclusive bounds of every group-wide pending row.
pub(crate) fn pel_range(org_id: OrgId, phys: PhysDb, version: u64) -> ByteRange {
  pel_range_with_tag(org_id, phys, version, GROUP_PEL_TAG)
}

/// Inclusive and exclusive bounds of one group-wide pending range inside an
/// identifier interval.
pub(crate) fn pel_bound_range(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  range: (IdBound, IdBound),
) -> ByteRange {
  pel_bound_range_with_tag(org_id, phys, version, GROUP_PEL_TAG, range)
}

/// Consumer-scoped pending index key of one identifier under its consumer
/// version.
pub(crate) fn consumer_pel_key(org_id: OrgId, phys: PhysDb, version: u64, id: StreamId) -> Vec<u8> {
  pel_key_with_tag(org_id, phys, version, GROUP_CONSUMER_PEL_TAG, id)
}

/// Inclusive and exclusive bounds of one consumer pending index inside an
/// identifier interval.
pub(crate) fn consumer_pel_range(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  range: (IdBound, IdBound),
) -> ByteRange {
  pel_bound_range_with_tag(org_id, phys, version, GROUP_CONSUMER_PEL_TAG, range)
}

/// Inclusive and exclusive bounds of one consumer pending index, optionally
/// starting after one identifier.
pub(crate) fn consumer_pel_range_for(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  after: Option<StreamId>,
) -> ByteRange {
  let (prefix, prefix_end) = pel_range_with_tag(org_id, phys, version, GROUP_CONSUMER_PEL_TAG);
  match after {
    Some(after) => match after.succ() {
      Some(next) => (
        pel_key_with_tag(org_id, phys, version, GROUP_CONSUMER_PEL_TAG, next),
        prefix_end,
      ),
      None => (prefix_end.clone(), prefix_end),
    },
    None => (prefix, prefix_end),
  }
}

/// Parses the identifier suffix of one pending key.
pub(crate) fn id_of_pending_key(raw: &[u8]) -> Result<StreamId> {
  let start = raw
    .len()
    .checked_sub(STREAM_ID_LEN)
    .ok_or(Error::CorruptStream)?;
  StreamId::decode(raw.get(start..).ok_or(Error::CorruptStream)?)
}

/// Splits the fixed head of one bucket record into name and body.
pub(crate) fn bucket_record_head(raw: &[u8]) -> Result<BucketRecord<'_>> {
  if raw.first() != Some(&BUCKET_RECORD_VERSION) {
    return Err(Error::CorruptStream);
  }
  let len = usize::try_from(read_u32(raw, 1)?).map_err(|_| Error::CorruptStream)?;
  let name_end = BUCKET_RECORD_HEAD_LEN
    .checked_add(len)
    .ok_or(Error::CorruptStream)?;
  let name = raw
    .get(BUCKET_RECORD_HEAD_LEN..name_end)
    .ok_or(Error::CorruptStream)?;
  let body = raw.get(name_end..).ok_or(Error::CorruptStream)?;
  Ok(BucketRecord { name, body })
}

/// Encodes one bucket record with its version, name and value body.
pub(crate) fn encode_bucket_record(name: &[u8], body: &[u8]) -> Result<Vec<u8>> {
  let len = u32::try_from(name.len()).map_err(|_| Error::BadOption)?;
  let capacity = BUCKET_RECORD_HEAD_LEN
    .checked_add(name.len())
    .and_then(|total| total.checked_add(body.len()))
    .ok_or(Error::BadOption)?;
  let mut out = Vec::with_capacity(capacity);
  out.push(BUCKET_RECORD_VERSION);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(name);
  out.extend_from_slice(body);
  Ok(out)
}

/// Decodes the extra page count of one bucket head key.
pub(crate) fn bucket_extra_value(raw: Option<&[u8]>) -> Result<u32> {
  match raw {
    None => Ok(0),
    Some(raw) => {
      if raw.len() != NAME_PAGE_LEN {
        return Err(Error::CorruptStream);
      }
      read_u32(raw, 0)
    }
  }
}

/// Whether one scanned bucket key is the extra page-count row.
pub(crate) fn bucket_key_is_extra(raw: &[u8], payload_start: usize, tag: u8) -> Result<bool> {
  let page = bucket_key_page(raw, payload_start, tag)?;
  let payload_len = raw
    .len()
    .checked_sub(payload_start)
    .ok_or(Error::CorruptStream)?;
  Ok(page == 0 && payload_len == 1 + NAME_HASH_LEN + NAME_PAGE_LEN)
}

/// Parses the collision page out of one group or consumer bucket scan key.
pub(crate) fn bucket_key_page(raw: &[u8], payload_start: usize, tag: u8) -> Result<u32> {
  let payload = raw.get(payload_start..).ok_or(Error::CorruptStream)?;
  if payload.first() != Some(&tag) {
    return Err(Error::CorruptStream);
  }
  match payload.len() {
    len if len == 1 + NAME_HASH_LEN => Ok(0),
    len if len == 1 + NAME_HASH_LEN + NAME_PAGE_LEN => read_u32(payload, 1 + NAME_HASH_LEN),
    _ => Err(Error::CorruptStream),
  }
}

/// Finds one name in a collision bucket, paging through its extra rows.
pub(crate) async fn bucket_find<B, T, F>(
  store: &ValkeyStore<B>,
  view: &View<'_, B>,
  bucket: BucketRef<'_>,
  decode: F,
) -> Result<Option<(u32, u32, T)>>
where
  B: KvClient + 'static,
  F: Fn(&[u8]) -> Result<T>,
{
  let head_key = bucket_head_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
  );
  let mut value_li = store.view_get_li(view, vec![head_key.clone()]).await?;
  let Some(head_raw) = value_li.pop().flatten() else {
    return Ok(None);
  };
  let head_record = bucket_record_head(&head_raw)?;
  if head_record.name == bucket.name {
    return Ok(Some((0, 0, decode(head_record.body)?)));
  }
  let extra_key = bucket_extra_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
  );
  let mut extra_li = store.view_get_li(view, vec![extra_key]).await?;
  let extra_raw = extra_li.pop().flatten();
  let head_extra = bucket_extra_value(extra_raw.as_deref())?;
  if head_extra == 0 {
    return Ok(None);
  }
  // Temporary reuse of `BadCount` for bucket corruption until `error.rs` gains
  // a dedicated name-bucket error.
  if head_extra > NAME_BUCKET_PAGE_MAX {
    return Err(Error::BadCount);
  }
  let end = prefix_end_or_empty(&head_key);
  let mut cursor = bucket_page_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
    1,
  );
  let scan_page = bucket_scan_batch(head_extra);
  let page_size = usize::try_from(scan_page).map_err(|_| Error::BadCount)?;
  let max_row = head_extra;
  let mut scanned = 0_u32;
  while cursor < end {
    cpu::checkpoint()?;
    let pair_li = store.view_scan(view, &cursor, &end, scan_page).await?;
    if pair_li.is_empty() {
      break;
    }
    let page_len = pair_li.len();
    let last = pair_li.last().map(|(key, _)| key.clone());
    for (key, raw) in pair_li {
      cpu::checkpoint()?;
      scanned = scanned.checked_add(1).ok_or(Error::BadCount)?;
      if scanned > max_row {
        return Err(Error::BadCount);
      }
      let page = bucket_page_of_key(&key, &head_key)?;
      if page == 0 || page > head_extra {
        return Err(Error::BadCount);
      }
      let record = bucket_record_head(&raw)?;
      if record.name == bucket.name {
        return Ok(Some((page, head_extra, decode(record.body)?)));
      }
    }
    if page_len < page_size {
      break;
    }
    if scanned >= max_row {
      break;
    }
    let Some(mut last) = last else {
      break;
    };
    last.push(0);
    cursor = last;
  }
  Ok(None)
}

/// Allocates the next free page of one name bucket for a new record.
///
/// A missing head takes page zero without extra reads. Existing collision
/// rows are scanned only to verify the name is absent and to reuse holes.
pub(crate) async fn bucket_alloc<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  view: &View<'_, B>,
  bucket: BucketRef<'_>,
) -> Result<(u32, Vec<BucketWrite>)> {
  let head_key = bucket_head_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
  );
  let mut value_li = store.view_get_li(view, vec![head_key.clone()]).await?;
  let Some(head_raw) = value_li.pop().flatten() else {
    return Ok((0, Vec::new()));
  };
  let head_record = bucket_record_head(&head_raw)?;
  if head_record.name == bucket.name {
    return Err(Error::BusyGroup);
  }
  let extra_key = bucket_extra_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
  );
  let mut extra_li = store.view_get_li(view, vec![extra_key.clone()]).await?;
  let extra_raw = extra_li.pop().flatten();
  let extra = bucket_extra_value(extra_raw.as_deref())?;
  // Temporary reuse of `BadCount` for an over-limit or corrupt bucket count;
  // keep the same error shape as `bucket_find` until `error.rs` has a
  // dedicated name-bucket error.
  if extra > NAME_BUCKET_PAGE_MAX {
    return Err(Error::BadCount);
  }
  if extra == 0 {
    return Ok((1, extend_bucket_extra(extra_key, 1)));
  }
  let end = prefix_end_or_empty(&head_key);
  let mut cursor = bucket_page_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
    1,
  );
  let scan_page = bucket_scan_batch(extra);
  let page_size = usize::try_from(scan_page).map_err(|_| Error::BadCount)?;
  let mut want = 1_u32;
  let mut hole = 0_u32;
  let mut scanned = 0_u32;
  while cursor < end {
    cpu::checkpoint()?;
    let pair_li = store.view_scan(view, &cursor, &end, scan_page).await?;
    if pair_li.is_empty() {
      break;
    }
    let page_len = pair_li.len();
    let last = pair_li.last().map(|(key, _)| key.clone());
    for (key, raw) in pair_li {
      cpu::checkpoint()?;
      scanned = scanned.checked_add(1).ok_or(Error::BadCount)?;
      if scanned > extra {
        return Err(Error::BadCount);
      }
      let page = bucket_page_of_key(&key, &head_key)?;
      if page == 0 || page > extra {
        return Err(Error::BadCount);
      }
      let record = bucket_record_head(&raw)?;
      if record.name == bucket.name {
        return Err(Error::BusyGroup);
      }
      if hole == 0 {
        if page == want {
          want = want.checked_add(1).ok_or(Error::BadOption)?;
        } else if page > want {
          hole = want;
        }
      }
    }
    if page_len < page_size {
      break;
    }
    if scanned >= extra {
      break;
    }
    let Some(mut last) = last else {
      break;
    };
    last.push(0);
    cursor = last;
  }
  let page = if hole == 0 { want } else { hole };
  if page > NAME_BUCKET_PAGE_MAX {
    return Err(Error::BadCount);
  }
  if page <= extra {
    return Ok((page, Vec::new()));
  }
  Ok((page, extend_bucket_extra(extra_key, page)))
}

/// Builds the mutations removing one bucket record and compacting its head.
pub(crate) async fn bucket_delete<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  view: &View<'_, B>,
  bucket: BucketRef<'_>,
  page: u32,
) -> Result<Vec<BucketWrite>> {
  let head_key = bucket_head_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
  );
  // Deletion applies the same page ceiling and page/extra consistency checks
  // as `bucket_find` and `bucket_alloc`, so a corrupt row cannot delete an
  // unrelated bucket page or promote a page outside the recorded range.
  let extra_key = bucket_extra_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
  );
  let mut extra_li = store.view_get_li(view, vec![extra_key.clone()]).await?;
  let extra_raw = extra_li.pop().flatten();
  let bucket_extra = bucket_extra_value(extra_raw.as_deref())?;
  // Temporary reuse of `BadCount` for corrupt or over-limit bucket counts
  // until `error.rs` gains a dedicated name-bucket error.
  if bucket_extra > NAME_BUCKET_PAGE_MAX {
    return Err(Error::BadCount);
  }
  if page > NAME_BUCKET_PAGE_MAX || page > bucket_extra {
    return Err(Error::BadCount);
  }
  if page > 0 {
    return Ok(vec![BucketWrite {
      key: bucket_page_key(
        bucket.org_id,
        bucket.phys,
        bucket.version,
        bucket.tag,
        bucket.name,
        page,
      ),
      value: None,
    }]);
  }
  if bucket_extra == 0 {
    return Ok(vec![
      BucketWrite {
        key: head_key,
        value: None,
      },
      BucketWrite {
        key: extra_key,
        value: None,
      },
    ]);
  }
  let end = prefix_end_or_empty(&head_key);
  let cursor = bucket_page_key(
    bucket.org_id,
    bucket.phys,
    bucket.version,
    bucket.tag,
    bucket.name,
    1,
  );
  let pair_li = store.view_scan(view, &cursor, &end, 1).await?;
  let Some((promoted_key, promoted_raw)) = pair_li.into_iter().next() else {
    return Ok(vec![
      BucketWrite {
        key: head_key,
        value: None,
      },
      BucketWrite {
        key: extra_key,
        value: None,
      },
    ]);
  };
  let promoted_page = bucket_page_of_key(&promoted_key, &head_key)?;
  // A promotion outside the recorded page range would move the bucket head
  // onto a foreign or impossible page, so reject it instead of rewriting.
  if promoted_page == 0 || promoted_page > bucket_extra {
    return Err(Error::BadCount);
  }
  Ok(vec![
    BucketWrite {
      key: head_key,
      value: Some(promoted_raw),
    },
    BucketWrite {
      key: bucket_page_key(
        bucket.org_id,
        bucket.phys,
        bucket.version,
        bucket.tag,
        bucket.name,
        promoted_page,
      ),
      value: None,
    },
  ])
}

/// Applies staged bucket mutations to one transaction write batch.
pub(crate) fn push_bucket_write_li(
  mutation_li: &mut Vec<MutationEntry>,
  write_li: Vec<BucketWrite>,
) {
  for write in write_li {
    match write.value {
      Some(value) => mutation_li.push(MutationEntry::put(&write.key, &value)),
      None => mutation_li.push(MutationEntry::delete(&write.key)),
    }
  }
}

fn bucket_head_key(org_id: OrgId, phys: PhysDb, version: u64, tag: u8, name: &[u8]) -> Vec<u8> {
  let mut payload = [0_u8; 1 + NAME_HASH_LEN];
  payload[0] = tag;
  payload[1..].copy_from_slice(&name_hash(name));
  sub_key(org_id, phys, version, SubTag::Group, &payload)
}

fn bucket_page_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  tag: u8,
  name: &[u8],
  page: u32,
) -> Vec<u8> {
  let mut payload = [0_u8; 1 + NAME_HASH_LEN + NAME_PAGE_LEN];
  payload[0] = tag;
  payload[1..1 + NAME_HASH_LEN].copy_from_slice(&name_hash(name));
  payload[1 + NAME_HASH_LEN..].copy_from_slice(&page.to_be_bytes());
  sub_key(org_id, phys, version, SubTag::Group, &payload)
}

fn bucket_extra_key(org_id: OrgId, phys: PhysDb, version: u64, tag: u8, name: &[u8]) -> Vec<u8> {
  bucket_page_key(org_id, phys, version, tag, name, 0)
}

fn bucket_page_of_key(raw: &[u8], head_key: &[u8]) -> Result<u32> {
  if !raw.starts_with(head_key) {
    return Err(Error::CorruptStream);
  }
  let tail = raw.get(head_key.len()..).ok_or(Error::CorruptStream)?;
  if tail.len() != NAME_PAGE_LEN {
    return Err(Error::CorruptStream);
  }
  read_u32(tail, 0)
}

fn extend_bucket_extra(extra_key: Vec<u8>, extra: u32) -> Vec<BucketWrite> {
  vec![BucketWrite {
    key: extra_key,
    value: Some(extra.to_be_bytes().to_vec()),
  }]
}

fn bucket_scan_batch(extra: u32) -> u32 {
  extra.clamp(NAME_BUCKET_SCAN_PAGE, NAME_BUCKET_SCAN_BATCH_MAX)
}

fn name_hash(name: &[u8]) -> [u8; NAME_HASH_LEN] {
  let hash = xxh3_64(name).to_be_bytes();
  [hash[6], hash[7]]
}

fn pel_key_with_tag(org_id: OrgId, phys: PhysDb, version: u64, tag: u8, id: StreamId) -> Vec<u8> {
  let mut payload = [0_u8; 1 + STREAM_ID_LEN];
  payload[0] = tag;
  payload[1..].copy_from_slice(&encode_id(id));
  sub_key(org_id, phys, version, SubTag::Group, &payload)
}

fn pel_range_with_tag(org_id: OrgId, phys: PhysDb, version: u64, tag: u8) -> ByteRange {
  let begin = sub_key(org_id, phys, version, SubTag::Group, &[tag]);
  let end = prefix_end_or_empty(&begin);
  (begin, end)
}

fn pel_bound_range_with_tag(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  tag: u8,
  range: (IdBound, IdBound),
) -> ByteRange {
  let (start, end) = range;
  let (prefix, prefix_end) = pel_range_with_tag(org_id, phys, version, tag);
  let low = pel_endpoint(&prefix, &prefix_end, start, false, |id| {
    pel_key_with_tag(org_id, phys, version, tag, id)
  });
  let high = pel_endpoint(&prefix, &prefix_end, end, true, |id| {
    pel_key_with_tag(org_id, phys, version, tag, id)
  });
  (low, high)
}

fn pel_endpoint(
  prefix: &[u8],
  prefix_end: &[u8],
  bound: IdBound,
  is_high: bool,
  make_key: impl FnOnce(StreamId) -> Vec<u8>,
) -> Vec<u8> {
  match (bound, is_high) {
    (IdBound::Minus, _) => prefix.to_vec(),
    (IdBound::Plus, _) => prefix_end.to_vec(),
    (IdBound::Included(id), false) | (IdBound::Excluded(id), true) => make_key(id),
    (IdBound::Excluded(id), false) | (IdBound::Included(id), true) => match id.succ() {
      Some(next) => make_key(next),
      None => prefix_end.to_vec(),
    },
  }
}

fn read_u32(raw: &[u8], off: usize) -> Result<u32> {
  let end = off.checked_add(4).ok_or(Error::CorruptStream)?;
  let slice = raw.get(off..end).ok_or(Error::CorruptStream)?;
  let bytes: [u8; 4] = slice.try_into().map_err(|_| Error::CorruptStream)?;
  Ok(u32::from_be_bytes(bytes))
}
