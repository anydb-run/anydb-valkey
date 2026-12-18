//! Conversion between queue stream snapshots and the RDB stream record model.
//!
//! The RDB record keeps entries as listpack blobs so a `DUMP` payload stays
//! byte-compatible with the snapshot writer. This module encodes live entries
//! into those blobs and decodes them back into the queue restore form, keeping
//! the validation shared by `DUMP`, `RESTORE` and replication.

use core::str::from_utf8;

use anydb_valkey_queue::{
  StreamEntry as QueueStreamEntry, StreamId as QueueStreamId, StreamRestore, StreamRestoreConsumer,
  StreamRestoreGroup, StreamRestorePending, StreamSnapshot,
};
use itoa::Buffer;

use super::decode::PREALLOC_CAP;
use crate::{
  error::{Error, Result},
  rdb::{
    StreamConsumer, StreamGroup, StreamId, StreamListpack, StreamPending, StreamRecord,
    decode_stream_listpack,
  },
};

/// Soft byte bound of one stream listpack.
const STREAM_LISTPACK_BYTES: usize = 4096;
/// Largest number of entries of one stream listpack.
const STREAM_LISTPACK_ITEM_MAX: usize = 256;

/// Builds the RDB stream record of one queue snapshot.
///
/// # Errors
///
/// Rejects an entry with an empty or odd field list and an identifier delta
/// that overflows a signed listpack element.
pub fn stream_record_of(snap: &StreamSnapshot) -> Result<StreamRecord> {
  let listpack_li = encode_listpack_li(&snap.entry_li)?;
  let group_li = snap
    .group_li
    .iter()
    .map(|group| StreamGroup {
      name: group.name.clone(),
      last_id: rdb_id(group.last_id),
      entries_read: u64::try_from(group.entries_read).unwrap_or_default(),
      pending_li: group
        .pending_li
        .iter()
        .map(|pending| StreamPending {
          id: rdb_id(pending.id),
          delivery_time_ms: pending.delivery_time_ms,
          delivery_count: pending.delivery_count,
        })
        .collect(),
      consumer_li: group
        .consumer_li
        .iter()
        .map(|consumer| StreamConsumer {
          name: consumer.name.clone(),
          seen_time_ms: consumer.seen_time_ms,
          active_time_ms: consumer.active_time_ms,
          pel_id_li: consumer.pel_id_li.iter().copied().map(rdb_id).collect(),
        })
        .collect(),
    })
    .collect();
  Ok(StreamRecord {
    listpack_li,
    length: snap.length,
    last_id: rdb_id(snap.last_id),
    first_id: rdb_id(snap.first_id),
    max_deleted_id: rdb_id(snap.max_deleted_id),
    entries_added: snap.entries_added,
    group_li,
  })
}

/// Decodes and validates one RDB stream record into the queue restore form.
///
/// # Errors
///
/// Rejects malformed listpacks, a length that disagrees with the decoded
/// entries, out-of-order identifiers and inconsistent group pending lists.
pub fn stream_restore_of(record: &StreamRecord) -> Result<StreamRestore> {
  // The declared length is untrusted, so only a bounded hint is preallocated
  // and the vector grows with the entries actually decoded from listpacks.
  let cap = usize::try_from(record.length)
    .unwrap_or(usize::MAX)
    .min(PREALLOC_CAP);
  let mut entry_li = Vec::with_capacity(cap);
  for listpack in &record.listpack_li {
    for entry in decode_stream_listpack(&listpack.id, &listpack.body)? {
      entry_li.push(QueueStreamEntry {
        id: queue_id(entry.id),
        field_li: entry.field_li,
        deleted: false,
      });
    }
  }
  let group_li = record
    .group_li
    .iter()
    .map(|group| StreamRestoreGroup {
      name: group.name.clone(),
      last_id: queue_id(group.last_id),
      entries_read: group.entries_read,
      pending_li: group
        .pending_li
        .iter()
        .map(|pending| StreamRestorePending {
          id: queue_id(pending.id),
          delivery_time_ms: pending.delivery_time_ms,
          delivery_count: pending.delivery_count,
        })
        .collect(),
      consumer_li: group
        .consumer_li
        .iter()
        .map(|consumer| StreamRestoreConsumer {
          name: consumer.name.clone(),
          seen_time_ms: consumer.seen_time_ms,
          active_time_ms: consumer.active_time_ms,
          pel_id_li: consumer.pel_id_li.iter().copied().map(queue_id).collect(),
        })
        .collect(),
    })
    .collect();
  let snap = StreamRestore {
    entry_li,
    length: record.length,
    last_id: queue_id(record.last_id),
    max_deleted_id: queue_id(record.max_deleted_id),
    entries_added: record.entries_added,
    group_li,
  };
  snap.validate().map_err(|_| Error::Corrupt)?;
  Ok(snap)
}

/// Converts one queue identifier into the RDB model form.
#[inline]
fn rdb_id(id: QueueStreamId) -> StreamId {
  StreamId::new(id.ms, id.seq)
}

/// Converts one RDB identifier into the queue model form.
#[inline]
fn queue_id(id: StreamId) -> QueueStreamId {
  QueueStreamId::new(id.ms, id.seq)
}

/// Encodes stream entries into the listpack radix-tree nodes of an RDB record.
///
/// Every node keeps a bounded byte size. Entries are written in stream order
/// and always use the non-shared field form, which every Valkey reader accepts.
fn encode_listpack_li(entry_li: &[QueueStreamEntry]) -> Result<Vec<StreamListpack>> {
  let mut out = Vec::new();
  let mut start = 0_usize;
  while start < entry_li.len() {
    let primary = entry_li[start].id;
    let mut end = start + 1;
    let mut byte_cnt = 0_usize;
    while end < entry_li.len()
      && end - start < STREAM_LISTPACK_ITEM_MAX
      && byte_cnt < STREAM_LISTPACK_BYTES
    {
      byte_cnt += entry_size(&entry_li[end]);
      end += 1;
    }
    let body = encode_listpack(&entry_li[start..end], primary)?;
    out.push(StreamListpack {
      id: StreamId::new(primary.ms, primary.seq).to_wire(),
      body,
    });
    start = end;
  }
  Ok(out)
}

/// Approximate encoded byte size of one stream entry.
fn entry_size(entry: &QueueStreamEntry) -> usize {
  entry
    .field_li
    .iter()
    .fold(16_usize, |acc, item| acc.saturating_add(item.len() + 5))
}

/// Encodes one stream listpack body.
fn encode_listpack(entry_li: &[QueueStreamEntry], primary: QueueStreamId) -> Result<Vec<u8>> {
  let mut elem_li: Vec<Vec<u8>> = Vec::with_capacity(entry_li.len().saturating_mul(4) + 8);
  elem_li.push(int_text(stream_idx(entry_li.len())?));
  elem_li.push(int_text(0));
  elem_li.push(int_text(0));
  elem_li.push(int_text(0));
  for entry in entry_li {
    if entry.field_li.is_empty() || !entry.field_li.len().is_multiple_of(2) {
      return Err(Error::Corrupt);
    }
    let ms_delta = i64::try_from(entry.id.ms.checked_sub(primary.ms).ok_or(Error::Corrupt)?)
      .map_err(|_| Error::Corrupt)?;
    let seq_delta = i64::try_from(
      entry
        .id
        .seq
        .checked_sub(primary.seq)
        .ok_or(Error::Corrupt)?,
    )
    .map_err(|_| Error::Corrupt)?;
    elem_li.push(int_text(0));
    elem_li.push(int_text(ms_delta));
    elem_li.push(int_text(seq_delta));
    let field_cnt = stream_idx(entry.field_li.len() / 2)?;
    elem_li.push(int_text(field_cnt));
    for item in &entry.field_li {
      elem_li.push(item.clone());
    }
    // Every element of this entry, including the trailing reverse counter.
    elem_li.push(int_text(stream_idx(
      entry.field_li.len().saturating_add(4),
    )?));
  }
  listpack_body(&elem_li)
}

/// Converts one bounded container count into an RDB integer element.
fn stream_idx(value: usize) -> Result<i64> {
  i64::try_from(value).map_err(|_| Error::Corrupt)
}

/// Encodes one stream listpack body from already split elements.
fn listpack_body(elem_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let mut body = vec![0_u8; 6];
  for elem in elem_li {
    push_element(&mut body, elem);
  }
  body.push(0xFF);
  let total = u32::try_from(body.len()).map_err(|_| Error::Corrupt)?;
  body[..4].copy_from_slice(&total.to_le_bytes());
  let cnt = u16::try_from(elem_li.len()).map_err(|_| Error::Corrupt)?;
  body[4..6].copy_from_slice(&cnt.to_le_bytes());
  Ok(body)
}

/// Appends one listpack element with its reverse-traversal length.
fn push_element(body: &mut Vec<u8>, raw: &[u8]) {
  let start = body.len();
  match parse_i64(raw) {
    Some(value) => push_int(body, value),
    None => push_str(body, raw),
  }
  let len = body.len() - start;
  push_backlen(body, len);
}

/// Appends one listpack integer element.
fn push_int(body: &mut Vec<u8>, value: i64) {
  if (0..=127).contains(&value) {
    body.push(value as u8);
  } else if (-4096..=4095).contains(&value) {
    let raw = value & 0x1FFF;
    body.push(0xC0 | ((raw >> 8) as u8 & 0x1F));
    body.push(raw as u8);
  } else if i16::try_from(value).is_ok() {
    body.push(0xF1);
    body.extend_from_slice(&(value as i16).to_le_bytes());
  } else if (-8_388_608..=8_388_607).contains(&value) {
    let bytes = (value as i32).to_le_bytes();
    body.push(0xF2);
    body.extend_from_slice(&bytes[..3]);
  } else if i32::try_from(value).is_ok() {
    body.push(0xF3);
    body.extend_from_slice(&(value as i32).to_le_bytes());
  } else {
    body.push(0xF4);
    body.extend_from_slice(&value.to_le_bytes());
  }
}

/// Appends one listpack string element.
fn push_str(body: &mut Vec<u8>, raw: &[u8]) {
  let len = raw.len();
  if len <= 63 {
    body.push(0x80 | len as u8);
  } else if len <= 4095 {
    body.push(0xE0 | ((len >> 8) as u8 & 0x0F));
    body.push(len as u8);
  } else {
    body.push(0xF0);
    body.extend_from_slice(&(len as u32).to_le_bytes());
  }
  body.extend_from_slice(raw);
}

/// Appends the reverse-traversal width of one encoded element.
fn push_backlen(body: &mut Vec<u8>, len: usize) {
  let mut value = len as u64;
  let mut group_li = [0_u8; 5];
  let mut cnt = 0_usize;
  while value > 0 {
    group_li[cnt] = (value & 0x7F) as u8;
    value >>= 7;
    cnt += 1;
  }
  if cnt == 0 {
    body.push(0);
    return;
  }
  for (index, group) in (0..cnt).rev().enumerate() {
    let byte = group_li[group];
    body.push(if index == 0 { byte } else { byte | 0x80 });
  }
}

/// Renders one integer as decimal bytes for the element split.
fn int_text(value: i64) -> Vec<u8> {
  let mut buf = Buffer::new();
  buf.format(value).as_bytes().to_vec()
}

/// Parses one decimal integer element.
fn parse_i64(raw: &[u8]) -> Option<i64> {
  from_utf8(raw).ok()?.parse::<i64>().ok()
}
