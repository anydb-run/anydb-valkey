//! Row layout and incremental member access of external JSON documents.
//!
//! Large top-level objects keep one `SubTag::Index` row per top-level member:
//! the row payload is `b'K'` followed by the UTF-8 member name and the value is
//! a standalone JSONB document. The metadata extension byte selects this
//! object layout or the blob layout, which stores non-object documents as
//! fixed 64 KiB chunks under a `b'B'` prefix and a big-endian chunk index.
//!
//! Point-fetching a member row by name and updating only changed member rows
//! keeps partial reads and writes proportional to the touched member instead
//! of the complete document, and leaves unchanged rows in place under the same
//! container version so partial edits no longer queue a new version for GC.

use core::{cmp::Ordering, str::from_utf8};

use anydb_base::{Datum, JsonbDoc, JsonbRef, OrgId, jsonb_build_object};
use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashSet, HashSetExt};

use crate::{
  Error, PhysDb, Result, SubTag, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{PROBE_ROW_MAX, STRING_CHUNK_BYTES, sub_key, version_end},
  store::View,
};

/// Metadata extension tag of a chunked JSON top-level object.
const JSON_LAYOUT_OBJECT: u8 = 0;
/// Metadata extension tag of a chunked JSON array or scalar.
const JSON_LAYOUT_BLOB: u8 = 1;
/// Row payload prefix of one top-level object member.
pub const JSON_ROW_MEMBER_PREFIX: u8 = b'K';
/// Row payload prefix of one blob chunk.
pub const JSON_ROW_BLOB_PREFIX: u8 = b'B';
/// Largest top-level object member count representable by a JSONB object.
const JSON_MEMBER_MAX: u32 = (1 << 30) - 1;

/// Physical row layout of one chunked JSON document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JsonLayout {
  /// Top-level object stored as one row per top-level member.
  Object {
    /// Number of top-level members stored in the object rows.
    member_cnt: u32,
  },
  /// Non-object document stored as ordered fixed-size blob chunks.
  Blob,
}

impl JsonLayout {
  /// Metadata extension bytes carrying this layout.
  #[must_use]
  pub fn ext_header(self) -> Vec<u8> {
    match self {
      Self::Object { member_cnt } => {
        let mut out = Vec::with_capacity(5);
        out.push(JSON_LAYOUT_OBJECT);
        out.extend_from_slice(&member_cnt.to_be_bytes());
        out
      }
      Self::Blob => vec![JSON_LAYOUT_BLOB],
    }
  }

  /// Expected top-level member count of the object layout.
  #[inline]
  #[must_use]
  pub const fn member_cnt(self) -> Option<u32> {
    match self {
      Self::Object { member_cnt } => Some(member_cnt),
      Self::Blob => None,
    }
  }
}

/// Decodes the layout carried by chunked JSON metadata.
///
/// # Errors
///
/// Returns [`Error::CorruptMeta`] when the extension bytes are not a valid
/// layout header.
pub fn json_layout_of(meta: &ValkeyMeta) -> Result<JsonLayout> {
  match meta.ext_header.as_slice() {
    [JSON_LAYOUT_OBJECT, b0, b1, b2, b3] => {
      let member_cnt = u32::from_be_bytes([*b0, *b1, *b2, *b3]);
      if member_cnt > JSON_MEMBER_MAX {
        return Err(Error::CorruptMeta);
      }
      Ok(JsonLayout::Object { member_cnt })
    }
    [JSON_LAYOUT_BLOB] => Ok(JsonLayout::Blob),
    _ => Err(Error::CorruptMeta),
  }
}

/// Builds the storage row key of one top-level object member.
#[must_use]
pub fn json_member_row_key(org_id: OrgId, phys: PhysDb, version: u64, name: &str) -> Vec<u8> {
  let mut payload = Vec::with_capacity(1 + name.len());
  payload.push(JSON_ROW_MEMBER_PREFIX);
  payload.extend_from_slice(name.as_bytes());
  sub_key(org_id, phys, version, SubTag::Index, &payload)
}

/// Builds the storage row key of one blob chunk.
#[must_use]
pub fn json_blob_row_key(org_id: OrgId, phys: PhysDb, version: u64, idx: u32) -> Vec<u8> {
  let mut payload = Vec::with_capacity(5);
  payload.push(JSON_ROW_BLOB_PREFIX);
  payload.extend_from_slice(&idx.to_be_bytes());
  sub_key(org_id, phys, version, SubTag::Index, &payload)
}

/// Borrowed JSON row payload and value bytes.
pub type JsonRow<'a> = (&'a [u8], &'a [u8]);

/// Decodes the member name from one object member row payload.
#[must_use]
pub fn json_row_member_name(payload: &[u8]) -> Option<&str> {
  let rest = payload.strip_prefix(&[JSON_ROW_MEMBER_PREFIX])?;
  from_utf8(rest).ok()
}

/// Decodes the chunk index from one blob chunk row payload.
#[must_use]
pub fn json_row_blob_idx(payload: &[u8]) -> Option<u32> {
  let rest = payload.strip_prefix(&[JSON_ROW_BLOB_PREFIX])?;
  let raw: [u8; 4] = rest.try_into().ok()?;
  Some(u32::from_be_bytes(raw))
}

/// Rebuilds one external JSON document from ordered row payload/value pairs.
///
/// For [`JsonLayout::Object`] every row payload starts with
/// [`JSON_ROW_MEMBER_PREFIX`] and carries a UTF-8 member name; the value is a
/// standalone JSONB document. For [`JsonLayout::Blob`] every payload starts
/// with [`JSON_ROW_BLOB_PREFIX`] and carries one big-endian chunk index.
///
/// # Errors
///
/// Rejects a mismatched layout, missing or duplicate member/chunk, invalid
/// JSONB value, or a rebuilt length that differs from `exact_len`.
pub fn json_rows_to_doc(
  layout: JsonLayout,
  exact_len: i64,
  row_li: &[JsonRow<'_>],
) -> Result<JsonbDoc> {
  match layout {
    JsonLayout::Object { member_cnt } => {
      let expect_cnt = usize::try_from(member_cnt).map_err(|_| Error::CorruptMeta)?;
      if row_li.len() != expect_cnt {
        return Err(Error::CorruptChunk);
      }
      let mut pair_li = Vec::with_capacity(row_li.len());
      for (payload, value) in row_li {
        let name = json_row_member_name(payload).ok_or(Error::CorruptChunk)?;
        let view = JsonbRef::from_bytes(value).ok_or(Error::CorruptChunk)?;
        pair_li.push((name, Datum::Jsonb(view)));
      }
      let doc = jsonb_build_object(&pair_li)?;
      if doc.as_ref().object_len() != Some(expect_cnt) {
        return Err(Error::CorruptChunk);
      }
      let expect = usize::try_from(exact_len).map_err(|_| Error::CorruptMeta)?;
      if doc.as_bytes().len() != expect {
        return Err(Error::CorruptChunk);
      }
      Ok(doc)
    }
    JsonLayout::Blob => {
      let len = usize::try_from(exact_len).map_err(|_| Error::CorruptMeta)?;
      if len == 0 {
        return Err(Error::CorruptMeta);
      }
      let total = len.div_ceil(STRING_CHUNK_BYTES);
      if row_li.len() != total {
        return Err(Error::CorruptChunk);
      }
      let mut chunk_li: Vec<(u32, &[u8])> = Vec::with_capacity(row_li.len());
      for (payload, value) in row_li {
        let idx = json_row_blob_idx(payload).ok_or(Error::CorruptChunk)?;
        chunk_li.push((idx, *value));
      }
      chunk_li.sort_by_key(|(idx, _)| *idx);
      let mut bytes = Vec::with_capacity(len);
      for (idx, (chunk_idx, chunk)) in chunk_li.into_iter().enumerate() {
        if usize::try_from(chunk_idx).ok() != Some(idx) {
          return Err(Error::CorruptChunk);
        }
        let expected = if idx + 1 == total {
          len - idx * STRING_CHUNK_BYTES
        } else {
          STRING_CHUNK_BYTES
        };
        if chunk.len() != expected {
          return Err(Error::CorruptChunk);
        }
        bytes.extend_from_slice(chunk);
      }
      JsonbDoc::from_vec(bytes).ok_or(Error::CorruptChunk)
    }
  }
}

/// Builds the storage row key of one top-level object member.
#[must_use]
fn member_key(org_id: OrgId, phys: PhysDb, version: u64, name: &str) -> Vec<u8> {
  json_member_row_key(org_id, phys, version, name)
}

/// Builds the storage row key of one blob chunk.
#[must_use]
fn blob_chunk_key(org_id: OrgId, phys: PhysDb, version: u64, idx: u32) -> Vec<u8> {
  json_blob_row_key(org_id, phys, version, idx)
}

/// Appends one put mutation per top-level member of a chunked object.
pub(super) fn push_object_rows(
  doc: &JsonbDoc,
  version: u64,
  org_id: OrgId,
  phys: PhysDb,
  mutation_li: &mut Vec<MutationEntry>,
) -> Result<()> {
  let view = doc.as_ref();
  let count = view.object_len().ok_or(Error::CorruptChunk)?;
  let mut buf = Vec::new();
  for idx in 0..count {
    let (name, value) = view.object_pair(idx).ok_or(Error::CorruptChunk)?;
    buf.clear();
    value.write_root_bin(&mut buf);
    let row_key = member_key(org_id, phys, version, name);
    mutation_li.push(MutationEntry::put(&row_key, &buf));
  }
  Ok(())
}

/// Appends one put mutation per 64 KiB blob chunk.
pub(super) fn push_blob_rows(
  bytes: &[u8],
  version: u64,
  org_id: OrgId,
  phys: PhysDb,
  mutation_li: &mut Vec<MutationEntry>,
) -> Result<()> {
  for (idx, chunk) in bytes.chunks(STRING_CHUNK_BYTES).enumerate() {
    let idx = u32::try_from(idx).map_err(|_| Error::TooLarge)?;
    let row_key = blob_chunk_key(org_id, phys, version, idx);
    mutation_li.push(MutationEntry::put(&row_key, chunk));
  }
  Ok(())
}

/// Appends only the member row mutations that differ between two objects.
///
/// Both documents must be top-level objects in canonical JSONB key order. A
/// removed member deletes its row, a changed or new member replaces its row,
/// and an unchanged member leaves the existing row untouched.
pub(super) fn push_member_diff(
  old_doc: &JsonbDoc,
  new_doc: &JsonbDoc,
  version: u64,
  org_id: OrgId,
  phys: PhysDb,
  mutation_li: &mut Vec<MutationEntry>,
) -> Result<()> {
  let old_view = old_doc.as_ref();
  let new_view = new_doc.as_ref();
  let old_cnt = old_view.object_len().ok_or(Error::CorruptChunk)?;
  let new_cnt = new_view.object_len().ok_or(Error::CorruptChunk)?;
  let mut old_idx = 0_usize;
  let mut new_idx = 0_usize;
  let mut old_buf = Vec::new();
  let mut new_buf = Vec::new();
  while old_idx < old_cnt || new_idx < new_cnt {
    let old_pair = if old_idx < old_cnt {
      Some(old_view.object_pair(old_idx).ok_or(Error::CorruptChunk)?)
    } else {
      None
    };
    let new_pair = if new_idx < new_cnt {
      Some(new_view.object_pair(new_idx).ok_or(Error::CorruptChunk)?)
    } else {
      None
    };
    let order = match (old_pair, new_pair) {
      (Some((old_key, _)), Some((new_key, _))) => cmp_key(old_key, new_key),
      (Some(_), None) => Ordering::Less,
      (None, Some(_)) => Ordering::Greater,
      (None, None) => break,
    };
    match order {
      Ordering::Less => {
        let (name, _) = old_pair.ok_or(Error::CorruptChunk)?;
        let row_key = member_key(org_id, phys, version, name);
        mutation_li.push(MutationEntry::delete(&row_key));
        old_idx = old_idx.saturating_add(1);
      }
      Ordering::Greater => {
        let (name, value) = new_pair.ok_or(Error::CorruptChunk)?;
        new_buf.clear();
        value.write_root_bin(&mut new_buf);
        let row_key = member_key(org_id, phys, version, name);
        mutation_li.push(MutationEntry::put(&row_key, &new_buf));
        new_idx = new_idx.saturating_add(1);
      }
      Ordering::Equal => {
        let (name, old_val) = old_pair.ok_or(Error::CorruptChunk)?;
        let (_, new_val) = new_pair.ok_or(Error::CorruptChunk)?;
        old_buf.clear();
        old_val.write_root_bin(&mut old_buf);
        new_buf.clear();
        new_val.write_root_bin(&mut new_buf);
        if old_buf != new_buf {
          let row_key = member_key(org_id, phys, version, name);
          mutation_li.push(MutationEntry::put(&row_key, &new_buf));
        }
        old_idx = old_idx.saturating_add(1);
        new_idx = new_idx.saturating_add(1);
      }
    }
  }
  Ok(())
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Decodes one complete inline or chunked JSON document.
  pub(crate) async fn read_json_doc(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<JsonbDoc> {
    if meta.kind != ValkeyType::Json {
      return Err(Error::WrongType);
    }
    match meta.encoding_tag() {
      super::JSON_ENC_INLINE => inline_doc(meta),
      super::JSON_ENC_CHUNKED => match json_layout_of(meta)? {
        JsonLayout::Object { member_cnt } => {
          let raw_li = self.read_member_li(view, meta.version).await?;
          if raw_li.len() != usize::try_from(member_cnt).map_err(|_| Error::CorruptMeta)? {
            return Err(Error::CorruptChunk);
          }
          build_object(&raw_li, Some(meta.exact_len))
        }
        JsonLayout::Blob => self.read_blob_doc(view, meta).await,
      },
      _ => Err(Error::CorruptMeta),
    }
  }

  /// Decodes one document narrowed to the listed top-level object members.
  ///
  /// Only an external top-level object with a non-empty selection is served
  /// from point reads of the requested member rows; inline and non-object
  /// documents return their complete form so the caller never loses a match.
  pub(super) async fn read_json_top_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    top_key_li: &[&str],
  ) -> Result<JsonbDoc> {
    if meta.kind != ValkeyType::Json {
      return Err(Error::WrongType);
    }
    if meta.encoding_tag() == super::JSON_ENC_CHUNKED
      && !top_key_li.is_empty()
      && matches!(json_layout_of(meta)?, JsonLayout::Object { .. })
    {
      return self
        .read_top_member_doc(view, meta.version, top_key_li)
        .await;
    }
    self.read_json_doc(view, meta).await
  }

  /// Reads every top-level member row of one version.
  async fn read_member_li(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<Vec<(String, Vec<u8>)>> {
    let phys = self.phys_db.get();
    let base = sub_key(self.org_id, phys, version, SubTag::Index, b"");
    let end = version_end(self.org_id, phys, version);
    let page_max = u32::try_from(PROBE_ROW_MAX).map_err(|_| Error::TooLarge)?;
    let mut begin = base.clone();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &begin, &end, page_max).await?;
      let fetched_cnt = pair_li.len();
      let next_begin = pair_li
        .last()
        .map(|(key, _)| key_successor(key))
        .filter(|next| next.as_slice() < end.as_slice());
      for (row_key, row_value) in pair_li {
        let Some(payload) = row_key.strip_prefix(base.as_slice()) else {
          continue;
        };
        if payload.first().copied() != Some(JSON_ROW_MEMBER_PREFIX) {
          return Err(Error::CorruptChunk);
        }
        let name = from_utf8(&payload[1..]).map_err(|_| Error::CorruptChunk)?;
        out.push((name.to_owned(), row_value));
      }
      if fetched_cnt < usize::try_from(page_max).unwrap_or(usize::MAX) {
        break;
      }
      let Some(next) = next_begin else {
        break;
      };
      begin = next;
    }
    Ok(out)
  }

  /// Reads only the requested member rows and builds a partial root object.
  async fn read_top_member_doc(
    &self,
    view: &View<'_, B>,
    version: u64,
    top_key_li: &[&str],
  ) -> Result<JsonbDoc> {
    let phys = self.phys_db.get();
    let mut seen = HashSet::with_capacity(top_key_li.len());
    let mut name_li = Vec::with_capacity(top_key_li.len());
    let mut key_li = Vec::with_capacity(top_key_li.len());
    for name in top_key_li {
      if seen.insert(*name) {
        name_li.push(*name);
        key_li.push(member_key(self.org_id, phys, version, name));
      }
    }
    let value_li = self.view_get_li(view, key_li).await?;
    let mut raw_li = Vec::new();
    for (name, slot) in name_li.into_iter().zip(value_li) {
      if let Some(value) = slot {
        raw_li.push((name.to_owned(), value));
      }
    }
    build_object(&raw_li, None)
  }

  /// Reads every chunk of a non-object blob document.
  async fn read_blob_doc(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<JsonbDoc> {
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    if len == 0 {
      return Err(Error::CorruptMeta);
    }
    let total = len.div_ceil(STRING_CHUNK_BYTES);
    let phys = self.phys_db.get();
    let key_li: Vec<Vec<u8>> = (0..total)
      .map(|idx| {
        let idx = u32::try_from(idx).map_err(|_| Error::TooLarge)?;
        Ok(blob_chunk_key(self.org_id, phys, meta.version, idx))
      })
      .collect::<Result<_>>()?;
    let value_li = self.view_get_li(view, key_li).await?;
    let mut bytes = Vec::with_capacity(len);
    for (idx, slot) in value_li.into_iter().enumerate() {
      let expected = if idx + 1 == total {
        len - idx * STRING_CHUNK_BYTES
      } else {
        STRING_CHUNK_BYTES
      };
      let chunk = slot.ok_or(Error::CorruptChunk)?;
      if chunk.len() != expected {
        return Err(Error::CorruptChunk);
      }
      bytes.extend_from_slice(&chunk);
    }
    JsonbDoc::from_vec(bytes).ok_or(Error::CorruptChunk)
  }
}

/// Decodes an inline JSON document carried by metadata.
fn inline_doc(meta: &ValkeyMeta) -> Result<JsonbDoc> {
  let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
  if len != meta.ext_header.len() {
    return Err(Error::CorruptMeta);
  }
  JsonbDoc::from_vec(meta.ext_header.clone()).ok_or(Error::CorruptChunk)
}

/// Builds one canonical top-level JSONB object from member rows.
fn build_object(raw_li: &[(String, Vec<u8>)], exact_len: Option<i64>) -> Result<JsonbDoc> {
  let mut pair_li = Vec::with_capacity(raw_li.len());
  for (name, value) in raw_li {
    let view = JsonbRef::from_bytes(value).ok_or(Error::CorruptChunk)?;
    pair_li.push((name.as_str(), Datum::Jsonb(view)));
  }
  let doc = jsonb_build_object(&pair_li)?;
  if let Some(len) = exact_len {
    let expect = usize::try_from(len).map_err(|_| Error::CorruptMeta)?;
    if doc.as_bytes().len() != expect {
      return Err(Error::CorruptChunk);
    }
  }
  Ok(doc)
}

/// Orders object keys by the canonical JSONB `(length, bytes)` rule.
fn cmp_key(left: &str, right: &str) -> Ordering {
  left
    .len()
    .cmp(&right.len())
    .then_with(|| left.as_bytes().cmp(right.as_bytes()))
}

/// Computes the smallest byte string strictly greater than `key`.
fn key_successor(key: &[u8]) -> Vec<u8> {
  let mut out = key.to_vec();
  for idx in (0..out.len()).rev() {
    if out[idx] != u8::MAX {
      out[idx] += 1;
      out.truncate(idx + 1);
      return out;
    }
  }
  out.push(0);
  out
}
