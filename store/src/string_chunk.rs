//! Bounded in-place string span writes over 64 KiB chunk rows.
//!
//! `APPEND`, `SETRANGE`, `SETBIT` and `BITFIELD` only touch the chunks their
//! byte span overlaps, so extending a 512 MiB value never rewrites the whole
//! value. A cold value that fits the configured inline bound is updated inline
//! in its metadata row instead of being promoted to external rows. All-zero
//! chunks are not stored; readers synthesise them, which keeps a far non-zero
//! byte sparse.

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{STRING_CHUNK_BYTES, STRING_MAX_BYTES, chunk_end, chunk_key},
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE},
  store::View,
};

/// One byte span written into a string value.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SpanWrite<'a> {
  /// User key of the container.
  pub key: &'a [u8],
  /// Metadata observed by the transaction, or `None` for a new key.
  pub old: Option<&'a ValkeyMeta>,
  /// Container version, reused in place or freshly allocated.
  pub version: u64,
  /// First byte written.
  pub offset: usize,
  /// Bytes written at `offset`.
  pub value: &'a [u8],
  /// Absolute expiry deadline, or zero when persistent.
  pub expire_at_ms: u64,
}

/// Bounded chunk scan window.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ChunkScan {
  /// First chunk index.
  pub first: u32,
  /// Last chunk index.
  pub last: u32,
  /// Rows read per page.
  pub page: u32,
}

/// Writes `value` at `offset`, extending the value with zero bytes as needed.
///
/// The returned length is the new logical byte length. Only the chunks that
/// overlap the span are rewritten; every other row is left untouched.
pub(crate) async fn write_span<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  view: &View<'_, B>,
  span: SpanWrite<'_>,
  mutation_li: &mut Vec<MutationEntry>,
) -> Result<usize> {
  let old_len = match span.old {
    Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?,
    None => 0,
  };
  if span.value.is_empty() {
    return Ok(old_len);
  }
  let end = span
    .offset
    .checked_add(span.value.len())
    .ok_or(Error::TooLarge)?;
  if end > STRING_MAX_BYTES {
    return Err(Error::TooLarge);
  }
  let new_len = old_len.max(end);
  if store.inline_fit(new_len) {
    let mut bytes = match span.old {
      Some(meta) => store.read_value_view(view, meta).await?,
      None => Vec::new(),
    };
    bytes.resize(new_len, 0);
    bytes
      .get_mut(span.offset..end)
      .ok_or(Error::CorruptChunk)?
      .copy_from_slice(span.value);
    // Moving a chunked value back into the metadata row leaves the old chunk
    // rows unreachable. They share this value's version, so a later growth of
    // the same version would read them as stale data; delete them here.
    if span
      .old
      .is_some_and(|meta| meta.encoding_tag() == STRING_ENC_CHUNKED)
    {
      for idx in 0..old_len.div_ceil(STRING_CHUNK_BYTES) {
        let idx_u32 = u32::try_from(idx).map_err(|_| Error::TooLarge)?;
        let row_key = chunk_key(store.org_id, store.phys_db.get(), span.version, idx_u32);
        mutation_li.push(MutationEntry::delete(&row_key));
      }
    }
    push_inline(
      store,
      span.key,
      span.version,
      span.expire_at_ms,
      &bytes,
      mutation_li,
    )?;
    return Ok(new_len);
  }
  let total_chunk = new_len.div_ceil(STRING_CHUNK_BYTES);
  let first = span.offset / STRING_CHUNK_BYTES;
  let last = (end - 1) / STRING_CHUNK_BYTES;
  let mut dirty_li = Vec::with_capacity(last - first + 1);
  for idx in first..=last {
    dirty_li.push(idx);
  }
  let old_inline = span
    .old
    .is_some_and(|meta| meta.encoding_tag() != STRING_ENC_CHUNKED);
  if old_inline && !dirty_li.contains(&0) {
    dirty_li.push(0);
  }
  // A partial old tail must be padded when the value grows beyond it, because
  // only the final chunk of a chunked string may be shorter than 64 KiB.
  if new_len > old_len && old_len > 0 && !old_len.is_multiple_of(STRING_CHUNK_BYTES) {
    let tail = old_len.div_ceil(STRING_CHUNK_BYTES) - 1;
    if !dirty_li.contains(&tail) {
      dirty_li.push(tail);
    }
  }
  dirty_li.sort_unstable();
  dirty_li.dedup();
  let mut existing_li = HashMap::with_capacity(dirty_li.len());
  let want_chunk_li: Vec<u32> = dirty_li
    .iter()
    .map(|idx| u32::try_from(*idx).map_err(|_| Error::TooLarge))
    .collect::<Result<_>>()?;
  let key_li: Vec<Vec<u8>> = want_chunk_li
    .iter()
    .map(|idx| chunk_key(store.org_id, store.phys_db.get(), span.version, *idx))
    .collect();
  let value_li = store.view_get_li(view, key_li).await?;
  for (idx, raw) in want_chunk_li.iter().zip(value_li) {
    if let Some(raw) = raw {
      existing_li.insert(*idx, raw);
    }
  }
  let inline_seed = if old_inline {
    match span.old {
      Some(meta) => Some(store.read_value_view(view, meta).await?),
      None => None,
    }
  } else {
    None
  };
  for idx in dirty_li {
    let idx_u32 = u32::try_from(idx).map_err(|_| Error::TooLarge)?;
    let chunk_len = if idx + 1 == total_chunk {
      new_len - idx * STRING_CHUNK_BYTES
    } else {
      STRING_CHUNK_BYTES
    };
    let mut chunk = existing_li.remove(&idx_u32).unwrap_or_default();
    if chunk.is_empty()
      && idx == 0
      && let Some(seed) = &inline_seed
    {
      chunk.extend_from_slice(seed);
    }
    chunk.resize(chunk_len, 0);
    if chunk.len() > chunk_len {
      chunk.truncate(chunk_len);
    }
    let chunk_begin = idx * STRING_CHUNK_BYTES;
    let dst_begin = span.offset.saturating_sub(chunk_begin);
    let dst_end = (end - chunk_begin).min(chunk_len);
    if dst_begin < dst_end {
      let src_begin = chunk_begin.saturating_sub(span.offset);
      let src_end = src_begin + (dst_end - dst_begin);
      let src = span
        .value
        .get(src_begin..src_end)
        .ok_or(Error::CorruptChunk)?;
      chunk
        .get_mut(dst_begin..dst_end)
        .ok_or(Error::CorruptChunk)?
        .copy_from_slice(src);
    }
    let row_key = chunk_key(store.org_id, store.phys_db.get(), span.version, idx_u32);
    if chunk.iter().all(|byte| *byte == 0) {
      mutation_li.push(MutationEntry::delete(&row_key));
    } else {
      mutation_li.push(MutationEntry::put(&row_key, &chunk));
    }
  }
  let meta = ValkeyMeta {
    kind: ValkeyType::String,
    version: span.version,
    expire_at_ms: span.expire_at_ms,
    encoding: STRING_ENC_CHUNKED,
    len_mode: 0,
    exact_len: i64::try_from(new_len).map_err(|_| Error::TooLarge)?,
    ext_header: Vec::new(),
  };
  store.push_meta(span.key, &meta, mutation_li)?;
  Ok(new_len)
}

fn push_inline<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  key: &[u8],
  version: u64,
  expire_at_ms: u64,
  bytes: &[u8],
  mutation_li: &mut Vec<MutationEntry>,
) -> Result<()> {
  let meta = ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms,
    encoding: STRING_ENC_INLINE,
    len_mode: 0,
    exact_len: i64::try_from(bytes.len()).map_err(|_| Error::TooLarge)?,
    ext_header: bytes.to_vec(),
  };
  store.push_meta(key, &meta, mutation_li)
}

/// Iterates the stored chunks of one external string version in index order.
///
/// Scanning starts at `scan.first` and stops after `scan.last`, so a bounded bit
/// range never walks the rest of a 512 MiB value. Each page is bounded and the
/// visitor returns `false` to stop early. A missing chunk is skipped; the caller
/// treats it as zero bytes.
pub(crate) async fn scan_chunk<B: KvClient + 'static, F>(
  store: &ValkeyStore<B>,
  view: &View<'_, B>,
  meta: &ValkeyMeta,
  scan: ChunkScan,
  mut visit: F,
) -> Result<()>
where
  F: FnMut(u32, &[u8]) -> Result<bool>,
{
  let begin = chunk_key(store.org_id, store.phys_db.get(), meta.version, scan.first);
  let end = chunk_end(store.org_id, store.phys_db.get(), meta.version);
  let prefix_len = begin.len() - 4;
  let mut cursor = begin;
  'page: loop {
    let pair_li = store.view_scan(view, &cursor, &end, scan.page).await?;
    if pair_li.is_empty() {
      break;
    }
    let page_len = pair_li.len();
    for (key, value) in pair_li {
      let raw = key.get(prefix_len..).ok_or(Error::CorruptChunk)?;
      let idx_raw: [u8; 4] = raw.try_into().map_err(|_| Error::CorruptChunk)?;
      let idx = u32::from_be_bytes(idx_raw);
      if idx > scan.last {
        break 'page;
      }
      cursor = key;
      cursor.push(0);
      if !visit(idx, &value)? {
        break 'page;
      }
    }
    if page_len < scan.page as usize {
      break;
    }
  }
  Ok(())
}
