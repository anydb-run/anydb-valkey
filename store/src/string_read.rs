//! Chunk row readers of one external string version.
//!
//! A chunked string stores only non-zero 64 KiB chunks. These readers expand a
//! missing chunk to zero bytes, so the logical value is exact while a value with
//! one far non-zero byte stays sparse.

use anydb_kv::KvClient;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  key::{KeyValue, STRING_CHUNK_BYTES, chunk_end, chunk_key, chunk_start},
  store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Reads and validates every chunk of one external string version.
  pub(crate) async fn read_chunked_view(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<u8>> {
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    // A chunked value is legal for any non-empty length; the chunk count comes
    // from `exact_len` alone, so a single-chunk value is valid even when it fits
    // the inline budget of a differently configured engine.
    if len == 0 {
      return Err(Error::CorruptMeta);
    }
    let total_chunk = len.div_ceil(STRING_CHUNK_BYTES);
    let begin = chunk_start(self.org_id, self.phys_db.get(), meta.version);
    let end = chunk_end(self.org_id, self.phys_db.get(), meta.version);
    let pair_li = self
      .view_scan(
        view,
        &begin,
        &end,
        u32::try_from(total_chunk).map_err(|_| Error::TooLarge)?,
      )
      .await?;
    self.collect_chunk_li(meta, pair_li, 0, total_chunk)
  }

  /// Reads the overlapping chunks of one external string range.
  pub(crate) async fn read_chunk_slice_view(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    begin: usize,
    last: usize,
  ) -> Result<Vec<u8>> {
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    if last >= len {
      return Err(Error::CorruptMeta);
    }
    let first_idx = begin / STRING_CHUNK_BYTES;
    let last_idx = last / STRING_CHUNK_BYTES;
    let chunk_cnt = last_idx - first_idx + 1;
    let first_key = chunk_key(
      self.org_id,
      self.phys_db.get(),
      meta.version,
      u32::try_from(first_idx).map_err(|_| Error::TooLarge)?,
    );
    let end = chunk_end(self.org_id, self.phys_db.get(), meta.version);
    let pair_li = self
      .view_scan(
        view,
        &first_key,
        &end,
        u32::try_from(chunk_cnt).map_err(|_| Error::TooLarge)?,
      )
      .await?;
    let out = self.collect_chunk_li(meta, pair_li, first_idx, chunk_cnt)?;
    let off = begin - first_idx * STRING_CHUNK_BYTES;
    let end_off = last - first_idx * STRING_CHUNK_BYTES;
    out
      .get(off..=end_off)
      .map(<[u8]>::to_vec)
      .ok_or(Error::CorruptChunk)
  }

  /// Validates and concatenates a chunk sequence, synthesising zero gaps.
  fn collect_chunk_li(
    &self,
    meta: &ValkeyMeta,
    pair_li: Vec<KeyValue>,
    first_idx: usize,
    chunk_cnt: usize,
  ) -> Result<Vec<u8>> {
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let total_chunk = len.div_ceil(STRING_CHUNK_BYTES);
    if chunk_cnt == 0
      || first_idx
        .checked_add(chunk_cnt)
        .is_none_or(|end| end > total_chunk)
    {
      return Err(Error::CorruptChunk);
    }
    let first_key = chunk_key(
      self.org_id,
      self.phys_db.get(),
      meta.version,
      u32::try_from(first_idx).map_err(|_| Error::TooLarge)?,
    );
    let base_len = first_key.len() - 4;
    let mut out = Vec::with_capacity(chunk_cnt.saturating_mul(STRING_CHUNK_BYTES));
    let mut pair_iter = pair_li.into_iter().peekable();
    for position in 0..chunk_cnt {
      let idx = first_idx + position;
      let expected = if idx + 1 == total_chunk {
        len - idx * STRING_CHUNK_BYTES
      } else {
        STRING_CHUNK_BYTES
      };
      let row_idx = pair_iter.peek().and_then(|(key, _)| {
        key
          .strip_prefix(first_key.get(..base_len)?)
          .and_then(|raw| <[u8; 4]>::try_from(raw).ok())
          .map(u32::from_be_bytes)
      });
      if row_idx.is_some_and(|row| usize::try_from(row).ok() == Some(idx)) {
        let (key, value) = pair_iter.next().ok_or(Error::CorruptChunk)?;
        if key.len() != first_key.len() {
          return Err(Error::CorruptChunk);
        }
        if value.len() != expected {
          return Err(Error::CorruptChunk);
        }
        out.extend_from_slice(&value);
      } else {
        out.resize(out.len() + expected, 0);
      }
    }
    if pair_iter.next().is_some() {
      return Err(Error::CorruptChunk);
    }
    Ok(out)
  }
}
