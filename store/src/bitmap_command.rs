//! `SETBIT`, `GETBIT`, `BITCOUNT` and `BITPOS` over unified string chunks.
//!
//! A bitmap is a plain string, so `SET`, `GET`, `APPEND` and every bit command
//! read and write the same bytes. Long ranges stream chunk by chunk instead of
//! materialising a 512 MiB value. Bit zero is the most significant bit of the
//! first byte, negative indexes count backwards and a read past the logical
//! length is a zero bit.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  bitmap::{BITMAP_MAX_BITS, BitUnit, bit_mask, bit_range, byte_bit, full_bit_range, set_byte_bit},
  key::STRING_CHUNK_BYTES,
  meta::STRING_ENC_CHUNKED,
  store::View,
  string_chunk::{ChunkScan, SpanWrite, scan_chunk, write_span},
};

/// Bits addressed by one 64 KiB string chunk.
const CHUNK_BITS: u64 = (STRING_CHUNK_BYTES as u64) * 8;
/// Chunk rows read by one streaming page.
const BITMAP_SWEEP_PAGE: u32 = 32;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SETBIT`: sets one bit and returns its previous value.
  pub async fn set_bit(&self, key: &[u8], offset: u64, value: bool) -> Result<bool> {
    self.set_bit_with_hook(key, offset, value, &NoHook).await
  }

  /// `SETBIT` with a secondary-index hook running in the same transaction.
  pub async fn set_bit_with_hook<H, E>(
    &self,
    key: &[u8],
    offset: u64,
    value: bool,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if offset >= BITMAP_MAX_BITS {
      return Err(Error::BitOffset.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.string_load_view(&view, key, &mut mutation_li).await?;
    let byte_idx = usize::try_from(offset / 8).map_err(|_| Error::BitOffset)?;
    let old = self.read_byte(&view, meta.as_ref(), byte_idx).await?;
    let mut next = old;
    set_byte_bit(&mut next, (offset % 8) as u32, value);
    let version = match &meta {
      Some(meta) => meta.version,
      None => self.next_version(&txn, None).await?,
    };
    let expire_at_ms = meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    write_span(
      self,
      &view,
      SpanWrite {
        key,
        old: meta.as_ref(),
        version,
        offset: byte_idx,
        value: &[next],
        expire_at_ms,
      },
      &mut mutation_li,
    )
    .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(byte_bit(old, (offset % 8) as u32))
  }

  /// `GETBIT`: reads one bit, reporting zero outside the logical length.
  pub async fn get_bit(&self, key: &[u8], offset: u64) -> Result<bool> {
    if offset >= BITMAP_MAX_BITS {
      return Err(Error::BitOffset);
    }
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let out = match meta_li.pop().flatten() {
      None => false,
      Some(meta) => {
        check_string(&meta)?;
        let len = u64::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
        if offset / 8 >= len {
          false
        } else {
          let byte = self
            .read_byte(&view, Some(&meta), (offset / 8) as usize)
            .await?;
          byte_bit(byte, (offset % 8) as u32)
        }
      }
    };
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// `BITCOUNT`: counts set bits over an optional byte or bit range.
  pub async fn bit_count(
    &self,
    key: &[u8],
    range: Option<(i64, i64)>,
    unit: BitUnit,
  ) -> Result<u64> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(0);
    };
    check_string(&meta)?;
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let bound = match range {
      Some(_) => bit_range(len, range, unit),
      None => full_bit_range(len),
    };
    let Some((first, last)) = bound else {
      self.defer_expired(expired_li);
      return Ok(0);
    };
    let out = if meta.encoding_tag() == STRING_ENC_CHUNKED {
      self.count_chunked(&view, &meta, first, last).await?
    } else {
      let bytes = self.read_value_view(&view, &meta).await?;
      count_slice(&bytes, 0, first, last)
    };
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// `BITPOS`: finds the first zero or one bit inside an optional range.
  ///
  /// The range end is optional because Valkey distinguishes `BITPOS key 0
  /// start` from `BITPOS key 0 start -1`: an omitted end searches to the end of
  /// the string and reports `len * 8` for an all-ones string, while an explicit
  /// `-1` end reports `-1`.
  pub async fn bit_pos(
    &self,
    key: &[u8],
    bit: bool,
    range: Option<(i64, Option<i64>)>,
    unit: BitUnit,
  ) -> Result<i64> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(if bit { -1 } else { 0 });
    };
    check_string(&meta)?;
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let implicit = range.as_ref().is_none_or(|(_, end)| end.is_none());
    let bound = match range {
      Some((start, Some(end))) => bit_range(len, Some((start, end)), unit),
      Some((start, None)) => bit_range(len, Some((start, i64::MAX)), unit),
      None => full_bit_range(len),
    };
    let Some((first, last)) = bound else {
      self.defer_expired(expired_li);
      return Ok(-1);
    };
    let found = if meta.encoding_tag() == STRING_ENC_CHUNKED {
      self.pos_chunked(&view, &meta, bit, first, last).await?
    } else {
      let bytes = self.read_value_view(&view, &meta).await?;
      pos_slice(&bytes, 0, bit, first, last)
    };
    let out = match found {
      Some(pos) => i64::try_from(pos).map_err(|_| Error::TooLarge)?,
      None if implicit && !bit => i64::try_from(len)
        .map_err(|_| Error::TooLarge)?
        .checked_mul(8)
        .ok_or(Error::TooLarge)?,
      None => -1,
    };
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// Loads one string metadata row and type-checks it.
  pub(crate) async fn string_load_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let meta = self.string_load_dst_view(view, key, mutation_li).await?;
    if let Some(meta) = &meta {
      check_string(meta)?;
    }
    Ok(meta)
  }

  /// Loads one destination row without a type check.
  ///
  /// `BITOP` overwrites a destination of any type, so its old version must be
  /// queued for GC exactly like a replaced string.
  pub(crate) async fn string_load_dst_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li).await?;
    }
    Ok(meta_li.pop().flatten())
  }

  /// Reads one byte, reporting zero outside the logical length.
  async fn read_byte(
    &self,
    view: &View<'_, B>,
    meta: Option<&ValkeyMeta>,
    byte_idx: usize,
  ) -> Result<u8> {
    let Some(meta) = meta else {
      return Ok(0);
    };
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    if byte_idx >= len {
      return Ok(0);
    }
    let bytes = self.read_slice_view(view, meta, byte_idx, byte_idx).await?;
    bytes.first().copied().ok_or(Error::CorruptChunk)
  }

  async fn count_chunked(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    first: u64,
    last: u64,
  ) -> Result<u64> {
    let first_chunk = u32::try_from(first / CHUNK_BITS).map_err(|_| Error::BitOffset)?;
    let last_chunk = u32::try_from(last / CHUNK_BITS).map_err(|_| Error::BitOffset)?;
    let mut total = 0_u64;
    scan_chunk(
      self,
      view,
      meta,
      ChunkScan {
        first: first_chunk,
        last: last_chunk,
        page: BITMAP_SWEEP_PAGE,
      },
      |idx, bytes| {
        let base = u64::from(idx) * CHUNK_BITS;
        total += count_slice(bytes, base, first, last);
        Ok(true)
      },
    )
    .await?;
    Ok(total)
  }

  async fn pos_chunked(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    bit: bool,
    first: u64,
    last: u64,
  ) -> Result<Option<u64>> {
    let first_chunk = u32::try_from(first / CHUNK_BITS).map_err(|_| Error::BitOffset)?;
    let last_chunk = u32::try_from(last / CHUNK_BITS).map_err(|_| Error::BitOffset)?;
    let mut found = None;
    let mut next = first_chunk;
    scan_chunk(
      self,
      view,
      meta,
      ChunkScan {
        first: first_chunk,
        last: last_chunk,
        page: BITMAP_SWEEP_PAGE,
      },
      |idx, bytes| {
        while next < idx {
          if let Some(pos) = pos_gap(next, bit, first, last) {
            found = Some(pos);
            return Ok(false);
          }
          next += 1;
        }
        let base = u64::from(idx) * CHUNK_BITS;
        if let Some(pos) = pos_slice(bytes, base, bit, first, last) {
          found = Some(pos);
          return Ok(false);
        }
        next = idx + 1;
        Ok(true)
      },
    )
    .await?;
    if found.is_none() {
      while next <= last_chunk {
        if let Some(pos) = pos_gap(next, bit, first, last) {
          found = Some(pos);
          break;
        }
        next += 1;
      }
    }
    Ok(found)
  }
}

/// First requested bit of a missing (all-zero) chunk.
fn pos_gap(chunk: u32, bit: bool, first: u64, last: u64) -> Option<u64> {
  if bit {
    return None;
  }
  let base = u64::from(chunk) * CHUNK_BITS;
  let start = first.max(base);
  let end = last.min(base + CHUNK_BITS - 1);
  (start <= end).then_some(start)
}

fn check_string(meta: &ValkeyMeta) -> Result<()> {
  if meta.kind != ValkeyType::String {
    return Err(Error::WrongType);
  }
  Ok(())
}

/// Counts set bits of one slice whose first byte is `base_byte`.
fn count_slice(bytes: &[u8], base: u64, first: u64, last: u64) -> u64 {
  let first_byte = first / 8;
  let last_byte = last / 8;
  let mut total = 0_u64;
  for (pos, byte) in bytes.iter().enumerate() {
    let global = base / 8 + pos as u64;
    if global < first_byte || global > last_byte {
      continue;
    }
    let lo = if global == first_byte {
      (first % 8) as u32
    } else {
      0
    };
    let hi = if global == last_byte {
      (last % 8) as u32
    } else {
      7
    };
    total += u64::from((*byte & bit_mask(lo, hi)).count_ones());
  }
  total
}

/// Finds the first requested bit of one slice whose first byte is `base`.
fn pos_slice(bytes: &[u8], base: u64, bit: bool, first: u64, last: u64) -> Option<u64> {
  let first_byte = first / 8;
  let last_byte = last / 8;
  for (pos, byte) in bytes.iter().enumerate() {
    let global = base / 8 + pos as u64;
    if global < first_byte || global > last_byte {
      continue;
    }
    let lo = if global == first_byte {
      (first % 8) as u32
    } else {
      0
    };
    let hi = if global == last_byte {
      (last % 8) as u32
    } else {
      7
    };
    let mask = bit_mask(lo, hi);
    let candidate = if bit { *byte & mask } else { !*byte & mask };
    if candidate != 0 {
      return Some(global * 8 + u64::from(candidate.leading_zeros()));
    }
  }
  None
}
