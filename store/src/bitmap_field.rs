//! `BITFIELD` and `BITFIELD_RO` over unified string chunks.
//!
//! Operands are applied sequentially, so a later `GET` observes the writes of
//! earlier operands in the same call. Signed `i1..=i64` and unsigned
//! `u1..=u63` fields support `WRAP`, `SAT` and `FAIL` overflow policies. A
//! write operand grows the logical string to the end of its field even when
//! the write itself fails, matching Valkey's growth before execution. Only the
//! 64 KiB chunks touched by a field are loaded and rewritten.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  bitmap::{BitFieldOp, BitFieldType, BitOverflow, byte_bit, set_byte_bit},
  key::{STRING_CHUNK_BYTES, chunk_key},
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE},
  store::View,
};

/// Bits addressed by one 64 KiB string chunk.
const CHUNK_BITS: u64 = (STRING_CHUNK_BYTES as u64) * 8;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `BITFIELD`: reads and writes fields and returns one result per operand.
  pub async fn bit_field(&self, key: &[u8], op_li: &[BitFieldOp]) -> Result<Vec<Option<i64>>> {
    self.bit_field_inner(key, op_li, false, &NoHook).await
  }

  /// `BITFIELD` with a secondary-index hook running in the same transaction.
  pub async fn bit_field_with_hook<H, E>(
    &self,
    key: &[u8],
    op_li: &[BitFieldOp],
    hook: &H,
  ) -> CoreResult<Vec<Option<i64>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.bit_field_inner(key, op_li, false, hook).await
  }

  /// `BITFIELD_RO`: read-only form that rejects write operands.
  pub async fn bit_field_ro(&self, key: &[u8], op_li: &[BitFieldOp]) -> Result<Vec<Option<i64>>> {
    self.bit_field_inner(key, op_li, true, &NoHook).await
  }

  async fn bit_field_inner<H, E>(
    &self,
    key: &[u8],
    op_li: &[BitFieldOp],
    readonly: bool,
    hook: &H,
  ) -> CoreResult<Vec<Option<i64>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if readonly && op_li.iter().any(|op| !op.is_read()) {
      return Err(Error::BadOption.into());
    }
    let mut highest_write = None;
    for op in op_li {
      if let Some(last) = op.last_bit()? {
        highest_write = Some(highest_write.map_or(last, |cur: u64| cur.max(last)));
      }
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.string_load_view(&view, key, &mut mutation_li).await?;
    let old_len = match &meta {
      Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?,
      None => 0,
    };
    let chunked = meta
      .as_ref()
      .is_some_and(|meta| meta.encoding_tag() == STRING_ENC_CHUNKED);
    let mut chunk_li = HashMap::with_capacity(op_li.len() * 2 + 1);
    if !chunked && old_len > 0 {
      let meta = meta.as_ref().ok_or(Error::CorruptMeta)?;
      chunk_li.insert(0, self.read_value_view(&view, meta).await?);
    }
    let new_len = highest_write.map_or(old_len, |last| old_len.max((last / 8 + 1) as usize));
    let mut want = wanted_chunk_li(op_li)?;
    // Growing a chunked string past a non-aligned tail rewrites that tail with
    // zero padding. The tail must be loaded first, otherwise the padding pass
    // treats it as an all-zero chunk and deletes its original bytes.
    if chunked && old_len > 0 && !old_len.is_multiple_of(STRING_CHUNK_BYTES) && new_len > old_len {
      let tail = u32::try_from(old_len / STRING_CHUNK_BYTES).map_err(|_| Error::TooLarge)?;
      if !want.contains(&tail) {
        want.push(tail);
        want.sort_unstable();
      }
    }
    if !want.is_empty()
      && let Some(meta) = &meta
    {
      let key_li: Vec<Vec<u8>> = want
        .iter()
        .map(|idx| chunk_key(self.org_id, self.phys_db.get(), meta.version, *idx))
        .collect();
      let value_li = self.view_get_li(&view, key_li).await?;
      for (idx, raw) in want.iter().zip(value_li) {
        if let Some(raw) = raw {
          if raw.len() > STRING_CHUNK_BYTES {
            return Err(Error::CorruptChunk.into());
          }
          chunk_li.insert(*idx, raw);
        }
      }
    }
    let mut touched = Vec::new();
    let mut out = Vec::with_capacity(op_li.len());
    for op in op_li {
      out.push(field_apply(&mut chunk_li, *op, &mut touched)?);
    }
    if highest_write.is_some() {
      let version = match &meta {
        Some(meta) => meta.version,
        None => self.next_version(&txn, None).await?,
      };
      let expire_at_ms = meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
      if !chunked && new_len <= STRING_CHUNK_BYTES {
        let mut bytes = chunk_li.remove(&0).unwrap_or_default();
        bytes.resize(new_len, 0);
        let next = ValkeyMeta {
          kind: ValkeyType::String,
          version,
          expire_at_ms,
          encoding: STRING_ENC_INLINE,
          len_mode: 0,
          exact_len: i64::try_from(new_len).map_err(|_| Error::TooLarge)?,
          ext_header: bytes,
        };
        self.push_meta(key, &next, &mut mutation_li)?;
      } else {
        let total_chunk = new_len.div_ceil(STRING_CHUNK_BYTES);
        let mut write_li = touched;
        if old_len < new_len && old_len > 0 && old_len % STRING_CHUNK_BYTES != 0 {
          let tail =
            u32::try_from(old_len.div_ceil(STRING_CHUNK_BYTES) - 1).map_err(|_| Error::TooLarge)?;
          if !write_li.contains(&tail) {
            write_li.push(tail);
          }
        }
        if !chunked && !write_li.contains(&0) {
          write_li.push(0);
        }
        for idx in write_li {
          let idx_usize = usize::try_from(idx).map_err(|_| Error::TooLarge)?;
          let chunk_len = if idx_usize + 1 == total_chunk {
            new_len - idx_usize * STRING_CHUNK_BYTES
          } else {
            STRING_CHUNK_BYTES
          };
          let mut bytes = chunk_li
            .remove(&idx)
            .unwrap_or_else(|| vec![0_u8; chunk_len]);
          bytes.resize(chunk_len, 0);
          bytes.truncate(chunk_len);
          let row_key = chunk_key(self.org_id, self.phys_db.get(), version, idx);
          if bytes.iter().all(|byte| *byte == 0) {
            mutation_li.push(MutationEntry::delete(&row_key));
          } else {
            mutation_li.push(MutationEntry::put(&row_key, &bytes));
          }
        }
        let next = ValkeyMeta {
          kind: ValkeyType::String,
          version,
          expire_at_ms,
          encoding: STRING_ENC_CHUNKED,
          len_mode: 0,
          exact_len: i64::try_from(new_len).map_err(|_| Error::TooLarge)?,
          ext_header: Vec::new(),
        };
        self.push_meta(key, &next, &mut mutation_li)?;
      }
    }
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(out)
  }
}

/// Chunk indexes a field operand may touch.
fn wanted_chunk_li(op_li: &[BitFieldOp]) -> Result<Vec<u32>> {
  let mut out = Vec::with_capacity(op_li.len() * 2);
  for op in op_li {
    let (kind, offset) = match op {
      BitFieldOp::Get { kind, offset }
      | BitFieldOp::Set { kind, offset, .. }
      | BitFieldOp::IncrBy { kind, offset, .. } => (kind, offset),
    };
    let start = offset.bit_offset(kind.width())?;
    let last = start + u64::from(kind.width()) - 1;
    let first_chunk = u32::try_from(start / CHUNK_BITS).map_err(|_| Error::BitOffset)?;
    let last_chunk = u32::try_from(last / CHUNK_BITS).map_err(|_| Error::BitOffset)?;
    for idx in first_chunk..=last_chunk {
      out.push(idx);
    }
  }
  out.sort_unstable();
  out.dedup();
  Ok(out)
}

/// Applies one operand to the chunk overlay.
fn field_apply(
  chunk_li: &mut HashMap<u32, Vec<u8>>,
  op: BitFieldOp,
  touched: &mut Vec<u32>,
) -> Result<Option<i64>> {
  match op {
    BitFieldOp::Get { kind, offset } => {
      let start = offset.bit_offset(kind.width())?;
      let raw = field_read(chunk_li, start, kind.width());
      Ok(Some(field_decode(raw, kind)))
    }
    BitFieldOp::Set {
      kind,
      offset,
      value,
      overflow,
    } => {
      let start = offset.bit_offset(kind.width())?;
      let old = field_decode(field_read(chunk_li, start, kind.width()), kind);
      match field_set(value, kind, overflow) {
        Some(raw) => {
          field_write(chunk_li, start, kind.width(), raw, touched);
          Ok(Some(old))
        }
        None => Ok(None),
      }
    }
    BitFieldOp::IncrBy {
      kind,
      offset,
      increment,
      overflow,
    } => {
      let start = offset.bit_offset(kind.width())?;
      let current = field_decode(field_read(chunk_li, start, kind.width()), kind);
      match field_incr(current, increment, kind, overflow) {
        Some(raw) => {
          field_write(chunk_li, start, kind.width(), raw, touched);
          Ok(Some(field_decode(raw, kind)))
        }
        None => Ok(None),
      }
    }
  }
}

fn field_read(chunk_li: &HashMap<u32, Vec<u8>>, start: u64, width: u8) -> u64 {
  let mut raw = 0_u64;
  for step in 0..u64::from(width) {
    raw = (raw << 1) | u64::from(field_bit(chunk_li, start + step));
  }
  raw
}

fn field_bit(chunk_li: &HashMap<u32, Vec<u8>>, offset: u64) -> bool {
  let chunk = (offset / CHUNK_BITS) as u32;
  let local = offset % CHUNK_BITS;
  chunk_li
    .get(&chunk)
    .and_then(|raw| raw.get((local / 8) as usize))
    .is_some_and(|byte| byte_bit(*byte, (local % 8) as u32))
}

fn field_write(
  chunk_li: &mut HashMap<u32, Vec<u8>>,
  start: u64,
  width: u8,
  raw: u64,
  touched: &mut Vec<u32>,
) {
  let width = u64::from(width);
  for step in 0..width {
    let value = (raw >> (width - 1 - step)) & 1 != 0;
    let offset = start + step;
    let chunk = (offset / CHUNK_BITS) as u32;
    let local = offset % CHUNK_BITS;
    let entry = chunk_li
      .entry(chunk)
      .or_insert_with(|| vec![0_u8; STRING_CHUNK_BYTES]);
    let byte_idx = (local / 8) as usize;
    if entry.len() <= byte_idx {
      entry.resize(byte_idx + 1, 0);
    }
    set_byte_bit(&mut entry[byte_idx], (local % 8) as u32, value);
    if !touched.contains(&chunk) {
      touched.push(chunk);
    }
  }
}

fn field_decode(raw: u64, kind: BitFieldType) -> i64 {
  if !kind.signed() {
    return raw as i64;
  }
  if kind.width() == 64 || raw & (1_u64 << (kind.width() - 1)) == 0 {
    return raw as i64;
  }
  (raw | !kind.mask()) as i64
}

fn field_set(value: i64, kind: BitFieldType, overflow: BitOverflow) -> Option<u64> {
  field_arith(i128::from(value), kind, overflow)
}

fn field_incr(
  current: i64,
  increment: i64,
  kind: BitFieldType,
  overflow: BitOverflow,
) -> Option<u64> {
  field_arith(i128::from(current) + i128::from(increment), kind, overflow)
}

fn field_arith(value: i128, kind: BitFieldType, overflow: BitOverflow) -> Option<u64> {
  let min = kind.min_value();
  let max = kind.max_value();
  if (min..=max).contains(&value) {
    return Some(field_encode(value, kind));
  }
  match overflow {
    BitOverflow::Wrap => Some(field_encode(value, kind)),
    BitOverflow::Sat => Some(field_encode(value.clamp(min, max), kind)),
    BitOverflow::Fail => None,
  }
}

fn field_encode(value: i128, kind: BitFieldType) -> u64 {
  (value as u64) & kind.mask()
}
