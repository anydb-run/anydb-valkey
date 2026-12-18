//! 16,384-register HyperLogLog registers, packing and cardinality estimate.
//!
//! Registers use `p = 14`, so one dense sketch is exactly 12 KiB packed at six
//! bits per register and fits inline in `ValkeyMeta::ext_header`. Small sketches
//! stay in a compact sorted sparse form; the first add that no longer fits
//! promotes the sketch to the inline dense form. The cardinality estimate
//! follows Ertl's improved estimator, which keeps the standard error below one
//! percent without a bias table.

use anydb_base::xxh3_64;

use crate::{Error, Result};

/// Register count exponent.
pub const HLL_P: u32 = 14;
/// Register count.
pub const HLL_REG_CNT: usize = 1 << HLL_P;
/// Number of hash bits used by one register rank.
pub const HLL_Q: u32 = 64 - HLL_P;
/// Largest register value.
pub const HLL_REG_MAX: u8 = 63;
/// Packed dense register bytes, stored inline in `ext_header`.
pub const HLL_DENSE_BYTES: usize = 12_288;
/// Largest encoded sparse sketch kept inline in the metadata row.
pub const HLL_SPARSE_MAX_BYTES: usize = 4_096;
/// Encoding tag of an inline sparse sketch.
pub const HLL_ENC_SPARSE: u8 = 0;
/// Encoding tag of an external dense sketch.
pub const HLL_ENC_DENSE: u8 = 1;

/// Constant `alpha` from the original HyperLogLog paper.
const HLL_ALPHA_INF: f64 = 0.721_347_520_444_481_7;

/// One in-memory sketch representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum HllData {
  /// Sorted `(register, value)` pairs.
  Sparse(Vec<(u16, u8)>),
  /// Packed six-bit registers.
  Dense(Vec<u8>),
}

impl HllData {
  /// Adds one element, reporting whether a register grew.
  pub(crate) fn add(&mut self, item: &[u8]) -> bool {
    let (idx, rank) = hll_item_index(item);
    let (changed, promote) = match self {
      Self::Sparse(pair_li) => {
        let changed = hll_sparse_add(pair_li, idx, rank);
        (changed, changed && !hll_sparse_fits(pair_li))
      }
      Self::Dense(raw) => (hll_dense_add(raw, idx, rank), false),
    };
    if promote && let Self::Sparse(pair_li) = self {
      let raw = hll_sparse_raw(pair_li);
      *self = Self::Dense(hll_raw_dense(&raw));
    }
    changed
  }
}

/// Whether a sparse pair list still fits in the metadata row.
pub(crate) fn hll_sparse_fits(pair_li: &[(u16, u8)]) -> bool {
  pair_li
    .len()
    .checked_mul(3)
    .and_then(|len| len.checked_add(4))
    .is_some_and(|len| len <= HLL_SPARSE_MAX_BYTES)
}

/// Encodes a sparse pair list with a 32-bit count header.
pub(crate) fn hll_sparse_encode(pair_li: &[(u16, u8)]) -> Result<Vec<u8>> {
  let cnt = u32::try_from(pair_li.len()).map_err(|_| Error::CorruptHll)?;
  let mut out = Vec::with_capacity(4 + pair_li.len().saturating_mul(3));
  out.extend_from_slice(&cnt.to_be_bytes());
  for (idx, value) in pair_li {
    out.extend_from_slice(&idx.to_be_bytes());
    out.push(*value);
  }
  Ok(out)
}

/// Decodes a sparse pair list produced by [`hll_sparse_encode`].
pub(crate) fn hll_sparse_decode(raw: &[u8]) -> Result<Vec<(u16, u8)>> {
  let cnt_raw: [u8; 4] = raw
    .get(..4)
    .ok_or(Error::CorruptHll)?
    .try_into()
    .map_err(|_| Error::CorruptHll)?;
  let cnt = usize::try_from(u32::from_be_bytes(cnt_raw)).map_err(|_| Error::CorruptHll)?;
  let expected = 4 + cnt.checked_mul(3).ok_or(Error::CorruptHll)?;
  if cnt > HLL_REG_CNT || raw.len() != expected {
    return Err(Error::CorruptHll);
  }
  let mut out = Vec::with_capacity(cnt);
  for pos in 0..cnt {
    let base = 4 + pos * 3;
    let idx_raw: [u8; 2] = raw
      .get(base..base + 2)
      .ok_or(Error::CorruptHll)?
      .try_into()
      .map_err(|_| Error::CorruptHll)?;
    let idx = u16::from_be_bytes(idx_raw);
    let value = *raw.get(base + 2).ok_or(Error::CorruptHll)?;
    if usize::from(idx) >= HLL_REG_CNT || value == 0 || value > HLL_REG_MAX {
      return Err(Error::CorruptHll);
    }
    if out.last().is_some_and(|(prev, _)| *prev >= idx) {
      return Err(Error::CorruptHll);
    }
    out.push((idx, value));
  }
  Ok(out)
}

/// Expands a sparse pair list into one byte per register.
pub(crate) fn hll_sparse_raw(pair_li: &[(u16, u8)]) -> Vec<u8> {
  let mut raw = vec![0_u8; HLL_REG_CNT];
  for (idx, value) in pair_li {
    if let Some(slot) = raw.get_mut(usize::from(*idx)) {
      *slot = *value;
    }
  }
  raw
}

/// Compacts a raw register array into sorted non-zero pairs.
pub(crate) fn hll_raw_sparse(raw: &[u8]) -> Vec<(u16, u8)> {
  raw
    .iter()
    .enumerate()
    .filter(|(_, value)| **value != 0)
    .map(|(idx, value)| (idx as u16, *value))
    .collect()
}

/// Packs a raw register array into dense six-bit registers.
pub(crate) fn hll_raw_dense(raw: &[u8]) -> Vec<u8> {
  let mut out = vec![0_u8; HLL_DENSE_BYTES];
  for (idx, value) in raw.iter().enumerate().take(HLL_REG_CNT) {
    hll_dense_set(&mut out, idx, *value);
  }
  out
}

/// Expands a dense packed array into one byte per register.
pub(crate) fn hll_dense_raw(raw: &[u8]) -> Vec<u8> {
  (0..HLL_REG_CNT)
    .map(|idx| hll_dense_get(raw, idx))
    .collect()
}

/// Reads one packed six-bit register.
pub(crate) fn hll_dense_get(raw: &[u8], idx: usize) -> u8 {
  let bit = idx * 6;
  let byte = bit / 8;
  let fb = bit % 8;
  let low = u16::from(raw.get(byte).copied().unwrap_or(0));
  let high = u16::from(raw.get(byte + 1).copied().unwrap_or(0));
  (((low >> fb) | (high << (8 - fb))) & 0x3F) as u8
}

/// Writes one packed six-bit register.
pub(crate) fn hll_dense_set(raw: &mut [u8], idx: usize, value: u8) {
  let bit = idx * 6;
  let byte = bit / 8;
  let fb = bit % 8;
  let value = u16::from(value & 0x3F);
  if let Some(slot) = raw.get_mut(byte) {
    *slot &= !((0x3F_u16 << fb) as u8);
    *slot |= (value << fb) as u8;
  }
  let fb8 = 8 - fb;
  if let Some(slot) = raw.get_mut(byte + 1) {
    *slot &= !((0x3F_u16 >> fb8) as u8);
    *slot |= (value >> fb8) as u8;
  }
}

/// Merges one sketch into a raw register array using the maximum.
pub(crate) fn hll_merge_into(raw: &mut [u8], data: &HllData) {
  match data {
    HllData::Sparse(pair_li) => {
      for (idx, value) in pair_li {
        if let Some(slot) = raw.get_mut(usize::from(*idx))
          && *value > *slot
        {
          *slot = *value;
        }
      }
    }
    HllData::Dense(dense) => {
      for (idx, value) in hll_dense_raw(dense).into_iter().enumerate() {
        if let Some(slot) = raw.get_mut(idx)
          && value > *slot
        {
          *slot = value;
        }
      }
    }
  }
}

/// Estimates the cardinality of one raw register array.
pub(crate) fn hll_estimate(raw: &[u8]) -> u64 {
  let mut histo = [0_u32; 64];
  for value in raw {
    histo[usize::from(*value)] += 1;
  }
  let m = HLL_REG_CNT as f64;
  let mut z = m * hll_tau((m - f64::from(histo[HLL_Q as usize + 1])) / m);
  let mut level = HLL_Q;
  while level > 0 {
    z += f64::from(histo[level as usize]);
    z *= 0.5;
    level -= 1;
  }
  z += m * hll_sigma(f64::from(histo[0]) / m);
  (HLL_ALPHA_INF * m * m / z).round() as u64
}

/// Adds one element to a sorted sparse pair list.
fn hll_sparse_add(pair_li: &mut Vec<(u16, u8)>, idx: u16, rank: u8) -> bool {
  match pair_li.binary_search_by_key(&idx, |(cur, _)| *cur) {
    Ok(pos) => {
      if rank > pair_li[pos].1 {
        pair_li[pos].1 = rank;
        true
      } else {
        false
      }
    }
    Err(pos) => {
      pair_li.insert(pos, (idx, rank));
      true
    }
  }
}

/// Adds one element to one dense packed register array.
fn hll_dense_add(raw: &mut [u8], idx: u16, rank: u8) -> bool {
  let idx = usize::from(idx);
  if rank > hll_dense_get(raw, idx) {
    hll_dense_set(raw, idx, rank);
    true
  } else {
    false
  }
}

/// Hashes one element into a register index and its zero-run rank.
fn hll_item_index(item: &[u8]) -> (u16, u8) {
  let hash = xxh3_64(item);
  let idx = (hash & (HLL_REG_CNT as u64 - 1)) as u16;
  let rest = (hash >> HLL_P) | (1_u64 << HLL_Q);
  (idx, 1 + rest.trailing_zeros() as u8)
}

/// Sigma helper from Ertl's improved estimator.
fn hll_sigma(mut x: f64) -> f64 {
  if x == 1.0 {
    return f64::INFINITY;
  }
  let mut y = 1.0;
  let mut z = x;
  loop {
    x *= x;
    let previous = z;
    z += x * y;
    y += y;
    if previous == z {
      break;
    }
  }
  z
}

/// Tau helper from Ertl's improved estimator.
fn hll_tau(mut x: f64) -> f64 {
  if x == 0.0 || x == 1.0 {
    return 0.0;
  }
  let mut y = 1.0;
  let mut z = 1.0 - x;
  loop {
    x = x.sqrt();
    let previous = z;
    y *= 0.5;
    let diff = 1.0 - x;
    z -= diff * diff * y;
    if previous == z {
      break;
    }
  }
  z / 3.0
}
