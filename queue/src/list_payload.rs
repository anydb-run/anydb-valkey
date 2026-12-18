//! Fixed-width order-preserving chunk payloads for list rows.
//!
//! Every chunk payload starts with the eight-byte comparable base sequence.
//! A chunk split off at the same base sequence carries one fixed eight-byte
//! unsigned rank after the base, so repeated splitting can never grow a key.
//! The rank is kept sparse; when two neighbouring ranks have no integer gap a
//! local rebalance re-spaces the whole base sequence group.

use crate::{
  cfg::{decode_i64, encode_i64},
  error::{Error, Result},
};

/// Encoded width of the comparable base sequence.
pub(crate) const BASE_PAYLOAD_LEN: usize = 8;
/// Fixed width of a payload carrying an explicit split rank.
pub(crate) const EXT_PAYLOAD_LEN: usize = 16;

/// Decodes the base sequence and split rank of one chunk payload.
///
/// A plain eight-byte payload has an implicit rank of zero and sorts before
/// every explicit rank of the same base sequence.
pub(crate) fn parse_payload(payload: &[u8]) -> Result<(i64, u64)> {
  let base = decode_i64(payload.get(..BASE_PAYLOAD_LEN).ok_or(Error::CorruptList)?)
    .ok_or(Error::CorruptList)?;
  if payload.len() == BASE_PAYLOAD_LEN {
    return Ok((base, 0));
  }
  if payload.len() != EXT_PAYLOAD_LEN {
    return Err(Error::CorruptList);
  }
  let tail = payload
    .get(BASE_PAYLOAD_LEN..EXT_PAYLOAD_LEN)
    .ok_or(Error::CorruptList)?;
  let raw: [u8; 8] = tail.try_into().map_err(|_| Error::CorruptList)?;
  let rank = u64::from_be_bytes(raw);
  if rank == 0 {
    return Err(Error::CorruptList);
  }
  Ok((base, rank))
}

/// Decodes only the base sequence of one chunk payload.
pub(crate) fn payload_base(payload: &[u8]) -> Result<i64> {
  let (base, _) = parse_payload(payload)?;
  Ok(base)
}

/// Encodes one chunk payload from a base sequence and split rank.
pub(crate) fn encode_payload(base: i64, rank: u64) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(if rank == 0 {
    BASE_PAYLOAD_LEN
  } else {
    EXT_PAYLOAD_LEN
  });
  out.extend_from_slice(&encode_i64(base));
  if rank != 0 {
    out.extend_from_slice(&rank.to_be_bytes());
  }
  Ok(out)
}

/// Builds an order-preserving payload strictly between `lower` and `upper`.
///
/// Returns `Ok(None)` when both bounds share a base sequence and no integer
/// rank remains between them, which asks the caller to rebalance that base
/// sequence group before splitting again.
pub(crate) fn try_payload_after(lower: &[u8], upper: Option<&[u8]>) -> Result<Option<Vec<u8>>> {
  let (lower_base, lower_rank) = parse_payload(lower)?;
  let Some(upper) = upper else {
    let Some(rank) = next_rank(lower_rank) else {
      return Ok(None);
    };
    return encode_payload(lower_base, rank).map(Some);
  };
  if lower >= upper {
    return Err(Error::CorruptList);
  }
  let (upper_base, upper_rank) = parse_payload(upper)?;
  if upper_base < lower_base {
    return Err(Error::CorruptList);
  }
  if upper_base == lower_base {
    let Some(rank) = mid_rank(lower_rank, upper_rank) else {
      return Ok(None);
    };
    return encode_payload(lower_base, rank).map(Some);
  }
  // A greater base sequence leaves the whole rank space open. Choose a wide
  // midpoint so later insertions on either side still have room.
  let rank = lower_rank.saturating_add((u64::MAX - lower_rank) / 2);
  let Some(rank) = (rank != 0 && rank != lower_rank).then_some(rank) else {
    return Ok(None);
  };
  let out = encode_payload(lower_base, rank)?;
  if out.as_slice() >= upper {
    return Ok(None);
  }
  Ok(Some(out))
}

/// Next explicit rank above one existing rank.
fn next_rank(rank: u64) -> Option<u64> {
  if rank == u64::MAX {
    None
  } else if rank == 0 {
    Some(u64::MAX / 2)
  } else {
    rank.checked_add(1)
  }
}

/// Midpoint rank strictly between two ranks.
fn mid_rank(lower: u64, upper: u64) -> Option<u64> {
  if upper <= lower.saturating_add(1) {
    return None;
  }
  let mid = lower + (upper - lower) / 2;
  (mid > lower && mid < upper).then_some(mid)
}

/// Evenly spread rank for one entry of a balanced base group.
///
/// `index` is zero-based and `count` is the total entry count. Every rank is
/// positive and distinct within the `u64` range for any realistic chunk count.
pub(crate) fn spread_rank(index: usize, count: usize) -> Result<u64> {
  let total = u128::try_from(count)
    .map_err(|_| Error::CorruptList)?
    .saturating_add(1);
  let slot = u128::try_from(index)
    .map_err(|_| Error::CorruptList)?
    .saturating_add(1);
  let rank = (u128::from(u64::MAX) / total).saturating_mul(slot);
  let rank = u64::try_from(rank).map_err(|_| Error::CorruptList)?;
  if rank == 0 {
    return Err(Error::CorruptList);
  }
  Ok(rank)
}
