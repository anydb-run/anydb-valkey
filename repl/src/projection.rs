//! Value projections shared by the outbound CDC encoder.
//!
//! JSON documents, HyperLogLog sketches and stream identifiers use private
//! store or engine representations that Valkey clients do not understand.
//! Every projection here renders the canonical wire form and rejects an
//! unknown encoding instead of forwarding opaque bytes.

use core::mem::size_of;

use anydb_base::JsonbRef;
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_store::{HLL_DENSE_BYTES, HLL_ENC_DENSE, HLL_ENC_SPARSE, HLL_REG_CNT, ValkeyMeta};
use itoa::Buffer;

use crate::error::{Error, Result};

/// Largest register value of one HyperLogLog sketch.
const HLL_REG_MAX: u8 = 63;
/// Magic prefix of the Valkey dense HyperLogLog string form.
const HLL_MAGIC: &[u8; 4] = b"HYLL";
/// Dense encoding tag of the Valkey HyperLogLog string form.
const HLL_DENSE_TAG: u8 = 0;
/// Header width of the Valkey HyperLogLog string form.
const HLL_WIRE_HEADER_LEN: usize = 16;
/// High bit of the little-endian cached-cardinality word marking it invalid.
const HLL_CACHE_INVALID: u64 = 1_u64 << 63;
/// Width of one decimal stream identifier text (`ms-seq`).
pub(crate) const STREAM_ID_TEXT_MAX: usize = 41;
/// Width of one signed or unsigned 64-bit decimal text.
pub(crate) const DECIMAL_TEXT_MAX: usize = 20;

/// Encodes one command and appends it to the outbound frame list.
pub(crate) fn push_command(
  frame_li: &mut Vec<Vec<u8>>,
  arg_li: &[&[u8]],
  version: RespVersion,
) -> Result<()> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  let frame = RespFrame::Array(Some(element_li));
  frame_li.push(encode_vec(&frame, version)?);
  Ok(())
}

/// Renders one unsigned integer into the caller's stack buffer.
pub(crate) fn decimal(value: u64, buf: &mut [u8; DECIMAL_TEXT_MAX]) -> &[u8] {
  let mut text = Buffer::new();
  let raw = text.format(value).as_bytes();
  buf[..raw.len()].copy_from_slice(raw);
  &buf[..raw.len()]
}

/// Renders one signed integer into the caller's stack buffer.
pub(crate) fn decimal_i64(value: i64, buf: &mut [u8; DECIMAL_TEXT_MAX]) -> &[u8] {
  let mut text = Buffer::new();
  let raw = text.format(value).as_bytes();
  buf[..raw.len()].copy_from_slice(raw);
  &buf[..raw.len()]
}

/// Renders one binary JSONB document as canonical UTF-8 JSON text.
pub(crate) fn json_text(raw: &[u8]) -> Result<Vec<u8>> {
  let doc = JsonbRef::from_bytes(raw).ok_or(Error::Corrupt)?;
  let mut text = String::with_capacity(raw.len());
  doc.write_json_string(&mut text);
  Ok(text.into_bytes())
}

/// Renders one inline HyperLogLog sketch as the Valkey 9 dense string form.
///
/// The wire form starts with the 16-byte `HYLL` header and continues with the
/// 12,288-byte packed six-bit register array. A sparse sketch is expanded to
/// the same dense register array first, so a subscriber always receives the
/// standard representation.
pub(crate) fn hll_wire(meta: &ValkeyMeta) -> Result<Vec<u8>> {
  let mut wire = vec![0_u8; HLL_WIRE_HEADER_LEN + HLL_DENSE_BYTES];
  wire[..HLL_MAGIC.len()].copy_from_slice(HLL_MAGIC);
  wire[HLL_MAGIC.len()] = HLL_DENSE_TAG;
  wire[HLL_WIRE_HEADER_LEN - 8..HLL_WIRE_HEADER_LEN]
    .copy_from_slice(&HLL_CACHE_INVALID.to_le_bytes());
  let dense = &mut wire[HLL_WIRE_HEADER_LEN..];
  match meta.encoding_tag() {
    HLL_ENC_DENSE => {
      if meta.ext_header.len() != HLL_DENSE_BYTES {
        return Err(Error::Corrupt);
      }
      dense.copy_from_slice(&meta.ext_header);
    }
    HLL_ENC_SPARSE => hll_sparse_dense(&meta.ext_header, dense)?,
    _ => return Err(Error::Corrupt),
  }
  Ok(wire)
}

/// Expands one sparse HyperLogLog sketch directly into packed dense registers.
fn hll_sparse_dense(raw: &[u8], dense: &mut [u8]) -> Result<()> {
  let cnt_raw: [u8; 4] = raw
    .get(..4)
    .ok_or(Error::Corrupt)?
    .try_into()
    .map_err(|_| Error::Corrupt)?;
  let cnt = usize::try_from(u32::from_be_bytes(cnt_raw)).map_err(|_| Error::Corrupt)?;
  let expected = cnt
    .checked_mul(3)
    .and_then(|value| value.checked_add(4))
    .ok_or(Error::Corrupt)?;
  if raw.len() != expected || dense.len() != HLL_DENSE_BYTES {
    return Err(Error::Corrupt);
  }
  let mut prior = None;
  for chunk in raw.get(4..).ok_or(Error::Corrupt)?.as_chunks::<3>().0 {
    let index = u16::from_be_bytes([chunk[0], chunk[1]]);
    let value = chunk[2];
    if usize::from(index) >= HLL_REG_CNT || value == 0 || value > HLL_REG_MAX {
      return Err(Error::Corrupt);
    }
    if prior.is_some_and(|prior: u16| prior >= index) {
      return Err(Error::Corrupt);
    }
    prior = Some(index);
    hll_dense_set(dense, usize::from(index), value);
  }
  Ok(())
}

/// Writes one six-bit dense HyperLogLog register.
fn hll_dense_set(raw: &mut [u8], index: usize, value: u8) {
  let bit = index * 6;
  let byte = bit / 8;
  let shift = bit % 8;
  let value = u16::from(value & 0x3F);
  if let Some(slot) = raw.get_mut(byte) {
    *slot &= !((0x3F_u16 << shift) as u8);
    *slot |= (value << shift) as u8;
  }
  let high = 8 - shift;
  if let Some(slot) = raw.get_mut(byte + 1) {
    *slot &= !((0x3F_u16 >> high) as u8);
    *slot |= (value >> high) as u8;
  }
}

/// Renders one 16-byte ordered stream identifier as `ms-seq` text.
///
/// The caller supplies the 41-byte stack buffer, so a maximal identifier never
/// truncates and formatting never allocates.
pub(crate) fn stream_id_text<'a>(
  payload: &[u8],
  buf: &'a mut [u8; STREAM_ID_TEXT_MAX],
) -> Result<&'a [u8]> {
  if payload.len() != 2 * size_of::<u64>() {
    return Err(Error::Corrupt);
  }
  let (ms_raw, seq_raw) = payload.split_at(size_of::<u64>());
  stream_id_part_text(read_be_u64(ms_raw)?, read_be_u64(seq_raw)?, buf)
}

/// Renders one `(ms, seq)` pair as `ms-seq` text into the caller's buffer.
pub(crate) fn stream_id_part_text(
  ms: u64,
  seq: u64,
  buf: &mut [u8; STREAM_ID_TEXT_MAX],
) -> Result<&[u8]> {
  let mut text = Buffer::new();
  let ms_text = text.format(ms);
  let mut len = ms_text.len();
  buf
    .get_mut(..len)
    .ok_or(Error::Corrupt)?
    .copy_from_slice(ms_text.as_bytes());
  *buf.get_mut(len).ok_or(Error::Corrupt)? = b'-';
  len += 1;
  let seq_text = text.format(seq);
  let end = len.checked_add(seq_text.len()).ok_or(Error::Corrupt)?;
  buf
    .get_mut(len..end)
    .ok_or(Error::Corrupt)?
    .copy_from_slice(seq_text.as_bytes());
  Ok(&buf[..end])
}

/// Reads one big-endian 64-bit integer.
pub(crate) fn read_be_u64(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::Protocol("truncated 64-bit row field"))?;
  Ok(u64::from_be_bytes(bytes))
}

/// Reads one big-endian 32-bit integer.
pub(crate) fn read_be_u32(raw: &[u8]) -> Result<u32> {
  let bytes: [u8; 4] = raw
    .try_into()
    .map_err(|_| Error::Protocol("truncated 32-bit row field"))?;
  Ok(u32::from_be_bytes(bytes))
}
