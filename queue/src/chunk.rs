//! Compressed list chunks shared by list and stream containers.
//!
//! A chunk carries an element count followed by length-prefixed byte payloads.
//! Keeping the body independent of `anydb_frame` struct metadata lets a chunk
//! survive an unrelated wire-schema upgrade. List chunk order lives in the row
//! payload, so the body only needs the logical element sequence.

use std::collections::VecDeque;

use anydb_base::cpu;
use anydb_frame::{Frame, FrameBody};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U32,
};

use crate::error::{Error, Result};

const LEN_BYTE_CNT: usize = 4;

/// Fixed big-endian element count that opens one item body.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ItemCount {
  cnt: U32,
}

/// Fixed big-endian length prefix of one item.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ItemLen {
  len: U32,
}

/// One decoded list chunk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListChunk {
  /// Elements in logical order.
  pub item_li: VecDeque<Vec<u8>>,
}

/// Encodes a list chunk into an adaptive frame.
pub(crate) fn encode_list_chunk(chunk: &ListChunk) -> Result<Vec<u8>> {
  let mut body = Vec::with_capacity(LEN_BYTE_CNT + chunk.item_li.len() * LEN_BYTE_CNT);
  encode_item_body(chunk.item_li.iter(), &mut body)?;
  Ok(Frame::pack_adaptive(&body)?)
}

/// Decodes a list chunk produced by [`encode_list_chunk`].
pub fn decode_list_chunk(raw: &[u8]) -> Result<ListChunk> {
  let body = Frame::unpack(raw)?;
  let raw = FrameBody::as_ref(&body);
  Ok(ListChunk {
    item_li: VecDeque::from(decode_item_body(raw)?),
  })
}

/// Encodes a list chunk into an adaptive frame.
pub fn encode_chunk(item_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let mut body = Vec::with_capacity(LEN_BYTE_CNT + item_li.len() * LEN_BYTE_CNT);
  encode_item_body(item_li.iter(), &mut body)?;
  Ok(Frame::pack_adaptive(&body)?)
}

/// Decodes a chunk produced by [`encode_chunk`].
pub fn decode_chunk(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  let body = Frame::unpack(raw)?;
  decode_item_body(FrameBody::as_ref(&body))
}

/// Encodes the inline item sequence carried inside `ValkeyMeta::ext_header`.
pub(crate) fn encode_inline_item_li(item_li: &[Vec<u8>]) -> Result<Vec<u8>> {
  let mut body = Vec::with_capacity(LEN_BYTE_CNT + item_li.len() * LEN_BYTE_CNT);
  encode_item_body(item_li.iter(), &mut body)?;
  Ok(body)
}

/// Decodes an inline item sequence produced by [`encode_inline_item_li`].
pub fn decode_inline_item_li(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  if raw.is_empty() {
    return Ok(Vec::new());
  }
  decode_item_body(raw)
}

fn encode_item_body<'a>(
  item_li: impl ExactSizeIterator<Item = &'a Vec<u8>>,
  out: &mut Vec<u8>,
) -> Result<()> {
  let cnt = u32::try_from(item_li.len()).map_err(|_| Error::ChunkLimit)?;
  out.extend_from_slice(ItemCount { cnt: U32::new(cnt) }.as_bytes());
  for item in item_li {
    cpu::checkpoint()?;
    let len = u32::try_from(item.len()).map_err(|_| Error::ChunkLimit)?;
    out.extend_from_slice(ItemLen { len: U32::new(len) }.as_bytes());
    out.extend_from_slice(item);
  }
  Ok(())
}

fn decode_item_body(raw: &[u8]) -> Result<Vec<Vec<u8>>> {
  let mut reader = ChunkReader { raw, pos: 0 };
  let cnt = reader.read_u32()? as usize;
  // Every element costs at least its four-byte length header, so a declared
  // count larger than the remaining bytes is corrupt and never pre-allocates.
  if cnt > raw.len() / LEN_BYTE_CNT {
    return Err(Error::CorruptChunk);
  }
  let mut item_li = Vec::with_capacity(cnt);
  for _ in 0..cnt {
    cpu::checkpoint()?;
    let len = reader.read_u32()? as usize;
    item_li.push(reader.read_bytes(len)?.to_vec());
  }
  if reader.pos != raw.len() {
    return Err(Error::CorruptChunk);
  }
  Ok(item_li)
}

struct ChunkReader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> ChunkReader<'a> {
  fn read_u32(&mut self) -> Result<u32> {
    let end = self
      .pos
      .checked_add(LEN_BYTE_CNT)
      .ok_or(Error::CorruptChunk)?;
    let raw = self.raw.get(self.pos..end).ok_or(Error::CorruptChunk)?;
    let (head, _) = ItemLen::ref_from_prefix(raw).map_err(|_| Error::CorruptChunk)?;
    self.pos = end;
    Ok(head.len.get())
  }

  fn read_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::CorruptChunk)?;
    let raw = self.raw.get(self.pos..end).ok_or(Error::CorruptChunk)?;
    self.pos = end;
    Ok(raw)
  }
}
