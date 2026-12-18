//! Extension header shared by chunked and AutoID lists.
//!
//! Both encodings keep variable-length chunks ordered by their chunk key, so
//! the header only freezes the chunk item ceiling at creation time. A later
//! configuration change therefore never reinterprets existing chunk bounds.

use anydb_valkey_store::ValkeyMeta;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U16,
};

use crate::{
  cfg::DEFAULT_CHUNK_ITEM_MAX,
  error::{Error, Result},
};

/// Current on-disk format version of one list extension header.
///
/// Version 2 introduced the fixed-width payload header and the per-version
/// chunk length directory. Version 1 metadata is rejected explicitly instead
/// of being misinterpreted through the newer layout.
pub(crate) const LIST_EXT_FORMAT_VER: u8 = 2;

/// Fixed big-endian extension header of one chunked or AutoID list.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ListExtHeader {
  chunk_width: U16,
  format_ver: u8,
  reserved: u8,
}

/// Decodes the extension header of one chunked or AutoID list.
fn decode(meta: &ValkeyMeta) -> Result<i64> {
  let (header, rest) =
    ListExtHeader::ref_from_prefix(meta.ext_header.as_slice()).map_err(|_| Error::CorruptList)?;
  if !rest.is_empty() {
    return Err(Error::CorruptList);
  }
  if header.format_ver != LIST_EXT_FORMAT_VER {
    return Err(Error::CorruptList);
  }
  let width = usize::from(header.chunk_width.get());
  if width == 0 || width > DEFAULT_CHUNK_ITEM_MAX {
    return Err(Error::CorruptList);
  }
  i64::try_from(width).map_err(|_| Error::CorruptList)
}

/// Persisted chunk width of one chunked or AutoID list.
pub(crate) fn chunk_width(meta: &ValkeyMeta) -> Result<i64> {
  decode(meta)
}

/// Stores the chunk width of one chunked or AutoID list.
pub(crate) fn set_chunk_width(meta: &mut ValkeyMeta, width: i64) -> Result<()> {
  encode(meta, width)
}

fn encode(meta: &mut ValkeyMeta, width: i64) -> Result<()> {
  let width = u16::try_from(width).map_err(|_| Error::CorruptList)?;
  if width == 0 || usize::from(width) > DEFAULT_CHUNK_ITEM_MAX {
    return Err(Error::CorruptList);
  }
  let header = ListExtHeader {
    chunk_width: U16::new(width),
    format_ver: LIST_EXT_FORMAT_VER,
    reserved: 0,
  };
  meta.ext_header = header.as_bytes().to_vec();
  Ok(())
}
