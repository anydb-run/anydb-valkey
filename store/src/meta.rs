//! Versioned container metadata carried in one framed value.
//!
//! The fixed header stays compact so an inline container costs a single `Get`.
//! A larger container points at its external rows through `ext_header`, which
//! keeps future encoding extensions out of the hot fields.
//!
//! The header is the irreversible v1 on-disk baseline: every persisted row
//! carries a `format_ver` byte and a `meta_flags` bit set that no later format
//! may reinterpret. The flags give container-wide markers a permanent home
//! that is independent of the per-kind `encoding` byte.

use core::mem::size_of;

use anydb_frame::{Frame, FrameBody};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I64, U32, U64},
};

use crate::{
  Error, Result,
  hash::HASH_ENC_EXTERNAL,
  json::JSON_ENC_CHUNKED,
  key::{LIST_ENC_AUTOID, LIST_ENC_CHUNKED, ValkeyType},
  set::SET_ENC_EXTERNAL,
  zset::ZSET_ENC_EXTERNAL,
};

/// Private bit in `ValkeyMeta::encoding` marking an adaptive BCT in memory.
///
/// Persisted rows store this only in `MetaHeader::meta_flags` (`META_FLAG_BCT_ENABLED`).
const META_INMEM_BCT_BIT: u8 = 0x80;
/// Mask selecting the container-specific encoding tag.
pub const ENCODING_MASK: u8 = 0x7F;

/// Current on-disk metadata format version.
pub const META_FORMAT_VER_V1: u8 = 1;
/// The container version owns rows outside its metadata row.
pub const META_FLAG_HAS_EXTERNAL: u8 = 0x01;
/// The exact length lives in the sharded counters.
pub const META_FLAG_LEN_SHARDED: u8 = 0x02;
/// An adaptive bucket count tree is materialized.
pub const META_FLAG_BCT_ENABLED: u8 = 0x04;
/// Encoding tag of an inline string.
pub(crate) const STRING_ENC_INLINE: u8 = 0;
/// Encoding tag of a chunked string.
pub(crate) const STRING_ENC_CHUNKED: u8 = 1;
/// Encoding tag of a canonical signed 64-bit integer stored inline.
pub const STRING_ENC_INT64: u8 = 2;
/// Encoded width of one inline `STRING_ENC_INT64` value.
pub const STRING_INT64_BYTES: usize = 8;

/// Fixed big-endian v1 header carried before the extension bytes.
///
/// `format_ver`, `encoding` and `meta_flags` occupy the first four bytes so a
/// reader can validate the format before touching any multi-byte field.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct MetaHeader {
  format_ver: u8,
  kind: u8,
  encoding: u8,
  meta_flags: u8,
  version: U64,
  expire_at_ms: U64,
  exact_len: I64,
  reserved: U32,
}

/// Encoded width of [`MetaHeader`].
pub(crate) const META_HEADER_LEN: usize = size_of::<MetaHeader>();

/// Metadata row of one Valkey container.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValkeyMeta {
  /// Container kind.
  pub kind: ValkeyType,
  /// Monotonic container version assigned on creation or promotion.
  pub version: u64,
  /// Expiry deadline in Unix milliseconds; zero means persistent.
  pub expire_at_ms: u64,
  /// Container-specific encoding tag; bit 7 is the BCT-enabled flag.
  pub encoding: u8,
  /// Length representation tag for very large containers.
  pub len_mode: u8,
  /// Exact element count, or `-1` when the length is sharded.
  pub exact_len: i64,
  /// Encoding extension bytes.
  pub ext_header: Vec<u8>,
}

impl ValkeyMeta {
  /// Builds an empty persistent metadata row.
  #[inline]
  #[must_use]
  pub const fn new(kind: ValkeyType, version: u64) -> Self {
    Self {
      kind,
      version,
      expire_at_ms: 0,
      encoding: 0,
      len_mode: 0,
      exact_len: 0,
      ext_header: Vec::new(),
    }
  }

  /// Attaches encoding extension bytes.
  #[inline]
  #[must_use]
  pub fn with_ext_header(mut self, ext_header: Vec<u8>) -> Self {
    self.ext_header = ext_header;
    self
  }

  /// Container-specific encoding tag without the BCT flag.
  #[inline]
  #[must_use]
  pub const fn encoding_tag(&self) -> u8 {
    self.encoding & ENCODING_MASK
  }

  /// Whether an adaptive bucket count tree is materialized.
  #[inline]
  #[must_use]
  pub const fn bct_enabled(&self) -> bool {
    self.encoding & META_INMEM_BCT_BIT != 0
  }

  /// Enables or disables the adaptive bucket count tree.
  #[inline]
  pub fn set_bct_enabled(&mut self, enabled: bool) {
    if enabled {
      self.encoding |= META_INMEM_BCT_BIT;
    } else {
      self.encoding &= !META_INMEM_BCT_BIT;
    }
  }

  /// Returns this metadata with the BCT flag set or cleared.
  #[inline]
  #[must_use]
  pub fn with_bct_enabled(mut self, enabled: bool) -> Self {
    self.set_bct_enabled(enabled);
    self
  }

  /// Whether this container version owns rows outside its metadata row.
  ///
  /// This is the single source of truth shared by the store and queue planes:
  /// dropping a container enqueues GC exactly when its external interval is
  /// non-empty, so no encoding (including list, stream and their inline forms)
  /// can leak rows because one plane forgot another plane's layout.
  #[inline]
  #[must_use]
  pub fn owns_external_rows(&self) -> bool {
    match self.kind {
      ValkeyType::String => self.encoding_tag() == STRING_ENC_CHUNKED,
      ValkeyType::Hash => self.encoding_tag() == HASH_ENC_EXTERNAL,
      ValkeyType::Set => self.encoding_tag() == SET_ENC_EXTERNAL,
      ValkeyType::ZSet => self.encoding_tag() == ZSET_ENC_EXTERNAL,
      ValkeyType::List => {
        matches!(self.encoding_tag(), LIST_ENC_CHUNKED | LIST_ENC_AUTOID)
      }
      // A stream always keeps its state in `G`/`I` rows once it owns a group,
      // pending entry or entry row, so its whole interval is reclaimed.
      ValkeyType::Stream => true,
      // A dense HyperLogLog is 12 KiB carried inline in `ext_header`.
      ValkeyType::Hll => false,
      ValkeyType::Json => self.encoding_tag() == JSON_ENC_CHUNKED,
    }
  }
}

/// Encodes metadata into an adaptive frame with zero modification sequence.
pub fn encode_meta(meta: &ValkeyMeta) -> Result<Vec<u8>> {
  encode_meta_with_seq(meta, 0)
}

/// Encodes metadata into an adaptive frame carrying `mod_seq` in `reserved`.
pub fn encode_meta_with_seq(meta: &ValkeyMeta, mod_seq: u32) -> Result<Vec<u8>> {
  let header = MetaHeader {
    format_ver: META_FORMAT_VER_V1,
    kind: meta.kind.tag(),
    encoding: meta.encoding_tag(),
    meta_flags: meta_flags_of(meta),
    version: U64::new(meta.version),
    expire_at_ms: U64::new(meta.expire_at_ms),
    exact_len: I64::new(meta.exact_len),
    reserved: U32::new(mod_seq),
  };
  let mut body = Vec::with_capacity(META_HEADER_LEN + meta.ext_header.len());
  body.extend_from_slice(header.as_bytes());
  body.extend_from_slice(&meta.ext_header);
  Ok(Frame::pack_adaptive(&body)?)
}

/// Decodes a metadata frame produced by [`encode_meta`].
pub fn decode_meta(raw: &[u8]) -> Result<ValkeyMeta> {
  decode_meta_with_seq(raw).map(|(meta, _)| meta)
}

/// Decodes a metadata frame and its persisted `mod_seq`.
pub fn decode_meta_with_seq(raw: &[u8]) -> Result<(ValkeyMeta, u32)> {
  let body = Frame::unpack(raw)?;
  let raw = FrameBody::as_ref(&body);
  let (header, ext) = MetaHeader::ref_from_prefix(raw).map_err(|_| Error::CorruptMeta)?;
  if header.format_ver != META_FORMAT_VER_V1 || header.encoding & !ENCODING_MASK != 0 {
    return Err(Error::CorruptMeta);
  }
  let kind_tag = header.kind;
  let kind = ValkeyType::from_tag(kind_tag).ok_or(Error::TypeTag(kind_tag))?;
  let mut meta = ValkeyMeta {
    kind,
    version: header.version.get(),
    expire_at_ms: header.expire_at_ms.get(),
    encoding: header.encoding,
    len_mode: u8::from(header.meta_flags & META_FLAG_LEN_SHARDED != 0),
    exact_len: header.exact_len.get(),
    ext_header: ext.to_vec(),
  };
  if header.meta_flags & META_FLAG_BCT_ENABLED != 0 {
    meta.set_bct_enabled(true);
  }
  // The persisted flag set must agree with the encoding it describes, so a
  // container that gained or lost external rows can never hide behind a stale
  // header.
  if (header.meta_flags & META_FLAG_HAS_EXTERNAL != 0) != meta.owns_external_rows() {
    return Err(Error::CorruptMeta);
  }
  Ok((meta, header.reserved.get()))
}

/// Derives the persisted flag set of one metadata row.
fn meta_flags_of(meta: &ValkeyMeta) -> u8 {
  let mut flags = 0;
  if meta.owns_external_rows() {
    flags |= META_FLAG_HAS_EXTERNAL;
  }
  if meta.len_mode != 0 {
    flags |= META_FLAG_LEN_SHARDED;
  }
  if meta.bct_enabled() {
    flags |= META_FLAG_BCT_ENABLED;
  }
  flags
}
