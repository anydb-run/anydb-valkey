//! Streaming RDB v10/v11 and Valkey 9 (80/81) decoder mirroring the encoder.
//!
//! [`RdbParser`] consumes arbitrary byte chunks and yields one complete
//! top-level item at a time, while [`RdbDecoder`] folds the database selector,
//! the expiry opcodes, the entry records and the RDB 81 inline commands into
//! [`RdbEntry`] values. The parser validates the magic header, the version, the
//! trailing CRC-64 and every declared length before allocating, so a malformed,
//! truncated or oversized frame fails with [`Error::Corrupt`] instead of growing
//! memory.

use core::result::Result as CoreResult;

use anydb_valkey_proto::{Error as ProtoError, RespDecoder, RespFrame};
use itoa::Buffer;
use zerocopy::{FromBytes, byteorder::little_endian::U32 as LeU32Wire};

use crate::{
  error::{Error, Result},
  rdb::{
    body::read_body,
    crc64::Crc64,
    lzf,
    model::{SnapshotEntry, SnapshotValue},
    write::{
      RDB_CHECKSUM_LEN, RDB_MAGIC_LEN, RDB_OPCODE_AUX, RDB_OPCODE_EOF, RDB_OPCODE_EXPIRETIME,
      RDB_OPCODE_EXPIRETIME_MS, RDB_OPCODE_FREQ, RDB_OPCODE_FUNCTION2, RDB_OPCODE_IDLE,
      RDB_OPCODE_RESIZEDB, RDB_OPCODE_SELECTDB, RDB_OPCODE_SLOT_INFO, RDB_OPCODE_UPDATE, RdbMagic,
      RdbVersion, read_le_u64,
    },
  },
};

/// Default cap of one undecoded record.
pub const DEFAULT_RDB_BUFFER_BYTES: usize = 128 * 1024 * 1024;
/// Default cap of one key, string, listpack or aux value.
pub const DEFAULT_RDB_STRING_BYTES: usize = 64 * 1024 * 1024;
/// Default cap of one container element count.
pub const DEFAULT_RDB_ELEMENT_CNT: u64 = 1 << 24;

/// Element slots preallocated before the payload proves its count.
pub(super) const PREALLOC_CAP: usize = 64;

/// Allocation and frame bounds of one decoder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdbLimit {
  /// Largest single record the parser may buffer before rejecting it.
  pub buffer_bytes: usize,
  /// Largest key, string, listpack or aux value accepted.
  pub string_bytes: usize,
  /// Largest element count one container may declare.
  pub element_cnt: u64,
}

impl Default for RdbLimit {
  #[inline]
  fn default() -> Self {
    Self {
      buffer_bytes: DEFAULT_RDB_BUFFER_BYTES,
      string_bytes: DEFAULT_RDB_STRING_BYTES,
      element_cnt: DEFAULT_RDB_ELEMENT_CNT,
    }
  }
}

/// One AUX metadata pair carried by a snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RdbAux {
  /// Metadata key.
  pub key: Vec<u8>,
  /// Metadata value.
  pub value: Vec<u8>,
}

/// One `RESIZEDB` hint carried by a snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdbResize {
  /// Advertised key count of the selected database.
  pub db_size: u64,
  /// Advertised expiring key count of the selected database.
  pub expires_size: u64,
}

/// One decoded top-level item of an RDB stream.
#[derive(Debug, Clone, PartialEq)]
pub enum RdbItem {
  /// Auxiliary metadata pair.
  Aux(RdbAux),
  /// Database selector.
  SelectDb(u64),
  /// Hash table resize hint.
  ResizeDb(RdbResize),
  /// Millisecond expiry of the next key.
  ExpireAtMs(u64),
  /// Legacy second expiry of the next key.
  ExpireAtSec(u64),
  /// One key record.
  Entry {
    /// User key bytes.
    key: Vec<u8>,
    /// Decoded container body.
    value: SnapshotValue,
  },
  /// One inline replication command carried by RDB 81.
  Update(Vec<Vec<u8>>),
  /// End of the stream, with the validated CRC-64 when it was written.
  Eof {
    /// Computed checksum, or `None` when the writer disabled it.
    checksum: Option<u64>,
  },
}

/// One decoded RDB stream record.
#[derive(Debug, Clone, PartialEq)]
pub enum RdbEntry {
  /// One snapshot key.
  Entry(SnapshotEntry),
  /// One inline replication command of RDB 81.
  Update(Vec<Vec<u8>>),
}

/// Outcome of one parsing attempt.
pub(super) enum Decoded<T> {
  /// A complete value and the absolute position after it.
  Done(T, usize),
  /// More input is required before the value can be decoded.
  Incomplete,
}

/// Result of one parsing attempt.
pub(super) type Attempt<T> = CoreResult<Decoded<T>, Error>;

/// One decoded RDB length: either a plain count or a special encoding selector.
enum LenValue {
  /// Plain 6/14/32/64-bit length.
  Len(u64),
  /// Special 8/16/32-bit integer or LZF selector.
  Special(u8),
}

/// Incremental RDB item parser.
#[derive(Debug, Clone)]
pub struct RdbParser {
  buf: Vec<u8>,
  pos: usize,
  crc: Crc64,
  limit: RdbLimit,
  version: Option<RdbVersion>,
  header_done: bool,
  eof: bool,
  eof_done: bool,
}

impl Default for RdbParser {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl RdbParser {
  /// Builds a parser with the default bounds.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limit(RdbLimit::default())
  }

  /// Builds a parser with explicit bounds.
  #[must_use]
  pub fn with_limit(limit: RdbLimit) -> Self {
    Self {
      buf: Vec::with_capacity(1024),
      pos: 0,
      crc: Crc64::new(),
      limit,
      version: None,
      header_done: false,
      eof: false,
      eof_done: false,
    }
  }

  /// Dialect declared by the magic header, once decoded.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> Option<RdbVersion> {
    self.version
  }

  /// Whether the EOF trailer was fully consumed.
  #[inline]
  #[must_use]
  pub const fn is_finished(&self) -> bool {
    self.eof_done
  }

  /// Bytes buffered after the last committed item.
  #[inline]
  #[must_use]
  pub const fn buffered_byte(&self) -> usize {
    self.buf.len() - self.pos
  }

  /// Appends one received chunk.
  pub fn feed(&mut self, chunk: &[u8]) {
    if self.pos > 0 {
      self.buf.drain(..self.pos);
      self.pos = 0;
    }
    self.buf.extend_from_slice(chunk);
  }

  /// Returns the next complete item, or `None` when more input is required.
  ///
  /// # Errors
  ///
  /// Rejects a bad magic header, an unsupported version, a malformed length, a
  /// record above the configured bound and a mismatching CRC-64.
  pub fn next_item(&mut self) -> Result<Option<RdbItem>> {
    loop {
      if self.eof_done {
        return Ok(None);
      }
      if !self.header_done {
        if self.available() < RDB_MAGIC_LEN {
          return self.stall();
        }
        let start = self.pos;
        let (magic, _) =
          RdbMagic::ref_from_prefix(&self.buf[start..]).map_err(|_| Error::Corrupt)?;
        let version = RdbVersion::from_magic(&magic.bytes).ok_or(Error::Corrupt)?;
        self.version = Some(version);
        self.commit(RDB_MAGIC_LEN);
        self.header_done = true;
      }
      if self.eof {
        if self.available() < RDB_CHECKSUM_LEN {
          return self.stall();
        }
        let start = self.pos;
        let (stored, width) =
          read_le_u64(&self.buf[start..start + RDB_CHECKSUM_LEN]).ok_or(Error::Corrupt)?;
        self.pos += width;
        self.eof_done = true;
        let computed = self.crc.digest();
        if stored != 0 && stored != computed {
          return Err(Error::Corrupt);
        }
        return Ok(Some(RdbItem::Eof {
          checksum: (stored != 0).then_some(computed),
        }));
      }
      if self.available() == 0 {
        return self.stall();
      }
      let start = self.pos;
      let opcode = self.buf[start];
      if opcode == RDB_OPCODE_EOF {
        self.commit(1);
        self.eof = true;
        continue;
      }
      let raw = &self.buf[start + 1..];
      // Opcodes that annotate the next record or carry out-of-band state are
      // consumed here and never surface as snapshot items.
      match opcode {
        RDB_OPCODE_IDLE => {
          let Decoded::Done((_, next), _) = plain_len(raw, 0)? else {
            return self.stall();
          };
          self.commit(1 + next);
          continue;
        }
        RDB_OPCODE_FREQ => {
          if raw.is_empty() {
            return self.stall();
          }
          self.commit(2);
          continue;
        }
        RDB_OPCODE_SLOT_INFO => {
          let Decoded::Done((_, next), _) = slot_info_len(raw)? else {
            return self.stall();
          };
          self.commit(1 + next);
          continue;
        }
        RDB_OPCODE_FUNCTION2 => {
          let Decoded::Done(_, next) = read_string(raw, 0, &self.limit)? else {
            return self.stall();
          };
          self.commit(1 + next);
          continue;
        }
        RDB_OPCODE_UPDATE => {
          // Inline replication commands are only defined from version 81 on.
          if self.version.is_none_or(|version| version.number() < 81) {
            return Err(Error::Corrupt);
          }
          let Decoded::Done(arg_li, next) = parse_resp_command(raw, &self.limit)? else {
            return self.stall();
          };
          self.commit(1 + next);
          return Ok(Some(RdbItem::Update(arg_li)));
        }
        _ => {}
      }
      let version = self.version.ok_or(Error::Corrupt)?;
      let item = match opcode {
        RDB_OPCODE_AUX => aux_item(raw, &self.limit),
        RDB_OPCODE_SELECTDB => match plain_len(raw, 0)? {
          Decoded::Done((db_id, next), _) => Ok(Decoded::Done(RdbItem::SelectDb(db_id), next)),
          Decoded::Incomplete => Ok(Decoded::Incomplete),
        },
        RDB_OPCODE_RESIZEDB => resize_item(raw),
        RDB_OPCODE_EXPIRETIME_MS => expire_item(raw, true),
        RDB_OPCODE_EXPIRETIME => expire_item(raw, false),
        value_type => entry_item(raw, value_type, version, &self.limit),
      }?;
      let Decoded::Done(item, next) = item else {
        return self.stall();
      };
      self.commit(1 + next);
      return Ok(Some(item));
    }
  }

  /// Bytes buffered but not yet committed.
  #[inline]
  fn available(&self) -> usize {
    self.buf.len() - self.pos
  }

  /// Reports a truncated record, rejecting one that exceeds the buffer bound.
  fn stall(&self) -> Result<Option<RdbItem>> {
    if self.available() > self.limit.buffer_bytes {
      return Err(Error::Corrupt);
    }
    Ok(None)
  }

  /// Feeds `cnt` committed bytes into the running checksum.
  fn commit(&mut self, cnt: usize) {
    self.crc.update(&self.buf[self.pos..self.pos + cnt]);
    self.pos += cnt;
  }
}

/// Incremental decoder folding RDB items into consistent snapshot entries.
#[derive(Debug, Clone)]
pub struct RdbDecoder {
  parser: RdbParser,
  db_id: u64,
  expire_at_ms: Option<u64>,
  aux_li: Vec<RdbAux>,
  resize_li: Vec<RdbResize>,
  checksum: Option<u64>,
  finished: bool,
}

impl Default for RdbDecoder {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl RdbDecoder {
  /// Builds a decoder with the default bounds.
  #[must_use]
  pub fn new() -> Self {
    Self::with_limit(RdbLimit::default())
  }

  /// Builds a decoder with explicit bounds.
  #[must_use]
  pub fn with_limit(limit: RdbLimit) -> Self {
    Self {
      parser: RdbParser::with_limit(limit),
      db_id: 0,
      expire_at_ms: None,
      aux_li: Vec::new(),
      resize_li: Vec::new(),
      checksum: None,
      finished: false,
    }
  }

  /// Appends one received chunk.
  pub fn feed(&mut self, chunk: &[u8]) {
    self.parser.feed(chunk);
  }

  /// Dialect declared by the magic header, once decoded.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> Option<RdbVersion> {
    self.parser.version()
  }

  /// Whether the EOF trailer was already decoded.
  #[inline]
  #[must_use]
  pub const fn is_finished(&self) -> bool {
    self.finished
  }

  /// Bytes buffered after the last decoded entry.
  #[inline]
  #[must_use]
  pub const fn buffered_byte(&self) -> usize {
    self.parser.buffered_byte()
  }

  /// Trailing CRC-64, or `None` when the writer disabled it.
  #[inline]
  #[must_use]
  pub const fn checksum(&self) -> Option<u64> {
    self.checksum
  }

  /// AUX pairs decoded so far.
  #[inline]
  #[must_use]
  pub fn aux_li(&self) -> &[RdbAux] {
    &self.aux_li
  }

  /// `RESIZEDB` hints decoded so far.
  #[inline]
  #[must_use]
  pub fn resize_li(&self) -> &[RdbResize] {
    &self.resize_li
  }

  /// Returns the next decoded snapshot entry or inline update command.
  ///
  /// # Errors
  ///
  /// Forwards every parser rejection, plus a second expiry opcode without an
  /// intervening key.
  pub fn next_entry(&mut self) -> Result<Option<RdbEntry>> {
    loop {
      let Some(item) = self.parser.next_item()? else {
        return Ok(None);
      };
      match item {
        RdbItem::Aux(aux) => self.aux_li.push(aux),
        RdbItem::SelectDb(db_id) => {
          self.db_id = db_id;
          self.expire_at_ms = None;
        }
        RdbItem::ResizeDb(resize) => self.resize_li.push(resize),
        RdbItem::ExpireAtMs(expire_at_ms) | RdbItem::ExpireAtSec(expire_at_ms) => {
          if self.expire_at_ms.replace(expire_at_ms).is_some() {
            return Err(Error::Corrupt);
          }
        }
        RdbItem::Entry { key, value } => {
          return Ok(Some(RdbEntry::Entry(SnapshotEntry {
            db_id: self.db_id,
            key,
            expire_at_ms: self.expire_at_ms.take(),
            value,
          })));
        }
        // An inline command never interrupts the key that follows it, so the
        // pending expiry stays armed across the update.
        RdbItem::Update(arg_li) => return Ok(Some(RdbEntry::Update(arg_li))),
        RdbItem::Eof { checksum } => {
          // An expiry opcode must be followed by the key it belongs to, so a
          // dangling one right before `EOF` marks a truncated snapshot.
          if self.expire_at_ms.is_some() {
            return Err(Error::Corrupt);
          }
          self.checksum = checksum;
          self.finished = true;
          return Ok(None);
        }
      }
    }
  }

  /// Drains every pending entry and validates the EOF trailer.
  ///
  /// # Errors
  ///
  /// Rejects a stream that ends before its EOF trailer or that carries a
  /// malformed record.
  pub fn finish(&mut self) -> Result<()> {
    while self.next_entry()?.is_some() {}
    if self.finished {
      Ok(())
    } else {
      Err(Error::Corrupt)
    }
  }
}

/// Decodes one complete snapshot byte string.
///
/// # Errors
///
/// Forwards every decoder rejection.
pub fn decode_snapshot(raw: &[u8]) -> Result<Vec<SnapshotEntry>> {
  let mut decoder = RdbDecoder::new();
  decoder.feed(raw);
  let mut entry_li = Vec::new();
  while let Some(entry) = decoder.next_entry()? {
    // Inline update commands are stream writes, not snapshot content; callers
    // that replicate them drive `RdbDecoder::next_entry` directly.
    if let RdbEntry::Entry(entry) = entry {
      entry_li.push(entry);
    }
  }
  decoder.finish()?;
  if decoder.buffered_byte() != 0 {
    return Err(Error::Corrupt);
  }
  Ok(entry_li)
}

/// Borrows `len` bytes at `at`.
pub(super) fn slice_at(raw: &[u8], at: usize, len: usize) -> Option<&[u8]> {
  at.checked_add(len).and_then(|end| raw.get(at..end))
}

/// Reads one RDB length, decoding the 6/14/32/64-bit forms and the special
/// string selector. The returned position is absolute.
fn read_len_value(raw: &[u8], at: usize) -> Attempt<LenValue> {
  let Some(&first) = raw.get(at) else {
    return Ok(Decoded::Incomplete);
  };
  let next = at + 1;
  match first >> 6 {
    0 => Ok(Decoded::Done(LenValue::Len(u64::from(first & 0x3F)), next)),
    1 => {
      let Some(&second) = raw.get(next) else {
        return Ok(Decoded::Incomplete);
      };
      let len = (u64::from(first & 0x3F) << 8) | u64::from(second);
      Ok(Decoded::Done(LenValue::Len(len), next + 1))
    }
    2 => match first {
      0x80 => {
        let Some(bytes) = slice_at(raw, next, 4) else {
          return Ok(Decoded::Incomplete);
        };
        let len = u64::from(u32::from_be_bytes(
          bytes.try_into().map_err(|_| Error::Corrupt)?,
        ));
        Ok(Decoded::Done(LenValue::Len(len), next + 4))
      }
      0x81 => {
        let Some(bytes) = slice_at(raw, next, 8) else {
          return Ok(Decoded::Incomplete);
        };
        let len = u64::from_be_bytes(bytes.try_into().map_err(|_| Error::Corrupt)?);
        Ok(Decoded::Done(LenValue::Len(len), next + 8))
      }
      _ => Err(Error::Corrupt),
    },
    _ => Ok(Decoded::Done(LenValue::Special(first & 0x3F), next)),
  }
}

/// Reads one plain count and its absolute end position.
pub(super) fn plain_len(raw: &[u8], at: usize) -> Attempt<(u64, usize)> {
  match read_len_value(raw, at)? {
    Decoded::Done(LenValue::Len(len), next) => Ok(Decoded::Done((len, next), next)),
    Decoded::Done(LenValue::Special(_), _) => Err(Error::Corrupt),
    Decoded::Incomplete => Ok(Decoded::Incomplete),
  }
}

/// Reads one element count, rejecting a count above the configured bound.
pub(super) fn element_cnt(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<(usize, usize)> {
  let Decoded::Done((cnt, next), _) = plain_len(raw, at)? else {
    return Ok(Decoded::Incomplete);
  };
  if cnt > limit.element_cnt {
    return Err(Error::Corrupt);
  }
  Ok(Decoded::Done((cnt as usize, next), next))
}

/// Reads one length-prefixed string, expanding integer and LZF encodings.
pub(super) fn read_string(raw: &[u8], at: usize, limit: &RdbLimit) -> Attempt<Vec<u8>> {
  match read_len_value(raw, at)? {
    Decoded::Incomplete => Ok(Decoded::Incomplete),
    Decoded::Done(LenValue::Len(len), next) => {
      if len > limit.string_bytes as u64 {
        return Err(Error::Corrupt);
      }
      let len = len as usize;
      let Some(bytes) = slice_at(raw, next, len) else {
        return Ok(Decoded::Incomplete);
      };
      Ok(Decoded::Done(bytes.to_vec(), next + len))
    }
    Decoded::Done(LenValue::Special(kind), next) => special_string(raw, next, kind, limit),
  }
}

/// Decodes one special string form: 8/16/32-bit integer or LZF compressed body.
fn special_string(raw: &[u8], at: usize, kind: u8, limit: &RdbLimit) -> Attempt<Vec<u8>> {
  match kind {
    0 => {
      let Some(bytes) = slice_at(raw, at, 1) else {
        return Ok(Decoded::Incomplete);
      };
      let value = i64::from(bytes[0] as i8);
      Ok(Decoded::Done(int_bytes(value), at + 1))
    }
    1 => {
      let Some(bytes) = slice_at(raw, at, 2) else {
        return Ok(Decoded::Incomplete);
      };
      let value = i64::from(i16::from_le_bytes(
        bytes.try_into().map_err(|_| Error::Corrupt)?,
      ));
      Ok(Decoded::Done(int_bytes(value), at + 2))
    }
    2 => {
      let Some(bytes) = slice_at(raw, at, 4) else {
        return Ok(Decoded::Incomplete);
      };
      let value = i64::from(i32::from_le_bytes(
        bytes.try_into().map_err(|_| Error::Corrupt)?,
      ));
      Ok(Decoded::Done(int_bytes(value), at + 4))
    }
    3 => {
      let Decoded::Done((compressed_len, next), _) = plain_len(raw, at)? else {
        return Ok(Decoded::Incomplete);
      };
      let Decoded::Done((plain_len, body_at), _) = plain_len(raw, next)? else {
        return Ok(Decoded::Incomplete);
      };
      if plain_len > limit.string_bytes as u64 || compressed_len > limit.string_bytes as u64 {
        return Err(Error::Corrupt);
      }
      let compressed_len = compressed_len as usize;
      let Some(compressed) = slice_at(raw, body_at, compressed_len) else {
        return Ok(Decoded::Incomplete);
      };
      let body = lzf::decompress(compressed, plain_len as usize)?;
      Ok(Decoded::Done(body, body_at + compressed_len))
    }
    _ => Err(Error::Corrupt),
  }
}

/// Renders one RDB integer string as decimal bytes.
fn int_bytes(value: i64) -> Vec<u8> {
  let mut text = Buffer::new();
  text.format(value).as_bytes().to_vec()
}

/// Decodes one AUX pair.
fn aux_item(raw: &[u8], limit: &RdbLimit) -> Attempt<RdbItem> {
  let Decoded::Done(key, key_next) = read_string(raw, 0, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done(value, value_next) = read_string(raw, key_next, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    RdbItem::Aux(RdbAux { key, value }),
    value_next,
  ))
}

/// Decodes one `RESIZEDB` hint.
fn resize_item(raw: &[u8]) -> Attempt<RdbItem> {
  let Decoded::Done((db_size, db_next), _) = plain_len(raw, 0)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((expires_size, expires_next), _) = plain_len(raw, db_next)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(
    RdbItem::ResizeDb(RdbResize {
      db_size,
      expires_size,
    }),
    expires_next,
  ))
}

/// Consumes the slot id, key count and expiring count of a `SLOT_INFO` record.
fn slot_info_len(raw: &[u8]) -> Attempt<(u64, usize)> {
  let Decoded::Done((slot_id, first), _) = plain_len(raw, 0)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((_, second), _) = plain_len(raw, first)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done((_, third), _) = plain_len(raw, second)? else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done((slot_id, third), third))
}

/// Parses one complete RESP command embedded by the `UPDATE` opcode.
fn parse_resp_command(raw: &[u8], limit: &RdbLimit) -> Attempt<Vec<Vec<u8>>> {
  let mut decoder = RespDecoder::new(raw);
  let frame = match decoder.next_frame() {
    Ok(Some(frame)) => frame,
    Ok(None) | Err(ProtoError::Incomplete) => return Ok(Decoded::Incomplete),
    Err(_) => return Err(Error::Corrupt),
  };
  let used = decoder.position();
  if used == 0 || used > limit.buffer_bytes {
    return Err(Error::Corrupt);
  }
  let RespFrame::Array(Some(item_li)) = frame else {
    return Err(Error::Corrupt);
  };
  if item_li.is_empty() {
    return Err(Error::Corrupt);
  }
  let mut arg_li = Vec::with_capacity(item_li.len());
  for item in item_li {
    match item {
      RespFrame::Bulk(Some(raw)) | RespFrame::Simple(raw) => arg_li.push(raw.to_vec()),
      _ => return Err(Error::Corrupt),
    }
  }
  Ok(Decoded::Done(arg_li, used))
}

/// Decodes one millisecond or legacy second expiry.
fn expire_item(raw: &[u8], millisecond: bool) -> Attempt<RdbItem> {
  if millisecond {
    let Some((value, used)) = read_le_u64(raw) else {
      return Ok(Decoded::Incomplete);
    };
    Ok(Decoded::Done(RdbItem::ExpireAtMs(value), used))
  } else {
    let Some(bytes) = slice_at(raw, 0, 4) else {
      return Ok(Decoded::Incomplete);
    };
    let (sec, _) = LeU32Wire::ref_from_prefix(bytes).map_err(|_| Error::Corrupt)?;
    let value = u64::from(sec.get())
      .checked_mul(1000)
      .ok_or(Error::Corrupt)?;
    Ok(Decoded::Done(RdbItem::ExpireAtSec(value), 4))
  }
}

/// Decodes one key record of the given RDB type.
fn entry_item(
  raw: &[u8],
  value_type: u8,
  version: RdbVersion,
  limit: &RdbLimit,
) -> Attempt<RdbItem> {
  let Decoded::Done(key, key_next) = read_string(raw, 0, limit)? else {
    return Ok(Decoded::Incomplete);
  };
  let Decoded::Done(value, body_next) = read_body(raw, key_next, value_type, version, limit)?
  else {
    return Ok(Decoded::Incomplete);
  };
  Ok(Decoded::Done(RdbItem::Entry { key, value }, body_next))
}
