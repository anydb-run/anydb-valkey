//! Valkey RDB v10/v11 and Valkey 9 (80/81) binary encoder.
//!
//! The encoder writes the `valkey-ver` AUX field of a Valkey 9 stream and keeps
//! the Redis-compatible v10/v11 dialects byte-compatible with their peers.

use core::mem::take;

use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::little_endian::U64 as LeU64Wire,
};

use crate::{
  error::{Error, Result},
  rdb::{
    crc64::Crc64,
    model::{
      HashField, SnapshotEntry, SnapshotValue, StreamConsumer, StreamGroup, StreamId,
      StreamPending, StreamRecord,
    },
  },
};

/// AUX field opcode.
pub const RDB_OPCODE_AUX: u8 = 250;
/// Hash table resize hint opcode.
pub const RDB_OPCODE_RESIZEDB: u8 = 251;
/// Millisecond expiry opcode.
pub const RDB_OPCODE_EXPIRETIME_MS: u8 = 252;
/// Legacy second expiry opcode.
pub const RDB_OPCODE_EXPIRETIME: u8 = 253;
/// Database selector opcode.
pub const RDB_OPCODE_SELECTDB: u8 = 254;
/// End-of-file opcode.
pub const RDB_OPCODE_EOF: u8 = 255;
/// LRU idle-time opcode.
pub const RDB_OPCODE_IDLE: u8 = 248;
/// LFU frequency opcode.
pub const RDB_OPCODE_FREQ: u8 = 249;
/// Function library opcode.
pub const RDB_OPCODE_FUNCTION2: u8 = 245;
/// Foreign per-slot size annotation opcode.
pub const RDB_OPCODE_SLOT_INFO: u8 = 244;
/// Inline replication command opcode, RDB 81.
pub const RDB_OPCODE_UPDATE: u8 = 242;

/// String container type.
pub const RDB_TYPE_STRING: u8 = 0;
/// Plain list container type.
pub const RDB_TYPE_LIST: u8 = 1;
/// Plain set container type.
pub const RDB_TYPE_SET: u8 = 2;
/// Plain hash container type.
pub const RDB_TYPE_HASH: u8 = 4;
/// Sorted set with binary doubles.
pub const RDB_TYPE_ZSET_2: u8 = 5;
/// Set of integers.
pub const RDB_TYPE_SET_INTSET: u8 = 11;
/// Stream listpacks introduced with RDB 10.
pub const RDB_TYPE_STREAM_LISTPACKS_2: u8 = 19;
/// Hash listpack introduced with RDB 10.
pub const RDB_TYPE_HASH_LISTPACK: u8 = 16;
/// Sorted-set listpack introduced with RDB 10.
pub const RDB_TYPE_ZSET_LISTPACK: u8 = 17;
/// Quicklist of listpack nodes introduced with RDB 10.
pub const RDB_TYPE_LIST_QUICKLIST_2: u8 = 18;
/// Set listpack introduced with RDB 11.
pub const RDB_TYPE_SET_LISTPACK: u8 = 20;
/// Stream listpacks introduced with RDB 11.
pub const RDB_TYPE_STREAM_LISTPACKS_3: u8 = 21;
/// Hash with per-field deadlines, introduced with Valkey RDB 80.
pub const RDB_TYPE_HASH_2: u8 = 22;
/// Module object carrying explicit module metadata and opcodes.
pub(super) const RDB_TYPE_MODULE_2: u8 = 7;
/// Module opcode carrying one string payload.
pub(super) const RDB_MODULE_OPCODE_STRING: u8 = 5;
/// Module opcode terminating module data.
pub(super) const RDB_MODULE_OPCODE_EOF: u8 = 0;

/// Magic header width.
pub const RDB_MAGIC_LEN: usize = 9;
/// Trailer checksum width.
pub const RDB_CHECKSUM_LEN: usize = 8;
/// Width of the fixed listpack header: total bytes and element count.
pub const LISTPACK_HEAD_LEN: usize = 6;
/// Width of the fixed intset header: encoding and element count.
pub const INTSET_HEAD_LEN: usize = 8;

/// Sentinel deadline of a persistent hash field, stored as `-1` milliseconds.
pub const EXPIRY_NONE: u64 = u64::MAX;

/// Little-endian 64-bit word used by every fixed RDB trailer and timestamp.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(super) struct LeU64 {
  /// Raw little-endian word.
  pub(super) value: LeU64Wire,
}

impl LeU64 {
  /// Wraps one native value.
  #[inline]
  pub(super) const fn new(value: u64) -> Self {
    Self {
      value: LeU64Wire::new(value),
    }
  }

  /// Decodes one native value.
  #[inline]
  pub(super) const fn get(self) -> u64 {
    self.value.get()
  }
}

/// Nine-byte magic header of one RDB stream.
#[repr(C)]
#[derive(Debug, Clone, Copy, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(super) struct RdbMagic {
  /// ASCII magic bytes.
  pub(super) bytes: [u8; RDB_MAGIC_LEN],
}

/// Reads one little-endian 64-bit word and returns it with its width.
#[inline]
pub(super) fn read_le_u64(raw: &[u8]) -> Option<(u64, usize)> {
  let (word, rest) = LeU64::ref_from_prefix(raw).ok()?;
  Some((word.get(), raw.len() - rest.len()))
}

/// RDB dialect written for a PSYNC2 snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RdbVersion {
  /// RDB 10, used by Valkey 7.0 peers.
  V10,
  /// RDB 11, the last Redis-compatible version.
  V11,
  /// Valkey RDB 80, introduced with Valkey 9.0.
  V80,
  /// Valkey RDB 81, introduced with Valkey 9.2.
  V81,
}

impl RdbVersion {
  /// Nine-byte magic header.
  #[inline]
  #[must_use]
  pub const fn magic(self) -> &'static [u8; RDB_MAGIC_LEN] {
    match self {
      Self::V10 => b"REDIS0010",
      Self::V11 => b"REDIS0011",
      Self::V80 => b"VALKEY080",
      Self::V81 => b"VALKEY081",
    }
  }

  /// Numeric RDB version of this dialect.
  #[inline]
  #[must_use]
  pub const fn number(self) -> u32 {
    match self {
      Self::V10 => 10,
      Self::V11 => 11,
      Self::V80 => 80,
      Self::V81 => 81,
    }
  }

  /// Stream object type of this dialect.
  #[inline]
  #[must_use]
  pub const fn stream_type(self) -> u8 {
    match self {
      Self::V10 => RDB_TYPE_STREAM_LISTPACKS_2,
      Self::V11 | Self::V80 | Self::V81 => RDB_TYPE_STREAM_LISTPACKS_3,
    }
  }

  /// Whether per-field hash deadlines are representable.
  ///
  /// `RDB_TYPE_HASH_2` is a Valkey-defined type, so only the `VALKEY` magic
  /// dialects may emit it.
  #[inline]
  #[must_use]
  pub const fn supports_field_ttl(self) -> bool {
    matches!(self, Self::V80 | Self::V81)
  }

  /// Whether the dialect uses the `VALKEY` magic prefix.
  #[inline]
  #[must_use]
  pub const fn is_valkey_magic(self) -> bool {
    self.number() > 79
  }

  /// `valkey-ver` AUX value announced by this dialect.
  ///
  /// Valkey 9.2 raises the RDB 81 version field to `9.2.0`; RDB 80 stays at the
  /// Valkey 9.0 `9.0.0` value, and the Redis-compatible dialects keep it too so
  /// a subscriber always sees one consistent AUX field.
  #[inline]
  #[must_use]
  pub const fn valkey_ver(self) -> &'static [u8] {
    match self {
      Self::V81 => b"9.2.0",
      Self::V10 | Self::V11 | Self::V80 => b"9.0.0",
    }
  }

  /// Resolves the dialect declared by a nine-byte magic header.
  #[must_use]
  pub fn from_magic(magic: &[u8]) -> Option<Self> {
    [Self::V10, Self::V11, Self::V80, Self::V81]
      .into_iter()
      .find(|version| magic == version.magic().as_slice())
  }
}

/// Incremental RDB byte writer with a running CRC-64 trailer state.
#[derive(Debug, Clone)]
pub struct RdbWriter {
  buf: Vec<u8>,
  crc: Crc64,
  version: RdbVersion,
  finished: bool,
}

impl RdbWriter {
  /// Starts a new RDB stream with its magic header.
  #[must_use]
  pub fn new(version: RdbVersion) -> Self {
    let mut this = Self::new_value(version);
    let magic = RdbMagic {
      bytes: *version.magic(),
    };
    this.emit(magic.as_bytes());
    this
  }

  /// Starts a bare value writer with no snapshot header.
  ///
  /// The `DUMP` codec uses this to encode one object without the file magic,
  /// database selector or EOF opcode of a snapshot.
  #[must_use]
  pub fn new_value(version: RdbVersion) -> Self {
    Self {
      buf: Vec::with_capacity(1024),
      crc: Crc64::new(),
      version,
      finished: false,
    }
  }

  /// Dialect being written.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> RdbVersion {
    self.version
  }

  /// Bytes buffered since the last [`Self::take_chunk`].
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Whether no byte is buffered.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Moves the buffered bytes out and leaves an empty buffer behind.
  #[must_use]
  pub fn take_chunk(&mut self) -> Vec<u8> {
    take(&mut self.buf)
  }

  /// Writes one AUX key/value pair.
  pub fn aux(&mut self, key: &[u8], value: &[u8]) {
    self.emit(&[RDB_OPCODE_AUX]);
    self.raw_string(key);
    self.raw_string(value);
  }

  /// Selects the database of the following keys.
  pub fn select_db(&mut self, db_id: u64) {
    self.emit(&[RDB_OPCODE_SELECTDB]);
    self.encoded_len(db_id);
  }

  /// Writes the key and expiry counts of the selected database.
  pub fn resize_db(&mut self, db_size: u64, expires_size: u64) {
    self.emit(&[RDB_OPCODE_RESIZEDB]);
    self.encoded_len(db_size);
    self.encoded_len(expires_size);
  }

  /// Writes one absolute millisecond deadline.
  pub fn expire_ms(&mut self, expire_at_ms: u64) {
    self.emit(&[RDB_OPCODE_EXPIRETIME_MS]);
    self.emit_le_u64(expire_at_ms);
  }

  /// Writes one complete key record.
  ///
  /// # Errors
  ///
  /// Rejects a record after [`Self::finish`] and a hash with per-field
  /// deadlines in a dialect that cannot represent them.
  pub fn entry(&mut self, entry: &SnapshotEntry) -> Result<()> {
    if self.finished {
      return Err(Error::Rdb("writer already finished"));
    }
    // The object type is resolved before any byte is written, so a record the
    // dialect cannot represent never leaves a dangling expiry opcode behind.
    let value_type = self.value_type(&entry.value)?;
    if let Some(expire_at_ms) = entry.expire_at_ms {
      self.expire_ms(expire_at_ms);
    }
    self.header(value_type, &entry.key);
    self.value_body(&entry.value, value_type);
    Ok(())
  }

  /// Writes one bare object value without a key or expiry annotation.
  ///
  /// This is the single-value form carried by `DUMP`: the type byte precedes
  /// the body exactly like a snapshot record, but the user key is absent.
  ///
  /// # Errors
  ///
  /// Rejects a record after [`Self::finish`], a hash with per-field deadlines
  /// the dialect cannot represent and a sorted set with a NaN score.
  pub fn value(&mut self, value: &SnapshotValue) -> Result<()> {
    if self.finished {
      return Err(Error::Rdb("writer already finished"));
    }
    let value_type = self.value_type(value)?;
    self.emit(&[value_type]);
    self.value_body(value, value_type);
    Ok(())
  }

  /// Writes one module-typed value carrying a single string payload.
  ///
  /// `MODULE_2` framing is the standard RDB representation for types outside
  /// the core set: a module identifier followed by module opcodes terminated
  /// by an EOF opcode.
  ///
  /// # Errors
  ///
  /// Rejects a writer that already finished.
  pub fn module(&mut self, module_id: u64, payload: &[u8]) -> Result<()> {
    if self.finished {
      return Err(Error::Rdb("writer already finished"));
    }
    self.emit(&[RDB_TYPE_MODULE_2]);
    self.encoded_len(module_id);
    self.emit(&[RDB_MODULE_OPCODE_STRING]);
    self.raw_string(payload);
    self.emit(&[RDB_MODULE_OPCODE_EOF]);
    Ok(())
  }

  /// Validates one value and resolves its RDB object type.
  ///
  /// The body is validated before any byte is written, so a rejected value
  /// never leaves a dangling type byte behind.
  fn value_type(&self, value: &SnapshotValue) -> Result<u8> {
    if let SnapshotValue::Hash(field_li) = value {
      for field in field_li {
        if let Some(expire_at_ms) = field.expire_at_ms
          && expire_at_ms > i64::MAX as u64
        {
          return Err(Error::Rdb("hash field deadline is out of range"));
        }
      }
    }
    if let SnapshotValue::ZSet(item_li) = value
      && item_li.iter().any(|item| item.score.is_nan())
    {
      return Err(Error::Rdb("sorted-set score is NaN"));
    }
    Ok(match value {
      SnapshotValue::String(_) => RDB_TYPE_STRING,
      SnapshotValue::Hash(field_li) => self.hash_type(field_li)?,
      SnapshotValue::Set(_) => RDB_TYPE_SET,
      SnapshotValue::ZSet(_) => RDB_TYPE_ZSET_2,
      SnapshotValue::List(_) => RDB_TYPE_LIST,
      SnapshotValue::Stream(_) => self.version.stream_type(),
    })
  }

  /// Writes the body of one value selected by [`Self::value_type`].
  fn value_body(&mut self, value: &SnapshotValue, value_type: u8) {
    match value {
      SnapshotValue::String(raw) => self.raw_string(raw),
      SnapshotValue::Hash(field_li) => self.hash_body(field_li, value_type == RDB_TYPE_HASH_2),
      SnapshotValue::Set(member_li) => {
        self.encoded_len(member_li.len() as u64);
        for member in member_li {
          self.raw_string(member);
        }
      }
      SnapshotValue::ZSet(item_li) => {
        self.encoded_len(item_li.len() as u64);
        for item in item_li {
          self.raw_string(&item.member);
          self.emit_le_u64(item.score.to_bits());
        }
      }
      SnapshotValue::List(element_li) => {
        self.encoded_len(element_li.len() as u64);
        for element in element_li {
          self.raw_string(element);
        }
      }
      SnapshotValue::Stream(record) => self.stream(record),
    }
  }

  /// Appends the EOF opcode and the CRC-64 trailer.
  pub fn finish(&mut self) {
    if self.finished {
      return;
    }
    self.emit(&[RDB_OPCODE_EOF]);
    let checksum = LeU64::new(self.crc.digest());
    self.buf.extend_from_slice(checksum.as_bytes());
    self.finished = true;
  }

  /// Writes a type byte followed by the user key.
  fn header(&mut self, value_type: u8, key: &[u8]) {
    self.emit(&[value_type]);
    self.raw_string(key);
  }

  /// Resolves the hash object type of one record.
  ///
  /// This is the single field-deadline scan of an entry: the writer decides the
  /// type and the body from its result instead of rescanning the field list.
  fn hash_type(&self, field_li: &[HashField]) -> Result<u8> {
    let field_ttl = field_li.iter().any(|field| field.expire_at_ms.is_some());
    if !field_ttl {
      return Ok(RDB_TYPE_HASH);
    }
    if self.version.supports_field_ttl() {
      Ok(RDB_TYPE_HASH_2)
    } else {
      Err(Error::Rdb(
        "this RDB dialect cannot store hash field deadlines",
      ))
    }
  }

  /// Writes the body of one hash record selected by [`Self::hash_type`].
  fn hash_body(&mut self, field_li: &[HashField], field_ttl: bool) {
    self.encoded_len(field_li.len() as u64);
    for field in field_li {
      self.raw_string(&field.field);
      self.raw_string(&field.value);
      if field_ttl {
        // Valkey 9 reads a field deadline of -1 as persistent; an epoch-zero
        // deadline would expire the field as soon as the replica loads it.
        let expire_at_ms = match field.expire_at_ms {
          Some(expire_at_ms) => expire_at_ms,
          None => EXPIRY_NONE,
        };
        self.emit_le_u64(expire_at_ms);
      }
    }
  }

  /// Writes one stream record and its consumer groups.
  fn stream(&mut self, record: &StreamRecord) {
    self.encoded_len(record.listpack_li.len() as u64);
    for listpack in &record.listpack_li {
      self.raw_string(&listpack.id);
      self.raw_string(&listpack.body);
    }
    self.encoded_len(record.length);
    self.stream_id(record.last_id);
    self.stream_id(record.first_id);
    self.stream_id(record.max_deleted_id);
    self.encoded_len(record.entries_added);
    self.encoded_len(record.group_li.len() as u64);
    for group in &record.group_li {
      self.group(group);
    }
  }

  /// Writes one consumer group.
  fn group(&mut self, group: &StreamGroup) {
    self.raw_string(&group.name);
    self.stream_id(group.last_id);
    self.encoded_len(group.entries_read);
    self.pending(&group.pending_li);
    self.encoded_len(group.consumer_li.len() as u64);
    for consumer in &group.consumer_li {
      self.consumer(consumer);
    }
  }

  /// Writes one consumer with its acknowledged identifier list.
  fn consumer(&mut self, consumer: &StreamConsumer) {
    self.raw_string(&consumer.name);
    self.emit_le_u64(consumer.seen_time_ms);
    if self.version.number() >= 11 {
      self.emit_le_u64(consumer.active_time_ms);
    }
    self.encoded_len(consumer.pel_id_li.len() as u64);
    for id in &consumer.pel_id_li {
      self.emit(&id.to_wire());
    }
  }

  /// Writes a group pending-entry list including delivery metadata.
  fn pending(&mut self, pending_li: &[StreamPending]) {
    self.encoded_len(pending_li.len() as u64);
    for pending in pending_li {
      self.emit(&pending.id.to_wire());
      self.emit_le_u64(pending.delivery_time_ms);
      self.encoded_len(pending.delivery_count);
    }
  }

  /// Writes one 128-bit stream identifier.
  fn stream_id(&mut self, id: StreamId) {
    self.encoded_len(id.ms);
    self.encoded_len(id.seq);
  }

  /// Writes a raw length-prefixed byte string without integer or LZF coding.
  fn raw_string(&mut self, value: &[u8]) {
    self.encoded_len(value.len() as u64);
    self.emit(value);
  }

  /// Writes one RDB length using the canonical 6/14/32/64-bit encoding.
  fn encoded_len(&mut self, len: u64) {
    if len < (1 << 6) {
      self.emit(&[len as u8]);
    } else if len < (1 << 14) {
      let high = ((len >> 8) as u8) | 0x40;
      self.emit(&[high, len as u8]);
    } else if len <= u64::from(u32::MAX) {
      self.emit(&[0x80]);
      self.emit(&(len as u32).to_be_bytes());
    } else {
      self.emit(&[0x81]);
      self.emit(&len.to_be_bytes());
    }
  }

  /// Appends one little-endian 64-bit word.
  fn emit_le_u64(&mut self, value: u64) {
    let word = LeU64::new(value);
    self.emit(word.as_bytes());
  }

  /// Appends bytes and feeds them into the running checksum.
  fn emit(&mut self, data: &[u8]) {
    self.buf.extend_from_slice(data);
    self.crc.update(data);
  }
}

/// Encodes a complete snapshot with one database selection.
///
/// # Errors
///
/// Forwards a record encoding failure.
pub fn encode_snapshot(
  entry_li: &[SnapshotEntry],
  version: RdbVersion,
  db_size: u64,
  expires_size: u64,
) -> Result<Vec<u8>> {
  let mut writer = RdbWriter::new(version);
  writer.aux(b"valkey-ver", version.valkey_ver());
  writer.aux(b"redis-bits", b"64");
  let mut current_db = None;
  for entry in entry_li {
    if current_db != Some(entry.db_id) {
      writer.select_db(entry.db_id);
      writer.resize_db(db_size, expires_size);
      current_db = Some(entry.db_id);
    }
    writer.entry(entry)?;
  }
  writer.finish();
  Ok(writer.take_chunk())
}
