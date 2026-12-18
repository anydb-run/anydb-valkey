//! Reserved org-level system keys and their fixed zerocopy layouts.
//!
//! These keys live beside `SYS_VALKEY_GC`, never under a user `v{tid}` prefix.
//! Each layout is a `#[repr(C)]` `Unaligned` struct, so encoding and decoding use
//! `zerocopy` instead of hand-written byte offsets.

use core::mem::size_of;

use anydb_base::{OrgId, ValkeyDbHead, strinc, tso_physical_ms};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
  byteorder::big_endian::{I64, U32, U64},
};

use crate::{
  Error, Result,
  gc_key::OrgDbHead,
  key::{
    ByteRange, SYS_VALKEY_DB_DIR, SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END, SYS_VALKEY_DBMEM,
    SYS_VALKEY_FUNC, SYS_VALKEY_GC, SYS_VALKEY_GC_END, SYS_VALKEY_MEM, SYS_VALKEY_PREFIX_LI,
    SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END, SYS_VALKEY_SCRIPT, SYS_VALKEY_VMEM,
    gc_queue_end as key_gc_queue_end,
  },
  phys_db::{DbSpace, PhysDb},
};

/// Width of a SHA-1 script digest.
pub const SHA1_LEN: usize = 20;
/// Background retention of one pub/sub registry row.
///
/// Rows older than this are reclaimed by the same bounded GC pass that drains
/// discarded container versions, so a disconnected channel does not leak.
pub const PUBSUB_RETENTION_MS: u64 = 60_000;

/// Fixed head of one org script cache key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct ScriptKeyHead {
  pub(crate) org_id: U64,
  pub(crate) sha1: [u8; SHA1_LEN],
  pub(crate) flush_epoch: U64,
}

/// Fixed head of one function library key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct FuncKeyHead {
  pub(crate) org_id: U64,
}

/// Tag in `PubSubTagHead::tag` marking an ordinary or sharded pub/sub message.
const PUBSUB_MSG_TAG: u8 = 0;

/// Tag in `PubSubTagHead::tag` marking a cross-node container wake signal.
const WAKE_SIGNAL_TAG: u8 = 2;

/// Fixed org+tag prefix shared by every `SYS_VALKEY_PUBSUB` row.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct PubSubKeyHead {
  pub(crate) org_id: U64,
  pub(crate) tag: u8,
}

/// Fixed head of one time-first pub/sub message key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct PubSubMsgKeyHead {
  pub(crate) org_id: U64,
  pub(crate) tag: u8,
  pub(crate) ts_seq: U64,
  pub(crate) is_shard: u8,
}

/// Fixed head of a container wake signal key under [`SYS_VALKEY_PUBSUB`].
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct WakeKeyHead {
  pub(crate) org_gen: U64,
  pub(crate) space: u8,
  pub(crate) db_id: U64,
  pub(crate) key_len: U32,
}

/// Fixed tail carrying the timestamp or sequence of one wake signal entry.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct PubSubKeyTail {
  pub(crate) ts_seq: U64,
}

/// Fixed key of one logical-to-physical database map entry.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct DbMapKey {
  pub(crate) org_id: U64,
  pub(crate) logical_db_id: U64,
}

/// Fixed value of one logical-to-physical database map entry.
///
/// The v1 layout starts with `format_ver` and ends with `flags`, so a binding
/// records whether the physical range it names ever rotated and can therefore
/// own external rows. A later format may never reinterpret these two bytes.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct DbMapValue {
  pub(crate) format_ver: u8,
  pub(crate) space: u8,
  pub(crate) phys_db_id: U64,
  pub(crate) db_epoch: U64,
  pub(crate) flags: u8,
}

/// Current on-disk format version of one `SYS_VALKEY_DB_MAP` value.
pub const DB_MAP_FORMAT_VER_V1: u8 = 1;
/// The bound physical range may own rows outside the metadata interval.
pub const DB_MAP_FLAG_HAS_EXTERNAL: u8 = 0x01;

/// Fixed org head shared by the zero-copy system ranges.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub struct OrgKeyHead {
  /// Owning org.
  pub org_id: U64,
}

/// Resolved physical database of one org.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbMapEntry {
  /// Physical database backing the logical one.
  pub phys: PhysDb,
  /// Flush epoch observed at resolution time.
  pub db_epoch: u64,
}

impl DbMapEntry {
  /// Identity mapping used when the map row is absent.
  #[inline]
  #[must_use]
  pub const fn identity(logical_db_id: u64) -> Self {
    Self {
      phys: PhysDb::identity(logical_db_id),
      db_epoch: 0,
    }
  }

  /// Same mapping rebound to one org generation.
  #[inline]
  #[must_use]
  pub const fn with_org_gen(mut self, org_gen: u64) -> Self {
    self.phys = self.phys.with_gen(org_gen);
    self
  }
}

/// Fixed value of one sharded maintained memory counter.
///
/// Shards accumulate signed deltas so eviction can subtract aggregate bytes
/// from one shard without reading every version shard, while readers sum all
/// shards into a non-negative logical total.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct MemValue {
  used_bytes: I64,
  key_cnt: I64,
}

/// Encoded width of one maintained memory counter value.
pub const MEM_VALUE_LEN: usize = size_of::<MemValue>();
/// Encoded width of one version byte counter value.
pub const VERSION_MEM_VALUE_LEN: usize = size_of::<I64>();

/// Maintained logical bytes and live key count of one org or physical database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MemStat {
  /// Logical bytes of live user rows.
  pub used_bytes: u64,
  /// Number of live container metadata rows.
  pub key_cnt: u64,
}

/// Builds one shard of the org-wide logical memory counter of one org generation.
#[must_use]
pub fn org_mem_key(org_id: OrgId, org_gen: u64, shard: u8) -> Vec<u8> {
  let head = OrgKeyHead {
    org_id: U64::new(org_id.get()),
  };
  let mut out =
    Vec::with_capacity(SYS_VALKEY_MEM.len() + size_of::<OrgKeyHead>() + size_of::<U64>() + 1);
  out.extend_from_slice(SYS_VALKEY_MEM);
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(U64::new(org_gen).as_bytes());
  out.push(shard);
  out
}

/// Builds one shard of the maintained logical memory counter of a physical database.
#[must_use]
pub fn db_mem_key(org_id: OrgId, phys: PhysDb, shard: u8) -> Vec<u8> {
  let head = OrgDbHead {
    org_id: U64::new(org_id.get()),
    org_gen: U64::new(phys.org_gen()),
    space: phys.space().tag(),
    db_id: U64::new(phys.id()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_DBMEM.len() + size_of::<OrgDbHead>() + 1);
  out.extend_from_slice(SYS_VALKEY_DBMEM);
  out.extend_from_slice(head.as_bytes());
  out.push(shard);
  out
}

/// Builds one shard of the external-row byte counter of a container version.
#[must_use]
pub fn version_mem_key(org_id: OrgId, phys: PhysDb, version: u64, shard: u8) -> Vec<u8> {
  let head = OrgDbHead {
    org_id: U64::new(org_id.get()),
    org_gen: U64::new(phys.org_gen()),
    space: phys.space().tag(),
    db_id: U64::new(phys.id()),
  };
  let mut out =
    Vec::with_capacity(SYS_VALKEY_VMEM.len() + size_of::<OrgDbHead>() + size_of::<U64>() + 1);
  out.extend_from_slice(SYS_VALKEY_VMEM);
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(U64::new(version).as_bytes());
  out.push(shard);
  out
}

/// Encodes one sharded maintained memory counter delta.
#[must_use]
pub fn mem_shard_encode(used_bytes: i64, key_cnt: i64) -> [u8; MEM_VALUE_LEN] {
  let value = MemValue {
    used_bytes: I64::new(used_bytes),
    key_cnt: I64::new(key_cnt),
  };
  let mut out = [0_u8; MEM_VALUE_LEN];
  out.copy_from_slice(value.as_bytes());
  out
}

/// Decodes one sharded maintained memory counter; a missing row is zero.
pub fn mem_shard_decode(raw: Option<&[u8]>) -> Result<(i64, i64)> {
  let Some(raw) = raw else {
    return Ok((0, 0));
  };
  let value = MemValue::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  Ok((value.used_bytes.get(), value.key_cnt.get()))
}

/// Encodes one shard of a version external-byte counter.
#[must_use]
pub fn version_mem_encode(byte: i64) -> [u8; VERSION_MEM_VALUE_LEN] {
  let mut out = [0_u8; VERSION_MEM_VALUE_LEN];
  out.copy_from_slice(I64::new(byte).as_bytes());
  out
}

/// Decodes one shard of a version external-byte counter; a missing row is zero.
pub fn version_mem_decode(raw: Option<&[u8]>) -> Result<i64> {
  let Some(raw) = raw else {
    return Ok(0);
  };
  let value = I64::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  Ok(value.get())
}

/// Builds the `SYS_VALKEY_DB_MAP` key of one logical database.
#[must_use]
pub fn db_map_key(org_id: OrgId, logical_db_id: u64) -> Vec<u8> {
  let head = DbMapKey {
    org_id: U64::new(org_id.get()),
    logical_db_id: U64::new(logical_db_id),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_DB_MAP.len() + size_of::<DbMapKey>());
  out.extend_from_slice(SYS_VALKEY_DB_MAP);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Builds the org directory epoch key of the logical database map.
///
/// The key lives beside the `SYS_VALKEY_DB_MAP` rows under its own reserved
/// prefix, so every raw map scan keeps decoding only fixed logical map keys.
/// First registration of a non-zero database and `FLUSHALL` both increment the
/// same key, so an optimistic transaction that scans the directory conflicts
/// with a concurrent first registration instead of letting the new database
/// escape the flush.
#[must_use]
pub fn db_dir_key(org_id: OrgId) -> Vec<u8> {
  let head = OrgKeyHead {
    org_id: U64::new(org_id.get()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_DB_DIR.len() + size_of::<OrgKeyHead>());
  out.extend_from_slice(SYS_VALKEY_DB_DIR);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Tail tag of the durable pending org-drop generation marker.
const ORG_DROP_GEN_TAG: u8 = b'g';

/// Builds the pending org-drop generation marker of one org.
///
/// The marker lives beside the directory epoch under the reserved
/// `SYS_VALKEY_DB_DIR` prefix, so it is reclaimed with the rest of the org
/// system rows while `prepare_org_drop` can idempotently return the same
/// generation across a failed control-plane transaction.
#[must_use]
pub fn org_drop_gen_key(org_id: OrgId) -> Vec<u8> {
  let head = OrgKeyHead {
    org_id: U64::new(org_id.get()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_DB_DIR.len() + size_of::<OrgKeyHead>() + 1);
  out.extend_from_slice(SYS_VALKEY_DB_DIR);
  out.extend_from_slice(head.as_bytes());
  out.push(ORG_DROP_GEN_TAG);
  out
}

/// Decodes a pending org-drop generation marker.
pub fn org_drop_gen_decode(raw: Option<&[u8]>) -> Result<Option<u64>> {
  let Some(raw) = raw else {
    return Ok(None);
  };
  let value = U64::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  Ok(Some(value.get()))
}

/// Encoded width of one org directory epoch value.
pub const DB_DIR_VALUE_LEN: usize = size_of::<U64>();

/// Encodes one org directory epoch.
#[must_use]
pub fn db_dir_encode(epoch: u64) -> [u8; DB_DIR_VALUE_LEN] {
  let value = U64::new(epoch);
  let mut out = [0_u8; DB_DIR_VALUE_LEN];
  out.copy_from_slice(value.as_bytes());
  out
}

/// Decodes one org directory epoch; a missing row is epoch zero.
pub fn db_dir_decode(raw: Option<&[u8]>) -> Result<u64> {
  let Some(raw) = raw else {
    return Ok(0);
  };
  let value = U64::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  Ok(value.get())
}

/// Builds the org generation row key stored under the database map prefix.
///
/// The key carries only the org head, so it sorts before every logical map row
/// of the same org and stays inside the existing database map CDC range. A
/// missing row means generation zero.
#[must_use]
pub fn org_gen_key(org_id: OrgId) -> Vec<u8> {
  let head = OrgKeyHead {
    org_id: U64::new(org_id.get()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_DB_MAP.len() + size_of::<OrgKeyHead>());
  out.extend_from_slice(SYS_VALKEY_DB_MAP);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Decodes the org owning one org generation key.
#[must_use]
pub fn parse_org_gen_key(raw: &[u8]) -> Option<OrgId> {
  let tail = raw.strip_prefix(SYS_VALKEY_DB_MAP)?;
  if tail.len() != size_of::<OrgKeyHead>() {
    return None;
  }
  let head = OrgKeyHead::ref_from_bytes(tail).ok()?;
  Some(OrgId::new(head.org_id.get()))
}

/// Encoded width of one org generation value.
pub const ORG_GEN_VALUE_LEN: usize = size_of::<U64>();

/// Encodes one org generation value.
#[must_use]
pub fn org_gen_encode(org_gen: u64) -> [u8; ORG_GEN_VALUE_LEN] {
  let value = U64::new(org_gen);
  let mut out = [0_u8; ORG_GEN_VALUE_LEN];
  out.copy_from_slice(value.as_bytes());
  out
}

/// Decodes one org generation value; a missing row means generation zero.
pub fn org_gen_decode(raw: Option<&[u8]>) -> Result<u64> {
  let Some(raw) = raw else {
    return Ok(0);
  };
  let value = U64::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  Ok(value.get())
}

/// Encoded width of one `SYS_VALKEY_DB_MAP` value.
pub const DB_MAP_VALUE_LEN: usize = size_of::<DbMapValue>();

/// Encodes the value of one `SYS_VALKEY_DB_MAP` row.
#[must_use]
pub fn db_map_encode(entry: DbMapEntry) -> [u8; DB_MAP_VALUE_LEN] {
  let value = DbMapValue {
    format_ver: DB_MAP_FORMAT_VER_V1,
    space: entry.phys.space().tag(),
    phys_db_id: U64::new(entry.phys.id()),
    db_epoch: U64::new(entry.db_epoch),
    flags: if entry.db_epoch == 0 {
      0
    } else {
      DB_MAP_FLAG_HAS_EXTERNAL
    },
  };
  let mut out = [0_u8; DB_MAP_VALUE_LEN];
  out.copy_from_slice(value.as_bytes());
  out
}

/// Decodes one `SYS_VALKEY_DB_MAP` value.
///
/// A missing row means the org never moved the database, so the identity
/// mapping applies. A present row that is not exactly one fixed record is
/// corrupt and must fail instead of silently reverting to identity.
pub fn db_map_decode(logical_db_id: u64, raw: Option<&[u8]>) -> Result<DbMapEntry> {
  db_map_decode_gen(logical_db_id, raw, 0)
}

/// Decodes one `SYS_VALKEY_DB_MAP` value inside one org generation.
///
/// The persisted row carries only the physical space and identifier because
/// every database of an org shares its generation. Callers pass the generation
/// read from [`org_gen_key`] at the same timestamp so the returned binding
/// names the exact physical key prefix.
pub fn db_map_decode_gen(
  logical_db_id: u64,
  raw: Option<&[u8]>,
  org_gen: u64,
) -> Result<DbMapEntry> {
  let Some(raw) = raw else {
    return Ok(DbMapEntry::identity(logical_db_id).with_org_gen(org_gen));
  };
  let value = DbMapValue::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
  if value.format_ver != DB_MAP_FORMAT_VER_V1 {
    return Err(Error::CorruptMeta);
  }
  if (value.flags & DB_MAP_FLAG_HAS_EXTERNAL != 0) != (value.db_epoch.get() != 0) {
    return Err(Error::CorruptMeta);
  }
  let space = DbSpace::from_tag(value.space).ok_or(Error::CorruptMeta)?;
  let phys = match space {
    DbSpace::Identity => PhysDb::identity(value.phys_db_id.get()),
    DbSpace::Rotation => PhysDb::rotation(value.phys_db_id.get()),
    DbSpace::OrgGeneration | DbSpace::Admin => return Err(Error::CorruptMeta),
  };
  Ok(DbMapEntry {
    phys: phys.with_gen(org_gen),
    db_epoch: value.db_epoch.get(),
  })
}

/// Inclusive prefix and exclusive end of every `SYS_VALKEY_DB_MAP` row of one
/// org.
#[must_use]
pub fn db_map_org_range(org_id: OrgId) -> ByteRange {
  system_org_range(SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END, org_id)
}

/// Inclusive prefix and exclusive end of every GC queue row of one org.
#[must_use]
pub fn gc_org_range(org_id: OrgId) -> ByteRange {
  system_org_range(SYS_VALKEY_GC, SYS_VALKEY_GC_END, org_id)
}

/// Builds the exclusive end of one org/database GC queue.
#[must_use]
pub fn gc_queue_end(org_id: OrgId, phys: PhysDb) -> Vec<u8> {
  key_gc_queue_end(org_id, phys)
}

/// One reserved system prefix together with its half-open org range.
pub type OrgSystemRange = (&'static [u8], ByteRange);

/// Inclusive prefix and exclusive end of every reserved system row of one org.
///
/// Each reserved `SYS_VALKEY_*` prefix carries the eight-byte org id right
/// after the prefix, so one half-open interval per prefix covers exactly the
/// owning org and stops before its adjacent org ids. The returned ranges are
/// the complete set of org system sub-ranges destroyed by a permanent org drop.
#[must_use]
pub fn org_system_range_li(org_id: OrgId) -> Vec<OrgSystemRange> {
  SYS_VALKEY_PREFIX_LI
    .iter()
    .filter_map(|&prefix| {
      let end = strinc(prefix)?;
      Some((prefix, system_org_range(prefix, &end, org_id)))
    })
    .collect()
}

/// Builds one org-scoped system range without manual byte concatenation.
fn system_org_range(prefix: &[u8], end: &[u8], org_id: OrgId) -> ByteRange {
  let head = OrgKeyHead {
    org_id: U64::new(org_id.get()),
  };
  let mut begin = Vec::with_capacity(prefix.len() + size_of::<OrgKeyHead>());
  begin.extend_from_slice(prefix);
  begin.extend_from_slice(head.as_bytes());
  let end = if org_id.get() == u64::MAX {
    end.to_vec()
  } else {
    let head = OrgKeyHead {
      org_id: U64::new(org_id.get() + 1),
    };
    let mut out = Vec::with_capacity(prefix.len() + size_of::<OrgKeyHead>());
    out.extend_from_slice(prefix);
    out.extend_from_slice(head.as_bytes());
    out
  };
  (begin, end)
}

/// Builds the key of one org script cache entry.
#[must_use]
pub fn script_key(org_id: OrgId, sha1: &[u8; SHA1_LEN], flush_epoch: u64) -> Vec<u8> {
  let head = ScriptKeyHead {
    org_id: U64::new(org_id.get()),
    sha1: *sha1,
    flush_epoch: U64::new(flush_epoch),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_SCRIPT.len() + size_of::<ScriptKeyHead>());
  out.extend_from_slice(SYS_VALKEY_SCRIPT);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Builds the key of one org function library.
#[must_use]
pub fn func_key(org_id: OrgId, lib_name: &[u8]) -> Vec<u8> {
  let head = FuncKeyHead {
    org_id: U64::new(org_id.get()),
  };
  let mut out =
    Vec::with_capacity(SYS_VALKEY_FUNC.len() + size_of::<FuncKeyHead>() + lib_name.len());
  out.extend_from_slice(SYS_VALKEY_FUNC);
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(lib_name);
  out
}

/// Builds the inclusive prefix of one org function library.
#[must_use]
pub fn func_prefix(org_id: OrgId) -> Vec<u8> {
  func_key(org_id, b"")
}

/// Builds one pub/sub registry key ordered by org, message tag, timestamp and channel.
#[must_use]
pub fn pubsub_key(org_id: OrgId, is_shard: bool, channel: &[u8], ts_seq: u64) -> Vec<u8> {
  let head = PubSubMsgKeyHead {
    org_id: U64::new(org_id.get()),
    tag: PUBSUB_MSG_TAG,
    ts_seq: U64::new(ts_seq),
    is_shard: u8::from(is_shard),
  };
  let mut out =
    Vec::with_capacity(SYS_VALKEY_PUBSUB.len() + size_of::<PubSubMsgKeyHead>() + channel.len());
  out.extend_from_slice(SYS_VALKEY_PUBSUB);
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(channel);
  out
}

/// Whether one pub/sub registry row is older than the retention window.
///
/// The registry key carries the raw PD TSO (`physical << 18 | logical`), not a
/// local wall clock, so the retention deadline is derived from its physical
/// milliseconds. A high-frequency publisher therefore never shifts the
/// physical clock and cannot starve the GC pass.
#[inline]
#[must_use]
pub fn pubsub_expired(ts_seq: u64, now_ms: u64) -> bool {
  now_ms.saturating_sub(tso_physical_ms(ts_seq)) >= PUBSUB_RETENTION_MS
}

/// Inclusive prefix of every pub/sub row of one org.
#[must_use]
pub fn pubsub_prefix(org_id: OrgId) -> Vec<u8> {
  let head = OrgKeyHead {
    org_id: U64::new(org_id.get()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_PUBSUB.len() + size_of::<OrgKeyHead>());
  out.extend_from_slice(SYS_VALKEY_PUBSUB);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Inclusive prefix of time-ordered pub/sub message rows of one org.
#[must_use]
pub(crate) fn pubsub_msg_prefix(org_id: OrgId) -> Vec<u8> {
  let head = PubSubKeyHead {
    org_id: U64::new(org_id.get()),
    tag: PUBSUB_MSG_TAG,
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_PUBSUB.len() + size_of::<PubSubKeyHead>());
  out.extend_from_slice(SYS_VALKEY_PUBSUB);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Exclusive end of time-ordered pub/sub message rows of one org.
#[must_use]
pub(crate) fn pubsub_msg_end(org_id: OrgId) -> Vec<u8> {
  let head = PubSubKeyHead {
    org_id: U64::new(org_id.get()),
    tag: PUBSUB_MSG_TAG + 1,
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_PUBSUB.len() + size_of::<PubSubKeyHead>());
  out.extend_from_slice(SYS_VALKEY_PUBSUB);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Inclusive prefix of container wake signal rows of one org.
#[must_use]
pub(crate) fn wake_signal_prefix(org_id: OrgId) -> Vec<u8> {
  let head = PubSubKeyHead {
    org_id: U64::new(org_id.get()),
    tag: WAKE_SIGNAL_TAG,
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_PUBSUB.len() + size_of::<PubSubKeyHead>());
  out.extend_from_slice(SYS_VALKEY_PUBSUB);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Exclusive end of every pub/sub row of one org.
#[must_use]
pub fn pubsub_end(org_id: OrgId) -> Vec<u8> {
  if org_id.get() == u64::MAX {
    return SYS_VALKEY_PUBSUB_END.to_vec();
  }
  pubsub_prefix(OrgId::new(org_id.get() + 1))
}

/// Decoded `(org, is_shard, channel, timestamp)` of one pub/sub key.
pub type PubSubKeyParts<'a> = (OrgId, bool, &'a [u8], u64);

/// Decodes one pub/sub message key.
///
/// The fixed big-endian head is decoded with `zerocopy`, so no caller repeats
/// the channel boundaries by hand.
#[must_use]
pub fn parse_pubsub_key(key: &[u8]) -> Option<PubSubKeyParts<'_>> {
  let raw = key.strip_prefix(SYS_VALKEY_PUBSUB)?;
  let (head, channel) = PubSubMsgKeyHead::ref_from_prefix(raw).ok()?;
  if head.tag != PUBSUB_MSG_TAG || head.is_shard > 1 {
    return None;
  }
  Some((
    OrgId::new(head.org_id.get()),
    head.is_shard == 1,
    channel,
    head.ts_seq.get(),
  ))
}

/// Builds one cross-node wake signal key under `SYS_VALKEY_PUBSUB`.
///
/// The row shares the bounded retention and CDC prefix of `SYS_VALKEY_PUBSUB`,
/// ignores channel delivery (`tag = 2`) and uses unique `ts_seq` so
/// concurrent sharded additions never contend on a shared lock.
#[must_use]
pub fn wake_signal_key(org_id: OrgId, phys_db: PhysDb, key: &[u8], ts_seq: u64) -> Vec<u8> {
  let head = PubSubKeyHead {
    org_id: U64::new(org_id.get()),
    tag: WAKE_SIGNAL_TAG,
  };
  let wake = WakeKeyHead {
    org_gen: U64::new(phys_db.org_gen()),
    space: phys_db.space().tag(),
    db_id: U64::new(phys_db.id()),
    key_len: U32::new(u32::try_from(key.len()).unwrap_or(u32::MAX)),
  };
  let tail = PubSubKeyTail {
    ts_seq: U64::new(ts_seq),
  };
  let mut out = Vec::with_capacity(
    SYS_VALKEY_PUBSUB.len()
      + size_of::<PubSubKeyHead>()
      + size_of::<WakeKeyHead>()
      + key.len()
      + size_of::<PubSubKeyTail>(),
  );
  out.extend_from_slice(SYS_VALKEY_PUBSUB);
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(wake.as_bytes());
  out.extend_from_slice(key);
  out.extend_from_slice(tail.as_bytes());
  out
}

/// Half-open scan range `[begin, end)` covering all wake signals for one key.
#[must_use]
pub fn wake_signal_range(org_id: OrgId, phys_db: PhysDb, key: &[u8]) -> (Vec<u8>, Vec<u8>) {
  let begin = wake_signal_key(org_id, phys_db, key, 0);
  let mut end = wake_signal_key(org_id, phys_db, key, u64::MAX);
  end.push(0);
  (begin, end)
}

/// Decoded `(org_id, phys_db, user_key)` parts of one wake signal key.
pub type WakeSignalKeyParts<'a> = (OrgId, PhysDb, &'a [u8]);

/// Decodes one cross-node container wake signal key.
#[must_use]
pub fn parse_wake_signal_key(raw_key: &[u8]) -> Option<WakeSignalKeyParts<'_>> {
  let raw = raw_key.strip_prefix(SYS_VALKEY_PUBSUB)?;
  let (head, rest) = PubSubKeyHead::ref_from_prefix(raw).ok()?;
  if head.tag != WAKE_SIGNAL_TAG {
    return None;
  }
  let (wake, rest) = WakeKeyHead::ref_from_prefix(rest).ok()?;
  let tail_len = size_of::<PubSubKeyTail>();
  let key_end = rest.len().checked_sub(tail_len)?;
  let (user_key, tail_raw) = rest.split_at(key_end);
  if u32::try_from(user_key.len()).ok() != Some(wake.key_len.get()) {
    return None;
  }
  let _ = PubSubKeyTail::ref_from_bytes(tail_raw).ok()?;
  let org_id = OrgId::new(head.org_id.get());
  let phys_db = PhysDb::from_head(ValkeyDbHead::new(
    org_id,
    wake.org_gen.get(),
    wake.space,
    wake.db_id.get(),
  ))?;
  Some((org_id, phys_db, user_key))
}

/// Decoded `(org, logical database)` of one `SYS_VALKEY_DB_MAP` key.
#[must_use]
pub fn parse_db_map_key(key: &[u8]) -> Option<(OrgId, u64)> {
  let raw = key.strip_prefix(SYS_VALKEY_DB_MAP)?;
  let head = DbMapKey::ref_from_bytes(raw).ok()?;
  Some((OrgId::new(head.org_id.get()), head.logical_db_id.get()))
}

/// Org carried by one fixed-prefix system key.
///
/// Every `SYS_VALKEY_{FUNC,SCRIPT,...}` key starts with the prefix followed by
/// an eight-byte big-endian org id, so a CDC consumer can scope an
/// invalidation without repeating the offset.
#[must_use]
pub fn system_key_org(prefix: &[u8], key: &[u8]) -> Option<OrgId> {
  let raw = key.strip_prefix(prefix)?;
  let (head, _) = U64::ref_from_prefix(raw).ok()?;
  Some(OrgId::new(head.get()))
}

/// Timestamp or sequence carried by one pub/sub registry key.
#[must_use]
pub fn pubsub_key_ts(key: &[u8]) -> Option<u64> {
  let raw = key.strip_prefix(SYS_VALKEY_PUBSUB)?;
  let (tag_head, rest) = PubSubKeyHead::ref_from_prefix(raw).ok()?;
  match tag_head.tag {
    PUBSUB_MSG_TAG => {
      let (msg_head, _) = PubSubMsgKeyHead::ref_from_prefix(raw).ok()?;
      if msg_head.is_shard > 1 {
        return None;
      }
      Some(msg_head.ts_seq.get())
    }
    WAKE_SIGNAL_TAG => {
      let (wake, rest) = WakeKeyHead::ref_from_prefix(rest).ok()?;
      let tail_len = size_of::<PubSubKeyTail>();
      let key_end = rest.len().checked_sub(tail_len)?;
      let (user_key, tail_raw) = rest.split_at(key_end);
      if u32::try_from(user_key.len()).ok() != Some(wake.key_len.get()) {
        return None;
      }
      let tail = PubSubKeyTail::ref_from_bytes(tail_raw).ok()?;
      Some(tail.ts_seq.get())
    }
    _ => None,
  }
}
