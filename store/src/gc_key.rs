//! Ordered physical keys of the `SYS_VALKEY_GC` queue and its poison quarantine.
//!
//! One queue key is `prefix || org || generation || space || database ||
//! enqueue_tso || version`, so the queue sorts by database shard, then by the
//! complete lease deadline timestamp, then by task identifier. A drain
//! therefore meets the oldest task of each shard first, and the fixed head
//! lets a cursor page skip whole shards without materializing them.

use core::mem::size_of;

use anydb_base::{OrgId, strinc, tso_physical_ms};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  Error, Result,
  phys_db::{DbSpace, PhysDb},
};

/// Dedicated lazy GC queue prefix, disjoint from every user `v{tid}` key.
pub const SYS_VALKEY_GC: &[u8] = b"SYS_VALKEY_GC";
/// Exclusive upper bound of the GC queue prefix.
pub const SYS_VALKEY_GC_END: &[u8] = b"SYS_VALKEY_GD";
/// Reserved prefix of quarantined poison GC rows.
///
/// It sorts after the queue and before every later system prefix, so a normal
/// queue scan never visits a quarantined row again while operators can still
/// inspect the original malformed key and value.
pub const SYS_VALKEY_GC_QUARANTINE: &[u8] = b"SYS_VALKEY_GQ";
/// Exclusive upper bound of the quarantine prefix.
pub const SYS_VALKEY_GC_QUARANTINE_END: &[u8] = b"SYS_VALKEY_GR";
/// Retention window of quarantined poison GC rows in milliseconds.
pub const GC_QUARANTINE_RETENTION_MS: u64 = 7 * 24 * 60 * 60 * 1_000;
/// First format byte of an encoded quarantine value.
const GC_QUARANTINE_FORMAT_V1: u8 = 1;

/// Fixed `(org, generation, space, database)` head shared by every GC prefix.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct OrgDbHead {
  pub(crate) org_id: U64,
  pub(crate) org_gen: U64,
  pub(crate) space: u8,
  pub(crate) db_id: U64,
}

/// Fixed `(org, generation, space, database, enqueue TSO, version)` tail of one GC queue key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct GcKeyTail {
  pub(crate) org_id: U64,
  pub(crate) org_gen: U64,
  pub(crate) space: u8,
  pub(crate) db_id: U64,
  pub(crate) enqueued_ts: U64,
  pub(crate) version: U64,
}

/// Builds the GC queue prefix of one org and physical database.
#[must_use]
pub fn gc_queue_prefix(org_id: OrgId, phys: PhysDb) -> Vec<u8> {
  let head = OrgDbHead {
    org_id: U64::new(org_id.get()),
    org_gen: U64::new(phys.org_gen()),
    space: phys.space().tag(),
    db_id: U64::new(phys.id()),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_GC.len() + size_of::<OrgDbHead>());
  out.extend_from_slice(SYS_VALKEY_GC);
  out.extend_from_slice(head.as_bytes());
  out
}

/// Builds the strict exclusive end of one org/physical-database GC queue.
#[must_use]
pub fn gc_queue_end(org_id: OrgId, phys: PhysDb) -> Vec<u8> {
  let prefix = gc_queue_prefix(org_id, phys);
  match strinc(&prefix) {
    Some(next) => next,
    None => SYS_VALKEY_GC_END.to_vec(),
  }
}

/// Decoded `(org, physical database, version)` of one GC queue key.
#[must_use]
pub fn parse_gc_key(raw: &[u8]) -> Option<(OrgId, PhysDb, u64)> {
  let tail_raw = raw.strip_prefix(SYS_VALKEY_GC)?;
  let tail = GcKeyTail::ref_from_bytes(tail_raw).ok()?;
  let space = DbSpace::from_tag(tail.space)?;
  let phys = PhysDb::from_gc_parts(space, tail.org_gen.get(), tail.db_id.get())?;
  Some((OrgId::new(tail.org_id.get()), phys, tail.version.get()))
}

/// Builds one lazy GC queue key.
#[must_use]
pub fn gc_key(org_id: OrgId, phys: PhysDb, enqueued_ts: u64, version: u64) -> Vec<u8> {
  let tail = GcKeyTail {
    org_id: U64::new(org_id.get()),
    org_gen: U64::new(phys.org_gen()),
    space: phys.space().tag(),
    db_id: U64::new(phys.id()),
    enqueued_ts: U64::new(enqueued_ts),
    version: U64::new(version),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_GC.len() + size_of::<GcKeyTail>());
  out.extend_from_slice(SYS_VALKEY_GC);
  out.extend_from_slice(tail.as_bytes());
  out
}

/// Fixed queue value of one GC task.
///
/// The complete task travels in the value, so a drain decodes the identity and
/// the grace timestamp in one `zerocopy` read instead of combining a half
/// decoded key with a half decoded value. The key stays the ordered index that
/// bounds one org/database queue.
#[repr(C)]
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
)]
pub struct GcTask {
  /// Owning org.
  pub org_id: U64,
  /// Owning org generation.
  pub org_gen: U64,
  /// Namespace of the owning physical database.
  pub space: u8,
  /// Owning physical database identifier.
  pub db_id: U64,
  /// Discarded version.
  pub version: U64,
  /// Complete, untruncated enqueue TSO of the transaction that replaced the version.
  pub enqueued_ts: U64,
}

/// Encoded width of [`GcTask`].
pub const GC_TASK_LEN: usize = size_of::<GcTask>();

impl GcTask {
  /// Builds one GC task.
  #[inline]
  #[must_use]
  pub fn new(org_id: OrgId, phys: impl Into<PhysDb>, version: u64, enqueued_ts: u64) -> Self {
    let phys = phys.into();
    Self {
      org_id: U64::new(org_id.get()),
      org_gen: U64::new(phys.org_gen()),
      space: phys.space().tag(),
      db_id: U64::new(phys.id()),
      version: U64::new(version),
      enqueued_ts: U64::new(enqueued_ts),
    }
  }

  /// Physical database owning this task.
  pub fn phys_db(&self) -> Result<PhysDb> {
    let space = DbSpace::from_tag(self.space).ok_or(Error::CorruptMeta)?;
    if space == DbSpace::OrgGeneration && self.version.get() != 0 {
      return Err(Error::CorruptMeta);
    }
    PhysDb::from_gc_parts(space, self.org_gen.get(), self.db_id.get()).ok_or(Error::CorruptMeta)
  }

  /// Logical queue key of this task.
  ///
  /// The key carries the enqueue TSO ahead of the version, so the queue reads
  /// as a time-ordered index and the drain always meets lease-expired tasks
  /// first. An undecodable space marker is reported instead of silently
  /// mapping the task onto the rotation namespace, which would name a
  /// different interval.
  pub fn key(&self) -> Result<Vec<u8>> {
    let phys = self.phys_db()?;
    Ok(gc_key(
      OrgId::new(self.org_id.get()),
      phys,
      self.enqueued_ts.get(),
      self.version.get(),
    ))
  }

  /// Encodes the complete task as its fixed queue value.
  #[must_use]
  pub fn encode(&self) -> [u8; GC_TASK_LEN] {
    let mut out = [0_u8; GC_TASK_LEN];
    out.copy_from_slice(self.as_bytes());
    out
  }

  /// Decodes one queue value produced by [`Self::encode`].
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let task = Self::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
    let space = DbSpace::from_tag(task.space).ok_or(Error::CorruptMeta)?;
    if space == DbSpace::OrgGeneration && (task.db_id.get() != 0 || task.version.get() != 0) {
      return Err(Error::CorruptMeta);
    }
    Ok(task)
  }
}

/// Decodes and cross-checks one queue row against its ordered key.
///
/// Both key and value carry the task identity, and the key also carries the
/// ordering timestamp. A row whose value disagrees with its key can never name
/// a safe interval to destroy, so it is reported as corrupt and isolated by the
/// caller instead of aborting the whole shard scan.
pub(crate) fn decode_gc_task_row(raw_key: &[u8], raw_value: &[u8]) -> Result<GcTask> {
  let tail_raw = raw_key
    .strip_prefix(SYS_VALKEY_GC)
    .ok_or(Error::CorruptMeta)?;
  let tail = GcKeyTail::ref_from_bytes(tail_raw).map_err(|_| Error::CorruptMeta)?;
  let task = GcTask::decode(raw_value)?;
  if tail.org_id.get() != task.org_id.get()
    || tail.org_gen.get() != task.org_gen.get()
    || tail.space != task.space
    || tail.db_id.get() != task.db_id.get()
    || tail.enqueued_ts.get() != task.enqueued_ts.get()
    || tail.version.get() != task.version.get()
  {
    return Err(Error::CorruptMeta);
  }
  Ok(task)
}

/// Whether one encoded value is an `OrgGeneration` task with a non-zero version.
pub(crate) fn invalid_org_generation_value(raw_value: &[u8]) -> bool {
  let Ok(task) = GcTask::read_from_bytes(raw_value) else {
    return false;
  };
  task.space == DbSpace::OrgGeneration.tag() && (task.db_id.get() != 0 || task.version.get() != 0)
}

/// Builds the quarantine key preserving the malformed queue row's tail.
///
/// The quarantine namespace is disjoint from the live queue, so a poison row
/// stops blocking normal tasks after the first isolation while its original
/// key and value remain inspectable.
#[must_use]
pub fn gc_quarantine_key(raw_key: &[u8]) -> Option<Vec<u8>> {
  if raw_key < SYS_VALKEY_GC || raw_key >= SYS_VALKEY_GC_END {
    return None;
  }
  let tail = raw_key.strip_prefix(SYS_VALKEY_GC)?;
  let mut out = Vec::with_capacity(SYS_VALKEY_GC_QUARANTINE.len() + tail.len());
  out.extend_from_slice(SYS_VALKEY_GC_QUARANTINE);
  out.extend_from_slice(tail);
  if out.as_slice() < SYS_VALKEY_GC_QUARANTINE || out.as_slice() >= SYS_VALKEY_GC_QUARANTINE_END {
    return None;
  }
  Some(out)
}

/// Parses one well-formed quarantine key back into its task identity.
#[must_use]
pub fn parse_gc_quarantine_key(raw: &[u8]) -> Option<(OrgId, PhysDb, u64)> {
  if raw < SYS_VALKEY_GC_QUARANTINE || raw >= SYS_VALKEY_GC_QUARANTINE_END {
    return None;
  }
  let tail_raw = raw.strip_prefix(SYS_VALKEY_GC_QUARANTINE)?;
  let tail = GcKeyTail::ref_from_bytes(tail_raw).ok()?;
  let space = DbSpace::from_tag(tail.space)?;
  let phys = PhysDb::from_gc_parts(space, tail.org_gen.get(), tail.db_id.get())?;
  Some((OrgId::new(tail.org_id.get()), phys, tail.version.get()))
}

/// Owner org carried by a quarantine key head, when the tail has a full head.
#[must_use]
pub fn gc_quarantine_org(raw: &[u8]) -> Option<OrgId> {
  if raw < SYS_VALKEY_GC_QUARANTINE || raw >= SYS_VALKEY_GC_QUARANTINE_END {
    return None;
  }
  let tail_raw = raw.strip_prefix(SYS_VALKEY_GC_QUARANTINE)?;
  let (head, _) = OrgDbHead::ref_from_prefix(tail_raw).ok()?;
  Some(OrgId::new(head.org_id.get()))
}

/// Reason a malformed queue row was moved into the quarantine namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum GcQuarantineReason {
  /// The queue key could not be decoded into an org and shard.
  UndecodableKey = 0,
  /// The queue key names the reserved zero org.
  ZeroOrg = 1,
  /// The queue value is malformed or disagrees with its key.
  CorruptValue = 2,
}

impl GcQuarantineReason {
  /// Persisted reason tag.
  #[inline]
  #[must_use]
  const fn tag(self) -> u8 {
    self as u8
  }

  /// Decodes a persisted reason tag.
  fn from_tag(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::UndecodableKey),
      1 => Some(Self::ZeroOrg),
      2 => Some(Self::CorruptValue),
      _ => None,
    }
  }
}

/// Fixed metadata head of a quarantine value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct GcQuarantineHead {
  format: u8,
  reason: u8,
  quarantined_ts: U64,
}

/// Decoded quarantine value carrying its isolation metadata and original bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcQuarantineEntry<'a> {
  /// Why the row was isolated.
  pub reason: GcQuarantineReason,
  /// Complete TSO observed when the row was moved to quarantine.
  pub quarantined_ts: u64,
  /// Original queue value bytes.
  pub raw: &'a [u8],
}

/// Encodes a quarantine value with its isolation timestamp and reason head.
#[must_use]
pub fn encode_gc_quarantine_value(
  quarantined_ts: u64,
  reason: GcQuarantineReason,
  raw: &[u8],
) -> Vec<u8> {
  let head = GcQuarantineHead {
    format: GC_QUARANTINE_FORMAT_V1,
    reason: reason.tag(),
    quarantined_ts: U64::new(quarantined_ts),
  };
  let mut out = Vec::with_capacity(size_of::<GcQuarantineHead>() + raw.len());
  out.extend_from_slice(head.as_bytes());
  out.extend_from_slice(raw);
  out
}

/// Decodes one quarantine value written by [`encode_gc_quarantine_value`].
pub fn decode_gc_quarantine_value(raw: &[u8]) -> Result<GcQuarantineEntry<'_>> {
  let (head, tail) = GcQuarantineHead::ref_from_prefix(raw).map_err(|_| Error::CorruptMeta)?;
  if head.format != GC_QUARANTINE_FORMAT_V1 {
    return Err(Error::CorruptMeta);
  }
  let reason = GcQuarantineReason::from_tag(head.reason).ok_or(Error::CorruptMeta)?;
  Ok(GcQuarantineEntry {
    reason,
    quarantined_ts: head.quarantined_ts.get(),
    raw: tail,
  })
}

/// Whether one quarantined row exceeded its bounded retention window.
#[inline]
#[must_use]
pub fn gc_quarantine_expired(quarantined_ts: u64, now_ms: u64) -> bool {
  now_ms.saturating_sub(tso_physical_ms(quarantined_ts)) >= GC_QUARANTINE_RETENTION_MS
}
