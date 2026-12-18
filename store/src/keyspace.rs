//! Valkey API v2 keyspace wrapper and non-bypassable namespace guard.
//!
//! Every logical key built by [`crate::key`] stays inside the dedicated
//! `<prefix>_valkey` keyspace; this type injects and strips the TiKV API v2
//! prefix exactly once. The guard rejects the reserved org, foreign
//! databases, other SQL `SYS_*` prefixes and any range that leaves the
//! `v{tid}{did}` or `SYS_VALKEY_GC` namespace before a request is built.

use core::mem::size_of;

use anydb_base::{KeyspaceId, OrgId};
use anydb_kv::KeyspaceCodec;
use zerocopy::{FromBytes, IntoBytes, byteorder::big_endian::U64};

use crate::{
  Error, Result,
  gc_stamp::{SYS_VALKEY_DROP_TS, SYS_VALKEY_DROP_TS_END},
  key::{
    ByteRange, GcKeyTail, KEYSPACE_HEAD_LEN, OrgDbHead, SYS_VALKEY_DB_DIR, SYS_VALKEY_DB_DIR_END,
    SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END, SYS_VALKEY_DBMEM, SYS_VALKEY_DBMEM_END,
    SYS_VALKEY_FUNC, SYS_VALKEY_FUNC_END, SYS_VALKEY_GC, SYS_VALKEY_GC_END,
    SYS_VALKEY_GC_QUARANTINE, SYS_VALKEY_GC_QUARANTINE_END, SYS_VALKEY_MEM, SYS_VALKEY_MEM_END,
    SYS_VALKEY_PREFIX_LI, SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END, SYS_VALKEY_SCRIPT,
    SYS_VALKEY_SCRIPT_END, SYS_VALKEY_VMEM, SYS_VALKEY_VMEM_END, db_end, gc_queue_end,
    gc_queue_prefix, org_gen_end, org_gen_prefix, version_end, version_start,
  },
  phys_db::PhysDb,
  system_key::{DbMapKey, FuncKeyHead, OrgKeyHead, PubSubKeyHead, ScriptKeyHead},
};

/// Inclusive reserved prefix and its exclusive end.
type SystemRange = (&'static [u8], &'static [u8]);

/// Maps one system key onto its reserved prefix and exclusive end.
fn system_prefix_of(logical: &[u8]) -> Option<SystemRange> {
  let pair_li = [
    (SYS_VALKEY_GC, SYS_VALKEY_GC_END),
    (SYS_VALKEY_GC_QUARANTINE, SYS_VALKEY_GC_QUARANTINE_END),
    (SYS_VALKEY_DROP_TS, SYS_VALKEY_DROP_TS_END),
    (SYS_VALKEY_SCRIPT, SYS_VALKEY_SCRIPT_END),
    (SYS_VALKEY_FUNC, SYS_VALKEY_FUNC_END),
    (SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END),
    (SYS_VALKEY_DB_MAP, SYS_VALKEY_DB_MAP_END),
    (SYS_VALKEY_DB_DIR, SYS_VALKEY_DB_DIR_END),
    (SYS_VALKEY_MEM, SYS_VALKEY_MEM_END),
    (SYS_VALKEY_DBMEM, SYS_VALKEY_DBMEM_END),
    (SYS_VALKEY_VMEM, SYS_VALKEY_VMEM_END),
  ];
  pair_li
    .into_iter()
    .find(|(prefix, _)| logical.starts_with(prefix))
}

/// Physical keyspace view of the Valkey engine plane.
#[derive(Debug, Clone)]
pub struct ValkeyKeyspace {
  codec: KeyspaceCodec,
}

impl ValkeyKeyspace {
  /// Binds one TiKV API v2 keyspace and its display name.
  #[inline]
  #[must_use]
  pub fn new(id: KeyspaceId, name: &str) -> Self {
    Self {
      codec: KeyspaceCodec::new(id, name),
    }
  }

  /// Underlying keyspace codec.
  #[inline]
  #[must_use]
  pub const fn codec(&self) -> &KeyspaceCodec {
    &self.codec
  }

  /// Prefixes a logical key with the API v2 keyspace marker.
  #[inline]
  #[must_use]
  pub fn pack(&self, logical: &[u8]) -> Vec<u8> {
    self.codec.pack_key(logical)
  }

  /// Removes the API v2 prefix from a physical key.
  pub fn strip<'a>(&self, physical: &'a [u8]) -> Result<&'a [u8]> {
    Ok(self.codec.strip_key(physical)?)
  }

  /// Exclusive end key of the keyspace.
  #[inline]
  #[must_use]
  pub fn end_key(&self) -> &[u8] {
    self.codec.end_key()
  }

  /// Rejects the reserved system org.
  #[inline]
  pub fn validate_org(&self, org_id: OrgId) -> Result<()> {
    if org_id.get() == 0 {
      return Err(Error::ZeroOrg);
    }
    Ok(())
  }

  /// Stack-resident `v{tid}{gen}{space}{did}` prefix of one database namespace.
  #[inline]
  #[must_use]
  pub fn keyspace_head(org_id: OrgId, phys: PhysDb) -> [u8; KEYSPACE_HEAD_LEN] {
    phys.to_head(org_id).encode()
  }

  /// Accepts only a key of one `v{tid}{space}{did}` database namespace.
  ///
  /// A logical user key can never start with a reserved `SYS_VALKEY_*` prefix;
  /// checking it here stops a client key from ever aliasing cluster metadata.
  pub fn guard_user_key(&self, org_id: OrgId, phys: PhysDb, logical: &[u8]) -> Result<()> {
    self.validate_org(org_id)?;
    if SYS_VALKEY_PREFIX_LI
      .iter()
      .any(|prefix| logical.starts_with(prefix))
    {
      return Err(Error::Namespace);
    }
    let head = Self::keyspace_head(org_id, phys);
    if logical.starts_with(&head) {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Accepts only a key below one reserved org system prefix.
  ///
  /// The fixed head of every system layout carries the owning org, so a key
  /// of another org is rejected even when its prefix is reserved.
  pub fn guard_system_key(&self, org_id: OrgId, logical: &[u8]) -> Result<SystemRange> {
    self.validate_org(org_id)?;
    let (prefix, end) = system_prefix_of(logical).ok_or(Error::Namespace)?;
    let raw = logical.get(prefix.len()..).ok_or(Error::Namespace)?;
    let owner = (if prefix == SYS_VALKEY_GC
      || prefix == SYS_VALKEY_GC_QUARANTINE
      || prefix == SYS_VALKEY_DROP_TS
    {
      OrgDbHead::ref_from_prefix(raw)
        .map(|(head, _)| head.org_id.get())
        .ok()
    } else if prefix == SYS_VALKEY_SCRIPT {
      ScriptKeyHead::ref_from_prefix(raw)
        .map(|(head, _)| head.org_id.get())
        .ok()
    } else if prefix == SYS_VALKEY_FUNC {
      FuncKeyHead::ref_from_prefix(raw)
        .map(|(head, _)| head.org_id.get())
        .ok()
    } else if prefix == SYS_VALKEY_PUBSUB {
      PubSubKeyHead::ref_from_prefix(raw)
        .map(|(head, _)| head.org_id.get())
        .ok()
    } else {
      // The directory epoch key is the org head alone, while every logical
      // map key starts with the same head followed by the logical identifier,
      // so the common org head decodes both layouts.
      OrgKeyHead::ref_from_prefix(raw)
        .map(|(head, _)| head.org_id.get())
        .ok()
    })
    .ok_or(Error::Namespace)?;
    if owner != org_id.get() {
      return Err(Error::Namespace);
    }
    Ok((prefix, end))
  }

  /// Accepts only a half-open range inside one org's reserved system prefix.
  ///
  /// The fixed head of every system layout carries the owning org, so a
  /// range must stay between `prefix || org_id` and
  /// `prefix || (org_id + 1)`. Without that inner bound a range rooted at one
  /// org could scan another org's rows sharing the same reserved prefix.
  pub fn guard_system_range(
    &self,
    org_id: OrgId,
    prefix: &[u8],
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.validate_org(org_id)?;
    let Some((reserved, reserved_end)) = system_prefix_of(prefix) else {
      return Err(Error::Namespace);
    };
    if reserved != prefix {
      return Err(Error::Namespace);
    }
    let head = OrgKeyHead {
      org_id: U64::new(org_id.get()),
    };
    let mut org_begin = prefix.to_vec();
    org_begin.extend_from_slice(head.as_bytes());
    let org_end = if org_id.get() == u64::MAX {
      reserved_end.to_vec()
    } else {
      let bound = OrgKeyHead {
        org_id: U64::new(org_id.get() + 1),
      };
      let mut out = prefix.to_vec();
      out.extend_from_slice(bound.as_bytes());
      out
    };
    if begin < org_begin.as_slice() || begin >= end || end > org_end.as_slice() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Validates one script cache key of the bound org.
  pub fn guard_script_key(&self, org_id: OrgId, logical: &[u8]) -> Result<()> {
    self.validate_org(org_id)?;
    let raw = logical
      .strip_prefix(SYS_VALKEY_SCRIPT)
      .ok_or(Error::Namespace)?;
    let (head, _) = ScriptKeyHead::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if head.org_id.get() != org_id.get() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Validates one function library key of the bound org.
  pub fn guard_func_key(&self, org_id: OrgId, logical: &[u8]) -> Result<()> {
    self.validate_org(org_id)?;
    let raw = logical
      .strip_prefix(SYS_VALKEY_FUNC)
      .ok_or(Error::Namespace)?;
    let (head, _) = FuncKeyHead::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if head.org_id.get() != org_id.get() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Validates one pub/sub registry key of the bound org.
  pub fn guard_pubsub_key(&self, org_id: OrgId, logical: &[u8]) -> Result<()> {
    self.validate_org(org_id)?;
    let raw = logical
      .strip_prefix(SYS_VALKEY_PUBSUB)
      .ok_or(Error::Namespace)?;
    let (head, _) = PubSubKeyHead::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if head.org_id.get() != org_id.get() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Validates one logical-to-physical database map key of the bound org.
  pub fn guard_db_map_key(&self, org_id: OrgId, logical: &[u8]) -> Result<()> {
    self.validate_org(org_id)?;
    let raw = logical
      .strip_prefix(SYS_VALKEY_DB_MAP)
      .ok_or(Error::Namespace)?;
    let (head, _) = DbMapKey::ref_from_prefix(raw).map_err(|_| Error::Namespace)?;
    if raw.len() != size_of::<DbMapKey>() || head.org_id.get() != org_id.get() {
      return Err(Error::Namespace);
    }
    Ok(())
  }

  /// Accepts only a half-open range fully contained in one database namespace.
  pub fn guard_user_range(
    &self,
    org_id: OrgId,
    phys: PhysDb,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.validate_org(org_id)?;
    let head = Self::keyspace_head(org_id, phys);
    let bound = db_end(org_id, phys);
    if begin.starts_with(&head)
      && begin < bound.as_slice()
      && begin < end
      && end <= bound.as_slice()
    {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Accepts only a task key of one org/database GC queue.
  ///
  /// The prefix already carries the org/database head, so a complete task key
  /// adds only the enqueue TSO and version fields of the ordered tail.
  pub fn guard_gc_key(&self, org_id: OrgId, phys: PhysDb, logical: &[u8]) -> Result<()> {
    self.validate_org(org_id)?;
    let prefix = gc_queue_prefix(org_id, phys);
    let task_len = prefix.len() + size_of::<GcKeyTail>() - size_of::<OrgDbHead>();
    if logical.len() == task_len && logical.starts_with(prefix.as_slice()) {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Accepts only a half-open range inside one org/database GC queue.
  pub fn guard_gc_range(
    &self,
    org_id: OrgId,
    phys: PhysDb,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    self.validate_org(org_id)?;
    let prefix = gc_queue_prefix(org_id, phys);
    let bound = gc_queue_end(org_id, phys);
    if begin >= prefix.as_slice() && begin < end && end <= bound.as_slice() {
      Ok(())
    } else {
      Err(Error::Namespace)
    }
  }

  /// Validates one version interval before a GC sweep touches it.
  ///
  /// The returned bounds are logical keys; the caller must still pack them
  /// through this keyspace. A version sweep never escapes the org and
  /// database it was enqueued for.
  pub fn validate_version_range(
    &self,
    org_id: OrgId,
    phys: PhysDb,
    version: u64,
  ) -> Result<ByteRange> {
    let begin = version_start(org_id, phys, version);
    let end = version_end(org_id, phys, version);
    self.guard_user_range(org_id, phys, &begin, &end)?;
    Ok((begin, end))
  }

  /// Accepts only the exact interval of one org generation.
  ///
  /// A whole-generation GC sweep covers every space and database of one
  /// `v{org}{gen}` prefix, so the range must start at that prefix and stay
  /// inside its strict successor.
  pub fn guard_org_generation_range(
    &self,
    org_id: OrgId,
    org_gen: u64,
    begin: &[u8],
    end: &[u8],
  ) -> Result<ByteRange> {
    self.validate_org(org_id)?;
    let start = org_gen_prefix(org_id, org_gen);
    let bound = org_gen_end(org_id, org_gen);
    if begin != start.as_slice() || begin >= end || end > bound.as_slice() {
      return Err(Error::Namespace);
    }
    Ok((start, bound))
  }
}
