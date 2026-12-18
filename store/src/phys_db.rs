//! Disjoint physical namespaces of the sparse logical database space.
//!
//! A logical database that never rotated maps onto the identity namespace and
//! keeps its own `u64`. `FLUSHDB`/`FLUSHALL` allocate a fresh physical database
//! from a PD TSO in the separate rotation namespace. The one-byte space marker
//! in every physical key head keeps the two namespaces mathematically disjoint
//! for the whole `u64` logical range, so a rotation can never alias a logical
//! database whose identifier happens to equal the allocated TSO.

use anydb_base::{
  DatabaseId, OrgId, VALKEY_ADMIN_ORG_GEN, VALKEY_DEFAULT_ORG_GEN, VALKEY_SPACE_ADMIN, ValkeyDbHead,
};

/// Namespace of one physical database identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(u8)]
pub enum DbSpace {
  /// Identity mapping of a logical database that never rotated.
  Identity = 0,
  /// Physical database allocated from a PD TSO by a rotation.
  Rotation = 1,
  /// Whole org generation retired by `FLUSHALL`.
  OrgGeneration = 2,
  /// Isolated management-plane administrative namespace.
  Admin = VALKEY_SPACE_ADMIN,
}

impl DbSpace {
  /// Persisted space marker byte.
  #[inline]
  #[must_use]
  pub const fn tag(self) -> u8 {
    self as u8
  }

  /// Decodes a persisted space marker.
  #[inline]
  #[must_use]
  pub const fn from_tag(raw: u8) -> Option<Self> {
    match raw {
      0 => Some(Self::Identity),
      1 => Some(Self::Rotation),
      2 => Some(Self::OrgGeneration),
      VALKEY_SPACE_ADMIN => Some(Self::Admin),
      _ => None,
    }
  }

  /// Exclusive end of the whole space, used to bound the last database.
  #[inline]
  #[must_use]
  pub const fn next_tag(self) -> u8 {
    self.tag() + 1
  }
}

/// Physical database identifier carrying its org generation and namespace marker.
///
/// The identity and rotation namespaces share the `u64` identifier value inside
/// each org generation without ever sharing the same physical key prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PhysDb {
  org_gen: u64,
  space: DbSpace,
  id: u64,
}

impl From<DatabaseId> for PhysDb {
  /// Treats a bare database identifier as one identity-namespace database.
  #[inline]
  fn from(db_id: DatabaseId) -> Self {
    Self::identity(db_id.get())
  }
}

impl PhysDb {
  /// Identity physical database of one logical database.
  #[inline]
  #[must_use]
  pub const fn identity(id: u64) -> Self {
    Self {
      org_gen: VALKEY_DEFAULT_ORG_GEN,
      space: DbSpace::Identity,
      id,
    }
  }

  /// Rotation physical database of one allocated TSO.
  #[inline]
  #[must_use]
  pub const fn rotation(id: u64) -> Self {
    Self {
      org_gen: VALKEY_DEFAULT_ORG_GEN,
      space: DbSpace::Rotation,
      id,
    }
  }

  /// Whole org generation retired by `FLUSHALL`.
  #[inline]
  #[must_use]
  pub const fn org_generation(org_gen: u64) -> Self {
    Self {
      org_gen,
      space: DbSpace::OrgGeneration,
      id: 0,
    }
  }

  /// Management-plane administrative database disjoint from every tenant keyspace.
  #[inline]
  #[must_use]
  pub const fn admin(id: u64) -> Self {
    Self {
      org_gen: VALKEY_ADMIN_ORG_GEN,
      space: DbSpace::Admin,
      id,
    }
  }

  /// Decodes one GC or quarantine physical database tuple.
  #[inline]
  #[must_use]
  pub const fn from_gc_parts(space: DbSpace, org_gen: u64, db_id: u64) -> Option<Self> {
    match space {
      DbSpace::Identity => Some(Self::identity(db_id).with_gen(org_gen)),
      DbSpace::Rotation => Some(Self::rotation(db_id).with_gen(org_gen)),
      DbSpace::OrgGeneration => {
        if db_id != 0 {
          return None;
        }
        Some(Self::org_generation(org_gen))
      }
      DbSpace::Admin => Some(Self::admin(db_id).with_gen(org_gen)),
    }
  }

  /// Org generation of this physical database.
  #[inline]
  #[must_use]
  pub const fn org_gen(self) -> u64 {
    self.org_gen
  }

  /// Same database inside a different org generation.
  #[inline]
  #[must_use]
  pub const fn with_gen(mut self, org_gen: u64) -> Self {
    self.org_gen = org_gen;
    self
  }

  /// Builds the shared 26-byte physical database head of `org_id`.
  #[inline]
  #[must_use]
  pub const fn to_head(self, org_id: OrgId) -> ValkeyDbHead {
    ValkeyDbHead::new(org_id, self.org_gen, self.space.tag(), self.id)
  }

  /// Decodes one [`PhysDb`] from a shared 26-byte physical database head.
  #[inline]
  #[must_use]
  pub const fn from_head(head: ValkeyDbHead) -> Option<Self> {
    let Some(space) = DbSpace::from_tag(head.space) else {
      return None;
    };
    Some(Self {
      org_gen: head.org_gen,
      space,
      id: head.db_id,
    })
  }

  /// Namespace of this physical database.
  #[inline]
  #[must_use]
  pub const fn space(self) -> DbSpace {
    self.space
  }

  /// Identifier inside the namespace.
  #[inline]
  #[must_use]
  pub const fn id(self) -> u64 {
    self.id
  }

  /// Database identifier as a bare `u64`.
  #[inline]
  #[must_use]
  pub const fn database(self) -> DatabaseId {
    DatabaseId::new(self.id)
  }

  /// Same namespace with a different identifier.
  #[inline]
  #[must_use]
  pub const fn with_id(self, id: u64) -> Self {
    Self { id, ..self }
  }

  /// Whether this database belongs to the identity namespace.
  #[inline]
  #[must_use]
  pub const fn is_identity(self) -> bool {
    matches!(self.space, DbSpace::Identity)
  }

  /// Whether this scope names a whole org generation.
  #[inline]
  #[must_use]
  pub const fn is_org_generation(self) -> bool {
    matches!(self.space, DbSpace::OrgGeneration)
  }

  /// Whether this database belongs to the management-plane admin namespace.
  #[inline]
  #[must_use]
  pub const fn is_admin(self) -> bool {
    matches!(self.space, DbSpace::Admin)
  }
}
