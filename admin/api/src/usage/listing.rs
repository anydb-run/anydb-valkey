use std::collections::BTreeMap;

use anydb_admin_proto::{
  usage::{View, resolve_total, user_listed},
  usage_key,
};
use hivk::{Exec, ScanOpt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::{
  BATCH,
  model::{
    Database, Detail, GapStatus, Manifest, ManifestMap, ManifestPage, ResourceId, Scope, Usage,
    Version, confirm_user_row, reader_key,
  },
  reader::Reader,
};
use crate::error::{Error, Result};

/// Publication state of one registered resource.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Status {
  Pending,
  Confirmed,
}

/// One deduplicated resource reading in a verified listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
  pub resource: ResourceId,
  pub database: Database,
  pub version: Version,
}

impl Entry {
  pub fn status(&self) -> Status {
    if self.database.usage.is_some() {
      Status::Confirmed
    } else {
      Status::Pending
    }
  }
}

/// Source scope of a verified listing. Empty and mixed listings are distinct
/// from one verified source and never use zero as a source identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ListingSource {
  Empty,
  Single(u64),
  Mixed,
}

/// Verifiable snapshot token over one deduplicated, scope-bound listing.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SnapshotVersion {
  pub source: ListingSource,
  pub org: u64,
  pub month: u32,
  pub as_of_ms: u64,
  pub digest: [u8; 32],
}

impl SnapshotVersion {
  pub fn check(&self, org: u64, month: u32) -> Result<()> {
    if org == 0
      || self.org != org
      || self.month != month
      || usage_key(self.org, self.month, None).is_none()
    {
      return Err(Error::Conflict);
    }
    if matches!(self.source, ListingSource::Single(0)) {
      return Err(Error::Conflict);
    }
    Ok(())
  }
}

/// Complete listing read from one stable publication state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Listing {
  pub org: u64,
  pub scope: Scope,
  pub entries: Vec<Entry>,
  pub version: SnapshotVersion,
}

impl Listing {
  fn new(org: u64, scope: Scope, entries: Vec<Entry>) -> Self {
    let version = snapshot_version(org, scope, &entries);
    Self {
      org,
      scope,
      entries,
      version,
    }
  }

  pub fn entry(&self, engine: &str, db: u64) -> Option<&Entry> {
    self
      .entries
      .iter()
      .find(|entry| entry.resource.engine == engine && entry.resource.db == db)
  }
}

fn snapshot_version(org: u64, scope: Scope, entries: &[Entry]) -> SnapshotVersion {
  let mut hash = Sha256::new();
  hash.update(b"anydb-usage-listing-v1\0");
  hash.update(org.to_be_bytes());
  hash.update(scope.month.to_be_bytes());
  match scope.user {
    Some(user) => {
      hash.update([1]);
      hash.update(user.to_be_bytes());
    }
    None => hash.update([0]),
  }
  hash.update(
    u64::try_from(entries.len())
      .unwrap_or(u64::MAX)
      .to_be_bytes(),
  );
  let mut source = None;
  let mut mixed = false;
  let mut as_of_ms = 0;
  for entry in entries {
    hash.update(entry.version.source.to_be_bytes());
    hash.update(entry.version.org.to_be_bytes());
    hash.update(entry.version.month.to_be_bytes());
    hash.update(entry.version.as_of_ms.to_be_bytes());
    hash.update(entry.version.revision.to_be_bytes());
    hash.update(
      u64::try_from(entry.resource.engine.len())
        .unwrap_or(u64::MAX)
        .to_be_bytes(),
    );
    hash.update(entry.resource.engine.as_bytes());
    hash.update(entry.resource.db.to_be_bytes());
    hash.update(
      u64::try_from(entry.database.name.len())
        .unwrap_or(u64::MAX)
        .to_be_bytes(),
    );
    hash.update(entry.database.name.as_bytes());
    match entry.database.usage {
      Some(usage) => {
        hash.update([1]);
        hash.update(usage.as_of_ms.to_be_bytes());
        hash.update(usage.cpu_us.to_be_bytes());
        hash.update(usage.storage_byte.to_be_bytes());
        hash.update(usage.storage_byte_day.to_be_bytes());
        hash.update([match usage.gap {
          GapStatus::Confirmed => 0,
          GapStatus::Missing => 1,
          GapStatus::Unconfirmed => 2,
        }]);
        as_of_ms = as_of_ms.max(usage.as_of_ms);
      }
      None => hash.update([0]),
    }
    match source {
      None => source = Some(entry.version.source),
      Some(previous) if previous != entry.version.source => mixed = true,
      _ => {}
    }
  }
  let source = match (source, mixed) {
    (None, _) => ListingSource::Empty,
    (Some(_), true) => ListingSource::Mixed,
    (Some(source), false) => ListingSource::Single(source),
  };
  SnapshotVersion {
    source,
    org,
    month: scope.month,
    as_of_ms,
    digest: hash.finalize().into(),
  }
}

struct RawPass {
  total: ManifestMap,
  user: BTreeMap<ResourceId, Option<Usage>>,
}

enum Resolved {
  Entry(Entry),
  Skip,
}

impl Reader {
  /// Read a complete, deduplicated listing from one stable publication state.
  /// A version change between pages discards the partial pass and retries.
  pub async fn listing(&self, scope: Scope) -> Result<Listing> {
    for _ in 0..SNAPSHOT_ATTEMPTS {
      let Some(first) = self.raw_pass(scope).await? else {
        continue;
      };
      let Some(second) = self.raw_pass(scope).await? else {
        continue;
      };
      let Some(stable) = reconcile_pass(self.id, scope, first, second)? else {
        continue;
      };
      let mut entries = Vec::new();
      for (resource, (_, manifest)) in stable.total {
        let user = stable.user.get(&resource).cloned().flatten();
        match resolve_entry(self.id, scope, resource, manifest, user)? {
          Resolved::Entry(entry) => entries.push(entry),
          Resolved::Skip => {}
        }
      }
      return Ok(Listing::new(self.id, scope, entries));
    }
    Err(Error::Conflict)
  }

  /// Verify that a listing still matches one stable state for this reader.
  /// A newer publication version is stale; changed content at the same
  /// version is a conflict.
  pub async fn verify_listing(&self, listing: &Listing) -> Result<()> {
    if listing.org != self.id
      || listing.version.org != self.id
      || listing.scope.month != listing.version.month
    {
      return Err(Error::Conflict);
    }
    listing.version.check(self.id, listing.scope.month)?;
    if snapshot_version(self.id, listing.scope, &listing.entries) != listing.version {
      return Err(Error::Conflict);
    }
    let current = self.listing(listing.scope).await?;
    if current.entries.len() != listing.entries.len() {
      return Err(Error::Snapshot);
    }
    for (old, new) in listing.entries.iter().zip(&current.entries) {
      if old.resource != new.resource {
        return Err(Error::Snapshot);
      }
      if old.version != new.version {
        return Err(Error::Snapshot);
      }
      if old.database != new.database {
        return Err(Error::Conflict);
      }
    }
    if current.version != listing.version {
      return Err(Error::Conflict);
    }
    Ok(())
  }

  /// Re-read the scope and require the same verifiable snapshot token.
  pub async fn verify_snapshot(&self, scope: Scope, expected: SnapshotVersion) -> Result<()> {
    expected.check(self.id, scope.month)?;
    let current = self.listing(scope).await?;
    if current.version != expected {
      return Err(Error::Conflict);
    }
    Ok(())
  }

  async fn scan_manifests(&self, scope: Scope, key: &str) -> Result<Option<ManifestMap>> {
    let mut map: ManifestMap = BTreeMap::new();
    let mut cursor = 0u64;
    loop {
      let (next, row_li): ManifestPage = self
        .client
        .hscan(key, cursor, ScanOpt::new().count(BATCH))
        .await?;
      for (field, manifest) in row_li {
        let resource = ResourceId::parse(&field)?;
        if resource.field()? != field {
          return Err(Error::Snapshot);
        }
        manifest.check(scope.month)?;
        if let Some((_, prior)) = map.get(&resource) {
          if prior == &manifest {
            continue;
          }
          if prior.version(self.id, scope.month) == manifest.version(self.id, scope.month) {
            return Err(Error::Conflict);
          }
          return Ok(None);
        }
        map.insert(resource, (field, manifest));
      }
      if next == 0 {
        return Ok(Some(map));
      }
      cursor = next;
    }
  }

  async fn raw_pass(&self, scope: Scope) -> Result<Option<RawPass>> {
    let total_key = reader_key(Scope {
      user: None,
      ..scope
    })?;
    let Some(total) = self.scan_manifests(scope, &total_key).await? else {
      return Ok(None);
    };
    let Some(user) = scope.user else {
      return Ok(Some(RawPass {
        total,
        user: BTreeMap::new(),
      }));
    };
    let user_key = reader_key(scope)?;
    let mut user_map: BTreeMap<ResourceId, Option<Usage>> = BTreeMap::new();
    let mut detail_resource = Vec::new();
    let mut detail_field = Vec::new();
    for (resource, (field, manifest)) in &total {
      manifest.check(scope.month)?;
      match resolve_total(Some(manifest.view())) {
        View::Invalid | View::Conflict => return Err(Error::Snapshot),
        View::Missing | View::Pending => {}
        View::Confirmed(_) => {
          if user_listed(&manifest.view(), user) {
            detail_resource.push(resource.clone());
            detail_field.push(field.clone());
          }
        }
      }
    }
    let mut resource_iter = detail_resource.into_iter();
    for chunk in detail_field.chunks(BATCH) {
      let user_reply: Vec<Option<Detail>> = self.client.hmget(&user_key, chunk).await?;
      if user_reply.len() != chunk.len() {
        return Err(Error::Snapshot);
      }
      for row in user_reply {
        let resource = resource_iter.next().ok_or(Error::Snapshot)?;
        user_map.insert(resource, row.map(|detail| detail.usage));
      }
    }
    Ok(Some(RawPass {
      total,
      user: user_map,
    }))
  }
}

const SNAPSHOT_ATTEMPTS: usize = 16;

fn reconcile_pass(
  org: u64,
  scope: Scope,
  first: RawPass,
  second: RawPass,
) -> Result<Option<RawPass>> {
  if first.total.len() != second.total.len() || first.user.len() != second.user.len() {
    return Ok(None);
  }
  for ((resource, (_, old)), (new_resource, (_, new))) in first.total.iter().zip(&second.total) {
    if resource != new_resource {
      return Ok(None);
    }
    let old_version = old.version(org, scope.month);
    let new_version = new.version(org, scope.month);
    if old_version != new_version {
      return Ok(None);
    }
    if old != new {
      return Err(Error::Conflict);
    }
    if scope.user.is_some() {
      let old_user = first.user.get(resource).cloned().flatten();
      let new_user = second.user.get(resource).cloned().flatten();
      match (old_user, new_user) {
        (None, None) => {}
        (Some(old_user), Some(new_user)) => {
          if old_user.as_of_ms != new_user.as_of_ms {
            return Ok(None);
          }
          if old_user != new_user {
            return Err(Error::Conflict);
          }
        }
        _ => return Ok(None),
      }
    }
  }
  Ok(Some(second))
}

fn resolve_entry(
  org: u64,
  scope: Scope,
  resource: ResourceId,
  manifest: Manifest,
  user: Option<Usage>,
) -> Result<Resolved> {
  manifest.check(scope.month)?;
  let version = manifest.version(org, scope.month);
  version.check(org, scope.month)?;
  let Some(user_id) = scope.user else {
    return Ok(Resolved::Entry(Entry {
      resource,
      database: manifest.database(),
      version,
    }));
  };
  if resolve_total(Some(manifest.view())) == View::Pending {
    return Ok(Resolved::Entry(Entry {
      resource,
      database: manifest.database(),
      version,
    }));
  }
  if !user_listed(&manifest.view(), user_id) {
    return Ok(Resolved::Skip);
  }
  let Some(detail) = user else {
    return Err(Error::Conflict);
  };
  let Some(database) = confirm_user_row(manifest, user_id, detail)? else {
    return Ok(Resolved::Skip);
  };
  Ok(Resolved::Entry(Entry {
    resource,
    database,
    version,
  }))
}
