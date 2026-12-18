use std::collections::BTreeMap;

use anydb_admin_proto::{
  usage::{DetailView, ManifestView, View, resolve_total, resolve_user},
  usage_key,
};
use hio::buf::LocalBuf;
use hivk::{Client, Exec, FromVal, Json, Key3, ToArg, Val};
use jiff::{
  Timestamp,
  civil::{Date, Time},
  tz::TimeZone,
};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};

/// UTC billing month (YYYYMM). None selects the database total across users.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Scope {
  pub month: u32,
  pub user: Option<u64>,
}

/// One database reading for a scope.
#[derive(Clone, Copy, Debug)]
pub struct Query<'a> {
  pub(super) scope: Scope,
  pub(super) engine: &'a str,
  pub(super) db: u64,
}

impl Scope {
  /// UTC month and first hour of a cumulative snapshot ending at an exclusive hour.
  pub fn through_hour(end_hour: u64) -> Result<(Self, u64)> {
    let last = end_hour.checked_sub(1).ok_or(Error::Snapshot)?;
    let sec =
      i64::try_from(last.checked_mul(3600).ok_or(Error::Snapshot)?).map_err(|_| Error::Snapshot)?;
    let dt = TimeZone::UTC.to_datetime(Timestamp::from_second(sec).map_err(|_| Error::Snapshot)?);
    let month = u32::try_from(i32::from(dt.year()) * 100 + i32::from(dt.month()))
      .map_err(|_| Error::Snapshot)?;
    let offset = (dt.day() - 1) as u64 * 24 + dt.hour() as u64;
    Ok((Self { month, user: None }, last - offset))
  }

  /// Select a database for publishing or reading a monthly snapshot.
  pub const fn query(self, engine: &str, db: u64) -> Query<'_> {
    Query {
      scope: self,
      engine,
      db,
    }
  }

  pub(super) fn key(self, id: u64) -> Result<String> {
    usage_key(id, self.month, self.user).ok_or(Error::Snapshot)
  }
}

/// Completeness of a published usage snapshot.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum GapStatus {
  /// Trusted progress covers every hour and no explicit gap remains.
  #[default]
  Confirmed,
  /// Explicit missing intervals remain inside trusted coverage.
  Missing,
  /// The snapshot extends past trusted confirmed progress.
  Unconfirmed,
}

impl GapStatus {
  /// Combines two readings, keeping the least complete status.
  #[must_use]
  pub fn merge(self, other: Self) -> Self {
    match (self, other) {
      (Self::Missing, _) | (_, Self::Missing) => Self::Missing,
      (Self::Unconfirmed, _) | (_, Self::Unconfirmed) => Self::Unconfirmed,
      _ => Self::Confirmed,
    }
  }

  /// Whether this status may not be published as zero usage.
  #[must_use]
  pub fn rejects_zero(self) -> bool {
    self != Self::Confirmed
  }
}

/// Cumulative CPU and storage integral for the month, plus live logical size.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Usage {
  pub as_of_ms: u64,
  pub cpu_us: u128,
  pub storage_byte: u64,
  pub storage_byte_day: u128,
  pub gap: GapStatus,
}

/// None means the database exists but the ledger has not supplied a snapshot.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Database {
  pub name: String,
  pub usage: Option<Usage>,
}

// Keep the committed membership in the same field as the total. During a
// retry the old details may have been overwritten already.
#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub(super) struct Manifest {
  pub(super) name: String,
  pub(super) usage: Option<Usage>,
  pub(super) user_li: Vec<u64>,
  // Upstream source that owns the database. Must be explicit and nonzero.
  pub(super) source: u64,
  // Monotonic manifest revision. A pure rename advances only this field and
  // the display name while keeping the usage watermark and counters intact.
  pub(super) revision: u64,
}

// Persisted manifests always carry a revision. The raw wire shape keeps the
// field optional so a missing revision is rejected explicitly instead of
// silently defaulting to a valid version.
#[derive(Deserialize)]
struct ManifestWire {
  name: String,
  usage: Option<Usage>,
  #[serde(default)]
  user_li: Vec<u64>,
  #[serde(default)]
  source: u64,
  revision: Option<u64>,
}

impl ManifestWire {
  fn decode(self) -> Result<Manifest> {
    if self.source == 0 {
      return Err(Error::Snapshot);
    }
    let revision = self.revision.ok_or(Error::Snapshot)?;
    Ok(Manifest {
      name: self.name,
      usage: self.usage,
      user_li: self.user_li,
      source: self.source,
      revision,
    })
  }
}

// One deduplicated user reading. The display name lives only in the verified
// whole-database manifest and is assembled by readers.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Detail {
  pub(super) usage: Usage,
}

impl Detail {
  pub(super) fn decode(raw: &LocalBuf) -> Result<Self> {
    Ok(Self::from_val(Val::Bulk(raw.clone()))?)
  }
}

impl FromVal for Detail {
  fn from_val(val: Val) -> hivk::Result<Self> {
    Json::<Self>::from_val(val).map(Json::into_inner)
  }
}

impl Manifest {
  pub(super) fn decode(raw: &LocalBuf) -> Result<Self> {
    let manifest = Json::<ManifestWire>::from_val(Val::Bulk(raw.clone()))?.into_inner();
    let manifest = manifest.decode()?;
    Ok(manifest)
  }

  pub(super) fn database(self) -> Database {
    Database {
      name: self.name,
      usage: self.usage,
    }
  }

  pub(super) fn version(&self, org: u64, month: u32) -> Version {
    Version {
      source: self.source,
      org,
      month,
      as_of_ms: self.usage.map_or(0, |usage| usage.as_of_ms),
      revision: self.revision,
    }
  }

  fn check_source(&self) -> Result<()> {
    if self.source == 0 {
      return Err(Error::Snapshot);
    }
    Ok(())
  }

  pub(super) fn check(&self, month: u32) -> Result<()> {
    self.check_source()?;
    match resolve_total(Some(self.view())) {
      View::Invalid | View::Conflict => return Err(Error::Snapshot),
      View::Missing | View::Pending | View::Confirmed(_) => {}
    }
    if let Some(usage) = self.usage {
      usage.check_month(month)?;
    }
    Ok(())
  }

  pub(super) fn view(&self) -> ManifestView<'_> {
    ManifestView {
      name: &self.name,
      as_of_ms: self.usage.map(|usage| usage.as_of_ms),
      user_li: &self.user_li,
    }
  }
}

impl FromVal for Manifest {
  fn from_val(val: Val) -> hivk::Result<Self> {
    let manifest = Json::<ManifestWire>::from_val(val).map(Json::into_inner)?;
    manifest.decode().map_err(|_| hivk::Error::TypeMismatch {
      expect: "usage manifest",
      got: "invalid manifest fields",
    })
  }
}

/// Publication version of one database manifest, bound to its source, the
/// authenticated organization, and the UTC billing month.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Version {
  pub source: u64,
  pub org: u64,
  pub month: u32,
  pub as_of_ms: u64,
  pub revision: u64,
}

impl Version {
  pub const fn new(source: u64, org: u64, month: u32, as_of_ms: u64) -> Self {
    Self {
      source,
      org,
      month,
      as_of_ms,
      revision: 0,
    }
  }

  /// Reject versions minted for another organization or billing month.
  pub fn check(&self, org: u64, month: u32) -> Result<()> {
    if self.source == 0
      || org == 0
      || self.org != org
      || self.month != month
      || usage_key(self.org, self.month, None).is_none()
    {
      return Err(Error::Conflict);
    }
    Ok(())
  }
}

/// Resource identity inside one organization and billing month.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ResourceId {
  pub engine: String,
  pub db: u64,
}

impl ResourceId {
  pub fn new(engine: impl Into<String>, db: u64) -> Result<Self> {
    let engine = engine.into();
    if engine.is_empty() || engine.contains(':') {
      return Err(Error::Snapshot);
    }
    Ok(Self { engine, db })
  }

  pub fn parse(field: &str) -> Result<Self> {
    let (engine, db) = field.split_once(':').ok_or(Error::Snapshot)?;
    let db = db.parse::<u64>().map_err(|_| Error::Snapshot)?;
    let resource = Self::new(engine, db)?;
    if resource.field()? != field {
      return Err(Error::Snapshot);
    }
    Ok(resource)
  }

  pub fn field(&self) -> Result<String> {
    if self.engine.is_empty() || self.engine.contains(':') {
      return Err(Error::Snapshot);
    }
    Ok(format!("{}:{}", self.engine, self.db))
  }
}

impl FromVal for Database {
  fn from_val(val: Val) -> hivk::Result<Self> {
    Json::<Self>::from_val(val).map(Json::into_inner)
  }
}

/// Read the current confirmed usage version for one resource. This is the
/// only usage fact a bill publisher may cite.
pub(crate) async fn confirmed_version(
  client: &Client,
  org: u64,
  month: u32,
  engine: &str,
  db: u64,
) -> Result<Version> {
  let scope = Scope { month, user: None };
  let (key, field) = scope.query(engine, db).address(org)?;
  let raw = client
    .hget::<LocalBuf>(&key, &field)
    .await?
    .ok_or(Error::Snapshot)?;
  let manifest = Manifest::decode(&raw)?;
  manifest.check(month)?;
  let version = manifest.version(org, month);
  version.check(org, month)?;
  match resolve_total(Some(manifest.view())) {
    View::Confirmed(as_of) if as_of == version.as_of_ms && manifest.usage.is_some() => Ok(version),
    _ => Err(Error::Snapshot),
  }
}

/// Whether a snapshot cutoff belongs to the requested month, allowing the
/// following month's exclusive midnight boundary to close it.
pub(crate) fn check_as_of_month(as_of_ms: u64, month: u32) -> Result<()> {
  if as_of_ms == 0 {
    return Err(Error::Snapshot);
  }
  let ms = i64::try_from(as_of_ms).map_err(|_| Error::Snapshot)?;
  let watermark = Timestamp::from_millisecond(ms).map_err(|_| Error::Snapshot)?;
  let dt = TimeZone::UTC.to_datetime(watermark);
  let expected = i32::try_from(month).map_err(|_| Error::Snapshot)?;
  let in_month = |date: Date| i32::from(date.year()) * 100 + i32::from(date.month()) == expected;
  if in_month(dt.date())
    || (dt.time() == Time::midnight() && dt.date().yesterday().is_ok_and(in_month))
  {
    return Ok(());
  }
  Err(Error::Snapshot)
}

impl Usage {
  /// Convert month-to-date counters, never individual queries or polling deltas.
  /// The source retains sub-unit remainders until the next cumulative reading.
  pub const fn from_cumulative(
    as_of_ms: u64,
    cpu_ns: u128,
    storage_byte: u64,
    byte_ms: u128,
  ) -> Self {
    Self {
      as_of_ms,
      cpu_us: cpu_ns / 1_000,
      storage_byte,
      storage_byte_day: byte_ms / 86_400_000,
      gap: GapStatus::Confirmed,
    }
  }

  /// Attaches the completeness status of the trusted source.
  #[must_use]
  pub const fn with_gap(mut self, gap: GapStatus) -> Self {
    self.gap = gap;
    self
  }

  /// Sum a complete, deduplicated set of user snapshots including unassigned usage.
  /// Convert each user's counters once so the database total reconciles exactly.
  pub fn from_shares<'a>(shares: impl IntoIterator<Item = &'a Self>) -> Result<Self> {
    let mut rest = shares.into_iter();
    let first = *rest.next().ok_or(Error::Snapshot)?;
    if first.as_of_ms == 0 {
      return Err(Error::Snapshot);
    }
    rest.try_fold(first, |mut total, share| {
      if share.as_of_ms != total.as_of_ms {
        return Err(Error::Snapshot);
      }
      total.cpu_us = total
        .cpu_us
        .checked_add(share.cpu_us)
        .ok_or(Error::Snapshot)?;
      total.storage_byte = total
        .storage_byte
        .checked_add(share.storage_byte)
        .ok_or(Error::Snapshot)?;
      total.storage_byte_day = total
        .storage_byte_day
        .checked_add(share.storage_byte_day)
        .ok_or(Error::Snapshot)?;
      total.gap = total.gap.merge(share.gap);
      Ok(total)
    })
  }

  /// A closed month can be stamped at the exclusive boundary of the following month.
  pub(super) fn check_month(self, month: u32) -> Result<()> {
    check_as_of_month(self.as_of_ms, month)
  }

  /// Whether this reading is stamped exactly at the next month's boundary.
  pub(super) fn closes_month(self, month: u32) -> Result<bool> {
    if self.as_of_ms == 0 {
      return Err(Error::Snapshot);
    }
    let ms = i64::try_from(self.as_of_ms).map_err(|_| Error::Snapshot)?;
    let watermark = Timestamp::from_millisecond(ms).map_err(|_| Error::Snapshot)?;
    let dt = TimeZone::UTC.to_datetime(watermark);
    let expected = i32::try_from(month).map_err(|_| Error::Snapshot)?;
    let in_month = |date: Date| i32::from(date.year()) * 100 + i32::from(date.month()) == expected;
    Ok(
      dt.time() == Time::midnight()
        && !in_month(dt.date())
        && dt.date().yesterday().is_ok_and(in_month),
    )
  }
}

impl<'a> Query<'a> {
  pub(super) fn field(self) -> Result<impl ToArg + Copy + 'a> {
    if self.engine.is_empty() || self.engine.contains(':') {
      return Err(Error::Snapshot);
    }
    Ok(Key3(self.engine, ":", self.db))
  }

  pub(super) fn address(self, id: u64) -> Result<(String, impl ToArg + Copy)> {
    Ok((self.scope.key(id)?, self.field()?))
  }
}

pub(super) type ManifestMap = BTreeMap<ResourceId, (String, Manifest)>;
pub(super) type ManifestPage = (u64, Vec<(String, Manifest)>);

pub(super) fn detail_needs_update(prev: Usage, usage: Usage) -> Result<bool> {
  if prev.as_of_ms > usage.as_of_ms {
    return Err(Error::Conflict);
  }
  if prev.as_of_ms == usage.as_of_ms {
    if prev != usage {
      return Err(Error::Conflict);
    }
    return Ok(false);
  }
  // Details may keep an older cutoff when only the watermark advanced.
  let same_counters = (Usage {
    as_of_ms: usage.as_of_ms,
    ..prev
  }) == usage;
  if same_counters {
    return Ok(false);
  }
  if usage.cpu_us < prev.cpu_us || usage.storage_byte_day < prev.storage_byte_day {
    return Err(Error::Regression);
  }
  Ok(true)
}

pub(crate) fn field_text(engine: &str, db: u64) -> Result<String> {
  if engine.is_empty() || engine.contains(':') {
    return Err(Error::Snapshot);
  }
  Ok(format!("{engine}:{db}"))
}

pub(super) fn confirm_user_row(
  manifest: Manifest,
  user: u64,
  detail: Usage,
) -> Result<Option<Database>> {
  let detail_view = DetailView {
    as_of_ms: Some(detail.as_of_ms),
  };
  match resolve_user(Some(manifest.view()), user, Some(detail_view)) {
    View::Missing => Ok(None),
    View::Pending => Ok(Some(Database {
      name: manifest.name,
      usage: None,
    })),
    View::Invalid => Err(Error::Snapshot),
    View::Conflict => Err(Error::Conflict),
    View::Confirmed(as_of) => {
      let usage = Usage {
        as_of_ms: as_of,
        ..detail
      };
      Ok(Some(Database {
        name: manifest.name,
        usage: Some(usage),
      }))
    }
  }
}

pub(super) fn reader_key(scope: Scope) -> Result<String> {
  if usage_key(1, scope.month, scope.user).is_none() {
    return Err(Error::Snapshot);
  }
  Ok(match scope.user {
    Some(user) => format!("usage:{:06}:user:{user}", scope.month),
    None => format!("usage:{:06}", scope.month),
  })
}
