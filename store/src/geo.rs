//! 52-bit WGS-84 geohash layout shared by the spatial commands.
//!
//! A geo member is stored as a sorted-set member whose score is the
//! interleaved 52-bit geohash. Latitude uses the Mercator range
//! `[-85.05112878, 85.05112878]` so every score fits an exact `f64` integer.
//! Distances use the haversine formula on a spherical Earth, matching
//! Valkey's radius and box predicates.

use crate::{Error, Result};

/// Minimum supported longitude.
pub const GEO_LON_MIN: f64 = -180.0;
/// Maximum supported longitude.
pub const GEO_LON_MAX: f64 = 180.0;
/// Minimum supported latitude.
pub const GEO_LAT_MIN: f64 = -85.051_128_78;
/// Maximum supported latitude.
pub const GEO_LAT_MAX: f64 = 85.051_128_78;
/// Exclusive upper bound of a 52-bit geohash score.
pub const GEO_MAX_SCORE: u64 = 1 << 52;

/// Number of interleaved bits per axis.
const GEO_STEP: u64 = 26;
/// Number of cells per axis.
const GEO_CELL_CNT: u64 = 1 << GEO_STEP;
/// Earth radius in meters used by the haversine formula.
pub(crate) const EARTH_RADIUS_M: f64 = 6_372_797.560_856;
/// Standard geohash alphabet.
const GEO_ALPHABET: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";
/// Meters in one mile.
const METER_PER_MILE: f64 = 1_609.34;
/// Meters in one foot.
const METER_PER_FOOT: f64 = 0.304_8;

/// One decoded longitude/latitude pair.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct GeoPos {
  /// Longitude in degrees.
  pub lon: f64,
  /// Latitude in degrees.
  pub lat: f64,
}

/// One member of a `GEOADD` call.
#[derive(Debug, Clone, PartialEq)]
pub struct GeoItem {
  /// Longitude in degrees.
  pub lon: f64,
  /// Latitude in degrees.
  pub lat: f64,
  /// Member bytes.
  pub member: Vec<u8>,
}

/// Options of one `GEOADD` call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GeoAddCfg {
  /// Only add members that do not exist yet.
  pub nx: bool,
  /// Only update members that already exist.
  pub xx: bool,
  /// Count score updates as changes.
  pub ch: bool,
}

/// Distance unit of one spatial command.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum GeoUnit {
  /// Meters.
  #[default]
  Meter,
  /// Kilometers.
  Kilometer,
  /// Miles.
  Mile,
  /// Feet.
  Foot,
}

impl GeoUnit {
  /// Meters represented by one unit.
  pub(crate) fn to_meter(self) -> f64 {
    match self {
      Self::Meter => 1.0,
      Self::Kilometer => 1_000.0,
      Self::Mile => METER_PER_MILE,
      Self::Foot => METER_PER_FOOT,
    }
  }

  /// Converts a meter distance into this unit.
  pub(crate) fn convert_meter(self, meter: f64) -> f64 {
    meter / self.to_meter()
  }
}

/// Search origin of one `GEOSEARCH` call.
#[derive(Debug, Clone, PartialEq)]
pub enum GeoFrom {
  /// Use the position of an existing member.
  Member(Vec<u8>),
  /// Use an explicit longitude/latitude pair.
  LonLat {
    /// Longitude in degrees.
    lon: f64,
    /// Latitude in degrees.
    lat: f64,
  },
}

/// Search area of one `GEOSEARCH` call, expressed in the requested unit.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum GeoShape {
  /// Circular radius.
  Radius {
    /// Radius in the requested unit.
    radius: f64,
  },
  /// Axis-aligned box.
  Box {
    /// Box width in the requested unit.
    width: f64,
    /// Box height in the requested unit.
    height: f64,
  },
}

/// Result ordering of one `GEOSEARCH` call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GeoSort {
  /// Nearest first.
  Asc,
  /// Farthest first.
  Desc,
}

/// Options of one `GEOSEARCH` call.
#[derive(Debug, Clone, PartialEq)]
pub struct GeoSearchCfg {
  /// Search origin.
  pub from: GeoFrom,
  /// Search area.
  pub shape: GeoShape,
  /// Distance unit.
  pub unit: GeoUnit,
  /// Optional distance ordering.
  pub sort: Option<GeoSort>,
  /// Optional `(count, any)` limiter.
  pub count: Option<(usize, bool)>,
  /// Include the decoded coordinate.
  pub with_coord: bool,
  /// Include the distance.
  pub with_dist: bool,
  /// Include the raw geohash score.
  pub with_hash: bool,
}

/// One matched element of a spatial search.
#[derive(Debug, Clone, PartialEq)]
pub struct GeoResult {
  /// Member bytes.
  pub member: Vec<u8>,
  /// Distance in the requested unit when requested.
  pub dist: Option<f64>,
  /// Raw 52-bit geohash score when requested.
  pub hash: Option<u64>,
  /// Decoded coordinate when requested.
  pub coord: Option<GeoPos>,
}

/// Encodes one coordinate into a 52-bit geohash score.
pub fn geo_encode(lon: f64, lat: f64) -> Result<u64> {
  if !lon.is_finite() || !lat.is_finite() {
    return Err(Error::BadGeo);
  }
  if !(GEO_LON_MIN..=GEO_LON_MAX).contains(&lon) || !(GEO_LAT_MIN..=GEO_LAT_MAX).contains(&lat) {
    return Err(Error::BadGeo);
  }
  let lon_off = geo_step_offset(lon, GEO_LON_MIN, GEO_LON_MAX);
  let lat_off = geo_step_offset(lat, GEO_LAT_MIN, GEO_LAT_MAX);
  Ok(geo_interleave(lat_off, lon_off))
}

/// Decodes one 52-bit geohash score into cell-center coordinates.
pub fn geo_decode(score: f64) -> Option<GeoPos> {
  if !score.is_finite() || score < 0.0 || score >= GEO_MAX_SCORE as f64 {
    return None;
  }
  let (lat_off, lon_off) = geo_deinterleave(score as u64);
  Some(GeoPos {
    lon: geo_cell_center(lon_off, GEO_LON_MIN, GEO_LON_MAX),
    lat: geo_cell_center(lat_off, GEO_LAT_MIN, GEO_LAT_MAX),
  })
}

/// Re-encodes one stored score as an 11-character standard geohash.
pub fn geo_hash_string(score: f64) -> Option<String> {
  let pos = geo_decode(score)?;
  let lon_off = geo_step_offset(pos.lon, GEO_LON_MIN, GEO_LON_MAX);
  let lat_off = geo_step_offset(pos.lat, -90.0, 90.0);
  let bit = geo_interleave(lat_off, lon_off);
  let mut out = String::with_capacity(11);
  for idx in 0..11_u64 {
    let value = if idx == 10 {
      0
    } else {
      let shift = 52 - 5 * (idx + 1);
      ((bit >> shift) & 0x1f) as usize
    };
    out.push(char::from(GEO_ALPHABET[value]));
  }
  Some(out)
}

/// Great-circle distance in meters between two coordinates.
pub(crate) fn geo_distance_meter(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
  let lon1r = lon1.to_radians();
  let lon2r = lon2.to_radians();
  let v = ((lon2r - lon1r) / 2.0).sin();
  if v.abs() <= 1.0e-15 {
    return EARTH_RADIUS_M * (lat2 - lat1).to_radians().abs();
  }
  let lat1r = lat1.to_radians();
  let lat2r = lat2.to_radians();
  let u = ((lat2r - lat1r) / 2.0).sin();
  // Floating-point rounding can push the haversine term just above one for
  // near-antipodal points, and `asin` then yields NaN. Clamp it into its
  // mathematical range before the square root and the arc sine.
  let a = (u * u + lat1r.cos() * lat2r.cos() * v * v).clamp(0.0, 1.0);
  2.0 * EARTH_RADIUS_M * a.sqrt().clamp(0.0, 1.0).asin()
}

/// Longitude distance in meters at one latitude.
pub(crate) fn geo_lon_distance(lon1: f64, lon2: f64, lat: f64) -> f64 {
  geo_distance_meter(lon1, lat, lon2, lat)
}

/// Latitude distance in meters.
pub(crate) fn geo_lat_distance(lat1: f64, lat2: f64) -> f64 {
  EARTH_RADIUS_M * (lat2 - lat1).to_radians().abs()
}

/// Maps one coordinate onto a fixed-point cell index.
pub(crate) fn geo_step_offset(value: f64, min: f64, max: f64) -> u64 {
  let scale = GEO_CELL_CNT as f64;
  let offset = ((value - min) / (max - min) * scale).floor();
  if offset <= 0.0 {
    0
  } else if offset >= scale {
    GEO_CELL_CNT - 1
  } else {
    offset as u64
  }
}

/// Center coordinate of one fixed-point cell.
fn geo_cell_center(offset: u64, min: f64, max: f64) -> f64 {
  let center = min + (offset as f64 + 0.5) * (max - min) / (GEO_CELL_CNT as f64);
  center.clamp(min, max)
}

/// Interleaves latitude bits in even positions and longitude bits in odd.
pub(crate) fn geo_interleave(lat: u64, lon: u64) -> u64 {
  let mut bit = 0_u64;
  for step in 0..GEO_STEP {
    bit |= ((lat >> step) & 1) << (2 * step);
    bit |= ((lon >> step) & 1) << (2 * step + 1);
  }
  bit
}

/// Splits an interleaved geohash into its latitude and longitude parts.
pub(crate) fn geo_deinterleave(bit: u64) -> (u64, u64) {
  let mut lat = 0_u64;
  let mut lon = 0_u64;
  for step in 0..GEO_STEP {
    lat |= ((bit >> (2 * step)) & 1) << step;
    lon |= ((bit >> (2 * step + 1)) & 1) << step;
  }
  (lat, lon)
}
