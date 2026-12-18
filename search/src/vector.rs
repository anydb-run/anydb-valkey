//! Dense vector validation and exact distance kernels for `FT.SEARCH` KNN.
//!
//! The kernels delegate to `anydb_tuple::VectorFloat32`, so the squared L2,
//! cosine and inner-product distances match the TiKV coprocessor exactly. The
//! HNSW index uses the same metric mapping, which keeps a `FLAT` fallback and a
//! persisted `HNSW` graph numerically interchangeable.

use anydb_index::{Error as AnydbIndexError, VectorMetric};
use anydb_tuple::VectorFloat32Ref;

use crate::error::{Error, Result};

/// Parses one `DISTANCE_METRIC` argument.
pub fn parse_vector_metric(raw: &str) -> Option<VectorMetric> {
  if raw.eq_ignore_ascii_case("COSINE") {
    Some(VectorMetric::Cosine)
  } else if raw.eq_ignore_ascii_case("L2") {
    Some(VectorMetric::L2)
  } else if raw.eq_ignore_ascii_case("IP") {
    Some(VectorMetric::InnerProduct)
  } else {
    None
  }
}

/// Vector index algorithm declared after the `VECTOR` type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorAlgo {
  /// Flat scan over the persisted vectors.
  #[default]
  Flat,
  /// Persisted HNSW graph.
  Hnsw,
}

impl VectorAlgo {
  /// Parses one `VECTOR` algorithm token.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("FLAT") {
      Some(Self::Flat)
    } else if raw.eq_ignore_ascii_case("HNSW") {
      Some(Self::Hnsw)
    } else {
      None
    }
  }

  /// Stable uppercase name.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Flat => "FLAT",
      Self::Hnsw => "HNSW",
    }
  }
}

/// Validates cardinality and finiteness of one document vector.
pub fn validate_vector(value: &[f32], dim: usize) -> Result<()> {
  if value.len() != dim {
    return Err(Error::VectorDim {
      expected: dim,
      got: value.len(),
    });
  }
  for (index, element) in value.iter().enumerate() {
    if !element.is_finite() {
      return Err(Error::VectorNotFinite(index));
    }
  }
  Ok(())
}

/// Distance between two equally dimensioned vectors.
///
/// Callers validate both sides first, so the kernel only performs arithmetic.
pub fn distance(metric: VectorMetric, left: &[f32], right: &[f32]) -> Result<f64> {
  let left = VectorFloat32Ref::from_f32(left).map_err(tuple_err)?;
  let right = VectorFloat32Ref::from_f32(right).map_err(tuple_err)?;
  let value = match metric {
    VectorMetric::Cosine => left.cosine_distance(right),
    VectorMetric::L2 => left.l2_distance(right).map(|value| value * value),
    VectorMetric::InnerProduct => left.negative_inner_product(right),
  }
  .map_err(tuple_err)?;
  Ok(value)
}

/// Decodes a little-endian `f32` blob and enforces the declared dimension.
pub fn decode_vector(raw: &[u8], dim: usize) -> Result<Vec<f32>> {
  if !raw.len().is_multiple_of(4) {
    return Err(Error::InvalidParam(Box::from("vector blob length")));
  }
  let got = raw.len() / 4;
  if got != dim {
    return Err(Error::VectorDim { expected: dim, got });
  }
  let mut value_li = Vec::with_capacity(dim);
  let (chunk_li, _) = raw.as_chunks::<4>();
  for chunk in chunk_li {
    value_li.push(f32::from_le_bytes(*chunk));
  }
  validate_vector(&value_li, dim)?;
  Ok(value_li)
}

/// Decodes a comma or whitespace separated decimal vector.
///
/// An enclosing `[...]` pair, the JSON array notation clients commonly send for
/// a `PARAMS` vector, is accepted as well as the bare list.
pub fn parse_vector_text(raw: &str, dim: usize) -> Result<Vec<f32>> {
  let raw = raw.trim();
  let raw = raw
    .strip_prefix('[')
    .and_then(|inner| inner.strip_suffix(']'))
    .unwrap_or(raw);
  let mut value_li = Vec::with_capacity(dim);
  for part in raw.split([',', ' ', '\t', '\n']) {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    let Ok(value) = part.parse::<f32>() else {
      return Err(Error::InvalidParam(Box::from("vector text")));
    };
    value_li.push(value);
  }
  validate_vector(&value_li, dim)?;
  Ok(value_li)
}

/// Encodes one validated vector as its little-endian row payload.
#[must_use]
pub fn encode_vector(value: &[f32]) -> Vec<u8> {
  let mut out = Vec::with_capacity(value.len() * 4);
  for element in value {
    out.extend_from_slice(&element.to_le_bytes());
  }
  out
}

/// Decodes one little-endian `f32` row payload without a dimension check.
pub fn decode_vector_raw(raw: &[u8]) -> Result<Vec<f32>> {
  if !raw.len().is_multiple_of(4) {
    return Err(Error::Corrupt(Box::from("vector row width")));
  }
  Ok(
    raw
      .as_chunks::<4>()
      .0
      .iter()
      .map(|chunk| f32::from_le_bytes(*chunk))
      .collect(),
  )
}

/// Maps a tuple codec error into the index error family.
fn tuple_err(err: anydb_tuple::Error) -> Error {
  Error::Index(AnydbIndexError::from(err))
}
