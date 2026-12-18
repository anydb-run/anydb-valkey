//! Aggregate scalar value with a deterministic total order.

use core::{
  cmp::Ordering,
  hash::{Hash, Hasher},
};

use crate::codec::norm_float;

/// One aggregate scalar.
#[derive(Debug, Clone, PartialEq)]
pub enum AggValue {
  /// Missing or inapplicable value.
  Null,
  /// Finite numeric value.
  Number(f64),
  /// Text or tag value.
  Text(Box<str>),
}

impl Eq for AggValue {}

impl Hash for AggValue {
  fn hash<H: Hasher>(&self, state: &mut H) {
    match self {
      Self::Null => state.write_u8(0),
      Self::Number(value) => {
        state.write_u8(1);
        norm_float(*value).to_bits().hash(state);
      }
      Self::Text(value) => {
        state.write_u8(2);
        value.hash(state);
      }
    }
  }
}

impl PartialOrd for AggValue {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for AggValue {
  fn cmp(&self, other: &Self) -> Ordering {
    match (self, other) {
      (Self::Null, Self::Null) => Ordering::Equal,
      (Self::Null, _) => Ordering::Less,
      (_, Self::Null) => Ordering::Greater,
      (Self::Number(left), Self::Number(right)) => left.total_cmp(right),
      (Self::Number(_), Self::Text(_)) => Ordering::Less,
      (Self::Text(_), Self::Number(_)) => Ordering::Greater,
      (Self::Text(left), Self::Text(right)) => left.cmp(right),
    }
  }
}

impl AggValue {
  /// Numeric payload, if any.
  #[must_use]
  pub const fn as_number(&self) -> Option<f64> {
    match self {
      Self::Number(value) => Some(*value),
      _ => None,
    }
  }

  /// Text payload, if any.
  #[must_use]
  pub fn as_text(&self) -> Option<&str> {
    match self {
      Self::Text(value) => Some(value),
      _ => None,
    }
  }

  /// Boolean interpretation used by `FILTER`, `APPLY` and `AND`/`OR`.
  #[must_use]
  pub fn truthy(&self) -> bool {
    match self {
      Self::Null => false,
      Self::Number(value) => *value != 0.0,
      Self::Text(value) => !value.is_empty(),
    }
  }
}
