//! Named query parameters referenced by `$name` inside KNN clauses.

use std::collections::BTreeMap;

/// One bound query parameter payload.
#[derive(Debug, Clone, PartialEq)]
pub enum ParamValue {
  /// Little-endian `f32` vector payload.
  Blob(Vec<u8>),
  /// Comma or whitespace separated decimal vector.
  Text(Box<str>),
}

impl ParamValue {
  /// Borrows the raw blob, if any.
  #[must_use]
  pub fn as_blob(&self) -> Option<&[u8]> {
    match self {
      Self::Blob(raw) => Some(raw),
      Self::Text(_) => None,
    }
  }

  /// Borrows the decimal text, if any.
  #[must_use]
  pub fn as_text(&self) -> Option<&str> {
    match self {
      Self::Text(raw) => Some(raw),
      Self::Blob(_) => None,
    }
  }
}

/// Ordered parameter bag passed to `FT.SEARCH` and `FT.AGGREGATE`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ParamBag {
  value_map: BTreeMap<Box<str>, ParamValue>,
}

impl ParamBag {
  /// Starts an empty parameter bag.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Binds a little-endian vector blob.
  pub fn insert_blob(&mut self, name: &str, raw: Vec<u8>) {
    self
      .value_map
      .insert(Box::from(name), ParamValue::Blob(raw));
  }

  /// Binds a decimal vector text.
  pub fn insert_text(&mut self, name: &str, raw: &str) {
    self
      .value_map
      .insert(Box::from(name), ParamValue::Text(Box::from(raw)));
  }

  /// Binds one already typed parameter.
  pub fn insert_param(&mut self, name: &str, value: ParamValue) {
    self.value_map.insert(Box::from(name), value);
  }

  /// Iterates bound parameters in lexical order.
  pub fn iter(&self) -> impl Iterator<Item = (&str, &ParamValue)> + '_ {
    self
      .value_map
      .iter()
      .map(|(name, value)| (name.as_ref(), value))
  }

  /// One bound parameter.
  #[must_use]
  pub fn get(&self, name: &str) -> Option<&ParamValue> {
    self.value_map.get(name)
  }

  /// Whether no parameter is bound.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.value_map.is_empty()
  }
}
