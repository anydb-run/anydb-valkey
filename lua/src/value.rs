//! Host-facing Lua values and tables.
//!
//! Scripts never see this model directly: [`crate::rt::Value`] keeps identity
//! through `Rc`, while [`LuaValue`] is an owned snapshot handed to and from
//! the engine. Both carry raw bytes, so every string is binary safe.

use core::hash::{Hash, Hasher};

use ihash::{HashMap, HashMapExt};

use crate::reply::ScriptReply;

/// One host-visible table key.
///
/// Numeric keys stay numeric instead of being flattened to text, which keeps
/// `KEYS`/`ARGV` arrays addressable through `ipairs`.
#[derive(Debug, Clone)]
pub enum LuaKey {
  /// Boolean key.
  Bool(bool),
  /// Numeric key.
  Number(f64),
  /// Binary string key.
  Str(Box<[u8]>),
}

impl LuaKey {
  /// Builds a numeric key with `-0.0` normalized to `0.0`.
  #[inline]
  #[must_use]
  pub fn number(raw: f64) -> Self {
    Self::Number(if raw == 0.0 { 0.0 } else { raw })
  }

  /// Builds a binary string key.
  #[inline]
  #[must_use]
  pub fn text(raw: &[u8]) -> Self {
    Self::Str(Box::from(raw))
  }
}

impl PartialEq for LuaKey {
  fn eq(&self, other: &Self) -> bool {
    match (self, other) {
      (Self::Bool(a), Self::Bool(b)) => a == b,
      (Self::Number(a), Self::Number(b)) => a.to_bits() == b.to_bits(),
      (Self::Str(a), Self::Str(b)) => a == b,
      _ => false,
    }
  }
}

impl Eq for LuaKey {}

impl Hash for LuaKey {
  fn hash<H: Hasher>(&self, state: &mut H) {
    match self {
      Self::Bool(item) => {
        0u8.hash(state);
        item.hash(state);
      }
      Self::Number(item) => {
        1u8.hash(state);
        item.to_bits().hash(state);
      }
      Self::Str(item) => {
        2u8.hash(state);
        item.hash(state);
      }
    }
  }
}

/// One Lua 5.1 value held by the stack or a table.
#[derive(Debug, Clone, PartialEq, Default)]
pub enum LuaValue {
  /// Lua `nil`.
  #[default]
  Nil,
  /// JSON/RESP null sentinel (`cjson.null`).
  Null,
  /// Lua boolean.
  Bool(bool),
  /// Lua number (the only numeric type in 5.1).
  Number(f64),
  /// Binary Lua string.
  Str(Box<[u8]>),
  /// Lua table.
  Table(Box<LuaTable>),
}

impl LuaValue {
  /// Builds a string value from raw bytes.
  #[inline]
  #[must_use]
  pub fn bytes(raw: &[u8]) -> Self {
    Self::Str(Box::from(raw))
  }

  /// Builds a string value from UTF-8 text.
  #[inline]
  #[must_use]
  pub fn text(raw: &str) -> Self {
    Self::Str(Box::from(raw.as_bytes()))
  }

  /// Lua truthiness: only `nil` and `false` are falsy.
  #[inline]
  #[must_use]
  pub const fn truthy(&self) -> bool {
    match self {
      Self::Nil | Self::Bool(false) => false,
      Self::Null | Self::Bool(true) | Self::Number(_) | Self::Str(_) | Self::Table(_) => true,
    }
  }

  /// Lua type name used in diagnostics.
  #[inline]
  #[must_use]
  pub const fn type_name(&self) -> &'static str {
    match self {
      Self::Nil => "nil",
      Self::Null => "userdata",
      Self::Bool(_) => "boolean",
      Self::Number(_) => "number",
      Self::Str(_) => "string",
      Self::Table(_) => "table",
    }
  }

  /// Numeric projection used by arithmetic instructions.
  #[inline]
  #[must_use]
  pub const fn as_number(&self) -> Option<f64> {
    match self {
      Self::Number(raw) => Some(*raw),
      Self::Nil | Self::Null | Self::Bool(_) | Self::Str(_) | Self::Table(_) => None,
    }
  }

  /// Borrows the raw bytes of a string value.
  #[inline]
  #[must_use]
  pub fn as_bytes(&self) -> Option<&[u8]> {
    match self {
      Self::Str(raw) => Some(raw),
      Self::Nil | Self::Null | Self::Bool(_) | Self::Number(_) | Self::Table(_) => None,
    }
  }

  /// Projects a script value onto its RESP reply.
  #[must_use]
  pub fn reply(&self, version: anydb_valkey_proto::RespVersion) -> ScriptReply {
    self.to_reply(version)
  }
}

/// Lua table backed by the project hash map.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LuaTable {
  entry: HashMap<LuaKey, LuaValue>,
}

impl LuaTable {
  /// Builds an empty table.
  #[inline]
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry: HashMap::new(),
    }
  }

  /// Builds a sequential array from item values, skipping `nil` gaps cleanly.
  #[must_use]
  pub fn from_array(item_li: impl IntoIterator<Item = LuaValue>) -> Self {
    let mut table = Self::new();
    for (idx, item) in item_li.into_iter().enumerate() {
      if !matches!(item, LuaValue::Nil) {
        table.set_key(LuaKey::number((idx + 1) as f64), item);
      }
    }
    table
  }

  /// Reads one string field.
  #[inline]
  #[must_use]
  pub fn get(&self, key: &str) -> Option<&LuaValue> {
    self.entry.get(&LuaKey::text(key.as_bytes()))
  }

  /// Reads one typed field.
  #[inline]
  #[must_use]
  pub fn get_key(&self, key: &LuaKey) -> Option<&LuaValue> {
    self.entry.get(key)
  }

  /// Writes one string field.
  #[inline]
  pub fn set(&mut self, key: &str, value: LuaValue) {
    self.entry.insert(LuaKey::text(key.as_bytes()), value);
  }

  /// Writes one typed field.
  #[inline]
  pub fn set_key(&mut self, key: LuaKey, value: LuaValue) {
    self.entry.insert(key, value);
  }

  /// Number of fields.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.entry.len()
  }

  /// Whether the table has no field.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.entry.is_empty()
  }

  /// Sequentially reachable array border.
  #[must_use]
  pub fn array_len(&self) -> usize {
    let mut len = 0usize;
    while self.entry.contains_key(&LuaKey::number((len + 1) as f64)) {
      len += 1;
    }
    len
  }

  /// Iterates field pairs in map order.
  #[inline]
  pub fn entry_li(&self) -> impl Iterator<Item = (&LuaKey, &LuaValue)> {
    self.entry.iter()
  }
}
