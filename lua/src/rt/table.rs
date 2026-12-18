//! One Lua table with O(1) length and O(N) full iteration.

use core::cell::RefCell;
use std::rc::Rc;

use ihash::{HashMap, HashMapExt};

use super::{Key, TableRef, Value};
use crate::{Error, Result};

/// Key and value of one iteration step.
pub type NextEntry = (Key, Value);

/// One Lua table.
///
/// `order` records insertion positions and `pos` maps a live key back to its
/// slot, so `next` advances in O(1) amortized time instead of rebuilding and
/// sorting the key set on every step. `array_len` tracks the sequential border
/// so `#t` stays O(1).
#[derive(Debug, Default)]
pub struct Table {
  entry: HashMap<Key, Value>,
  order: Vec<Option<Key>>,
  pos: HashMap<Key, usize>,
  array_len: u32,
  meta: Option<TableRef>,
  readonly: bool,
}

impl Table {
  /// Builds a shared empty table.
  #[must_use]
  pub fn new_shared() -> TableRef {
    Rc::new(RefCell::new(Self::new()))
  }

  /// Builds an empty table.
  #[must_use]
  pub fn new() -> Self {
    Self {
      entry: HashMap::new(),
      order: Vec::new(),
      pos: HashMap::new(),
      array_len: 0,
      meta: None,
      readonly: false,
    }
  }

  /// Whether script writes must be rejected for this table.
  #[inline]
  #[must_use]
  pub const fn is_readonly(&self) -> bool {
    self.readonly
  }

  /// Freezes this table against every script write path.
  #[inline]
  pub fn set_readonly(&mut self) {
    self.readonly = true;
  }

  /// Reads one raw field.
  #[must_use]
  pub fn raw_get(&self, key: &Key) -> Value {
    self.entry.get(key).cloned().unwrap_or_default()
  }

  /// Writes one raw field; a `nil` value removes the key.
  pub fn raw_set(&mut self, key: Key, value: Value) {
    if matches!(value, Value::Nil) {
      let removed = self.entry.remove(&key).is_some();
      if removed {
        if let Some(slot) = self.pos.remove(&key)
          && let Some(entry) = self.order.get_mut(slot)
        {
          *entry = None;
        }
        self.on_remove(&key);
      }
      return;
    }
    let was_new = self.entry.insert(key.clone(), value).is_none();
    if was_new {
      let slot = self.order.len();
      self.order.push(Some(key.clone()));
      self.pos.insert(key.clone(), slot);
      self.on_insert(&key);
    }
  }

  /// Iterates live entries in unspecified order.
  pub fn entry_li(&self) -> impl Iterator<Item = (&Key, &Value)> {
    self.entry.iter()
  }

  /// Border length of the array part, tracked in O(1).
  #[must_use]
  pub fn length(&self) -> u32 {
    self.array_len
  }

  /// Number of live fields.
  #[must_use]
  pub fn field_cnt(&self) -> usize {
    self.entry.len()
  }

  /// Returns the key after `key`, or the first key when `key` is `None`.
  pub fn next_after(&self, key: Option<&Key>) -> Result<Option<NextEntry>> {
    let start = match key {
      None => 0,
      Some(key) => match self.pos.get(key) {
        Some(slot) => slot + 1,
        None => return Err(Error::Runtime("invalid key to 'next'")),
      },
    };
    for slot in self.order.iter().skip(start) {
      let Some(key) = slot else {
        continue;
      };
      if let Some(value) = self.entry.get(key) {
        return Ok(Some((key.clone(), value.clone())));
      }
    }
    Ok(None)
  }

  /// Metatable attached to this table.
  #[must_use]
  pub fn meta(&self) -> Option<TableRef> {
    self.meta.clone()
  }

  /// Replaces the metatable.
  pub fn set_meta(&mut self, meta: Option<TableRef>) {
    self.meta = meta;
  }

  fn on_insert(&mut self, key: &Key) {
    let Key::Number(bits) = key else {
      return;
    };
    let Some(seq) = sequence_index(f64::from_bits(*bits)) else {
      return;
    };
    if seq == self.array_len + 1 {
      let mut len = seq;
      while self.has_sequence(len + 1) {
        len += 1;
      }
      self.array_len = len;
    }
  }

  fn on_remove(&mut self, key: &Key) {
    let Key::Number(bits) = key else {
      return;
    };
    let Some(seq) = sequence_index(f64::from_bits(*bits)) else {
      return;
    };
    if seq == self.array_len {
      let mut len = self.array_len;
      while len > 0 && !self.has_sequence(len) {
        len -= 1;
      }
      self.array_len = len;
    }
  }

  fn has_sequence(&self, seq: u32) -> bool {
    let bits = Key::number_bits(f64::from(seq));
    self.entry.contains_key(&Key::Number(bits))
  }
}

fn sequence_index(raw: f64) -> Option<u32> {
  if raw >= 1.0 && raw <= f64::from(u32::MAX) && raw.fract() == 0.0 {
    Some(raw as u32)
  } else {
    None
  }
}
