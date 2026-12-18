//! Valkey String commands over inline metadata and 64 KiB chunk rows.
//!
//! A value up to the configured inline bound lives inside
//! `ValkeyMeta::ext_header`, so `GET` costs one metadata `Get`. Canonical
//! integers take the `STRING_ENC_INT64` fast path and stay 8 bytes wide in the
//! metadata row. Larger values are written as ordered `SubTag::Data` chunk
//! rows; `APPEND` and `SETRANGE` rewrite only the chunks they touch. Every
//! mutation reads and writes in one optimistic transaction so a concurrent
//! writer forces a conflict.

mod mutate;
mod read;

use crate::{Error, Result, ValkeyMeta, ValkeyType};

/// Expiry form accepted by `SET`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Expire {
  /// Relative seconds.
  Ex(u64),
  /// Relative milliseconds.
  Px(u64),
  /// Absolute Unix seconds.
  ExAt(u64),
  /// Absolute Unix milliseconds.
  PxAt(u64),
}

impl Expire {
  /// Converts this form into an absolute Unix-millisecond deadline.
  ///
  /// Relative zero TTLs are rejected like `SET ... EX 0` / `PX 0` in Valkey.
  /// Absolute zero deadlines remain valid and expire the key immediately.
  pub fn deadline(self, now_ms: u64) -> Result<u64> {
    let deadline = match self {
      Self::Ex(0) | Self::Px(0) => return Err(Error::BadOption),
      Self::Ex(sec) => sec
        .checked_mul(1000)
        .and_then(|delta| now_ms.checked_add(delta)),
      Self::Px(ms) => now_ms.checked_add(ms),
      Self::ExAt(sec) => sec.checked_mul(1000),
      Self::PxAt(ms) => Some(ms),
    };
    deadline.ok_or(Error::Overflow)
  }
}

/// Expiry form accepted by `GETEX`.
///
/// Every expiry form carries a signed value so a non-positive argument is
/// rejected as a protocol error instead of silently deleting the key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum GetExOpt {
  /// Leave the current TTL untouched.
  #[default]
  Keep,
  /// Remove the TTL.
  Persist,
  /// Relative seconds.
  Ex(i64),
  /// Relative milliseconds.
  Px(i64),
  /// Absolute Unix seconds.
  ExAt(i64),
  /// Absolute Unix milliseconds.
  PxAt(i64),
}

impl GetExOpt {
  /// Absolute deadline of this option, or `None` when the TTL stays untouched.
  fn deadline(self, now_ms: u64) -> Result<Option<u64>> {
    let deadline = match self {
      Self::Keep => return Ok(None),
      Self::Persist => return Ok(Some(0)),
      Self::Ex(raw) => now_ms.checked_add(positive_delta(raw, 1_000)?),
      Self::Px(raw) => now_ms.checked_add(positive_delta(raw, 1)?),
      Self::ExAt(raw) => Some(positive_delta(raw, 1_000)?),
      Self::PxAt(raw) => Some(positive_delta(raw, 1)?),
    };
    deadline.ok_or(Error::Overflow).map(Some)
  }
}

/// Converts one strictly positive TTL argument into milliseconds.
fn positive_delta(raw: i64, unit_ms: u64) -> Result<u64> {
  if raw <= 0 {
    return Err(Error::BadOption);
  }
  u64::try_from(raw)
    .map_err(|_| Error::Overflow)?
    .checked_mul(unit_ms)
    .ok_or(Error::Overflow)
}

/// Options of one `SET`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetCfg {
  /// Expiry attached to the new value.
  pub expire: Option<Expire>,
  /// Only apply when the key does not exist.
  pub nx: bool,
  /// Only apply when the key already exists.
  pub xx: bool,
  /// Keep the existing TTL.
  pub keep_ttl: bool,
  /// Return the previous value.
  pub get: bool,
}

/// Result of one `SET`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetOutcome {
  /// Whether the write was applied.
  pub applied: bool,
  /// Previous value when `GET` was requested.
  pub old: Option<Vec<u8>>,
}

/// Byte length of one string metadata row.
pub(crate) fn string_len_of(meta: &ValkeyMeta) -> Result<usize> {
  if meta.kind != ValkeyType::String {
    return Err(Error::WrongType);
  }
  usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)
}
