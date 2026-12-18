//! Container-level commands: existence, deletion, rename and opaque `SCAN`.
//!
//! Deletion only removes the metadata row in the request path; the discarded
//! version interval is queued for the bounded GC drain. The expiry family lives
//! in [`crate::container_expire`]. `SCAN` walks the metadata interval in
//! physical `(hash8, key)` order and continues from the last examined row, so
//! concurrent inserts and region splits never repeat or skip a key.

mod command;
mod rename;
mod restore;
mod scan;
mod sort;

use crate::{HashField, ValkeyType, ZItem, key::KEY_HASH_LEN};

/// A SORT lookup key with an optional hash field.
pub type SortLookup = (Vec<u8>, Option<Vec<u8>>);

/// Restore expiry and replacement options shared by `ValkeyStore::restore_with_hook`
/// and `ValkeyQueue::restore_list_with_hook`.
#[derive(Debug, Clone, Copy, Default)]
pub struct RestoreCfg {
  /// Relative or absolute TTL in milliseconds (`0` for persistent).
  pub ttl_ms: i64,
  /// Interpret `ttl_ms` as an absolute millisecond timestamp.
  pub absttl: bool,
  /// Overwrite an existing live key when true (`REPLACE`).
  pub replace: bool,
}

/// Decoded non-list payload restored atomically by `ValkeyStore::restore_with_hook`.
#[derive(Debug, Clone)]
pub enum RestoreSpec {
  /// Plain string payload.
  String(Vec<u8>),
  /// Hash field entries including optional per-field deadlines.
  Hash(Vec<HashField>),
  /// Unique set members.
  Set(Vec<Vec<u8>>),
  /// Sorted-set member/score pairs.
  ZSet(Vec<ZItem>),
  /// Canonical dense `HYLL` wire payload.
  Hll(Vec<u8>),
  /// Raw JSONB document bytes.
  Json(Vec<u8>),
}

/// Rows requested from one `SCAN` page.
const SCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `SCAN` page, regardless of the requested `COUNT`.
const SCAN_MAX_COUNT: usize = 4_096;
/// Meta rows one `SCAN` call may examine per requested result.
///
/// A selective `MATCH` filter can reject many rows, so the work of one call is
/// bounded independently from the page size. The returned cursor resumes after
/// the last examined row, letting callers paginate instead of scanning the
/// whole database in a single call.
const SCAN_WORK_FACTOR: usize = 10;

/// Opaque `SCAN` cursor built from the last examined physical row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ScanCursor {
  /// A fresh scan whose position is carried by one examined meta row.
  #[default]
  Start,
  /// A fresh scan that returns whole hash buckets.
  BucketStart,
  /// Resume after one examined meta row.
  AfterKey {
    /// Hash prefix of the last examined meta row.
    hash8: [u8; KEY_HASH_LEN],
    /// User key bytes of the last examined meta row.
    key: Vec<u8>,
  },
  /// Resume at the first bucket whose hash is greater than `hash8`.
  AfterBucket {
    /// Hash prefix of the last fully drained bucket.
    hash8: [u8; KEY_HASH_LEN],
  },
}

impl ScanCursor {
  /// Cursor that starts a fresh row-positioned scan.
  #[inline]
  #[must_use]
  pub const fn start() -> Self {
    Self::Start
  }

  /// Cursor that starts a fresh bucket-aligned scan.
  #[inline]
  #[must_use]
  pub const fn bucket_start() -> Self {
    Self::BucketStart
  }

  /// Whether this cursor marks a finished scan.
  #[inline]
  #[must_use]
  pub fn is_start(&self) -> bool {
    matches!(self, Self::Start)
  }
}

/// Options of one `SCAN` page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanCfg {
  /// Optional glob matched against user keys.
  pub pattern: Option<Vec<u8>>,
  /// Maximum number of matched keys returned.
  pub count: usize,
  /// Optional container type filter applied inside the scan snapshot.
  pub type_filter: Option<ValkeyType>,
}

impl ScanCfg {
  /// Page size actually requested, never zero and never unbounded.
  #[inline]
  #[must_use]
  pub fn page_size(&self) -> usize {
    if self.count == 0 {
      SCAN_DEFAULT_COUNT
    } else {
      self.count.min(SCAN_MAX_COUNT)
    }
  }
}

/// Condition guarding one `EXPIRE` write.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ExpireCond {
  /// Always apply.
  #[default]
  Always,
  /// Only apply when the key has no TTL.
  Nx,
  /// Only apply when the key already has a TTL.
  Xx,
  /// Only apply when the new deadline is later than the current one.
  Gt,
  /// Only apply when the new deadline is earlier than the current one.
  Lt,
  /// Only apply when the key has a TTL and the new deadline is earlier.
  XxLt,
}

impl ExpireCond {
  /// Whether the condition accepts `deadline` against the current deadline.
  ///
  /// A zero current deadline means the container is persistent, i.e. its TTL
  /// is infinite: `GT` then rejects and `LT` accepts.
  #[inline]
  #[must_use]
  pub const fn accepts(self, current: u64, deadline: u64) -> bool {
    match self {
      Self::Always => true,
      Self::Nx => current == 0,
      Self::Xx => current != 0,
      Self::Gt => current != 0 && deadline > current,
      Self::Lt => current == 0 || deadline < current,
      Self::XxLt => current != 0 && deadline < current,
    }
  }
}

/// One `SCAN` page and its continuation cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ScanPage {
  /// Cursor to pass to the next call; [`ScanCursor::start`] means finished.
  pub cursor: ScanCursor,
  /// Matched keys of this page.
  pub key_li: Vec<Vec<u8>>,
}
