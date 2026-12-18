//! Hard-bounded circular replication backlog.

use crate::error::{Error, Result};

/// Default replication backlog size, matching the Valkey 9 default.
pub const DEFAULT_BACKLOG_BYTES: usize = 1024 * 1024;

/// Circular ring of the most recent replication stream bytes.
///
/// The buffer never grows past `max_bytes`. Eviction advances
/// [`Self::earliest_offset`], which is the smallest offset a partial resync may
/// request; a request below it must fall back to a full resync.
#[derive(Debug, Clone)]
pub struct ReplBacklog {
  buf: Vec<u8>,
  head: usize,
  len: usize,
  end_offset: u64,
  max_bytes: usize,
}

impl ReplBacklog {
  /// Builds an empty backlog with a hard byte bound.
  ///
  /// # Errors
  ///
  /// Rejects a zero bound: a primary without backlog can only serve full
  /// resyncs and must say so explicitly.
  pub fn new(max_bytes: usize) -> Result<Self> {
    if max_bytes == 0 {
      return Err(Error::Backlog);
    }
    Ok(Self {
      buf: Vec::new(),
      head: 0,
      len: 0,
      end_offset: 0,
      max_bytes,
    })
  }

  /// Hard byte bound.
  #[inline]
  #[must_use]
  pub const fn max_bytes(&self) -> usize {
    self.max_bytes
  }

  /// Retained byte count.
  #[inline]
  #[must_use]
  pub const fn len(&self) -> usize {
    self.len
  }

  /// Whether the backlog holds no byte.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.len == 0
  }

  /// Offset of the next byte appended to the stream.
  #[inline]
  #[must_use]
  pub const fn end_offset(&self) -> u64 {
    self.end_offset
  }

  /// Offset of the oldest retained byte.
  ///
  /// A partial resync may start here or later; anything earlier has been
  /// evicted and requires a full resync.
  #[inline]
  #[must_use]
  pub const fn earliest_offset(&self) -> u64 {
    self.end_offset - self.len as u64
  }

  /// Appends one chunk and evicts whatever exceeds the byte bound.
  ///
  /// # Errors
  ///
  /// Rejects an offset overflow.
  pub fn push(&mut self, data: &[u8]) -> Result<()> {
    let end = self
      .end_offset
      .checked_add(u64::try_from(data.len()).map_err(|_| Error::OffsetOverflow)?)
      .ok_or(Error::OffsetOverflow)?;
    if data.len() >= self.max_bytes {
      self.buf.clear();
      self
        .buf
        .extend_from_slice(&data[data.len() - self.max_bytes..]);
      self.head = 0;
      self.len = self.max_bytes;
      self.end_offset = end;
      return Ok(());
    }
    if self.buf.len() < self.max_bytes {
      self.buf.resize(self.max_bytes, 0);
    }
    let excess = self
      .len
      .saturating_add(data.len())
      .saturating_sub(self.max_bytes);
    if excess > 0 {
      self.head = (self.head + excess) % self.max_bytes;
      self.len -= excess;
    }
    let tail = (self.head + self.len) % self.max_bytes;
    self.write_at(tail, data);
    self.len += data.len();
    self.end_offset = end;
    Ok(())
  }

  /// Copies every retained byte starting at `offset`.
  ///
  /// Returns `None` when `offset` lies outside the retained window, including
  /// an offset ahead of the stream.
  #[must_use]
  pub fn slice_from(&self, offset: u64) -> Option<Vec<u8>> {
    let earliest = self.earliest_offset();
    if offset < earliest || offset > self.end_offset {
      return None;
    }
    let skip = usize::try_from(offset - earliest).ok()?;
    let cnt = self.len - skip;
    if cnt == 0 {
      return Some(Vec::new());
    }
    let start = (self.head + skip) % self.max_bytes;
    let first = (self.max_bytes - start).min(cnt);
    let mut out = Vec::with_capacity(cnt);
    out.extend_from_slice(&self.buf[start..start + first]);
    if first < cnt {
      out.extend_from_slice(&self.buf[..cnt - first]);
    }
    Some(out)
  }

  /// Drops every retained byte without moving the stream offset.
  pub fn clear(&mut self) {
    self.head = 0;
    self.len = 0;
  }

  /// Drops every retained byte and restarts the stream at `end_offset`.
  ///
  /// A primary restored from a persisted checkpoint has no retained history,
  /// so its earliest partial-resync offset equals the restored offset.
  pub fn seek(&mut self, end_offset: u64) {
    self.head = 0;
    self.len = 0;
    self.end_offset = end_offset;
  }

  /// Copies `data` into the ring starting at `at`, wrapping at the bound.
  fn write_at(&mut self, at: usize, data: &[u8]) {
    let first = (self.max_bytes - at).min(data.len());
    self.buf[at..at + first].copy_from_slice(&data[..first]);
    if first < data.len() {
      self.buf[..data.len() - first].copy_from_slice(&data[first..]);
    }
  }
}
