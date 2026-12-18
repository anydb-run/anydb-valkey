//! Bounded streaming of a consistent MVCC snapshot into RDB chunks.

use anydb_base::Tso;
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  rdb::{
    model::{SnapshotCursor, SnapshotEntry},
    write::{RdbVersion, RdbWriter},
  },
};

/// Default upper bound of one streamed RDB chunk.
pub const DEFAULT_RDB_CHUNK_BYTES: usize = 64 * 1024;

/// Configuration of one streamed snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RdbCfg {
  /// Dialect written on the wire.
  pub version: RdbVersion,
  /// Soft upper bound of one chunk, excluding the record that crosses it.
  pub chunk_bytes: usize,
  /// Key count reported by `RESIZEDB`.
  pub db_size: u64,
  /// Expiring key count reported by `RESIZEDB`.
  pub expires_size: u64,
}

impl RdbCfg {
  /// Builds a configuration, replacing a zero chunk bound with the default.
  #[inline]
  #[must_use]
  pub const fn new(version: RdbVersion, chunk_bytes: usize) -> Self {
    Self {
      version,
      chunk_bytes: if chunk_bytes == 0 {
        DEFAULT_RDB_CHUNK_BYTES
      } else {
        chunk_bytes
      },
      db_size: 0,
      expires_size: 0,
    }
  }

  /// Attaches the `RESIZEDB` hint of the snapshot.
  #[inline]
  #[must_use]
  pub const fn with_hint(mut self, db_size: u64, expires_size: u64) -> Self {
    self.db_size = db_size;
    self.expires_size = expires_size;
    self
  }
}

impl Default for RdbCfg {
  #[inline]
  fn default() -> Self {
    Self::new(RdbVersion::V11, DEFAULT_RDB_CHUNK_BYTES)
  }
}

/// Streams one snapshot as bounded RDB chunks.
///
/// The writer only holds the current chunk; the cursor owns the MVCC snapshot,
/// so memory stays bounded by `chunk_bytes` plus one record. When a replica
/// disconnects, [`Self::cancel`] discards the pending chunk and stops polling
/// the cursor; dropping the streamer has the same effect.
#[derive(Debug)]
pub struct RdbStreamer<C: SnapshotCursor> {
  writer: RdbWriter,
  cursor: C,
  cfg: RdbCfg,
  current_db: Option<u64>,
  done: bool,
  abort: AbortToken,
}

impl<C: SnapshotCursor> RdbStreamer<C> {
  /// Wraps `cursor` into a streaming encoder.
  #[must_use]
  pub fn new(cursor: C, cfg: RdbCfg, abort: AbortToken) -> Self {
    let mut writer = RdbWriter::new(cfg.version);
    writer.aux(b"valkey-ver", cfg.version.valkey_ver());
    writer.aux(b"redis-bits", b"64");
    Self {
      writer,
      cursor,
      cfg,
      current_db: None,
      done: false,
      abort,
    }
  }

  /// Snapshot watermark pinned by the caller.
  #[inline]
  #[must_use]
  pub fn snapshot_ts(&self) -> Tso {
    self.cursor.snapshot_ts()
  }

  /// Whether the EOF trailer has already been produced.
  #[inline]
  #[must_use]
  pub const fn is_done(&self) -> bool {
    self.done
  }

  /// Returns the next bounded chunk, or `None` once the trailer was emitted.
  ///
  /// # Errors
  ///
  /// Rejects a cancelled stream and forwards a cursor read failure.
  pub fn next_chunk(&mut self) -> Result<Option<Vec<u8>>> {
    if self.done {
      return Ok(None);
    }
    self.abort.check().map_err(|_| Error::Canceled)?;
    while self.writer.len() < self.cfg.chunk_bytes {
      match self.cursor.next_entry()? {
        Some(entry) => self.write_entry(&entry)?,
        None => {
          self.writer.finish();
          self.done = true;
          break;
        }
      }
    }
    if self.writer.is_empty() {
      return Ok(None);
    }
    Ok(Some(self.writer.take_chunk()))
  }

  /// Stops the transfer after a replica disconnect.
  ///
  /// The pending chunk is discarded and the cursor is not polled again, so a
  /// cancelled stream never leaves a partially written record behind.
  pub fn cancel(&mut self) {
    let _ = self.writer.take_chunk();
    self.done = true;
  }

  /// Writes one entry, selecting its database on first use or change.
  fn write_entry(&mut self, entry: &SnapshotEntry) -> Result<()> {
    if self.current_db != Some(entry.db_id) {
      self.writer.select_db(entry.db_id);
      self
        .writer
        .resize_db(self.cfg.db_size, self.cfg.expires_size);
      self.current_db = Some(entry.db_id);
    }
    self.writer.entry(entry)
  }
}
