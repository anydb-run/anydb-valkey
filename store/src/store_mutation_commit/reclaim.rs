//! Rollback and lazy-GC reclaim helpers for unpublished stream versions.

use anydb_kv::{KvClient, TiKvTxn};

use crate::{Error, Result, ValkeyStore};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Queues one unpublished container version for lazy GC.
  pub(crate) async fn reclaim_unpublished_version(&self, version: u64) -> Result<()> {
    self
      .reclaim_relocated(self.phys_db.get(), version, None)
      .await
  }

  /// Rolls back one streaming transaction, queues its unpublished version for
  /// GC and keeps the original error with any cleanup failure attached.
  ///
  /// Only returned failures call this. A streaming future cancelled by its
  /// caller drops `txn` instead, and `TiKvTxn::Drop` rolls back every key
  /// recorded by the pipelined flushes. Those flushed rows are uncommitted
  /// locks, so rollback removes every unpublished row under `version` without
  /// a GC task. Cancellation during the final commit deliberately leaves the
  /// version alone because the commit may already have landed.
  pub(crate) async fn abort_unpublished_version(
    &self,
    txn: &mut TiKvTxn<B>,
    version: u64,
    original: Error,
  ) -> Error {
    self
      .abort_unpublished_version_inner(txn, Some(version), original)
      .await
  }

  /// Rolls back one streaming transaction and queues its unpublished version
  /// for GC only when the version may already own flushed rows.
  pub(crate) async fn abort_unpublished_version_if_written(
    &self,
    txn: &mut TiKvTxn<B>,
    version: u64,
    written: bool,
    original: Error,
  ) -> Error {
    self
      .abort_unpublished_version_inner(txn, written.then_some(version), original)
      .await
  }

  /// Rolls back one streaming transaction and optionally queues its version.
  async fn abort_unpublished_version_inner(
    &self,
    txn: &mut TiKvTxn<B>,
    version: Option<u64>,
    original: Error,
  ) -> Error {
    let rollback = txn.rollback_in_place().await.map_err(Error::from);
    let reclaim = match version {
      Some(version) => self.reclaim_unpublished_version(version).await,
      None => Ok(()),
    };
    let cleanup = match (rollback, reclaim) {
      (Ok(()), Ok(())) => return original,
      (Err(rollback), Ok(())) => rollback,
      (Ok(()), Err(reclaim)) => reclaim,
      (Err(rollback), Err(reclaim)) => Error::Cleanup {
        original: Box::new(rollback),
        cleanup: Box::new(reclaim),
      },
    };
    Error::Cleanup {
      original: Box::new(original),
      cleanup: Box::new(cleanup),
    }
  }
}
