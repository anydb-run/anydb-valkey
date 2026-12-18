//! Snapshot construction and the low-level row reads built on it.
//!
//! A multi-row read captures one snapshot timestamp and reads every metadata
//! and chunk row at that timestamp, so a value is never assembled from two
//! snapshots. Point reads use `RcCheckTs` and may reuse the latest timestamp
//! this engine observed; a commit that raced the cached snapshot turns into one
//! fresh-timestamp retry, never into a leader read.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_kv::{GetReq, KvClient, KvError, ReadMode};

use crate::{
  Error, Result,
  multi_txn::{TxnLeaseGuard, multi_txn_start_ts},
  store::{ValkeyStore, View},
};

/// Fresh-timestamp retries of one `RcCheckTs` point read.
///
/// One retry is enough for the read-committed contract: the first attempt uses
/// the cached snapshot and the retry observes every commit that raced it. A
/// further conflict is a genuine hot-key race that the command dispatcher
/// replays against the whole command, not this single row read.
const POINT_VIEW_CONFLICT_RETRY: u32 = 1;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Captures one standalone snapshot for a consistent multi-row read.
  pub async fn snapshot_view(&self) -> Result<View<'static, B>> {
    if let Some(ts) = multi_txn_start_ts::<B>() {
      self.last_ts.set(ts);
      return Ok(View::Snapshot {
        ts,
        mode: ReadMode::Leader,
      });
    }
    let ts = self.backend.tso().await?;
    self.last_ts.set(ts);
    Ok(View::Snapshot {
      ts,
      mode: ReadMode::Leader,
    })
  }

  /// Captures one point-read snapshot checked against newer commits.
  ///
  /// The read reuses the latest timestamp this engine already observed, so a
  /// steady read stream spends no TSO round trip. `RcCheckTs` is what makes the
  /// reuse safe: a key locked by another transaction or a key whose latest
  /// commit is newer than the snapshot is reported as a conflict, and
  /// [`Self::view_get_raw`] retries that read once at a fresh timestamp. The
  /// mode is never downgraded to a leader read, because that would silently
  /// return a value newer than the snapshot. Before the first timestamp has
  /// been observed, the engine allocates one.
  pub async fn point_view(&self) -> Result<View<'static, B>> {
    if let Some(ts) = multi_txn_start_ts::<B>() {
      self.last_ts.set(ts);
      return Ok(View::Snapshot {
        ts,
        mode: ReadMode::Leader,
      });
    }
    let ts = match self.last_ts.get() {
      0 => {
        let ts = self.backend.tso().await?;
        self.last_ts.set(ts);
        ts
      }
      ts => ts,
    };
    Ok(View::Snapshot {
      ts,
      mode: ReadMode::RcCheckTs,
    })
  }

  /// Reads one batch of logical user rows through `view`.
  pub async fn view_get_li(
    &self,
    view: &View<'_, B>,
    key_li: Vec<Vec<u8>>,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    for key in &key_li {
      self
        .keyspace
        .guard_user_key(self.org_id, self.phys_db.get(), key)?;
    }
    self.view_get_raw(view, key_li).await
  }

  /// Reads one batch of already validated rows through `view`.
  pub(crate) async fn view_get_raw(
    &self,
    view: &View<'_, B>,
    key_li: Vec<Vec<u8>>,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    match view {
      View::Snapshot { ts, mode } => {
        if let Some(guard) = TxnLeaseGuard::<B>::take()
          && let Some(txn) = guard.txn()
        {
          return Ok(txn.batch_get(&key_li).await?);
        }
        // A checked point read may race a commit that landed after its cached
        // snapshot. Keep one copy of the keys for that retry; every other mode
        // moves the list into its only request.
        let mut retry_li = (*mode == ReadMode::RcCheckTs).then(|| key_li.clone());
        let mut batch = key_li;
        let mut read_ts = *ts;
        let mut attempt = 0_u32;
        loop {
          let result = self
            .backend
            .get(GetReq {
              key_li: batch,
              ts: read_ts,
              mode: *mode,
              budget: TimeoutBudget::empty(),
              now: Instant::now(),
              request_source: None,
            })
            .await;
          match result {
            Ok(value_li) => return Ok(value_li),
            Err(KvError::Conflict)
              if *mode == ReadMode::RcCheckTs && attempt < POINT_VIEW_CONFLICT_RETRY =>
            {
              let Some(next) = retry_li.take() else {
                return Err(Error::Kv(KvError::Conflict));
              };
              attempt = attempt.saturating_add(1);
              read_ts = self.backend.tso().await?;
              self.last_ts.set(read_ts);
              batch = next;
            }
            Err(err) => return Err(Error::Kv(err)),
          }
        }
      }
      View::Txn(txn) => {
        let value_li = txn.batch_get(&key_li).await?;
        self.record_txn_read(txn.start_ts(), &key_li, &value_li);
        Ok(value_li)
      }
    }
  }
}
