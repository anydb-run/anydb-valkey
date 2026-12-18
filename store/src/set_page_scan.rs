//! Byte-bounded range reads shared by set page scans.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_kv::{KvClient, ScanReq};

use crate::{Result, ValkeyStore, key::KeyValue, store::View};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Scans one logical user range bounded by a key plus value byte budget.
  ///
  /// Zero `byte_max` disables the byte cap. A heterogeneous page stops before
  /// the next row would exceed the budget, so the estimate never depends on
  /// the average size of earlier rows.
  pub(crate) async fn view_scan_byte(
    &self,
    view: &View<'_, B>,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    byte_max: usize,
  ) -> Result<Vec<KeyValue>> {
    self
      .keyspace
      .guard_user_range(self.org_id, self.phys_db.get(), begin, end)?;
    match view {
      View::Snapshot { ts, mode } => Ok(
        self
          .backend
          .scan_byte(
            ScanReq {
              begin: begin.to_vec(),
              end: end.to_vec(),
              limit,
              ts: *ts,
              mode: *mode,
              busy_threshold_ms: 0,
              not_fill_cache: false,
              request_source: "valkey".into(),
              budget: TimeoutBudget::empty(),
              now: Instant::now(),
            },
            byte_max,
          )
          .await?,
      ),
      View::Txn(txn) => Ok(txn.scan_byte(begin, end, limit, byte_max).await?),
    }
  }
}
