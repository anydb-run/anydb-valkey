//! Ordered CDC consumption shared by the daemon and its HA suites.
//!
//! A feed body stays a static generic behind [`CdcRowFeed`], so the consumer
//! never erases it behind a trait object. Every batch is applied to every
//! worker-core handle of the node, which keeps the plaintext and TLS listeners
//! of one core on the exact same pub/sub, Lua and blocked-consumer state.

use core::future::Future;

use anydb_base::{OrgId, Result as BaseResult, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::{GcPd, KvClient};
use anydb_net::Shutdown;
use anydb_valkey_store::PhysDb;
use hio::{Either, select, r#trait::RemoteWake};

use crate::cdc_handle::ValkeyCdcHandle;

/// Precise data-plane ranges a Valkey core subscribes to.
///
/// The pub/sub registry, the script cache and the function registry are the
/// only system row families the core needs; every user data row is excluded
/// until a blocked consumer asks for its metadata interval.
pub type CdcRange = (&'static [u8], &'static [u8]);

/// Precise data-plane ranges a Valkey core subscribes to.
pub const DATA_CDC_RANGE_LI: [CdcRange; 3] = [
  (
    anydb_valkey_store::SYS_VALKEY_PUBSUB,
    anydb_valkey_store::SYS_VALKEY_PUBSUB_END,
  ),
  (
    anydb_valkey_store::SYS_VALKEY_SCRIPT,
    anydb_valkey_store::SYS_VALKEY_SCRIPT_END,
  ),
  (
    anydb_valkey_store::SYS_VALKEY_FUNC,
    anydb_valkey_store::SYS_VALKEY_FUNC_END,
  ),
];

/// Physical database scope of one blocked consumer.
///
/// The scope preserves the org generation and physical namespace of the
/// database so blocked-consumer CDC subscriptions never alias across rotations
/// or org generations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PhysScope {
  phys_db: PhysDb,
}

impl PhysScope {
  /// Wraps one resolved physical database.
  #[inline]
  #[must_use]
  pub const fn new(phys_db: PhysDb) -> Self {
    Self { phys_db }
  }

  /// Resolves the wrapped physical database.
  #[inline]
  #[must_use]
  pub const fn phys_db(self) -> PhysDb {
    self.phys_db
  }
}

/// Metadata interval of one physical scope that holds a blocked consumer.
#[must_use]
pub fn meta_cdc_range(org_id: OrgId, scope: PhysScope) -> (Vec<u8>, Vec<u8>) {
  let phys_db = scope.phys_db();
  (
    anydb_valkey_store::meta_db_prefix(org_id, phys_db),
    anydb_valkey_store::meta_db_end(org_id, phys_db),
  )
}

/// One committed change projected onto the fields a Valkey core consumes.
#[derive(Debug, Clone)]
pub struct CdcRow {
  /// Physical or logical key of the committed row.
  pub key: Vec<u8>,
  /// New value, or `None` for a delete.
  pub value: Option<Vec<u8>>,
  /// Commit timestamp of the row.
  pub commit_ts: Tso,
}

/// One ordered batch projected onto the fields a Valkey core consumes.
#[derive(Debug, Clone)]
pub struct CdcBatch {
  /// Watermark below which no later row can arrive.
  pub resolved_ts: Tso,
  /// Ordered committed rows.
  pub row_li: Vec<CdcRow>,
}

/// Static feed contract of one already-opened CDC stream.
pub trait CdcRowFeed {
  /// Returns the next ordered batch, or `None` when nothing is ready.
  fn next_row_batch(&mut self) -> impl Future<Output = BaseResult<Option<CdcBatch>>>;

  /// Cancels the feed and releases its background resources.
  fn abort(&mut self);
}

/// Why one feed drain returned to its reconnection loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcDrainOutcome {
  /// The worker is shutting down, so the task stops instead of reconnecting.
  Stop,
  /// The feed broke; `progressed` reports whether this connection advanced.
  Reconnect { progressed: bool },
}

/// Applies one ordered batch to every handle of one worker core.
///
/// # Errors
///
/// Returns the first cross-core wake failure instead of dropping it.
pub fn apply_cdc_batch<B: KvClient + 'static, P: GcPd + Clone + 'static, W: RemoteWake>(
  handle_li: &[ValkeyCdcHandle<B, P, W>],
  batch: &CdcBatch,
) -> BaseResult<usize> {
  let mut applied = 0_usize;
  for row in &batch.row_li {
    let change = CdcChange {
      op: if row.value.is_some() {
        ChangeOp::Put
      } else {
        ChangeOp::Delete
      },
      key: row.key.clone(),
      value: row.value.clone(),
      old_value: None,
      start_ts: Tso::ZERO,
      commit_ts: row.commit_ts,
      origin: CdcOrigin::Local,
    };
    for handle in handle_li {
      applied = applied.saturating_add(handle.apply_cdc_change(&change)?);
    }
  }
  Ok(applied)
}

/// Drains one feed into `handle_li` until `stop` fires or the feed fails.
///
/// `resume_ts` belongs to this stream alone: only this feed advances it, so a
/// reconnect of one range can never move another range's cursor. The returned
/// outcome tells the caller whether to stop or reopen, and whether this
/// connection delivered any batch so the reconnect backoff can reset.
///
/// # Errors
///
/// Returns the first cross-core wake failure raised while applying a batch.
pub async fn consume_cdc_row_feed<
  F: CdcRowFeed,
  B: KvClient + 'static,
  P: GcPd + Clone + 'static,
  W: RemoteWake,
>(
  feed: &mut F,
  handle_li: &[ValkeyCdcHandle<B, P, W>],
  stop: &Shutdown,
  resume_ts: &mut Tso,
) -> BaseResult<CdcDrainOutcome> {
  let mut progressed = false;
  loop {
    match select(stop.wait(), feed.next_row_batch()).await {
      Either::Left(()) => {
        feed.abort();
        return Ok(CdcDrainOutcome::Stop);
      }
      Either::Right(Ok(Some(batch))) => {
        let before_ts = resume_ts.get();
        if let Err(err) = apply_cdc_batch(handle_li, &batch) {
          feed.abort();
          return Err(err);
        }
        if batch.resolved_ts.get() > resume_ts.get() {
          *resume_ts = batch.resolved_ts;
          progressed = true;
        }
        if !batch.row_li.is_empty() {
          progressed = true;
        }
        // A real feed parks inside `next_row_batch`, so the loop never spins.
        // A deterministic or in-memory feed may instead return an empty ready
        // batch without waiting; yield here so such a feed can never starve
        // every other task on the core.
        if batch.row_li.is_empty() && batch.resolved_ts.get() <= before_ts {
          hio::yield_now().await;
        }
      }
      Either::Right(Ok(None)) => {
        // The feed ended (a closed range or a drained source). Returning to
        // the reconnect loop is the only non-spinning continuation, and the
        // caller reopens from the advanced resume watermark.
        feed.abort();
        return Ok(CdcDrainOutcome::Reconnect { progressed });
      }
      Either::Right(Err(_)) => {
        feed.abort();
        return Ok(CdcDrainOutcome::Reconnect { progressed });
      }
    }
  }
}
