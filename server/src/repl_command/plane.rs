//! Per-org inbound upstream link plane and its replica applier adapter.
//!
//! [`ReplPlane`] keeps one configured upstream per org together with the
//! durable checkpoint of its last link, and [`UpstreamApply`] mirrors the live
//! handshake state into the shared cells [`ROLE` and `INFO`] read.

use core::cell::Cell;
use std::{
  collections::BTreeMap,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, Tso};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_repl::{
  REPL_ID_LEN, ReplPos, ReplicaAction, ReplicaApply, ReplicaState, Result as ReplResult,
  SnapshotBarrier, ValkeyStoreApply, is_repl_id,
};
use anydb_valkey_store::ReadTsGuard;
use hio::sync::{AbortSource, Notify};

use crate::{backend::ValkeyBackend, error::Result, repl_parse::repl_error};

/// Identifier reported before the primary hands out a real one.
pub(crate) const ZERO_REPL_ID: &str = "0000000000000000000000000000000000000000";

/// Message returned when the upstream socket cannot be opened.
pub(crate) const REPLICA_DIAL_ERR: &[u8] = b"replica link could not be established";

/// Message returned for a malformed replication command.
pub(crate) const REPL_PROTOCOL_ERR: &[u8] = b"invalid replication command";
/// Upper bound of one synchronous upstream dial.
pub(crate) const REPLICA_DIAL_WAIT: Duration = Duration::from_secs(5);
/// Upper bound of one full-resync watermark wait.
///
/// A real cluster feed parks until a change arrives, so a quiet database would
/// never report a newer resolved timestamp. The wait is therefore bounded and
/// merely closes the usual CDC latency window; a full resync never blocks.
pub(crate) const RESOLVE_WAIT: Duration = Duration::from_secs(1);

/// One configured upstream link of a single org.
#[derive(Debug)]
pub(crate) struct Upstream {
  /// Upstream host name or numeric address.
  pub(crate) host: String,
  /// Upstream client port.
  pub(crate) port: u16,
  /// Live lifecycle state reported by `ROLE` and `INFO`.
  pub(crate) state: Rc<Cell<ReplicaState>>,
  /// Next byte expected from the primary.
  pub(crate) offset: Rc<Cell<u64>>,
  /// Current replication identifier.
  pub(crate) repl_id: Rc<Cell<[u8; REPL_ID_LEN]>>,
  /// Cancellation handle of the link task.
  pub(crate) abort: Rc<AbortSource>,
}

impl Upstream {
  /// Host the link dials.
  #[inline]
  pub(crate) fn host(&self) -> &str {
    &self.host
  }

  /// Port the link dials.
  #[inline]
  pub(crate) const fn port(&self) -> u16 {
    self.port
  }

  /// Live lifecycle state.
  #[inline]
  pub(crate) fn state(&self) -> ReplicaState {
    self.state.get()
  }

  /// Next byte expected from the primary.
  #[inline]
  pub(crate) fn offset(&self) -> u64 {
    self.offset.get()
  }

  /// Current replication identifier.
  #[inline]
  pub(crate) fn repl_id(&self) -> [u8; REPL_ID_LEN] {
    self.repl_id.get()
  }

  /// Whether the incremental stream is attached.
  #[inline]
  pub(crate) fn is_linked(&self) -> bool {
    matches!(self.state.get(), ReplicaState::Stream)
  }
}

/// Per-org replication plane of one server core.
#[derive(Debug, Default)]
pub(crate) struct ReplPlane {
  upstream_map: BTreeMap<OrgId, Upstream>,
  /// Durable checkpoint of the last link of each org.
  ///
  /// `REPLICAOF NO ONE` stops the running task but keeps this position, so a
  /// later link to the same primary can request a partial resynchronization.
  pub(crate) checkpoint_map: BTreeMap<OrgId, ReplPos>,
}

impl ReplPlane {
  /// Builds an empty plane.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      upstream_map: BTreeMap::new(),
      checkpoint_map: BTreeMap::new(),
    }
  }

  /// Installs one already-started upstream for an org.
  pub(crate) fn set(&mut self, org_id: OrgId, upstream: Upstream) {
    self.upstream_map.insert(org_id, upstream);
  }

  /// Stops the upstream of one org and keeps its durable checkpoint.
  pub(crate) fn clear(&mut self, org_id: OrgId) -> bool {
    let Some(upstream) = self.upstream_map.remove(&org_id) else {
      return false;
    };
    upstream.abort.abort();
    let repl_id = upstream.repl_id.get();
    // The all-zero sentinel of a link that never synced is not resumable.
    if is_repl_id(&repl_id) {
      self
        .checkpoint_map
        .insert(org_id, ReplPos::new(repl_id, upstream.offset.get()));
    }
    true
  }

  /// Durable checkpoint a new link of one org resumes from.
  #[inline]
  pub(crate) fn checkpoint(&self, org_id: OrgId) -> Option<ReplPos> {
    self.checkpoint_map.get(&org_id).copied()
  }

  /// Upstream configured by one org.
  #[inline]
  pub(crate) fn upstream(&self, org_id: OrgId) -> Option<&Upstream> {
    self.upstream_map.get(&org_id)
  }

  /// Whether one org is configured as a replica.
  #[inline]
  pub(crate) fn is_replica(&self, org_id: OrgId) -> bool {
    self.upstream_map.contains_key(&org_id)
  }
}

/// Replica applier that mirrors the live handshake state into shared cells.
pub(crate) struct UpstreamApply<B: KvClient + 'static> {
  /// Applier that lands every replayed action in the real store.
  pub(crate) inner: ValkeyStoreApply<B>,
  /// Handshake state the shared cells mirror.
  pub(crate) state: Rc<Cell<ReplicaState>>,
  /// Next byte expected from the primary.
  pub(crate) offset: Rc<Cell<u64>>,
  /// Current replication identifier.
  pub(crate) repl_id: Rc<Cell<[u8; REPL_ID_LEN]>>,
  /// Dedicated GC wake of the owning core.
  pub(crate) gc_wake: Rc<Notify>,
}

impl<B: KvClient + 'static> ReplicaApply for UpstreamApply<B> {
  async fn apply(&mut self, action: ReplicaAction) -> ReplResult<()> {
    match &action {
      ReplicaAction::FullResync(pos) => {
        self.repl_id.set(pos.repl_id);
        self.offset.set(pos.offset);
        self.state.set(ReplicaState::Snapshot);
      }
      ReplicaAction::Continue(repl_id) => {
        if let Some(repl_id) = repl_id {
          self.repl_id.set(*repl_id);
        }
        self.state.set(ReplicaState::Stream);
      }
      ReplicaAction::Snapshot(_) => self.state.set(ReplicaState::Snapshot),
      ReplicaAction::Write(_) | ReplicaAction::Streaming => {
        self.state.set(ReplicaState::Stream);
      }
      ReplicaAction::Send(_) => {}
    }
    let result = ReplicaApply::apply(&mut self.inner, action).await;
    // A replayed write may enqueue a GC task, so wake the idle drain only
    // after the inner apply completed, including on its error path.
    self.gc_wake.notify_one();
    result
  }

  fn advance(&mut self, offset: u64) {
    self.offset.set(self.offset.get().max(offset));
    ReplicaApply::advance(&mut self.inner, offset);
  }
}

/// Active replication snapshot lease combining a PD [`SnapshotBarrier`], a
/// local [`ReadTsGuard`], and periodic TTL renewal.
pub(crate) struct ReplBarrierLease {
  barrier: SnapshotBarrier,
  _read_guard: Option<ReadTsGuard>,
  snapshot_ts: u64,
  ttl_s: i64,
  renew_interval: Duration,
  last_renew: Instant,
}

impl ReplBarrierLease {
  /// Pins both the local active-read floor and the distributed PD barrier at `snapshot_ts`.
  pub(crate) async fn pin<B: KvClient + 'static, P: GcPd + Clone + 'static>(
    backend: &ValkeyBackend<B, P>,
    client_id: u64,
    node_id: u64,
    snapshot_ts: u64,
    ttl_s: i64,
  ) -> Result<Self> {
    let clamped_ttl_s = ttl_s.max(1);
    let mut barrier = SnapshotBarrier::new(
      backend.keyspace(),
      client_id,
      node_id,
      Tso::new(snapshot_ts),
    )
    .map_err(repl_error)?;
    let read_guard = backend.pin_active_read(snapshot_ts);
    barrier
      .pin_pd_with_ttl(backend.gc_pd(), clamped_ttl_s)
      .await
      .map_err(repl_error)?;
    let renew_ms = (u64::try_from(clamped_ttl_s)
      .unwrap_or(1)
      .saturating_mul(1_000)
      / 5)
      .max(50);
    Ok(Self {
      barrier,
      _read_guard: read_guard,
      snapshot_ts,
      ttl_s: clamped_ttl_s,
      renew_interval: Duration::from_millis(renew_ms),
      last_renew: Instant::now(),
    })
  }

  /// Snapshot TSO protected by this lease.
  #[inline]
  pub(crate) const fn snapshot_ts(&self) -> u64 {
    self.snapshot_ts
  }

  /// Renews the PD barrier when a third of its TTL has elapsed; fails closed on error.
  pub(crate) async fn maybe_renew<P: GcPd>(&mut self, pd: &P) -> Result<()> {
    if self.last_renew.elapsed() < self.renew_interval {
      return Ok(());
    }
    self
      .barrier
      .renew_pd_with_ttl(pd, self.ttl_s)
      .await
      .map_err(repl_error)?;
    self.last_renew = Instant::now();
    Ok(())
  }

  /// Removes the PD barrier and releases the local active-read guard.
  pub(crate) async fn release<P: GcPd>(mut self, pd: &P) -> Result<()> {
    let released = self.barrier.release_pd(pd).await.map_err(repl_error);
    drop(self._read_guard);
    released.map(|_| ())
  }
}
