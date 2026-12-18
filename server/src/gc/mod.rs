//! Per-keyspace GC safe-point coordination, `SYS_GC_LEASE` lifecycle and
//! unified GC drain execution for Valkey.

mod lock;
mod pd;
mod queue;

use core::time::Duration;
use std::{io::Error as IoError, time::Instant};

use anydb_base::{DatabaseId, LeaseOwnerId, OrgId, TimeoutBudget, Tso, tso_physical_ms};
use anydb_catalog::{Catalog, GcLease, SYS_GC_LEASE_TABLE};
use anydb_cdc::SAFE_POINT_TTL_S;
use anydb_kv::{
  GcAdvanceReq, GcBound, GcCoordinator, GcLeaseStamp, GcLockCfg, GcLockProof, GcPd, GcResolveReq,
  KvClient,
};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue};
use anydb_valkey_repl::SnapshotBarrier;
use anydb_valkey_store::{
  DbMapEntry, GC_QUEUE_DRAIN_BYTE_MAX, GcDenyReason, GcDrainReport, GcPermitCtx, PhysDb,
  ReadTsGuard,
};
use getrandom::fill as fill_random;
use hio::r#trait::RemoteWake;
use lock::{ValkeyGcLeaseGuard, ValkeyGcLockStore};
pub use pd::ProductionGcPd;

use crate::{
  error::{Error, Result},
  server::ValkeyServer,
};

/// Default TTL of the Valkey `SYS_GC_LEASE` coordination row in milliseconds.
pub const VALKEY_GC_LEASE_TTL_MS: u64 = 30_000;
/// Default RPC budget for one GC advance/resolve round.
const GC_RPC_BUDGET: Duration = Duration::from_secs(10);

/// Summary of one Valkey GC coordination and drain tick.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ValkeyGcReport {
  /// Whether this server held the keyspace `SYS_GC_LEASE` during this pass.
  pub lease_held: bool,
  /// Active `SYS_GC_LEASE` epoch observed by this pass.
  pub lease_epoch: u64,
  /// Latest PD safe-point bound after coordination.
  pub safe_point: GcBound,
  /// Verified lock-resolution proof produced or reused by this pass.
  pub lock_proof: Option<GcLockProof>,
  /// Number of queued versions physically reclaimed.
  pub task_cnt: usize,
  /// Number of unfinalised crash-recovery commit stamps repaired.
  pub repaired_cnt: usize,
  /// Number of queued tasks deferred because permission was not granted.
  pub deferred_cnt: usize,
  /// Distinct reasons tasks were deferred.
  pub deny_reason_li: Vec<GcDenyReason>,
  /// Number of poison queue rows moved into the quarantine namespace.
  pub quarantined_cnt: usize,
  /// Number of scope or coordination errors encountered.
  pub failed_cnt: usize,
  /// Earliest pending GC readiness across every drained scope.
  pub next_ready_in: Option<Duration>,
}

/// Per-server `SYS_GC_LEASE` ownership and lock-resolution state.
#[derive(Debug)]
pub(crate) struct ValkeyGcState {
  owner_id: LeaseOwnerId,
  lease_epoch: u64,
  lease: Option<GcLease>,
  ttl_ms: u64,
  pub(crate) barrier_ttl_s: i64,
  last_lock_proof: Option<GcLockProof>,
  read_barrier_ts: Option<u64>,
  gc_cursor: Option<Vec<u8>>,
  gc_pending_ready: Option<Duration>,
  gc_quarantine_cnt: u64,
  gc_quarantine_pruned_cnt: u64,
  gc_quarantine_corrupt_cnt: u64,
  gc_quarantine_cursor: Option<Vec<u8>>,
  pubsub_org_cursor: Option<Vec<u8>>,
  drain_byte_max: usize,
}

/// Active read protection combining a local [`ReadTsGuard`] and a PD [`SnapshotBarrier`].
pub struct ValkeyReadBarrier {
  barrier: SnapshotBarrier,
  _read_guard: Option<ReadTsGuard>,
}

impl Default for ValkeyGcState {
  fn default() -> Self {
    let mut raw = [0xA5_u8; 16];
    if fill_random(&mut raw).is_err() {
      raw.fill(0xA5);
    }
    Self {
      owner_id: LeaseOwnerId::new(raw),
      lease_epoch: 0,
      lease: None,
      ttl_ms: VALKEY_GC_LEASE_TTL_MS,
      barrier_ttl_s: SAFE_POINT_TTL_S,
      last_lock_proof: None,
      read_barrier_ts: None,
      gc_cursor: None,
      gc_pending_ready: None,
      gc_quarantine_cnt: 0,
      gc_quarantine_pruned_cnt: 0,
      gc_quarantine_corrupt_cnt: 0,
      gc_quarantine_cursor: None,
      pubsub_org_cursor: None,
      drain_byte_max: GC_QUEUE_DRAIN_BYTE_MAX,
    }
  }
}

impl ValkeyGcState {
  /// Clears the queue cursor and its pending wake deadline.
  fn reset_queue_progress(&mut self) {
    self.gc_cursor = None;
    self.gc_pending_ready = None;
  }

  /// Clears every lease-owned GC cursor and its pending wake deadline.
  fn reset_gc_progress(&mut self) {
    self.reset_queue_progress();
    self.gc_quarantine_cursor = None;
    self.pubsub_org_cursor = None;
  }
}

fn gc_budget() -> TimeoutBudget {
  TimeoutBudget::new(Some(Instant::now() + GC_RPC_BUDGET), None, None)
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Overrides the `SYS_GC_LEASE` TTL in milliseconds (used by failover/expiry tests).
  #[must_use]
  pub fn with_gc_lease_ttl_ms(self, ttl_ms: u64) -> Self {
    self.gc_state.borrow_mut().ttl_ms = ttl_ms.max(1);
    self
  }

  /// Overrides the PD GC barrier TTL in seconds for this server.
  #[must_use]
  pub fn with_gc_barrier_ttl_s(self, ttl_s: i64) -> Self {
    self.gc_state.borrow_mut().barrier_ttl_s = ttl_s.max(1);
    self
  }

  /// Pins both a local active-read floor and a distributed PD GC barrier at `read_ts`.
  pub async fn pin_read_barrier(&self, reader_id: u64, read_ts: u64) -> Result<ValkeyReadBarrier> {
    let barrier_ttl_s = self.gc_state.borrow().barrier_ttl_s;
    let mut barrier = SnapshotBarrier::new(
      self.backend.keyspace(),
      reader_id,
      self.node_id(),
      Tso::new(read_ts),
    )
    .map_err(|err| Error::Io(IoError::other(err)))?;
    let read_guard = self.backend.pin_active_read(read_ts);
    barrier
      .pin_pd_with_ttl(self.backend.gc_pd(), barrier_ttl_s)
      .await
      .map_err(|err| Error::Io(IoError::other(err)))?;
    Ok(ValkeyReadBarrier {
      barrier,
      _read_guard: read_guard,
    })
  }

  /// Releases a previously pinned [`ValkeyReadBarrier`].
  pub async fn release_read_barrier(&self, mut barrier: ValkeyReadBarrier) -> Result<()> {
    let res = barrier
      .barrier
      .release_pd(self.backend.gc_pd())
      .await
      .map_err(|err| Error::Io(IoError::other(err)))
      .map(|_| ());
    drop(barrier._read_guard);
    res
  }

  /// Synchronises this core's local active-read floor with PD via a keyspace barrier.
  pub async fn sync_local_read_barrier(&self) -> Result<()> {
    let ks = self.backend.keyspace().codec().id().get();
    let barrier_id = format!(
      "anydb_ks{ks}_valkey_read_node_{}_core_{}",
      self.node_id(),
      self.core_id()
    );
    let local_floor = self.backend.active_read_floor();
    let (prev_ts, ttl_s) = {
      let state = self.gc_state.borrow();
      (state.read_barrier_ts, state.barrier_ttl_s)
    };
    match local_floor {
      Some(ts) if ts != 0 => {
        self
          .backend
          .gc_pd()
          .set_gc_barrier(ks, &barrier_id, ts, ttl_s)
          .await?;
        self.gc_state.borrow_mut().read_barrier_ts = Some(ts);
      }
      _ => {
        if prev_ts.is_some() {
          self
            .backend
            .gc_pd()
            .delete_gc_barrier(ks, &barrier_id)
            .await?;
          self.gc_state.borrow_mut().read_barrier_ts = None;
        }
      }
    }
    Ok(())
  }

  /// Current `SYS_GC_LEASE` owner identifier of this server instance.
  #[must_use]
  pub fn gc_owner_id(&self) -> LeaseOwnerId {
    self.gc_state.borrow().owner_id
  }

  /// Current `SYS_GC_LEASE` epoch cached by this server instance.
  #[must_use]
  pub fn gc_lease_epoch(&self) -> u64 {
    self.gc_state.borrow().lease_epoch
  }

  /// Acquires or renews the per-keyspace `SYS_GC_LEASE` row in `control`.
  pub async fn ensure_gc_lease(&self) -> Result<Option<GcLease>> {
    let catalog = Catalog::new(self.control.clone())?;
    let ks = self.backend.keyspace().codec().id().get();
    let (owner_id, prev_epoch, cached_lease, ttl_ms) = {
      let state = self.gc_state.borrow();
      (state.owner_id, state.lease_epoch, state.lease, state.ttl_ms)
    };
    let budget = gc_budget();
    if let Some(held) = cached_lease {
      match catalog
        .renew_gc_lease(ks, owner_id, held.lease_epoch, ttl_ms, budget)
        .await
      {
        Ok(Some(renewed)) => {
          let mut state = self.gc_state.borrow_mut();
          state.lease_epoch = renewed.lease_epoch;
          state.lease = Some(renewed);
          return Ok(Some(renewed));
        }
        Ok(None) => {
          let mut state = self.gc_state.borrow_mut();
          state.lease = None;
          state.reset_gc_progress();
        }
        Err(err) => {
          let mut state = self.gc_state.borrow_mut();
          state.lease = None;
          state.reset_gc_progress();
          return Err(err.into());
        }
      }
    }
    match catalog
      .acquire_gc_lease(ks, owner_id, prev_epoch, ttl_ms, budget)
      .await
    {
      Ok(Some(acquired)) => {
        let mut state = self.gc_state.borrow_mut();
        state.lease_epoch = acquired.lease_epoch;
        state.lease = Some(acquired);
        state.reset_gc_progress();
        Ok(Some(acquired))
      }
      Ok(None) => {
        let mut state = self.gc_state.borrow_mut();
        state.lease = None;
        state.reset_gc_progress();
        Ok(None)
      }
      Err(err) => {
        let mut state = self.gc_state.borrow_mut();
        state.lease = None;
        state.reset_gc_progress();
        Err(err.into())
      }
    }
  }

  /// Releases this server's `SYS_GC_LEASE` row on clean shutdown.
  pub async fn release_gc_lease(&self) -> Result<bool> {
    let (owner_id, cached_lease) = {
      let mut state = self.gc_state.borrow_mut();
      let lease = state.lease.take();
      state.reset_gc_progress();
      (state.owner_id, lease)
    };
    let Some(lease) = cached_lease else {
      return Ok(false);
    };
    let catalog = Catalog::new(self.control.clone())?;
    let ks = self.backend.keyspace().codec().id().get();
    Ok(
      catalog
        .release_gc_lease(ks, owner_id, lease.lease_epoch, gc_budget())
        .await?,
    )
  }

  /// Computes the minimum active read timestamp across local backend guards
  /// and live remote `NodeLease` records.
  async fn cluster_read_floor(
    &self,
    catalog: &Catalog<B>,
    budget: TimeoutBudget,
  ) -> Result<(Option<u64>, Option<u64>)> {
    let local_floor = self.backend.active_read_floor();
    let ts = self.control.tso().await?;
    let now_ms = tso_physical_ms(ts);
    let node_li = catalog.list_node_lease_li(budget).await?;
    let mut remote_floor: Option<u64> = None;
    for lease in node_li {
      if lease.is_live(now_ms) && lease.oldest_active_start_ts != 0 {
        remote_floor = Some(remote_floor.map_or(lease.oldest_active_start_ts, |cur| {
          cur.min(lease.oldest_active_start_ts)
        }));
      }
    }
    Ok((local_floor, remote_floor))
  }

  /// Advances PD `txn_safe_point`, resolves locks into a durable [`GcLockProof`]
  /// under `SYS_GC_LEASE`, and advances physical `gc_safe_point`.
  async fn advance_gc_with_lease(
    &self,
    lease: GcLease,
    local_floor: Option<u64>,
    remote_floor: Option<u64>,
    budget: TimeoutBudget,
  ) -> Result<(GcBound, Option<GcLockProof>)> {
    let ks = self.backend.keyspace().codec().id().get();
    let pd = self.backend.gc_pd();
    let now_ts = self.backend.client().tso().await?;
    let mut candidate = now_ts;
    if let Some(ts) = local_floor {
      candidate = candidate.min(ts);
    }
    if let Some(ts) = remote_floor {
      candidate = candidate.min(ts);
    }
    if candidate == 0 {
      let pre_state = pd.get_gc_state(ks).await?;
      return Ok((GcBound::from_state(&pre_state), None));
    }

    let barrier_ttl_s = self.gc_state.borrow().barrier_ttl_s;
    let coordinator = GcCoordinator::new(self.backend.keyspace().codec(), SYS_GC_LEASE_TABLE);
    let guard = ValkeyGcLeaseGuard::new(&self.control);
    let store = ValkeyGcLockStore::new(&self.control, budget);
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: lease.owner_id.get(),
      lease_epoch: lease.lease_epoch,
    };
    let report = coordinator
      .advance_and_resolve_locks(
        pd,
        self.backend.client(),
        candidate,
        barrier_ttl_s,
        GcResolveReq {
          actual_txn_safe_point: 0,
          stamp,
          guard: &guard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget,
          abort: None,
        },
      )
      .await?;

    let Some(proof) = report.proof else {
      let state = pd.get_gc_state(ks).await?;
      return Ok((GcBound::from_state(&state), None));
    };

    let mid_state = pd.get_gc_state(ks).await?;
    let bound = if proof.txn_safe_point > mid_state.gc_safe_point {
      coordinator
        .advance_gc_safe_point(
          pd,
          GcAdvanceReq {
            target: proof.txn_safe_point,
            stamp,
            guard: &guard,
            store: &store,
            proof: &proof,
            budget,
            abort: None,
          },
        )
        .await?
    } else {
      GcBound::from_state(&mid_state)
    };
    self.gc_state.borrow_mut().last_lock_proof = Some(proof.clone());
    Ok((bound, Some(proof)))
  }

  /// Drains one bounded batch of queued GC versions of `(org_id, db_id)`
  /// under `SYS_GC_LEASE`, safe-point coordination, and unified permission check.
  pub async fn drain_store_gc(&self, org_id: OrgId, db_id: DatabaseId, batch: usize) -> bool {
    if self.backend.ensure_db(org_id, db_id, false).await.is_err() {
      return false;
    }
    let Ok(Some(lease)) = self.ensure_gc_lease().await else {
      return false;
    };
    let Ok(catalog) = Catalog::new(self.control.clone()) else {
      return false;
    };
    let budget = gc_budget();
    let Ok((local_floor, remote_floor)) = self.cluster_read_floor(&catalog, budget).await else {
      return false;
    };
    let Ok((_, proof)) = self
      .advance_gc_with_lease(lease, local_floor, remote_floor, budget)
      .await
    else {
      let mut state = self.gc_state.borrow_mut();
      state.lease = None;
      state.reset_gc_progress();
      return false;
    };
    let Ok(store) = self.backend.open(org_id, db_id) else {
      return false;
    };
    let permit_ctx = GcPermitCtx {
      pd: Some(self.backend.gc_pd()),
      remote_read_floor: remote_floor,
      lock_proof: proof.as_ref(),
      require_proof: true,
    };
    store.drain_gc_with_pd(batch, &permit_ctx).await.is_ok()
  }

  /// Coordinates keyspace safe-point advancement under `SYS_GC_LEASE` and
  /// drains every queued scope in `SYS_VALKEY_GC`, returning a detailed report.
  pub async fn drain_all_gc_report(&self, batch: usize) -> ValkeyGcReport {
    let mut report = ValkeyGcReport::default();
    match self.ensure_gc_lease().await {
      Ok(Some(lease)) => {
        report.lease_held = true;
        report.lease_epoch = lease.lease_epoch;
        let budget = gc_budget();
        match Catalog::new(self.control.clone()) {
          Ok(catalog) => {
            let floor_res = self.cluster_read_floor(&catalog, budget).await;
            match floor_res {
              Ok((local_floor, remote_floor)) => {
                match self
                  .advance_gc_with_lease(lease, local_floor, remote_floor, budget)
                  .await
                {
                  Ok((bound, proof)) => {
                    report.safe_point = bound;
                    report.lock_proof = proof.clone();
                    let permit_ctx = GcPermitCtx {
                      pd: Some(self.backend.gc_pd()),
                      remote_read_floor: remote_floor,
                      lock_proof: proof.as_ref(),
                      require_proof: true,
                    };
                    self
                      .drain_scopes_with_ctx(batch, &permit_ctx, &mut report)
                      .await;
                  }
                  Err(_) => {
                    let mut state = self.gc_state.borrow_mut();
                    state.lease = None;
                    state.reset_gc_progress();
                    report.failed_cnt = report.failed_cnt.saturating_add(1);
                  }
                }
              }
              Err(_) => {
                report.failed_cnt = report.failed_cnt.saturating_add(1);
              }
            }
          }
          Err(_) => {
            report.failed_cnt = report.failed_cnt.saturating_add(1);
          }
        }
      }
      Ok(None) => {
        report.lease_held = false;
      }
      Err(_) => {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
      }
    }
    if self.consume_cancel_signal().await.is_err() {
      report.failed_cnt = report.failed_cnt.saturating_add(1);
    }
    report
  }

  /// Drains the cursor-paged global queue and bounded orphan or blocked scopes.
  ///
  /// The global queue owns the global task and byte budgets. Orphan recovery
  /// and blocked scopes only run after the queue round finished without
  /// truncation, so a large backlog can never bypass the budget through a
  /// second per-scope drain.
  async fn drain_scopes_with_ctx(
    &self,
    batch: usize,
    permit_ctx: &GcPermitCtx<'_, P>,
    report: &mut ValkeyGcReport,
  ) {
    let (flushed, flush_failed) = self.backend.flush_deferred_expire_cached().await;
    if flushed {
      queue::note_ready(&mut report.next_ready_in, Some(Duration::ZERO));
    }
    if flush_failed {
      report.failed_cnt = report.failed_cnt.saturating_add(1);
      queue::note_ready(&mut report.next_ready_in, Some(queue::GC_QUEUE_RETRY_WAIT));
    }
    let queue = self.drain_global_gc_queue(batch, permit_ctx, report).await;
    let failed_before_prune = report.failed_cnt;
    self
      .prune_gc_quarantine_page(queue::GC_QUARANTINE_PRUNE_ROW_MAX, report)
      .await;
    if report.failed_cnt > failed_before_prune {
      queue::note_ready(&mut report.next_ready_in, Some(queue::GC_QUEUE_RETRY_WAIT));
    }
    let _ = &queue.org_li;
    if !queue.truncated {
      let mut orphan_scope_li: Vec<(OrgId, PhysDb)> = Vec::new();
      match self.backend.gc_orphan_scope_li().await {
        Ok(found_li) => {
          for scope in found_li {
            if !orphan_scope_li.contains(&scope) {
              orphan_scope_li.push(scope);
            }
          }
        }
        Err(_) => {
          report.failed_cnt = report.failed_cnt.saturating_add(1);
        }
      }
      let mut scope_li: Vec<(OrgId, PhysDb)> = orphan_scope_li.clone();
      for scope in self.backend.blocked_scope_li() {
        if !scope_li.contains(&scope) {
          scope_li.push(scope);
        }
      }
      let mut remaining = batch.saturating_sub(report.task_cnt);
      let mut need_continue = false;
      for (org_id, phys) in scope_li {
        let Ok(store) = self.backend.physical_store(org_id, phys) else {
          report.failed_cnt = report.failed_cnt.saturating_add(1);
          continue;
        };
        if orphan_scope_li.contains(&(org_id, phys)) {
          let Ok(queue) = ValkeyQueue::new(
            self.backend.client().clone(),
            self.backend.keyspace().clone(),
            org_id,
            phys.database(),
            QueueCfg::default(),
          ) else {
            report.failed_cnt = report.failed_cnt.saturating_add(1);
            continue;
          };
          let queue = queue.with_db_map(DbMapEntry { phys, db_epoch: 0 });
          match queue.recover_orphan_list_version().await {
            Ok(cleaned) => {
              if cleaned > 0 && remaining == 0 {
                need_continue = true;
              }
            }
            Err(_) => {
              report.failed_cnt = report.failed_cnt.saturating_add(1);
            }
          }
        }
        if remaining == 0 {
          continue;
        }
        match store
          .drain_scope_gc_task_with_pd(remaining, permit_ctx)
          .await
        {
          Ok(sub) => {
            remaining = remaining.saturating_sub(sub.task_cnt);
            merge_drain_report(report, &sub);
          }
          Err(_) => {
            report.failed_cnt = report.failed_cnt.saturating_add(1);
          }
        }
      }
      if need_continue {
        report.next_ready_in = Some(Duration::ZERO);
      }
    }
    let mut pubsub_org_li: Vec<OrgId> = Vec::new();
    if let Ok(probe_store) = self
      .backend
      .physical_store(OrgId::new(1), PhysDb::identity(0))
    {
      let saved_cursor = self.gc_state.borrow().pubsub_org_cursor.clone();
      match probe_store
        .scan_pubsub_org_page(saved_cursor.as_deref(), 64)
        .await
      {
        Ok((found_li, next_cursor)) => {
          pubsub_org_li = found_li;
          if next_cursor.is_some() {
            queue::note_ready(&mut report.next_ready_in, Some(Duration::ZERO));
          }
          self.gc_state.borrow_mut().pubsub_org_cursor = next_cursor;
        }
        Err(_) => {
          report.failed_cnt = report.failed_cnt.saturating_add(1);
        }
      }
    }
    for org_id in pubsub_org_li {
      let Ok(pubsub_store) = self.backend.physical_store(org_id, PhysDb::identity(0)) else {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
        continue;
      };
      if pubsub_store.drain_pubsub_gc(batch).await.is_err() {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
      }
    }
  }
}

/// Merges one store drain report into the aggregated server report.
fn merge_drain_report(target: &mut ValkeyGcReport, sub: &GcDrainReport) {
  target.task_cnt = target.task_cnt.saturating_add(sub.task_cnt);
  target.repaired_cnt = target.repaired_cnt.saturating_add(sub.repaired_cnt);
  target.deferred_cnt = target.deferred_cnt.saturating_add(sub.deferred_cnt);
  if let Some(wait) = sub.next_ready_in {
    target.next_ready_in = Some(
      target
        .next_ready_in
        .map_or(wait, |current| current.min(wait)),
    );
  }
  for reason in &sub.deny_reason_li {
    if !target.deny_reason_li.contains(reason) {
      target.deny_reason_li.push(*reason);
    }
  }
}
