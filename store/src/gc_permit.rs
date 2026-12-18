//! Unified GC permission gate shared by synchronous and asynchronous sweeps.
//!
//! Both `FLUSHDB SYNC` / `FLUSHALL SYNC` (`destroy_phys_now`) and background
//! lazy GC (`destroy_version`) pass through [`ValkeyStore::check_destroy_permit`]
//! before `unsafe_destroy_range` may run. A version is only reclaimable once:
//! - its delete commit TSO or post-commit conservative upper bound is persisted;
//! - the post-commit lease window (`gc_ready`) has elapsed;
//! - no local active read or remote node read references `<= drop_ts`;
//! - the real keyspace PD `GcState` (`txn_safe_point`, `gc_safe_point`, and
//!   all active `GcBarrier`s) has strictly passed `drop_ts` (with a verified
//!   `GcLockProof` when required);
//! - every covering region across `[begin, end)` (never only the first region
//!   per store) reports `get_store_safe_ts > drop_ts`.

use core::cell::RefCell;
use std::{collections::BTreeMap, rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  GcBarrier, GcBound, GcLockProof, GcPd, GcSafePointAdvance, GcState, KvClient, KvError, KvResult,
  Route, TxnSafePointAdvance,
};

use crate::{Result, ValkeyStore};

/// Maximum route paging rounds when verifying region coverage of one range.
const MAX_ROUTE_ROUND: usize = 4_096;
/// Maximum regions fetched per route prefix round.
const ROUTE_PAGE_MAX: usize = 64;

/// Shared `Clone` handle over any [`GcPd`] implementation (such as `PdClient`
/// or `MockCluster`).
#[derive(Debug)]
pub struct SharedGcPd<P>(pub Rc<P>);

impl<P> SharedGcPd<P> {
  /// Wraps `pd` in a reference-counted handle.
  #[inline]
  #[must_use]
  pub fn new(pd: P) -> Self {
    Self(Rc::new(pd))
  }

  /// Clones a handle from an existing `Rc<P>`.
  #[inline]
  #[must_use]
  pub fn from_rc(pd: &Rc<P>) -> Self {
    Self(Rc::clone(pd))
  }

  /// Borrows the underlying PD handle.
  #[inline]
  #[must_use]
  pub fn inner(&self) -> &P {
    &self.0
  }
}

impl<P> Clone for SharedGcPd<P> {
  fn clone(&self) -> Self {
    Self(Rc::clone(&self.0))
  }
}

impl<P: GcPd> GcPd for SharedGcPd<P> {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    self.0.get_gc_state(keyspace_id).await
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    self.0.advance_txn_safe_point(keyspace_id, target).await
  }

  async fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<GcSafePointAdvance> {
    self.0.advance_gc_safe_point(keyspace_id, target).await
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    self
      .0
      .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
      .await
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    self.0.delete_gc_barrier(keyspace_id, barrier_id).await
  }
}

/// Sentinel [`GcPd`] type for standalone store calls that have no PD attached.
///
/// Production code always supplies a real [`GcPd`]; this unit type exists only
/// as a type parameter for unattached standalone store unit methods.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnattachedGcPd;

impl GcPd for UnattachedGcPd {
  async fn get_gc_state(&self, _keyspace_id: u32) -> KvResult<GcState> {
    Err(KvError::RegionError("unattached standalone GC PD"))
  }

  async fn advance_txn_safe_point(
    &self,
    _keyspace_id: u32,
    _target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    Err(KvError::RegionError("unattached standalone GC PD"))
  }

  async fn set_gc_barrier(
    &self,
    _keyspace_id: u32,
    _barrier_id: &str,
    _barrier_ts: u64,
    _ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    Err(KvError::RegionError("unattached standalone GC PD"))
  }

  async fn delete_gc_barrier(&self, _keyspace_id: u32, _barrier_id: &str) -> KvResult<()> {
    Err(KvError::RegionError("unattached standalone GC PD"))
  }
}

/// Single-core registry of active snapshot read timestamps.
#[derive(Debug, Default)]
pub struct ActiveReadTracker {
  ts_map: RefCell<BTreeMap<u64, usize>>,
}

impl ActiveReadTracker {
  /// Creates an empty tracker.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers one active read at `ts` and returns an RAII guard that releases it.
  #[must_use]
  pub fn pin(self: &Rc<Self>, ts: u64) -> Option<ReadTsGuard> {
    if ts == 0 {
      return None;
    }
    let mut map = self.ts_map.borrow_mut();
    let count = map.entry(ts).or_insert(0);
    *count = count.saturating_add(1);
    Some(ReadTsGuard {
      tracker: Rc::clone(self),
      ts,
    })
  }

  /// Smallest active read timestamp currently pinned, or `None` when idle.
  #[must_use]
  pub fn floor(&self) -> Option<u64> {
    self.ts_map.borrow().keys().next().copied()
  }
}

/// RAII guard keeping one snapshot timestamp pinned in [`ActiveReadTracker`].
#[derive(Debug)]
pub struct ReadTsGuard {
  tracker: Rc<ActiveReadTracker>,
  ts: u64,
}

impl ReadTsGuard {
  /// Snapshot timestamp protected by this guard.
  #[inline]
  #[must_use]
  pub const fn ts(&self) -> u64 {
    self.ts
  }
}

impl Drop for ReadTsGuard {
  fn drop(&mut self) {
    let mut map = self.tracker.ts_map.borrow_mut();
    if let Some(count) = map.get_mut(&self.ts) {
      *count = count.saturating_sub(1);
      if *count == 0 {
        map.remove(&self.ts);
      }
    }
  }
}

/// Reason physical range destruction was denied and the queued task retained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcDenyReason {
  /// Delete commit timestamp upper bound is not yet durably persisted.
  UnfinalisedCommitBound,
  /// Post-commit grace/lease window has not elapsed yet.
  GraceWindow,
  /// An active local read or snapshot still references `<= drop_ts`.
  LocalReadActive,
  /// An active remote node lease still references `<= drop_ts`.
  RemoteReadActive,
  /// A PD GC barrier still pins `<= drop_ts`.
  BarrierPinned,
  /// Keyspace `txn_safe_point` or `gc_safe_point` has not strictly passed `drop_ts`.
  SafePointLag,
  /// Full-keyspace lock-resolution proof is missing or lags `drop_ts`.
  MissingLockProof,
  /// Covering region route is incomplete or store safe ts lags `drop_ts`.
  StoreSafeTsLag,
  /// PD or storage state could not be confirmed.
  Unconfirmed,
}

/// Decision of the unified GC destroy permission check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcPermit {
  /// Physical range destruction is safe and authorized.
  Allow,
  /// Physical range destruction is denied; retain the task and report reason.
  Deny(GcDenyReason),
}

/// Inputs to [`ValkeyStore::check_destroy_permit`].
#[derive(Debug, Clone, Copy)]
pub struct GcPermitCtx<'a, P: GcPd> {
  /// Real PD GC control plane, or `None` only in unattached standalone tests.
  pub pd: Option<&'a P>,
  /// Minimum active read timestamp observed on remote nodes, if any.
  pub remote_read_floor: Option<u64>,
  /// Verified keyspace lock-resolution completion proof, when available.
  pub lock_proof: Option<&'a GcLockProof>,
  /// Whether `lock_proof` is mandatory before permitting destruction.
  pub require_proof: bool,
}

impl<'a, P: GcPd> GcPermitCtx<'a, P> {
  /// Unattached standalone context without PD or remote proof verification.
  #[must_use]
  pub const fn unattached() -> Self {
    Self {
      pd: None,
      remote_read_floor: None,
      lock_proof: None,
      require_proof: false,
    }
  }
}

/// Coalesces adjacent bucket slices of the same region into one check slice.
fn coalesce_region_route_li(route_li: Vec<Route>) -> Vec<Route> {
  let mut coalesced: Vec<Route> = Vec::with_capacity(route_li.len());
  for route in route_li {
    if let Some(prev) = coalesced.last_mut()
      && prev.region_id == route.region_id
      && prev.store_id == route.store_id
      && prev.end == route.start
    {
      prev.end = route.end;
      continue;
    }
    coalesced.push(route);
  }
  coalesced
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Shares an external [`ActiveReadTracker`] across every store of one core.
  #[must_use]
  pub fn with_active_read(mut self, tracker: Rc<ActiveReadTracker>) -> Self {
    self.active_read = tracker;
    self
  }

  /// Pins an active read timestamp on this store's tracker until the returned
  /// guard drops.
  #[must_use]
  pub fn pin_active_read(&self, ts: u64) -> Option<ReadTsGuard> {
    self.active_read.pin(ts)
  }

  /// Smallest active local read timestamp currently pinned, if any.
  #[must_use]
  pub fn active_read_floor(&self) -> Option<u64> {
    self.active_read.floor()
  }

  /// Unified permission check shared by synchronous (`FLUSHDB SYNC` /
  /// `FLUSHALL SYNC`) and asynchronous (`drain_gc` / `drain_scope_gc`) sweeps.
  ///
  /// The destroy safe point must strictly pass `drop_ts` (`>`), no old local or
  /// remote reference may exist, and every covering region of `[begin, end)`
  /// must confirm readiness.
  pub(crate) async fn check_destroy_permit<P: GcPd>(
    &self,
    begin: &[u8],
    end: &[u8],
    drop_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcPermit> {
    if !self.gc_ready(drop_ts) {
      return Ok(GcPermit::Deny(GcDenyReason::GraceWindow));
    }
    if self
      .active_read_floor()
      .is_some_and(|read_ts| read_ts <= drop_ts)
    {
      return Ok(GcPermit::Deny(GcDenyReason::LocalReadActive));
    }
    if ctx
      .remote_read_floor
      .is_some_and(|read_ts| read_ts <= drop_ts)
    {
      return Ok(GcPermit::Deny(GcDenyReason::RemoteReadActive));
    }
    if let Some(pd) = ctx.pd {
      let keyspace_id = self.keyspace.codec().id().get();
      let state = pd.get_gc_state(keyspace_id).await?;
      if !state.is_keyspace_level_gc {
        return Ok(GcPermit::Deny(GcDenyReason::Unconfirmed));
      }
      let barrier_floor = state.barrier_floor();
      if barrier_floor != 0 && barrier_floor <= drop_ts {
        return Ok(GcPermit::Deny(GcDenyReason::BarrierPinned));
      }
      let bound = GcBound::from_state(&state);
      if bound.txn_safe_point <= drop_ts || bound.gc_safe_point <= drop_ts {
        return Ok(GcPermit::Deny(GcDenyReason::SafePointLag));
      }
      if ctx.require_proof {
        let Some(proof) = ctx.lock_proof else {
          return Ok(GcPermit::Deny(GcDenyReason::MissingLockProof));
        };
        if !proof.is_complete()
          || proof.keyspace_id != keyspace_id
          || proof.txn_safe_point < bound.gc_safe_point
          || proof.txn_safe_point <= drop_ts
        {
          return Ok(GcPermit::Deny(GcDenyReason::MissingLockProof));
        }
      }
    }
    if !self.all_region_safe_past(begin, end, drop_ts).await? {
      return Ok(GcPermit::Deny(GcDenyReason::StoreSafeTsLag));
    }
    Ok(GcPermit::Allow)
  }

  /// Verifies that every covering region across `[begin, end)` (without
  /// skipping after the first region of a store) has `store_safe_ts > drop_ts`.
  async fn all_region_safe_past(&self, begin: &[u8], end: &[u8], drop_ts: u64) -> Result<bool> {
    let packed = self.backend.keyspace().pack_range(begin, end);
    let mut cursor = packed.start;
    let packed_end = packed.end;
    if cursor >= packed_end {
      return Ok(false);
    }
    let mut covered_region_cnt = 0_usize;
    for _ in 0..MAX_ROUTE_ROUND {
      if cursor >= packed_end {
        return Ok(covered_region_cnt > 0);
      }
      self
        .backend
        .warm_prefix(&cursor, &packed_end, ROUTE_PAGE_MAX)
        .await?;
      let route_li = coalesce_region_route_li(self.backend.route_prefix(
        &cursor,
        &packed_end,
        ROUTE_PAGE_MAX,
      ));
      if route_li.is_empty() {
        return Ok(false);
      }
      let prev_cursor = cursor.clone();
      for route in route_li {
        if route.start > cursor {
          return Ok(false);
        }
        if !route.end.is_empty() && route.start >= route.end {
          return Ok(false);
        }
        let ts = self
          .backend
          .get_store_safe_ts(
            route.store_id,
            &route.start,
            &route.end,
            TimeoutBudget::empty(),
            Instant::now(),
          )
          .await?;
        if ts <= drop_ts {
          return Ok(false);
        }
        covered_region_cnt = covered_region_cnt.saturating_add(1);
        if route.end.is_empty() || route.end >= packed_end {
          return Ok(true);
        }
        cursor = route.end;
      }
      if cursor <= prev_cursor {
        return Ok(false);
      }
    }
    Ok(false)
  }
}
