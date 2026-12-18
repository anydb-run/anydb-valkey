//! O(1) lazy GC over the dedicated `SYS_VALKEY_GC` queue.
//!
//! `DEL`, `UNLINK`, `FLUSHDB`, overwrite and lazy expiry only enqueue the
//! discarded `[V{ver}, V{ver + 1})` interval. Once the grace window elapses the
//! drain emits exactly one `unsafe_destroy_range`, so a container with 1.5
//! million rows costs the same as one with a handful. No row-level delete is
//! ever issued before the range destroy.
//!
//! `SYS_VALKEY_GC` is the single GC track of the Valkey plane: every discarded
//! version is recorded there, and the drain observes no other queue.

use core::{future::Future, pin::Pin};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TSO_LOGICAL_BIT, TimeoutBudget, cas_backoff_wait, valkey_gen_range};
use anydb_kv::{
  GcPd, GetReq, KvClient, MIN_PHYSICAL_TABLE_ID, MutationEntry, ReadMode, ScanReq, TiKvTxn,
  unsafe_destroy_range,
};

pub use crate::key::{GC_TASK_LEN, GcTask};
use crate::{
  Error, Result, ValkeyStore,
  container_rotate::RotationCommit,
  gc_key::{decode_gc_task_row, invalid_org_generation_value},
  gc_permit::{GcDenyReason, GcPermit, GcPermitCtx, UnattachedGcPd},
  gc_queue::quarantine_poison_li,
  gc_stamp::GcRepairOutcome,
  key::{KeyValue, gc_key},
  phys_db::PhysDb,
  store::View,
  system_key::{
    db_dir_decode, db_dir_encode, db_dir_key, org_drop_gen_decode, org_drop_gen_key,
    org_gen_decode, org_gen_encode, org_gen_key, org_system_range_li,
  },
};

mod destroy;
mod pubsub;

/// Grace window before a queued version may be swept; mirrors Kvrocks'
/// subkey-filter safety window for writers still finishing the version.
pub const GC_GRACE_MS: u64 = 3_000;
/// Lease window of one validated database-map read, in full-TSO units;
/// millisecond truncation would admit readers from the same millisecond.
pub const DB_MAP_LEASE_TSO: u64 = GC_GRACE_MS << TSO_LOGICAL_BIT;

/// Rows examined from the queue per scan page during one drain.
const GC_QUEUE_SCAN_PAGE: u32 = 64;
/// Pub/sub registry rows examined per page of the background sweep.
const PUBSUB_SWEEP_PAGE: u32 = 64;
/// Upper bound of queue rows examined by one drain call.
const GC_QUEUE_SCAN_MAX: usize = 4_096;
/// Bounded wait before a deferred or retryable task is examined again.
///
/// Keeps denied or repair-retry tasks moving at the grace cadence without
/// spinning, while the caller recomputes readiness from the queue each pass.
const GC_RETRY_WAIT: Duration = Duration::from_millis(GC_GRACE_MS);
/// Compile-time ceiling of the tasks one drain call may reclaim.
///
/// The caller supplies a runtime batch size, but a single background pass is
/// bounded here so a misconfigured batch can never monopolise the core or grow
/// the per-pass bookkeeping without limit.
pub const GC_DRAIN_TASK_MAX: usize = 1_024;
/// Compile-time ceiling of the pub/sub registry rows one drain call may sweep.
const PUBSUB_DRAIN_TASK_MAX: usize = 1_024;
/// Maximum external keys reclaimed via MVCC tombstones instead of `unsafe_destroy_range`.
const GC_SMALL_RANGE_KEYS: usize = 1_024;
/// Maximum delete mutations committed per MVCC tombstone batch transaction.
const GC_DELETE_BATCH: usize = 256;
/// Maximum distinct orgs discovered per `SYS_VALKEY_PUBSUB` seek pass.
const PUBSUB_ORG_DISCOVER_MAX: usize = 64;
/// Rows examined per page while reclaiming the system rows of one dropped org.
const ORG_SYSTEM_SCAN_PAGE: u32 = 128;
/// Attempts of one org-generation reservation CAS before reporting a conflict.
const ORG_DROP_CAS_RETRY: u32 = 8;

struct SmallGcEntry {
  queue_key: Vec<u8>,
  phys: PhysDb,
  version: u64,
  pair_li: Vec<KeyValue>,
}

struct LargeGcEntry {
  begin: Vec<u8>,
  end: Vec<u8>,
  queue_key: Vec<u8>,
  phys: PhysDb,
  version: u64,
}

/// Counters reported by one bounded GC drain.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcDrain {
  /// Tasks whose version interval was fully removed.
  pub task_cnt: usize,
  /// Time until the earliest queued version leaves its lease window.
  ///
  /// `Some(Duration::ZERO)` asks the caller to continue immediately because a
  /// drain budget truncated a run that still has work, and that continuation
  /// must not pass through the host wake throttle floor; `None` means no
  /// time-based wake is needed and the caller can park on the next event.
  pub next_ready_in: Option<Duration>,
}

/// Detailed counters and deferral reasons reported by one bounded GC drain.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcDrainReport {
  /// Tasks whose version interval was fully removed.
  pub task_cnt: usize,
  /// Pending commit stamps repaired with a conservative TSO upper bound.
  pub repaired_cnt: usize,
  /// Tasks retained in the queue because physical deletion was not permitted.
  pub deferred_cnt: usize,
  /// Distinct permission-denial reasons observed during this pass.
  pub deny_reason_li: Vec<GcDenyReason>,
  /// Time until the earliest queued version leaves its lease window.
  ///
  /// `Some(Duration::ZERO)` asks the caller to continue immediately without
  /// waiting for another wake or throttle floor.
  pub next_ready_in: Option<Duration>,
}

/// Records one deferral reason without duplicating entries.
fn record_deny(report: &mut GcDrainReport, reason: GcDenyReason) {
  report.deferred_cnt = report.deferred_cnt.saturating_add(1);
  if !report.deny_reason_li.contains(&reason) {
    report.deny_reason_li.push(reason);
  }
}

/// Keeps the earliest pending wakeup across every scanned task.
fn note_ready(target: &mut Option<Duration>, wait: Option<Duration>) {
  if let Some(wait) = wait {
    *target = Some(target.map_or(wait, |current| current.min(wait)));
  }
}

/// Type-erased attach hook of lazy-expiry cleanup.
type ExpireAttachFn<B> = dyn for<'a> Fn(
    &'a mut TiKvTxn<B>,
    &'a [&'a [u8]],
  ) -> Pin<Box<dyn Future<Output = Result<Vec<Box<str>>>> + 'a>>
  + 'static;

/// Type-erased post-commit hook of lazy-expiry cleanup.
type ExpireAfterFn =
  dyn for<'a> Fn(&'a [Box<str>]) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> + 'static;

/// Secondary-index callback pair installed on one store by its caller.
pub(crate) struct ExpireHookBox<B: KvClient + 'static> {
  /// Appends index removals for expired keys inside the cleanup transaction.
  pub(crate) attach: Rc<ExpireAttachFn<B>>,
  /// Flushes the vector indexes reported by `attach` after the commit.
  pub(crate) after_commit: Rc<ExpireAfterFn>,
}

/// Type-erased callback recovering unpublished container rewrites of this scope.
pub(crate) type OrphanRewriteFn<B> =
  dyn for<'a> Fn(&'a ValkeyStore<B>) -> Pin<Box<dyn Future<Output = Result<usize>> + 'a>> + 'static;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Installs the optional orphan rewrite recovery callback of one upper layer.
  pub fn install_orphan_rewrite_hook<F>(&self, recover: F)
  where
    F:
      for<'a> Fn(&'a ValkeyStore<B>) -> Pin<Box<dyn Future<Output = Result<usize>> + 'a>> + 'static,
  {
    let mut slot = self.orphan_rewrite_hook.borrow_mut();
    if slot.is_none() {
      *slot = Some(Rc::new(recover));
    }
  }
  /// Installs the secondary-index cleanup callbacks of lazy expiry.
  ///
  /// The store never guesses an index implementation. A caller must install
  /// these callbacks before deferred expiry is drained; a pending cleanup
  /// without them fails instead of dropping index rows silently. Repeated
  /// calls keep the first hook so its compensation state survives.
  pub fn install_expire_hook<A, C>(&self, attach: A, after_commit: C)
  where
    A: for<'a> Fn(
        &'a mut TiKvTxn<B>,
        &'a [&'a [u8]],
      ) -> Pin<Box<dyn Future<Output = Result<Vec<Box<str>>>> + 'a>>
      + 'static,
    C: for<'a> Fn(&'a [Box<str>]) -> Pin<Box<dyn Future<Output = Result<()>> + 'a>> + 'static,
  {
    let mut slot = self.expire_hook.borrow_mut();
    if slot.is_none() {
      *slot = Some(Rc::new(ExpireHookBox {
        attach: Rc::new(attach),
        after_commit: Rc::new(after_commit),
      }));
    }
  }

  /// Whether a lazy-expiry cleanup hook is installed on this store.
  #[must_use]
  pub fn has_expire_hook(&self) -> bool {
    self.expire_hook.borrow().is_some()
  }

  /// Runs the installed post-commit hook of one index name list.
  ///
  /// The foreground search hook delegates here so its pending compensation and
  /// the lazy-expiry hook share one retry queue per store.
  pub async fn flush_expire_hook(&self, name_li: &[Box<str>]) -> Result<()> {
    let hook = self.expire_hook.borrow().clone();
    let Some(hook) = hook else {
      return if name_li.is_empty() {
        Ok(())
      } else {
        Err(Error::Index(Box::from(
          "secondary-index flush requires an installed expire hook",
        )))
      };
    };
    (hook.after_commit)(name_li).await
  }

  /// Processes at most `max_task` queued versions in standalone unattached mode.
  pub async fn drain_gc(&self, max_task: usize) -> Result<GcDrain> {
    let report = self
      .drain_gc_with_pd(max_task, &GcPermitCtx::<UnattachedGcPd>::unattached())
      .await?;
    Ok(GcDrain {
      task_cnt: report.task_cnt,
      next_ready_in: report.next_ready_in,
    })
  }

  /// Processes at most `max_task` queued versions gated by the unified
  /// permission check over `ctx`.
  pub async fn drain_gc_with_pd<P: GcPd>(
    &self,
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcDrainReport> {
    let max_task = max_task.min(GC_DRAIN_TASK_MAX);
    let report = self.drain_scope_gc_with_pd(max_task, ctx).await?;
    if max_task == 0 {
      return Ok(report);
    }
    // The pub/sub registry keeps a short retention window; sweep a bounded page
    // on every drain so a disconnected channel is reclaimed automatically.
    self.drain_pubsub_gc(PUBSUB_SWEEP_PAGE as usize).await?;
    Ok(report)
  }

  /// Processes at most `max_task` queued versions of this physical scope in
  /// standalone unattached mode.
  pub async fn drain_scope_gc(&self, max_task: usize) -> Result<GcDrain> {
    let report = self
      .drain_scope_gc_with_pd(max_task, &GcPermitCtx::<UnattachedGcPd>::unattached())
      .await?;
    Ok(GcDrain {
      task_cnt: report.task_cnt,
      next_ready_in: report.next_ready_in,
    })
  }

  /// Processes at most `max_task` queued versions of this physical scope gated
  /// by `ctx`, including orphan rewrite recovery.
  pub async fn drain_scope_gc_with_pd<P: GcPd>(
    &self,
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcDrainReport> {
    self.drain_scope_gc_mode(max_task, ctx, true).await
  }

  /// Processes at most `max_task` queued versions without scanning the rewrite index.
  pub async fn drain_scope_gc_task_with_pd<P: GcPd>(
    &self,
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcDrainReport> {
    self.drain_scope_gc_mode(max_task, ctx, false).await
  }

  async fn drain_scope_gc_mode<P: GcPd>(
    &self,
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
    recover_orphan: bool,
  ) -> Result<GcDrainReport> {
    let max_task = max_task.min(GC_DRAIN_TASK_MAX);
    if max_task == 0 {
      return Ok(GcDrainReport::default());
    }
    // Flush deferred expiry first: those commits enqueue their GC tasks, and the
    // TSO observed afterwards is the first snapshot that can see every task.
    self.flush_deferred_expire().await?;
    self.observe_tso().await?;
    if recover_orphan {
      self.recover_orphan_list_rewrite().await?;
    }
    self.drain_local_gc_with_permit(max_task, ctx).await
  }

  /// Drains the org/database queue, recovering unfinalised commit stamps
  /// conservatively before checking physical destruction permission.
  async fn drain_local_gc_with_permit<P: GcPd>(
    &self,
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcDrainReport> {
    let mut report = GcDrainReport::default();
    let mut begin = None;
    let mut scanned = 0_usize;
    let mut next_ready_in: Option<Duration> = None;
    let mut continue_now = false;
    let obs_ts = self.last_ts();
    'scan: while report.task_cnt < max_task {
      let pair_li = self.scan_gc(begin.as_deref(), GC_QUEUE_SCAN_PAGE).await?;
      let page_len = pair_li.len();
      if page_len == 0 {
        break;
      }
      scanned = scanned.saturating_add(page_len);
      let next_begin = pair_li
        .last()
        .map(|(key, _)| [key.as_slice(), &[0]].concat());
      let mut decoded_li = Vec::with_capacity(page_len);
      let mut poison_li = Vec::new();
      for (queue_key, value) in pair_li {
        match decode_gc_task_row(&queue_key, &value) {
          Ok(task) => decoded_li.push((queue_key, task)),
          Err(err) => {
            if !matches!(err, Error::CorruptMeta) || !invalid_org_generation_value(&value) {
              return Err(err);
            }
            poison_li.push((queue_key, value));
          }
        }
      }
      if !poison_li.is_empty() {
        quarantine_poison_li(self, &poison_li, obs_ts).await?;
      }
      let mut stamp_map = self.load_gc_stamp_map(&decoded_li, obs_ts).await?;
      let mut small_li: Vec<SmallGcEntry> = Vec::new();
      let mut large_li: Vec<LargeGcEntry> = Vec::new();
      let mut stop_scan = false;
      let mut iter = decoded_li.into_iter();
      while let Some((queue_key, task)) = iter.next() {
        let phys = task.phys_db()?;
        let version = task.version.get();
        let (drop_ts, just_repaired, current_queue_key) = match stamp_map.remove(&(phys, version)) {
          Some(stamp) if !stamp.is_finalized() => {
            match self
              .repair_gc_stamp_at(obs_ts, &queue_key, &task, &stamp)
              .await?
            {
              GcRepairOutcome::Gone => continue,
              GcRepairOutcome::Retry => {
                record_deny(&mut report, GcDenyReason::UnfinalisedCommitBound);
                note_ready(&mut next_ready_in, Some(GC_RETRY_WAIT));
                continue;
              }
              GcRepairOutcome::Finalized {
                drop_ts,
                queue_key_updated,
              } => {
                report.repaired_cnt = report.repaired_cnt.saturating_add(1);
                let key = if queue_key_updated {
                  gc_key(self.org_id, phys, drop_ts, version)
                } else {
                  queue_key
                };
                (drop_ts, true, key)
              }
            }
          }
          Some(stamp) => (
            stamp.commit_ts.get().max(task.enqueued_ts.get()),
            false,
            queue_key,
          ),
          None => (task.enqueued_ts.get(), false, queue_key),
        };
        if !self.gc_ready(drop_ts) {
          record_deny(&mut report, GcDenyReason::GraceWindow);
          note_ready(&mut next_ready_in, self.gc_ready_wait(drop_ts));
          if just_repaired {
            continue;
          }
          stop_scan = true;
          break;
        }
        if phys.is_org_generation() || version == 0 {
          match self
            .destroy_version_with_permit(version, drop_ts, ctx)
            .await?
          {
            GcPermit::Allow => {
              self
                .delete_task_and_stamp(&current_queue_key, phys, version)
                .await?;
              report.task_cnt = report.task_cnt.saturating_add(1);
              if report.task_cnt >= max_task {
                continue_now = iter.len() > 0 || page_len == GC_QUEUE_SCAN_PAGE as usize;
                stop_scan = true;
                break;
              }
            }
            GcPermit::Deny(reason) => {
              record_deny(&mut report, reason);
              note_ready(&mut next_ready_in, Some(GC_RETRY_WAIT));
            }
          }
          continue;
        }
        let (version_begin, end) = self.version_range(version)?;
        let permit = self
          .check_destroy_permit(&version_begin, &end, drop_ts, ctx)
          .await?;
        if let GcPermit::Deny(reason) = permit {
          record_deny(&mut report, reason);
          // The denial came from a permit gate other than the lease window
          // (an active read, a lagging safe point or a concurrent writer),
          // so retry at the fixed cadence instead of the already-elapsed
          // lease window this task passed.
          note_ready(&mut next_ready_in, Some(GC_RETRY_WAIT));
          continue;
        }
        let pair_li = self
          .scan_version_key_li(
            &version_begin,
            &end,
            obs_ts,
            (GC_SMALL_RANGE_KEYS + 1) as u32,
          )
          .await?;
        if pair_li.len() <= GC_SMALL_RANGE_KEYS {
          small_li.push(SmallGcEntry {
            queue_key: current_queue_key,
            phys,
            version,
            pair_li,
          });
        } else {
          large_li.push(LargeGcEntry {
            begin: version_begin,
            end,
            queue_key: current_queue_key,
            phys,
            version,
          });
        }
        report.task_cnt = report.task_cnt.saturating_add(1);
        if report.task_cnt >= max_task {
          // A full page or unprocessed rows in this page may still hold
          // queued work, so the host must continue on the next wake.
          continue_now = iter.len() > 0 || page_len == GC_QUEUE_SCAN_PAGE as usize;
          stop_scan = true;
          break;
        }
      }
      self
        .flush_dual_track_gc(&mut small_li, &mut large_li)
        .await?;
      if stop_scan {
        break 'scan;
      }
      begin = next_begin;
      if page_len < GC_QUEUE_SCAN_PAGE as usize {
        break;
      }
      if scanned >= GC_QUEUE_SCAN_MAX {
        // Only real progress justifies an immediate continuation. A scan that
        // spent its whole budget on denied or retryable tasks must fall back to
        // the bounded retry cadence instead of spinning at the throttle floor.
        if report.task_cnt > 0 {
          continue_now = true;
        } else {
          note_ready(&mut next_ready_in, Some(GC_RETRY_WAIT));
        }
        break;
      }
    }
    report.next_ready_in = if continue_now {
      Some(Duration::ZERO)
    } else {
      next_ready_in
    };
    Ok(report)
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Freezes one org namespace and reserves the generation to reclaim.
  ///
  /// The transaction advances the org generation by one, bumps the directory
  /// epoch and records the retired generation under the reserved directory
  /// prefix. A retried call returns the already reserved generation without
  /// advancing it again, so a failed control-plane drop cannot leak the first
  /// retired range or touch a later generation of the same org id.
  pub async fn prepare_org_drop(&self, budget: TimeoutBudget) -> Result<u64> {
    let gen_key = org_gen_key(self.org_id);
    let dir_key = db_dir_key(self.org_id);
    let drop_key = org_drop_gen_key(self.org_id);
    self.keyspace.guard_system_key(self.org_id, &gen_key)?;
    self.keyspace.guard_system_key(self.org_id, &dir_key)?;
    self.keyspace.guard_system_key(self.org_id, &drop_key)?;
    let noop = || {};
    for attempt in 0..ORG_DROP_CAS_RETRY {
      let txn = self.begin_standalone_txn().await?;
      let view = View::Txn(&txn);
      let raw_li = self
        .view_get_raw(
          &view,
          vec![drop_key.clone(), gen_key.clone(), dir_key.clone()],
        )
        .await?;
      if let Some(old_gen) = org_drop_gen_decode(raw_li.first().and_then(Option::as_deref))? {
        return Ok(old_gen);
      }
      let old_gen = org_gen_decode(raw_li.get(1).and_then(Option::as_deref))?;
      let new_gen = old_gen.checked_add(1).ok_or(Error::CorruptMeta)?;
      let dir_epoch = db_dir_decode(raw_li.get(2).and_then(Option::as_deref))?.saturating_add(1);
      let mutation_li = vec![
        MutationEntry::put(&drop_key, &org_gen_encode(old_gen)),
        MutationEntry::put(&gen_key, &org_gen_encode(new_gen)),
        MutationEntry::put(&dir_key, &db_dir_encode(dir_epoch)),
      ];
      match self
        .commit_rotation_with(txn, mutation_li, &[self.db_id], &noop)
        .await
      {
        RotationCommit::Done(_) => return Ok(old_gen),
        RotationCommit::Retry if attempt + 1 < ORG_DROP_CAS_RETRY => {
          cas_backoff_wait(attempt, budget).await?;
        }
        RotationCommit::Retry => return Err(Error::DbEpochMismatch),
        RotationCommit::Fatal(err) => return Err(err),
      }
    }
    Err(Error::DbEpochMismatch)
  }

  /// Reclaims the exact retired org generation and every org system row.
  ///
  /// The caller must have already completed the control-plane org deletion or
  /// its existence barrier. The data interval is destroyed with one guarded
  /// range call, then every reserved `SYS_VALKEY_*` org sub-range is cleared
  /// by bounded tombstone batches. Both steps are idempotent and touch only
  /// `org_id`, never a neighboring org.
  pub async fn finish_org_drop(&self, org_gen: u64, budget: TimeoutBudget) -> Result<()> {
    let gen_key = org_gen_key(self.org_id);
    let drop_key = org_drop_gen_key(self.org_id);
    let ts = self.backend.tso().await?;
    let raw_li = self
      .backend
      .get(GetReq {
        key_li: vec![drop_key.clone(), gen_key.clone()],
        ts,
        mode: ReadMode::Leader,
        budget,
        now: Instant::now(),
        request_source: Some("internal_valkey_org_drop".into()),
      })
      .await?;
    let marker = org_drop_gen_decode(raw_li.first().and_then(Option::as_deref))?;
    let current_gen = org_gen_decode(raw_li.get(1).and_then(Option::as_deref))?;
    // The marker is written by prepare with the retired generation and deleted
    // last, so a recovered task must match the exact reserved generation.
    // A missing marker after the generation advanced proves a previous pass
    // completed; any other mismatch must never touch the live generation.
    let Some(marker_gen) = marker else {
      if current_gen > org_gen {
        return Ok(());
      }
      return Err(Error::CorruptMeta);
    };
    if marker_gen != org_gen || current_gen <= org_gen {
      return Err(Error::CorruptMeta);
    }
    // The prepared generation was retired before the control-plane delete, so
    // a failed delete may have let the still-visible org write into the
    // generation that `prepare_org_drop` advanced to. While the drop marker is
    // present, every generation up to the current one belongs to the org being
    // dropped; reclaiming through the current generation leaves no residual
    // rows for a later same-id org to reuse. A retried finish after the marker
    // was removed returns above without touching a recreated org.
    let last_gen = current_gen.max(org_gen);
    let mut cur_gen = org_gen;
    loop {
      let (begin, end) = valkey_gen_range(self.org_id, cur_gen);
      let (begin, end) =
        self
          .keyspace
          .guard_org_generation_range(self.org_id, cur_gen, &begin, &end)?;
      unsafe_destroy_range(
        &self.backend,
        &begin,
        &end,
        MIN_PHYSICAL_TABLE_ID,
        budget,
        Instant::now(),
      )
      .await?;
      if cur_gen >= last_gen {
        break;
      }
      cur_gen = cur_gen.checked_add(1).ok_or(Error::CorruptMeta)?;
    }
    self.reclaim_org_system_rows(&drop_key).await?;
    let txn = self
      .begin_standalone_txn()
      .await?
      .with_request_source("internal_valkey_gc");
    self
      .commit_system_mutations(txn, vec![MutationEntry::delete(&drop_key)])
      .await?;
    Ok(())
  }

  /// Scans one guarded org system page at the store snapshot timestamp.
  async fn scan_org_system_page(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self.observe_tso().await?;
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin: begin.to_vec(),
          end: end.to_vec(),
          limit,
          ts: self.last_ts(),
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: "internal_valkey_gc".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?,
    )
  }

  /// Clears every reserved `SYS_VALKEY_*` row owned by one dropped org.
  ///
  /// The generation fence row under `SYS_VALKEY_DB_MAP` is the one exception:
  /// it keeps the advanced generation so a recreated org with the same id uses
  /// a new `v{org}{gen}` interval and a retried drop of the old generation can
  /// never touch the new org's data. The pending drop marker is also excluded
  /// here so the caller deletes it only after every other row is gone.
  async fn reclaim_org_system_rows(&self, drop_key: &[u8]) -> Result<()> {
    let gen_key = org_gen_key(self.org_id);
    for (prefix, (begin, end)) in org_system_range_li(self.org_id) {
      self
        .keyspace
        .guard_system_range(self.org_id, prefix, &begin, &end)?;
      let mut cursor = begin;
      loop {
        let pair_li = self
          .scan_org_system_page(&cursor, &end, ORG_SYSTEM_SCAN_PAGE)
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let page_len = pair_li.len();
        let last_key = pair_li.last().map(|(key, _)| key.clone());
        let mutation_li: Vec<MutationEntry> = pair_li
          .into_iter()
          .filter(|(key, _)| key.as_slice() != gen_key.as_slice() && key.as_slice() != drop_key)
          .map(|(key, _)| MutationEntry::delete(&key))
          .collect();
        if !mutation_li.is_empty() {
          let txn = self
            .begin_standalone_txn()
            .await?
            .with_request_source("internal_valkey_gc");
          self.commit_system_mutations(txn, mutation_li).await?;
        }
        if page_len < ORG_SYSTEM_SCAN_PAGE as usize {
          break;
        }
        let Some(mut next) = last_key else {
          break;
        };
        next.push(0);
        cursor = next;
      }
    }
    Ok(())
  }
}
