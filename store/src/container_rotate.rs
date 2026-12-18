//! Database rotation, org-wide flush and keyspace statistics.

use std::time::{Duration, Instant};

use anydb_base::{DatabaseId, Error as BaseError, TimeoutBudget, cas_backoff_wait, cpu};
use anydb_kv::{GcPd, KvClient, KvError, MutationEntry, TiKvTxn};

use crate::{
  DbMapEntry, Error, Result, ValkeyStore, db_dir_decode, db_dir_encode, db_dir_key,
  db_map_decode_gen, db_map_encode, db_map_key, decode_meta,
  gc_permit::{GcDenyReason, GcPermit, GcPermitCtx, UnattachedGcPd},
  gc_stamp::ensure_sync_stamp_finalised,
  hash_meta::hash_all_expired,
  key::{meta_db_end, meta_db_prefix, org_gen_end, org_gen_prefix},
  phys_db::PhysDb,
  store::{View, is_expired},
  system_key::{org_gen_decode, org_gen_encode, org_gen_key},
  usage::usage_owner_db_range,
  write_commit::record_write_commit,
};

/// Rows read per page while computing the keyspace statistics.
const KEY_STAT_PAGE: u32 = 4_096;

/// Old and new physical database of one completed rotation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbRotation {
  /// Physical database that was replaced.
  pub old: PhysDb,
  /// Physical database now backing the logical one.
  pub new: PhysDb,
  /// Complete TSO the whole-database GC task of `old` was enqueued with.
  ///
  /// The stamp is captured once per rotation attempt and names both the
  /// queued task and its lease window, so a `SYNC` flush that destroys the
  /// range early deletes exactly the task the rotation recorded.
  pub enqueued_ts: u64,
}

/// Live key, TTL key and average TTL counters of one physical database.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct DbKeyStat {
  /// Number of live containers.
  pub key_cnt: u64,
  /// Number of live containers carrying a TTL.
  pub expire_cnt: u64,
  /// Average remaining TTL of the keys carrying one, in milliseconds.
  pub avg_ttl_ms: u64,
  /// Encoded bytes of the live metadata rows, including their physical keys.
  pub used_memory: u64,
}

/// Foreground wait ceiling of `FLUSHALL SYNC` when a GC barrier blocks the
/// retired org generation. The durable GC task keeps advancing in background.
pub const FLUSH_ALL_SYNC_WAIT_MS: u64 = 1_000;

/// Outcome of one map rotation commit, keeping conflicts retryable.
pub(crate) enum RotationCommit {
  /// The transaction committed, carrying the durable GC stamp TSO when finalised.
  Done(Option<u64>),
  /// A concurrent writer won; the whole rotation may be retried.
  Retry,
  /// The transaction failed and must be reported.
  Fatal(Error),
}

impl From<Error> for RotationCommit {
  fn from(err: Error) -> Self {
    Self::Fatal(err)
  }
}

/// Classifies one transaction failure as retryable or fatal.
fn rotation_kv_commit(err: KvError) -> RotationCommit {
  if err.is_retryable() {
    RotationCommit::Retry
  } else {
    RotationCommit::Fatal(Error::from(err))
  }
}

/// Attempts of one database-map CAS rotation before reporting a conflict.
const DB_MAP_CAS_RETRY: u32 = 8;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `FLUSHDB`: rotates the database onto a fresh physical identifier.
  ///
  /// One `SYS_VALKEY_DB_MAP` write plus one whole-database GC task replace the
  /// former page-by-page scan, so a database with billions of keys flushes in
  /// constant time. The old `[v{tid}{space}{old_phys}, ...)` interval is
  /// reclaimed by the background `UnsafeDestroyRange` pass. The engine keeps
  /// reading and writing the new physical database immediately, while every
  /// other core and node observes the new map row through CDC.
  pub async fn flush_db(&self) -> Result<()> {
    let noop = || {};
    self.rotate_db_with_commit(&noop).await.map(|_| ())
  }

  /// `FLUSHDB` that notifies a caller synchronously right after commit.
  ///
  /// The notification runs before any post-commit await, so a caller can arm
  /// a drop guard and still clean local caches when its future is cancelled.
  pub async fn flush_db_with_commit<F: Fn()>(&self, on_commit: F) -> Result<()> {
    self.rotate_db_with_commit(&on_commit).await.map(|_| ())
  }

  /// `FLUSHDB` rotation that returns its retired range and notifies at commit.
  pub async fn flush_db_rotate_with_commit<F: Fn()>(&self, on_commit: F) -> Result<DbRotation> {
    self.rotate_db_with_commit(&on_commit).await
  }

  /// `FLUSHDB SYNC`: rotates and destroys the old range when permitted by the
  /// standalone unattached permission check.
  pub async fn flush_db_sync(&self) -> Result<()> {
    self
      .flush_db_sync_with_pd(&GcPermitCtx::<UnattachedGcPd>::unattached())
      .await
  }

  /// `FLUSHDB SYNC` gated by the unified synchronous/asynchronous permission check.
  pub async fn flush_db_sync_with_pd<P: GcPd>(&self, ctx: &GcPermitCtx<'_, P>) -> Result<()> {
    let noop = || {};
    let rotation = self.rotate_db_with_commit(&noop).await?;
    self.flush_db_sync_after_commit(&rotation, ctx).await
  }

  /// Reclaims the retired range of an already committed `FLUSHDB SYNC`.
  pub async fn flush_db_sync_after_commit<P: GcPd>(
    &self,
    rotation: &DbRotation,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<()> {
    if let Some(queue_ts) = self
      .destroy_rotated_with_permit(rotation.old, rotation.enqueued_ts, ctx)
      .await?
    {
      self
        .delete_rotation_task_li(&[(rotation.old, queue_ts)])
        .await?;
    }
    Ok(())
  }

  /// `FLUSHALL`: switches the org generation and queues one whole-generation
  /// GC task in a single constant-size transaction.
  ///
  /// Logical database map rows are created on demand and carry no generation,
  /// so the flush never scans or rewrites any of them. Every database becomes
  /// empty at once because its physical key prefix embeds the org generation,
  /// and the retired `v{org}{old_gen}` range is reclaimed by the queued task.
  pub async fn flush_all_db(&self) -> Result<Vec<DbRotation>> {
    let noop = || {};
    self.flush_all_db_with_commit(noop).await
  }

  /// `FLUSHALL` that notifies a caller synchronously right after commit.
  ///
  /// The notification runs before any post-commit await, so a caller can arm
  /// a drop guard and still clean local caches when its future is cancelled.
  pub async fn flush_all_db_with_commit<F: Fn()>(&self, on_commit: F) -> Result<Vec<DbRotation>> {
    let gen_key = org_gen_key(self.org_id);
    self.keyspace.guard_system_key(self.org_id, &gen_key)?;
    let dir_key = db_dir_key(self.org_id);
    self.keyspace.guard_system_key(self.org_id, &dir_key)?;
    for attempt in 0..DB_MAP_CAS_RETRY {
      let txn = self.begin_standalone_txn().await?;
      let view = View::Txn(&txn);
      let gen_raw = self.view_get_system(&view, gen_key.clone()).await?;
      let old_gen = org_gen_decode(gen_raw.as_deref())?;
      let new_gen = old_gen.checked_add(1).ok_or(Error::CorruptMeta)?;
      let old_phys = PhysDb::org_generation(old_gen);
      let new_phys = PhysDb::org_generation(new_gen);
      let enqueued_ts = self.gc_enqueue_ts();
      let mut mutation_li = Vec::with_capacity(4);
      mutation_li.push(MutationEntry::put(&gen_key, &org_gen_encode(new_gen)));
      self.push_gc_task_db(old_phys, 0, enqueued_ts, &mut mutation_li)?;
      // Registering the first non-zero database and bumping this epoch conflict
      // optimistically, so the generation switch stays serialized with lazy
      // database registration without scanning any map row.
      let dir_raw = self.view_get_system(&view, dir_key.clone()).await?;
      let dir_epoch = db_dir_decode(dir_raw.as_deref())?.saturating_add(1);
      mutation_li.push(MutationEntry::put(&dir_key, &db_dir_encode(dir_epoch)));
      let owner_begin = org_gen_prefix(self.org_id, old_gen);
      let owner_end = org_gen_end(self.org_id, old_gen);
      self
        .stage_usage_owner_range(&txn, &owner_begin, &owner_end)
        .await?;
      match self
        .commit_rotation_with(txn, mutation_li, &[self.db_id], &on_commit)
        .await
      {
        RotationCommit::Done(final_ts) => {
          self.phys_db.set(self.phys_db.get().with_gen(new_gen));
          return Ok(vec![DbRotation {
            old: old_phys,
            new: new_phys,
            enqueued_ts: match final_ts {
              Some(commit_ts) => commit_ts,
              None => enqueued_ts,
            },
          }]);
        }
        RotationCommit::Retry if attempt + 1 < DB_MAP_CAS_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        RotationCommit::Retry => return Err(Error::DbEpochMismatch),
        RotationCommit::Fatal(err) => return Err(err),
      }
    }
    Err(Error::DbEpochMismatch)
  }

  /// `FLUSHALL SYNC`: switches the org generation and synchronously reclaims
  /// the retired generation when the permission check allows it.
  pub async fn flush_all_db_sync(&self) -> Result<Vec<DbRotation>> {
    self
      .flush_all_db_sync_with_pd(&GcPermitCtx::<UnattachedGcPd>::unattached())
      .await
  }

  /// `FLUSHALL SYNC` gated by the unified synchronous/asynchronous permission check.
  pub async fn flush_all_db_sync_with_pd<P: GcPd>(
    &self,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<Vec<DbRotation>> {
    let rotation_li = self.flush_all_db().await?;
    self
      .flush_all_db_sync_after_commit(&rotation_li, ctx)
      .await?;
    Ok(rotation_li)
  }

  /// Reclaims the retired org generation of an already committed
  /// `FLUSHALL SYNC` under the foreground wait ceiling.
  pub async fn flush_all_db_sync_after_commit<P: GcPd>(
    &self,
    rotation_li: &[DbRotation],
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<()> {
    let Some(rotation) = rotation_li.first().copied() else {
      return Ok(());
    };
    let budget = TimeoutBudget::new(
      Some(Instant::now() + Duration::from_millis(FLUSH_ALL_SYNC_WAIT_MS)),
      None,
      None,
    );
    let mut attempt = 0_u32;
    loop {
      let Some(stamp) =
        ensure_sync_stamp_finalised(self, rotation.old, rotation.enqueued_ts).await?
      else {
        return Ok(());
      };
      if !self.gc_ready(stamp.drop_ts) {
        if !self.sync_external_blocked(stamp.drop_ts, ctx).await? {
          return Ok(());
        }
        wait_sync_retry(&mut attempt, budget).await?;
        continue;
      }
      match self
        .destroy_org_generation_now_with_permit(rotation.old.org_gen(), stamp.drop_ts, ctx)
        .await
      {
        Ok(GcPermit::Allow) => {
          self
            .delete_rotation_task_li(&[(rotation.old, stamp.queue_ts)])
            .await?;
          return Ok(());
        }
        Ok(GcPermit::Deny(reason)) if sync_reason_waits(reason) => {
          wait_sync_retry(&mut attempt, budget).await?;
        }
        Ok(GcPermit::Deny(_)) | Err(Error::GcSafePoint) => return Ok(()),
        Err(err) => return Err(err),
      }
    }
  }

  /// Whether an active read or PD barrier still blocks the sync destroy.
  ///
  /// The normal permission check reports the grace window before any barrier,
  /// so a sync caller that has not left the grace window still has to keep
  /// waiting when a long read or replication barrier already pins the range.
  async fn sync_external_blocked<P: GcPd>(
    &self,
    drop_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<bool> {
    if self
      .active_read_floor()
      .is_some_and(|read_ts| read_ts <= drop_ts)
    {
      return Ok(true);
    }
    if ctx
      .remote_read_floor
      .is_some_and(|read_ts| read_ts <= drop_ts)
    {
      return Ok(true);
    }
    let Some(pd) = ctx.pd else {
      return Ok(false);
    };
    let state = pd.get_gc_state(self.keyspace.codec().id().get()).await?;
    if !state.is_keyspace_level_gc {
      return Ok(false);
    }
    let barrier_floor = state.barrier_floor();
    Ok(barrier_floor != 0 && barrier_floor <= drop_ts)
  }

  /// Destroys one retired range when its commit bound is persisted and the
  /// unified permission check allows it; otherwise keeps the task queued.
  async fn destroy_rotated_with_permit<P: GcPd>(
    &self,
    old: PhysDb,
    enqueued_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<Option<u64>> {
    let Some(stamp) = ensure_sync_stamp_finalised(self, old, enqueued_ts).await? else {
      return Ok(None);
    };
    if !self.gc_ready(stamp.drop_ts) {
      return Ok(None);
    }
    match self
      .destroy_phys_now_with_permit(old, stamp.drop_ts, ctx)
      .await
    {
      Ok(GcPermit::Allow) => Ok(Some(stamp.queue_ts)),
      Ok(GcPermit::Deny(_)) | Err(Error::GcSafePoint) => Ok(None),
      Err(err) => Err(err),
    }
  }

  /// Live key, TTL key and average TTL counters of the bound physical database.
  ///
  /// `INFO keyspace` reports real counters, so an empty or freshly rotated
  /// database answers zero instead of a stale tracked value. Expired rows are
  /// skipped exactly like `DBSIZE`.
  pub async fn db_key_stat(&self) -> Result<DbKeyStat> {
    let view = self.snapshot_view().await?;
    let now = self.now_ms(&view);
    let end = meta_db_end(self.org_id, self.phys_db.get());
    let mut begin = meta_db_prefix(self.org_id, self.phys_db.get());
    let mut stat = DbKeyStat::default();
    let mut ttl_sum = 0_u128;
    loop {
      let pair_li = self.view_scan(&view, &begin, &end, KEY_STAT_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (meta_key, raw) in pair_li {
        let row_byte = meta_key.len().saturating_add(raw.len());
        begin = meta_key;
        begin.push(0);
        let meta = decode_meta(&raw)?;
        if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
          continue;
        }
        stat.key_cnt = stat.key_cnt.saturating_add(1);
        stat.used_memory = stat
          .used_memory
          .saturating_add(u64::try_from(row_byte).unwrap_or(u64::MAX));
        if meta.expire_at_ms != 0 {
          stat.expire_cnt = stat.expire_cnt.saturating_add(1);
          ttl_sum = ttl_sum.saturating_add(u128::from(meta.expire_at_ms.saturating_sub(now)));
        }
      }
      if page_len < KEY_STAT_PAGE as usize {
        break;
      }
    }
    if stat.expire_cnt != 0 {
      stat.avg_ttl_ms = u64::try_from(ttl_sum / u128::from(stat.expire_cnt)).unwrap_or(u64::MAX);
    }
    Ok(stat)
  }

  /// Rotates one logical database with a bounded CAS retry loop.
  async fn rotate_db_with_commit<F: Fn()>(&self, on_commit: &F) -> Result<DbRotation> {
    let logical_db_id = self.db_id.get();
    let map_key = db_map_key(self.org_id, logical_db_id);
    self.keyspace.guard_db_map_key(self.org_id, &map_key)?;
    let gen_key = org_gen_key(self.org_id);
    self.keyspace.guard_system_key(self.org_id, &gen_key)?;
    for attempt in 0..DB_MAP_CAS_RETRY {
      let mut txn = self.begin_standalone_txn().await?;
      let view = View::Txn(&txn);
      let raw_li = self
        .view_get_raw(&view, vec![map_key.clone(), gen_key.clone()])
        .await?;
      let org_gen = org_gen_decode(raw_li.get(1).and_then(Option::as_deref))?;
      let entry = db_map_decode_gen(
        logical_db_id,
        raw_li.first().and_then(Option::as_deref),
        org_gen,
      )?;
      let old_phys = entry.phys.with_gen(org_gen);
      let new_phys = self.fresh_rotation_phys(old_phys).await?.with_gen(org_gen);
      let next = DbMapEntry {
        phys: new_phys,
        db_epoch: entry.db_epoch.saturating_add(1),
      };
      let mut mutation_li = Vec::with_capacity(2);
      mutation_li.push(MutationEntry::put(&map_key, &db_map_encode(next)));
      let enqueued_ts = self.gc_enqueue_ts();
      self.push_gc_task_db(old_phys, 0, enqueued_ts, &mut mutation_li)?;
      self.rotate_memory_total(&mut txn, old_phys).await?;
      let (owner_begin, owner_end) = usage_owner_db_range(self.org_id, old_phys);
      self
        .stage_usage_owner_range(&txn, &owner_begin, &owner_end)
        .await?;
      match self
        .commit_rotation_with(txn, mutation_li, &[self.db_id], on_commit)
        .await
      {
        RotationCommit::Done(final_ts) => {
          self.phys_db.set(new_phys);
          self.db_epoch.set(next.db_epoch);
          return Ok(DbRotation {
            old: old_phys,
            new: new_phys,
            enqueued_ts: match final_ts {
              Some(commit_ts) => commit_ts,
              None => enqueued_ts,
            },
          });
        }
        RotationCommit::Retry if attempt + 1 < DB_MAP_CAS_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        RotationCommit::Retry => return Err(Error::DbEpochMismatch),
        RotationCommit::Fatal(err) => return Err(err),
      }
    }
    Err(Error::DbEpochMismatch)
  }

  /// Allocates one rotation identifier that differs from `old`.
  async fn fresh_rotation_phys(&self, old: PhysDb) -> Result<PhysDb> {
    let mut new_phys = PhysDb::rotation(self.backend.tso().await?);
    if new_phys == old {
      new_phys = PhysDb::rotation(self.backend.tso().await?);
    }
    Ok(new_phys)
  }

  /// Commits one map rotation, keeping retryable conflicts distinguishable.
  pub(crate) async fn commit_rotation(
    &self,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    write_db_li: &[DatabaseId],
  ) -> RotationCommit {
    let noop = || {};
    self
      .commit_rotation_with(txn, mutation_li, write_db_li, &noop)
      .await
  }

  /// Commits one map rotation and notifies right after the transaction lands.
  pub(crate) async fn commit_rotation_with<F: Fn()>(
    &self,
    mut txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
    write_db_li: &[DatabaseId],
    on_commit: &F,
  ) -> RotationCommit {
    let start_ts = txn.start_ts();
    if let Err(err) = self.validate_mutation_li(&mutation_li) {
      self.clear_usage_pending(start_ts);
      return RotationCommit::Fatal(err);
    }
    let staged_li = match self.prepare_gc_stamps(start_ts, &mut mutation_li) {
      Ok(staged_li) => staged_li,
      Err(err) => {
        self.clear_usage_pending(start_ts);
        return RotationCommit::Fatal(err);
      }
    };
    let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
      self.clear_usage_pending(start_ts);
      return RotationCommit::Fatal(Error::CorruptMeta);
    };
    if let Err(err) = txn.record_mutation_li(mutation_li, &primary) {
      self.clear_usage_pending(start_ts);
      return rotation_kv_commit(err);
    }
    if let Err(err) = cpu::checkpoint() {
      self.clear_usage_pending(start_ts);
      return RotationCommit::Fatal(Error::from(err));
    }
    match txn.commit().await {
      Ok(outcome) => {
        self.commit_usage_pending(start_ts, outcome.commit_ts);
        on_commit();
        // The lease window of every writer this rotation retires is measured
        // from the moment the map row committed, so the engine must observe
        // the commit timestamp before stamping anything behind it.
        self.observe_commit_ts(outcome.commit_ts);
        for &db_id in write_db_li {
          record_write_commit(self.org_id, db_id, outcome.commit_ts);
        }
        let finalised = self
          .finalise_gc_commit_li(&staged_li, outcome.commit_ts)
          .await;
        RotationCommit::Done(finalised.then_some(outcome.commit_ts))
      }
      Err(err) => {
        self.clear_usage_pending(start_ts);
        rotation_kv_commit(err)
      }
    }
  }
}

/// Whether one permission denial is a live reader or barrier that will clear.
fn sync_reason_waits(reason: GcDenyReason) -> bool {
  matches!(
    reason,
    GcDenyReason::LocalReadActive | GcDenyReason::RemoteReadActive | GcDenyReason::BarrierPinned
  )
}

/// Sleeps one bounded retry step of `FLUSHALL SYNC`.
async fn wait_sync_retry(attempt: &mut u32, budget: TimeoutBudget) -> Result<()> {
  let result = cas_backoff_wait(*attempt, budget).await;
  *attempt = attempt.saturating_add(1);
  match result {
    Ok(()) => Ok(()),
    Err(BaseError::Timeout(_)) => Err(Error::FlushAllSyncTimeout),
    Err(err) => Err(Error::Base(err)),
  }
}
