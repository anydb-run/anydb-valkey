//! Version range destruction, GC lease readiness and queue scanning.

use core::mem;
use std::time::{Duration, Instant};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  KvClient, MIN_PHYSICAL_TABLE_ID, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg,
  unsafe_destroy_range,
};

use super::*;
use crate::{
  Error, Result, ValkeyStore,
  gc_stamp::gc_commit_stamp_key,
  key::{
    ByteRange, KeyValue, db_end, db_prefix, gc_queue_end, gc_queue_prefix, org_gen_end,
    org_gen_prefix,
  },
  phys_db::PhysDb,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Whether one enqueue TSO left the whole lease window behind.
  ///
  /// Both stamps are complete 64-bit commit TSOs, so the subtraction is exact:
  /// a task enqueued within the same millisecond as the observed timestamp
  /// still counts as inside the window instead of passing through a
  /// millisecond truncation.
  pub(crate) fn gc_ready(&self, enqueued_ts: u64) -> bool {
    self.gc_ready_wait(enqueued_ts).is_none()
  }

  /// Remaining lease window of one queued task, rounded up to milliseconds.
  ///
  /// `None` means the task is already reclaimable or the engine runs on an
  /// overridden test clock. The value is derived from the latest observed TSO
  /// rather than a copied queue snapshot, so every drain recomputes it from
  /// the same source of truth the permission gate uses.
  pub(crate) fn gc_ready_wait(&self, enqueued_ts: u64) -> Option<Duration> {
    if self.clock_overridden() {
      return None;
    }
    let deadline = enqueued_ts.saturating_add(DB_MAP_LEASE_TSO);
    let remaining = deadline.saturating_sub(self.last_ts());
    if remaining == 0 {
      return None;
    }
    let step = 1_u64 << TSO_LOGICAL_BIT;
    Some(Duration::from_millis(remaining.div_ceil(step)))
  }

  /// Destroys one version interval once the unified permission check allows it.
  pub(crate) async fn destroy_version_with_permit<P: GcPd>(
    &self,
    version: u64,
    drop_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcPermit> {
    let phys = self.phys_db.get();
    if phys.is_org_generation() {
      if version != 0 {
        return Err(Error::CorruptMeta);
      }
      return self
        .destroy_org_generation_now_with_permit(phys.org_gen(), drop_ts, ctx)
        .await;
    }
    let (version_begin, end) = if version == 0 {
      self.db_range()?
    } else {
      self.version_range(version)?
    };
    let permit = self
      .check_destroy_permit(&version_begin, &end, drop_ts, ctx)
      .await?;
    if permit != GcPermit::Allow {
      return Ok(permit);
    }
    if version == 0 {
      unsafe_destroy_range(
        &self.backend,
        &version_begin,
        &end,
        MIN_PHYSICAL_TABLE_ID,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
      return Ok(GcPermit::Allow);
    }
    let scan_ts = if self.last_ts() == 0 {
      self.observe_tso().await?;
      self.last_ts()
    } else {
      self.last_ts()
    };
    let pair_li = self
      .scan_version_key_li(
        &version_begin,
        &end,
        scan_ts,
        (GC_SMALL_RANGE_KEYS + 1) as u32,
      )
      .await?;
    if pair_li.len() <= GC_SMALL_RANGE_KEYS {
      self.delete_row_batches(&pair_li).await?;
    } else {
      unsafe_destroy_range(
        &self.backend,
        &version_begin,
        &end,
        MIN_PHYSICAL_TABLE_ID,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
    }
    Ok(GcPermit::Allow)
  }

  /// Scans up to `limit` keys inside one guarded version interval.
  pub(super) async fn scan_version_key_li(
    &self,
    begin: &[u8],
    end: &[u8],
    ts: u64,
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin: begin.to_vec(),
          end: end.to_vec(),
          limit,
          ts,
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

  /// Non-zero replica-range source tag so background MVCC tombstones bypass outbound CDC projection.
  const GC_TXN_SOURCE: u64 = 15;

  /// Begins one GC tombstone transaction tagged out of user CDC replication.
  async fn begin_gc_tombstone_txn(&self) -> Result<TiKvTxn<B>> {
    let mut cfg = TxnCfg::optimistic();
    cfg.txn_source = Self::GC_TXN_SOURCE;
    let txn = TiKvTxn::begin(self.backend.clone(), cfg, TimeoutBudget::empty())
      .await?
      .with_request_source("internal_valkey_gc");
    self.last_ts.set(txn.start_ts());
    Ok(txn)
  }

  /// Commits one list of delete mutations in bounded MVCC batches.
  async fn delete_row_batches(&self, pair_li: &[KeyValue]) -> Result<()> {
    for chunk in pair_li.chunks(GC_DELETE_BATCH) {
      let txn = self.begin_gc_tombstone_txn().await?;
      let mut mutation_li = Vec::with_capacity(chunk.len());
      for (key, _) in chunk {
        mutation_li.push(MutationEntry::delete(key));
      }
      self.commit_raw(txn, mutation_li).await?;
    }
    Ok(())
  }

  /// Commits raw delete mutations up to `GC_DELETE_BATCH` per transaction.
  async fn commit_delete_chunks(&self, mut mutation_li: Vec<MutationEntry>) -> Result<()> {
    while !mutation_li.is_empty() {
      let rest = if mutation_li.len() > GC_DELETE_BATCH {
        mutation_li.split_off(GC_DELETE_BATCH)
      } else {
        Vec::new()
      };
      let txn = self.begin_gc_tombstone_txn().await?;
      self.commit_raw(txn, mutation_li).await?;
      mutation_li = rest;
    }
    Ok(())
  }

  /// Flushes batched small-container tombstones and coalesced large range destroys.
  pub(super) async fn flush_dual_track_gc(
    &self,
    small_li: &mut Vec<SmallGcEntry>,
    large_li: &mut Vec<LargeGcEntry>,
  ) -> Result<()> {
    let mut batch_li: Vec<MutationEntry> = Vec::new();
    for entry in small_li.drain(..) {
      let stamp_key = gc_commit_stamp_key(self.org_id, entry.phys, entry.version);
      self.guard_gc_task_row(entry.phys, &entry.queue_key)?;
      self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
      let need = entry.pair_li.len().saturating_add(2);
      if !batch_li.is_empty() && batch_li.len().saturating_add(need) > GC_DELETE_BATCH {
        self.commit_delete_chunks(mem::take(&mut batch_li)).await?;
      }
      if need > GC_DELETE_BATCH {
        self.delete_row_batches(&entry.pair_li).await?;
        batch_li.push(MutationEntry::delete(&entry.queue_key));
        batch_li.push(MutationEntry::delete(&stamp_key));
      } else {
        for (key, _) in &entry.pair_li {
          batch_li.push(MutationEntry::delete(key));
        }
        batch_li.push(MutationEntry::delete(&entry.queue_key));
        batch_li.push(MutationEntry::delete(&stamp_key));
      }
    }
    if !large_li.is_empty() {
      let mut range_li: Vec<ByteRange> = large_li
        .iter()
        .map(|entry| (entry.begin.clone(), entry.end.clone()))
        .collect();
      range_li.sort_by(|left, right| left.0.cmp(&right.0));
      let mut merged_li: Vec<ByteRange> = Vec::with_capacity(range_li.len());
      for (begin, end) in range_li {
        if let Some(last) = merged_li.last_mut()
          && begin <= last.1
        {
          if end > last.1 {
            last.1 = end;
          }
        } else {
          merged_li.push((begin, end));
        }
      }
      for (begin, end) in merged_li {
        unsafe_destroy_range(
          &self.backend,
          &begin,
          &end,
          MIN_PHYSICAL_TABLE_ID,
          TimeoutBudget::empty(),
          Instant::now(),
        )
        .await?;
      }
      for entry in large_li.drain(..) {
        let stamp_key = gc_commit_stamp_key(self.org_id, entry.phys, entry.version);
        self.guard_gc_task_row(entry.phys, &entry.queue_key)?;
        self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
        batch_li.push(MutationEntry::delete(&entry.queue_key));
        batch_li.push(MutationEntry::delete(&stamp_key));
      }
    }
    self.commit_delete_chunks(batch_li).await
  }

  /// Destroys every database row of one retired org generation once the
  /// unified permission check allows it.
  pub(crate) async fn destroy_org_generation_now_with_permit<P: GcPd>(
    &self,
    org_gen: u64,
    drop_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcPermit> {
    let begin = org_gen_prefix(self.org_id, org_gen);
    let end = org_gen_end(self.org_id, org_gen);
    let (begin, end) =
      self
        .keyspace
        .guard_org_generation_range(self.org_id, org_gen, &begin, &end)?;
    let permit = self
      .check_destroy_permit(&begin, &end, drop_ts, ctx)
      .await?;
    if permit != GcPermit::Allow {
      return Ok(permit);
    }
    unsafe_destroy_range(
      &self.backend,
      &begin,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    Ok(GcPermit::Allow)
  }

  /// Destroys one whole physical database range once permitted by the unified
  /// permission check, returning `GcPermit::Allow` or `GcPermit::Deny`.
  pub(crate) async fn destroy_phys_now_with_permit<P: GcPd>(
    &self,
    phys: PhysDb,
    drop_ts: u64,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcPermit> {
    let begin = db_prefix(self.org_id, phys);
    let end = db_end(self.org_id, phys);
    self
      .keyspace
      .guard_user_range(self.org_id, phys, &begin, &end)?;
    let permit = self
      .check_destroy_permit(&begin, &end, drop_ts, ctx)
      .await?;
    if permit != GcPermit::Allow {
      return Ok(permit);
    }
    unsafe_destroy_range(
      &self.backend,
      &begin,
      &end,
      MIN_PHYSICAL_TABLE_ID,
      TimeoutBudget::empty(),
      Instant::now(),
    )
    .await?;
    Ok(GcPermit::Allow)
  }

  /// Range of one whole physical database of the bound org.
  fn db_range(&self) -> Result<ByteRange> {
    let phys = self.phys_db.get();
    let begin = db_prefix(self.org_id, phys);
    let end = db_end(self.org_id, phys);
    self
      .keyspace
      .guard_user_range(self.org_id, phys, &begin, &end)?;
    Ok((begin, end))
  }

  /// Validates one queued version interval against the bound namespace.
  pub(crate) fn version_range(&self, version: u64) -> Result<ByteRange> {
    self
      .keyspace
      .validate_version_range(self.org_id, self.phys_db.get(), version)
  }

  /// Validates one GC task row against the bound org and database queue.
  ///
  /// A time-ordered task key is one single-key range inside the queue, so the
  /// range guard covers it without a second fixed-width namespace contract.
  pub(crate) fn guard_gc_task_row(&self, phys: PhysDb, key: &[u8]) -> Result<()> {
    let mut end = key.to_vec();
    end.push(0);
    self.keyspace.guard_gc_range(self.org_id, phys, key, &end)
  }

  /// Scans the bounded GC queue of the bound org and database.
  pub(super) async fn scan_gc(&self, begin: Option<&[u8]>, limit: u32) -> Result<Vec<KeyValue>> {
    let phys = self.phys_db.get();
    let begin = begin.map_or_else(|| gc_queue_prefix(self.org_id, phys), <[u8]>::to_vec);
    let end = gc_queue_end(self.org_id, phys);
    self
      .keyspace
      .guard_gc_range(self.org_id, phys, &begin, &end)?;
    // Every page of one drain shares the TSO observed at its start.
    let ts = self.last_ts();
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin,
          end,
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          // Background GC must never evict live data from the block cache.
          not_fill_cache: true,
          request_source: "internal_valkey_gc".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?,
    )
  }
}
