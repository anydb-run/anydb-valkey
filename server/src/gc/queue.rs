//! Cursor-paged global drain of the `SYS_VALKEY_GC` queue.
//!
//! The queue key orders rows by database shard, complete enqueue TSO and task
//! identifier. One drain round consumes a bounded prefix of that ordered stream
//! under a global task budget and a global byte budget, persists the resume
//! cursor in the server GC state while the keyspace GC lease is held, and moves
//! poison rows into the quarantine namespace with an observable counter.

use core::time::Duration;

use anydb_base::{OrgId, TimeoutBudget, tso_physical_ms};
use anydb_kv::{GcPd, KvClient, MutationEntry, TiKvTxn, TxnCfg};
use anydb_valkey_store::{
  Error as StoreError, GC_GRACE_MS, GcPermitCtx, GcQuarantineReason, KeyValue, PhysDb,
  Result as StoreResult, SYS_VALKEY_DROP_TS, SYS_VALKEY_DROP_TS_END, SYS_VALKEY_GC,
  SYS_VALKEY_GC_END, SYS_VALKEY_GC_QUARANTINE, SYS_VALKEY_GC_QUARANTINE_END,
  decode_gc_quarantine_value, encode_gc_quarantine_value, gc_commit_stamp_key,
  gc_quarantine_expired, gc_quarantine_key, gc_quarantine_org, parse_gc_commit_stamp_key,
  parse_gc_key, parse_gc_quarantine_key,
};
use hio::r#trait::RemoteWake;
use ihash::{HashSet, HashSetExt};

use crate::{error::Result, gc::ValkeyGcReport, server::ValkeyServer};

/// Rows fetched by one global queue scan page.
const GC_QUEUE_PAGE_LIMIT: u32 = 64;
/// Largest number of queue rows inspected by one drain round.
const GC_QUEUE_ROW_MAX: usize = 4_096;
/// Byte ceiling of one global queue scan page, independent of the round budget.
const GC_QUEUE_PAGE_BYTE_MAX: usize = 1 << 20;
/// Retry cadence after a queue shard or poison commit failure.
pub(super) const GC_QUEUE_RETRY_WAIT: Duration = Duration::from_millis(GC_GRACE_MS);
/// Rows inspected by one bounded quarantine retention sweep.
pub(super) const GC_QUARANTINE_PRUNE_ROW_MAX: usize = 64;

/// Result of one bounded global queue drain round.
pub(super) struct GlobalQueueDrain {
  /// Orgs whose shard appeared in the consumed rows.
  pub(super) org_li: Vec<OrgId>,
  /// Whether a budget or scan failure stopped the round before the queue end.
  pub(super) truncated: bool,
}

/// Appends one complete queue key after the last consumed key.
fn next_key(key: &[u8]) -> Vec<u8> {
  let mut next = Vec::with_capacity(key.len().saturating_add(1));
  next.extend_from_slice(key);
  next.push(0);
  next
}

/// Keeps the earliest pending wakeup across every observed wait.
pub(super) fn note_ready(target: &mut Option<Duration>, wait: Option<Duration>) {
  if let Some(wait) = wait {
    *target = Some(target.map_or(wait, |current| current.min(wait)));
  }
}

/// Retry wait of a failed scan, never shortened by an immediate continuation.
fn retry_wait(pending: Option<Duration>, current: Option<Duration>) -> Duration {
  let mut wait = GC_QUEUE_RETRY_WAIT;
  for candidate in [pending, current].into_iter().flatten() {
    if !candidate.is_zero() && candidate < wait {
      wait = candidate;
    }
  }
  wait
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Cumulative count of poison GC rows quarantined by this server.
  #[must_use]
  pub fn gc_quarantine_cnt(&self) -> u64 {
    self.gc_state.borrow().gc_quarantine_cnt
  }

  /// Cumulative count of expired quarantine rows reclaimed by this server.
  #[must_use]
  pub fn gc_quarantine_pruned_cnt(&self) -> u64 {
    self.gc_state.borrow().gc_quarantine_pruned_cnt
  }

  /// Cumulative count of corrupt quarantine values rewritten for bounded retention.
  #[must_use]
  pub fn gc_quarantine_corrupt_cnt(&self) -> u64 {
    self.gc_state.borrow().gc_quarantine_corrupt_cnt
  }

  /// Resume cursor of the bounded quarantine retention sweep, if one is pending.
  #[must_use]
  pub fn gc_quarantine_cursor(&self) -> Option<Vec<u8>> {
    self.gc_state.borrow().gc_quarantine_cursor.clone()
  }

  /// Resume cursor of the global GC queue scan, if a round was truncated.
  #[must_use]
  pub fn gc_queue_cursor(&self) -> Option<Vec<u8>> {
    self.gc_state.borrow().gc_cursor.clone()
  }

  /// Overrides the global byte budget of one GC queue drain round.
  #[must_use]
  pub fn with_gc_drain_byte_max(self, byte_max: usize) -> Self {
    self.gc_state.borrow_mut().drain_byte_max = byte_max.max(1);
    self
  }

  /// Validates one queue-row deletion key against the GC queue range.
  fn validate_gc_range_key(&self, key: &[u8]) -> StoreResult<()> {
    if key < SYS_VALKEY_GC || key >= SYS_VALKEY_GC_END {
      return Err(StoreError::Namespace);
    }
    if let Some((org_id, phys, _)) = parse_gc_key(key)
      && org_id.get() != 0
    {
      self.backend.keyspace().guard_gc_key(org_id, phys, key)?;
    }
    Ok(())
  }

  /// Validates one quarantine key against its prefix and owner org.
  fn validate_quarantine_key(&self, key: &[u8]) -> StoreResult<()> {
    if key < SYS_VALKEY_GC_QUARANTINE || key >= SYS_VALKEY_GC_QUARANTINE_END {
      return Err(StoreError::Namespace);
    }
    if let Some((org_id, ..)) = parse_gc_quarantine_key(key) {
      if org_id.get() != 0 {
        self.backend.keyspace().guard_system_key(org_id, key)?;
      } else if gc_quarantine_org(key) != Some(org_id) {
        return Err(StoreError::Namespace);
      }
    } else if let Some(org_id) = gc_quarantine_org(key)
      && org_id.get() != 0
    {
      self.backend.keyspace().guard_system_key(org_id, key)?;
    }
    Ok(())
  }

  /// Validates one companion `SYS_VALKEY_DROP_TS` key.
  fn validate_drop_stamp_key(&self, key: &[u8]) -> StoreResult<()> {
    let Some((org_id, ..)) = parse_gc_commit_stamp_key(key) else {
      return Err(StoreError::Namespace);
    };
    if org_id.get() != 0 {
      self.backend.keyspace().guard_system_key(org_id, key)?;
    } else if key < SYS_VALKEY_DROP_TS || key >= SYS_VALKEY_DROP_TS_END {
      return Err(StoreError::Namespace);
    }
    Ok(())
  }

  /// Validates the delete key, quarantine key pair and their org ownership.
  fn validate_quarantine_move(
    &self,
    raw_key: &[u8],
    parsed: Option<(OrgId, PhysDb, u64)>,
    quarantine_key: &[u8],
  ) -> StoreResult<()> {
    self.validate_gc_range_key(raw_key)?;
    self.validate_quarantine_key(quarantine_key)?;
    match parsed {
      Some((org_id, phys, _)) => {
        if org_id.get() != 0 {
          self
            .backend
            .keyspace()
            .guard_gc_key(org_id, phys, raw_key)?;
        }
        if gc_quarantine_org(quarantine_key) != Some(org_id) {
          return Err(StoreError::Namespace);
        }
      }
      None => {
        if gc_quarantine_key(raw_key).as_deref() != Some(quarantine_key) {
          return Err(StoreError::Namespace);
        }
      }
    }
    Ok(())
  }

  /// Validates every mutation key of one internal queue transaction.
  fn validate_queue_mutation(&self, mutation_li: &[MutationEntry]) -> StoreResult<()> {
    for entry in mutation_li {
      let key = entry.key.as_slice();
      if key.starts_with(SYS_VALKEY_GC) {
        self.validate_gc_range_key(key)?;
      } else if key.starts_with(SYS_VALKEY_GC_QUARANTINE) {
        self.validate_quarantine_key(key)?;
      } else if key.starts_with(SYS_VALKEY_DROP_TS) {
        self.validate_drop_stamp_key(key)?;
      } else {
        return Err(StoreError::Namespace);
      }
    }
    Ok(())
  }

  /// Commits one internal queue mutation after validating every key range.
  async fn commit_validated_queue_mutation(
    &self,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
  ) -> Result<()> {
    self.validate_queue_mutation(&mutation_li)?;
    let mut txn = TiKvTxn::begin(
      self.backend.client().clone(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.record_mutation_li(mutation_li, primary)?;
    txn.commit().await?;
    Ok(())
  }

  /// Reclaims a bounded page of expired quarantine rows with validated deletes.
  pub(super) async fn prune_gc_quarantine_page(
    &self,
    row_max: usize,
    report: &mut ValkeyGcReport,
  ) -> usize {
    if row_max == 0 {
      return 0;
    }
    let Ok(now_ts) = self.backend.client().tso().await else {
      report.failed_cnt = report.failed_cnt.saturating_add(1);
      return 0;
    };
    let now_ms = tso_physical_ms(now_ts);
    let (saved_cursor, byte_max) = {
      let state = self.gc_state.borrow();
      (state.gc_quarantine_cursor.clone(), state.drain_byte_max)
    };
    let start = match saved_cursor.as_deref() {
      Some(cursor)
        if cursor >= SYS_VALKEY_GC_QUARANTINE && cursor < SYS_VALKEY_GC_QUARANTINE_END =>
      {
        cursor.to_vec()
      }
      _ => SYS_VALKEY_GC_QUARANTINE.to_vec(),
    };
    let page_byte_max = byte_max.clamp(1, GC_QUEUE_PAGE_BYTE_MAX);
    let page = match self
      .backend
      .gc_quarantine_scan_page(start, GC_QUEUE_PAGE_LIMIT, page_byte_max)
      .await
    {
      Ok(page) => page,
      Err(_) => {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
        return 0;
      }
    };
    if page.is_empty() {
      self.gc_state.borrow_mut().gc_quarantine_cursor = None;
      return 0;
    }
    let page_len = page.len();
    let mut scanned = 0_usize;
    let mut mutation_li = Vec::new();
    let mut deleted = 0_usize;
    let mut corrupt_cnt = 0_usize;
    for (key, value) in &page {
      if scanned >= row_max {
        break;
      }
      scanned = scanned.saturating_add(1);
      let entry = match decode_gc_quarantine_value(value) {
        Ok(entry) => entry,
        Err(_) => {
          report.failed_cnt = report.failed_cnt.saturating_add(1);
          if self.validate_quarantine_key(key).is_err() {
            continue;
          }
          let encoded = encode_gc_quarantine_value(now_ts, GcQuarantineReason::CorruptValue, value);
          mutation_li.push(MutationEntry::put(key, &encoded));
          corrupt_cnt = corrupt_cnt.saturating_add(1);
          continue;
        }
      };
      if !gc_quarantine_expired(entry.quarantined_ts, now_ms) {
        continue;
      }
      if self.validate_quarantine_key(key).is_err() {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
        continue;
      }
      mutation_li.push(MutationEntry::delete(key));
      deleted = deleted.saturating_add(1);
    }
    let next_cursor = if scanned < page_len {
      Some(page[scanned].0.clone())
    } else if page_len < GC_QUEUE_PAGE_LIMIT as usize {
      let probe_start = next_key(&page[page_len - 1].0);
      match self
        .backend
        .gc_quarantine_scan_page(probe_start, 1, page_byte_max)
        .await
      {
        Ok(probe) => probe.first().map(|(key, _)| key.clone()),
        Err(_) => {
          report.failed_cnt = report.failed_cnt.saturating_add(1);
          return 0;
        }
      }
    } else {
      Some(next_key(&page[page_len - 1].0))
    };
    if !mutation_li.is_empty() {
      let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
        return 0;
      };
      if self
        .commit_validated_queue_mutation(mutation_li, &primary)
        .await
        .is_err()
      {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
        return 0;
      }
    }
    {
      let mut state = self.gc_state.borrow_mut();
      state.gc_quarantine_cursor = next_cursor.clone();
      state.gc_quarantine_pruned_cnt = state
        .gc_quarantine_pruned_cnt
        .saturating_add(deleted as u64);
      state.gc_quarantine_corrupt_cnt = state
        .gc_quarantine_corrupt_cnt
        .saturating_add(corrupt_cnt as u64);
    }
    if next_cursor.is_some() && deleted > 0 {
      note_ready(&mut report.next_ready_in, Some(Duration::ZERO));
    }
    deleted
  }

  /// Drains one bounded cursor page prefix of the global GC queue.
  pub(super) async fn drain_global_gc_queue(
    &self,
    batch: usize,
    permit_ctx: &GcPermitCtx<'_, P>,
    report: &mut ValkeyGcReport,
  ) -> GlobalQueueDrain {
    let mut org_set: HashSet<OrgId> = HashSet::new();
    if batch == 0 {
      return GlobalQueueDrain {
        org_li: Vec::new(),
        truncated: false,
      };
    }
    let (byte_max, saved_cursor) = {
      let state = self.gc_state.borrow();
      (state.drain_byte_max, state.gc_cursor.clone())
    };
    if byte_max == 0 {
      return GlobalQueueDrain {
        org_li: Vec::new(),
        truncated: false,
      };
    }
    let failed_before = report.failed_cnt;
    let mut cursor_opt = saved_cursor;
    let mut page_start = match cursor_opt.as_deref() {
      Some(cursor) if cursor >= SYS_VALKEY_GC && cursor < SYS_VALKEY_GC_END => cursor.to_vec(),
      _ => SYS_VALKEY_GC.to_vec(),
    };
    let mut examined = 0_usize;
    let mut byte_used = 0_usize;
    let mut reached_end = false;
    let mut more = false;
    let mut cursor_boundary = false;
    let mut scan_failed = false;
    'outer: while examined < GC_QUEUE_ROW_MAX && report.task_cnt < batch {
      if examined > 0 && byte_used >= byte_max {
        more = true;
        break;
      }
      let remaining_byte = byte_max.saturating_sub(byte_used);
      let page_byte_max = remaining_byte.clamp(1, GC_QUEUE_PAGE_BYTE_MAX);
      let page = match self
        .backend
        .gc_queue_scan_page(page_start.clone(), GC_QUEUE_PAGE_LIMIT, page_byte_max)
        .await
      {
        Ok(page) => page,
        Err(_) => {
          report.failed_cnt = report.failed_cnt.saturating_add(1);
          scan_failed = true;
          cursor_opt = if page_start.as_slice() == SYS_VALKEY_GC {
            None
          } else {
            Some(page_start.clone())
          };
          cursor_boundary = false;
          more = false;
          break 'outer;
        }
      };
      if page.is_empty() {
        cursor_opt = None;
        reached_end = true;
        break;
      }
      let page_len = page.len();
      let next_page_start = next_key(&page[page_len - 1].0);
      let mut stop_idx: Option<usize> = None;
      let mut cur_scope: Option<(OrgId, PhysDb)> = None;
      let mut group_row_li: Vec<KeyValue> = Vec::new();
      let mut group_index_li: Vec<usize> = Vec::new();
      for (idx, (key, value)) in page.iter().enumerate() {
        let row_byte_len = key.len().saturating_add(value.len());
        if examined > 0 && byte_used.saturating_add(row_byte_len) > byte_max {
          stop_idx = Some(idx);
          break;
        }
        if report.task_cnt >= batch || examined >= GC_QUEUE_ROW_MAX {
          stop_idx = Some(idx);
          break;
        }
        byte_used = byte_used.saturating_add(row_byte_len);
        examined = examined.saturating_add(1);
        let Some((org_id, phys, _)) = parse_gc_key(key) else {
          self.quarantine_raw_queue_row(key, value, report).await;
          continue;
        };
        if org_id.get() == 0 {
          self.quarantine_raw_queue_row(key, value, report).await;
          continue;
        }
        let scope = (org_id, phys);
        if cur_scope != Some(scope) {
          if !group_row_li.is_empty()
            && let Some(prev) = cur_scope
          {
            let remaining = batch.saturating_sub(report.task_cnt);
            let consumed = self
              .drain_queue_group(prev, &group_row_li, remaining, permit_ctx, report)
              .await;
            if consumed < group_row_li.len() {
              stop_idx = Some(group_index_li[consumed]);
              group_row_li.clear();
              group_index_li.clear();
              break;
            }
          }
          group_row_li.clear();
          group_index_li.clear();
          cur_scope = Some(scope);
          if report.task_cnt >= batch {
            stop_idx = Some(idx);
            break;
          }
        }
        group_row_li.push((key.clone(), value.clone()));
        group_index_li.push(idx);
        org_set.insert(org_id);
      }
      if !group_row_li.is_empty()
        && let Some(scope) = cur_scope
      {
        let remaining = batch.saturating_sub(report.task_cnt);
        let consumed = if remaining == 0 {
          0
        } else {
          self
            .drain_queue_group(scope, &group_row_li, remaining, permit_ctx, report)
            .await
        };
        if consumed < group_row_li.len() {
          let partial = group_index_li[consumed];
          stop_idx = Some(match stop_idx {
            Some(existing) => existing.min(partial),
            None => partial,
          });
        }
      }
      match stop_idx {
        Some(idx) if idx < page_len => {
          cursor_opt = Some(page[idx].0.clone());
          cursor_boundary = false;
          more = true;
          break 'outer;
        }
        _ => {
          page_start = next_page_start;
          cursor_opt = Some(page_start.clone());
          cursor_boundary = true;
        }
      }
    }
    if !reached_end && !scan_failed {
      more = true;
    }
    if cursor_boundary && !reached_end {
      let probe_byte_max = byte_max
        .saturating_sub(byte_used)
        .clamp(1, GC_QUEUE_PAGE_BYTE_MAX);
      match self
        .backend
        .gc_queue_scan_page(page_start.clone(), 1, probe_byte_max)
        .await
      {
        Ok(probe) => {
          if let Some((key, _)) = probe.first() {
            cursor_opt = Some(key.clone());
            more = true;
          } else {
            cursor_opt = None;
            reached_end = true;
            more = false;
          }
        }
        Err(_) => {
          report.failed_cnt = report.failed_cnt.saturating_add(1);
          scan_failed = true;
          more = false;
        }
      }
    }
    if report.failed_cnt > failed_before {
      note_ready(&mut report.next_ready_in, Some(GC_QUEUE_RETRY_WAIT));
    }
    {
      let mut state = self.gc_state.borrow_mut();
      if reached_end {
        state.gc_cursor = None;
        let pending = state.gc_pending_ready.take();
        let mut ready = report.next_ready_in;
        note_ready(&mut ready, pending);
        report.next_ready_in = ready;
        more = false;
      } else if cursor_opt.is_none() {
        state.reset_queue_progress();
        if scan_failed {
          report.next_ready_in = Some(GC_QUEUE_RETRY_WAIT);
        }
      } else if scan_failed {
        state.gc_cursor = cursor_opt;
        let pending = state.gc_pending_ready.filter(|wait| !wait.is_zero());
        state.gc_pending_ready = pending;
        report.next_ready_in = Some(retry_wait(pending, report.next_ready_in));
      } else {
        state.gc_cursor = cursor_opt;
        let mut pending = state.gc_pending_ready;
        note_ready(&mut pending, report.next_ready_in);
        state.gc_pending_ready = pending;
        if more {
          report.next_ready_in = Some(Duration::ZERO);
        }
      }
    }
    GlobalQueueDrain {
      org_li: org_set.into_iter().collect(),
      truncated: more || scan_failed,
    }
  }

  /// Drains one contiguous shard group under the remaining global task budget.
  async fn drain_queue_group(
    &self,
    scope: (OrgId, PhysDb),
    row_li: &[KeyValue],
    remaining: usize,
    permit_ctx: &GcPermitCtx<'_, P>,
    report: &mut ValkeyGcReport,
  ) -> usize {
    if remaining == 0 || row_li.is_empty() {
      return 0;
    }
    let Ok(store) = self.backend.physical_store(scope.0, scope.1) else {
      report.failed_cnt = report.failed_cnt.saturating_add(1);
      return row_li.len();
    };
    let flushed = match self
      .backend
      .flush_deferred_expire_scope(scope.0, scope.1)
      .await
    {
      Ok(flushed) => flushed,
      Err(_) => {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
        return row_li.len();
      }
    };
    if flushed {
      note_ready(&mut report.next_ready_in, Some(Duration::ZERO));
    }
    match store
      .drain_gc_entries_with_pd(row_li, remaining, permit_ctx)
      .await
    {
      Ok(out) => {
        let consumed = out.consumed_cnt;
        super::merge_drain_report(report, &out.report);
        report.failed_cnt = report.failed_cnt.saturating_add(out.failed_cnt);
        if out.quarantined_cnt > 0 {
          report.quarantined_cnt = report.quarantined_cnt.saturating_add(out.quarantined_cnt);
          let mut state = self.gc_state.borrow_mut();
          state.gc_quarantine_cnt = state
            .gc_quarantine_cnt
            .saturating_add(out.quarantined_cnt as u64);
        }
        consumed
      }
      Err(_) => {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
        row_li.len()
      }
    }
  }

  /// Quarantines one queue row whose key cannot be decoded into a shard.
  async fn quarantine_raw_queue_row(&self, key: &[u8], value: &[u8], report: &mut ValkeyGcReport) {
    let parsed = parse_gc_key(key);
    let reason = match parsed {
      None => GcQuarantineReason::UndecodableKey,
      Some((org_id, ..)) if org_id.get() == 0 => GcQuarantineReason::ZeroOrg,
      Some(_) => GcQuarantineReason::CorruptValue,
    };
    let Some(quarantine_key) = gc_quarantine_key(key) else {
      report.failed_cnt = report.failed_cnt.saturating_add(1);
      return;
    };
    if self
      .validate_quarantine_move(key, parsed, &quarantine_key)
      .is_err()
    {
      report.failed_cnt = report.failed_cnt.saturating_add(1);
      return;
    }
    let Ok(quarantine_ts) = self.backend.client().tso().await else {
      report.failed_cnt = report.failed_cnt.saturating_add(1);
      return;
    };
    let encoded = encode_gc_quarantine_value(quarantine_ts, reason, value);
    let mut mutation_li = vec![MutationEntry::delete(key)];
    if let Some((org_id, phys, version)) = parsed {
      let stamp_key = gc_commit_stamp_key(org_id, phys, version);
      if self.validate_drop_stamp_key(&stamp_key).is_err() {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
        return;
      }
      mutation_li.push(MutationEntry::delete(&stamp_key));
    }
    mutation_li.push(MutationEntry::put(&quarantine_key, &encoded));
    match self.commit_validated_queue_mutation(mutation_li, key).await {
      Ok(()) => {
        report.quarantined_cnt = report.quarantined_cnt.saturating_add(1);
        let mut state = self.gc_state.borrow_mut();
        state.gc_quarantine_cnt = state.gc_quarantine_cnt.saturating_add(1);
      }
      Err(_) => {
        report.failed_cnt = report.failed_cnt.saturating_add(1);
      }
    }
  }
}
