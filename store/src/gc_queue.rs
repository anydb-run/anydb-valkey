//! Bounded per-page GC queue processing with poison isolation.
//!
//! The global drain cursor selects one bounded page of queue rows and groups
//! them by their database shard. This module consumes one such group under a
//! task budget: valid rows pass through the same stamp repair, grace window and
//! unified destroy permit as a local drain, while malformed rows are moved to
//! the quarantine prefix and counted instead of aborting the shard.

use core::time::Duration;

use anydb_kv::{GcPd, KvClient, MutationEntry};

use crate::{
  Error, GcTask, Result,
  gc::{GC_GRACE_MS, GcDrainReport},
  gc_key::{
    GcQuarantineReason, decode_gc_task_row, encode_gc_quarantine_value, gc_key, gc_quarantine_key,
    parse_gc_key,
  },
  gc_permit::{GcDenyReason, GcPermit, GcPermitCtx},
  gc_stamp::{GcRepairOutcome, gc_commit_stamp_key},
  key::KeyValue,
  store::ValkeyStore,
};

/// Default global byte budget of one GC queue drain round.
///
/// The budget counts queue key and value bytes consumed by the cursor scan.
/// A page is bounded independently, so memory stays on the order of one page
/// even when the durable queue holds millions of sparse tasks.
pub const GC_QUEUE_DRAIN_BYTE_MAX: usize = 1 << 20;

/// Retry cadence reported after a task is denied by a non-window gate.
const GC_RETRY_WAIT: Duration = Duration::from_millis(GC_GRACE_MS);

/// Outcome of processing one bounded group of queue rows.
#[derive(Debug, Default)]
pub struct GcQueuePageDrain {
  /// Task, repair, denial and readiness counters of this group.
  pub report: GcDrainReport,
  /// Malformed rows moved to the quarantine prefix.
  pub quarantined_cnt: usize,
  /// Per-task storage failures that left the task queued for a later round.
  pub failed_cnt: usize,
  /// Number of input rows consumed before the task budget truncated the group.
  pub consumed_cnt: usize,
}

/// Decoded state of one queue row before processing.
enum DecodedRow {
  Valid { key: Vec<u8>, task: GcTask },
  Poison { key: Vec<u8>, raw: Vec<u8> },
}

/// Records one deferral reason without duplicating entries.
fn record_deny(report: &mut GcDrainReport, reason: GcDenyReason) {
  report.deferred_cnt = report.deferred_cnt.saturating_add(1);
  if !report.deny_reason_li.contains(&reason) {
    report.deny_reason_li.push(reason);
  }
}

/// Keeps the earliest pending wakeup across all processed rows.
fn note_ready(target: &mut Option<Duration>, wait: Option<Duration>) {
  if let Some(wait) = wait {
    *target = Some(target.map_or(wait, |current| current.min(wait)));
  }
}

/// Builds the delete-and-quarantine mutation of one malformed queue row.
fn quarantine_mutation<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  key: &[u8],
  raw: &[u8],
  quarantined_ts: u64,
) -> Result<Vec<MutationEntry>> {
  let (org_id, phys, version) = parse_gc_key(key).ok_or(Error::CorruptMeta)?;
  if org_id != store.org_id || phys != store.phys_db.get() {
    return Err(Error::Namespace);
  }
  let mut key_end = key.to_vec();
  key_end.push(0);
  store
    .keyspace
    .guard_gc_range(store.org_id, phys, key, &key_end)?;
  let quarantine_key = gc_quarantine_key(key).ok_or(Error::CorruptMeta)?;
  store
    .keyspace
    .guard_system_key(store.org_id, &quarantine_key)?;
  let stamp_key = gc_commit_stamp_key(org_id, phys, version);
  store.keyspace.guard_system_key(store.org_id, &stamp_key)?;
  let value = encode_gc_quarantine_value(quarantined_ts, GcQuarantineReason::CorruptValue, raw);
  Ok(vec![
    MutationEntry::delete(key),
    MutationEntry::delete(&stamp_key),
    MutationEntry::put(&quarantine_key, &value),
  ])
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Processes one bounded group of `SYS_VALKEY_GC` rows of this shard.
  ///
  /// Every row belongs to the same `(org, physical database)` shard and was
  /// selected in queue order by the global cursor. At most `max_task` versions
  /// are reclaimed; `consumed_cnt` reports how many input rows were inspected
  /// so the caller can resume at the first untouched row. Malformed rows are
  /// atomically moved to the quarantine prefix, exposed through
  /// `quarantined_cnt`, and never block healthy rows behind them.
  pub async fn drain_gc_entries_with_pd<P: GcPd>(
    &self,
    row_li: &[KeyValue],
    max_task: usize,
    ctx: &GcPermitCtx<'_, P>,
  ) -> Result<GcQueuePageDrain> {
    if max_task == 0 || row_li.is_empty() {
      return Ok(GcQueuePageDrain::default());
    }
    let deferred_pending = !self.deferred_expire.borrow().entry_by_key.is_empty();
    self.flush_deferred_expire().await?;
    self.observe_tso().await?;
    let obs_ts = self.last_ts();
    let phys_scope = self.phys_db.get();
    let mut decoded_li = Vec::with_capacity(row_li.len());
    for (key, raw) in row_li {
      let parsed = parse_gc_key(key).ok_or(Error::CorruptMeta)?;
      if parsed.0 != self.org_id || parsed.1 != phys_scope {
        return Err(Error::Namespace);
      }
      match decode_gc_task_row(key, raw) {
        Ok(task) => decoded_li.push(DecodedRow::Valid {
          key: key.clone(),
          task,
        }),
        Err(_) => decoded_li.push(DecodedRow::Poison {
          key: key.clone(),
          raw: raw.clone(),
        }),
      }
    }
    let valid_li: Vec<(Vec<u8>, GcTask)> = decoded_li
      .iter()
      .filter_map(|row| match row {
        DecodedRow::Valid { key, task } => Some((key.clone(), *task)),
        DecodedRow::Poison { .. } => None,
      })
      .collect();
    let mut stamp_map = self.load_gc_stamp_map(&valid_li, obs_ts).await?;
    let mut report = GcDrainReport::default();
    let mut failed_cnt = 0_usize;
    let mut pending_poison_li: Vec<KeyValue> = Vec::new();
    let mut consumed_cnt = 0_usize;
    for (idx, row) in decoded_li.into_iter().enumerate() {
      consumed_cnt = idx + 1;
      let (key, task) = match row {
        DecodedRow::Poison { key, raw } => {
          pending_poison_li.push((key, raw));
          continue;
        }
        DecodedRow::Valid { key, task } => (key, task),
      };
      let Ok(phys) = task.phys_db() else {
        failed_cnt = failed_cnt.saturating_add(1);
        continue;
      };
      let version = task.version.get();
      let (drop_ts, current_key) = match stamp_map.remove(&(phys, version)) {
        Some(stamp) if !stamp.is_finalized() => {
          match self.repair_gc_stamp_at(obs_ts, &key, &task, &stamp).await {
            Ok(GcRepairOutcome::Gone) => continue,
            Ok(GcRepairOutcome::Retry) => {
              record_deny(&mut report, GcDenyReason::UnfinalisedCommitBound);
              note_ready(&mut report.next_ready_in, Some(GC_RETRY_WAIT));
              continue;
            }
            Ok(GcRepairOutcome::Finalized {
              drop_ts,
              queue_key_updated,
            }) => {
              report.repaired_cnt = report.repaired_cnt.saturating_add(1);
              let next_key = if queue_key_updated {
                gc_key(self.org_id, phys, drop_ts, version)
              } else {
                key
              };
              (drop_ts, next_key)
            }
            Err(_) => {
              failed_cnt = failed_cnt.saturating_add(1);
              continue;
            }
          }
        }
        Some(stamp) => (stamp.commit_ts.get().max(task.enqueued_ts.get()), key),
        None => (task.enqueued_ts.get(), key),
      };
      if !self.gc_ready(drop_ts) {
        record_deny(&mut report, GcDenyReason::GraceWindow);
        note_ready(&mut report.next_ready_in, self.gc_ready_wait(drop_ts));
        continue;
      }
      let permit = match self
        .destroy_version_with_permit(version, drop_ts, ctx)
        .await
      {
        Ok(permit) => permit,
        Err(_) => {
          failed_cnt = failed_cnt.saturating_add(1);
          continue;
        }
      };
      match permit {
        GcPermit::Allow => match self
          .delete_task_and_stamp(&current_key, phys, version)
          .await
        {
          Ok(()) => {
            report.task_cnt = report.task_cnt.saturating_add(1);
          }
          Err(_) => {
            failed_cnt = failed_cnt.saturating_add(1);
          }
        },
        GcPermit::Deny(reason) => {
          record_deny(&mut report, reason);
          note_ready(&mut report.next_ready_in, Some(GC_RETRY_WAIT));
        }
      }
      if report.task_cnt >= max_task {
        break;
      }
    }
    let mut quarantined_cnt = 0_usize;
    if !pending_poison_li.is_empty() {
      match quarantine_poison_li(self, &pending_poison_li, obs_ts).await {
        Ok(()) => quarantined_cnt = pending_poison_li.len(),
        Err(_) => failed_cnt = failed_cnt.saturating_add(1),
      }
    }
    if failed_cnt > 0 {
      note_ready(&mut report.next_ready_in, Some(GC_RETRY_WAIT));
    }
    if deferred_pending {
      note_ready(&mut report.next_ready_in, Some(Duration::ZERO));
    }
    Ok(GcQueuePageDrain {
      report,
      quarantined_cnt,
      failed_cnt,
      consumed_cnt,
    })
  }
}

/// Commits the quarantine move of one batch of malformed queue rows.
pub(crate) async fn quarantine_poison_li<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  poison_li: &[KeyValue],
  quarantined_ts: u64,
) -> Result<()> {
  let mut mutation_li = Vec::with_capacity(poison_li.len() * 2);
  for (key, raw) in poison_li {
    let mut entry_li = quarantine_mutation(store, key, raw, quarantined_ts)?;
    mutation_li.append(&mut entry_li);
  }
  store.commit(mutation_li).await
}
