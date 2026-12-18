//! Durable delete commit timestamps and crash-recovery upper bounds.
//!
//! Every foreground GC task committed through [`ValkeyStore`] atomically
//! records a pending [`GcCommitStamp`] under `SYS_VALKEY_DROP_TS` in the same
//! Percolator transaction. Once the transaction commits, the writer persists
//! the actual `commit_ts` into the stamp and re-indexes the `SYS_VALKEY_GC`
//! row. If the writer crashes after committing the delete and before
//! persisting `commit_ts`, recovery must observe a fresh PD TSO at scan time
//! (which is a conservative upper bound `>= commit_ts`) and persist it before
//! physical range destruction can ever be permitted.

use core::mem::size_of;
use std::time::Instant;

use anydb_base::{OrgId, TimeoutBudget, cpu};
use anydb_kv::{GetReq, KvClient, MutOp, MutationEntry, ReadMode};
use ihash::{HashMap, HashMapExt};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  Error, Result, ValkeyStore,
  gc::GcTask,
  key::{SYS_VALKEY_GC, gc_key, parse_gc_key},
  phys_db::{DbSpace, PhysDb},
  store::View,
};

/// Dedicated prefix storing per-task delete commit bounds, disjoint from
/// `SYS_VALKEY_GC` (`SYS_VALKEY_GC..SYS_VALKEY_GD`).
pub const SYS_VALKEY_DROP_TS: &[u8] = b"SYS_VALKEY_DROP_TS";
/// Exclusive upper bound of the delete commit-bound prefix.
pub const SYS_VALKEY_DROP_TS_END: &[u8] = b"SYS_VALKEY_DROP_TT";

/// State tag of a task committed without a persisted delete commit TSO yet.
pub const GC_STAMP_PENDING: u8 = 0;
/// State tag of a task carrying a persisted commit TSO or conservative upper bound.
pub const GC_STAMP_FINALIZED: u8 = 1;

/// Fixed key tail of one [`GcCommitStamp`] row.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub(crate) struct GcCommitStampKeyTail {
  pub(crate) org_id: U64,
  pub(crate) org_gen: U64,
  pub(crate) space: u8,
  pub(crate) db_id: U64,
  pub(crate) version: U64,
}

/// Durable commit-bound record of one queued GC task.
#[repr(C)]
#[derive(
  Debug, Clone, Copy, PartialEq, Eq, FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned,
)]
pub struct GcCommitStamp {
  /// [`GC_STAMP_PENDING`] or [`GC_STAMP_FINALIZED`].
  pub state: u8,
  /// Start timestamp of the deleting transaction (conservative lower bound).
  pub lower_ts: U64,
  /// Persisted commit timestamp or post-commit conservative upper bound, or zero while pending.
  pub commit_ts: U64,
  /// Enqueue timestamp currently stored in the matching `SYS_VALKEY_GC` key.
  pub queue_ts: U64,
}

/// Encoded byte width of [`GcCommitStamp`].
pub const GC_COMMIT_STAMP_LEN: usize = size_of::<GcCommitStamp>();

impl GcCommitStamp {
  /// Builds an unfinalised commit stamp staged atomically with the delete.
  #[inline]
  #[must_use]
  pub fn pending(lower_ts: u64, queue_ts: u64) -> Self {
    Self {
      state: GC_STAMP_PENDING,
      lower_ts: U64::new(lower_ts),
      commit_ts: U64::new(0),
      queue_ts: U64::new(queue_ts),
    }
  }

  /// Builds a finalised commit stamp holding a persisted delete TSO upper bound.
  #[inline]
  #[must_use]
  pub fn finalized(lower_ts: u64, commit_ts: u64, queue_ts: u64) -> Self {
    Self {
      state: GC_STAMP_FINALIZED,
      lower_ts: U64::new(lower_ts),
      commit_ts: U64::new(commit_ts),
      queue_ts: U64::new(queue_ts),
    }
  }

  /// Whether a conservative commit TSO upper bound is durably persisted.
  #[inline]
  #[must_use]
  pub const fn is_finalized(&self) -> bool {
    self.state == GC_STAMP_FINALIZED && self.commit_ts.get() > 0
  }

  /// Encodes this stamp into fixed bytes.
  #[must_use]
  pub fn encode(&self) -> [u8; GC_COMMIT_STAMP_LEN] {
    let mut out = [0_u8; GC_COMMIT_STAMP_LEN];
    out.copy_from_slice(self.as_bytes());
    out
  }

  /// Decodes one persisted commit stamp.
  pub fn decode(raw: &[u8]) -> Result<Self> {
    let stamp = Self::read_from_bytes(raw).map_err(|_| Error::CorruptMeta)?;
    match stamp.state {
      GC_STAMP_PENDING => {
        if stamp.commit_ts.get() != 0 {
          return Err(Error::CorruptMeta);
        }
      }
      GC_STAMP_FINALIZED => {
        if stamp.commit_ts.get() == 0 {
          return Err(Error::CorruptMeta);
        }
      }
      _ => return Err(Error::CorruptMeta),
    }
    Ok(stamp)
  }
}

/// Builds the durable commit-stamp key of `(org_id, phys, version)`.
#[must_use]
pub fn gc_commit_stamp_key(org_id: OrgId, phys: PhysDb, version: u64) -> Vec<u8> {
  let tail = GcCommitStampKeyTail {
    org_id: U64::new(org_id.get()),
    org_gen: U64::new(phys.org_gen()),
    space: phys.space().tag(),
    db_id: U64::new(phys.id()),
    version: U64::new(version),
  };
  let mut out = Vec::with_capacity(SYS_VALKEY_DROP_TS.len() + size_of::<GcCommitStampKeyTail>());
  out.extend_from_slice(SYS_VALKEY_DROP_TS);
  out.extend_from_slice(tail.as_bytes());
  out
}

/// Decodes one durable commit-stamp key.
#[must_use]
pub fn parse_gc_commit_stamp_key(raw: &[u8]) -> Option<(OrgId, PhysDb, u64)> {
  let tail_raw = raw.strip_prefix(SYS_VALKEY_DROP_TS)?;
  let tail = GcCommitStampKeyTail::ref_from_bytes(tail_raw).ok()?;
  let space = DbSpace::from_tag(tail.space)?;
  let phys = PhysDb::from_gc_parts(space, tail.org_gen.get(), tail.db_id.get())?;
  Some((OrgId::new(tail.org_id.get()), phys, tail.version.get()))
}

/// One GC task staged in a foreground transaction awaiting post-commit stamp finalisation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StagedGcTask {
  pub(crate) phys: PhysDb,
  pub(crate) version: u64,
  pub(crate) queue_ts: u64,
}

/// Result of repairing a pending commit stamp during recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GcRepairOutcome {
  /// Task was already deleted by another worker.
  Gone,
  /// Conservative commit TSO upper bound was persisted (or already present).
  Finalized {
    drop_ts: u64,
    queue_key_updated: bool,
  },
  /// Concurrent writer updated the row; caller should retry on the next pass.
  Retry,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Attaches a pending [`GcCommitStamp`] for every `SYS_VALKEY_GC` task staged
  /// in `mutation_li` and removes matching stamps for deleted tasks.
  pub(crate) fn prepare_gc_stamps(
    &self,
    start_ts: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<StagedGcTask>> {
    let mut staged_li = Vec::new();
    let mut extra_li = Vec::new();
    let mut seen_li: Vec<(PhysDb, u64)> = Vec::new();
    for entry in mutation_li.iter_mut() {
      if !entry.key.starts_with(SYS_VALKEY_GC) {
        continue;
      }
      let (org_id, phys, version) = parse_gc_key(&entry.key).ok_or(Error::CorruptMeta)?;
      if org_id != self.org_id {
        return Err(Error::Namespace);
      }
      match entry.op {
        MutOp::Put => {
          let mut task = GcTask::decode(&entry.value)?;
          if task.org_id.get() != org_id.get()
            || task.phys_db()? != phys
            || task.version.get() != version
          {
            return Err(Error::CorruptMeta);
          }
          // Clamp pre-transaction enqueue timestamps up to the deleting
          // transaction's `start_ts` so `queue_ts >= lower_ts` always holds.
          if task.enqueued_ts.get() < start_ts {
            task.enqueued_ts = U64::new(start_ts);
            entry.key = task.key()?;
            entry.value = task.encode().to_vec();
          }
          let queue_ts = task.enqueued_ts.get();
          if !seen_li.contains(&(phys, version)) {
            seen_li.push((phys, version));
            staged_li.push(StagedGcTask {
              phys,
              version,
              queue_ts,
            });
            let stamp_key = gc_commit_stamp_key(self.org_id, phys, version);
            self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
            let stamp = GcCommitStamp::pending(start_ts, queue_ts);
            extra_li.push(MutationEntry::put(&stamp_key, &stamp.encode()));
          }
        }
        MutOp::Delete => {
          if !seen_li.contains(&(phys, version)) {
            seen_li.push((phys, version));
            let stamp_key = gc_commit_stamp_key(self.org_id, phys, version);
            self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
            extra_li.push(MutationEntry::delete(&stamp_key));
          }
        }
        MutOp::Lock => {}
        _ => {}
      }
    }
    mutation_li.extend(extra_li);
    Ok(staged_li)
  }

  /// Attempts to persist the real `commit_ts` into pending [`GcCommitStamp`] rows
  /// right after the deleting transaction commits.
  ///
  /// Returns `true` when every staged task is durably finalised at `commit_ts`,
  /// or `false` when finalisation was skipped or could not persist yet (leaving
  /// recovery to fill a conservative TSO upper bound before physical destroy).
  pub(crate) async fn finalise_gc_commit_li(
    &self,
    staged_li: &[StagedGcTask],
    commit_ts: u64,
  ) -> bool {
    if staged_li.is_empty() || commit_ts == 0 {
      return false;
    }
    let Ok(mut txn) = self.begin_standalone_txn().await else {
      return false;
    };
    let mut key_li = Vec::with_capacity(staged_li.len() * 2);
    for task in staged_li {
      key_li.push(gc_commit_stamp_key(self.org_id, task.phys, task.version));
      key_li.push(gc_key(self.org_id, task.phys, task.queue_ts, task.version));
    }
    let Ok(raw_li) = txn.batch_get(&key_li).await else {
      return false;
    };
    let mut mutation_li = Vec::with_capacity(staged_li.len() * 3);
    for (idx, task) in staged_li.iter().enumerate() {
      if cpu::checkpoint().is_err() {
        return false;
      }
      let stamp_key = &key_li[idx * 2];
      let old_gc_key = &key_li[idx * 2 + 1];
      let Some(stamp_raw) = raw_li.get(idx * 2).and_then(Option::as_deref) else {
        continue;
      };
      let Ok(stamp) = GcCommitStamp::decode(stamp_raw) else {
        return false;
      };
      if stamp.is_finalized() {
        continue;
      }
      let final_ts = commit_ts.max(stamp.lower_ts.get());
      let next_stamp = GcCommitStamp::finalized(stamp.lower_ts.get(), final_ts, final_ts);
      mutation_li.push(MutationEntry::put(stamp_key, &next_stamp.encode()));
      if raw_li.get(idx * 2 + 1).and_then(Option::as_deref).is_some() {
        let next_gc_key = gc_key(self.org_id, task.phys, final_ts, task.version);
        if next_gc_key != *old_gc_key {
          mutation_li.push(MutationEntry::delete(old_gc_key));
        }
        let next_task = GcTask::new(self.org_id, task.phys, task.version, final_ts);
        mutation_li.push(MutationEntry::put(&next_gc_key, &next_task.encode()));
      }
    }
    if mutation_li.is_empty() {
      return true;
    }
    if self.validate_mutation_li(&mutation_li).is_err() {
      return false;
    }
    let Some(primary) = mutation_li.first().map(|entry| entry.key.clone()) else {
      return false;
    };
    if txn.record_mutation_li(mutation_li, &primary).is_err() {
      return false;
    }
    if cpu::checkpoint().is_err() {
      return false;
    }
    match txn.commit().await {
      Ok(outcome) => {
        self.observe_commit_ts(outcome.commit_ts);
        true
      }
      Err(_) => false,
    }
  }

  /// Batch-loads commit stamps for a page of queued tasks at `ts`.
  pub(crate) async fn load_gc_stamp_map(
    &self,
    task_li: &[(Vec<u8>, GcTask)],
    ts: u64,
  ) -> Result<HashMap<(PhysDb, u64), GcCommitStamp>> {
    let mut key_li = Vec::with_capacity(task_li.len());
    let mut id_li = Vec::with_capacity(task_li.len());
    for (_, task) in task_li {
      let phys = task.phys_db()?;
      let version = task.version.get();
      let stamp_key = gc_commit_stamp_key(self.org_id, phys, version);
      self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
      key_li.push(stamp_key);
      id_li.push((phys, version));
    }
    if key_li.is_empty() {
      return Ok(HashMap::new());
    }
    let raw_li = self
      .view_get_raw(
        &View::Snapshot {
          ts,
          mode: ReadMode::Leader,
        },
        key_li,
      )
      .await?;
    let mut out = HashMap::with_capacity(id_li.len());
    for ((phys, version), raw) in id_li.into_iter().zip(raw_li) {
      if let Some(bytes) = raw {
        out.insert((phys, version), GcCommitStamp::decode(&bytes)?);
      }
    }
    Ok(out)
  }

  /// Reads one commit stamp at leader `ts`.
  pub(crate) async fn load_gc_stamp(
    &self,
    phys: PhysDb,
    version: u64,
  ) -> Result<Option<GcCommitStamp>> {
    let ts = self.backend.tso().await?;
    self.last_ts.set(ts);
    let stamp_key = gc_commit_stamp_key(self.org_id, phys, version);
    self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
    let raw = self
      .backend
      .get(GetReq {
        key_li: vec![stamp_key],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: Some("internal_valkey_gc".into()),
      })
      .await?
      .pop()
      .flatten();
    raw.map(|bytes| GcCommitStamp::decode(&bytes)).transpose()
  }

  /// Repairs a pending commit stamp during recovery by persisting the
  /// post-commit conservative TSO upper bound `obs_ts.max(lower_ts)` before
  /// physical deletion can evaluate it.
  pub(crate) async fn repair_gc_stamp_at(
    &self,
    obs_ts: u64,
    queue_key: &[u8],
    task: &GcTask,
    stamp: &GcCommitStamp,
  ) -> Result<GcRepairOutcome> {
    if stamp.is_finalized() {
      return Ok(GcRepairOutcome::Finalized {
        drop_ts: stamp.commit_ts.get(),
        queue_key_updated: false,
      });
    }
    let phys = task.phys_db()?;
    let version = task.version.get();
    let conservative_ts = obs_ts.max(stamp.lower_ts.get()).max(task.enqueued_ts.get());
    if conservative_ts == 0 {
      return Err(Error::CorruptMeta);
    }
    let stamp_key = gc_commit_stamp_key(self.org_id, phys, version);
    self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
    let mut txn = self.begin_standalone_txn().await?;
    let raw_li = txn
      .batch_get(&[stamp_key.clone(), queue_key.to_vec()])
      .await?;
    let Some(current_raw) = raw_li.first().and_then(Option::as_deref) else {
      return Ok(GcRepairOutcome::Gone);
    };
    let current = GcCommitStamp::decode(current_raw)?;
    if current.is_finalized() {
      return Ok(GcRepairOutcome::Finalized {
        drop_ts: current.commit_ts.get(),
        queue_key_updated: false,
      });
    }
    let repaired_ts = conservative_ts.max(current.lower_ts.get());
    let next_stamp = GcCommitStamp::finalized(current.lower_ts.get(), repaired_ts, repaired_ts);
    let mut mutation_li = Vec::with_capacity(3);
    mutation_li.push(MutationEntry::put(&stamp_key, &next_stamp.encode()));
    let next_gc_key = gc_key(self.org_id, phys, repaired_ts, version);
    let mut queue_key_updated = false;
    if raw_li.get(1).and_then(Option::as_deref).is_some() {
      if next_gc_key.as_slice() != queue_key {
        mutation_li.push(MutationEntry::delete(queue_key));
        queue_key_updated = true;
      }
      let next_task = GcTask::new(self.org_id, phys, version, repaired_ts);
      mutation_li.push(MutationEntry::put(&next_gc_key, &next_task.encode()));
    }
    self.validate_mutation_li(&mutation_li)?;
    let primary = mutation_li
      .first()
      .map(|entry| entry.key.clone())
      .ok_or(Error::CorruptMeta)?;
    txn.record_mutation_li(mutation_li, &primary)?;
    cpu::checkpoint()?;
    match txn.commit().await {
      Ok(outcome) => {
        self.observe_commit_ts(outcome.commit_ts);
        Ok(GcRepairOutcome::Finalized {
          drop_ts: repaired_ts,
          queue_key_updated,
        })
      }
      Err(err) if err.is_retryable() => Ok(GcRepairOutcome::Retry),
      Err(err) => Err(Error::from(err)),
    }
  }

  /// Deletes one queued GC task and its companion commit stamp, if present.
  pub(crate) async fn delete_task_and_stamp(
    &self,
    queue_key: &[u8],
    phys: PhysDb,
    version: u64,
  ) -> Result<()> {
    let stamp_key = gc_commit_stamp_key(self.org_id, phys, version);
    self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
    self
      .commit(vec![
        MutationEntry::delete(queue_key),
        MutationEntry::delete(&stamp_key),
      ])
      .await
  }

  /// Deletes a slice of completed rotation GC task keys and their stamps.
  ///
  /// Each timestamp is the queue key timestamp currently stored in the
  /// matching commit stamp, which may differ from the rotation's original
  /// enqueue stamp after a background stamp repair re-indexed the row.
  pub(crate) async fn delete_rotation_task_li(&self, item_li: &[(PhysDb, u64)]) -> Result<()> {
    if item_li.is_empty() {
      return Ok(());
    }
    let mut mutation_li = Vec::with_capacity(item_li.len() * 2);
    for &(phys, queue_ts) in item_li {
      mutation_li.push(MutationEntry::delete(&gc_key(
        self.org_id,
        phys,
        queue_ts,
        0,
      )));
      let stamp_key = gc_commit_stamp_key(self.org_id, phys, 0);
      self.keyspace.guard_system_key(self.org_id, &stamp_key)?;
      mutation_li.push(MutationEntry::delete(&stamp_key));
    }
    self.commit(mutation_li).await
  }
}

/// Finalised drop bound and current queue key timestamp of one sync rotation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SyncDropStamp {
  /// Commit-bound TSO physical destruction must wait for.
  pub(crate) drop_ts: u64,
  /// Timestamp component of the `SYS_VALKEY_GC` key currently stored.
  pub(crate) queue_ts: u64,
}

/// Checks whether a standalone rotation task row may be destroyed synchronously.
pub(crate) async fn ensure_sync_stamp_finalised<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  phys: PhysDb,
  enqueued_ts: u64,
) -> Result<Option<SyncDropStamp>> {
  let Some(stamp) = store.load_gc_stamp(phys, 0).await? else {
    return Ok(Some(SyncDropStamp {
      drop_ts: enqueued_ts,
      queue_ts: enqueued_ts,
    }));
  };
  if stamp.is_finalized() {
    let drop_ts = stamp.commit_ts.get().max(enqueued_ts);
    let queue_ts = match stamp.queue_ts.get() {
      0 => drop_ts,
      queue_ts => queue_ts,
    };
    Ok(Some(SyncDropStamp { drop_ts, queue_ts }))
  } else {
    Ok(None)
  }
}
