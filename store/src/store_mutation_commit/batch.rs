//! Streaming page flushes, `MULTI`/`EXEC` commits and raw internal commits.

use core::mem::take;

use anydb_base::cpu;
use anydb_kv::{KvClient, MutOp, MutationEntry, TiKvTxn, TxnPhase};

use crate::{
  Error, Result, ValkeyStore,
  memory::{MemCommitMode, MemMut},
  multi_txn::{MultiTxnBatch, multi_txn_start_ts, pick_primary_key, with_active_batch},
  store_mutation::CommitScope,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Validates and flushes one bounded batch into an unpublished stream version.
  ///
  /// Shared by every streaming writer so a page and a bitmap window use the
  /// same validation, primary-key recording and pipelined flush sequence.
  pub(crate) async fn stream_flush_batch(
    &self,
    txn: &mut TiKvTxn<B>,
    meta_key: &[u8],
    mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    let mut written = false;
    self
      .stream_flush_batch_tracked(txn, meta_key, mutation_li, &mut written)
      .await
  }

  /// Flushes one bounded batch and records when the transaction may have
  /// written rows of its unpublished version.
  pub(crate) async fn stream_flush_batch_tracked(
    &self,
    txn: &mut TiKvTxn<B>,
    meta_key: &[u8],
    mutation_li: Vec<MutationEntry>,
    written: &mut bool,
  ) -> Result<()> {
    if mutation_li.is_empty() {
      return Ok(());
    }
    self.validate_mutation_li(&mutation_li)?;
    let start_ts = txn.start_ts();
    let summary = mutation_li
      .iter()
      .filter(|entry| matches!(entry.op, MutOp::Put | MutOp::Delete))
      .map(|entry| MemMut {
        key: entry.key.clone(),
        op: entry.op,
        value_len: entry.value.len(),
        meta_version: None,
        meta_owns_external: false,
        meta_stream: false,
      })
      .collect::<Vec<_>>();
    txn
      .record_mutation_li(mutation_li, meta_key)
      .map_err(Error::from)?;
    *written = true;
    if multi_txn_start_ts::<B>() == Some(txn.start_ts()) {
      let _ = with_active_batch::<B, ()>(MultiTxnBatch::note_mutations);
    }
    txn.flush_chunk().await.map_err(Error::from)?;
    self.record_flushed_mem_li(start_ts, summary);
    Ok(())
  }

  /// Commits one accumulated `MULTI`/`EXEC` batch together with `WATCH` shared locks.
  pub async fn commit_multi_txn(
    &self,
    mut batch: MultiTxnBatch<B>,
    shared_lock_li: Vec<Vec<u8>>,
  ) -> Result<u64> {
    if batch.is_aborted() || !batch.has_mutations() {
      return Ok(0);
    }
    let Some(mut txn) = batch.take_txn() else {
      return Err(Error::CorruptMeta);
    };
    let start_ts = txn.start_ts();
    if !batch.deferred_precommit_li.is_empty() {
      let mut extra = take(&mut batch.deferred_precommit_li);
      if let Err(err) = self.patch_meta_seq_li(start_ts, &mut extra) {
        self.clear_meta_state(start_ts);
        return Err(err);
      }
      self.clear_meta_state(start_ts);
      self.validate_mutation_li(&extra)?;
      let staged = self.prepare_gc_stamps(start_ts, &mut extra)?;
      batch.staged_gc_li.extend(staged);
      if let Some(primary) = pick_primary_key(&extra) {
        txn.record_mutation_li(extra, &primary)?;
      }
    }
    if !shared_lock_li.is_empty() {
      let guard_li: Vec<MutationEntry> = shared_lock_li
        .into_iter()
        .map(|key| {
          let mut entry = MutationEntry::lock(&key);
          entry.op = MutOp::SharedLock;
          entry
        })
        .collect();
      if let Some(primary) = guard_li.first().map(|entry| entry.key.clone()) {
        txn.record_mutation_li(guard_li, &primary)?;
      }
    }
    if let Err(err) = self
      .account_memory_commit(&mut txn, MemCommitMode::Live)
      .await
    {
      self.clear_usage_pending(start_ts);
      return Err(err);
    }
    if let Err(err) = cpu::checkpoint() {
      self.clear_usage_pending(start_ts);
      return Err(Error::from(err));
    }
    let commit_ts = match txn.commit_in_place().await {
      Ok(outcome) => outcome.commit_ts,
      Err(err) => {
        let error = Error::from(err);
        match txn.state().phase() {
          TxnPhase::Committed { commit_ts } => commit_ts,
          _ => {
            self.clear_usage_pending(start_ts);
            return Err(error);
          }
        }
      }
    };
    self.commit_usage_pending(start_ts, commit_ts);
    let scope = CommitScope {
      fence_li: &[],
      write_db_li: &batch.write_db_li,
    };
    let outcome = self
      .finalise_commit_outcome(
        &scope,
        &batch.staged_gc_li,
        &batch.lease_li,
        Vec::new(),
        commit_ts,
      )
      .await;
    for target in batch.flush_target_li {
      self
        .flush_expire_target_after_commit(target.expire_hook.as_ref(), &target.flush_li)
        .await;
    }
    for (handle, event_li) in take(&mut batch.notify_batch_li) {
      self.emit_notify_events_with(&handle, event_li);
    }
    if outcome.lease_expired {
      return Err(Error::CommittedLeaseExpired);
    }
    Ok(commit_ts)
  }

  /// Commits one internal batch that writes the map or GC rows itself.
  ///
  /// Rotation and GC tasks are the only writers allowed to skip the user-data
  /// fence: they read and rewrite the map row with their own CAS loop.
  pub(crate) async fn commit_raw(
    &self,
    mut txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    if mutation_li.is_empty() {
      return Ok(());
    }
    self.validate_mutation_li(&mutation_li)?;
    let staged_li = self.prepare_gc_stamps(txn.start_ts(), &mut mutation_li)?;
    let primary = mutation_li
      .first()
      .map(|entry| entry.key.clone())
      .ok_or(Error::CorruptMeta)?;
    txn
      .record_mutation_li(mutation_li, &primary)
      .map_err(Error::from)?;
    cpu::checkpoint().map_err(Error::from)?;
    let outcome = txn.commit().await.map_err(Error::from)?;
    self.observe_commit_ts(outcome.commit_ts);
    self
      .finalise_gc_after_commit(&staged_li, outcome.commit_ts)
      .await;
    Ok(())
  }

  /// Commits one mutation batch without a preceding transaction read.
  pub(crate) async fn commit(&self, mutation_li: Vec<MutationEntry>) -> Result<()> {
    if mutation_li.is_empty() {
      return Ok(());
    }
    let txn = self.begin_txn().await?;
    self.commit_raw(txn, mutation_li).await
  }
}
