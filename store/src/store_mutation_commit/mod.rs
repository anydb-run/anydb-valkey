//! Fenced commit path and post-commit follow-up shared by container commands.
//!
//! The data and secondary-index mutations of a container command commit at one
//! timestamp. This module owns the fenced commit attempt, its three-state
//! resolution, and the post-commit finalisation, lease validation and warning
//! steps.

mod batch;
mod finalise;
mod reclaim;

use core::result::Result as CoreResult;

use anydb_base::{DatabaseId, cpu};
use anydb_kv::{KvClient, MutOp, MutationEntry, TiKvTxn, TxnPhase};

use crate::{
  DbFence, Error, NoHook, Result, TxnHook, ValkeyStore, ValkeyType, decode_meta_with_seq,
  encode_meta_with_seq,
  key::parse_meta_key,
  memory::MemCommitMode,
  multi_txn::{
    MultiFlushTarget, drain_deferred_precommit, multi_txn_active, multi_txn_start_ts,
    pick_primary_key, restore_active_txn, with_active_batch,
  },
  store_mutation::{CommitResolution, CommitScope, FencedCommitOutcome},
};

/// Compensation attempts of one failed post-commit hook flush.
const AFTER_COMMIT_RETRY_CNT: u32 = 1;
/// Warning label of a failed post-commit hook flush.
const WARN_AFTER_COMMIT: &str = "after_commit";
/// Warning label of an unfinalised GC commit stamp.
const WARN_GC_FINALISE: &str = "gc_finalise";
/// Warning label of a commit outside the database-map lease window.
const WARN_LEASE_EXPIRED: &str = "lease_expired";

/// Hook and accounting mode carried by one fenced commit attempt.
struct FencedCommitRun<'a, H> {
  hook: &'a H,
  mem_mode: MemCommitMode,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Commits one fenced pre-commit page without publishing a session write timestamp.
  ///
  /// A page whose lease expires after landing is not yet visible through any
  /// metadata row, so it reports [`Error::PrecommitLeaseExpired`] instead of the
  /// committed-write lease error.
  pub(crate) async fn finish_txn_fenced_precommit(
    &self,
    fence_li: &[DbFence],
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    if multi_txn_active::<B>() {
      let mut li = mutation_li;
      self.patch_meta_seq_li(txn.start_ts(), &mut li)?;
      if multi_txn_start_ts::<B>() == Some(txn.start_ts()) {
        let _ = restore_active_txn(txn);
      }
      if !li.is_empty() {
        let _ = with_active_batch::<B, ()>(|batch| {
          batch.deferred_precommit_li.extend(li);
        });
      }
      return Ok(());
    }
    if mutation_li.is_empty() {
      return Ok(());
    }
    let outcome = self
      .commit_txn_fenced_inner(
        CommitScope {
          fence_li,
          write_db_li: &[],
        },
        txn,
        mutation_li,
        &[],
        FencedCommitRun {
          hook: &NoHook,
          mem_mode: MemCommitMode::Precommit,
        },
      )
      .await
      .into_result()?;
    if outcome.lease_expired {
      return Err(Error::PrecommitLeaseExpired);
    }
    Ok(())
  }

  /// Commits one fenced mutation batch after running `hook` in `txn`.
  pub(crate) async fn finish_txn_fenced_with_hook<H>(
    &self,
    fence_li: &[DbFence],
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CoreResult<(), H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    let in_multi = multi_txn_start_ts::<B>() == Some(txn.start_ts());
    let has_deferred = in_multi
      && with_active_batch::<B, bool>(|batch| !batch.deferred_precommit_li.is_empty())
        .unwrap_or(false);
    // An empty batch stages no data and never reaches the hook, so a hook
    // failure must not be reported for a command that changed nothing.
    if mutation_li.is_empty() && !has_deferred {
      if in_multi {
        let _ = restore_active_txn(txn);
      } else {
        self.clear_meta_state(txn.start_ts());
      }
      return Ok(());
    }
    let outcome =
      Box::pin(self.commit_txn_fenced_with_hook(fence_li, txn, mutation_li, key_li, hook)).await?;
    if !in_multi {
      self.flush_after_commit(hook, &outcome.flush_li).await;
    }
    if outcome.lease_expired {
      return Err(Error::CommittedLeaseExpired.into());
    }
    Ok(())
  }

  /// Finishes a published commit whose metadata is already durable.
  ///
  /// The post-commit flush never fails the write. A commit outside the lease
  /// window is reported as [`Error::CommittedLeaseExpired`] after the flush,
  /// so the caller never reclaims the published version or replays the
  /// command as a pre-commit conflict.
  pub(crate) async fn finish_published_commit<H>(
    &self,
    hook: &H,
    outcome: FencedCommitOutcome,
  ) -> Result<()>
  where
    H: TxnHook<B>,
  {
    self.flush_after_commit(hook, &outcome.flush_li).await;
    if outcome.lease_expired {
      return Err(Error::CommittedLeaseExpired);
    }
    Ok(())
  }

  /// Publishes one streamed container version and resolves failed commits.
  ///
  /// The unpublished target rows are reclaimed only when the commit provably
  /// did not land. An unknown commit outcome keeps the rows so a possibly
  /// published version is never deleted by this caller. A not-committed or
  /// unknown hook error is converted directly to `E` so a custom hook error
  /// variant is preserved; `Into<Error>` is only needed to fold the original
  /// hook error into [`Error::Cleanup`] when reclaiming the version fails.
  pub(crate) async fn commit_published_version<H, E>(
    &self,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    version: u64,
    hook: &H,
  ) -> CoreResult<(), E>
  where
    H: TxnHook<B>,
    H::Error: From<Error> + Into<Error>,
    E: From<Error> + From<H::Error>,
  {
    match self
      .commit_txn_fenced_with_hook_state(&[self.bound_fence()], txn, mutation_li, key_li, hook)
      .await
    {
      CommitResolution::Committed(outcome) => {
        self.finish_published_commit(hook, outcome).await?;
        Ok(())
      }
      CommitResolution::NotCommitted(err) => {
        match self.reclaim_unpublished_version(version).await {
          Ok(()) => Err(E::from(err)),
          Err(cleanup) => {
            let original: Error = err.into();
            Err(E::from(Error::Cleanup {
              original: Box::new(original),
              cleanup: Box::new(cleanup),
            }))
          }
        }
      }
      CommitResolution::Unknown(err) => Err(E::from(err)),
    }
  }

  /// Commits one fenced mutation batch after running `hook` in the same
  /// transaction, returning the indexes to flush once the commit succeeded.
  ///
  /// The post-commit flush is deliberately a separate step: a caller that must
  /// reclaim pre-committed rows on failure has to know whether the batch
  /// reached the store before it queues that reclaimed version for GC.
  pub(crate) async fn commit_txn_fenced_with_hook<H>(
    &self,
    fence_li: &[DbFence],
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CoreResult<FencedCommitOutcome, H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    self
      .commit_txn_fenced_with_hook_state(fence_li, txn, mutation_li, key_li, hook)
      .await
      .into_result()
  }

  /// Commits one fenced mutation batch and reports whether a failure may have
  /// published the batch.
  pub(crate) async fn commit_txn_fenced_with_hook_state<H>(
    &self,
    fence_li: &[DbFence],
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CommitResolution<H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    let db_li: Vec<DatabaseId> = if fence_li.is_empty() {
      vec![self.db_id]
    } else {
      fence_li
        .iter()
        .map(|fence| DatabaseId::new(fence.logical_db_id))
        .collect()
    };
    Box::pin(self.commit_txn_fenced_inner(
      CommitScope {
        fence_li,
        write_db_li: &db_li,
      },
      txn,
      mutation_li,
      key_li,
      FencedCommitRun {
        hook,
        mem_mode: MemCommitMode::Live,
      },
    ))
    .await
  }

  /// Commits one fenced mutation batch and attributes its timestamp to `scope.write_db_li`.
  pub(crate) async fn commit_txn_fenced_for_db<H>(
    &self,
    scope: CommitScope<'_>,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CoreResult<FencedCommitOutcome, H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    self
      .commit_txn_fenced_for_db_state(scope, txn, mutation_li, key_li, hook)
      .await
      .into_result()
  }

  /// Commits one fenced batch in an explicit database and reports whether a
  /// failure may have published the batch.
  pub(crate) async fn commit_txn_fenced_for_db_state<H>(
    &self,
    scope: CommitScope<'_>,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    hook: &H,
  ) -> CommitResolution<H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    self
      .commit_txn_fenced_inner(
        scope,
        txn,
        mutation_li,
        key_li,
        FencedCommitRun {
          hook,
          mem_mode: MemCommitMode::Live,
        },
      )
      .await
  }

  /// Shared fenced commit path with explicit write-attribution databases.
  async fn commit_txn_fenced_inner<H>(
    &self,
    scope: CommitScope<'_>,
    mut txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
    key_li: &[&[u8]],
    run: FencedCommitRun<'_, H>,
  ) -> CommitResolution<H::Error>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
  {
    let FencedCommitRun { hook, mem_mode } = run;
    let start_ts = txn.start_ts();
    let in_multi = multi_txn_start_ts::<B>() == Some(start_ts);
    let mut deferred = if in_multi {
      drain_deferred_precommit::<B>()
    } else {
      Vec::new()
    };
    if !deferred.is_empty() {
      deferred.extend(mutation_li);
      mutation_li = deferred;
    }
    if mutation_li.is_empty() {
      if in_multi {
        let _ = restore_active_txn(txn);
      } else {
        self.clear_meta_state(start_ts);
      }
      return CommitResolution::Committed(FencedCommitOutcome::empty());
    }
    if let Err(error) = self.patch_meta_seq_li(start_ts, &mut mutation_li) {
      if !in_multi {
        self.clear_meta_state(start_ts);
      }
      return CommitResolution::NotCommitted(H::Error::from(error));
    }
    if let Err(error) = self.validate_mutation_li(&mutation_li) {
      if !in_multi {
        self.clear_meta_state(start_ts);
      }
      return CommitResolution::NotCommitted(H::Error::from(error));
    }
    let lease_li = match self
      .fence_db_map(&txn, scope.fence_li, &mut mutation_li)
      .await
    {
      Ok(lease_li) => lease_li,
      Err(error) => {
        if !in_multi {
          self.clear_meta_state(start_ts);
        }
        return CommitResolution::NotCommitted(H::Error::from(error));
      }
    };
    let staged_li = match self.prepare_gc_stamps(start_ts, &mut mutation_li) {
      Ok(staged_li) => staged_li,
      Err(error) => {
        if !in_multi {
          self.clear_meta_state(start_ts);
        }
        return CommitResolution::NotCommitted(H::Error::from(error));
      }
    };
    let dropped_search = if hook.is_noop() && self.expire_hook.borrow().is_some() {
      self.dropped_search_key_li(start_ts, &mutation_li)
    } else {
      Vec::new()
    };
    let notify_batch = self.collect_notify_event_li(start_ts, &mutation_li, mem_mode);
    let Some(primary) = pick_primary_key(&mutation_li) else {
      if in_multi {
        let _ = restore_active_txn(txn);
      } else {
        self.clear_meta_state(start_ts);
      }
      return CommitResolution::Committed(FencedCommitOutcome::empty());
    };
    if let Err(error) = txn.record_mutation_li(mutation_li, &primary) {
      if !in_multi {
        self.clear_meta_state(start_ts);
      }
      return CommitResolution::NotCommitted(H::Error::from(Error::from(error)));
    }
    let mut flush_li = match hook.attach(&mut txn, key_li).await {
      Ok(flush_li) => flush_li,
      Err(error) => {
        if !in_multi {
          self.clear_meta_state(start_ts);
        }
        return CommitResolution::NotCommitted(error);
      }
    };
    let expire_hook = self.expire_hook.borrow().clone();
    if !dropped_search.is_empty()
      && let Some(expire_hook) = expire_hook
    {
      let refs: Vec<&[u8]> = dropped_search.iter().map(Vec::as_slice).collect();
      match (expire_hook.attach)(&mut txn, &refs).await {
        Ok(extra_flush) => flush_li.extend(extra_flush),
        Err(error) => {
          if !in_multi {
            self.clear_meta_state(start_ts);
          }
          return CommitResolution::NotCommitted(H::Error::from(error));
        }
      }
    }
    if !in_multi && let Err(error) = self.account_memory_commit(&mut txn, mem_mode).await {
      self.clear_meta_state(start_ts);
      return CommitResolution::NotCommitted(H::Error::from(error));
    }
    if in_multi {
      let expire_hook = self.expire_hook.borrow().clone();
      let write_db_li = scope.write_db_li.to_vec();
      let _ = with_active_batch::<B, ()>(|batch| {
        batch.note_mutations();
        batch.staged_gc_li.extend(staged_li);
        batch.lease_li.extend(lease_li);
        if let Some((handle, event_li)) = notify_batch {
          batch.notify_batch_li.push((handle, event_li));
        }
        for db_id in write_db_li {
          if !batch.write_db_li.contains(&db_id) {
            batch.write_db_li.push(db_id);
          }
        }
        if !flush_li.is_empty() {
          batch.flush_target_li.push(MultiFlushTarget {
            expire_hook,
            flush_li,
          });
        }
      });
      let _ = restore_active_txn(txn);
      return CommitResolution::Committed(FencedCommitOutcome::empty());
    }
    self.clear_meta_state(start_ts);
    if let Err(error) = cpu::checkpoint() {
      self.clear_usage_pending(start_ts);
      return CommitResolution::NotCommitted(H::Error::from(Error::from(error)));
    }
    let outcome = match txn.commit_in_place().await {
      Ok(outcome) => outcome,
      Err(err) => {
        let error = H::Error::from(Error::from(err));
        return match txn.state().phase() {
          TxnPhase::Committed { commit_ts } => {
            self.commit_usage_pending(start_ts, commit_ts);
            let outcome = self
              .finalise_commit_outcome(&scope, &staged_li, &lease_li, flush_li, commit_ts)
              .await;
            self.emit_notify_events(notify_batch);
            CommitResolution::Committed(outcome)
          }
          TxnPhase::Active { .. } | TxnPhase::RolledBack => {
            self.clear_usage_pending(start_ts);
            CommitResolution::NotCommitted(error)
          }
          TxnPhase::CommitAttempted { .. } | TxnPhase::Undetermined => {
            self.clear_usage_pending(start_ts);
            CommitResolution::Unknown(error)
          }
        };
      }
    };
    self.commit_usage_pending(start_ts, outcome.commit_ts);
    // The commit already landed, but a commit timestamp outside the lease
    // window may have written into a range a concurrent rotation retired.
    // Return a committed outcome with the lease flag instead of a pre-commit
    // fence error, so the caller never replays or reclaims the write.
    let outcome = self
      .finalise_commit_outcome(&scope, &staged_li, &lease_li, flush_li, outcome.commit_ts)
      .await;
    self.emit_notify_events(notify_batch);
    CommitResolution::Committed(outcome)
  }

  /// Advances `mod_seq` on metadata `Put` entries that encoded `reserved == 0`.
  pub(crate) fn patch_meta_seq_li(
    &self,
    start_ts: u64,
    mutation_li: &mut [MutationEntry],
  ) -> Result<()> {
    for entry in mutation_li {
      if entry.op != MutOp::Put || parse_meta_key(&entry.key).is_none() {
        continue;
      }
      let (meta, seq) = decode_meta_with_seq(&entry.value)?;
      let is_search = matches!(meta.kind, ValkeyType::Hash | ValkeyType::Json);
      if seq == 0 {
        let old_seq = self.recorded_meta_seq(start_ts, &entry.key);
        let next_seq = if old_seq == u32::MAX { 1 } else { old_seq + 1 };
        entry.value = encode_meta_with_seq(&meta, next_seq)?;
        self.record_meta_state(start_ts, entry.key.clone(), next_seq, is_search, None);
      } else {
        self.record_meta_state(start_ts, entry.key.clone(), seq, is_search, None);
      }
    }
    Ok(())
  }
}
