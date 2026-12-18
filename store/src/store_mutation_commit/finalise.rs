//! Post-commit flushing, accounting finalisation and keyspace notifications.

use std::rc::Rc;

use anydb_kv::{KvClient, MutationEntry};

use super::{AFTER_COMMIT_RETRY_CNT, WARN_AFTER_COMMIT, WARN_GC_FINALISE, WARN_LEASE_EXPIRED};
use crate::{
  DbMapLease, Error, TxnHook, ValkeyStore,
  gc::ExpireHookBox,
  gc_stamp::StagedGcTask,
  memory::MemCommitMode,
  notify::{NotifyBatch, NotifyEvent, NotifyHandle, collect_events, current_notify_mode},
  store_mutation::{CommitScope, FencedCommitOutcome},
  write_commit::record_write_commit,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Runs the post-commit hook flush without turning a committed write into
  /// an error.
  ///
  /// The data and index rows are already durable. A failed flush leaves its
  /// compensation pending in the hook, so this records an observable warning
  /// and retries once; the hook retries its pending list on the next flush.
  pub(crate) async fn flush_after_commit<H>(&self, hook: &H, flush_li: &[Box<str>])
  where
    H: TxnHook<B>,
  {
    if hook.is_noop() {
      let expire_hook = self.expire_hook.borrow().clone();
      self
        .flush_expire_target_after_commit(expire_hook.as_ref(), flush_li)
        .await;
      return;
    }
    let mut retry = 0_u32;
    loop {
      match hook.after_commit(flush_li).await {
        Ok(()) => return,
        Err(err) => {
          let pending = hook.pending_name_li(&err);
          let warn_li: &[Box<str>] = if pending.is_empty() {
            flush_li
          } else {
            &pending
          };
          self.record_commit_warning(WARN_AFTER_COMMIT, warn_li);
          if retry >= AFTER_COMMIT_RETRY_CNT {
            return;
          }
          retry = retry.saturating_add(1);
        }
      }
    }
  }

  /// Flushes post-commit index merges for one captured database expire hook.
  pub(super) async fn flush_expire_target_after_commit(
    &self,
    hook: Option<&Rc<ExpireHookBox<B>>>,
    flush_li: &[Box<str>],
  ) {
    if flush_li.is_empty() {
      return;
    }
    let Some(hook) = hook else {
      self.record_commit_warning(WARN_AFTER_COMMIT, flush_li);
      return;
    };
    let mut retry = 0_u32;
    loop {
      match (hook.after_commit)(flush_li).await {
        Ok(()) => return,
        Err(err) => {
          let warn_li: Vec<Box<str>> = match err {
            Error::IndexPending { name_li, .. } if !name_li.is_empty() => name_li,
            _ => flush_li.to_vec(),
          };
          self.record_commit_warning(WARN_AFTER_COMMIT, &warn_li);
          if retry >= AFTER_COMMIT_RETRY_CNT {
            return;
          }
          retry = retry.saturating_add(1);
        }
      }
    }
  }

  /// Finalises the GC commit stamps of one committed batch.
  pub(super) async fn finalise_gc_after_commit(&self, staged_li: &[StagedGcTask], commit_ts: u64) {
    let finalised = self.finalise_gc_commit_li(staged_li, commit_ts).await;
    if !finalised && !staged_li.is_empty() {
      self.record_commit_warning(WARN_GC_FINALISE, &[]);
    }
  }

  /// Runs the post-commit steps shared by every committed batch.
  ///
  /// Observes the commit timestamp, attributes the write, finalises staged GC
  /// commit stamps and reports whether the commit landed outside the
  /// database-map lease window.
  pub(super) async fn finalise_commit_outcome(
    &self,
    scope: &CommitScope<'_>,
    staged_li: &[StagedGcTask],
    lease_li: &[DbMapLease],
    flush_li: Vec<Box<str>>,
    commit_ts: u64,
  ) -> FencedCommitOutcome {
    self.observe_commit_ts(commit_ts);
    for &db_id in scope.write_db_li {
      record_write_commit(self.org_id, db_id, commit_ts);
    }
    self.finalise_gc_after_commit(staged_li, commit_ts).await;
    let mut lease_expired = false;
    for lease in lease_li {
      if !lease.covers(lease.logical_db_id, lease.entry, commit_ts) {
        lease_expired = true;
      }
    }
    if lease_expired {
      self.record_commit_warning(WARN_LEASE_EXPIRED, &flush_li);
    }
    FencedCommitOutcome {
      flush_li,
      lease_expired,
    }
  }

  /// Collects keyspace events of one committed mutation batch.
  pub(super) fn collect_notify_event_li(
    &self,
    start_ts: u64,
    mutation_li: &[MutationEntry],
    mem_mode: MemCommitMode,
  ) -> Option<(NotifyHandle, Vec<NotifyEvent>)> {
    if mem_mode != MemCommitMode::Live {
      return None;
    }
    let flags = self.notify.flags();
    if !flags.has_output() {
      return None;
    }
    let handle = self.notify.clone();
    let mode = current_notify_mode()?;
    let event_li = collect_events(self.org_id, mutation_li, flags, mode, |meta_key| {
      self.observed_meta_present(start_ts, meta_key)
    });
    (!event_li.is_empty()).then_some((handle, event_li))
  }

  /// Delivers one committed batch of keyspace events to its installed sink.
  pub(super) fn emit_notify_events(&self, batch: Option<(NotifyHandle, Vec<NotifyEvent>)>) {
    if let Some((handle, event_li)) = batch {
      self.emit_notify_events_with(&handle, event_li);
    }
  }

  /// Delivers one committed batch of keyspace events to an explicit handle.
  pub(super) fn emit_notify_events_with(&self, handle: &NotifyHandle, event_li: Vec<NotifyEvent>) {
    if event_li.is_empty() {
      return;
    }
    let sink = handle.sink.borrow().clone();
    let Some(sink) = sink else {
      return;
    };
    sink(&NotifyBatch {
      org_id: self.org_id,
      db_id: self.db_id,
      event_li,
    });
  }
}
