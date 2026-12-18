//! Multi-command atomic transaction scope for `MULTI`/`EXEC`.
//!
//! Commands executing inside `EXEC` share one [`TiKvTxn`] through a
//! poll-scoped thread-local handle. Data writes, secondary-index rows, and
//! `WATCH` conflict guards accumulate in the shared transaction and commit once
//! at the end of `EXEC`, eliminating per-command TOCTOU windows and partial
//! commits.

use core::{
  any::Any,
  cell::RefCell,
  future::Future,
  mem::{replace, take},
  pin::Pin,
  task::{Context, Poll},
};
use std::rc::Rc;

use anydb_base::DatabaseId;
use anydb_kv::{KvClient, MutOp, MutationEntry, TiKvTxn};
use ihash::{HashMap, HashMapExt};

use crate::{DbMapLease, NotifyEvent, NotifyHandle, gc::ExpireHookBox, gc_stamp::StagedGcTask};

thread_local! {
  static MULTI_TXN_CELL: RefCell<Option<Rc<dyn Any>>> = const { RefCell::new(None) };
}

/// Post-commit vector-index flushes queued inside one `MULTI`/`EXEC` transaction.
pub(crate) struct MultiFlushTarget<B: KvClient + 'static> {
  pub(crate) expire_hook: Option<Rc<ExpireHookBox<B>>>,
  pub(crate) flush_li: Vec<Box<str>>,
}

/// Cached per-transaction metadata sequence and pre-mutation external Hash version.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct MetaSeqEntry {
  pub(crate) seq: u32,
  pub(crate) is_search: bool,
  pub(crate) ext_hash_version: Option<Option<u64>>,
}

/// Shared state of one active `MULTI`/`EXEC` transaction.
pub struct MultiTxnBatch<B: KvClient + 'static> {
  pub(crate) txn: Option<TiKvTxn<B>>,
  pub(crate) primary_start_ts: u64,
  pub(crate) used_start_ts_version: bool,
  pub(crate) has_mutations: bool,
  pub(crate) aborted: bool,
  pub(crate) deferred_precommit_li: Vec<MutationEntry>,
  pub(crate) meta_seq_map: HashMap<Vec<u8>, MetaSeqEntry>,
  pub(crate) expired_search_li: Vec<Vec<u8>>,
  pub(crate) staged_gc_li: Vec<StagedGcTask>,
  pub(crate) lease_li: Vec<DbMapLease>,
  pub(crate) write_db_li: Vec<DatabaseId>,
  pub(crate) flush_target_li: Vec<MultiFlushTarget<B>>,
  pub(crate) notify_batch_li: Vec<(NotifyHandle, Vec<NotifyEvent>)>,
}

impl<B: KvClient + 'static> MultiTxnBatch<B> {
  /// Wraps one freshly opened optimistic transaction for `EXEC`.
  pub(crate) fn new(txn: TiKvTxn<B>) -> Self {
    let primary_start_ts = txn.start_ts();
    Self {
      txn: Some(txn),
      primary_start_ts,
      used_start_ts_version: false,
      has_mutations: false,
      aborted: false,
      deferred_precommit_li: Vec::new(),
      meta_seq_map: HashMap::new(),
      expired_search_li: Vec::new(),
      staged_gc_li: Vec::new(),
      lease_li: Vec::new(),
      write_db_li: Vec::new(),
      flush_target_li: Vec::new(),
      notify_batch_li: Vec::new(),
    }
  }

  /// Empty placeholder used only when extracting a completed batch.
  fn empty() -> Self {
    Self {
      txn: None,
      primary_start_ts: 0,
      used_start_ts_version: true,
      has_mutations: false,
      aborted: true,
      deferred_precommit_li: Vec::new(),
      meta_seq_map: HashMap::new(),
      expired_search_li: Vec::new(),
      staged_gc_li: Vec::new(),
      lease_li: Vec::new(),
      write_db_li: Vec::new(),
      flush_target_li: Vec::new(),
      notify_batch_li: Vec::new(),
    }
  }

  /// Marks this batch as having committed real mutations into `txn`.
  pub(crate) fn note_mutations(&mut self) {
    self.has_mutations = true;
  }

  /// Takes the open transaction if it is still intact.
  pub fn take_txn(&mut self) -> Option<TiKvTxn<B>> {
    self.txn.take()
  }

  /// Returns whether any mutation was staged or pre-committed in this batch.
  #[must_use]
  pub fn has_mutations(&self) -> bool {
    self.has_mutations || !self.deferred_precommit_li.is_empty()
  }

  /// Returns whether an earlier command dropped or aborted the shared transaction.
  #[must_use]
  pub fn is_aborted(&self) -> bool {
    self.aborted || self.txn.is_none()
  }

  /// Logical databases written inside this batch.
  #[must_use]
  pub fn write_db_li(&self) -> &[DatabaseId] {
    &self.write_db_li
  }

  /// Marks this batch aborted so subsequent commands cannot commit on a fresh txn.
  pub fn mark_aborted(&mut self) {
    self.aborted = true;
    self.txn = None;
    self.deferred_precommit_li.clear();
    self.staged_gc_li.clear();
    self.flush_target_li.clear();
    self.notify_batch_li.clear();
  }
}

/// Restores the outer thread-local active transaction slot when leaving a poll.
struct ActiveSlotGuard {
  prev: Option<Rc<dyn Any>>,
}

impl ActiveSlotGuard {
  fn enter(next: Rc<dyn Any>) -> Self {
    let prev = MULTI_TXN_CELL.with(|cell| cell.borrow_mut().replace(next));
    Self { prev }
  }
}

impl Drop for ActiveSlotGuard {
  fn drop(&mut self) {
    let prev = self.prev.take();
    MULTI_TXN_CELL.with(|cell| {
      *cell.borrow_mut() = prev;
    });
  }
}

/// Future wrapper keeping `batch` installed during every poll of `fut`.
pub struct MultiTxnFuture<B: KvClient + 'static, F> {
  batch: Rc<RefCell<MultiTxnBatch<B>>>,
  fut: Pin<Box<F>>,
}

impl<B: KvClient + 'static, F: Future> Future for MultiTxnFuture<B, F> {
  type Output = (F::Output, MultiTxnBatch<B>);

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let handle: Rc<dyn Any> = Rc::clone(&self.batch) as Rc<dyn Any>;
    let _guard = ActiveSlotGuard::enter(handle);
    match self.fut.as_mut().poll(cx) {
      Poll::Pending => Poll::Pending,
      Poll::Ready(out) => {
        let extracted = replace(&mut *self.batch.borrow_mut(), MultiTxnBatch::empty());
        Poll::Ready((out, extracted))
      }
    }
  }
}

/// Runs `fut` with `txn` registered as the thread-local multi-command transaction.
pub fn with_multi_txn<B, F>(txn: TiKvTxn<B>, fut: F) -> MultiTxnFuture<B, F>
where
  B: KvClient + 'static,
  F: Future,
{
  MultiTxnFuture {
    batch: Rc::new(RefCell::new(MultiTxnBatch::new(txn))),
    fut: Box::pin(fut),
  }
}

/// Invokes `f` on the active [`MultiTxnBatch`] of type `B`, if one is installed.
pub(crate) fn with_active_batch<B, R>(f: impl FnOnce(&mut MultiTxnBatch<B>) -> R) -> Option<R>
where
  B: KvClient + 'static,
{
  let handle = MULTI_TXN_CELL.with(|cell| cell.borrow().clone())?;
  let typed = handle.downcast::<RefCell<MultiTxnBatch<B>>>().ok()?;
  let mut guard = typed.borrow_mut();
  Some(f(&mut guard))
}

/// Returns whether a multi-command batch is currently active and not aborted.
#[must_use]
pub fn multi_txn_active<B: KvClient + 'static>() -> bool {
  with_active_batch::<B, bool>(|batch| !batch.aborted).unwrap_or(false)
}

/// Returns the primary `start_ts` of the active batch when one is open.
#[must_use]
pub fn multi_txn_start_ts<B: KvClient + 'static>() -> Option<u64> {
  with_active_batch::<B, Option<u64>>(|batch| (!batch.aborted).then_some(batch.primary_start_ts))
    .flatten()
}

/// Returns whether an active command inside the batch dropped the shared `TiKvTxn`.
#[must_use]
pub fn multi_txn_lost<B: KvClient + 'static>() -> bool {
  with_active_batch::<B, bool>(|batch| batch.is_aborted()).unwrap_or(false)
}

/// Marks the active multi-command batch as aborted and discards staged writes.
pub fn multi_txn_abort<B: KvClient + 'static>() {
  let _ = with_active_batch::<B, ()>(MultiTxnBatch::mark_aborted);
}

/// Returns whether the active multi-command batch has staged any write.
#[must_use]
pub fn multi_txn_has_mutations<B: KvClient + 'static>() -> bool {
  with_active_batch::<B, bool>(|batch| batch.has_mutations()).unwrap_or(false)
}

/// Takes the shared [`TiKvTxn`] for a temporary read or command execution.
pub(crate) fn take_active_txn<B: KvClient + 'static>() -> Option<TiKvTxn<B>> {
  with_active_batch::<B, Option<TiKvTxn<B>>>(|batch| {
    if batch.aborted {
      None
    } else {
      batch.txn.take()
    }
  })
  .flatten()
}

/// Restores the shared [`TiKvTxn`] after a read or command completed.
pub(crate) fn restore_active_txn<B: KvClient + 'static>(txn: TiKvTxn<B>) -> Option<TiKvTxn<B>> {
  let start_ts = txn.start_ts();
  let mut slot = Some(txn);
  let matched = with_active_batch::<B, bool>(|batch| {
    if !batch.aborted && batch.primary_start_ts == start_ts && batch.txn.is_none() {
      batch.txn = slot.take();
      true
    } else {
      false
    }
  })
  .unwrap_or(false);
  if matched { None } else { slot }
}

/// Restores the shared [`TiKvTxn`] after a temporary read borrow drops.
pub(crate) struct TxnLeaseGuard<B: KvClient + 'static> {
  txn: Option<TiKvTxn<B>>,
}

impl<B: KvClient + 'static> TxnLeaseGuard<B> {
  pub(crate) fn take() -> Option<Self> {
    take_active_txn::<B>().map(|txn| Self { txn: Some(txn) })
  }

  pub(crate) fn txn(&self) -> Option<&TiKvTxn<B>> {
    self.txn.as_ref()
  }
}

impl<B: KvClient + 'static> Drop for TxnLeaseGuard<B> {
  fn drop(&mut self) {
    if let Some(txn) = self.txn.take() {
      let _ = restore_active_txn(txn);
    }
  }
}

/// Picks the first non-`SharedLock` key as a safe transaction primary lock.
pub(crate) fn pick_primary_key(mutation_li: &[MutationEntry]) -> Option<Vec<u8>> {
  mutation_li
    .iter()
    .find(|entry| entry.op != MutOp::SharedLock)
    .or_else(|| mutation_li.first())
    .map(|entry| entry.key.clone())
}

/// Drains deferred pre-commit entries accumulated by streaming helpers.
pub(crate) fn drain_deferred_precommit<B: KvClient + 'static>() -> Vec<MutationEntry> {
  with_active_batch::<B, Vec<MutationEntry>>(|batch| take(&mut batch.deferred_precommit_li))
    .unwrap_or_default()
}
