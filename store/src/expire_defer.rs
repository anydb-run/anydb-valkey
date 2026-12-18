//! Foreground deferred lazy expiry and its conflict-checked cleanup commit.
//!
//! Foreground reads discover expired containers and queue them here instead of
//! committing from a read path. The background drain flushes that queue in one
//! transaction so expired metadata and secondary-index rows clear together.

use std::rc::Rc;

use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  Error, ExpiredEntry, ExpiredLi, NotifyMode, Result, TxnHook, ValkeyStore, enter_notify_mode,
  gc::ExpireHookBox, store::View,
};

/// Bridges the installed cleanup callbacks into the [`TxnHook`] commit path.
struct ExpireAdapter<B: KvClient + 'static> {
  hook: Rc<ExpireHookBox<B>>,
}

impl<B: KvClient + 'static> TxnHook<B> for ExpireAdapter<B> {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>> {
    (self.hook.attach)(txn, key_li).await
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> Result<()> {
    (self.hook.after_commit)(name_li).await
  }

  fn pending_name_li(&self, err: &Error) -> Vec<Box<str>> {
    match err {
      Error::IndexPending { name_li, .. } => name_li.clone(),
      _ => Vec::new(),
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Defers expired cleanup discovered by a foreground read.
  pub(crate) fn defer_expired(&self, expired_li: ExpiredLi) {
    if expired_li.is_empty() {
      return;
    }
    self.deferred_expire.borrow_mut().push(expired_li);
  }

  /// Whether this store holds foreground-deferred expiry awaiting a flush.
  #[must_use]
  pub fn has_deferred_expire(&self) -> bool {
    !self.deferred_expire.borrow().entry_by_key.is_empty()
  }

  /// Commits every deferred lazy expiry in one conflict-checked transaction.
  pub async fn flush_deferred_expire(&self) -> Result<bool> {
    let expired_li = {
      let mut pending = self.deferred_expire.borrow_mut();
      if pending.entry_by_key.is_empty() {
        return Ok(false);
      }
      pending.take()
    };
    if let Err(err) = self.purge_expired(&expired_li).await {
      // Keep the entries queued when the cleanup transaction did not commit,
      // so a missing hook or conflict retries on the next drain instead of
      // stranding expired metadata and index rows. Entries already accepted
      // before the take bypass the queue cap when restored.
      self.deferred_expire.borrow_mut().restore(expired_li);
      return Err(err);
    }
    Ok(true)
  }

  /// Deletes containers that were already expired in one fresh transaction.
  ///
  /// The re-read makes the cleanup conflict checked: a container replaced by a
  /// concurrent writer is no longer expired and is left untouched. The
  /// installed hook removes the search index rows in that same transaction.
  pub(crate) async fn purge_expired(&self, expired_li: &[ExpiredEntry]) -> Result<()> {
    if expired_li.is_empty() {
      return Ok(());
    }
    let key_li: Vec<Vec<u8>> = expired_li.iter().map(|(key, _)| key.clone()).collect();
    let txn = self.begin_standalone_txn().await?;
    let view = View::Txn(&txn);
    let (_, still_expired) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    let mut expired_key_li = Vec::with_capacity(still_expired.len());
    for (key, meta) in &still_expired {
      self.push_drop(key, meta, &mut mutation_li).await?;
      expired_key_li.push(key.as_slice());
    }
    if mutation_li.is_empty() {
      return Ok(());
    }
    let hook = self.expire_hook.borrow().clone().ok_or_else(|| {
      Error::Index(Box::from(
        "lazy expiry requires an installed secondary-index hook",
      ))
    })?;
    let adapter = ExpireAdapter { hook };
    let _notify = enter_notify_mode(NotifyMode::Expired);
    let outcome = self
      .commit_txn_fenced_with_hook(
        &[self.bound_fence()],
        txn,
        mutation_li,
        &expired_key_li,
        &adapter,
      )
      .await?;
    // The cleanup commit is already durable. A lease window that expired after
    // the commit only records the commit warning; returning the leased error
    // would requeue entries that no longer need cleanup.
    self.flush_after_commit(&adapter, &outcome.flush_li).await;
    Ok(())
  }
}
