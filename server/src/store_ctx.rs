//! Command context binding one data command to its backend and session state.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, cpu};
use anydb_kv::KvClient;
use anydb_valkey_queue::{Error as QueueError, Result as QueueResult, ValkeyQueue};
use anydb_valkey_store::{Result as StoreResult, ValkeyStore};

use crate::{
  acl::AclPolicy,
  backend::{JsonHandle, PhysKey, QueueHandle, SearchHandle, StoreKey, ValkeyCoreBackend},
  search_hook::SearchHook,
  session::DbAccess,
  txn::WatchStore,
};

/// Store backend, org and logical database of one command.
///
/// Grouping the three routing facts keeps every data command signature within
/// the argument bound and makes the backend handoff uniform.
pub(crate) struct StoreCtx<'a, B: KvClient + 'static> {
  /// Storage backend of the owning worker core.
  pub(crate) backend: &'a ValkeyCoreBackend<B>,
  /// Org owning the accessed keys.
  pub(crate) org_id: OrgId,
  /// Selected logical database.
  pub(crate) db_id: DatabaseId,
  /// ACL policy of the issuing session.
  pub(crate) policy: &'a AclPolicy,
  /// Database authorization captured from the issuing session.
  access: DbAccess<'a>,
  /// Per-core watched-key stamp registry of the issuing server.
  pub(crate) watch: &'a Rc<RefCell<WatchStore>>,
  /// Destination database a cross-database command reaches explicitly.
  ///
  /// `MOVE` and `COPY ... DB` resolve a second physical range. A rotation of
  /// that range must be refreshed by the same retry that refreshes the source,
  /// so the command records it here before the first map resolution.
  aux_db: Cell<Option<DatabaseId>>,
}

impl<'a, B: KvClient + 'static> StoreCtx<'a, B> {
  /// Binds one command to its backend, org, logical database and ACL policy.
  #[inline]
  pub(crate) const fn new(
    backend: &'a ValkeyCoreBackend<B>,
    org_id: OrgId,
    db_id: DatabaseId,
    policy: &'a AclPolicy,
    watch: &'a Rc<RefCell<WatchStore>>,
    access: DbAccess<'a>,
  ) -> Self {
    Self {
      backend,
      org_id,
      db_id,
      policy,
      access,
      watch,
      aux_db: Cell::new(None),
    }
  }

  /// Whether the issuing session may reach logical database `db`.
  #[inline]
  #[must_use]
  pub(crate) fn allows_db(&self, db: DatabaseId) -> bool {
    self.access.allows(db.get())
  }

  /// Records the destination database of a cross-database command.
  #[inline]
  pub(crate) fn set_aux_db(&self, db_id: DatabaseId) {
    self.aux_db.set(Some(db_id));
  }

  /// Destination database reached by this command, if any.
  #[inline]
  pub(crate) fn aux_db(&self) -> Option<DatabaseId> {
    self.aux_db.get()
  }

  /// Drops every cached binding of this command and resolves it again.
  ///
  /// A rejected write that raced a rotation is all-or-nothing, so the retry
  /// re-reads the source map row and the explicit destination one. Refreshing
  /// both is what keeps a `MOVE`/`COPY ... DB` retry from reusing a stale
  /// target entry four times in a row.
  pub(crate) async fn refresh_epoch(&self, is_write: bool) -> StoreResult<()> {
    self.backend.invalidate_db(self.org_id, self.db_id);
    self
      .backend
      .ensure_db(self.org_id, self.db_id, is_write)
      .await?;
    let aux = self.aux_db();
    if let Some(aux) = aux
      && aux != self.db_id
    {
      self.backend.invalidate_db(self.org_id, aux);
      self.backend.ensure_db(self.org_id, aux, true).await?;
    }
    Ok(())
  }

  /// Aborts every watch of one logical database after a rotation.
  pub(crate) fn touch_watch_db(&self, db_id: DatabaseId) {
    self.watch.borrow_mut().touch_db(self.org_id, db_id);
  }

  /// Opens the long-lived store of this command.
  ///
  /// The backend binds every freshly opened store to the search cleanup hook,
  /// so fast-path reads and GC drains share the same cleanup contract.
  pub(crate) fn open(&self) -> StoreResult<Rc<ValkeyStore<B>>> {
    self.backend.open(self.org_id, self.db_id)
  }

  /// Opens the long-lived queue engine of this command.
  #[inline]
  pub(crate) fn open_queue(&self) -> QueueResult<Rc<ValkeyQueue<B>>> {
    self.backend.open_queue(self.org_id, self.db_id)
  }

  /// Runs one blocking queue operation and rebinds it after a rotation.
  ///
  /// A rotation or flush drops the engine and unpins it from the backend while
  /// the blocked command still holds the retired `Rc`, so the wake pump can no
  /// longer reach its waiter. Reopening the engine and keeping the original
  /// absolute deadline makes the command observe the new physical range
  /// instead of parking until the client timeout.
  pub(crate) async fn block_queue_run<T, F>(
    &self,
    timeout: Option<Duration>,
    is_write: bool,
    mut run: F,
  ) -> QueueResult<T>
  where
    F: AsyncFnMut(QueueHandle<B>, Option<Duration>) -> QueueResult<T>,
  {
    let started = Instant::now();
    loop {
      cpu::checkpoint()?;
      let queue = self.open_queue()?;
      let guard = self.block_guard_queue(&queue);
      let left = remaining_timeout(timeout, started);
      let result = run(queue, left).await;
      drop(guard);
      if matches!(result, Err(QueueError::StaleBinding)) {
        self
          .refresh_epoch(is_write)
          .await
          .map_err(QueueError::from)?;
        continue;
      }
      return result;
    }
  }

  /// Opens the long-lived JSON engine of this command.
  #[inline]
  pub(crate) fn open_json(&self) -> StoreResult<JsonHandle<B>> {
    self.backend.open_json(self.org_id, self.db_id)
  }

  /// Opens the long-lived search engine of this command.
  #[inline]
  pub(crate) fn open_search(&self) -> SearchHandle<B> {
    self.backend.open_search(self.org_id, self.db_id)
  }

  /// Opens the secondary-index hook of the selected database.
  #[inline]
  pub(crate) fn search_hook(&self) -> StoreResult<SearchHook<B>> {
    self.search_hook_db(self.db_id)
  }

  /// Opens the secondary-index hook of one explicit database.
  pub(crate) fn search_hook_db(&self, db_id: DatabaseId) -> StoreResult<SearchHook<B>> {
    Ok(SearchHook::new(
      self.backend.open(self.org_id, db_id)?,
      self.backend.open_search(self.org_id, db_id),
    ))
  }

  /// Registers one blocked client and pins its queue until the guard drops.
  ///
  /// Pinning keeps the queue in the backend even if the bounded LRU needs its
  /// slot, so a parked waiter is never orphaned by an unrelated insert.
  #[inline]
  pub(crate) fn block_guard_queue(&self, queue: &QueueHandle<B>) -> BlockedGuard<'_, B> {
    self.backend.block_guard_queue(queue)
  }
}

/// Keeps the blocked-client counter and queue pin of one backend balanced.
///
/// The guard remembers both the logical scope a front-end command looked the
/// queue up by and the physical scope the engine is bound to, so a rotation
/// that moves the logical database never leaves a stale pin behind.
pub(crate) struct BlockedGuard<'a, B: KvClient + 'static> {
  pub(crate) backend: &'a ValkeyCoreBackend<B>,
  pub(crate) logical_key: StoreKey,
  pub(crate) phys_key: PhysKey,
  /// Exact engine that took the pin, so a swapped-in engine keeps its own pin.
  pub(crate) queue: QueueHandle<B>,
}

impl<B: KvClient + 'static> Drop for BlockedGuard<'_, B> {
  fn drop(&mut self) {
    self
      .backend
      .blocked_client
      .set(self.backend.blocked_client.get().saturating_sub(1));
    self
      .backend
      .unpin_blocked_queue(self.logical_key, self.phys_key, &self.queue);
  }
}

/// Remaining client budget of one rebinding attempt.
///
/// A finite client timeout must stay finite across rotations: a fully spent
/// budget becomes the smallest positive duration so the engine observes an
/// already-elapsed deadline instead of treating `Some(0)` as "block forever".
fn remaining_timeout(timeout: Option<Duration>, started: Instant) -> Option<Duration> {
  timeout.filter(|dur| !dur.is_zero()).map(|dur| {
    dur
      .saturating_sub(started.elapsed())
      .max(Duration::from_nanos(1))
  })
}
