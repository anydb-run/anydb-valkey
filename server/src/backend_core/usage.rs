use anydb_org::{DEFAULT_ORG, seed_org_id};

use super::*;

impl<B: KvClient + 'static> ValkeyCoreBackend<B> {
  /// Installs the exact storage transition ring and flushes parked batches.
  pub(crate) fn set_storage_transition_tx(&self, tx: StorageTransitionTx) {
    *self.storage_tx.borrow_mut() = Some(tx);
    self.flush_storage_transition_pending();
  }

  /// Whether an exact storage transition ring is wired to this core.
  #[inline]
  pub(crate) fn has_storage_transition_tx(&self) -> bool {
    self.storage_tx.borrow().is_some()
  }

  /// Submits one converted exact transition batch.
  pub(crate) fn submit_storage_transition_li(&self, batch: Vec<StorageTransition>) {
    submit_storage_transition_batch(&self.storage_pending, &self.storage_tx, batch);
  }

  /// Retries batches parked while the ring was full or not installed.
  pub(crate) fn flush_storage_transition_pending(&self) {
    let batch = mem::take(&mut *self.storage_pending.borrow_mut());
    submit_storage_transition_batch(&self.storage_pending, &self.storage_tx, batch);
  }

  /// Takes exact storage transitions that have no ring destination.
  #[must_use]
  pub(crate) fn take_storage_transition_pending(&self) -> Vec<StorageTransition> {
    mem::take(&mut *self.storage_pending.borrow_mut())
  }

  /// Builds one owned store bound to a resolved entry with both hooks installed.
  pub(crate) fn build_store(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entry: DbMapEntry,
  ) -> StoreResult<ValkeyStore<B>> {
    let store = self.raw_store(org_id, db_id, entry)?;
    self.attach_store_hook(&store);
    Ok(store)
  }

  /// Builds an engine bound to the isolated management-plane admin space.
  ///
  /// The admin namespace lives outside business generations and rotations, so
  /// it must never meter tenant storage usage, enforce business memory eviction
  /// limits, or emit business keyspace notifications.
  pub(crate) fn open_admin(&self) -> StoreResult<StoreHandle<B>> {
    let store = ValkeyStore::new(
      self.client.clone(),
      self.keyspace.clone(),
      seed_org_id(DEFAULT_ORG),
      DatabaseId::new(0),
    )?
    .with_db_map(DbMapEntry {
      phys: PhysDb::admin(0),
      db_epoch: 0,
    })
    .with_inline_max_byte(self.inline_max_byte)
    .with_active_read(Rc::clone(&self.active_read));
    self.attach_commit_warn_sink(&store);
    Ok(Rc::new(store))
  }

  /// Installs lazy-expiry cleanup, warning metrics and hook state on one store.
  pub(super) fn attach_store_hook(&self, store: &ValkeyStore<B>) {
    self.attach_commit_warn_sink(store);
    let engine = self.open_search(store.org_id(), store.db_id());
    ensure_expire_hook(store, &engine);
  }

  /// Forwards every post-commit warning of one store into the core counters.
  pub(super) fn attach_commit_warn_sink(&self, store: &ValkeyStore<B>) {
    let warn_cnt = Rc::clone(&self.commit_warn_cnt);
    let warn_name_li = Rc::clone(&self.commit_warn_name_li);
    store.install_commit_warn_sink(move |_kind, name_li| {
      warn_cnt.set(warn_cnt.get().saturating_add(1));
      if !name_li.is_empty() {
        *warn_name_li.borrow_mut() = name_li.to_vec();
      }
    });
  }
}
