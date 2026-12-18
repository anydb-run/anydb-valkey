//! Core storage cache, database map resolution and active read watermark
//! shared across commands without PD GC parameter proliferation.

use core::{
  cell::{Cell, RefCell},
  hash::Hash,
  mem,
};
use std::{rc::Rc, sync::LazyLock, time::Instant};

use anydb_base::{BoundedLru, DatabaseId, OrgId, TimeoutBudget};
use anydb_kv::{GetReq, KvClient, ReadMode};
use anydb_usage::StorageTransition;
use anydb_valkey_json::JsonEngine;
use anydb_valkey_queue::{
  KeyWakeHandle, KeyWakeInbox, QueueCfg, Result as QueueResult, ValkeyQueue, orphan_rewrite_scan,
};
use anydb_valkey_repl::{OutboundPlane, ReplScope};
use anydb_valkey_search::{
  EPOCH_SHARD_CNT, SEARCH_META_VERSION, SchemaEpoch, SearchEngine, SearchEngineScope,
  bump_local_schema_gen,
};
use anydb_valkey_store::{
  ActiveReadTracker, DbMapCache, DbMapEntry, MemPolicy, NotifyFlags, NotifyHandle, NotifySink,
  PhysDb, ReadTsGuard, Result as StoreResult, STRING_CHUNK_BYTES, ValkeyKeyspace, ValkeyStore,
  db_map_decode_gen, db_map_key, enter_notify_handle, org_gen_decode, org_gen_key,
};
use hio::chan::InlineWaitGroup;
use ihash::{HashMap, HashMapExt};

use crate::{
  command_key_meta::KeyAccess,
  json_store::JsonStore,
  search_hook::ensure_expire_hook,
  storage_usage::{
    StorageTransitionTx, convert_valkey_transition_li, submit_storage_transition_batch,
  },
  store_ctx::BlockedGuard,
  wake::pump_queue_wake,
};

/// Key of one cached store: org and logical database.
pub(crate) type StoreKey = (OrgId, DatabaseId);

/// Physical scope of one blocked queue: org and resolved physical database.
pub(crate) type PhysKey = (OrgId, PhysDb);

/// Shared handle of one cached store.
pub(crate) type StoreHandle<B> = Rc<ValkeyStore<B>>;

/// Cached stores one worker core keeps before the least recently used is dropped.
const STORE_CACHE_CAP: usize = 256;

/// Cached queue engines one worker core keeps before the least recently used is dropped.
const QUEUE_CACHE_CAP: usize = 256;

/// Cached JSON engines one worker core keeps before the least recently used is dropped.
const JSON_CACHE_CAP: usize = 256;

/// Cached search engines one worker core keeps before the least recently used is dropped.
const SEARCH_CACHE_CAP: usize = 256;

/// Shared handle of one cached queue engine.
pub(crate) type QueueHandle<B> = Rc<ValkeyQueue<B>>;

/// One pinned queue and its explicit blocked-client pin count.
pub(crate) type BlockedQueueSlot<B> = (QueueHandle<B>, usize);

/// Per-core map of queues pinned by at least one blocked consumer, keyed by
/// the logical database a front-end command selected.
type BlockedQueueMap<B> = HashMap<StoreKey, BlockedQueueSlot<B>>;

/// Reverse index of the pinned queues keyed by their physical scope.
///
/// A CDC metadata row only names the org and physical database, never the
/// logical one, so the reverse index is what lets a cross-node wake reach the
/// queue serving a rotated database.
type PhysQueueMap<B> = HashMap<PhysKey, BlockedQueueSlot<B>>;

/// Shared handle of one cached JSON engine.
pub(crate) type JsonHandle<B> = Rc<JsonEngine<JsonStore<B>>>;

/// Shared handle of one cached search engine.
pub(crate) type SearchHandle<B> = Rc<SearchEngine<B>>;

/// Process-wide schema epoch shards shared by every worker core and engine.
static SCHEMA_EPOCH_SHARD_LI: LazyLock<[InlineWaitGroup; EPOCH_SHARD_CNT]> = LazyLock::new(|| {
  let shard_li = [const { InlineWaitGroup::new() }; EPOCH_SHARD_CNT];
  for shard in &shard_li {
    shard.add(1);
  }
  shard_li
});

/// Cross-core schema epoch provider of the Valkey server process.
///
/// Every engine binds this handle, so a schema mutation or CDC event on one
/// core immediately invalidates zero-index caches across all cores. The shard
/// counters are hio cross-core wait-group counters and stay alive for the
/// process lifetime.
#[derive(Clone, Copy, Default)]
pub(crate) struct ValkeySchemaEpoch;

impl SchemaEpoch for ValkeySchemaEpoch {
  #[inline]
  fn current(&self, shard: usize) -> u64 {
    u64::try_from(SCHEMA_EPOCH_SHARD_LI[shard].cnt()).unwrap_or(u64::MAX)
  }

  #[inline]
  fn bump(&self, shard: usize) {
    SCHEMA_EPOCH_SHARD_LI[shard].add(1);
  }
}

/// Advances the process-wide schema epoch of one physical database.
#[inline]
pub(crate) fn bump_schema_epoch(org_id: OrgId, phys_db: PhysDb) {
  bump_local_schema_gen(&ValkeySchemaEpoch, org_id, phys_db);
}

/// Adds one pin of `queue` under `key`, preserving an existing count.
fn increment_slot<K, B>(map: &mut HashMap<K, BlockedQueueSlot<B>>, key: K, queue: &QueueHandle<B>)
where
  K: Hash + Eq,
  B: KvClient + 'static,
{
  match map.get_mut(&key) {
    Some((_, cnt)) => {
      *cnt = cnt.saturating_add(1);
    }
    None => {
      map.insert(key, (Rc::clone(queue), 1));
    }
  }
}

/// Releases one pin under `key`, removing the slot once no holder remains.
///
/// The pin belongs to the exact engine that took it: a rotation replaces the
/// slot with a fresh engine under the same logical key, so a retired waiter
/// must not decrement the new engine's pin.
fn decrement_slot<K, B>(map: &mut HashMap<K, BlockedQueueSlot<B>>, key: K, queue: &QueueHandle<B>)
where
  K: Hash + Eq,
  B: KvClient + 'static,
{
  let Some((held, cnt)) = map.get_mut(&key) else {
    return;
  };
  if !Rc::ptr_eq(held, queue) {
    return;
  }
  *cnt = cnt.saturating_sub(1);
  if *cnt == 0 {
    map.remove(&key);
  }
}

/// Key-value caches and session coordination state independent of PD GC handle.
pub struct ValkeyCoreBackend<B: KvClient + 'static> {
  pub(crate) client: B,
  pub(crate) keyspace: ValkeyKeyspace,
  /// Shared local active-read watermark tracker across stores and outbound cursors.
  pub(crate) active_read: Rc<ActiveReadTracker>,
  /// Outbound replication streams shared with the owning listener core.
  pub(crate) outbound: Rc<RefCell<OutboundPlane>>,
  pub(crate) db_map: DbMapCache,
  pub(crate) max_databases: u64,
  pub(crate) store_map: BoundedLru<StoreKey, StoreHandle<B>>,
  pub(crate) queue_map: BoundedLru<StoreKey, QueueHandle<B>>,
  pub(crate) blocked_queue_map: RefCell<BlockedQueueMap<B>>,
  pub(crate) blocked_phys_map: RefCell<PhysQueueMap<B>>,
  pub(crate) json_map: BoundedLru<StoreKey, JsonHandle<B>>,
  pub(crate) search_map: BoundedLru<StoreKey, SearchHandle<B>>,
  pub(crate) inline_max_byte: usize,
  pub(crate) max_memory: u64,
  pub(crate) max_memory_policy: MemPolicy,
  pub(crate) wake_inbox: Option<Rc<KeyWakeInbox>>,
  pub(crate) wake_fanout: Vec<KeyWakeHandle>,
  pub(crate) blocked_client: Cell<usize>,
  pub(crate) key_access: RefCell<KeyAccess>,
  /// Post-commit warnings observed across every cached store of this core.
  commit_warn_cnt: Rc<Cell<u64>>,
  /// Last non-empty index name list of a post-commit warning.
  commit_warn_name_li: Rc<RefCell<Vec<Box<str>>>>,
  /// Resume cursor of the bounded global orphan rewrite discovery scan.
  orphan_scan_cursor: RefCell<Option<Vec<u8>>>,
  /// Keyspace notification flags and sink shared with every cached store.
  notify: NotifyHandle,
  /// Exact storage transitions produced outside a command-scoped log.
  storage_pending: Rc<RefCell<Vec<StorageTransition>>>,
  /// Infra exact storage ring installed on this core, when wired.
  storage_tx: Rc<RefCell<Option<StorageTransitionTx>>>,
}

impl<B: KvClient + 'static> ValkeyCoreBackend<B> {
  /// Builds one unparameterised core backend container.
  #[must_use]
  pub(crate) fn new(client: B, keyspace: ValkeyKeyspace, inline_max_byte: usize) -> Self {
    Self {
      client,
      keyspace,
      active_read: Rc::new(ActiveReadTracker::new()),
      outbound: Rc::new(RefCell::new(OutboundPlane::new())),
      db_map: DbMapCache::new(),
      max_databases: 0,
      store_map: BoundedLru::with_const_cap::<STORE_CACHE_CAP>(),
      queue_map: BoundedLru::with_const_cap::<QUEUE_CACHE_CAP>(),
      blocked_queue_map: RefCell::new(HashMap::new()),
      blocked_phys_map: RefCell::new(HashMap::new()),
      json_map: BoundedLru::with_const_cap::<JSON_CACHE_CAP>(),
      search_map: BoundedLru::with_const_cap::<SEARCH_CACHE_CAP>(),
      inline_max_byte,
      max_memory: 0,
      max_memory_policy: MemPolicy::NoEviction,
      wake_inbox: None,
      wake_fanout: Vec::new(),
      blocked_client: Cell::new(0),
      key_access: RefCell::new(KeyAccess::new()),
      commit_warn_cnt: Rc::new(Cell::new(0)),
      commit_warn_name_li: Rc::new(RefCell::new(Vec::new())),
      orphan_scan_cursor: RefCell::new(None),
      notify: NotifyHandle::disabled(),
      storage_pending: Rc::new(RefCell::new(Vec::new())),
      storage_tx: Rc::new(RefCell::new(None)),
    }
  }

  /// Keyspace codec shared by every engine of this backend.
  #[inline]
  #[must_use]
  pub(crate) const fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Minimum timestamp pinned by an active local reader on this core, if any.
  #[inline]
  #[must_use]
  pub fn active_read_floor(&self) -> Option<u64> {
    self.active_read.floor()
  }

  /// Pins a local active read timestamp until the returned guard drops.
  #[inline]
  #[must_use]
  pub fn pin_active_read(&self, start_ts: u64) -> Option<ReadTsGuard> {
    self.active_read.pin(start_ts)
  }

  /// Dispatches every queued cross-core notification to every pinned queue.
  pub fn pump_queue_wake(&self) -> usize {
    pump_queue_wake(self)
  }

  /// Borrows the underlying key-value client.
  #[inline]
  pub(crate) fn client(&self) -> &B {
    &self.client
  }

  /// Builds an engine bound directly to one physical database.
  pub(crate) fn physical_store(
    &self,
    org_id: OrgId,
    phys_db: PhysDb,
  ) -> StoreResult<StoreHandle<B>> {
    let store = self.raw_store(
      org_id,
      phys_db.database(),
      DbMapEntry {
        phys: phys_db,
        db_epoch: 0,
      },
    )?;
    // A physical store only drains queued GC work and never reads user keys,
    // so it owns no deferred expiry queue and must not register a search hook
    // under its physical database identifier.
    self.attach_commit_warn_sink(&store);
    Ok(Rc::new(store))
  }

  /// Flushes deferred lazy expiry of every cached store bound to one physical scope.
  pub(crate) async fn flush_deferred_expire_scope(
    &self,
    org_id: OrgId,
    phys_db: PhysDb,
  ) -> StoreResult<bool> {
    let mut store_li = Vec::new();
    self.store_map.for_each(|(key_org, _), store| {
      if *key_org == org_id && store.phys_db() == phys_db {
        store_li.push(Rc::clone(store));
      }
    });
    let mut flushed = false;
    for store in store_li {
      if store.flush_deferred_expire().await? {
        flushed = true;
      }
    }
    Ok(flushed)
  }

  /// Flushes pending deferred lazy expiry of every cached store.
  ///
  /// The store cache is bounded, so one pass inspects at most its capacity and
  /// never depends on a queue row naming the same scope. The first flag reports
  /// any successful flush so the caller wakes immediately for new queue work,
  /// while the second reports a failed store that still needs a retry timer.
  pub(crate) async fn flush_deferred_expire_cached(&self) -> (bool, bool) {
    let mut store_li = Vec::new();
    self.store_map.for_each(|_, store| {
      if store.has_deferred_expire() {
        store_li.push(Rc::clone(store));
      }
    });
    let mut flushed = false;
    let mut failed = false;
    for store in store_li {
      match store.flush_deferred_expire().await {
        Ok(true) => flushed = true,
        Ok(false) => {}
        Err(_) => failed = true,
      }
    }
    (flushed, failed)
  }

  /// Builds one owned store with its resolved database-map binding.
  fn raw_store(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    entry: DbMapEntry,
  ) -> StoreResult<ValkeyStore<B>> {
    let store = ValkeyStore::new(self.client.clone(), self.keyspace.clone(), org_id, db_id)?
      .with_db_map(entry)
      .with_inline_max_byte(self.inline_max_byte)
      .with_max_memory(self.max_memory, self.max_memory_policy)
      .with_active_read(Rc::clone(&self.active_read))
      .with_notify(self.notify.clone());
    let pending = Rc::clone(&self.storage_pending);
    let tx = Rc::clone(&self.storage_tx);
    store.install_usage_sink(move |transition_li| {
      let batch = convert_valkey_transition_li(&transition_li);
      submit_storage_transition_batch(&pending, &tx, batch);
    });
    Ok(store)
  }

  /// Current keyspace notification flags.
  #[inline]
  pub(crate) fn notify_flags(&self) -> NotifyFlags {
    self.notify.flags()
  }

  /// Updates the keyspace notification flags.
  #[inline]
  pub(crate) fn set_notify_flags(&self, flags: NotifyFlags) {
    self.notify.set_flags(flags);
  }

  /// Whether keyspace notification output channels are enabled.
  #[inline]
  pub(crate) fn notify_enabled(&self) -> bool {
    self.notify.flags().has_output()
  }

  /// Shared notification handle of every store built by this core.
  #[inline]
  pub(crate) fn notify_handle(&self) -> NotifyHandle {
    self.notify.clone()
  }

  /// Whether a notification sink is already installed.
  #[inline]
  pub(crate) fn notify_sink_installed(&self) -> bool {
    self.notify.sink.borrow().is_some()
  }

  /// Installs the notification sink when none is present yet.
  pub(crate) fn install_notify_sink(&self, sink: NotifySink) {
    let mut slot = self.notify.sink.borrow_mut();
    if slot.is_none() {
      *slot = Some(sink);
    }
  }

  /// Configured upper bound of the logical database space, or zero.
  #[inline]
  #[must_use]
  pub fn max_databases(&self) -> u64 {
    self.max_databases
  }

  /// Configured per-org logical memory limit; zero means unlimited.
  #[inline]
  #[must_use]
  pub fn max_memory(&self) -> u64 {
    self.max_memory
  }

  /// Configured eviction policy name.
  #[inline]
  #[must_use]
  pub fn max_memory_policy(&self) -> &'static str {
    self.max_memory_policy.as_str()
  }

  /// Whether one logical database identifier is inside the configured bound.
  #[inline]
  #[must_use]
  pub fn db_in_range(&self, db_id: u64) -> bool {
    self.max_databases == 0 || db_id < self.max_databases
  }

  /// Resolves the physical database of one logical database and refreshes the cache.
  pub(crate) async fn ensure_db(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    record: bool,
  ) -> StoreResult<DbMapEntry> {
    let entry = self
      .db_map
      .resolve(&self.client, &self.keyspace, org_id, db_id.get(), record)
      .await?;
    let phys = entry.phys;
    let key = (org_id, db_id);
    let stale = self
      .store_map
      .peek(&key)
      .is_some_and(|store| store.phys_db() != phys || store.db_epoch() != entry.db_epoch)
      || self
        .queue_map
        .peek(&key)
        .is_some_and(|queue| queue.phys_db() != phys || queue.db_epoch() != entry.db_epoch)
      || self
        .search_map
        .peek(&key)
        .is_some_and(|engine| engine.phys_db() != phys || engine.db_epoch() != entry.db_epoch);
    if stale {
      self.release_blocked_key(key);
      self
        .outbound
        .borrow_mut()
        .invalidate_scope(ReplScope::new(org_id, db_id));
      self.evict_db(org_id, db_id);
    }
    Ok(entry)
  }

  /// Every physical scope discovered by the next bounded orphan scan round.
  pub(crate) async fn gc_orphan_scope_li(&self) -> StoreResult<Vec<(OrgId, PhysDb)>> {
    let cursor = self.orphan_scan_cursor.borrow().clone();
    let scan = orphan_rewrite_scan(&self.client, cursor).await?;
    *self.orphan_scan_cursor.borrow_mut() = scan.next_cursor;
    Ok(scan.scope_li)
  }

  /// Reads the latest `SYS_VALKEY_DB_MAP` row of one logical database directly
  /// from TiKV, bypassing the per-core cache.
  pub(crate) async fn load_db_entry(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> StoreResult<DbMapEntry> {
    let key = db_map_key(org_id, db_id.get());
    self.keyspace.guard_db_map_key(org_id, &key)?;
    let gen_key = org_gen_key(org_id);
    self.keyspace.guard_system_key(org_id, &gen_key)?;
    let ts = self.client.tso().await?;
    let raw_li = self
      .client
      .get(GetReq {
        key_li: vec![key, gen_key],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let org_gen = org_gen_decode(raw_li.get(1).and_then(Option::as_deref))?;
    db_map_decode_gen(
      db_id.get(),
      raw_li.first().and_then(Option::as_deref),
      org_gen,
    )
  }

  /// Invalidates cached search index lists for `(org_id, phys_db)` on schema CDC changes.
  pub(crate) fn invalidate_search_scope(&self, org_id: OrgId, phys_db: PhysDb) {
    let evicted = self
      .search_map
      .remove_where(|(org, _), engine| *org == org_id && engine.phys_db() == phys_db);
    for (_, engine) in evicted {
      engine.clear_index_cache();
    }
  }

  /// Drops every cached engine and the map entry of one logical database.
  pub(crate) fn invalidate_db(&self, org_id: OrgId, db_id: DatabaseId) {
    self.db_map.remove(org_id, db_id.get());
    self.release_blocked_key((org_id, db_id));
    self
      .outbound
      .borrow_mut()
      .invalidate_scope(ReplScope::new(org_id, db_id));
    self.evict_db(org_id, db_id);
  }

  /// Drops every cached engine and map entry of one org after `FLUSHALL`.
  pub(crate) fn invalidate_org(&self, org_id: OrgId) {
    self.db_map.remove_org(org_id);
    self.outbound.borrow_mut().invalidate_org(org_id);
    let key_li: Vec<StoreKey> = self
      .blocked_queue_map
      .borrow()
      .keys()
      .filter(|(org, _)| *org == org_id)
      .copied()
      .collect();
    for key in key_li {
      self.release_blocked_key(key);
    }
    self.evict_org(org_id);
  }

  /// Drops every cached map entry and engine after a CDC feed reconnect.
  pub(crate) fn clear_all_cached(&self) {
    let wake_li: Vec<QueueHandle<B>> = self
      .blocked_queue_map
      .borrow()
      .values()
      .map(|(queue, _)| Rc::clone(queue))
      .collect();
    for queue in wake_li {
      queue.mark_binding_stale();
      let _ = queue.wake_all_blocked();
    }
    self.db_map.clear();
    self.outbound.borrow_mut().clear();
    self.store_map.clear();
    self.queue_map.clear();
    self.json_map.clear();
    self.search_map.clear();
    self.blocked_queue_map.borrow_mut().clear();
    self.blocked_phys_map.borrow_mut().clear();
  }

  /// Wakes and unpins one logical blocked queue, if any.
  fn release_blocked_key(&self, key: StoreKey) {
    let slot = self.blocked_queue_map.borrow_mut().remove(&key);
    let Some((queue, _)) = slot else {
      return;
    };
    self
      .blocked_phys_map
      .borrow_mut()
      .remove(&(queue.org_id(), queue.phys_db()));
    queue.mark_binding_stale();
    let _ = queue.wake_all_blocked();
  }

  /// Resolves the physical database currently backing one logical database.
  ///
  /// The cached map row written by the last `ensure_db` is authoritative; an
  /// unresolvable entry falls back to the identity namespace, matching the
  /// unrotated database mapping.
  pub(crate) fn phys_db(&self, org_id: OrgId, db_id: DatabaseId) -> PhysDb {
    self
      .db_map
      .get(org_id, db_id.get())
      .map_or_else(|| PhysDb::identity(db_id.get()), |entry| entry.phys)
  }

  /// Returns the long-lived [`ValkeyStore`] of `(org_id, db_id)`.
  pub(crate) fn open(&self, org_id: OrgId, db_id: DatabaseId) -> StoreResult<StoreHandle<B>> {
    if let Some(store) = self.store_map.get(&(org_id, db_id)) {
      return Ok(store);
    }
    let entry = self
      .db_map
      .get(org_id, db_id.get())
      .unwrap_or_else(|| DbMapEntry::identity(db_id.get()));
    let store = Rc::new(self.build_store(org_id, db_id, entry)?);
    drop(self.store_map.insert((org_id, db_id), Rc::clone(&store)));
    Ok(store)
  }

  /// Post-commit warnings observed by this core.
  #[must_use]
  pub(crate) fn commit_warn_cnt(&self) -> u64 {
    self.commit_warn_cnt.get()
  }

  /// Last non-empty index names of a post-commit warning.
  #[must_use]
  pub(crate) fn commit_warn_name_li(&self) -> Vec<Box<str>> {
    self.commit_warn_name_li.borrow().clone()
  }

  /// Returns the long-lived [`ValkeyQueue`] of `(org_id, db_id)`.
  pub(crate) fn open_queue(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> QueueResult<Rc<ValkeyQueue<B>>> {
    let key = (org_id, db_id);
    if let Some((queue, _)) = self.blocked_queue_map.borrow().get(&key) {
      return Ok(Rc::clone(queue));
    }
    if let Some(queue) = self.queue_map.get(&key) {
      return Ok(queue);
    }
    let cfg = QueueCfg {
      inline_max_bytes: self.inline_max_byte.clamp(1, STRING_CHUNK_BYTES),
      ..QueueCfg::default()
    };
    let entry = self
      .db_map
      .get(org_id, db_id.get())
      .unwrap_or_else(|| DbMapEntry::identity(db_id.get()));
    let mut queue = {
      let _notify = enter_notify_handle(self.notify.clone());
      ValkeyQueue::new(
        self.client.clone(),
        self.keyspace.clone(),
        org_id,
        db_id,
        cfg,
      )?
    }
    .with_db_map(entry);
    if let Some(inbox) = &self.wake_inbox {
      queue = queue.with_wake_inbox(Rc::clone(inbox));
    }
    if !self.wake_fanout.is_empty() {
      queue = queue.with_wake_fanout(self.wake_fanout.clone());
    }
    let queue = Rc::new(queue);
    drop(self.queue_map.insert(key, Rc::clone(&queue)));
    Ok(queue)
  }

  /// Returns the cached queue of `(org_id, db_id)` without creating or evicting anything.
  #[must_use]
  pub fn get_cached_queue(&self, org_id: OrgId, db_id: DatabaseId) -> Option<Rc<ValkeyQueue<B>>> {
    let key = (org_id, db_id);
    if let Some((queue, _)) = self.blocked_queue_map.borrow().get(&key) {
      return Some(Rc::clone(queue));
    }
    self.queue_map.peek(&key)
  }

  /// Returns the cached queue pinned for one physical scope.
  #[must_use]
  pub fn get_cached_queue_phys(
    &self,
    org_id: OrgId,
    phys_db: PhysDb,
  ) -> Option<Rc<ValkeyQueue<B>>> {
    self
      .blocked_phys_map
      .borrow()
      .get(&(org_id, phys_db))
      .map(|(queue, _)| Rc::clone(queue))
  }

  /// Pins one queue while a consumer blocks on it.
  pub(crate) fn pin_blocked_queue(&self, key: StoreKey, queue: &QueueHandle<B>) {
    let phys_key = (queue.org_id(), queue.phys_db());
    increment_slot(&mut self.blocked_queue_map.borrow_mut(), key, queue);
    increment_slot(&mut self.blocked_phys_map.borrow_mut(), phys_key, queue);
  }

  /// Releases one pin of a blocked queue, dropping it once the count is zero.
  pub(crate) fn unpin_blocked_queue(
    &self,
    key: StoreKey,
    phys_key: PhysKey,
    queue: &QueueHandle<B>,
  ) {
    decrement_slot(&mut self.blocked_queue_map.borrow_mut(), key, queue);
    decrement_slot(&mut self.blocked_phys_map.borrow_mut(), phys_key, queue);
  }

  /// Returns the long-lived [`JsonEngine`] of `(org_id, db_id)`.
  pub(crate) fn open_json(&self, org_id: OrgId, db_id: DatabaseId) -> StoreResult<JsonHandle<B>> {
    if let Some(engine) = self.json_map.get(&(org_id, db_id)) {
      return Ok(engine);
    }
    let search = self.open_search(org_id, db_id);
    let engine = Rc::new(JsonEngine::new(JsonStore::new(
      self.open(org_id, db_id)?,
      search,
    )));
    drop(self.json_map.insert((org_id, db_id), Rc::clone(&engine)));
    Ok(engine)
  }

  /// Returns the long-lived [`SearchEngine`] of `(org_id, db_id)`.
  pub(crate) fn open_search(&self, org_id: OrgId, db_id: DatabaseId) -> SearchHandle<B> {
    if let Some(engine) = self.search_map.get(&(org_id, db_id)) {
      return engine;
    }
    let entry = self
      .db_map
      .get(org_id, db_id.get())
      .unwrap_or_else(|| DbMapEntry::identity(db_id.get()));
    let engine = Rc::new(SearchEngine::with_scope(
      self.client.clone(),
      self.keyspace.clone(),
      SearchEngineScope::new(
        org_id,
        db_id.get(),
        entry,
        SEARCH_META_VERSION,
        ValkeySchemaEpoch,
      ),
    ));
    drop(self.search_map.insert((org_id, db_id), Rc::clone(&engine)));
    engine
  }

  /// Marks one client as blocked and pins its queue until the guard drops.
  pub(crate) fn block_guard_queue(&self, queue: &QueueHandle<B>) -> BlockedGuard<'_, B> {
    let logical_key = (queue.org_id(), queue.db_id());
    let phys_key = (queue.org_id(), queue.phys_db());
    self.pin_blocked_queue(logical_key, queue);
    self
      .blocked_client
      .set(self.blocked_client.get().saturating_add(1));
    BlockedGuard {
      backend: self,
      logical_key,
      phys_key,
      queue: Rc::clone(queue),
    }
  }

  /// Number of clients currently blocked in this backend.
  #[inline]
  pub(crate) fn blocked_cnt(&self) -> usize {
    self.blocked_client.get()
  }

  /// Physical scopes holding at least one blocked consumer.
  #[must_use]
  pub fn blocked_scope_li(&self) -> Vec<(OrgId, PhysDb)> {
    self
      .blocked_phys_map
      .borrow()
      .keys()
      .map(|(org, phys)| (*org, *phys))
      .collect()
  }

  /// Drops every cached engine of one `(org_id, db_id)` after `FLUSHDB`.
  pub(crate) fn evict_db(&self, org_id: OrgId, db_id: DatabaseId) {
    let key = (org_id, db_id);
    drop(self.store_map.remove(&key));
    drop(self.queue_map.remove(&key));
    drop(self.json_map.remove(&key));
    drop(self.search_map.remove(&key));
  }

  /// Drops every cached store and queue of `org_id` after `FLUSHALL`.
  pub(crate) fn evict_org(&self, org_id: OrgId) {
    let evicted = self.store_map.remove_where(|(org, _), _| *org == org_id);
    drop(evicted);
    let queue_li = self.queue_map.remove_where(|(org, _), _| *org == org_id);
    drop(queue_li);
    let json_li = self.json_map.remove_where(|(org, _), _| *org == org_id);
    drop(json_li);
    let search_li = self.search_map.remove_where(|(org, _), _| *org == org_id);
    drop(search_li);
  }
}

mod usage;
