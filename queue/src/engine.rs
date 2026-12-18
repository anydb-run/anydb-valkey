//! Per-core queue engine delegating every storage primitive to `ValkeyStore`.
//!
//! The queue owns no physical layout of its own: a transaction, metadata
//! load, metadata write, GC enqueue and commit all reuse the shared store
//! helpers. What remains here is the per-core waiter registry, the key-wake
//! inbox and the AutoID cache that only make sense on one worker core.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
};
use std::{collections::BTreeMap, rc::Rc};

use anydb_autoid::{BoundedAutoIdCache, TiKvAutoIdStore};
use anydb_base::{DatabaseId, OrgId, cpu};
use anydb_cdc::{WatchEvent, WatchKind};
use anydb_kv::{KvClient, MutationEntry, TiKvTxn};
pub(crate) use anydb_valkey_store::View;
use anydb_valkey_store::{
  DbMapEntry, Error as StoreError, PhysDb, SubTag, TxnHook, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, ValkeyType, counter_slot_key, hash_data_end, key_hash8, sub_key,
};
use hio::r#trait::RemoteWake;
use hio_sync::AbortToken;
use ihash::{HashMap, HashMapExt, HashSet};

use crate::{
  block::{BlockGuard, BlockState},
  cfg::QueueCfg,
  error::{Error, Result},
  wake::{KeyWakeHandle, KeyWakeInbox, KeyWakeMsg, NoopWake, WakeSlot},
};

/// One open transaction together with its pending mutation batch.
pub(crate) struct TxnCtx<'a, B: KvClient + 'static> {
  /// Transaction snapshot shared by every read of this command.
  pub txn: &'a TiKvTxn<B>,
  /// Mutations committed when the command finishes.
  pub mutation_li: &'a mut Vec<MutationEntry>,
  /// Whether this command already allocated a container version.
  pub version_used: Cell<bool>,
}

impl<'a, B: KvClient + 'static> TxnCtx<'a, B> {
  /// Builds one context.
  #[inline]
  pub(crate) fn new(txn: &'a TiKvTxn<B>, mutation_li: &'a mut Vec<MutationEntry>) -> Self {
    Self {
      txn,
      mutation_li,
      version_used: Cell::new(false),
    }
  }

  /// Borrows this transaction as a store read view.
  #[inline]
  pub(crate) fn view(&self) -> View<'_, B> {
    View::Txn(self.txn)
  }
}

/// No-op hook of a queue command that maintains no secondary index.
struct NoHook;

impl<B: KvClient + 'static> TxnHook<B> for NoHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<B>,
    _key_li: &'a [&'a [u8]],
  ) -> CoreResult<Vec<Box<str>>, Error> {
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> CoreResult<(), Error> {
    Ok(())
  }
}

/// One queue engine bound to an org and database of a Valkey keyspace.
pub struct ValkeyQueue<B: KvClient + 'static, W: RemoteWake = NoopWake> {
  pub(crate) cfg: QueueCfg,
  /// Blocked consumers registered by this core.
  pub(crate) block: Rc<RefCell<BlockState>>,
  /// Owned or server-shared wake inbox of this core.
  pub(crate) key_wake: WakeSlot<W>,
  /// Owned producer handles of the other worker cores.
  pub(crate) fanout: Vec<KeyWakeHandle<W>>,
  /// Shared Valkey storage engine.
  pub(crate) store: ValkeyStore<B>,
  /// Lock-free AutoID windows used by hot queues.
  pub(crate) autoid: BoundedAutoIdCache<TiKvAutoIdStore<B>>,
  /// Append observations used to promote a hot queue.
  pub(crate) append_cnt: RefCell<HashMap<[u8; 8], u64>>,
  /// User key of versions whose owning rewrite future was cancelled.
  pub(crate) orphan_rewrite: RefCell<BTreeMap<u64, Vec<u8>>>,
  /// Whether the backend dropped this engine after a rotation or flush.
  ///
  /// A blocked command holds its engine `Rc` across the wait, so it must learn
  /// that the engine is no longer the one reachable through the backend and
  /// reopen a fresh binding instead of re-parking forever.
  pub(crate) binding_stale: Cell<bool>,
}

impl<B: KvClient + 'static> ValkeyQueue<B, NoopWake> {
  /// Binds one engine to a keyspace, org, database and configuration.
  pub fn new(
    backend: B,
    keyspace: ValkeyKeyspace,
    org_id: OrgId,
    db_id: DatabaseId,
    cfg: QueueCfg,
  ) -> Result<Self> {
    cfg.validate()?;
    let store = ValkeyStore::new(backend.clone(), keyspace, org_id, db_id)?;
    let autoid = BoundedAutoIdCache::new(TiKvAutoIdStore::new(backend), cfg.autoid)?;
    Ok(Self {
      cfg,
      block: Rc::new(RefCell::new(BlockState::new())),
      key_wake: WakeSlot::Owned(Box::new(KeyWakeInbox::<NoopWake>::new())),
      fanout: Vec::new(),
      store,
      autoid,
      append_cnt: RefCell::new(HashMap::with_capacity(16)),
      orphan_rewrite: RefCell::new(BTreeMap::new()),
      binding_stale: Cell::new(false),
    })
  }
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Overrides the wall clock, used by deterministic tests.
  #[must_use]
  pub fn with_clock(mut self, clock: fn() -> u64) -> Self {
    self.store = self.store.with_clock(clock);
    self
  }

  /// Stamps one transaction-source marker onto every write of this engine.
  ///
  /// A replica applier passes its inbound `ReplicaTag`, so a downstream change
  /// stream can recognise and drop the write it originated.
  #[must_use]
  pub fn with_txn_source(mut self, tag: u64) -> Self {
    self.store = self.store.with_txn_source(tag);
    self
  }

  /// Org bound to this engine.
  #[inline]
  #[must_use]
  pub fn org_id(&self) -> OrgId {
    self.store.org_id()
  }

  /// Logical database selected by the client.
  #[inline]
  #[must_use]
  pub fn db_id(&self) -> DatabaseId {
    self.store.db_id()
  }

  /// Physical database currently backing the logical one.
  #[inline]
  #[must_use]
  pub fn phys_db(&self) -> PhysDb {
    self.store.phys_db()
  }

  /// Database map epoch bound to this engine.
  #[inline]
  #[must_use]
  pub fn db_epoch(&self) -> u64 {
    self.store.db_epoch()
  }

  /// Marks this engine as dropped from its backend after a rotation or flush.
  #[inline]
  pub fn mark_binding_stale(&self) {
    self.binding_stale.set(true);
  }

  /// Whether the backend already dropped this engine.
  #[inline]
  #[must_use]
  pub fn binding_stale(&self) -> bool {
    self.binding_stale.get()
  }

  /// Binds the org generation without changing the physical database space or id.
  #[must_use]
  pub fn with_org_gen(mut self, org_gen: u64) -> Self {
    self.store = self.store.with_org_gen(org_gen);
    self
  }

  /// Binds the resolved `SYS_VALKEY_DB_MAP` entry of the logical database.
  #[must_use]
  pub fn with_db_map(mut self, entry: DbMapEntry) -> Self {
    self.store = self.store.with_db_map(entry);
    self
  }

  /// Resolved `SYS_VALKEY_DB_MAP` entry bound by this engine.
  #[inline]
  #[must_use]
  pub fn db_map_entry(&self) -> DbMapEntry {
    self.store.db_map_entry()
  }

  /// Replaces the resolved database-map entry in place after a rotation.
  #[inline]
  pub fn set_db_map(&self, entry: DbMapEntry) {
    self.store.set_db_map(entry);
  }

  /// Keyspace bound to this engine.
  #[inline]
  #[must_use]
  pub fn keyspace(&self) -> &ValkeyKeyspace {
    self.store.keyspace()
  }

  /// Runtime tunables of this engine.
  #[inline]
  #[must_use]
  pub const fn cfg(&self) -> &QueueCfg {
    &self.cfg
  }

  /// Current time in Unix milliseconds of one read view.
  #[inline]
  pub(crate) fn now_ms(&self, view: &View<'_, B>) -> u64 {
    self.store.now_ms(view)
  }

  /// Chunk width used by list chunk arithmetic.
  ///
  /// `cfg.validate` bounds it to `1..=DEFAULT_CHUNK_ITEM_MAX`, so the cast is
  /// always lossless.
  #[inline]
  pub(crate) fn chunk(&self) -> i64 {
    self.cfg.chunk_item_max as i64
  }

  /// Largest inline list payload after the container ceiling is applied.
  ///
  /// A caller that passes a string-sized bound still gets the container cap,
  /// so one list rewrite never materializes a 64 KiB metadata row.
  #[inline]
  pub(crate) fn inline_max(&self) -> usize {
    self
      .cfg
      .inline_max_bytes
      .min(anydb_valkey_store::CONTAINER_INLINE_MAX_BYTES)
  }

  /// Complete 64-bit start TSO of the transaction enqueueing a GC task.
  ///
  /// The GC lease window and every read barrier compare full TSOs, so a
  /// millisecond-truncated stamp would pass those gates immediately.
  #[inline]
  pub(crate) fn gc_ts(&self, ctx: &TxnCtx<'_, B>) -> u64 {
    ctx.txn.start_ts()
  }

  /// Logical start of the data rows of one version.
  #[inline]
  pub(crate) fn data_start(&self, version: u64) -> Vec<u8> {
    sub_key(self.org_id(), self.phys_db(), version, SubTag::Data, b"")
  }

  /// Logical end of every data row of one version.
  #[inline]
  pub(crate) fn data_end(&self, version: u64) -> Vec<u8> {
    hash_data_end(self.org_id(), self.phys_db(), version)
  }

  /// Logical key of one counter shard.
  #[inline]
  pub(crate) fn counter_key(&self, version: u64, slot: u8) -> Vec<u8> {
    counter_slot_key(self.org_id(), self.phys_db(), version, slot)
  }

  /// Queues the external rows of one replaced version for background cleanup.
  ///
  /// The shared `ValkeyMeta` owns the single truth of whether a container has
  /// external rows, so no encoding can leak a version because this plane
  /// forgot its layout.
  ///
  /// `enqueued_ts` is the complete, untruncated start TSO of the transaction
  /// that replaces the version; the GC lease window compares full TSOs.
  pub(crate) fn push_version_gc(
    &self,
    old: &ValkeyMeta,
    enqueued_ts: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if !old.owns_external_rows() {
      return Ok(());
    }
    self
      .store
      .push_gc_task(old.version, enqueued_ts, mutation_li)?;
    Ok(())
  }

  /// Allocates one globally unique container version inside `ctx`.
  ///
  /// The first allocation reuses the transaction start timestamp. A command
  /// that writes several containers needs a distinct version per container, so
  /// a later allocation asks a fresh probe transaction for a strictly newer
  /// timestamp instead of reusing the start of the current one.
  pub(crate) async fn alloc_version(
    &self,
    ctx: &TxnCtx<'_, B>,
    old: Option<&ValkeyMeta>,
  ) -> Result<u64> {
    if !ctx.version_used.replace(true) {
      return Ok(self.store.next_version(ctx.txn, old).await?);
    }
    let probe = self.store.begin_txn().await?;
    // Passing the replaced container keeps the `VersionReuse` guard on the
    // second allocation instead of trusting the probe timestamp blindly.
    let version = self.store.next_version(&probe, old).await?;
    drop(probe);
    Ok(version)
  }

  /// Drops one container, reclaiming every stream group version it owns.
  ///
  /// The store drop itself scans a stream's group family and queues every
  /// independent pending-list version, so this path stays one shared call for
  /// every container kind and every command plane.
  pub(crate) async fn drop_container(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
  ) -> Result<()> {
    self.store.push_drop(key, meta, ctx.mutation_li).await?;
    self.forget_append(key);
    Ok(())
  }

  /// Drops every expired container found while loading metadata.
  pub(crate) async fn drop_expired(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    expired_li: &[(Vec<u8>, ValkeyMeta)],
  ) -> Result<()> {
    for (key, meta) in expired_li {
      cpu::checkpoint()?;
      self.drop_container(ctx, key, meta).await?;
    }
    Ok(())
  }

  /// Replaces the per-core wake inbox with one shared with the server.
  ///
  /// A shared inbox gives every other core an owned producer handle before
  /// this engine moves onto its own worker, and the owning core's pump drains
  /// it once per round. When it is not supplied the engine keeps its own inbox
  /// and drains it synchronously.
  #[must_use]
  pub fn with_wake_inbox(mut self, inbox: Rc<KeyWakeInbox<W>>) -> Self {
    self.key_wake = WakeSlot::Shared(inbox);
    self
  }

  /// Thread-safe handle that any core can use to wake this core.
  #[inline]
  #[must_use]
  pub fn wake_handle(&self) -> KeyWakeHandle<W> {
    self.key_wake.get().handle()
  }

  /// Installs the producer handles of the other worker cores.
  ///
  /// A push then broadcasts one key notification to every remote inbox, so a
  /// waiter parked on another core is reached without a shared key registry.
  /// The handles must not include this core's own inbox, which is always
  /// notified locally.
  #[must_use]
  pub fn with_wake_fanout(mut self, fanout: Vec<KeyWakeHandle<W>>) -> Self {
    self.fanout = fanout;
    self
  }

  /// Whether any cross-core notification is still queued.
  #[inline]
  #[must_use]
  pub fn wake_pending(&self) -> bool {
    self.key_wake.get().has_pending()
  }

  /// Drains cross-core notifications and resolves the matching local waiters.
  pub fn pump_wake(&self) -> usize {
    self.pump_wake_abort_opt(None)
  }

  /// Drains cross-core notifications until `abort` fires.
  pub fn pump_wake_abort(&self, abort: &AbortToken) -> usize {
    self.pump_wake_abort_opt(Some(abort))
  }

  fn pump_wake_abort_opt(&self, abort: Option<&AbortToken>) -> usize {
    let mut cnt = 0;
    loop {
      if abort.is_some_and(|abort| abort.check().is_err()) {
        break;
      }
      let Some(msg) = self.key_wake.get().try_pop() else {
        break;
      };
      self.dispatch_wake(msg);
      cnt += 1;
    }
    cnt
  }

  /// Wakes up to `cnt` waiters registered on one key.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure so a caller never believes a blocked
  /// consumer on another core was reached when the wake syscall failed.
  pub(crate) fn dispatch_key(&self, key: &[u8], cnt: usize) -> Result<()> {
    if cnt == 0 {
      return Ok(());
    }
    let org_id = self.org_id();
    let phys_db = self.phys_db();
    let db_epoch = self.db_epoch();
    let hash = key_hash8(key);
    self
      .key_wake
      .get()
      .wake_scoped(org_id, phys_db, Some(db_epoch), hash, cnt)?;
    for handle in &self.fanout {
      handle.wake_scoped(org_id, phys_db, Some(db_epoch), hash, cnt)?;
    }
    // A core-level pump owns every shared inbox that carries a scheduler
    // signal; draining it here would dispatch a peer-targeted message into
    // this queue only. An owned inbox without a pump keeps the synchronous
    // drain.
    if !self.key_wake.get().has_pump_signal() {
      self.pump_wake();
    }
    Ok(())
  }

  /// Dispatches one already drained scoped key notification to this queue's waiters.
  ///
  /// Notifications targeting another org, physical database or map epoch
  /// are ignored so a shared inbox can never cross-wake an unrelated waiter.
  pub fn dispatch_wake(&self, msg: KeyWakeMsg) -> usize {
    if msg.org_id != self.org_id()
      || msg.phys_db != self.phys_db()
      || msg.db_epoch.is_some_and(|epoch| epoch != self.db_epoch())
    {
      return 0;
    }
    let wake_cnt = usize::try_from(msg.wake_cnt).unwrap_or(usize::MAX);
    self.block.borrow_mut().dispatch(msg.key_hash, wake_cnt)
  }

  /// Wakes local waiters of one key without broadcasting across cores.
  pub fn dispatch_local(&self, key: &[u8], wake_cnt: usize) -> usize {
    if wake_cnt == 0 {
      return 0;
    }
    self.block.borrow_mut().dispatch(key_hash8(key), wake_cnt)
  }

  /// Wakes every waiter registered on one key.
  ///
  /// Stream entries are retained after a read, so one append must let every
  /// blocked reader recheck the key instead of serving only the oldest one.
  ///
  /// # Errors
  ///
  /// Forwards the remote wake failure.
  pub(crate) fn dispatch_key_all(&self, key: &[u8]) -> Result<()> {
    self.dispatch_key(key, usize::MAX)
  }

  /// Translates one CDC key event into local waiter wakeups.
  ///
  /// Only blocking list and stream readers are routed; a metadata
  /// invalidation or an unrelated consumer class is ignored. Returns the
  /// number of events handled.
  ///
  /// # Errors
  ///
  /// Forwards a cross-core wake failure instead of reporting the event as
  /// unhandled and losing it silently.
  pub fn on_watch_event(&self, event: &WatchEvent) -> Result<usize> {
    let Some(key) = event.key() else {
      return Ok(0);
    };
    match event.kind {
      WatchKind::BlockingList => self.dispatch_key(key, 1).map(|()| 1),
      WatchKind::StreamRead => self.dispatch_key_all(key).map(|()| 1),
      WatchKind::SysMeta | WatchKind::Generic => Ok(0),
    }
  }

  /// Wakes every parked consumer of this queue so each rechecks its keys.
  ///
  /// The wake covers the key hashes of the live registrations only, so a
  /// long-lived queue never forgets a waiter behind a capacity bound. Spurious
  /// wakes re-park, so waking all is safe and closes the window between waiter
  /// registration and feed open.
  pub fn wake_all_blocked(&self) -> usize {
    let hash_li = self.block.borrow().key_hash_li();
    let mut state = self.block.borrow_mut();
    hash_li
      .into_iter()
      .map(|hash| state.dispatch(hash, usize::MAX))
      .sum()
  }

  /// Registers one waiter and returns its RAII guard.
  pub(crate) fn register_guard(&self, key_li: &[Vec<u8>]) -> BlockGuard {
    BlockGuard::register(Rc::clone(&self.block), key_li)
  }

  /// Number of blocked waiters currently registered.
  #[must_use]
  pub fn blocked_cnt(&self) -> usize {
    self.block.borrow().len()
  }

  /// `DEL`: removes containers and queues their external versions for GC.
  ///
  /// A deleted stream also owns independent consumer-group versions, so the
  /// queue collects them from the group rows and hands every one to the shared
  /// GC queue instead of leaving the sub-rows behind as permanent orphans.
  pub async fn del(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    self.del_with_hook(key_li, &NoHook).await
  }

  /// `DEL` with a secondary-index hook running in the same transaction.
  pub async fn del_with_hook<H, E>(&self, key_li: &[Vec<u8>], hook: &H) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<StoreError> + From<H::Error>,
  {
    let mut seen: HashSet<&[u8]> = HashSet::default();
    let mut unique_key_li = Vec::with_capacity(key_li.len());
    for key in key_li {
      if seen.insert(key.as_slice()) {
        unique_key_li.push(key.clone());
      }
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let (meta_li, expired_li) = self
      .store
      .load_meta_view(&ctx.view(), &unique_key_li)
      .await?;
    self.drop_expired(&mut ctx, &expired_li).await?;
    let mut cnt = 0_u64;
    // Expired hash and json keys still own index rows, so their deletion must
    // reach the hook even though their metadata slots already became `None`.
    let mut hook_key_li: Vec<&[u8]> = expired_li
      .iter()
      .filter(|(_, meta)| matches!(meta.kind, ValkeyType::Hash | ValkeyType::Json))
      .map(|(key, _)| key.as_slice())
      .collect();
    for (key, meta) in unique_key_li.iter().zip(meta_li) {
      cpu::checkpoint().map_err(Error::from)?;
      let Some(meta) = meta else {
        continue;
      };
      if matches!(meta.kind, ValkeyType::Hash | ValkeyType::Json) {
        hook_key_li.push(key.as_slice());
      }
      self.drop_container(&mut ctx, key, &meta).await?;
      cnt = cnt.saturating_add(1);
    }
    self
      .store
      .finish_txn_with_hook(txn, mutation_li, &hook_key_li, hook)
      .await?;
    Ok(cnt)
  }
}
