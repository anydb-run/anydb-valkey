//! Shared engine state and low-level physical row access.
//!
//! A mutation reads and writes through one optimistic transaction: the
//! metadata row is part of the transaction read set, so a concurrent writer of
//! the same container forces a prewrite conflict instead of a lost update.
//! Read-only commands use one snapshot timestamp for both the metadata row and
//! its chunk rows, so a value is never assembled from two snapshots.

use core::cell::{Cell, RefCell};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, OrgId, TimeoutBudget, tso_physical_ms};
use anydb_kv::{KvClient, MutOp, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg};
use ihash::{HashMap, HashMapExt};

use crate::{
  DbFence, Error, Result, ValkeyKeyspace, ValkeyMeta, ValkeyStorageTransition, ValkeyType,
  decode_meta_with_seq,
  gc::{ExpireHookBox, OrphanRewriteFn},
  gc_permit::ActiveReadTracker,
  hash::{HASH_ENC_EXTERNAL, hash_is_inline, hash_live, hash_row_decode},
  hash_meta::{hash_all_expired, hash_has_deadline},
  key::{
    CONTAINER_INLINE_MAX_BYTES, KEY_HASH_LEN, KeyValue, STRING_CHUNK_BYTES, chunk_key,
    hash_data_start, meta_key, meta_key_hashed, parse_meta_key,
  },
  memory::{MemMut, MemPolicy, OldRow},
  meta::{STRING_ENC_CHUNKED, STRING_ENC_INLINE, STRING_ENC_INT64},
  multi_txn::{
    MetaSeqEntry, TxnLeaseGuard, multi_txn_start_ts, take_active_txn, with_active_batch,
  },
  notify::{NotifyHandle, build_notify_handle},
  number::int64_text,
  phys_db::PhysDb,
  store_ctx::{DeferredExpire, MetaLoad, VersionSeq},
  system_key::{DbMapEntry, wake_signal_key},
};

mod meta;
mod read;

/// Odd additive step of the local sampling seed (golden ratio).
const SAMPLE_SEED_STEP: u64 = 0x9e37_79b9_7f4a_7c15;
/// Bounded count of standalone transactions retained in `meta_seq_map`.
const META_SEQ_BUCKET_CAP: usize = 64;
/// Production sink receiving every post-commit warning label and index names.
pub(crate) type CommitWarnSink = Rc<dyn Fn(&str, &[Box<str>])>;
/// Production sink receiving transitions committed outside a command log.
pub(crate) type StorageUsageSink = Rc<dyn Fn(Vec<ValkeyStorageTransition>)>;
/// Engine bound to one org and database of a Valkey keyspace.
pub struct ValkeyStore<B: KvClient + 'static> {
  pub(crate) backend: B,
  pub(crate) keyspace: ValkeyKeyspace,
  pub(crate) org_id: OrgId,
  /// Logical database selected by the client.
  pub(crate) db_id: DatabaseId,
  /// Physical database that currently backs the logical one.
  ///
  /// `FLUSHDB`, `FLUSHALL` and `SWAPDB` rotate this value in the
  /// `SYS_VALKEY_DB_MAP` row instead of rewriting user rows, so the whole
  /// database switches in one metadata write. The cell lets an engine that
  /// performed the rotation observe the new backend before the cache of its
  /// core is evicted.
  pub(crate) phys_db: Cell<PhysDb>,
  /// Flush epoch observed together with [`Self::phys_db`].
  pub(crate) db_epoch: Cell<u64>,
  /// Test-only wall-clock override; production derives time from the snapshot
  /// or transaction TSO so every core agrees on expiry without a local clock.
  clock: Option<fn() -> u64>,
  /// Latest PD TSO observed by this engine, used to stamp GC enqueue times
  /// and as the cached snapshot of a checked point read.
  pub(crate) last_ts: Cell<u64>,
  /// Latest write commit timestamp observed by this engine.
  pub(crate) last_write_ts: Cell<u64>,
  /// Monotonic local seed of the sampling commands.
  ///
  /// A per-engine counter keeps `RANDOMKEY` varied without spending a TSO round
  /// trip; it is atomic-free because the engine is not shared across threads.
  sample_seed: Cell<u64>,
  /// Largest string stored inline in its metadata row.
  ///
  /// This is the only inline bound of the engine: write paths never apply a
  /// second implicit ceiling such as one physical chunk.
  inline_max_byte: usize,
  /// Transaction-source marker carried by every write of this engine.
  ///
  /// Zero keeps the ordinary SQL source; a replica applier sets it to the
  /// inbound `ReplicaTag` so downstream change streams can drop the loop.
  pub(crate) txn_source: u64,
  /// Expired containers discovered by a foreground read.
  ///
  /// Read commands return immediately and leave their cleanup here; the next
  /// GC drain revalidates and removes them in the background. Entries are
  /// deduplicated by key and the queue is bounded, so a hot read path cannot
  /// accumulate an unbounded backlog of repeated GC mutations.
  pub(crate) deferred_expire: RefCell<DeferredExpire>,
  /// Secondary-index hook of lazy expiry cleanup, installed by the caller.
  ///
  /// Lazy cleanup never silently drops index rows: a pending expiry without a
  /// hook returns an error instead of committing a half-cleaned document.
  pub(crate) expire_hook: RefCell<Option<Rc<ExpireHookBox<B>>>>,
  pub(crate) orphan_rewrite_hook: RefCell<Option<Rc<OrphanRewriteFn<B>>>>,
  /// Number of post-commit hook warnings recorded by this engine.
  pub(crate) commit_warn_cnt: Cell<u64>,
  /// Index names of the last post-commit hook warning.
  pub(crate) commit_warn_name_li: RefCell<Vec<Box<str>>>,
  /// Optional production sink receiving every post-commit warning.
  pub(crate) commit_warn_sink: RefCell<Option<CommitWarnSink>>,
  pub(crate) active_read: Rc<ActiveReadTracker>,
  /// Per-transaction observed `(mod_seq, is_search_kind)` of loaded metadata keys.
  pub(crate) meta_seq_map: RefCell<HashMap<u64, MetaSeqBucket>>,
  /// Flushed streaming-chunk row summaries awaiting their final commit.
  pub(crate) mem_pending: RefCell<HashMap<u64, Vec<MemMut>>>,
  /// Snapshot row facts observed through transaction views, keyed by start TSO.
  pub(crate) txn_read_row: RefCell<TxnReadMap>,
  /// Memory counter rows prefetched with the database-map lease read.
  pub(crate) mem_prefetch: RefCell<MemPrefetchMap>,
  /// Per-org logical memory limit; zero disables the limit.
  pub(crate) max_memory: Cell<u64>,
  /// Eviction policy applied when the org limit would be exceeded.
  pub(crate) max_memory_policy: Cell<MemPolicy>,
  /// Keyspace notification flags and sink shared with the owning core.
  pub(crate) notify: NotifyHandle,
  /// Exact storage transitions staged by an uncommitted transaction.
  pub(crate) usage_txn: RefCell<HashMap<u64, Vec<ValkeyStorageTransition>>>,
  /// Background commit sink used when no command-scoped transition log is active.
  pub(crate) usage_sink: RefCell<Option<StorageUsageSink>>,
}

/// Per-transaction metadata sequence state (`key -> MetaSeqEntry`).
type MetaSeqBucket = HashMap<Vec<u8>, MetaSeqEntry>;
/// Snapshot row facts recorded by transaction start timestamp.
type TxnReadMap = HashMap<u64, HashMap<Vec<u8>, Option<OldRow>>>;
/// Memory counter rows prefetched by transaction start timestamp.
type MemPrefetchMap = HashMap<u64, HashMap<Vec<u8>, Option<Vec<u8>>>>;

/// Version and TTL of one string write.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WriteOpt {
  /// Container version allocated by the transaction.
  pub version: u64,
  /// Absolute expiry deadline, or zero when persistent.
  pub expire_at_ms: u64,
}

/// Read view shared by metadata and chunk row reads.
pub enum View<'a, B: KvClient + 'static> {
  /// Standalone snapshot timestamp and the routing mode of its reads.
  Snapshot {
    /// Snapshot timestamp shared by every row of the read.
    ts: u64,
    /// Routing mode applied to each point read of the snapshot.
    mode: ReadMode,
  },
  /// Transaction snapshot used by read-modify-write commands.
  Txn(&'a TiKvTxn<B>),
}

impl<B: KvClient + 'static> View<'_, B> {
  /// Snapshot timestamp of this view.
  #[inline]
  pub(crate) fn start_ts(&self) -> u64 {
    match self {
      Self::Snapshot { ts, .. } => *ts,
      Self::Txn(txn) => txn.start_ts(),
    }
  }

  /// PD TSO physical milliseconds observed by this view.
  ///
  /// This replaces the former local wall clock: a TTL written on one core and
  /// evaluated on another now uses the same PD-issued time base.
  #[inline]
  pub(crate) fn now_ms(&self) -> u64 {
    tso_physical_ms(self.start_ts())
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Binds one engine to a keyspace, org and database.
  pub fn new(
    backend: B,
    keyspace: ValkeyKeyspace,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> Result<Self> {
    keyspace.validate_org(org_id)?;
    if backend.keyspace().id() != keyspace.codec().id() {
      return Err(Error::Namespace);
    }
    Ok(Self {
      backend,
      keyspace,
      org_id,
      db_id,
      phys_db: Cell::new(PhysDb::identity(db_id.get())),
      db_epoch: Cell::new(0),
      clock: None,
      last_ts: Cell::new(0),
      last_write_ts: Cell::new(0),
      sample_seed: Cell::new(SAMPLE_SEED_STEP),
      inline_max_byte: STRING_CHUNK_BYTES,
      txn_source: 0,
      deferred_expire: RefCell::new(DeferredExpire::default()),
      expire_hook: RefCell::new(None),
      orphan_rewrite_hook: RefCell::new(None),
      commit_warn_cnt: Cell::new(0),
      commit_warn_name_li: RefCell::new(Vec::new()),
      commit_warn_sink: RefCell::new(None),
      active_read: Rc::new(ActiveReadTracker::new()),
      meta_seq_map: RefCell::new(HashMap::new()),
      mem_pending: RefCell::new(HashMap::new()),
      txn_read_row: RefCell::new(HashMap::new()),
      mem_prefetch: RefCell::new(HashMap::new()),
      max_memory: Cell::new(0),
      max_memory_policy: Cell::new(MemPolicy::NoEviction),
      notify: build_notify_handle(),
      usage_txn: RefCell::new(HashMap::new()),
      usage_sink: RefCell::new(None),
    })
  }

  /// Sets the per-org logical memory limit and eviction policy.
  ///
  /// A zero limit disables admission checks. The policy decides whether a
  /// write over the limit is rejected or evicts bounded candidate keys first.
  #[must_use]
  pub fn with_max_memory(self, max_memory: u64, policy: MemPolicy) -> Self {
    self.max_memory.set(max_memory);
    self.max_memory_policy.set(policy);
    self
  }

  /// Configured per-org logical memory limit; zero means unlimited.
  #[inline]
  #[must_use]
  pub fn max_memory(&self) -> u64 {
    self.max_memory.get()
  }

  /// Configured eviction policy.
  #[inline]
  #[must_use]
  pub fn max_memory_policy(&self) -> MemPolicy {
    self.max_memory_policy.get()
  }

  /// Binds the keyspace notification flags and sink of the owning core.
  #[must_use]
  pub fn with_notify(mut self, notify: NotifyHandle) -> Self {
    self.notify = notify;
    self
  }

  /// Sets the largest value stored inline in its metadata row.
  ///
  /// The configured value bounds string inlining. Container kinds additionally
  /// clamp it to [`CONTAINER_INLINE_MAX_BYTES`], so one hash, set, sorted-set or
  /// list rewrite never becomes a 64 KiB metadata row write. Configuration
  /// parsing rejects a zero bound before an engine is built.
  #[must_use]
  pub fn with_inline_max_byte(mut self, inline_max_byte: usize) -> Self {
    self.inline_max_byte = inline_max_byte;
    self
  }

  /// Whether one string value of `byte_len` bytes goes into the metadata row.
  ///
  /// `SET`, `APPEND`, `SETRANGE`, `SETBIT` and `BITFIELD` share this single
  /// decision, so the same length always selects the same encoding on every
  /// write path.
  #[inline]
  #[must_use]
  pub(crate) fn inline_fit(&self, byte_len: usize) -> bool {
    byte_len <= self.inline_max_byte
  }

  /// Stamps one transaction-source marker onto every write of this engine.
  ///
  /// A replica applier passes its inbound `ReplicaTag`, so a downstream change
  /// stream can recognise and drop the write it originated. Zero keeps the
  /// ordinary SQL source and writes no marker.
  #[must_use]
  pub fn with_txn_source(mut self, tag: u64) -> Self {
    self.txn_source = tag;
    self
  }

  /// Binds the org generation without changing the physical database space or id.
  #[must_use]
  pub fn with_org_gen(self, org_gen: u64) -> Self {
    self.phys_db.set(self.phys_db.get().with_gen(org_gen));
    self
  }

  /// Binds the resolved `SYS_VALKEY_DB_MAP` entry of the logical database.
  ///
  /// An engine created by [`Self::new`] maps a logical database onto the same
  /// physical identifier, which is the identity relation used when the map has
  /// no row. A caller that resolved a rotated row passes its physical id and
  /// epoch here before the first row is built.
  #[must_use]
  pub fn with_db_map(self, entry: DbMapEntry) -> Self {
    self.phys_db.set(entry.phys);
    self.db_epoch.set(entry.db_epoch);
    self
  }

  /// Largest value stored inline in its metadata row.
  #[inline]
  #[must_use]
  pub fn inline_max_byte(&self) -> usize {
    self.inline_max_byte
  }

  /// Largest hash, set, sorted-set or list payload kept inline.
  ///
  /// Strings keep the full configured bound because a single string rewrite is
  /// one row; a container rewrite rewrites every field, so it is capped far
  /// lower to avoid turning one member update into a 64 KiB row write.
  #[inline]
  #[must_use]
  pub(crate) fn container_inline_max_byte(&self) -> usize {
    self.inline_max_byte.min(CONTAINER_INLINE_MAX_BYTES)
  }

  /// Physical database that currently backs the logical database.
  #[inline]
  #[must_use]
  pub fn phys_db(&self) -> PhysDb {
    self.phys_db.get()
  }

  /// Resolved map entry currently bound by this engine.
  #[inline]
  #[must_use]
  pub fn db_map_entry(&self) -> DbMapEntry {
    DbMapEntry {
      phys: self.phys_db.get(),
      db_epoch: self.db_epoch.get(),
    }
  }

  /// Replaces the resolved database-map entry in place after a rotation.
  #[inline]
  pub fn set_db_map(&self, entry: DbMapEntry) {
    self.phys_db.set(entry.phys);
    self.db_epoch.set(entry.db_epoch);
  }

  /// Map fence expected by every write transaction of this engine.
  #[inline]
  #[must_use]
  pub(crate) fn bound_fence(&self) -> DbFence {
    DbFence {
      logical_db_id: self.db_id.get(),
      entry: self.db_map_entry(),
    }
  }

  /// Flush epoch observed at the last resolution.
  #[inline]
  #[must_use]
  pub fn db_epoch(&self) -> u64 {
    self.db_epoch.get()
  }

  /// Overrides the wall clock, used by deterministic tests.
  #[must_use]
  pub fn with_clock(mut self, clock: fn() -> u64) -> Self {
    self.clock = Some(clock);
    self
  }

  /// Org bound to this engine.
  #[inline]
  #[must_use]
  pub const fn org_id(&self) -> OrgId {
    self.org_id
  }

  /// Database bound to this engine.
  #[inline]
  #[must_use]
  pub const fn db_id(&self) -> DatabaseId {
    self.db_id
  }

  /// Keyspace bound to this engine.
  #[inline]
  #[must_use]
  pub const fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Current time in Unix milliseconds of one read view.
  #[inline]
  pub fn now_ms(&self, view: &View<'_, B>) -> u64 {
    self.clock.map_or_else(|| view.now_ms(), |clock| clock())
  }

  /// Whether deterministic tests replaced the wall clock.
  #[inline]
  pub(crate) fn clock_overridden(&self) -> bool {
    self.clock.is_some()
  }

  /// Enqueue stamp of one GC task: the latest observed complete TSO.
  ///
  /// Every observation point of [`Self::last_ts`] is either a transaction
  /// start, a commit timestamp or a fresh PD read, so the stamp is always a
  /// current full TSO. Millisecond truncation or a stale value would shift the
  /// lease window the drain later honours.
  #[inline]
  #[must_use]
  pub fn gc_enqueue_ts(&self) -> u64 {
    self.last_ts.get()
  }

  /// Latest PD TSO observed by this engine.
  #[inline]
  pub(crate) fn last_ts(&self) -> u64 {
    self.last_ts.get()
  }

  /// Latest write commit timestamp observed by this engine.
  #[inline]
  #[must_use]
  pub fn last_write_ts(&self) -> u64 {
    self.last_write_ts.get()
  }

  /// Records the commit timestamp of a write that just succeeded.
  ///
  /// A later point read can start from this timestamp instead of allocating a
  /// new one: the commit is already visible at its own commit timestamp, so
  /// `RcCheckTs` accepts the read unless a still newer commit raced it.
  #[inline]
  pub(crate) fn observe_commit_ts(&self, commit_ts: u64) {
    self.last_ts.set(commit_ts);
    self.last_write_ts.set(commit_ts);
  }

  /// Refreshes the observed TSO without allocating a container version.
  pub(crate) async fn observe_tso(&self) -> Result<()> {
    let ts = self.backend.tso().await?;
    self.last_ts.set(ts);
    Ok(())
  }

  /// Advances the atomic-free local seed of the sampling commands.
  #[inline]
  pub(crate) fn next_sample_seed(&self) -> u64 {
    let next = self.sample_seed.get().wrapping_add(SAMPLE_SEED_STEP);
    self.sample_seed.set(next);
    next
  }

  /// Logical metadata key of one user key.
  pub(crate) fn meta_key_of(&self, key: &[u8]) -> Vec<u8> {
    meta_key(self.org_id, self.phys_db.get(), key)
  }

  /// Pins the metadata row of one container with an exclusive lock.
  ///
  /// External-row writers (`HSET`/`HDEL`/`SADD`/`SREM`/`SPOP`/`ZADD`/`ZREM`/
  /// `LSET`/AutoID) do not rewrite the metadata row of a sharded container, so
  /// without this lock a concurrent `DEL` or lazy expiry could delete the row
  /// and strand the rows they commit. The lock mutation makes the prewrite
  /// reject the write on a newer metadata version or a competing lock, so the
  /// conflict surfaces as a transaction conflict instead of a dropped version.
  ///
  /// The client uses an exclusive lock because shared-lock mutations
  /// require transaction protocol v2 and would force external writes into
  /// two-phase commit. The contention domain stays one container, never the
  /// database map: writers of different keys take distinct metadata rows.
  pub fn share_meta(&self, key: &[u8], mutation_li: &mut Vec<MutationEntry>) {
    let meta_key = self.meta_key_of(key);
    if !mutation_li.iter().any(|entry| entry.key == meta_key) {
      mutation_li.push(MutationEntry::lock(&meta_key));
    }
  }

  /// Builds a meta key from an opaque scan cursor.
  pub(crate) fn meta_key_of_cursor(&self, hash8: &[u8; KEY_HASH_LEN], key: &[u8]) -> Vec<u8> {
    meta_key_hashed(self.org_id, self.phys_db.get(), hash8, key)
  }

  /// Starts one standalone optimistic transaction outside any `MULTI`/`EXEC` batch.
  pub async fn begin_standalone_txn(&self) -> Result<TiKvTxn<B>> {
    let mut cfg = TxnCfg::optimistic();
    if self.txn_source != 0 {
      cfg.txn_source = self.txn_source;
    }
    let txn = Box::pin(TiKvTxn::begin(
      self.backend.clone(),
      cfg,
      TimeoutBudget::empty(),
    ))
    .await?;
    self.last_ts.set(txn.start_ts());
    Ok(txn)
  }

  /// Starts one optimistic transaction for a read-modify-write command,
  /// reusing the active `MULTI`/`EXEC` transaction when one is open.
  pub async fn begin_txn(&self) -> Result<TiKvTxn<B>> {
    if let Some(txn) = take_active_txn::<B>() {
      self.last_ts.set(txn.start_ts());
      return Ok(txn);
    }
    self.begin_standalone_txn().await
  }

  /// Version of one container write inside an already started transaction.
  ///
  /// The first allocation reuses `alloc`'s transaction start timestamp, cutting
  /// one PD TSO round trip. A transaction that writes two containers (`SMOVE`,
  /// for example) or spans multiple commands in `MULTI`/`EXEC` needs a distinct
  /// globally unique version for every later container, so only the very first
  /// allocation in the transaction reuses `start_ts`.
  pub(crate) async fn next_version_from_txn(
    &self,
    alloc: &mut VersionSeq<'_, B>,
    old: Option<&ValkeyMeta>,
  ) -> Result<u64> {
    let reuse_allowed = if multi_txn_start_ts::<B>() == Some(alloc.txn.start_ts()) {
      alloc.seq == 0
        && alloc.txn.start_ts() != 0
        && with_active_batch::<B, bool>(|batch| {
          if batch.used_start_ts_version {
            false
          } else {
            batch.used_start_ts_version = true;
            true
          }
        })
        .unwrap_or(false)
    } else {
      alloc.seq == 0 && alloc.txn.start_ts() != 0
    };
    let version = if reuse_allowed {
      alloc.seq = 1;
      alloc.txn.start_ts()
    } else {
      let version = self.backend.tso().await?;
      alloc.seq = alloc.seq.saturating_add(1);
      version
    };
    if version == 0 || old.is_some_and(|meta| version <= meta.version) {
      return Err(Error::VersionReuse);
    }
    Ok(version)
  }

  /// Version of a single container write inside one transaction.
  pub async fn next_version(&self, txn: &TiKvTxn<B>, old: Option<&ValkeyMeta>) -> Result<u64> {
    let mut alloc = VersionSeq::new(txn);
    self.next_version_from_txn(&mut alloc, old).await
  }
  /// Reads one reserved system row through `view`.
  pub(crate) async fn view_get_system(
    &self,
    view: &View<'_, B>,
    key: Vec<u8>,
  ) -> Result<Option<Vec<u8>>> {
    self.keyspace.guard_system_key(self.org_id, &key)?;
    Ok(self.view_get_raw(view, vec![key]).await?.pop().flatten())
  }

  /// Scans one logical user range through `view`.
  pub async fn view_scan(
    &self,
    view: &View<'_, B>,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self
      .view_scan_phys(view, self.phys_db.get(), begin, end, limit)
      .await
  }

  /// Scans one logical user range of an explicit physical database.
  pub async fn view_scan_phys(
    &self,
    view: &View<'_, B>,
    phys: PhysDb,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self
      .keyspace
      .guard_user_range(self.org_id, phys, begin, end)?;
    match view {
      View::Snapshot { ts, mode } => {
        if let Some(guard) = TxnLeaseGuard::<B>::take()
          && let Some(txn) = guard.txn()
        {
          return Ok(txn.scan(begin, end, limit).await?);
        }
        Ok(
          self
            .backend
            .scan(ScanReq {
              begin: begin.to_vec(),
              end: end.to_vec(),
              limit,
              ts: *ts,
              mode: *mode,
              busy_threshold_ms: 0,
              not_fill_cache: false,
              request_source: "valkey".into(),
              budget: TimeoutBudget::empty(),
              now: Instant::now(),
            })
            .await?,
        )
      }
      View::Txn(txn) => {
        let pair_li = txn.scan(begin, end, limit).await?;
        self.record_txn_scan(txn.start_ts(), &pair_li);
        Ok(pair_li)
      }
    }
  }

  /// Scans one logical user range in descending key order through `view`.
  pub async fn view_scan_reverse(
    &self,
    view: &View<'_, B>,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self
      .keyspace
      .guard_user_range(self.org_id, self.phys_db.get(), begin, end)?;
    match view {
      View::Snapshot { ts, mode } => {
        if let Some(guard) = TxnLeaseGuard::<B>::take()
          && let Some(txn) = guard.txn()
        {
          return Ok(txn.scan_reverse(begin, end, limit).await?);
        }
        Ok(
          self
            .backend
            .scan_reverse(ScanReq {
              begin: begin.to_vec(),
              end: end.to_vec(),
              limit,
              ts: *ts,
              mode: *mode,
              busy_threshold_ms: 0,
              not_fill_cache: false,
              request_source: "valkey".into(),
              budget: TimeoutBudget::empty(),
              now: Instant::now(),
            })
            .await?,
        )
      }
      View::Txn(txn) => {
        let pair_li = txn.scan_reverse(begin, end, limit).await?;
        self.record_txn_scan(txn.start_ts(), &pair_li);
        Ok(pair_li)
      }
    }
  }

  /// Scans one org-scoped reserved system range in descending key order.
  pub(crate) async fn view_scan_system_reverse(
    &self,
    view: &View<'_, B>,
    prefix: &[u8],
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self
      .keyspace
      .guard_system_range(self.org_id, prefix, begin, end)?;
    match view {
      View::Snapshot { ts, mode } => {
        if let Some(guard) = TxnLeaseGuard::<B>::take()
          && let Some(txn) = guard.txn()
        {
          return Ok(txn.scan_reverse(begin, end, limit).await?);
        }
        Ok(
          self
            .backend
            .scan_reverse(ScanReq {
              begin: begin.to_vec(),
              end: end.to_vec(),
              limit,
              ts: *ts,
              mode: *mode,
              busy_threshold_ms: 0,
              not_fill_cache: false,
              request_source: "valkey".into(),
              budget: TimeoutBudget::empty(),
              now: Instant::now(),
            })
            .await?,
        )
      }
      View::Txn(txn) => Ok(txn.scan_reverse(begin, end, limit).await?),
    }
  }
}

/// Hash prefix and user bytes of one logical meta key.
pub(crate) type MetaSplit<'a> = ([u8; KEY_HASH_LEN], &'a [u8]);

/// Last occurrence index of every distinct key in one multi-key write.
///
/// Valkey applies duplicate keys in argument order and keeps the last value,
/// so callers only materialise the final occurrence of each key.
pub(crate) fn pair_last_index_li(pair_li: &[KeyValue]) -> Vec<usize> {
  let mut last_idx: HashMap<&[u8], usize> = HashMap::with_capacity(pair_li.len());
  for (idx, (key, _)) in pair_li.iter().enumerate() {
    last_idx.insert(key.as_slice(), idx);
  }
  let mut idx_li: Vec<usize> = last_idx.into_values().collect();
  idx_li.sort_unstable();
  idx_li
}

/// Whether one container TTL already elapsed.
pub(crate) fn is_expired(meta: &ValkeyMeta, now_ms: u64) -> bool {
  meta.expire_at_ms != 0 && meta.expire_at_ms <= now_ms
}

pub use crate::number::int64_value;
