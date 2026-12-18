//! Optimistic transaction state and watched-key snapshot versions.
//!
//! A `WATCH` records the current [`ValkeyMeta::version`] of every
//! `(org, database, key)` in the scope of the session. `EXEC` re-reads the
//! same versions from one snapshot and aborts when any key was created,
//! replaced, deleted or recreated through expiry by another connection, another
//! core or another compute node. A per-core stamp registry additionally catches
//! same-core writes that do not rewrite the metadata row, and is bumped by
//! foreground writes (`mark_key_changed`) and CDC events (`on_watch_event`).
//! The registry stays a plain `RefCell` map with no lock or atomic on the hot
//! path; every watched scope carries a holder count, so the last `EXEC`,
//! `DISCARD`, `UNWATCH`, `SELECT`, `RESET` or disconnect removes it instead of
//! growing the map forever.
//!
//! [`ValkeyMeta::version`]: anydb_valkey_store::ValkeyMeta

use core::{cell::RefCell, mem::size_of};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::{GcPd, KvClient, TiKvTxn};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, DbMapEntry, PhysDb, View, counter_slot_key, db_map_key,
  is_sharded_counter_container, meta_key, org_gen_key,
};
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{error::Result, server::ValkeyServer};

/// Fixed org and database header of one watched scope key.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct ScopeHead {
  org_id: U64,
  db_id: U64,
}

/// Byte length of the org and database header of one scope key.
const SCOPE_HEADER: usize = size_of::<ScopeHead>();
const _: () = assert!(SCOPE_HEADER == 16);

/// Snapshot state observed for one existing key at `WATCH` time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WatchSnapshot {
  /// Metadata container version.
  pub version: u64,
  /// Monotonic metadata modification sequence persisted in `MetaHeader::reserved`.
  pub mod_seq: u32,
  /// All 64 shard counter counts when the watched key is a sharded Set/Hash/ZSet/AutoID-List.
  pub counter_slot_li: Option<Vec<i64>>,
  /// Latest committed sharded wake signal timestamp for ABA detection on sharded containers.
  pub wake_ts: u64,
}

/// One key observed by `WATCH`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WatchedKey {
  /// Org owning the watched key.
  pub org_id: OrgId,
  /// Database owning the watched key.
  pub db_id: DatabaseId,
  /// Org, database and key bytes that identify the scope.
  pub scope: Vec<u8>,
  /// Raw watched key bytes.
  pub key: Vec<u8>,
  /// Metadata and sharded-counter snapshot observed at `WATCH` time, or `None` when absent.
  pub snapshot: Option<WatchSnapshot>,
  /// Physical database the key lived in at `WATCH` time.
  pub phys_db: PhysDb,
  /// Database-map epoch observed at `WATCH` time.
  pub db_epoch: u64,
  /// Same-core change stamp at `WATCH` time.
  pub stamp: u64,
}

/// Stamp and holder count of one watched scope.
#[derive(Debug)]
struct WatchEntry {
  /// Monotonic change counter.
  version: u64,
  /// Number of sessions currently watching the scope.
  held: u32,
  /// Physical database the watched scope resolves to.
  ///
  /// This single value is only a same-core fast-path filter: a local or CDC
  /// event bumps the stamp directly, while a rotation that reached another node
  /// without an event is caught by the live `load_db_entry` point read inside
  /// `watch_changed`, which is the authoritative fallback.
  phys: PhysDb,
}

/// Multi/exec queue and watch set of one session.
#[derive(Debug, Default)]
pub struct TxnState {
  /// Whether a queued command failed to compile.
  pub(crate) dirty: bool,
  /// Commands accepted by `MULTI` and waiting for `EXEC`.
  pub(crate) queue_li: Vec<Vec<Vec<u8>>>,
  /// Argument bytes held by [`Self::queue_li`].
  pub(crate) queue_byte: usize,
  /// Keys observed by `WATCH`.
  pub(crate) watch_li: Vec<WatchedKey>,
  /// Stamp registry of the owning worker core.
  store: Option<Rc<RefCell<WatchStore>>>,
}

impl TxnState {
  /// Builds an empty transaction state.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Binds the per-core stamp registry.
  pub(crate) fn attach_store(&mut self, store: &Rc<RefCell<WatchStore>>) {
    self.store = Some(Rc::clone(store));
  }

  /// Whether the session holds at least one watched key.
  #[must_use]
  pub fn has_watch(&self) -> bool {
    !self.watch_li.is_empty()
  }

  /// Records one watched scope with the snapshot observed at `WATCH`.
  pub(crate) fn watch(
    &mut self,
    org_id: OrgId,
    db_id: DatabaseId,
    key: &[u8],
    snapshot: Option<WatchSnapshot>,
    entry: DbMapEntry,
  ) {
    let scope = scope_key(org_id, db_id, key);
    if self.watch_li.iter().any(|watched| watched.scope == scope) {
      return;
    }
    let stamp = self.store.as_ref().map_or(0, |store| {
      store.borrow_mut().watch(scope.clone(), entry.phys)
    });
    self.watch_li.push(WatchedKey {
      org_id,
      db_id,
      scope,
      key: key.to_vec(),
      snapshot,
      phys_db: entry.phys,
      db_epoch: entry.db_epoch,
      stamp,
    });
  }

  /// Drops every watched scope and releases its registry entry.
  pub(crate) fn release_watch(&mut self) {
    if let Some(store) = &self.store {
      store.borrow_mut().release(&self.watch_li);
    }
    self.watch_li.clear();
  }

  /// Clears the transaction queue, the dirty flag and the watch set.
  pub(crate) fn clear(&mut self) {
    self.dirty = false;
    self.queue_li.clear();
    self.queue_byte = 0;
    self.release_watch();
  }
}

impl Drop for TxnState {
  fn drop(&mut self) {
    self.release_watch();
  }
}

/// Per-core registry of watched-key stamps.
#[derive(Debug, Default)]
pub(crate) struct WatchStore {
  entry: HashMap<Vec<u8>, WatchEntry>,
}

impl Default for WatchEntry {
  fn default() -> Self {
    Self {
      version: 0,
      held: 0,
      phys: PhysDb::identity(0),
    }
  }
}

impl WatchStore {
  /// Builds an empty stamp registry.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Records one holder of a scope and returns its current stamp.
  fn watch(&mut self, scope: Vec<u8>, phys: PhysDb) -> u64 {
    let entry = self.entry.entry(scope).or_default();
    entry.held = entry.held.saturating_add(1);
    entry.phys = phys;
    entry.version
  }

  /// Releases the holders of every scope in `watch_li`.
  fn release(&mut self, watch_li: &[WatchedKey]) {
    for watched in watch_li {
      let Some(entry) = self.entry.get_mut(&watched.scope) else {
        continue;
      };
      entry.held = entry.held.saturating_sub(1);
      if entry.held == 0 {
        self.entry.remove(&watched.scope);
      }
    }
  }

  /// Whether any watched scope moved on this core since it was recorded.
  pub(crate) fn changed(&self, watch_li: &[WatchedKey]) -> bool {
    watch_li.iter().any(|watched| {
      self
        .entry
        .get(&watched.scope)
        .map_or(0, |entry| entry.version)
        != watched.stamp
    })
  }

  /// Bumps one watched scope and returns the new stamp.
  ///
  /// A write to a key nobody watches leaves no registry entry, so the map only
  /// holds the scopes of live `WATCH` holders.
  pub(crate) fn touch(&mut self, org_id: OrgId, db_id: DatabaseId, key: &[u8]) -> u64 {
    let scope = scope_key(org_id, db_id, key);
    let Some(entry) = self.entry.get_mut(&scope) else {
      return 0;
    };
    entry.version = entry.version.saturating_add(1);
    entry.version
  }

  /// Bumps every watched scope of one physical database whose key equals `key`.
  ///
  /// A CDC row carries the physical scope of the row, so the bump is narrowed
  /// to `(org, physical database, key)` instead of every logical database
  /// that happens to hold a same-named key.
  pub(crate) fn touch_event(&mut self, org_id: OrgId, phys_db: PhysDb, key: &[u8]) -> usize {
    let mut cnt = 0_usize;
    for (scope, entry) in &mut self.entry {
      if entry.phys != phys_db {
        continue;
      }
      let Some((head, tail)) = ScopeHead::ref_from_prefix(scope.as_slice()).ok() else {
        continue;
      };
      if head.org_id.get() == org_id.get() && tail == key {
        entry.version = entry.version.saturating_add(1);
        cnt = cnt.saturating_add(1);
      }
    }
    cnt
  }

  /// Bumps every watched scope of one org whose key equals `key`.
  ///
  /// A generic local invalidation names no physical database, so it stays
  /// org-wide; cross-node CDC rows use the physical-precise
  /// [`Self::touch_event`] instead.
  pub(crate) fn touch_key(&mut self, org_id: OrgId, key: &[u8]) -> usize {
    let mut cnt = 0_usize;
    for (scope, entry) in &mut self.entry {
      let Some((head, tail)) = ScopeHead::ref_from_prefix(scope.as_slice()).ok() else {
        continue;
      };
      if head.org_id.get() == org_id.get() && tail == key {
        entry.version = entry.version.saturating_add(1);
        cnt = cnt.saturating_add(1);
      }
    }
    cnt
  }

  /// Bumps every watched scope of one logical database.
  ///
  /// `SWAPDB`, `FLUSHDB` and a map invalidation change the physical range
  /// behind every key of the database at once, so no per-key event exists to
  /// wake the watchers. Bumping the whole scope prefix aborts each concurrent
  /// `EXEC` exactly like a rewritten key would.
  pub(crate) fn touch_db(&mut self, org_id: OrgId, db_id: DatabaseId) -> usize {
    let head = ScopeHead {
      org_id: U64::new(org_id.get()),
      db_id: U64::new(db_id.get()),
    };
    let prefix = head.as_bytes();
    let mut cnt = 0_usize;
    for (scope, entry) in &mut self.entry {
      if scope.starts_with(prefix) {
        entry.version = entry.version.saturating_add(1);
        cnt = cnt.saturating_add(1);
      }
    }
    cnt
  }

  /// Drops every recorded stamp after a feed reconnect.
  ///
  /// A watcher held by a live session compares against a nonzero stamp, so a
  /// cleared entry reads as moved and its `EXEC` aborts. Dropping the map also
  /// releases the keys of sessions that died while the feed was down.
  pub(crate) fn clear(&mut self) {
    self.entry.clear();
  }

  /// Bumps every watched scope of one org after `FLUSHALL`.
  pub(crate) fn touch_org(&mut self, org_id: OrgId) -> usize {
    let mut cnt = 0_usize;
    for (scope, entry) in &mut self.entry {
      let Some((head, _)) = ScopeHead::ref_from_prefix(scope.as_slice()).ok() else {
        continue;
      };
      if head.org_id.get() == org_id.get() {
        entry.version = entry.version.saturating_add(1);
        cnt = cnt.saturating_add(1);
      }
    }
    cnt
  }

  /// Current stamp of one scope.
  fn version(&self, scope: &[u8]) -> u64 {
    self.entry.get(scope).map_or(0, |entry| entry.version)
  }
}

/// Builds the org and database scoped key of one watched entry.
fn scope_key(org_id: OrgId, db_id: DatabaseId, key: &[u8]) -> Vec<u8> {
  let head = ScopeHead {
    org_id: U64::new(org_id.get()),
    db_id: U64::new(db_id.get()),
  };
  let mut scope = Vec::with_capacity(SCOPE_HEADER + key.len());
  scope.extend_from_slice(head.as_bytes());
  scope.extend_from_slice(key);
  scope
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Current stamp of one org, database and key.
  #[must_use]
  pub fn watch_version(&self, org_id: u64, db_id: u64, key: &[u8]) -> u64 {
    let scope = scope_key(OrgId::new(org_id), DatabaseId::new(db_id), key);
    self.watch.borrow().version(&scope)
  }

  /// Records one foreground write and returns the new stamp.
  pub fn mark_key_changed(&self, org_id: u64, db_id: u64, key: &[u8]) -> u64 {
    self
      .watch
      .borrow_mut()
      .touch(OrgId::new(org_id), DatabaseId::new(db_id), key)
  }

  /// Reads the metadata version, `mod_seq`, and sharded counters of every key from one view.
  pub(crate) async fn load_watch_snapshot_li(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    view_txn: Option<&TiKvTxn<B>>,
    key_li: &[Vec<u8>],
  ) -> Result<Vec<Option<WatchSnapshot>>> {
    // The system org owns no Valkey data, so an unauthenticated session
    // observes no metadata version and relies on the per-core stamp only.
    if key_li.is_empty() || org_id.get() == 0 {
      return Ok(vec![None; key_li.len()]);
    }
    let store = self.backend.open(org_id, db_id)?;
    let view = match view_txn {
      Some(txn) => View::Txn(txn),
      None => store.snapshot_view().await?,
    };
    let (meta_li, _) = store.load_meta_with_seq_view(&view, key_li).await?;
    let mut out = Vec::with_capacity(meta_li.len());
    for (key, slot) in key_li.iter().zip(meta_li) {
      let Some((meta, mod_seq)) = slot else {
        out.push(None);
        continue;
      };
      let (counter_slot_li, wake_ts) = if is_sharded_counter_container(&meta) {
        (
          store.sharded_counter_snapshot(&view, &meta).await?,
          store.sharded_wake_ts(&view, key).await?,
        )
      } else {
        (None, 0)
      };
      out.push(Some(WatchSnapshot {
        version: meta.version,
        mod_seq,
        counter_slot_li,
        wake_ts,
      }));
    }
    Ok(out)
  }

  /// Whether any watched key moved since `WATCH`, evaluated on `view_txn` when open.
  pub(crate) async fn watch_changed_in_txn(
    &self,
    view_txn: Option<&TiKvTxn<B>>,
    watch_li: &[WatchedKey],
  ) -> Result<bool> {
    if watch_li.is_empty() {
      return Ok(false);
    }
    let local_changed = self.watch.borrow().changed(watch_li);
    if local_changed {
      return Ok(true);
    }
    let mut group: HashMap<(u64, u64), Vec<&WatchedKey>> = HashMap::new();
    for watched in watch_li {
      group
        .entry((watched.org_id.get(), watched.db_id.get()))
        .or_default()
        .push(watched);
    }
    for ((org_raw, db_raw), watched_li) in group {
      // The reserved system org owns no data keyspace, so it has no map row
      // to read and relies on the per-core stamp only.
      if org_raw == 0 {
        continue;
      }
      let org_id = OrgId::new(org_raw);
      let db_id = DatabaseId::new(db_raw);
      // A rotation rewrites the logical-to-physical binding without touching
      // any watched key, so the map row is point-read from TiKV on every
      // `EXEC`. A changed epoch aborts even a watch on an absent key.
      let current = self.backend.load_db_entry(org_id, db_id).await?;
      if watched_li
        .iter()
        .any(|watched| watched.db_epoch != current.db_epoch || watched.phys_db != current.phys)
      {
        self.backend.invalidate_db(org_id, db_id);
        return Ok(true);
      }
      let key_li: Vec<Vec<u8>> = watched_li
        .iter()
        .map(|watched| watched.key.clone())
        .collect();
      let snap_li = self
        .load_watch_snapshot_li(org_id, db_id, view_txn, &key_li)
        .await?;
      for (watched, snap) in watched_li.into_iter().zip(snap_li) {
        if watched.snapshot != snap {
          return Ok(true);
        }
      }
    }
    Ok(false)
  }

  /// Collects physical conflict-guard keys (`SharedLock`) covering every watched scope.
  pub(crate) fn collect_watch_shared_lock_li(&self, watch_li: &[WatchedKey]) -> Vec<Vec<u8>> {
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut out = Vec::new();
    for watched in watch_li {
      if watched.org_id.get() == 0 {
        continue;
      }
      for key in [
        org_gen_key(watched.org_id),
        db_map_key(watched.org_id, watched.db_id.get()),
        meta_key(watched.org_id, watched.phys_db, &watched.key),
      ] {
        if seen.insert(key.clone()) {
          out.push(key);
        }
      }
      if let Some(snap) = &watched.snapshot
        && snap.counter_slot_li.is_some()
      {
        for slot in 0..COUNTER_SHARD_CNT {
          let shard_key = counter_slot_key(watched.org_id, watched.phys_db, snap.version, slot);
          if seen.insert(shard_key.clone()) {
            out.push(shard_key);
          }
        }
      }
    }
    out
  }
}
