//! Shared CDC control handle and its ordered change application.

use core::{
  cell::{Cell, RefCell},
  str::from_utf8,
};
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, OrgId, tso_physical_ms};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal, cancel_signal_prefix};
use anydb_cdc::{CdcChange, WatchEvent, WatchKind};
use anydb_kv::{GcPd, KvClient};
use anydb_org::{AclDocKind, OrgInvalidation, OrgMetaRow, is_org_meta_row_key, parse_org_key};
use anydb_valkey_lua::{FunctionRegistry, ScriptStore};
use anydb_valkey_queue::NoopWake;
use anydb_valkey_store::{ValkeyType, org_gen_decode, parse_org_gen_key};
use hio::r#trait::RemoteWake;
use ihash::HashMap;

use crate::{
  acl::{AclSyncState, RevokeStatus},
  auth::ValkeyAuthPlane,
  backend::{OrgLuaState, TiKvClient, ValkeyBackend},
  backend_core::bump_schema_epoch,
  cdc_consumer::PhysScope,
  error::Result,
  gc::ProductionGcPd,
  meta_codec::{
    BROADCAST_NODE_ID, cdc_logical_key, client_core_id, decode_cancel_signal_tail, decode_epoch,
    decode_pubsub_value, decode_user_kill_signal_tail, func_epoch_key, pubsub_row_parts,
    script_epoch_key, user_key_scope,
  },
  pubsub_hub::PubSubHub,
  pubsub_inbox::MeshFanout,
  session_registry::ActiveSessionTable,
  tracking::{self, TrackingHub},
  txn::WatchStore,
};

/// Shared control handle of one worker core's CDC-driven state.
///
/// It owns no engine of its own: every field is a clone of the listener's
/// shared `Rc`, so applying a change reaches the exact sessions, subscribers
/// and waiters the listener serves.
#[derive(Clone)]
pub struct ValkeyCdcHandle<
  B: KvClient + 'static = TiKvClient,
  P: GcPd + Clone + 'static = ProductionGcPd,
  W: RemoteWake = NoopWake,
> {
  pub(crate) pubsub: Rc<RefCell<PubSubHub>>,
  /// Cross-core fan-out of the owning core, used to route tracking events.
  pub(crate) mesh_peer: Rc<RefCell<MeshFanout<W>>>,
  pub(crate) script_epoch: Rc<RefCell<HashMap<OrgId, u64>>>,
  pub(crate) watch: Rc<RefCell<WatchStore>>,
  /// Client-side caching tracking table shared with the listener.
  pub(crate) tracking: Rc<RefCell<TrackingHub>>,
  pub(crate) active: Rc<ActiveSessionTable>,
  pub(crate) backend: Rc<ValkeyBackend<B, P>>,
  pub(crate) lua: Rc<RefCell<HashMap<OrgId, OrgLuaState>>>,
  /// Consolidated ACL invalidation state shared with the listener.
  pub(crate) acl_sync: Rc<RefCell<AclSyncState>>,
  /// Authoritative ACL cache used to revalidate role members.
  pub(crate) auth: Rc<ValkeyAuthPlane<B>>,
  /// Whether this core receives intra-node publications through a mesh peer.
  pub(crate) cross_core_mesh: Rc<Cell<bool>>,
  pub(crate) node_id: u64,
  pub(crate) core_id: u32,
}

impl<B: KvClient + 'static, P: GcPd + Clone + 'static, W: RemoteWake> ValkeyCdcHandle<B, P, W> {
  /// Builds the tracking delivery context of the owning core.
  fn track_ctx(&self) -> tracking::TrackCtx<'_, W> {
    tracking::TrackCtx {
      tracking: self.tracking.as_ref(),
      pubsub: self.pubsub.as_ref(),
      active: self.active.as_ref(),
      mesh_peer: self.mesh_peer.as_ref(),
      core_id: self.core_id,
      node_id: self.node_id,
    }
  }
  /// Compute node identifier owning this handle.
  #[inline]
  #[must_use]
  pub const fn node_id(&self) -> u64 {
    self.node_id
  }

  /// Monotonic ACL resync baseline TSO of one org, when one exists.
  ///
  /// A parked session scanned before this TSO must never resume from its
  /// cached policy, because the reconnect gap may have hidden an ACL commit.
  #[must_use]
  pub fn acl_resync_tso(&self, org_id: OrgId) -> Option<u64> {
    self.acl_sync.borrow().resync_tso.get(&org_id).copied()
  }

  /// Snapshots the committed and disconnected revocation progress of one org.
  ///
  /// The snapshot is served from worker-core memory and never reads TiKV.
  #[must_use]
  pub fn revoke_status(&self, org_id: OrgId) -> RevokeStatus {
    self.acl_sync.borrow().revoke_status(org_id)
  }

  /// Physical scopes holding at least one blocked consumer on this core.
  #[inline]
  #[must_use]
  pub fn blocked_scope_li(&self) -> Vec<(OrgId, PhysScope)> {
    self
      .backend
      .blocked_scope_li()
      .into_iter()
      .map(|(org_id, phys_db)| (org_id, PhysScope::new(phys_db)))
      .collect()
  }

  /// Wakes every blocked consumer of one physical scope so each rechecks.
  ///
  /// A metadata feed opened after a waiter parked may start at a TSO newer
  /// than the commit the waiter missed, so one explicit wake after the feed
  /// opens closes that window.
  pub fn wake_scope(&self, org_id: OrgId, scope: PhysScope) -> usize {
    self
      .backend
      .get_cached_queue_phys(org_id, scope.phys_db())
      .map_or(0, |queue| queue.wake_all_blocked())
  }

  /// Marks every locally cached metadata plane stale after a feed reconnect.
  ///
  /// A reconnect may have skipped rows the feed could not deliver, so the next
  /// access reloads the function registry, script cache and ACL documents from
  /// the control plane instead of trusting the cached epoch. The ACL generation
  /// bumps for every loaded org, including pure key-value/ACL orgs that
  /// never executed a script.
  pub fn mark_resync(&self) {
    // A skipped map row would leave every cached physical binding stale, so
    // the map cache and all four engines are dropped together.
    self.backend.clear_all_cached();
    for state in self.lua.borrow_mut().values_mut() {
      state.registry = Rc::new(FunctionRegistry::new());
      state.script_store = Rc::new(ScriptStore::new());
      state.func_epoch = 0;
      state.last_sync_ms = 0;
    }
    self.script_epoch.borrow_mut().clear();
    // Watched-key stamps built before the reconnect may describe a physical
    // range that no longer exists, so every open transaction must abort.
    self.watch.borrow_mut().clear();
    // A reconnect may have skipped an org or credential commit, so no
    // cached snapshot is trusted again and the next login reloads it.
    self.auth.plane().clear();
    let mut sync = self.acl_sync.borrow_mut();
    sync.resync_gen = sync.resync_gen.wrapping_add(1);
  }

  /// Wakes the blocked consumers of one changed physical key.
  ///
  /// Only a real `M` metadata row with a logical key after its fixed head can
  /// match a registered waiter; a versioned data row never does.
  pub fn apply_watch_event(&self, event: &WatchEvent) -> Result<usize> {
    let Some(key) = event.key() else {
      return Ok(0);
    };
    if let Some(meta) = anydb_valkey_store::parse_meta_key(key) {
      let inv =
        self
          .tracking
          .borrow_mut()
          .invalidate_phys(meta.org_id, meta.phys_db, meta.key, None);
      tracking::deliver_invalidation_li(self.track_ctx(), inv);
    }
    let Some((org_id, phys_db)) = user_key_scope(key) else {
      return Ok(0);
    };
    let Some(logical) = cdc_logical_key(key) else {
      return Ok(0);
    };
    // A cross-node CDC row invalidates the watched scope with the logical key
    // the transaction registered, so `EXEC` observes the conflict. The
    // physical scope keeps a same-named key of another database from aborting
    // this transaction.
    self
      .watch
      .borrow_mut()
      .touch_event(org_id, phys_db, logical);
    let Some(queue) = self.backend.get_cached_queue_phys(org_id, phys_db) else {
      return Ok(0);
    };
    if queue.blocked_cnt() == 0 {
      return Ok(0);
    }
    let wake_cnt = match event.kind {
      WatchKind::BlockingList => 1,
      WatchKind::StreamRead => usize::MAX,
      WatchKind::SysMeta | WatchKind::Generic => return Ok(0),
    };
    let _ = queue.dispatch_local(logical, wake_cnt);
    Ok(1)
  }

  /// Applies one ordered CDC change to pub/sub, Lua and blocked consumers.
  ///
  /// A catalog `SYS_CANCEL_SIGNAL` row addressed to this node carries a
  /// cross-node `CLIENT KILL`; a `SYS_VALKEY_PUBSUB` row carries a peer
  /// publication; a `SYS_VALKEY_FUNC` or epoch-key `SYS_VALKEY_SCRIPT` row
  /// invalidates exactly one org's registry; a metadata row change wakes the
  /// blocked queues with the kind implied by its persisted container type.
  pub fn apply_cdc_change(&self, change: &CdcChange) -> Result<usize> {
    let key = change.key.as_slice();
    let ts = change.commit_ts;
    let mark_org_change = |org_id: OrgId| {
      self
        .auth
        .plane()
        .apply_invalidation(OrgInvalidation::org(org_id, ts));
      let mut sync = self.acl_sync.borrow_mut();
      sync.dirty.insert(org_id);
      let slot = sync.change_tso.entry(org_id).or_insert(0);
      *slot = (*slot).max(ts.get());
    };
    if let Some((org_id, user_id)) = anydb_org::parse_user_key(key) {
      mark_org_change(org_id);
      let _ = self.active.kill_user_id_in_org(org_id, user_id, None);
      return Ok(1);
    }
    if let Some((org_id, name)) = anydb_org::parse_user_name_key(key) {
      mark_org_change(org_id);
      self
        .acl_sync
        .borrow_mut()
        .advance_user(org_id, name, ts.get());
      let _ = self.active.kill_stale_in_org(org_id, Some(name), ts, None);
      return Ok(1);
    }
    if let Some((org_id, _, role_id)) = anydb_org::parse_role_key(key) {
      mark_org_change(org_id);
      self
        .acl_sync
        .borrow_mut()
        .advance_role(org_id, role_id, ts.get());
      let _ = self.active.kill_role_in_org(org_id, role_id, None);
      return Ok(1);
    }
    if let Some((org_id, _, user_id)) = anydb_org::parse_grant_key(key) {
      mark_org_change(org_id);
      let _ = self.active.kill_user_id_in_org(org_id, user_id, None);
      return Ok(1);
    }
    if let Some((org_id, user_id, _)) = anydb_org::parse_grant_rev_key(key) {
      mark_org_change(org_id);
      let _ = self.active.kill_user_id_in_org(org_id, user_id, None);
      return Ok(1);
    }
    if is_org_meta_row_key(key)
      && let Some(org_id) = parse_org_key(key)
    {
      self
        .auth
        .plane()
        .apply_invalidation(OrgInvalidation::org(org_id, change.commit_ts));
      if change.value.is_none() {
        self.auth.forget_org_cache(org_id);
      }
      let revokes = OrgMetaRow::revokes(key, change.value.as_deref(), org_id, EngineKind::Valkey);
      {
        let mut sync = self.acl_sync.borrow_mut();
        // Do not retain a dirty mark on every core for every unused org.
        if sync.synced_gen.contains_key(&org_id) || revokes {
          sync.dirty.insert(org_id);
        }
        if revokes {
          sync.record_revoke_committed(org_id, change.commit_ts.get());
          let slot = sync.resync_tso.entry(org_id).or_default();
          *slot = (*slot).max(change.commit_ts.get());
        }
      }
      if revokes {
        self
          .active
          .kill_stale_in_org(org_id, None, change.commit_ts, None);
        self
          .acl_sync
          .borrow_mut()
          .record_revoke_disconnected(org_id, change.commit_ts.get());
      }
      return Ok(1);
    }
    if let Some((org_id, engine, kind, name)) = anydb_org::parse_acl_doc_key(key)
      && engine == EngineKind::Valkey
    {
      {
        let mut sync = self.acl_sync.borrow_mut();
        sync.dirty.insert(org_id);
        let slot = sync.change_tso.entry(org_id).or_insert(0);
        *slot = (*slot).max(change.commit_ts.get());
      }
      match AclDocKind::from_u8(kind) {
        Some(AclDocKind::User) => {
          self
            .acl_sync
            .borrow_mut()
            .advance_user(org_id, name, change.commit_ts.get());
          let _killed = self
            .active
            .kill_stale_in_org(org_id, Some(name), change.commit_ts, None);
        }
        Some(AclDocKind::Role) => {
          if let Some(org_name) = self.auth.org_name_of(org_id) {
            for user in self.auth.user_name_li_with_role(&org_name, name) {
              self
                .acl_sync
                .borrow_mut()
                .advance_user(org_id, &user, change.commit_ts.get());
              let _killed =
                self
                  .active
                  .kill_stale_in_org(org_id, Some(&user), change.commit_ts, None);
            }
          }
        }
        _ => {}
      }
      return Ok(1);
    }
    if key.starts_with(anydb_valkey_store::SYS_VALKEY_DB_MAP) {
      if let Some(org_id) = parse_org_gen_key(key) {
        let Some(value) = change.value.as_deref() else {
          return Ok(0);
        };
        if org_gen_decode(Some(value)).is_err() {
          return Ok(0);
        }
        self.backend.invalidate_org(org_id);
        self.watch.borrow_mut().touch_org(org_id);
        return Ok(1);
      }
      let Some((org_id, logical_db_id)) = anydb_valkey_store::parse_db_map_key(key) else {
        return Ok(0);
      };
      // A rotation moved the whole logical database onto another physical
      // range. Every cached engine and `WATCH` snapshot of this core must be
      // dropped before the next command can read the old range.
      let db_id = DatabaseId::new(logical_db_id);
      self.backend.invalidate_db(org_id, db_id);
      self.watch.borrow_mut().touch_db(org_id, db_id);
      return Ok(1);
    }
    if key.starts_with(&cancel_signal_prefix(self.node_id)) {
      let Some(value) = change.value.as_deref() else {
        return Ok(0);
      };
      let Ok((org_id, client_id)) = decode_cancel_signal_tail(self.node_id, key) else {
        return Ok(0);
      };
      if client_core_id(client_id) != self.core_id {
        return Ok(0);
      }
      // The fixed signal value binds the same client and must carry only the
      // trusted authentication mode; a forged publication cannot reach here.
      let Ok(signal) = CancelSignal::decode(value) else {
        return Ok(0);
      };
      if signal.auth != CancelAuth::Trusted
        || signal.reason != CancelReason::Terminate
        || u64::from(signal.pid) != (client_id & u64::from(u32::MAX))
      {
        return Ok(0);
      }
      return Ok(usize::from(self.active.kill_by_id(org_id, client_id) > 0));
    }
    if key.starts_with(&cancel_signal_prefix(BROADCAST_NODE_ID)) {
      let Some(value) = change.value.as_deref() else {
        return Ok(0);
      };
      let Ok((org_id, skip_client_id, raw_user)) = decode_user_kill_signal_tail(key) else {
        return Ok(0);
      };
      let Ok(signal) = CancelSignal::decode(value) else {
        return Ok(0);
      };
      if signal.auth != CancelAuth::Trusted
        || signal.reason != CancelReason::Terminate
        || signal.pid != 0
        || !signal.is_live(tso_physical_ms(change.commit_ts.get()))
      {
        return Ok(0);
      }
      let Ok(user) = from_utf8(raw_user) else {
        return Ok(0);
      };
      let skip = (skip_client_id != 0).then_some(skip_client_id);
      return Ok(usize::from(
        self
          .active
          .kill_user_once(signal.origin_id.get(), org_id, user, skip)
          > 0,
      ));
    }
    if key.starts_with(anydb_valkey_store::SYS_VALKEY_PUBSUB) {
      let Some(value) = change.value.as_deref() else {
        return Ok(0);
      };
      if let Some((org_id, phys_db, user_key)) = anydb_valkey_store::parse_wake_signal_key(key) {
        self
          .watch
          .borrow_mut()
          .touch_event(org_id, phys_db, user_key);
        if let Some(queue) = self.backend.get_cached_queue_phys(org_id, phys_db)
          && queue.blocked_cnt() > 0
        {
          let _ = queue.dispatch_local(user_key, 1);
        }
        return Ok(1);
      }
      let Ok((org_id, is_shard, channel)) = pubsub_row_parts(key) else {
        return Ok(0);
      };
      let Ok((origin_node, origin_core, payload)) = decode_pubsub_value(value) else {
        return Ok(0);
      };
      // When cross-core mesh is wired on this node, every sibling core already
      // receives local publications over the mesh, so the whole origin node
      // skips the CDC row and prevents duplicate delivery. Without a wired
      // mesh, only the publishing core skips its own echo.
      if origin_node == self.node_id
        && (self.cross_core_mesh.get() || origin_core == u64::from(self.core_id))
      {
        return Ok(0);
      }
      return Ok(
        self
          .pubsub
          .borrow_mut()
          .deliver_local(org_id, is_shard, &channel, payload),
      );
    }
    if let Some(org_id) =
      anydb_valkey_store::system_key_org(anydb_valkey_store::SYS_VALKEY_FUNC, key)
    {
      if key != func_epoch_key(org_id).as_slice() {
        return Ok(0);
      }
      let Some(value) = change.value.as_deref() else {
        return Ok(0);
      };
      let Ok(epoch) = decode_epoch(Some(value)) else {
        return Ok(0);
      };
      if let Some(state) = self.lua.borrow_mut().get_mut(&org_id)
        && epoch > state.func_epoch
      {
        // Keep the prior compiled registry intact so the next sync can reuse
        // unchanged libraries; zeroing `func_epoch` forces a snapshot check.
        state.func_epoch = 0;
        state.last_sync_ms = 0;
      }
      return Ok(1);
    }
    if let Some(org_id) =
      anydb_valkey_store::system_key_org(anydb_valkey_store::SYS_VALKEY_SCRIPT, key)
    {
      // Only the flush epoch row invalidates the cache; a `SCRIPT LOAD` row
      // must not self-clear, and another org must never be touched.
      if key != script_epoch_key(org_id).as_slice() {
        return Ok(0);
      }
      let mut map = self.script_epoch.borrow_mut();
      let Some(value) = change.value.as_deref() else {
        return Ok(0);
      };
      let Ok(epoch) = decode_epoch(Some(value)) else {
        return Ok(0);
      };
      // A delayed event may carry an older flush epoch. Accepting it would
      // clear a cache that a newer local or peer flush already refreshed.
      let slot = map.entry(org_id).or_insert(0);
      if epoch <= *slot {
        return Ok(1);
      }
      *slot = epoch;
      drop(map);
      if let Some(state) = self.lua.borrow_mut().get_mut(&org_id) {
        state.script_store = Rc::new(ScriptStore::new());
      }
      return Ok(1);
    }
    if let Some((org_id, phys_db)) = anydb_valkey_search::parse_schema_gen_key(key) {
      bump_schema_epoch(org_id, phys_db);
      self.backend.invalidate_search_scope(org_id, phys_db);
      return Ok(1);
    }
    // One physical-row parse yields the org, database and logical key all at
    // once, so deletes and puts both advance the local watch generation.
    let Some(meta) = anydb_valkey_store::parse_meta_key(key) else {
      return Ok(0);
    };
    self
      .watch
      .borrow_mut()
      .touch_event(meta.org_id, meta.phys_db, meta.key);
    let inv = self
      .tracking
      .borrow_mut()
      .invalidate_phys(meta.org_id, meta.phys_db, meta.key, None);
    tracking::deliver_invalidation_li(self.track_ctx(), inv);
    let Some(value) = change.value.as_deref() else {
      return Ok(1);
    };
    let Ok(decoded) = anydb_valkey_store::decode_meta(value) else {
      return Ok(0);
    };
    let kind = match decoded.kind {
      ValkeyType::List | ValkeyType::ZSet => WatchKind::BlockingList,
      ValkeyType::Stream => WatchKind::StreamRead,
      _ => return Ok(0),
    };
    let Some(queue) = self
      .backend
      .get_cached_queue_phys(meta.org_id, meta.phys_db)
    else {
      return Ok(0);
    };
    if queue.blocked_cnt() == 0 {
      return Ok(0);
    }
    let wake_cnt = match kind {
      WatchKind::BlockingList => 1,
      WatchKind::StreamRead => usize::MAX,
      WatchKind::SysMeta | WatchKind::Generic => return Ok(0),
    };
    let _ = queue.dispatch_local(meta.key, wake_cnt);
    Ok(1)
  }
}
