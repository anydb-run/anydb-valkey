//! Per-core Valkey protocol server over the shared `anydb_net` driver.
use core::{
  cell::{Cell, RefCell},
  mem::size_of,
  time::Duration,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{
  EngineKind, Error as BaseError, KeyspaceId, OrgId, SingleFlight, TimeoutBudget, Tso,
  cpu::GroupPolicy,
};
use anydb_engine_spi::{
  ConnLease, EngineAuthSpi, EngineLoginReq, IdleParkReq, RawConn, RunOutcome,
};
use anydb_kv::{GcPd, KvClient, TiKvClient};
use anydb_net::{IoStream, TlsAcceptorSlot};
use anydb_org::OrgInvalidation;
use anydb_usage::UsageSender;
use anydb_valkey_lua::SharedLuaEnv;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::{FnWake, NoopWake};
use anydb_valkey_repl::OutboundPlane;
use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
use getrandom::fill as fill_random;
use hio::{
  IoResult,
  rt::tuning::CoreState,
  sync::{AbortToken, Notify},
  r#trait::RemoteWake,
};
use hio_buf::LocalBufMut;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};

use crate::{
  AdminPlane,
  acl::{AclDeny, AclLog, AclSyncState, DenyReason, RevokeStatus},
  auth::ValkeyAuthPlane,
  backend::{OrgLuaState, ValkeyBackend},
  command_monitor::MonitorHub,
  command_slowlog::{SLOWLOG_THRESHOLD_US, SlowLog},
  error::{Error, Result},
  gc::{ProductionGcPd, ValkeyGcState},
  idle::{ValkeyConn, ValkeyIdle, shared_idle_policy},
  meta_codec::make_client_id,
  pubsub::PubSubPush,
  pubsub_hub::{MeshFanout, PubSubHub, ReplProg},
  pubsub_inbox::PubSubInbox,
  repl_command::ReplPlane,
  server_spi::ValkeyHook,
  session::{OVERLAY_MAX_BYTE, ValkeySession},
  session_registry::ActiveSessionTable,
  storage_usage::StorageTransitionTx,
  tracking::{self, TrackingHub},
  txn::WatchStore,
  wake::{ValkeyMeshTarget, ValkeyServerMesh},
  wire::{StackIpText, ValkeyWire},
};
const _: () = assert!(size_of::<ValkeyIdle>() <= OVERLAY_MAX_BYTE);
/// Bound on one complete login negotiation.
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);
/// Bytes of the per-connection cancel secret.
pub(crate) const CANCEL_SECRET_BYTE: usize = 16;
/// Odd golden-ratio step mixing the wire connection identifier.
const CLIENT_ID_STEP: u64 = 0x9E37_79B9_7F4A_7C15;
/// Inline value bound used when a listener builds its own backend.
const DEFAULT_INLINE_VALUE_MAX_BYTE: usize = STRING_CHUNK_BYTES;
/// Cancel secret of every live driver connection.
pub(crate) type CancelMap = HashMap<u64, [u8; CANCEL_SECRET_BYTE]>;
/// Replica progress summaries keyed by `(org, database, sending core)`.
pub(crate) type PeerReplMap = HashMap<(u64, u64, u64), ReplProg>;
/// Per-core Valkey protocol server.
///
/// The key-value backend is a static generic with a production default, so the
/// server keeps monomorphised storage calls and no storage enum dispatch.
pub struct ValkeyServer<
  B: KvClient + 'static = TiKvClient,
  W: RemoteWake = NoopWake,
  P: GcPd + Clone + 'static = ProductionGcPd,
> {
  /// Dialect a fresh connection starts in.
  version: RespVersion,
  /// Login resolver and connection-slot accounting.
  pub(crate) auth: Rc<ValkeyAuthPlane<B>>,
  /// Reserved connection slot of every live driver identifier.
  pub(crate) guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// Per-connection cancel secret of every live driver identifier.
  pub(crate) cancel: Rc<RefCell<CancelMap>>,
  /// TLS acceptor of this listener, when the daemon configured one.
  tls: Option<TlsAcceptorSlot>,
  /// Deployment default org used when no routing hint is present.
  default_org: Option<LocalHipStr<'static>>,
  pub(crate) cpu_policy: GroupPolicy,
  /// Billing ring shared with the Infra core.
  pub(crate) usage: Option<UsageSender>,
  /// Per-core pub/sub subscriber registry.
  pub(crate) pubsub: Rc<RefCell<PubSubHub>>,
  /// Typed cross-core fan-out targets of this worker core.
  pub(crate) mesh_peer: Rc<RefCell<MeshFanout<W>>>,
  /// Last observed `SCRIPT FLUSH` epoch per org.
  pub(crate) script_epoch: Rc<RefCell<HashMap<OrgId, u64>>>,
  /// Cross-core publish inbox of this worker core.
  pub(crate) mesh_in: Rc<RefCell<PubSubInbox<W>>>,
  /// Local wake signal of the mesh inbox.
  ///
  /// A same-core publish, a remote mesh arrival and a peer replication
  /// summary all notify it, so an active loop parked in `await_push` resolves
  /// without polling.
  pub(crate) mesh_notify: Rc<Notify>,
  /// Dedicated GC wake signal of this core.
  ///
  /// Foreground command entry notifies it, so the background store GC task
  /// observes explicit work instead of every runtime park completion.
  gc_wake: Rc<Notify>,
  /// Latest replication progress summary of every linked core.
  ///
  /// A remote acknowledgement broadcast feeds this map, so a `WAIT` issued on
  /// this core counts the replicas parked on every sibling.
  pub(crate) peer_repl: Rc<RefCell<PeerReplMap>>,
  /// Core-level cross-core server mesh when wired by the multi-core launcher.
  pub(crate) core_mesh: Option<Rc<ValkeyServerMesh>>,
  /// Whether this core receives intra-node publications through a mesh peer.
  pub(crate) cross_core_mesh: Rc<Cell<bool>>,
  /// Watched-key snapshot stamps.
  pub(crate) watch: Rc<RefCell<WatchStore>>,
  /// Client-side caching tracking table of this core.
  pub(crate) tracking: Rc<RefCell<TrackingHub>>,
  /// Per-org inbound replication links.
  pub(crate) repl: RefCell<ReplPlane>,
  /// Outbound PSYNC streams of this core, shared with the CDC tap.
  pub(crate) outbound: Rc<RefCell<OutboundPlane>>,
  /// Live sessions indexed by `client_id` for `CLIENT KILL`.
  pub(crate) active: Rc<ActiveSessionTable>,
  /// Key-value backend serving store commands and Lua `redis.call`.
  pub(crate) backend: Rc<ValkeyBackend<B, P>>,
  /// Per-server `SYS_GC_LEASE` and PD safe-point state.
  pub(crate) gc_state: RefCell<ValkeyGcState>,
  /// Control-plane client of `<prefix>_sys`.
  ///
  /// Cancel signals and ACL metadata live in the system keyspace, so a
  /// dedicated client keeps them out of the Valkey data keyspace. The daemon
  /// overrides it with the resolved system client; a bare construction that
  /// shares one keyspace reuses the backend client.
  pub(crate) control: B,
  /// Additional engine clients (such as PostgreSQL) attached for gap recovery.
  pub(crate) usage_engine_li: Vec<(EngineKind, B)>,
  /// Per-org Lua function registries and script caches.
  pub(crate) lua: Rc<RefCell<HashMap<OrgId, OrgLuaState>>>,
  /// Single-flight deduplication for per-org function registry reloads.
  pub(crate) func_sync_flight: SingleFlight<OrgId>,
  /// Standard-library prototype reused by every script execution of this core.
  pub(crate) lua_env: SharedLuaEnv,
  /// Consolidated ACL invalidation state shared with the CDC handle.
  pub(crate) acl_sync: Rc<RefCell<AclSyncState>>,
  /// Bounded ACL denial log shared with `ACL LOG`.
  pub(crate) acl_log: RefCell<AclLog>,
  /// Cluster node identifier stamped into usage slices.
  node_id: u64,
  /// Worker core index encoded into every wire connection identifier.
  core_id: u32,
  /// Connections accepted by this core since start.
  total_conn: Cell<u64>,
  /// Commands processed by this core since start.
  total_cmd: Cell<u64>,
  /// Fixed-capacity slow-log ring of this core.
  pub(crate) slowlog: RefCell<SlowLog>,
  /// Monitoring sessions of this core.
  pub(crate) monitor: Rc<RefCell<MonitorHub>>,
}
impl<B: KvClient + 'static> ValkeyServer<B, NoopWake, ProductionGcPd> {
  /// Builds a server over one shared auth plane, data client and keyspace.
  #[must_use]
  pub fn new(auth: Rc<ValkeyAuthPlane<B>>, client: B, keyspace: ValkeyKeyspace) -> Self {
    Self::new_version(auth, client, keyspace, RespVersion::Resp2)
  }
  /// Builds a server over one shared auth plane, data client, keyspace id and prefix.
  #[must_use]
  pub fn new_prefix(
    auth: Rc<ValkeyAuthPlane<B>>,
    client: B,
    keyspace_id: KeyspaceId,
    prefix: &str,
  ) -> Self {
    Self::new(auth, client, ValkeyKeyspace::new(keyspace_id, prefix))
  }
  /// Builds a server over one shared auth plane, data client, keyspace and dialect.
  #[must_use]
  pub fn new_version(
    auth: Rc<ValkeyAuthPlane<B>>,
    client: B,
    keyspace: ValkeyKeyspace,
    version: RespVersion,
  ) -> Self {
    Self::assemble(
      auth,
      Rc::new(ValkeyBackend::new(
        client,
        keyspace,
        DEFAULT_INLINE_VALUE_MAX_BYTE,
      )),
      version,
    )
  }
  /// Builds a server whose mesh inbox wakes a parked loop through `wake`.
  ///
  /// The callable is a static generic, so the wake path stays monomorphized
  /// and no bare function pointer is stored. `core_state` must be the sleep
  /// gate the calling executor actually parks on; a private second state
  /// would swallow every cross-core wake.
  #[must_use]
  pub fn new_with_wake<F>(
    auth: Rc<ValkeyAuthPlane<B>>,
    client: B,
    keyspace: ValkeyKeyspace,
    wake: F,
    core_state: CoreState,
  ) -> ValkeyServer<B, FnWake<F>>
  where
    F: Fn() -> IoResult<()> + Send + Sync + Clone + 'static,
  {
    let backend = Rc::new(ValkeyBackend::new(
      client,
      keyspace,
      DEFAULT_INLINE_VALUE_MAX_BYTE,
    ));
    Self::assemble_with(
      auth,
      backend,
      RespVersion::Resp2,
      PubSubInbox::new().with_remote_state(wake, core_state),
    )
  }
  /// Builds a server over one auth plane and an already shared backend.
  #[must_use]
  pub fn with_backend<P: GcPd + Clone + 'static>(
    auth: Rc<ValkeyAuthPlane<B>>,
    backend: Rc<ValkeyBackend<B, P>>,
  ) -> ValkeyServer<B, NoopWake, P> {
    ValkeyServer::<B, NoopWake, P>::assemble(auth, backend, RespVersion::Resp2)
  }
}

impl<B: KvClient + 'static, P: GcPd + Clone + 'static> ValkeyServer<B, NoopWake, P> {
  /// Binds the core-level cross-core server mesh for `WAIT` and pub/sub.
  ///
  /// Callers should invoke [`Self::with_core_id`] before calling this method so
  /// the registered mesh target filters self-core replication echoes accurately.
  #[must_use]
  pub fn with_core_mesh(mut self, mesh: Rc<ValkeyServerMesh>) -> Self {
    for peer in mesh.fanout() {
      self.add_remote_peer(peer.clone());
    }
    mesh.attach(ValkeyMeshTarget {
      core_id: self.core_id,
      node_id: self.node_id(),
      pubsub: Rc::downgrade(&self.pubsub),
      active: Rc::downgrade(&self.active),
      tracking: Rc::downgrade(&self.tracking),
      mesh_peer: Rc::downgrade(&self.mesh_peer),
      peer_repl: Rc::downgrade(&self.peer_repl),
      mesh_notify: Rc::downgrade(&self.mesh_notify),
    });
    self.core_mesh = Some(mesh);
    self
  }
  /// Assembles one server over a resolved backend.
  fn assemble(
    auth: Rc<ValkeyAuthPlane<B>>,
    backend: Rc<ValkeyBackend<B, P>>,
    version: RespVersion,
  ) -> Self {
    Self::assemble_with(auth, backend, version, PubSubInbox::new())
  }
  /// Assembles one server over a resolved backend and one mesh inbox.
  fn assemble_with<W: RemoteWake>(
    auth: Rc<ValkeyAuthPlane<B>>,
    backend: Rc<ValkeyBackend<B, P>>,
    version: RespVersion,
    mesh_in: PubSubInbox<W>,
  ) -> ValkeyServer<B, W, P> {
    let default_org = auth
      .default_org()
      .map(|name| LocalHipStr::from(name.to_owned()));
    let control = backend.client().clone();
    ValkeyServer {
      version,
      auth,
      guard: Rc::new(RefCell::new(HashMap::new())),
      cancel: Rc::new(RefCell::new(HashMap::new())),
      tls: None,
      default_org,
      cpu_policy: GroupPolicy::default(),
      usage: None,
      pubsub: Rc::new(RefCell::new(PubSubHub::new())),
      mesh_peer: Rc::new(RefCell::new(MeshFanout::new())),
      script_epoch: Rc::new(RefCell::new(HashMap::new())),
      mesh_in: Rc::new(RefCell::new(mesh_in)),
      mesh_notify: Rc::new(Notify::new()),
      gc_wake: Rc::new(Notify::new()),
      peer_repl: Rc::new(RefCell::new(HashMap::new())),
      core_mesh: None,
      cross_core_mesh: Rc::new(Cell::new(false)),
      watch: Rc::new(RefCell::new(WatchStore::new())),
      tracking: Rc::new(RefCell::new(TrackingHub::new())),
      repl: RefCell::new(ReplPlane::new()),
      outbound: Rc::clone(&backend.core.outbound),
      active: Rc::new(ActiveSessionTable::new()),
      backend,
      gc_state: RefCell::new(ValkeyGcState::default()),
      control,
      usage_engine_li: Vec::new(),
      lua: Rc::new(RefCell::new(HashMap::new())),
      func_sync_flight: SingleFlight::new(),
      lua_env: SharedLuaEnv::new(),
      acl_sync: Rc::new(RefCell::new(AclSyncState::default())),
      acl_log: RefCell::new(AclLog::default()),
      node_id: 0,
      core_id: 0,
      total_conn: Cell::new(0),
      total_cmd: Cell::new(0),
      slowlog: RefCell::new(SlowLog::new()),
      monitor: Rc::new(RefCell::new(MonitorHub::new())),
    }
  }
}
impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Records one accepted connection.
  pub(crate) fn record_connection(&self) {
    self.total_conn.set(self.total_conn.get().saturating_add(1));
  }
  /// Records one processed command, its measured duration and its slow-log slot.
  ///
  /// The raw frame is forwarded as owned bytes; only a slow command pays the
  /// argument-view materialization inside the slow log.
  pub(crate) fn record_command(
    &self,
    session: &ValkeySession,
    arg_li: &[Vec<u8>],
    elapsed_us: u64,
  ) {
    self.total_cmd.set(self.total_cmd.get().saturating_add(1));
    if elapsed_us < SLOWLOG_THRESHOLD_US {
      return;
    }
    self.slowlog_record(session, arg_li, elapsed_us);
  }
  /// Connections accepted by this core since start.
  #[inline]
  pub(crate) fn total_conn(&self) -> u64 {
    self.total_conn.get()
  }
  /// Commands processed by this core since start.
  #[inline]
  pub(crate) fn total_cmd(&self) -> u64 {
    self.total_cmd.get()
  }
  /// Updates the tracked-key slot bound of this core's tracking table.
  pub fn set_tracking_key_max(&self, max: usize) {
    self.tracking.borrow_mut().set_key_max(max);
  }
  /// Number of tracked key slots held by this core.
  #[must_use]
  pub fn tracking_key_cnt(&self) -> usize {
    self.tracking.borrow().key_cnt()
  }
  /// Number of tracking-enabled sessions registered on this core.
  #[must_use]
  pub fn tracking_client_cnt(&self) -> usize {
    self.tracking.borrow().client_cnt()
  }
  /// Refreshes one session's tracking registration and scope binding.
  pub(crate) fn sync_tracking(&self, session: &mut ValkeySession) {
    let org_id = session.data_scope();
    let db_id = session.db_id;
    let phys_db = self.backend.core.phys_db(org_id, db_id);
    if self.tracking.borrow().is_redirect_broken(session.client_id) {
      session.tracking.cfg.broken_redirect = true;
    }
    if session.tracking.enabled() {
      let redirect = session.tracking.cfg.redirect;
      if redirect != 0
        && !session.tracking.cfg.broken_redirect
        && tracking::redirect_belongs_here(self.node_id(), self.core_id(), redirect)
        && !tracking::redirect_target_live(
          &self.pubsub.borrow(),
          self.active.as_ref(),
          org_id,
          redirect,
        )
      {
        let outcome =
          self
            .tracking
            .borrow_mut()
            .mark_redirect_broken(org_id, session.client_id, redirect);
        if !matches!(outcome, tracking::MarkRedirectBroken::Unmatched) {
          session.tracking.cfg.broken_redirect = true;
        }
        if matches!(outcome, tracking::MarkRedirectBroken::Notify) {
          let _ = self.pubsub.borrow_mut().push_client(
            org_id,
            session.client_id,
            PubSubPush::RedirBroken { redirect },
          );
        }
      }
    }
    session
      .tracking
      .attach(&self.tracking, session.client_id, org_id, db_id, phys_db);
    if session.tracking.enabled()
      && let Some(redirect) = self
        .tracking
        .borrow_mut()
        .take_pending_redirect_broken(session.client_id)
    {
      let _ = self.pubsub.borrow_mut().push_client(
        org_id,
        session.client_id,
        PubSubPush::RedirBroken { redirect },
      );
    }
    let pending = session.tracking.take_pending_keys();
    if !pending.is_empty() && session.tracking.enabled() {
      let key_li: Vec<&[u8]> = pending.iter().map(Vec::as_slice).collect();
      let inv = self.tracking.borrow_mut().remember_keys(
        session.client_id,
        org_id,
        db_id,
        phys_db,
        &key_li,
      );
      tracking::deliver_invalidation_li(self.track_ctx(), inv);
    }
  }

  /// Builds the tracking delivery context of this core.
  pub(crate) fn track_ctx(&self) -> tracking::TrackCtx<'_, W> {
    tracking::TrackCtx {
      tracking: self.tracking.as_ref(),
      pubsub: self.pubsub.as_ref(),
      active: self.active.as_ref(),
      mesh_peer: self.mesh_peer.as_ref(),
      core_id: self.core_id(),
      node_id: self.node_id(),
    }
  }

  /// Invalidates one key list on this core and delivers every resulting frame.
  pub(crate) fn tracking_invalidate_key_li(
    &self,
    org_id: OrgId,
    db_id: anydb_base::DatabaseId,
    key_li: &[&[u8]],
    origin: Option<u64>,
  ) -> usize {
    let mut inv = Vec::new();
    {
      let mut hub = self.tracking.borrow_mut();
      for key in key_li {
        hub.invalidate_key(org_id, db_id, key, origin, &mut inv);
      }
    }
    tracking::deliver_invalidation_li(self.track_ctx(), inv)
  }

  /// Returns the tracked keys that are already expired in the store.
  async fn expired_tracked_keys(
    &self,
    org_id: OrgId,
    db_id: anydb_base::DatabaseId,
    key_li: &[&[u8]],
  ) -> Vec<Vec<u8>> {
    let tracked_li: Vec<Vec<u8>> = {
      let hub = self.tracking.borrow();
      key_li
        .iter()
        .filter(|key| hub.tracks_key(org_id, db_id, key))
        .map(|key| key.to_vec())
        .collect()
    };
    if tracked_li.is_empty() {
      return Vec::new();
    }
    let Ok(store) = self.backend.open(org_id, db_id) else {
      return Vec::new();
    };
    let Ok(view) = store.snapshot_view().await else {
      return Vec::new();
    };
    let Ok((_, expired_li)) = store.load_meta_with_seq_view(&view, &tracked_li).await else {
      return Vec::new();
    };
    expired_li.into_iter().map(|(key, _)| key).collect()
  }
  /// Applies the tracking effect of one finished command.
  ///
  /// A read arms key tracking for the session, a write invalidates every
  /// affected key, and a flush broadcasts the null invalidation to the scope.
  pub(crate) async fn tracking_after_command(
    &self,
    session: &ValkeySession,
    name: &[u8],
    list: &anydb_valkey_proto::CmdArgLi<'_>,
  ) {
    let org_id = session.data_scope();
    let db_id = session.db_id;
    if name.eq_ignore_ascii_case(b"FLUSHDB") {
      let inv = self.tracking.borrow_mut().invalidate_scope(org_id, db_id);
      tracking::deliver_invalidation_li(self.track_ctx(), inv);
      return;
    }
    if name.eq_ignore_ascii_case(b"FLUSHALL") {
      let inv = self.tracking.borrow_mut().invalidate_org(org_id);
      tracking::deliver_invalidation_li(self.track_ctx(), inv);
      return;
    }
    let spec = tracking::invocation_spec(name, list);
    let Some(spec) = spec else {
      return;
    };
    let key_li = tracking::command_key_li(name, spec, list);
    if key_li.is_empty() {
      return;
    }
    if tracking::is_write_invocation(spec) || tracking::is_script_write(name) {
      self.tracking_invalidate_key_li(org_id, db_id, &key_li, Some(session.client_id));
      return;
    }
    if tracking::is_read_invocation(spec) {
      let expired_key_li = self.expired_tracked_keys(org_id, db_id, &key_li).await;
      if !expired_key_li.is_empty() {
        let expired_ref_li: Vec<&[u8]> = expired_key_li.iter().map(Vec::as_slice).collect();
        self.tracking_invalidate_key_li(org_id, db_id, &expired_ref_li, None);
      }
      if !session.tracking.enabled() {
        return;
      }
      let cfg = &session.tracking.cfg;
      if cfg.bcast || (cfg.optin && !cfg.caching) || (cfg.optout && cfg.caching) {
        return;
      }
      let key_li: Vec<&[u8]> = key_li
        .into_iter()
        .filter(|key| {
          !expired_key_li
            .iter()
            .any(|expired| expired.as_slice() == *key)
        })
        .collect();
      if key_li.is_empty() {
        return;
      }
      let phys_db = self.backend.core.phys_db(org_id, db_id);
      let inv = self.tracking.borrow_mut().remember_keys(
        session.client_id,
        org_id,
        db_id,
        phys_db,
        &key_li,
      );
      tracking::deliver_invalidation_li(self.track_ctx(), inv);
    }
  }
  /// Live connection count of this core.
  #[inline]
  pub(crate) fn live_conn(&self) -> usize {
    self.active.len()
  }
  /// Shares the active-session table across listeners of the same reactor.
  #[must_use]
  pub fn with_shared_active_table(mut self, active: Rc<ActiveSessionTable>) -> Self {
    self.active = active;
    self
  }
  /// Dialect this listener advertises in `HELLO`.
  #[inline]
  #[must_use]
  pub const fn version(&self) -> RespVersion {
    self.version
  }
  /// Binds a deployment org used when no routing hint is present.
  #[must_use]
  pub fn with_default_org(mut self, org: impl Into<LocalHipStr<'static>>) -> Self {
    self.default_org = Some(org.into());
    self
  }
  /// Group bindings come from the trusted administration service.
  pub fn cpu_policy(&self) -> &GroupPolicy {
    &self.cpu_policy
  }

  /// Installs the exact storage transition ring of this worker core.
  #[must_use]
  pub fn with_storage_transition_tx(self, tx: StorageTransitionTx) -> Self {
    self.backend.set_storage_transition_tx(tx);
    self
  }

  /// Takes exact storage transitions that have no ring destination.
  #[must_use]
  pub fn take_storage_transition_pending(&self) -> Vec<anydb_usage::StorageTransition> {
    self.backend.take_storage_transition_pending()
  }

  /// Attaches the billing ring of the owning worker core.
  #[must_use]
  pub fn with_usage(mut self, sender: UsageSender) -> Self {
    // Management credentials can resolve to a real default organization.
    self.usage = (self.auth.admin_plane == AdminPlane::Business).then_some(sender);
    self
  }
  /// Binds the control-plane client of `<prefix>_sys`.
  ///
  /// Cancel signals and runtime ACL documents never share the Valkey data
  /// keyspace, so the daemon binds the resolved system client here.
  #[must_use]
  pub fn with_control_client(mut self, control: B) -> Self {
    self.control = control;
    self
  }
  /// Control-plane client of `<prefix>_sys`.
  #[inline]
  pub(crate) fn control_client(&self) -> &B {
    &self.control
  }
  /// Registers an additional engine data client for cross-engine usage gap recovery.
  #[must_use]
  pub fn with_usage_engine(mut self, engine: EngineKind, client: B) -> Self {
    if let Some((_, slot)) = self
      .usage_engine_li
      .iter_mut()
      .find(|(kind, _)| *kind == engine)
    {
      *slot = client;
    } else {
      self.usage_engine_li.push((engine, client));
    }
    self
  }
  /// Stamps the cluster node identifier into every usage slice.
  #[must_use]
  pub fn with_node_id(mut self, node_id: u64) -> Self {
    self.node_id = node_id;
    self
  }
  /// Stamps the worker core index into every wire connection identifier.
  ///
  /// Two listeners of the same node must pass distinct core indices; otherwise
  /// their per-core sequences could collide inside one node.
  #[must_use]
  pub fn with_core_id(mut self, core_id: u32) -> Self {
    self.core_id = core_id;
    self
  }
  /// Enables immediate TLS negotiation on every accepted transport.
  #[must_use]
  pub fn with_tls(mut self, slot: TlsAcceptorSlot) -> Self {
    self.tls = Some(slot);
    self
  }
  /// Shares the outbound replication plane with another listener of this core.
  ///
  /// Plaintext and TLS listeners of one worker core share one replication
  /// backlog and one replica attachment list so `WAIT` and `from_core`
  /// summaries stay unified.
  #[must_use]
  pub fn with_shared_outbound_from(mut self, other: &Self) -> Self {
    self.outbound = Rc::clone(&other.outbound);
    self
  }
  /// Builds the driver hook that releases parked connection slots.
  #[must_use]
  pub fn hook(&self) -> ValkeyHook<B> {
    ValkeyHook {
      auth: Rc::clone(&self.auth),
      guard: Rc::clone(&self.guard),
      cancel: Rc::clone(&self.cancel),
    }
  }
  /// Login resolver shared by every session of this core.
  #[inline]
  #[must_use]
  pub fn auth(&self) -> &ValkeyAuthPlane<B> {
    self.auth.as_ref()
  }
  /// Handle of the dedicated GC wake signal of this core.
  #[must_use]
  pub fn gc_wake(&self) -> Rc<Notify> {
    Rc::clone(&self.gc_wake)
  }

  /// Binds the dedicated GC wake shared with the background store GC task.
  ///
  /// Every listener of one worker core shares one wake, so a foreground command
  /// or a replicated write on any listener reaches the same GC drain loop.
  #[must_use]
  pub fn with_gc_wake(mut self, gc_wake: Rc<Notify>) -> Self {
    self.gc_wake = gc_wake;
    self
  }

  /// Signals the background store GC task that foreground work may have arrived.
  pub(crate) fn notify_gc_wake(&self) {
    self.gc_wake.notify_one();
  }

  /// Runs one GC pass and returns its failure count and earliest pending wait.
  ///
  /// The host arms at most one timer against the returned duration and parks
  /// on the next GC wake when it is `None`, so no periodic scan is needed.
  pub async fn drain_all_gc_ready(&self, batch: usize) -> (usize, Option<Duration>) {
    let report = self.drain_all_gc_report(batch).await;
    (report.failed_cnt, report.next_ready_in)
  }

  /// Latest ACL commit TSO observed for one org.
  #[must_use]
  pub(crate) fn acl_change_tso(&self, org_id: OrgId) -> Option<u64> {
    self.acl_sync.borrow().change_tso.get(&org_id).copied()
  }

  /// Advances the ACL change watermark of one org, ignoring older commits.
  pub(crate) fn advance_acl_change_tso(&self, org_id: OrgId, tso: u64) {
    let mut sync = self.acl_sync.borrow_mut();
    let slot = sync.change_tso.entry(org_id).or_insert(0);
    *slot = (*slot).max(tso);
  }

  /// Snapshots the committed and disconnected revocation progress of one org.
  ///
  /// The snapshot is served from worker-core memory and never reads TiKV.
  #[must_use]
  pub fn revoke_status(&self, org_id: OrgId) -> RevokeStatus {
    self.acl_sync.borrow().revoke_status(org_id)
  }

  /// Applies a locally committed organization suspension to this core.
  ///
  /// A local directory write does not wait for its CDC echo before fencing
  /// existing sessions, so the response already reflects the new gate.
  pub(crate) fn record_local_org_revoke(&self, org_id: OrgId, tso: Tso) {
    self
      .auth
      .plane()
      .apply_invalidation(OrgInvalidation::org(org_id, tso));
    {
      let mut sync = self.acl_sync.borrow_mut();
      sync.record_revoke_committed(org_id, tso.get());
      sync.dirty.insert(org_id);
      let slot = sync.resync_tso.entry(org_id).or_insert(0);
      *slot = (*slot).max(tso.get());
    }
    self.active.kill_stale_in_org(org_id, None, tso, None);
    self
      .acl_sync
      .borrow_mut()
      .record_revoke_disconnected(org_id, tso.get());
  }
}

mod conn;
