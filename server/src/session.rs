//! Active Valkey session state, dehydrated overlay and SaaS usage counters.

use core::{mem::take, net::SocketAddr, time::Duration};
use std::time::Instant;

use anydb_base::{
  AuthCredential, DatabaseId, EffectiveTimeout, EngineKind, OrgId, RoleId, TimeoutBudget,
  TimeoutCfg, Tso, UsageSlice, UserId, now_ms,
};
use anydb_engine_spi::{ConnLease, SessionIdentity, UsageSinkSpi};
use anydb_usage::{StorageTransition, UsageSink};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::ReplSession;
use anydb_valkey_store::ValkeyStorageTransition;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt};
use itoa::Buffer as ItoaBuffer;

use crate::{
  acl::AclPolicy, auth::ValkeyAclUser, command_monitor::MonitorState, error::Result,
  provision::namespace, pubsub::PubSubState, storage_usage::convert_valkey_transition_li,
  tracking::TrackingState, txn::TxnState,
};

mod idle;
pub(crate) use idle::decode_idle_overlay;

/// Active sessions hand off local counters to the in-memory ring, never to TiKV.
const USAGE_HANDOFF_MS: u64 = 1_000;

/// Upper bound of one parked `ValkeyIdle` memory slot.
///
/// The bound covers the whole idle slot, not only the encoded overlay payload:
/// the shared identity and policy handles, the payload box, the peer address,
/// the scalars and the ACL watermark all share this budget. `server.rs` asserts
/// `size_of::<ValkeyIdle>() <= OVERLAY_MAX_BYTE` at compile time.
pub const OVERLAY_MAX_BYTE: usize = 112;
/// Upper bound of one `CLIENT SETNAME` value.
///
/// Valkey accepts names up to 128 bytes. BullMQ derives a library name from the
/// queue prefix, the base64 queue name and its role suffix, which already
/// passes 64 bytes for ordinary queue names.
pub const CLIENT_NAME_MAX_BYTE: usize = 128;
/// Upper bound of one TLS SNI host name carried by an idle overlay.
///
/// A DNS name is at most 253 bytes and its ASCII wire form fits the one-byte
/// length prefix, so the SNI host is never truncated to the shorter client name.
pub const SNI_MAX_BYTE: usize = 255;
/// Format tag of one idle-session overlay.
const IDLE_OVERLAY_TAG: u8 = 3;
/// Overlay tracking flag: tracking is enabled.
const IDLE_TRACKING_ENABLED: u8 = 1 << 0;
/// Overlay tracking flag: BCAST mode.
const IDLE_TRACKING_BCAST: u8 = 1 << 1;
/// Overlay tracking flag: OPTIN mode.
const IDLE_TRACKING_OPTIN: u8 = 1 << 2;
/// Overlay tracking flag: OPTOUT mode.
const IDLE_TRACKING_OPTOUT: u8 = 1 << 3;
/// Overlay tracking flag: NOLOOP mode.
const IDLE_TRACKING_NOLOOP: u8 = 1 << 4;
/// Overlay tracking flag: caching armed for the next command.
const IDLE_TRACKING_CACHING: u8 = 1 << 5;
/// Overlay tracking flag: redirect target is broken.
const IDLE_TRACKING_BROKEN: u8 = 1 << 6;
/// Upper bound of one `CLIENT SETINFO` value.
pub const CLIENT_INFO_MAX_BYTE: usize = 128;
/// Overlay flag: the deployment default user still requires an explicit `AUTH`.
const IDLE_FLAG_AUTH_REQUIRED: u8 = 1 << 0;
/// Overlay flag: the transport negotiated TLS.
const IDLE_FLAG_TLS: u8 = 1 << 1;
/// Overlay flag: the connection requested read-only replica mode.
const IDLE_FLAG_READ_ONLY: u8 = 1 << 2;
/// Overlay flag: the authenticated login required a password verifier.
const IDLE_FLAG_PASSWORD_LOGIN: u8 = 1 << 3;
const IDLE_FLAG_BOUND_DB: u8 = 1 << 4;
/// Fixed width of one idle overlay, before the optional stamp, SNI and name.
const IDLE_OVERLAY_FIXED_BYTE: usize = 84;
/// Upper bound of usage slices parked without a sink; overflow counts as drop.
const DETACHED_USAGE_MAX: usize = 32;

/// Attached state of one outbound replica transport.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReplAttach {
  /// Next backlog byte the transport must send.
  pub(crate) offset: u64,
  /// Whether the transport still owes a full RDB snapshot.
  pub(crate) full: bool,
  /// Snapshot watermark of the full resync, zero for a partial one.
  pub(crate) snapshot_ts: u64,
  /// Whether the transport expects a `+FULLRESYNC` status line.
  pub(crate) announce: bool,
}

/// Outbound replication handshake negotiated by one connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ReplLink {
  /// Per-connection `REPLCONF` state.
  pub(crate) session: ReplSession,
  /// Attached stream state, set once `PSYNC` or `SYNC` succeeded.
  pub(crate) attach: Option<ReplAttach>,
}

/// Per-session bookkeeping of the ACL scans that fed the current policy.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct AclSyncClock {
  /// `(OrgId, timestamp_ms)` of the last handshake scan, used for dedup.
  pub(crate) stamp: Option<(OrgId, u64)>,
  /// `(OrgId, snapshot TSO)` of the scan behind the current policy, so an
  /// older CDC ACL commit never disconnects this session.
  pub(crate) watermark: Option<(OrgId, Tso)>,
}

/// Active Valkey session state independent of the transport.
pub struct ValkeySession {
  /// Authenticated identity, or `None` before a successful `AUTH`.
  pub identity: Option<SessionIdentity>,
  /// A nopass login never authorizes native management commands.
  pub(crate) password_login: bool,
  pub(crate) bound_db: bool,
  /// Dedicated database of a default login user, if any.
  pub(crate) dedicated_db_id: Option<DatabaseId>,
  /// Databases explicitly granted to the authenticated user, sorted.
  pub(crate) grant_db_li: Vec<DatabaseId>,
  /// Whether the deployment default user requires an explicit `AUTH`.
  ///
  /// A resolved `default` user without a verifier is installed during the
  /// handshake and leaves this flag clear, so the connection stays usable.
  pub auth_required: bool,
  /// Compiled ACL policy of the authenticated user.
  pub policy: AclPolicy,
  /// Negotiated RESP dialect.
  pub version: RespVersion,
  /// Selected logical database.
  pub db_id: DatabaseId,
  /// Wire name of the selected database used by the login request.
  pub db_name: LocalHipStr<'static>,
  /// Client name set through `CLIENT SETNAME`.
  pub client_name: Option<LocalHipStr<'static>>,
  /// Library name reported by `CLIENT SETINFO LIB-NAME`.
  pub lib_name: Option<LocalHipStr<'static>>,
  /// Library version reported by `CLIENT SETINFO LIB-VER`.
  pub lib_ver: Option<LocalHipStr<'static>>,
  /// Wall-clock milliseconds at which the connection was accepted.
  pub connected_at_ms: u64,
  /// Wall-clock milliseconds of the last processed command.
  pub last_cmd_ms: u64,
  /// Name of the command currently being served, if any.
  pub current_cmd: Option<LocalHipStr<'static>>,
  /// Out-of-band `MONITOR` stream of this connection.
  pub(crate) monitor: Option<MonitorState>,
  /// Driver or wire connection identifier.
  pub client_id: u64,
  /// Driver-assigned connection identifier; zero before `conn_started`.
  pub driver_id: u64,
  /// Per-connection cancel secret.
  pub token: [u8; 16],
  /// TLS SNI host captured during the handshake.
  pub sni: Option<LocalHipStr<'static>>,
  /// Peer address used by host ACL matching.
  pub peer: Option<SocketAddr>,
  /// Whether the transport negotiated TLS.
  pub is_tls: bool,
  /// Whether the connection requested read-only replica mode via `READONLY`.
  pub read_only: bool,
  /// Four-level effective timeouts.
  pub effective: EffectiveTimeout,
  /// Accumulated billing counters of this session window.
  pub usage: UsageSlice,
  pub(crate) cpu_remainder_ns: u16,
  /// Shared per-core usage ring.
  pub usage_sink: Option<UsageSink>,
  /// Whether a multi/exec transaction is open.
  pub in_multi: bool,
  /// Database captured when `MULTI` opened, restored by `DISCARD`.
  pub transaction_start_db_id: Option<DatabaseId>,
  /// Database reached by the queued `SELECT` commands of an open transaction.
  pub transaction_db_id: Option<DatabaseId>,
  /// Whether the session holds a pub/sub subscription.
  pub subscribed: bool,
  /// Pub/sub subscriptions and out-of-band message queue.
  pub pubsub: PubSubState,
  /// Client-side caching tracking state.
  pub tracking: TrackingState,
  /// Optimistic transaction state.
  pub txn: TxnState,
  /// Bytes of a partially received command still buffered.
  pub buffered_byte: usize,
  /// Whether the buffered bytes end in a partial RESP frame.
  pub partial_frame: bool,
  /// Cluster node identifier stamped into usage slices.
  pub node_id: u64,
  /// Connection slot reserved by the successful login.
  pub lease: Option<ConnLease>,
  /// Handshake dedup stamp and policy scan watermark.
  pub(crate) acl_sync: AclSyncClock,
  /// Accepted credential material of the current login, used to reject a
  /// credential change hidden by a feed reconnect gap.
  pub(crate) login_credential: Option<(bool, Vec<AuthCredential>)>,
  /// Outbound replication handshake and attachment of this connection.
  pub(crate) repl_link: Option<ReplLink>,
  /// Highest committed write timestamp per `(org, database)` on this session.
  write_ts_map: HashMap<(OrgId, DatabaseId), u64>,
  /// Usage slices settled for earlier scopes while no sink was attached.
  detached_usage_li: Vec<UsageSlice>,
  retry_li: Vec<UsageSlice>,
  /// Exact committed storage ownership transitions of this session.
  storage_transition_li: Vec<StorageTransition>,
  /// Slices the usage ring rejected as full or closed.
  usage_drop_cnt: u64,
  /// Monotonic start of the pipeline batch currently being served.
  ///
  /// Every statement budget of the batch reuses this one reading instead of
  /// sampling the clock once per command. The active loop refreshes it at each
  /// batch boundary; a session used directly outside the loop keeps the reading
  /// taken at construction.
  batch_now: Instant,
}

/// Database authorization facts captured from one authenticated session.
#[derive(Clone, Copy)]
pub(crate) struct DbAccess<'a> {
  /// Whether the session is bound to one named database scope.
  bound_db: bool,
  /// Stable user identity of the authenticated session, if any.
  user_id: Option<UserId>,
  /// Explicit named database grants of the authenticated user.
  grant_db_li: &'a [DatabaseId],
}

impl<'a> DbAccess<'a> {
  /// Captures the database authorization of one session.
  #[inline]
  pub(crate) fn of(session: &'a ValkeySession) -> Self {
    Self {
      bound_db: session.database_id().is_some(),
      user_id: session
        .identity
        .as_ref()
        .and_then(|identity| identity.user_id),
      grant_db_li: &session.grant_db_li,
    }
  }

  /// Whether this access may reach logical database `db`.
  #[inline]
  #[must_use]
  pub(crate) fn allows(&self, db: u64) -> bool {
    db_access_allowed(self.bound_db, self.user_id, self.grant_db_li, db)
  }
}

/// Whether a user identity may select logical database `db`.
///
/// A bound named scope accepts every logical database inside that scope. A pure
/// authorization role without a user record keeps the ACL-only rule, while an
/// explicit user may only reach database zero or a database explicitly granted.
#[inline]
#[must_use]
pub(crate) fn db_access_allowed(
  bound_db: bool,
  user_id: Option<UserId>,
  grant_db_li: &[DatabaseId],
  db: u64,
) -> bool {
  if bound_db || user_id.is_none() {
    return true;
  }
  db == 0 || grant_db_li.binary_search(&DatabaseId::new(db)).is_ok()
}

impl ValkeySession {
  /// Creates an unauthenticated session with default timeouts.
  #[must_use]
  pub fn new(version: RespVersion, client_id: u64, token: [u8; 16], node_id: u64) -> Self {
    let mut usage = UsageSlice::new(
      EngineKind::Valkey,
      node_id,
      OrgId::new(0),
      DatabaseId::new(0),
      RoleId::new(0),
    );
    usage.window_start_ms = now_ms();
    Self {
      identity: None,
      password_login: false,
      bound_db: false,
      dedicated_db_id: None,
      grant_db_li: Vec::new(),
      auth_required: false,
      policy: AclPolicy::default(),
      version,
      db_id: DatabaseId::new(0),
      db_name: LocalHipStr::borrowed("0"),
      client_name: None,
      lib_name: None,
      lib_ver: None,
      connected_at_ms: now_ms(),
      last_cmd_ms: now_ms(),
      current_cmd: None,
      monitor: None,
      client_id,
      driver_id: 0,
      token,
      sni: None,
      peer: None,
      is_tls: false,
      read_only: false,
      effective: EffectiveTimeout::default(),
      usage,
      cpu_remainder_ns: 0,
      usage_sink: None,
      in_multi: false,
      transaction_start_db_id: None,
      transaction_db_id: None,
      subscribed: false,
      pubsub: PubSubState::new(),
      tracking: TrackingState::new(),
      txn: TxnState::new(),
      buffered_byte: 0,
      partial_frame: false,
      node_id,
      lease: None,
      acl_sync: AclSyncClock::default(),
      login_credential: None,
      repl_link: None,
      write_ts_map: HashMap::new(),
      detached_usage_li: Vec::new(),
      retry_li: Vec::new(),
      storage_transition_li: Vec::new(),
      usage_drop_cnt: 0,
      batch_now: Instant::now(),
    }
  }

  /// Starts one pipeline batch at `now`.
  ///
  /// The reading is shared by every command admitted to the batch, so a
  /// pipelined burst does not sample the monotonic clock per command.
  #[inline]
  pub fn begin_batch(&mut self, now: Instant) {
    self.batch_now = now;
  }

  /// Monotonic start of the current pipeline batch.
  #[inline]
  #[must_use]
  pub const fn batch_now(&self) -> Instant {
    self.batch_now
  }

  /// Records one committed write timestamp for `(org_id, db_id)`.
  #[inline]
  pub(crate) fn record_write_ts(&mut self, org_id: OrgId, db_id: DatabaseId, commit_ts: u64) {
    if commit_ts == 0 {
      return;
    }
    let slot = self.write_ts_map.entry((org_id, db_id)).or_insert(0);
    if commit_ts > *slot {
      *slot = commit_ts;
    }
  }

  /// Records every `(org_id, db_id, commit_ts)` write observed during one command.
  pub(crate) fn record_write_li(&mut self, entry_li: &[(OrgId, DatabaseId, u64)]) {
    for &(org_id, db_id, commit_ts) in entry_li {
      self.record_write_ts(org_id, db_id, commit_ts);
    }
  }

  /// Highest committed write timestamp recorded by this session for `(org_id, db_id)`.
  #[inline]
  #[must_use]
  pub(crate) fn last_write_ts(&self, org_id: OrgId, db_id: DatabaseId) -> u64 {
    self
      .write_ts_map
      .get(&(org_id, db_id))
      .copied()
      .unwrap_or(0)
  }

  /// Whether the session completed a login.
  #[inline]
  #[must_use]
  pub fn authenticated(&self) -> bool {
    self.identity.is_some()
  }

  /// Org owning the current identity, or the system org before login.
  #[inline]
  #[must_use]
  pub fn org_id(&self) -> OrgId {
    self
      .identity
      .as_ref()
      .map_or(OrgId::new(0), |identity| identity.org_id)
  }

  /// Database selected by a directory login, independent of SELECT.
  pub fn database_id(&self) -> Option<DatabaseId> {
    self
      .identity
      .as_ref()
      .filter(|_| self.bound_db)
      .map(|id| id.db_id)
  }

  /// Data and volatile state share the same namespace. Authorization,
  /// billing and connection leases always use the original organization.
  pub(crate) fn data_scope(&self) -> OrgId {
    self.database_id().map_or_else(|| self.org_id(), namespace)
  }

  /// Relative `idle_session_timeout`, or `0` when unlimited.
  #[inline]
  #[must_use]
  pub const fn idle_timeout_ms(&self) -> u64 {
    self.effective.idle_session_ms
  }

  /// Absolute statement deadline of one command.
  #[must_use]
  pub fn statement_budget(&self, now: Instant) -> TimeoutBudget {
    let deadline = match self.effective.statement_ms {
      0 => None,
      ms => Some(now + Duration::from_millis(ms)),
    };
    TimeoutBudget::new(deadline, None, None)
  }

  /// Whether the session sits at a clean dehydration boundary.
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    !self.in_multi
      && !self.subscribed
      && self.monitor.is_none()
      && !self.txn.has_watch()
      && self.buffered_byte == 0
      && !self.partial_frame
  }

  /// Installs one resolved identity and policy.
  pub fn authenticate(&mut self, lookup: ValkeyAclUser) {
    // Pending counters belong to the previous identity and must reach the
    // billing ring before the accumulator is re-scoped.
    self.flush_usage();
    let identity = lookup.auth.identity;
    self.bound_db = lookup.auth.bound_db;
    self.dedicated_db_id = lookup.auth.dedicated_db_id;
    self.grant_db_li = lookup.auth.grant_db_li;
    if self.bound_db {
      self.db_id = DatabaseId::new(0);
      self.db_name = LocalHipStr::borrowed("0");
    } else {
      self.db_id = identity.db_id;
      self.db_name = identity.db_name.clone();
    }
    self.effective = EffectiveTimeout::resolve(
      TimeoutCfg::default(),
      identity.org_ceiling,
      identity.db_ceiling,
      identity.role_ceiling,
    );
    self.cpu_remainder_ns = 0;
    self.reset_usage(identity.org_id, identity.db_id, identity.role_id);
    self.usage.user_id = identity.user_id.map_or(0, UserId::get);
    self.password_login = !lookup.nopass;
    self.login_credential = Some((lookup.nopass, lookup.verifier_li));
    self.identity = Some(identity);
    self.policy = lookup.policy;
    self.auth_required = false;
  }

  pub(crate) fn clear_access(&mut self) {
    self.txn.clear();
    self.in_multi = false;
    self.transaction_start_db_id = None;
    self.transaction_db_id = None;
    self.pubsub.detach_all();
    self.subscribed = false;
    self.tracking.disable();
    self.monitor = None;
    self.repl_link = None;
    self.read_only = false;
    self.write_ts_map.clear();
  }

  /// Drop all authority and any outstanding pushes after a failed lease swap.
  pub(crate) fn logout(&mut self) {
    self.flush_usage();
    self.clear_access();
    self.bound_db = false;
    self.dedicated_db_id = None;
    self.grant_db_li.clear();
    self.identity = None;
    self.password_login = false;
    self.login_credential = None;
    self.lease = None;
    self.auth_required = true;
    self.db_id = DatabaseId::new(0);
    self.db_name = LocalHipStr::borrowed("0");
    self.effective = EffectiveTimeout::default();
    self.policy = AclPolicy::default();
    self.cpu_remainder_ns = 0;
    self.reset_usage(OrgId::new(0), self.db_id, RoleId::new(0));
  }

  /// Whether the authenticated user may select logical database `db`.
  ///
  /// Directory-bound named logins stay inside the named scope validated at
  /// authentication, so every logical database of that scope keeps working.
  /// A non-bound member may only reach database zero or a named database it
  /// holds an explicit grant for; a pure role without a user identity keeps
  /// the ACL-only restriction.
  #[must_use]
  pub fn allows_db_access(&self, db: u64) -> bool {
    db_access_allowed(
      self.bound_db,
      self.identity.as_ref().and_then(|identity| identity.user_id),
      &self.grant_db_li,
      db,
    )
  }

  /// Switches the selected database.
  pub fn select(&mut self, db: u64) {
    // SELECT inside a named database never splits a billing window.
    if !self.bound_db {
      self.flush_usage();
      self.cpu_remainder_ns = 0;
      self.usage.db_id = db;
    }
    self.db_id = DatabaseId::new(db);
    let mut buf = ItoaBuffer::new();
    self.db_name = LocalHipStr::from(buf.format(db));
    self.sync_identity_db();
  }

  /// Sets the negotiated RESP dialect.
  #[inline]
  pub fn set_version(&mut self, version: RespVersion) {
    self.version = version;
  }

  /// Records one command in the usage window.
  pub fn add_usage(&mut self, net_byte: u64, read_op: u64, write_op: u64, cpu_us: u64) {
    self.usage.net_byte_cnt = self.usage.net_byte_cnt.saturating_add(net_byte);
    self.usage.read_op_cnt = self.usage.read_op_cnt.saturating_add(read_op);
    self.usage.write_op_cnt = self.usage.write_op_cnt.saturating_add(write_op);
    self.usage.sql_cpu_us = self.usage.sql_cpu_us.saturating_add(cpu_us);
    // Reuse the command timestamp. If the queue is full, retain this window.
    if self.last_cmd_ms.saturating_sub(self.usage.window_start_ms) >= USAGE_HANDOFF_MS {
      self.try_handoff_usage();
    }
  }

  /// Keep the window intact if the ring cannot accept it yet.
  pub(crate) fn try_handoff_usage(&mut self) {
    if let Some(sink) = &self.usage_sink
      && sink.record_slice(self.usage)
    {
      let (org_id, db_id, role_id) = self.usage_id_li();
      self.reset_usage(org_id, db_id, role_id);
    }
  }

  /// Appends one committed exact storage transition.
  pub fn push_storage_transition(&mut self, transition: StorageTransition) {
    if transition.before != transition.after {
      self.storage_transition_li.push(transition);
    }
  }

  /// Appends committed exact storage transitions of one finished command.
  pub fn push_storage_transition_li(
    &mut self,
    transition_li: impl IntoIterator<Item = ValkeyStorageTransition>,
  ) {
    let raw_li: Vec<ValkeyStorageTransition> = transition_li.into_iter().collect();
    for transition in convert_valkey_transition_li(&raw_li) {
      self.push_storage_transition(transition);
    }
  }

  /// Exact storage transitions committed by this session but not consumed.
  #[must_use]
  pub fn storage_transition_li(&self) -> &[StorageTransition] {
    &self.storage_transition_li
  }

  /// Takes every exact storage transition accumulated by this session.
  #[must_use]
  pub fn take_storage_transition_li(&mut self) -> Vec<StorageTransition> {
    take(&mut self.storage_transition_li)
  }

  /// Pushes the accumulated slice to the usage ring and clears the counters.
  ///
  /// Without an attached sink the slice is parked in the detached ledger so
  /// direct API callers do not lose it when a scope switch flushes the window.
  pub fn flush_usage(&mut self) {
    if self.usage.is_zero() {
      return;
    }
    let slice = self.usage;
    let (org_id, db_id, role_id) = self.usage_id_li();
    self.record_usage_slice(slice);
    self.reset_usage(org_id, db_id, role_id);
  }

  /// Records one settled slice to the sink or the bounded detached ledger.
  pub(crate) fn record_usage_slice(&mut self, slice: UsageSlice) {
    let accepted = self
      .usage_sink
      .as_ref()
      .map(|sink| sink.record_slice(slice));
    match accepted {
      Some(true) => {}
      Some(false)
        if slice.org_id != 0 && !slice.is_zero() && self.retry_li.len() < DETACHED_USAGE_MAX =>
      {
        self.retry_li.push(slice);
      }
      Some(false) => {
        self.usage_drop_cnt = self.usage_drop_cnt.saturating_add(1);
      }
      None if self.detached_usage_li.len() < DETACHED_USAGE_MAX => {
        self.detached_usage_li.push(slice);
      }
      None => self.usage_drop_cnt = self.usage_drop_cnt.saturating_add(1),
    }
  }

  /// Scope changes can settle both the old window and the command itself.
  /// Drain those entries before another command can add more.
  pub(crate) async fn retry_usage(&mut self) -> Result<()> {
    if let Some(sink) = &self.usage_sink {
      while let Some(&slice) = self.retry_li.last() {
        sink.retry_slice(slice).await?;
        self.retry_li.pop();
      }
    }
    Ok(())
  }

  /// Slices the usage ring or detached ledger rejected since the session started.
  #[must_use]
  pub fn usage_drop_cnt(&self) -> u64 {
    self.usage_drop_cnt
  }

  /// Takes the slices settled for earlier scopes while no sink was attached.
  #[must_use]
  pub fn take_detached_usage(&mut self) -> Vec<UsageSlice> {
    take(&mut self.detached_usage_li)
  }

  /// Takes the accumulated slice and clears the counters.
  ///
  /// A slice settled for an earlier scope while no sink was attached is
  /// exposed through [`Self::take_detached_usage`] instead.
  #[must_use]
  pub fn take_usage_slice(&mut self, window_start_ms: u64) -> Option<UsageSlice> {
    if self.usage.is_zero() {
      self.usage.window_start_ms = window_start_ms;
      return None;
    }
    let mut slice = self.usage;
    slice.window_start_ms = window_start_ms;
    let (org_id, db_id, role_id) = self.usage_id_li();
    self.reset_usage(org_id, db_id, role_id);
    Some(slice)
  }

  /// Org, database and role of the accumulated usage window.
  fn usage_id_li(&self) -> (OrgId, DatabaseId, RoleId) {
    match &self.identity {
      Some(identity) => (
        identity.org_id,
        DatabaseId::new(self.usage.db_id),
        identity.role_id,
      ),
      None => (
        OrgId::new(self.usage.org_id),
        DatabaseId::new(self.usage.db_id),
        RoleId::new(self.usage.role_id),
      ),
    }
  }

  /// Mirrors the selected database into the authenticated identity.
  fn sync_identity_db(&mut self) {
    if !self.bound_db
      && let Some(identity) = &mut self.identity
    {
      identity.db_id = self.db_id;
      identity.db_name = self.db_name.clone();
    }
  }

  /// Replaces the accumulated slice with a zeroed window.
  fn reset_usage(&mut self, org_id: OrgId, db_id: DatabaseId, role_id: RoleId) {
    let mut usage = UsageSlice::new(EngineKind::Valkey, self.node_id, org_id, db_id, role_id);
    usage.user_id = self
      .identity
      .as_ref()
      .and_then(|id| id.user_id)
      .map_or(0, UserId::get);
    usage.window_start_ms = now_ms();
    self.usage = usage;
  }
}
