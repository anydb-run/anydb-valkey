//! Client-side caching key tracking and RESP invalidation delivery.
//!
//! Each worker core keeps a bounded table of keys read by tracking sessions,
//! partitioned by `(org, logical database)`, plus the prefix subscriptions of
//! BCAST sessions. A local write or a cross-node CDC key change resolves the
//! affected scope and emits invalidation frames into the pub/sub outbox of the
//! target session, so delivery reuses the existing session wake path. The
//! physical database binding recorded per scope lets a CDC event, which only
//! carries the physical row, resolve the exact logical scopes without leaking
//! invalidations into a sibling database or tenant.

use core::cell::{Cell, RefCell};
use std::{
  collections::VecDeque,
  mem::take,
  rc::{Rc, Weak},
  thread_local,
};

use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_store::PhysDb;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::meta_codec::{CLIENT_SEQ_MASK, client_core_id, client_node_id, make_client_id};

mod delivery;
mod hub_ops;
mod key_cmd;

pub(crate) use delivery::{
  TrackCtx, deliver_invalidation_for_phys, deliver_invalidation_li, mark_redirect_broken,
  redirect_belongs_here, redirect_target_live, resolve_redirect_probe,
};
pub(crate) use key_cmd::{
  begin_command, command_key_li, invocation_spec, is_read_invocation, is_script_write,
  is_write_invocation, raw_key_li,
};

/// Default bound of tracked `(scope, key)` slots per worker core.
pub(crate) const TRACKING_KEY_MAX: usize = 131_072;
/// Default bound of tracked key bytes per worker core.
pub(crate) const TRACKING_KEY_BYTE_MAX: usize = 16 * 1024 * 1024;
/// Default bound of BCAST prefixes per tracking client.
pub(crate) const TRACKING_PREFIX_MAX: usize = 1_024;
/// Bound of pending invalidation keys replayed when a tracking session resumes.
const PENDING_INV_KEY_MAX: usize = 4_096;
/// Default bound of tracking-enabled sessions per worker core.
pub(crate) const TRACKING_CLIENT_MAX: usize = 16_384;
/// Default bound of physical-scope bindings per worker core.
pub(crate) const TRACKING_SCOPE_MAX: usize = 4_096;

/// Weak handle to one core tracking table.
type HubWeak = Weak<RefCell<TrackingHub>>;

// Core-local bindings from parked idle client identifiers to their tracking
// hubs. The idle slot owns only encoded bytes, so this weak table lets the
// idle handle's destructor release the retained hub registration without
// scanning live sessions or polling.
thread_local! {
  static PARKED_HUB: RefCell<HashMap<u64, Vec<HubWeak>>> = RefCell::new(HashMap::new());
}

/// Records the hub registration kept alive by one parked idle handle.
pub(crate) fn park_idle_client(client_id: u64, hub: &Rc<RefCell<TrackingHub>>) {
  PARKED_HUB.with(|cell| {
    let mut map = cell.borrow_mut();
    let weak_li = map.entry(client_id).or_default();
    weak_li.retain(|weak| weak.strong_count() > 0);
    if weak_li.iter().any(|weak| weak.as_ptr() == Rc::as_ptr(hub)) {
      return;
    }
    weak_li.push(Rc::downgrade(hub));
  });
}

/// Transfers the parked hub of one resuming idle handle to its live session.
pub(crate) fn take_idle_hub(client_id: u64) -> Option<Rc<RefCell<TrackingHub>>> {
  PARKED_HUB.with(|cell| {
    let mut map = cell.borrow_mut();
    let weak_li = map.get_mut(&client_id)?;
    while let Some(weak) = weak_li.pop() {
      if let Some(hub) = weak.upgrade() {
        if weak_li.is_empty() {
          map.remove(&client_id);
        }
        return Some(hub);
      }
    }
    map.remove(&client_id);
    None
  })
}

/// Reclaims the parked registration of one destroyed idle handle.
pub(crate) fn release_idle_client(client_id: u64) {
  let weak_li = PARKED_HUB
    .with(|cell| cell.borrow_mut().remove(&client_id))
    .unwrap_or_default();
  for weak in weak_li {
    let Some(hub) = weak.upgrade() else {
      continue;
    };
    let Ok(mut hub) = hub.try_borrow_mut() else {
      continue;
    };
    if hub.is_parked(client_id) {
      hub.remove_client(client_id);
    }
  }
}

/// Configuration flags of one session's client-side caching tracking.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct TrackingCfg {
  /// Whether tracking is enabled.
  pub enabled: bool,
  /// BCAST mode: broadcast every matching key instead of remembering reads.
  pub bcast: bool,
  /// OPTIN mode: only `CLIENT CACHING YES` arms tracking for the next command.
  pub optin: bool,
  /// OPTOUT mode: `CLIENT CACHING NO` skips tracking for the next command.
  pub optout: bool,
  /// NOLOOP: suppress invalidations caused by this session's own writes.
  pub noloop: bool,
  /// Whether `CLIENT CACHING YES|NO` was given for the next command.
  pub caching: bool,
  /// Whether the previous command was a `CLIENT` invocation.
  pub prev_client: bool,
  /// Redirect target client identifier, zero when not redirected.
  pub redirect: u64,
  /// BCAST prefixes; empty means every key.
  pub prefix_li: Vec<Vec<u8>>,
  /// Whether the redirect target has disappeared.
  pub broken_redirect: bool,
}

/// Tracking state carried by one session.
#[derive(Default)]
pub struct TrackingState {
  /// Active tracking options.
  pub(crate) cfg: TrackingCfg,
  /// Per-core tracking table this session is registered in.
  hub: Option<Rc<RefCell<TrackingHub>>>,
  client_id: u64,
  /// Keys recovered from an idle overlay, restored on the next attach.
  pending_key_li: Vec<Vec<u8>>,
  /// Whether dropping this session parks its tracking registration instead of
  /// removing it, so invalidations keep accumulating while the slot rests.
  park_on_drop: Cell<bool>,
}

impl TrackingState {
  /// Builds a disabled tracking state.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Whether tracking is currently enabled.
  #[inline]
  #[must_use]
  pub fn enabled(&self) -> bool {
    self.cfg.enabled
  }

  /// Rebuilds a tracking state from an idle overlay.
  ///
  /// A resumed idle handle hands over its parked hub registration so the live
  /// session owns the eventual cleanup even before its first attach.
  pub(crate) fn restore(
    cfg: TrackingCfg,
    pending_key_li: Vec<Vec<u8>>,
    hub: Option<Rc<RefCell<TrackingHub>>>,
    client_id: u64,
  ) -> Self {
    Self {
      cfg,
      hub,
      client_id,
      pending_key_li,
      park_on_drop: Cell::new(false),
    }
  }

  /// Marks the coming drop as an idle park that keeps the tracking slot.
  pub(crate) fn prepare_park(&self) {
    if self.cfg.enabled {
      self.park_on_drop.set(true);
    }
  }

  /// Keys read by this client before it was parked.
  pub(crate) fn export_keys(&self) -> Vec<Vec<u8>> {
    let Some(hub) = &self.hub else {
      return Vec::new();
    };
    hub.borrow().client_key_li(self.client_id)
  }

  /// Takes the keys recovered from an idle overlay.
  ///
  /// A retained parked registration or queued replay needs the caller's
  /// post-attach hook, so an empty list uses one placeholder key that
  /// [`TrackingHub::remember_keys`] consumes without re-adding it.
  pub(crate) fn take_pending_keys(&mut self) -> Vec<Vec<u8>> {
    let mut key_li = take(&mut self.pending_key_li);
    if let Some(hub) = &self.hub {
      let hub = hub.borrow();
      if key_li.is_empty() && (hub.is_parked(self.client_id) || hub.has_pending(self.client_id)) {
        key_li.push(Vec::new());
      }
    }
    key_li
  }

  /// Binds this session to its core table and refreshes its registration.
  pub(crate) fn attach(
    &mut self,
    hub: &Rc<RefCell<TrackingHub>>,
    client_id: u64,
    org_id: OrgId,
    db_id: DatabaseId,
    phys_db: PhysDb,
  ) {
    self.park_on_drop.set(false);
    if let Some(old) = &self.hub
      && (!Rc::ptr_eq(old, hub) || self.client_id != client_id)
    {
      old.borrow_mut().remove_client(self.client_id);
    }
    self.hub = Some(Rc::clone(hub));
    self.client_id = client_id;
    hub
      .borrow_mut()
      .sync_client(client_id, org_id, db_id, phys_db, &self.cfg);
  }

  /// Installs a new configuration and registers it with the attached table.
  pub(crate) fn apply_cfg(
    &mut self,
    client_id: u64,
    org_id: OrgId,
    db_id: DatabaseId,
    phys_db: PhysDb,
    mut cfg: TrackingCfg,
  ) {
    let max_prefix = self
      .hub
      .as_ref()
      .map_or(TRACKING_PREFIX_MAX, |hub| hub.borrow().max_prefix());
    if cfg.bcast && cfg.prefix_li.len() > max_prefix {
      // An oversized prefix list cannot stay bounded; fall back to the
      // match-all prefix, mark the client broken and flush its cache.
      cfg.prefix_li = vec![Vec::new()];
      cfg.broken_redirect = true;
      if let Some(hub) = &self.hub {
        hub
          .borrow_mut()
          .queue_pending(org_id, client_id, Vec::new(), true);
      }
    }
    self.cfg = cfg;
    if let Some(hub) = self.hub.clone() {
      self.attach(&hub, client_id, org_id, db_id, phys_db);
    }
  }

  /// Disables tracking and drops every registration of this session.
  pub(crate) fn disable(&mut self) {
    self.cfg = TrackingCfg::default();
    if let Some(hub) = &self.hub {
      hub.borrow_mut().remove_client(self.client_id);
    }
  }
}

impl Drop for TrackingState {
  fn drop(&mut self) {
    let Some(hub_rc) = &self.hub else {
      return;
    };
    let Ok(mut hub) = hub_rc.try_borrow_mut() else {
      return;
    };
    if self.park_on_drop.get() && self.cfg.enabled {
      hub.park_client(self.client_id);
      park_idle_client(self.client_id, hub_rc);
    } else {
      hub.remove_client(self.client_id);
    }
  }
}

/// One invalidation frame addressed to a concrete connection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Invalidation {
  /// Org owning both the changed key and the recipient.
  pub org_id: OrgId,
  /// Tracking client that owns the key entry.
  pub source_id: u64,
  /// Connection that receives the frame, after redirection.
  pub target_id: u64,
  /// Invalidated keys; empty only when `null` is set.
  pub key_li: Vec<Vec<u8>>,
  /// Send the flush-all null invalidation.
  pub null: bool,
  /// Whether the recipient came from a redirect.
  pub redirected: bool,
}

/// Tracking membership of one enabled client.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ClientTrack {
  org_id: OrgId,
  db_id: DatabaseId,
  /// Current BCAST flag, so leftover key entries never reach a BCAST client.
  bcast: bool,
  noloop: bool,
  redirect: u64,
  prefix_li: Vec<Vec<u8>>,
  broken_redirect: bool,
}

/// Clients that read one tracked key plus its insertion sequence.
struct KeyEntry {
  client_li: Vec<u64>,
  seq: u64,
}

/// Tracking entries of one `(org, logical database)` scope.
#[derive(Default)]
struct ScopeTable {
  /// Tracked key bytes to the clients that read them.
  keys: HashMap<Vec<u8>, KeyEntry>,
  /// BCAST prefix to the clients registered for it.
  prefixes: HashMap<Vec<u8>, Vec<u64>>,
}

/// Logical tracking scope of one org and database.
type ScopeKey = (OrgId, DatabaseId);
/// Physical database binding of one org.
type PhysKey = (OrgId, PhysDb);

/// One insertion-order slot of a tracked key.
struct OrderSlot {
  org_id: OrgId,
  db_id: DatabaseId,
  key: Vec<u8>,
  seq: u64,
}

/// Maximum number of reclaimable stale slots kept before compacting `order`.
const ORDER_STALE_MAX: usize = 64;

/// Per-core bounded tracking table and invalidation resolver.
pub(crate) struct TrackingHub {
  scope: HashMap<ScopeKey, ScopeTable>,
  /// Physical binding of every observed logical scope, so a CDC row resolves
  /// the exact logical scopes it belongs to.
  scope_phys: HashMap<ScopeKey, PhysDb>,
  phys_scope: HashMap<PhysKey, Vec<DatabaseId>>,
  clients: HashMap<u64, ClientTrack>,
  /// Insertion order of tracked keys for deterministic bounded eviction.
  order: VecDeque<OrderSlot>,
  next_seq: u64,
  key_cnt: usize,
  key_byte_cnt: usize,
  max_key: usize,
  max_key_byte: usize,
  max_prefix: usize,
  max_client: usize,
  /// Tracking clients whose active session is parked in an idle slot.
  parked: HashSet<u64>,
  /// Invalidation frames accumulated while a client was parked or broken.
  pending_inv: HashMap<u64, PendingInvalidation>,
  /// Redirect existence probes awaiting a reply, keyed by the encoded probe
  /// identifier carried in the mesh `source_id` field.
  probe_reply: HashMap<u64, ProbeSlot>,
  /// Last issued probe sequence inside the source core identifier.
  next_probe: u64,
}

/// One pending redirect existence probe answer.
struct ProbeSlot {
  /// Tracking client that issued the probe.
  source_id: u64,
  /// Redirect target being probed.
  target_id: u64,
  /// Owner core answer once received.
  ok: Option<bool>,
}

/// Outcome of marking one redirect target as broken.
pub(crate) enum MarkRedirectBroken {
  /// The client does not exist in the scope or redirects elsewhere.
  Unmatched,
  /// The redirect was already marked broken and needs no new push.
  AlreadyBroken,
  /// The client is active and the frame can be pushed immediately.
  Notify,
  /// The client is parked; the frame and null flush wait for restore.
  Deferred,
}

/// Bounded invalidation batch replayed when a parked client resumes.
struct PendingInvalidation {
  org_id: OrgId,
  key_li: Vec<Vec<u8>>,
  null: bool,
  /// Broken redirect target identifier to report on resume.
  redir_broken: Option<u64>,
}

impl Default for TrackingHub {
  fn default() -> Self {
    Self::new()
  }
}

impl TrackingHub {
  /// Builds an empty bounded tracking table.
  #[must_use]
  pub fn new() -> Self {
    Self {
      scope: HashMap::new(),
      scope_phys: HashMap::new(),
      phys_scope: HashMap::new(),
      clients: HashMap::new(),
      order: VecDeque::new(),
      next_seq: 0,
      key_cnt: 0,
      key_byte_cnt: 0,
      max_key: TRACKING_KEY_MAX,
      max_key_byte: TRACKING_KEY_BYTE_MAX,
      max_prefix: TRACKING_PREFIX_MAX,
      max_client: TRACKING_CLIENT_MAX,
      parked: HashSet::new(),
      pending_inv: HashMap::new(),
      probe_reply: HashMap::new(),
      next_probe: 0,
    }
  }

  /// Updates the tracked-key slot bound.
  pub(crate) fn set_key_max(&mut self, max: usize) {
    self.max_key = max.clamp(1, TRACKING_KEY_MAX);
  }

  /// Updates the tracked-key byte bound.
  pub(crate) fn set_key_byte_max(&mut self, max: usize) {
    self.max_key_byte = max.clamp(1, TRACKING_KEY_BYTE_MAX);
  }

  /// Updates the BCAST prefix count bound.
  pub(crate) fn set_prefix_max(&mut self, max: usize) {
    self.max_prefix = max.clamp(1, TRACKING_PREFIX_MAX);
  }

  /// Updates the tracking client count bound.
  pub(crate) fn set_client_max(&mut self, max: usize) {
    self.max_client = max.clamp(1, TRACKING_CLIENT_MAX);
  }

  /// Number of parked tracking clients held by this core.
  #[must_use]
  pub(crate) fn parked_cnt(&self) -> usize {
    self.parked.len()
  }

  /// Current BCAST prefix count bound.
  #[must_use]
  pub(crate) fn max_prefix(&self) -> usize {
    self.max_prefix
  }

  /// Number of tracked key slots held by this core.
  #[must_use]
  pub(crate) fn key_cnt(&self) -> usize {
    self.key_cnt
  }

  /// Number of tracked key bytes held by this core.
  #[must_use]
  pub(crate) fn key_byte_cnt(&self) -> usize {
    self.key_byte_cnt
  }

  /// Counts logical-to-physical scope bindings and physical scope lists.
  #[must_use]
  pub(crate) fn phys_binding_cnt(&self) -> (usize, usize) {
    (self.scope_phys.len(), self.phys_scope.len())
  }

  /// Number of registered tracking sessions.
  #[must_use]
  pub(crate) fn client_cnt(&self) -> usize {
    self.clients.len()
  }

  /// Refreshes one enabled client registration, or drops it when disabled.
  pub(crate) fn sync_client(
    &mut self,
    client_id: u64,
    org_id: OrgId,
    db_id: DatabaseId,
    phys_db: PhysDb,
    cfg: &TrackingCfg,
  ) {
    if !cfg.enabled {
      self.remove_client(client_id);
      return;
    }
    if self.clients.len() >= self.max_client && !self.clients.contains_key(&client_id) {
      return;
    }
    let mut broken = cfg.broken_redirect;
    let prefix_li = if cfg.bcast {
      if cfg.prefix_li.is_empty() {
        vec![Vec::new()]
      } else if cfg.prefix_li.len() > self.max_prefix {
        broken = true;
        self.queue_pending(org_id, client_id, Vec::new(), true);
        vec![Vec::new()]
      } else {
        cfg.prefix_li.clone()
      }
    } else {
      Vec::new()
    };
    let want = ClientTrack {
      org_id,
      db_id,
      bcast: cfg.bcast,
      noloop: cfg.noloop,
      redirect: cfg.redirect,
      prefix_li,
      broken_redirect: broken,
    };
    if self.clients.get(&client_id) == Some(&want) {
      self.note_phys(org_id, db_id, phys_db);
      return;
    }
    if let Some(old) = self.clients.remove(&client_id) {
      if old.org_id != org_id || old.db_id != db_id || old.bcast != want.bcast || want.bcast {
        self.purge_keys(client_id, old.org_id, old.db_id);
      }
      self.remove_prefixes(client_id, &old);
      self.prune_scope((old.org_id, old.db_id));
    }
    if !want.prefix_li.is_empty() {
      let table = self.scope.entry((org_id, db_id)).or_default();
      for prefix in &want.prefix_li {
        let ids = table.prefixes.entry(prefix.clone()).or_default();
        if !ids.contains(&client_id) {
          ids.push(client_id);
        }
      }
    }
    self.note_phys(org_id, db_id, phys_db);
    self.clients.insert(client_id, want);
  }

  /// Marks the redirect of one tracking client as broken.
  ///
  /// Returns whether the client exists in `org_id` and redirects to
  /// `redirect_id`.
  pub(crate) fn mark_redirect_broken(
    &mut self,
    org_id: OrgId,
    client_id: u64,
    redirect_id: u64,
  ) -> MarkRedirectBroken {
    let Some(client) = self.clients.get(&client_id) else {
      return MarkRedirectBroken::Unmatched;
    };
    if client.org_id != org_id || client.redirect != redirect_id {
      return MarkRedirectBroken::Unmatched;
    }
    let parked = self.parked.contains(&client_id);
    let newly = !client.broken_redirect;
    if let Some(client) = self.clients.get_mut(&client_id) {
      client.broken_redirect = true;
    }
    if parked {
      self.queue_redirect_broken(org_id, client_id, redirect_id);
      return MarkRedirectBroken::Deferred;
    }
    if newly {
      MarkRedirectBroken::Notify
    } else {
      MarkRedirectBroken::AlreadyBroken
    }
  }

  /// Registers one pending redirect probe of one tracking client.
  ///
  /// The returned identifier reuses the source client's node/core bits with a
  /// fresh sequence, so a late reply from a timed-out probe can never answer a
  /// later probe for the same client and target pair.
  pub(crate) fn begin_redirect_probe(&mut self, source_id: u64, target_id: u64) -> u64 {
    let node_id = client_node_id(source_id);
    let core_id = client_core_id(source_id);
    loop {
      self.next_probe = self.next_probe.wrapping_add(1) & CLIENT_SEQ_MASK;
      if self.next_probe == 0 {
        continue;
      }
      let probe_id = make_client_id(node_id, core_id, self.next_probe);
      if self.probe_reply.contains_key(&probe_id) {
        continue;
      }
      self.probe_reply.insert(
        probe_id,
        ProbeSlot {
          source_id,
          target_id,
          ok: None,
        },
      );
      return probe_id;
    }
  }

  /// Takes the completed answer of one redirect probe, if already received.
  pub(crate) fn take_redirect_probe(&mut self, probe_id: u64) -> Option<bool> {
    let ok = self.probe_reply.get(&probe_id)?.ok?;
    self.probe_reply.remove(&probe_id);
    Some(ok)
  }

  /// Drops one pending redirect probe without an answer.
  pub(crate) fn cancel_redirect_probe(&mut self, probe_id: u64) {
    self.probe_reply.remove(&probe_id);
  }

  /// Stores the owner core's answer to one pending redirect probe.
  pub(crate) fn resolve_redirect_probe(&mut self, probe_id: u64, target_id: u64, ok: bool) {
    let Some(slot) = self.probe_reply.get_mut(&probe_id) else {
      return;
    };
    if slot.target_id != target_id {
      return;
    }
    slot.ok = Some(ok);
  }

  /// Whether one client's redirect target has been marked broken.
  #[must_use]
  pub(crate) fn is_redirect_broken(&self, client_id: u64) -> bool {
    self
      .clients
      .get(&client_id)
      .is_some_and(|client| client.broken_redirect)
  }

  /// Whether any client of one scope tracks `key`, by exact key or BCAST prefix.
  #[must_use]
  pub(crate) fn tracks_key(&self, org_id: OrgId, db_id: DatabaseId, key: &[u8]) -> bool {
    let Some(table) = self.scope.get(&(org_id, db_id)) else {
      return false;
    };
    if table.keys.contains_key(key) {
      return true;
    }
    table
      .prefixes
      .iter()
      .any(|(prefix, ids)| !ids.is_empty() && key.starts_with(prefix))
  }

  /// Keys currently remembered for one non-BCAST client.
  #[must_use]
  pub(crate) fn client_key_li(&self, client_id: u64) -> Vec<Vec<u8>> {
    let Some(client) = self.clients.get(&client_id) else {
      return Vec::new();
    };
    if client.bcast {
      return Vec::new();
    }
    self
      .scope
      .get(&(client.org_id, client.db_id))
      .map_or_else(Vec::new, |table| {
        table
          .keys
          .iter()
          .filter(|(_, entry)| entry.client_li.contains(&client_id))
          .map(|(key, _)| key.clone())
          .collect()
      })
  }
}
