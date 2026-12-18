//! Multi-org Valkey login resolution and connection-slot leases.
//!
//! [`ValkeyAuth`] reuses the frozen [`anydb_org::OrgPlane`] for
//! `<prefix>_sys` role metadata, `EngineKind::Valkey`, credentials, TLS policy
//! and `SYS_CONN_LEASE` accounting. Runtime ACL users and RBAC roles live only
//! in `SYS_ORG_ACL_DOC`; the in-memory maps are a pure cache of those
//! authoritative documents, never a second storage track.

use core::{cell::RefCell, fmt, result::Result as CoreResult};
use std::rc::Rc;

use anydb_base::{
  AuthCredential, BoundedLru, DatabaseId, EngineKind, Error as BaseError, LeaseOwnerId, OrgId,
  RoleId, RoleScope, TimeoutBudget, TimeoutCeiling,
  crypto::{ct_eq, sha256 as crypto_sha256},
};
use anydb_engine_spi::{EngineLoginReq, SessionIdentity};
use anydb_kv::{KvClient, TiKvClient};
use anydb_org::{
  AuthLookup, ConnLeaseStore, DbEngine, OrgLoader, OrgMeta, OrgPlane, OrgRole, OrgSnapshot,
  TiKvOrgStore,
};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

pub(crate) mod clause;
mod query;
mod resolve;
mod snapshot;

pub(crate) use clause::apply_user_clause_li;
use resolve::{runtime_org_role, upsert_snapshot_role};

use crate::{acl::AclPolicy, error::Error, login_reply::verify_credential};

/// Management commands and views are disabled on ordinary listeners.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum AdminPlane {
  /// Ordinary Valkey protocol.
  #[default]
  Business,
  /// Shared platform and organization management entry.
  Management,
}

/// Resident orgs one core keeps of each org-scoped auth cache.
const AUTH_ORG_CACHE_CAP: usize = 4_096;

/// SHA-256 digest of one plaintext password.
#[must_use]
pub fn sha256(raw: &[u8]) -> [u8; 32] {
  crypto_sha256(raw)
}

/// Constant-time equality of two SHA-256 verifiers.
#[must_use]
pub fn constant_time_eq(left: &[u8; 32], right: &[u8; 32]) -> bool {
  ct_eq(left, right)
}

/// Resolved ACL user bound to one login attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValkeyAclUser {
  /// Org, database, role and timeout metadata resolved from `<prefix>_sys`.
  pub auth: AuthLookup,
  /// Compiled effective policy: user selectors plus granted role selectors.
  pub policy: AclPolicy,
  /// Whether every password is accepted.
  pub nopass: bool,
  /// Accepted verifiers; empty when [`Self::nopass`] is set.
  pub verifier_li: Vec<AuthCredential>,
}

impl ValkeyAclUser {
  /// Org owning the ACL user.
  #[inline]
  #[must_use]
  pub fn org_id(&self) -> OrgId {
    self.auth.identity.org_id
  }

  /// Bound database or the requested legacy SELECT index.
  #[inline]
  #[must_use]
  pub fn db_id(&self) -> DatabaseId {
    self.auth.identity.db_id
  }

  /// ACL user identifier.
  #[inline]
  #[must_use]
  pub fn role_id(&self) -> RoleId {
    self.auth.identity.role_id
  }

  /// Whether the supplied password verifies against any accepted verifier.
  #[must_use]
  pub fn verify_password(&self, password: &[u8]) -> bool {
    self.nopass
      || self
        .verifier_li
        .iter()
        .any(|credential| verify_credential(credential, password))
  }

  /// Whether the user may log in without an `AUTH` command.
  #[inline]
  #[must_use]
  pub fn allows_implicit_login(&self) -> bool {
    self.nopass
  }
}

/// One runtime ACL user created by `ACL SETUSER`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclUserRecord {
  /// Org the user belongs to.
  pub org_name: LocalHipStr<'static>,
  /// User name inside the org.
  pub name: LocalHipStr<'static>,
  /// Whether the user may log in.
  pub enabled: bool,
  /// Whether every password is accepted.
  pub nopass: bool,
  /// Whether the password was explicitly cleared by `resetpass`/`reset`.
  ///
  /// A cleared password keeps [`Self::verifier_li`] empty and must not fall
  /// back to the resident role verifier.
  pub pass_reset: bool,
  /// Accepted password verifiers.
  pub verifier_li: Vec<AuthCredential>,
  /// Whether this user owns a runtime-only `SYS_ORG_ROLE` row.
  ///
  /// The flag is persisted in the ACL document, so every peer and every
  /// restart knows whether `ACL SETUSER` may create or alter that role row.
  /// A runtime user created by `ACL SETUSER` is `true`; an override of a
  /// resident org role is `false`.
  pub is_runtime_role: bool,
  /// Stable role identifier used by usage slices and connection leases.
  pub role_id: RoleId,
  /// RBAC roles granted to this user, in assignment order.
  pub role_name_li: Vec<LocalHipStr<'static>>,
  /// Own selectors and host rules; granted role selectors are merged at login.
  pub policy: AclPolicy,
}

/// One runtime RBAC role created by `ACL SETROLE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AclRoleRecord {
  /// Org the role belongs to.
  pub(crate) org_name: LocalHipStr<'static>,
  /// Role name inside the org.
  pub(crate) name: LocalHipStr<'static>,
  /// Role selectors.
  pub(crate) policy: AclPolicy,
}

/// Key of one runtime ACL user: org name and user name.
type UserKey = (LocalHipStr<'static>, LocalHipStr<'static>);

/// Key of one resident role: org name and role name.
type RoleKey = (LocalHipStr<'static>, LocalHipStr<'static>);

/// Runtime ACL users of one core.
type UserMap = HashMap<UserKey, AclUserRecord>;

/// Runtime RBAC roles of one core.
type RoleMap = HashMap<RoleKey, AclRoleRecord>;

/// Org name to org identifier index populated from snapshots.
type OrgIdMap = BoundedLru<LocalHipStr<'static>, OrgId>;

/// Resident credential and login flag of one org role.
#[derive(Debug, Clone)]
struct ResidentRoleInfo {
  /// Protocol verifier persisted in `<prefix>_sys`.
  credential: AuthCredential,
  /// Whether the role may log in.
  can_login: bool,
}

/// Resident credential index of every org role.
type RoleInfoMap = HashMap<RoleKey, ResidentRoleInfo>;

/// Shared compiled policy of every resident org role.
type PolicyMap = BoundedLru<(OrgId, RoleId), Rc<AclPolicy>>;

/// Org metadata captured from the authoritative `<prefix>_sys` snapshot.
#[derive(Debug, Clone)]
pub(crate) struct OrgMetaInfo {
  /// Org metadata.
  pub(crate) meta: OrgMeta,
  /// Valkey engine connection cap; zero inherits the org cap.
  pub(crate) valkey_cap: u32,
}

impl OrgMetaInfo {
  /// Captures the routing-relevant fields of one snapshot.
  fn from_snapshot(snapshot: &OrgSnapshot) -> Self {
    let valkey_cap = snapshot
      .allocation_li
      .iter()
      .find(|allocation| allocation.engine == EngineKind::Valkey)
      .map_or(0, |allocation| allocation.max_conn);
    Self {
      meta: snapshot.meta.clone(),
      valkey_cap,
    }
  }
}

/// Org loader and quota store bound to the shared KV backend.
pub type ValkeyOrgStore<B = TiKvClient> = TiKvOrgStore<B>;

/// Login plane bound to one static backend.
pub type ValkeyAuthPlane<B = TiKvClient> = ValkeyAuth<ValkeyOrgStore<B>, ValkeyOrgStore<B>>;

/// Valkey login resolver and connection-slot accounting.
pub struct ValkeyAuth<L = ValkeyOrgStore, S = ValkeyOrgStore> {
  plane: OrgPlane<L, S>,
  loader: L,
  role_id_map: RefCell<HashMap<RoleKey, RoleId>>,
  role_info_map: RefCell<RoleInfoMap>,
  user_map: RefCell<UserMap>,
  role_map: RefCell<RoleMap>,
  org_map: RefCell<OrgIdMap>,
  org_meta_map: RefCell<BoundedLru<LocalHipStr<'static>, OrgMetaInfo>>,
  org_snapshot_map: RefCell<BoundedLru<OrgId, OrgSnapshot>>,
  runtime_role_set: RefCell<HashSet<(OrgId, RoleId)>>,
  /// Shared compiled policy of every resident org role.
  policy_map: RefCell<PolicyMap>,
  pub(crate) admin_plane: AdminPlane,
  pub(crate) db_engine_li: Vec<Rc<dyn DbEngine>>,
  default_org: Option<LocalHipStr<'static>>,
}

impl<L, S> fmt::Debug for ValkeyAuth<L, S> {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ValkeyAuth")
      .field("role_cnt", &self.role_id_map.borrow().len())
      .field("user_cnt", &self.user_map.borrow().len())
      .field("role_acl_cnt", &self.role_map.borrow().len())
      .finish_non_exhaustive()
  }
}

impl<B: KvClient + 'static> ValkeyAuth<TiKvOrgStore<B>, TiKvOrgStore<B>> {
  /// Creates a plane over one shared TiKV-backed org store with a per-worker identity.
  ///
  /// `cluster_node_id` is assigned once per compute node and `core_id` must be
  /// unique within the process, so two worker cores never share one
  /// `SYS_CONN_LEASE` slice key.
  ///
  /// # Errors
  ///
  /// Returns the org cache or worker identity construction failure.
  pub fn with_tikv_node(
    cap: usize,
    store: ValkeyOrgStore<B>,
    cluster_node_id: u32,
    core_id: u32,
  ) -> CoreResult<Self, Error> {
    let loader = store.clone();
    let plane = OrgPlane::with_node(
      cap,
      store.clone(),
      store,
      cluster_node_id,
      core_id,
      LeaseOwnerId::generate()?,
    )
    .map_err(BaseError::from)?;
    Ok(Self::new(plane, loader))
  }
}

impl<B: KvClient + 'static> ValkeyAuth<TiKvOrgStore<B>, TiKvOrgStore<B>> {
  /// Writes the authoritative `SYS_ORG_ROLE` row of one runtime ACL user.
  ///
  /// The row is written without touching the in-memory snapshot, so the caller
  /// can run this inside the ACL guard critical section and install the result
  /// only after every retryable conflict has converged.
  ///
  /// Returns `None` for an override of a resident role, which keeps its
  /// authoritative row.
  ///
  /// # Errors
  ///
  /// Returns a control-plane failure; the caller keeps its previous state.
  pub(crate) async fn persist_runtime_role(
    &self,
    record: &AclUserRecord,
    org_id: OrgId,
  ) -> CoreResult<Option<OrgRole>, Error> {
    if !record.is_runtime_role {
      return Ok(None);
    }
    let budget = TimeoutBudget::empty();
    let existing = self
      .loader
      .get_role(org_id, EngineKind::Valkey, record.role_id, budget)
      .await
      .map_err(|err| Error::Base(err.to_base()))?;
    let role = runtime_org_role(record, org_id, existing.as_ref());
    // An org persisted in `<prefix>_sys` also receives the role row, so a
    // peer or a restart resolves it from the authoritative snapshot.
    if self
      .loader
      .load_by_id(org_id, budget)
      .await
      .map_err(|err| Error::Base(err.to_base()))?
      .is_some()
    {
      if existing.is_some() {
        self
          .loader
          .alter_role(&role, budget)
          .await
          .map_err(|err| Error::Base(err.to_base()))?;
      } else {
        self
          .loader
          .create_role(&role, budget)
          .await
          .map_err(|err| Error::Base(err.to_base()))?;
      }
    }
    Ok(Some(role))
  }

  /// Installs one role row already persisted by [`Self::persist_runtime_role`].
  ///
  /// # Errors
  ///
  /// Returns the snapshot validation failure without touching the role table.
  pub(crate) fn install_runtime_role(&self, role: OrgRole) -> CoreResult<(), Error> {
    let org_id = role.org_id;
    let snapshot = self.org_snapshot_map.borrow().get(&org_id);
    let Some(mut snapshot) = snapshot else {
      return Err(Error::Protocol("valkey org snapshot is not resident"));
    };
    upsert_snapshot_role(&mut snapshot, role.clone());
    self
      .runtime_role_set
      .borrow_mut()
      .insert((org_id, role.role_id));
    self.install_snapshot(snapshot)
  }

  /// Drops the authoritative `SYS_ORG_ROLE` row of one removed runtime user.
  ///
  /// The row is dropped without touching the in-memory snapshot, so the caller
  /// can run this inside the ACL guard critical section.
  ///
  /// # Errors
  ///
  /// Returns a control-plane failure; the caller keeps its previous state.
  pub(crate) async fn persist_drop_runtime_role(
    &self,
    org_id: OrgId,
    role_id: RoleId,
  ) -> CoreResult<(), Error> {
    let budget = TimeoutBudget::empty();
    if self
      .loader
      .load_by_id(org_id, budget)
      .await
      .map_err(|err| Error::Base(err.to_base()))?
      .is_some()
    {
      self
        .loader
        .drop_role(org_id, EngineKind::Valkey, role_id, budget)
        .await
        .map_err(|err| Error::Base(err.to_base()))?;
    }
    Ok(())
  }

  /// Installs the removal of one role row dropped by
  /// [`Self::persist_drop_runtime_role`].
  ///
  /// # Errors
  ///
  /// Returns the snapshot validation failure without touching the role table.
  pub(crate) fn install_drop_runtime_role(
    &self,
    org_id: OrgId,
    role_id: RoleId,
  ) -> CoreResult<(), Error> {
    self
      .runtime_role_set
      .borrow_mut()
      .remove(&(org_id, role_id));
    let snapshot = self.org_snapshot_map.borrow().get(&org_id);
    if let Some(mut snapshot) = snapshot {
      snapshot
        .role_li
        .retain(|role| role.engine != EngineKind::Valkey || role.role_id != role_id);
      return self.install_snapshot(snapshot);
    }
    Ok(())
  }
}

impl<L: OrgLoader, S: ConnLeaseStore> ValkeyAuth<L, S> {
  /// Reloads one org snapshot only when the loader owns a persisted org.
  ///
  /// A purely in-memory snapshot (the deterministic fixture) has no persisted
  /// row, so the resident cache stays authoritative for that core.
  ///
  /// # Errors
  ///
  /// Returns a storage or validation failure from the loader.
  pub(crate) async fn refresh_org_if_present(
    &self,
    org_id: OrgId,
    timeout: TimeoutBudget,
  ) -> CoreResult<(), Error> {
    let observed = self.plane.observe_org(org_id);
    if let Some(snapshot) = self
      .loader
      .load_by_id(org_id, timeout)
      .await
      .map_err(|err| Error::Base(err.to_base()))?
    {
      if self.plane.observe_org(org_id) != observed {
        return Err(Error::Auth);
      }
      self.install_snapshot(snapshot)?;
    }
    Ok(())
  }

  /// Drops every local cache entry of one deleted organization.
  ///
  /// The shared org plane already drops its snapshot on CDC invalidation, but
  /// this resolver keeps a second name-indexed view for ACL documents. Once
  /// the primary org row is deleted, an ACL resync must not reinstall that
  /// stale view into the plane.
  pub(crate) fn forget_org_cache(&self, org_id: OrgId) {
    let mut name_li: Vec<LocalHipStr<'static>> = Vec::new();
    self.org_map.borrow().for_each(|name, id| {
      if *id == org_id {
        name_li.push(name.clone());
      }
    });
    self.org_meta_map.borrow().for_each(|name, info| {
      if info.meta.org_id == org_id {
        name_li.push(name.clone());
      }
    });
    if let Some(snapshot) = self.org_snapshot_map.borrow().get(&org_id) {
      name_li.push(snapshot.meta.name.clone());
    }
    name_li.sort_unstable_by(|left, right| left.as_str().cmp(right.as_str()));
    name_li.dedup_by(|left, right| left.as_str() == right.as_str());
    for name in &name_li {
      let _ = self.org_map.borrow_mut().remove(name);
      let _ = self.org_meta_map.borrow_mut().remove(name);
      self
        .role_id_map
        .borrow_mut()
        .retain(|(org, _), _| org.as_str() != name.as_str());
      self
        .role_info_map
        .borrow_mut()
        .retain(|(org, _), _| org.as_str() != name.as_str());
      self
        .user_map
        .borrow_mut()
        .retain(|(org, _), _| org.as_str() != name.as_str());
      self
        .role_map
        .borrow_mut()
        .retain(|(org, _), _| org.as_str() != name.as_str());
    }
    let _ = self.org_snapshot_map.borrow_mut().remove(&org_id);
    self
      .policy_map
      .borrow_mut()
      .remove_where(|(org, _), _| *org == org_id);
    self
      .runtime_role_set
      .borrow_mut()
      .retain(|(org, _)| *org != org_id);
  }

  /// Whether `name` is a resident role of the org snapshot.
  #[must_use]
  pub(crate) fn is_resident_role(&self, org_name: &str, name: &str) -> bool {
    let key = (
      LocalHipStr::from(org_name.to_owned()),
      LocalHipStr::from(name.to_owned()),
    );
    let Some(role_id) = self.role_id_map.borrow().get(&key).copied() else {
      return false;
    };
    let Some(org_id) = self.org_map.borrow().get(org_name) else {
      return false;
    };
    !self.runtime_role_set.borrow().contains(&(org_id, role_id))
  }

  /// Binds the resolver to one per-core org plane and its authoritative loader.
  #[must_use]
  pub fn new(plane: OrgPlane<L, S>, loader: L) -> Self {
    Self {
      plane,
      loader,
      role_id_map: RefCell::new(HashMap::new()),
      role_info_map: RefCell::new(HashMap::new()),
      user_map: RefCell::new(UserMap::new()),
      role_map: RefCell::new(RoleMap::new()),
      org_map: RefCell::new(OrgIdMap::with_const_cap::<AUTH_ORG_CACHE_CAP>()),
      org_meta_map: RefCell::new(BoundedLru::with_const_cap::<AUTH_ORG_CACHE_CAP>()),
      org_snapshot_map: RefCell::new(BoundedLru::with_const_cap::<AUTH_ORG_CACHE_CAP>()),
      runtime_role_set: RefCell::new(HashSet::new()),
      policy_map: RefCell::new(PolicyMap::with_const_cap::<AUTH_ORG_CACHE_CAP>()),
      admin_plane: AdminPlane::Business,
      db_engine_li: Vec::new(),
      default_org: None,
    }
  }

  /// Replaces the runtime ACL user overrides for `org_name` with `record_li`.
  ///
  /// # Errors
  ///
  /// Returns the snapshot validation failure without touching the user table,
  /// so a malformed ACL document can never half-apply.
  pub(crate) fn replace_org_user_li(
    &self,
    org_name: &str,
    record_li: Vec<AclUserRecord>,
  ) -> CoreResult<(), Error> {
    let org_id = self.org_map.borrow().get(org_name);
    if let Some(org_id) = org_id {
      let snapshot = self.org_snapshot_map.borrow().get(&org_id);
      if let Some(mut snapshot) = snapshot {
        // A runtime user owns a `SYS_ORG_ROLE` row. Its persisted flag is
        // authoritative, so a peer or a restart restores both the local role
        // row and the runtime index instead of trusting process memory.
        let runtime_li: Vec<&AclUserRecord> = record_li
          .iter()
          .filter(|record| record.is_runtime_role)
          .collect();
        for record in &runtime_li {
          let existing = snapshot
            .role_li
            .iter()
            .find(|role| {
              role.engine == EngineKind::Valkey
                && role.role_id == record.role_id
                && role.name == record.name
            })
            .cloned();
          let role = runtime_org_role(record, org_id, existing.as_ref());
          upsert_snapshot_role(&mut snapshot, role);
        }
        // A deleted runtime user must lose the role row that backed its
        // connection lease, otherwise a peer could still authenticate it.
        let stale_li: Vec<RoleId> = {
          let set = self.runtime_role_set.borrow();
          set
            .iter()
            .filter(|(org, role_id)| {
              *org == org_id && !runtime_li.iter().any(|record| record.role_id == *role_id)
            })
            .map(|(_, role_id)| *role_id)
            .collect()
        };
        if !stale_li.is_empty() {
          snapshot
            .role_li
            .retain(|role| role.engine != EngineKind::Valkey || !stale_li.contains(&role.role_id));
        }
        self.install_snapshot(snapshot)?;
        let mut set = self.runtime_role_set.borrow_mut();
        set.retain(|(org, _)| *org != org_id);
        for record in &runtime_li {
          set.insert((org_id, record.role_id));
        }
      }
    }
    let mut map = self.user_map.borrow_mut();
    map.retain(|(org, _), _| org.as_str() != org_name);
    for record in record_li {
      let key = (record.org_name.clone(), record.name.clone());
      map.insert(key, record);
    }
    Ok(())
  }

  /// Replaces the runtime RBAC roles of `org_name` with `role_li`.
  pub(crate) fn replace_org_role_li(&self, org_name: &str, role_li: Vec<AclRoleRecord>) {
    let mut map = self.role_map.borrow_mut();
    map.retain(|(org, _), _| org.as_str() != org_name);
    for role in role_li {
      let key = (role.org_name.clone(), role.name.clone());
      map.insert(key, role);
    }
  }

  /// Inserts or replaces one runtime ACL user record in memory.
  pub(crate) fn upsert_user(&self, record: AclUserRecord) {
    let key = (record.org_name.clone(), record.name.clone());
    self.user_map.borrow_mut().insert(key, record);
  }

  /// Inserts or replaces one runtime RBAC role record in memory.
  pub(crate) fn upsert_role(&self, role: AclRoleRecord) {
    let key = (role.org_name.clone(), role.name.clone());
    self.role_map.borrow_mut().insert(key, role);
  }

  /// Returns the shared policy handle of one resident org role.
  pub(crate) fn shared_policy(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    org_name: &str,
    role_name: &str,
    policy: &AclPolicy,
  ) -> Rc<AclPolicy> {
    let covered = self.user_map.borrow().contains_key(&(
      LocalHipStr::from(org_name.to_owned()),
      LocalHipStr::from(role_name.to_owned()),
    ));
    if covered {
      return Rc::new(policy.clone());
    }
    let map = self.policy_map.borrow_mut();
    if let Some(shared) = map.get(&(org_id, role_id)) {
      return shared;
    }
    let shared = Rc::new(policy.clone());
    let _ = map.insert((org_id, role_id), Rc::clone(&shared));
    shared
  }

  /// Org plane shared with the other listeners of this core.
  #[inline]
  #[must_use]
  pub fn plane(&self) -> &OrgPlane<L, S> {
    &self.plane
  }

  /// Enable one native command family for a dedicated deployment.
  #[must_use]
  pub fn with_admin_plane(mut self, plane: AdminPlane) -> Self {
    self.admin_plane = plane;
    self
  }

  /// Register an engine for native provisioning on a trusted listener.
  #[must_use]
  pub fn with_db_engine(mut self, engine: impl DbEngine + 'static) -> Self {
    self.db_engine_li.push(Rc::new(engine));
    self
  }

  /// Binds a deployment org used when no routing hint is present.
  #[must_use]
  pub fn with_default_org(mut self, org: impl Into<LocalHipStr<'static>>) -> Self {
    self.default_org = Some(org.into());
    self
  }

  /// Deployment default org, when configured.
  #[inline]
  #[must_use]
  pub fn default_org(&self) -> Option<&str> {
    self.default_org.as_ref().map(LocalHipStr::as_str)
  }

  /// Routing name of one resident org identifier.
  #[must_use]
  pub(crate) fn org_name_of(&self, org_id: OrgId) -> Option<String> {
    let mut name = None;
    self.org_meta_map.borrow().for_each(|_, info| {
      if name.is_none() && info.meta.org_id == org_id {
        name = Some(info.meta.name.as_str().to_owned());
      }
    });
    name
  }

  /// Identifiers of every org resident on this core, sorted and deduplicated.
  #[must_use]
  pub fn org_id_li(&self) -> Vec<OrgId> {
    let mut id_li = Vec::new();
    self.org_map.borrow().for_each(|_, id| id_li.push(*id));
    id_li.sort_unstable_by_key(|id| id.get());
    id_li.dedup();
    id_li
  }

  /// Builds the routing request with the deployment default org filled in.
  fn effective_req<'a>(&'a self, req: &'a EngineLoginReq<'a>) -> EngineLoginReq<'a> {
    EngineLoginReq {
      default_org: req.default_org.or(self.default_org()),
      ..*req
    }
  }
}

/// Resident verifiers of one role credential.
fn resident_verifier_li(credential: &AuthCredential) -> Vec<AuthCredential> {
  match credential {
    AuthCredential::None => Vec::new(),
    credential => vec![credential.clone()],
  }
}

fn validate_clause_li(clause_li: &[Vec<u8>]) -> CoreResult<(), Error> {
  if clause_li
    .iter()
    .any(|clause| clause.iter().any(u8::is_ascii_control))
  {
    return Err(Error::Protocol("ACL clause contains a control byte"));
  }
  Ok(())
}

/// Effective identity of one runtime-only user, built from the authoritative
/// org snapshot and the user ACL document.
fn runtime_lookup(
  meta: &OrgMetaInfo,
  req: &EngineLoginReq<'_>,
  record: &AclUserRecord,
) -> AuthLookup {
  let db_id = req
    .database_name
    .parse::<u64>()
    .map_or(DatabaseId::new(0), DatabaseId::new);
  let role_id = record.role_id;
  AuthLookup {
    bound_db: false,
    identity: SessionIdentity {
      user_id: None,
      engine: EngineKind::Valkey,
      org_id: meta.meta.org_id,
      org_name: meta.meta.name.clone(),
      db_id,
      db_name: LocalHipStr::from(req.database_name.to_owned()),
      role_id,
      role_name: record.name.clone(),
      scope: RoleScope::DatabaseScoped,
      is_superuser: false,
      can_replicate: false,
      require_tls: meta.meta.require_tls,
      org_ceiling: meta.meta.timeout_ceiling,
      db_ceiling: TimeoutCeiling::default(),
      role_ceiling: TimeoutCeiling::default(),
    },
    valid_until_us: None,
    credential: if record.nopass {
      AuthCredential::None
    } else {
      record
        .verifier_li
        .first()
        .cloned()
        .unwrap_or(AuthCredential::None)
    },
    bypass_rls: false,
    org_cap: meta.meta.max_conn,
    engine_cap: meta.valkey_cap,
    db_cap: 0,
    role_conn_limit: -1,
    acl_li: Vec::new(),
    dedicated_db_id: None,
    grant_db_li: Vec::new(),
  }
}

/// Resolves the accepted verifiers of one runtime user against its resident role.
fn runtime_verifier_li(
  record: &AclUserRecord,
  auth: &AuthLookup,
  inherit: bool,
) -> CoreResult<(bool, Vec<AuthCredential>), Error> {
  if record.nopass {
    return Ok((true, Vec::new()));
  }
  if !record.verifier_li.is_empty() {
    return Ok((false, record.verifier_li.clone()));
  }
  if record.pass_reset || !inherit {
    return Err(Error::Auth);
  }
  Ok(match &auth.credential {
    AuthCredential::None => (true, Vec::new()),
    credential => (false, vec![credential.clone()]),
  })
}
