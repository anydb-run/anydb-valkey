//! Read-only ACL user and role query surface of one per-core auth plane.

use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId};
use anydb_org::{ConnLeaseStore, OrgLoader};
use hipstr::LocalHipStr;

use super::{
  AclRoleRecord, AclUserRecord, ResidentRoleInfo, RoleKey, ValkeyAuth, apply_user_clause_li,
  clause, resident_verifier_li, validate_clause_li,
};
use crate::{acl::AclPolicy, error::Error};

impl<L: OrgLoader, S: ConnLeaseStore> ValkeyAuth<L, S> {
  /// ACL users of one org: resident roles first, runtime overrides after.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when a persisted ACL row of a resident role is
  /// invalid instead of silently serving a permissive default policy.
  pub fn user_li(&self, org_name: &str) -> Result<Vec<AclUserRecord>, Error> {
    let mut user_li = Vec::new();
    let org_id = self.org_map.borrow().get(org_name);
    if let Some(org_id) = org_id {
      let role_key_li: Vec<(RoleKey, RoleId)> = self
        .role_id_map
        .borrow()
        .iter()
        .filter(|((org, _), _)| org.as_str() == org_name)
        .map(|(key, role_id)| (key.clone(), *role_id))
        .collect();
      for (key, role_id) in role_key_li {
        let (org, role_name) = key;
        let info = self
          .role_info_map
          .borrow()
          .get(&(org.clone(), role_name.clone()))
          .cloned()
          .unwrap_or(ResidentRoleInfo {
            credential: AuthCredential::None,
            can_login: true,
          });
        let credential = info.credential;
        user_li.push(AclUserRecord {
          org_name: org,
          name: role_name,
          enabled: info.can_login,
          nopass: matches!(credential, AuthCredential::None),
          pass_reset: false,
          verifier_li: resident_verifier_li(&credential),
          is_runtime_role: false,
          role_id,
          role_name_li: Vec::new(),
          policy: self.role_policy(org_id, role_id)?,
        });
      }
    }
    for record in self
      .user_map
      .borrow()
      .values()
      .filter(|record| record.org_name.as_str() == org_name)
    {
      match user_li.iter_mut().find(|entry| entry.name == record.name) {
        Some(entry) => *entry = record.clone(),
        None => user_li.push(record.clone()),
      }
    }
    user_li.sort_by(|left, right| left.name.as_str().cmp(right.name.as_str()));
    Ok(user_li)
  }

  /// Runtime or resident ACL user of one org.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when a persisted ACL row of the resident role
  /// is invalid, so the caller never reports a permissive default policy.
  pub fn get_user(&self, org_name: &str, name: &str) -> Result<Option<AclUserRecord>, Error> {
    if let Some(record) = self.user(org_name, name) {
      return Ok(Some(record));
    }
    let role_key = (
      LocalHipStr::from(org_name.to_owned()),
      LocalHipStr::from(name.to_owned()),
    );
    let role_id = self.role_id_map.borrow().get(&role_key).copied();
    let org_id = self.org_map.borrow().get(org_name);
    let (Some(role_id), Some(org_id)) = (role_id, org_id) else {
      return Ok(None);
    };
    let info = self
      .role_info_map
      .borrow()
      .get(&role_key)
      .cloned()
      .unwrap_or(ResidentRoleInfo {
        credential: AuthCredential::None,
        can_login: true,
      });
    let credential = info.credential;
    Ok(Some(AclUserRecord {
      org_name: role_key.0,
      name: role_key.1,
      enabled: info.can_login,
      nopass: matches!(credential, AuthCredential::None),
      pass_reset: false,
      verifier_li: resident_verifier_li(&credential),
      is_runtime_role: false,
      role_id,
      role_name_li: Vec::new(),
      policy: self.role_policy(org_id, role_id)?,
    }))
  }

  /// Runtime ACL user of one org.
  #[must_use]
  pub fn user(&self, org_name: &str, name: &str) -> Option<AclUserRecord> {
    self
      .user_map
      .borrow()
      .get(&(
        LocalHipStr::from(org_name.to_owned()),
        LocalHipStr::from(name.to_owned()),
      ))
      .cloned()
  }

  /// Runtime RBAC role of one org.
  #[must_use]
  pub(crate) fn role(&self, org_name: &str, name: &str) -> Option<AclRoleRecord> {
    self
      .role_map
      .borrow()
      .get(&(
        LocalHipStr::from(org_name.to_owned()),
        LocalHipStr::from(name.to_owned()),
      ))
      .cloned()
  }

  /// Sorted runtime RBAC roles of one org.
  #[must_use]
  pub(crate) fn role_li(&self, org_name: &str) -> Vec<AclRoleRecord> {
    let mut role_li: Vec<AclRoleRecord> = self
      .role_map
      .borrow()
      .values()
      .filter(|role| role.org_name.as_str() == org_name)
      .cloned()
      .collect();
    role_li.sort_by(|left, right| left.name.as_str().cmp(right.name.as_str()));
    role_li
  }

  /// Users of one org that currently hold `role_name`.
  #[must_use]
  pub(crate) fn user_name_li_with_role(&self, org_name: &str, role_name: &str) -> Vec<String> {
    self
      .user_map
      .borrow()
      .values()
      .filter(|record| {
        record.org_name.as_str() == org_name
          && record
            .role_name_li
            .iter()
            .any(|role| role.as_str() == role_name)
      })
      .map(|record| record.name.as_str().to_owned())
      .collect()
  }

  /// Effective policy of one runtime user: own selectors plus granted roles.
  #[must_use]
  pub(crate) fn effective_policy(&self, org_name: &str, record: &AclUserRecord) -> AclPolicy {
    let mut policy = record.policy.clone();
    let role_map = self.role_map.borrow();
    for role_name in &record.role_name_li {
      if let Some(role) = role_map.get(&(LocalHipStr::from(org_name.to_owned()), role_name.clone()))
      {
        policy.merge_role(&role.policy);
      }
    }
    policy
  }

  /// Validates and previews one `ACL SETUSER` invocation without mutating state.
  ///
  /// A runtime ACL CAS reads the persisted document inside its transaction and
  /// passes that record here, so two peers never merge clauses over stale local
  /// state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a malformed clause.
  pub(crate) fn preview_set_user_from(
    &self,
    org_name: &str,
    name: &str,
    clause_li: &[Vec<u8>],
    existing: Option<AclUserRecord>,
  ) -> Result<AclUserRecord, Error> {
    validate_clause_li(clause_li)?;
    let mut record = match existing {
      Some(record) => record,
      None => AclUserRecord {
        org_name: LocalHipStr::from(org_name.to_owned()),
        name: LocalHipStr::from(name.to_owned()),
        enabled: self.resident_can_login(org_name, name).unwrap_or(false),
        nopass: false,
        pass_reset: false,
        verifier_li: Vec::new(),
        // A name absent from the resident snapshot becomes a runtime role;
        // an override of a resident role never owns a role row.
        is_runtime_role: !self.is_resident_role(org_name, name),
        role_id: self.user_role_id(org_name, name),
        role_name_li: Vec::new(),
        // An existing resident role keeps its compiled policy, while a brand
        // new runtime user starts from the least-privilege policy.
        policy: if self.is_resident_role(org_name, name) {
          self.resident_policy(org_name, name)?
        } else {
          AclPolicy::restrictive()
        },
      },
    };
    apply_user_clause_li(self, org_name, &mut record, clause_li)?;
    Ok(record)
  }

  /// Applies one `ACL SETUSER` invocation.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a malformed clause.
  pub fn set_user(&self, org_name: &str, name: &str, clause_li: &[Vec<u8>]) -> Result<(), Error> {
    let existing = self.user(org_name, name);
    let record = self.preview_set_user_from(org_name, name, clause_li, existing)?;
    self.upsert_user(record);
    Ok(())
  }

  /// Validates and previews one `ACL SETROLE` invocation without mutating state.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for a malformed or user-only clause.
  pub(crate) fn preview_set_role_from(
    &self,
    org_name: &str,
    name: &str,
    clause_li: &[Vec<u8>],
    existing: Option<AclRoleRecord>,
  ) -> Result<AclRoleRecord, Error> {
    validate_clause_li(clause_li)?;
    let mut role = existing.unwrap_or(AclRoleRecord {
      org_name: LocalHipStr::from(org_name.to_owned()),
      name: LocalHipStr::from(name.to_owned()),
      policy: AclPolicy::restrictive(),
    });
    clause::apply_role_clause_li(&mut role, clause_li)?;
    Ok(role)
  }

  /// Resident policy of one role, or the least-privilege policy when it is unknown.
  fn resident_policy(&self, org_name: &str, name: &str) -> Result<AclPolicy, Error> {
    let role_key = (
      LocalHipStr::from(org_name.to_owned()),
      LocalHipStr::from(name.to_owned()),
    );
    let role_id = self.role_id_map.borrow().get(&role_key).copied();
    let org_id = self.org_map.borrow().get(org_name);
    let (Some(role_id), Some(org_id)) = (role_id, org_id) else {
      return Ok(AclPolicy::restrictive());
    };
    self.role_policy(org_id, role_id)
  }

  /// Compiles the resident ACL records of one engine-local role.
  fn role_policy(&self, org_id: OrgId, role_id: RoleId) -> Result<AclPolicy, Error> {
    let record_li = self.plane.acl_li(org_id, EngineKind::Valkey, role_id);
    AclPolicy::try_from_record_li(&record_li)
  }

  /// Resident login flag of one role, or `None` for a runtime-only name.
  fn resident_can_login(&self, org_name: &str, name: &str) -> Option<bool> {
    self
      .role_info_map
      .borrow()
      .get(&(
        LocalHipStr::from(org_name.to_owned()),
        LocalHipStr::from(name.to_owned()),
      ))
      .map(|info| info.can_login)
  }

  /// Stable role identifier of a runtime user.
  ///
  /// A resident role keeps its authoritative identifier. A runtime-only user
  /// receives a deterministic identifier derived from its org and name, so
  /// every peer bills and leases the same logical role.
  fn user_role_id(&self, org_name: &str, name: &str) -> RoleId {
    let key = (
      LocalHipStr::from(org_name.to_owned()),
      LocalHipStr::from(name.to_owned()),
    );
    if let Some(role_id) = self.role_id_map.borrow().get(&key) {
      return *role_id;
    }
    let mut raw = Vec::with_capacity(org_name.len() + name.len() + 1);
    raw.extend_from_slice(org_name.as_bytes());
    raw.push(0);
    raw.extend_from_slice(name.as_bytes());
    RoleId::new((ihash::hash64(&raw) & 0x7fff_ffff_ffff_ffff).max(1))
  }

  /// Removes one runtime ACL user.
  #[must_use]
  pub fn del_user(&self, org_name: &str, name: &str) -> bool {
    self
      .user_map
      .borrow_mut()
      .remove(&(
        LocalHipStr::from(org_name.to_owned()),
        LocalHipStr::from(name.to_owned()),
      ))
      .is_some()
  }

  /// Removes one runtime RBAC role.
  #[must_use]
  pub(crate) fn del_role(&self, org_name: &str, name: &str) -> bool {
    self
      .role_map
      .borrow_mut()
      .remove(&(
        LocalHipStr::from(org_name.to_owned()),
        LocalHipStr::from(name.to_owned()),
      ))
      .is_some()
  }
}
