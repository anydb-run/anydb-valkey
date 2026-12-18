//! Authoritative org snapshot installation and refresh.

use anydb_base::EngineKind;
use anydb_org::{AclRecord, ConnLeaseStore, OrgLoader, OrgSnapshot};

use super::{OrgMetaInfo, ResidentRoleInfo, ValkeyAuth};
use crate::{acl::AclPolicy, error::Error};

impl<L: OrgLoader, S: ConnLeaseStore> ValkeyAuth<L, S> {
  /// Installs one `<prefix>_sys` snapshot and indexes its Valkey ACL rows.
  ///
  /// A replacement snapshot first drops every indexed binding and runtime user
  /// of the same org, so a revoked pattern can never survive a reload.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] if any persisted ACL clause is invalid, and
  /// leaves the indexed state untouched in that case.
  pub fn install_snapshot(&self, snapshot: OrgSnapshot) -> Result<(), Error> {
    let org_name = snapshot.meta.name.clone();
    let org_id = snapshot.meta.org_id;
    let mut role_li = Vec::with_capacity(snapshot.role_li.len());
    let mut credential_li = Vec::with_capacity(snapshot.role_li.len());
    for role in &snapshot.role_li {
      if role.engine != EngineKind::Valkey {
        continue;
      }
      let acl_li: Vec<AclRecord> = snapshot
        .acl_li
        .iter()
        .filter(|acl| acl.engine == EngineKind::Valkey && acl.role_id == role.role_id)
        .cloned()
        .collect();
      // Validate every persisted clause before the snapshot becomes visible.
      let _ = AclPolicy::try_from_record_li(&acl_li)?;
      role_li.push((role.name.clone(), role.role_id));
      credential_li.push((
        role.name.clone(),
        ResidentRoleInfo {
          credential: role.credential.clone(),
          can_login: role.can_login,
        },
      ));
    }
    {
      let mut slot = self.role_id_map.borrow_mut();
      slot.retain(|(org, _), _| org != &org_name);
      for (role_name, role_id) in role_li {
        slot.insert((org_name.clone(), role_name), role_id);
      }
    }
    {
      let mut slot = self.role_info_map.borrow_mut();
      slot.retain(|(org, _), _| org != &org_name);
      for (role_name, info) in credential_li {
        slot.insert((org_name.clone(), role_name), info);
      }
    }
    let _ = self.org_map.borrow_mut().insert(org_name.clone(), org_id);
    let _ = self
      .org_meta_map
      .borrow_mut()
      .insert(org_name.clone(), OrgMetaInfo::from_snapshot(&snapshot));
    let _ = self
      .org_snapshot_map
      .borrow_mut()
      .insert(org_id, snapshot.clone());
    // A reloaded snapshot may carry different ACL clauses for the same role,
    // so the shared policy of that org is dropped and rebuilt on demand.
    let _ = self
      .policy_map
      .borrow_mut()
      .remove_where(|(org, _), _| *org == org_id);
    self.plane.install_snapshot(snapshot);
    Ok(())
  }
}
