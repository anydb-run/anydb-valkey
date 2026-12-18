//! Runtime RBAC role ACL operations with org-guard CAS transactions.

use core::{slice::from_ref, str::from_utf8};

use anydb_base::{EngineKind, OrgId, TimeoutBudget, Tso};
use anydb_kv::{GcPd, KvClient, MutationEntry, TiKvTxn};
use anydb_org::{AclDocKind, acl_doc_key};
use anydb_valkey_proto::CmdArg;
use hio::r#trait::RemoteWake;
use ihash::{HashSet, HashSetExt};

use super::doc::{
  acl_doc_from_role, acl_guard_key, acl_txn_cfg, decode_existing_role, finish_acl_txn,
};
use crate::{
  auth::AclRoleRecord,
  error::{Error, Result},
  meta_kv::META_CAS_MAX_RETRY,
  meta_store::{commit_cas_or_retry, kv_error, lock_and_fetch_or_retry},
  server::ValkeyServer,
};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Applies one runtime RBAC role with a transaction-scoped CAS.
  async fn cas_set_acl_role(
    &self,
    org_id: OrgId,
    org_name: &str,
    role_name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<(AclRoleRecord, Tso)> {
    let key = acl_doc_key(
      org_id,
      EngineKind::Valkey,
      AclDocKind::Role.as_u8(),
      role_name,
    );
    let guard = acl_guard_key(org_id);
    let client = self.control_client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL role txn begin failed", err))?;
      txn.ensure_primary(&guard);
      let Some(_) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&guard),
        attempt,
        "valkey ACL role lock failed",
      )
      .await?
      else {
        continue;
      };
      let Some(value_li) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&key),
        attempt,
        "valkey ACL role lock failed",
      )
      .await?
      else {
        continue;
      };
      let existing = decode_existing_role(
        org_name,
        role_name,
        value_li.first().and_then(|value| value.as_deref()),
      );
      let existing = finish_acl_txn(&mut txn, existing).await?;
      let updated = self
        .auth()
        .preview_set_role_from(org_name, role_name, clause_li, existing);
      let updated = finish_acl_txn(&mut txn, updated).await?;
      let doc = acl_doc_from_role(org_id, &updated);
      let doc = finish_acl_txn(&mut txn, doc).await?;
      let recorded = txn
        .record_mutation_li(vec![MutationEntry::put(&key, &doc)], &key)
        .map_err(|err| kv_error("valkey ACL role document record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      let Some(commit_ts) =
        commit_cas_or_retry(&mut txn, attempt, "valkey ACL role document commit failed").await?
      else {
        continue;
      };
      return Ok((updated, Tso::new(commit_ts)));
    }
    Err(Error::Protocol(
      "valkey ACL role document commit retry exhausted",
    ))
  }

  /// Applies `ACL SETROLE` by CAS-updating the org role document.
  ///
  /// # Errors
  ///
  /// Returns clause validation, codec, or KV commit errors without diverging local memory.
  pub(crate) async fn apply_acl_set_role(
    &self,
    org_id: OrgId,
    org_name: &str,
    role_name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<Tso> {
    let _snapshot_tso = self.sync_acl_if_dirty(org_id, org_name, true).await?;
    let (updated, commit_tso) = self
      .cas_set_acl_role(org_id, org_name, role_name, clause_li)
      .await?;
    self.auth().upsert_role(updated);
    self.advance_acl_change_tso(org_id, commit_tso.get());
    // Every member inherits the edited selectors, so its parked sessions reject
    // the stale policy on resume.
    for user in self.auth().user_name_li_with_role(org_name, role_name) {
      self
        .acl_sync
        .borrow_mut()
        .advance_user(org_id, &user, commit_tso.get());
    }
    Ok(commit_tso)
  }

  /// Deletes a batch of runtime RBAC roles from `<prefix>_sys`.
  ///
  /// The org guard, every target role row and the member scan are serialized
  /// inside one pessimistic transaction. A concurrent `ACL SETUSER ... role=r1`
  /// therefore either commits before the scan (and blocks the delete) or waits
  /// for this commit and then fails its own role existence assertion, so no
  /// user can ever reference a deleted role.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] when a role is still assigned, or a storage
  /// error without mutating in-memory roles on a failed delete.
  pub(crate) async fn apply_acl_del_role_li(
    &self,
    org_id: OrgId,
    org_name: &str,
    raw_name_li: &[CmdArg<'_>],
  ) -> Result<(u64, Tso)> {
    let mut name_li = Vec::with_capacity(raw_name_li.len());
    let mut seen = HashSet::with_capacity(raw_name_li.len());
    for raw in raw_name_li {
      if let Ok(name) = from_utf8(raw.as_bytes())
        && seen.insert(name)
      {
        name_li.push(name);
      }
    }
    if name_li.is_empty() {
      return Ok((0, Tso::ZERO));
    }
    let _snapshot_tso = self.sync_acl_if_dirty(org_id, org_name, true).await?;
    let guard = acl_guard_key(org_id);
    let client = self.control_client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL role delete txn begin failed", err))?;
      txn.ensure_primary(&guard);
      let Some(_) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&guard),
        attempt,
        "valkey ACL role delete lock failed",
      )
      .await?
      else {
        continue;
      };
      // The guard serializes this delete with every `ACL SETUSER` of the
      // org. Acquiring it waited for any in-flight writer to commit, so a
      // fresh scan now observes every member that was just added.
      let synced = self.sync_acl_if_dirty(org_id, org_name, true).await;
      finish_acl_txn(&mut txn, synced).await?;
      for name in &name_li {
        if !self
          .auth()
          .user_name_li_with_role(org_name, name)
          .is_empty()
        {
          let _ = txn.rollback_in_place().await;
          return Err(Error::Protocol("ACL role is assigned to one or more users"));
        }
      }
      let key_li: Vec<Vec<u8>> = name_li
        .iter()
        .map(|name| acl_doc_key(org_id, EngineKind::Valkey, AclDocKind::Role.as_u8(), name))
        .collect();
      let Some(value_li) = lock_and_fetch_or_retry(
        &mut txn,
        &key_li,
        attempt,
        "valkey ACL role delete lock failed",
      )
      .await?
      else {
        continue;
      };
      let existing_li: Vec<&str> = name_li
        .iter()
        .zip(value_li.iter())
        .filter(|(_, value)| value.is_some())
        .map(|(name, _)| *name)
        .collect();
      if existing_li.is_empty() {
        let _ = txn.rollback_in_place().await;
        return Ok((0, Tso::ZERO));
      }
      let mutation_li: Vec<MutationEntry> = key_li
        .iter()
        .zip(value_li.iter())
        .filter(|(_, value)| value.is_some())
        .map(|(key, _)| MutationEntry::delete(key))
        .collect();
      let recorded = txn
        .record_mutation_li(mutation_li, &key_li[0])
        .map_err(|err| kv_error("valkey ACL role delete record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      let Some(commit_ts) =
        commit_cas_or_retry(&mut txn, attempt, "valkey ACL role delete commit failed").await?
      else {
        continue;
      };
      let commit_tso = Tso::new(commit_ts);
      let removed = u64::try_from(existing_li.len())
        .map_err(|_| Error::Protocol("valkey ACL role delete count overflow"))?;
      for name in existing_li {
        // Read members before the row disappears; a racing grant may still use it.
        for user in self.auth().user_name_li_with_role(org_name, name) {
          self
            .acl_sync
            .borrow_mut()
            .advance_user(org_id, &user, commit_tso.get());
        }
        let _removed = self.auth().del_role(org_name, name);
      }
      self.advance_acl_change_tso(org_id, commit_tso.get());
      return Ok((removed, commit_tso));
    }
    Err(Error::Protocol("valkey ACL role delete retry exhausted"))
  }
}
