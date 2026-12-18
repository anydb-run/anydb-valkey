//! Runtime ACL CAS persistence and login resolution over `<prefix>_sys`.

use core::{slice::from_ref, str::from_utf8};

use anydb_base::{EngineKind, OrgId, TimeoutBudget, Tso, cas_backoff_wait, strinc};
use anydb_kv::{GcPd, KvClient, MutationEntry, TiKvTxn, TxnCfg};
use anydb_org::{AclDoc, AclDocKind, OrgRole, acl_doc_key, acl_doc_prefix};
use anydb_valkey_proto::CmdArg;
use hio::r#trait::RemoteWake;
use ihash::{HashSet, HashSetExt};

use crate::{
  auth::AclUserRecord,
  error::{Error, Result},
  meta_codec::{decode_acl_role, decode_acl_user},
  meta_kv::META_CAS_MAX_RETRY,
  meta_store::{cas_retryable, commit_cas_or_retry, kv_error, lock_and_fetch_or_retry},
  server::ValkeyServer,
};

#[path = "meta_acl_doc.rs"]
mod doc;
#[path = "meta_acl_role.rs"]
mod role;

use self::doc::{
  acl_doc_from_record, acl_guard_key, acl_txn_cfg, decode_existing_user, finish_acl_txn,
};

/// Result of one `ACL DELUSER` batch.
pub(crate) enum AclDelUserOutcome {
  /// Deleted `removed` documents at `commit_tso`; both are zero when none existed.
  Removed { removed: u64, commit_tso: Tso },
  /// One requested name is a resident role whose authoritative row must stay.
  ResidentRole(Box<str>),
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Check the credential watermark again after asynchronous login or resume.
  pub(crate) fn stale_login(
    &self,
    org: OrgId,
    user: &str,
    watermark: Option<(OrgId, Tso)>,
  ) -> bool {
    self
      .acl_sync
      .borrow()
      .login_change_tso(org, user)
      .is_some_and(|ts| watermark.is_none_or(|(owner, seen)| owner != org || seen.get() < ts))
  }

  /// Reloads `org_name`'s runtime ACL documents when CDC marked them dirty.
  ///
  /// The dirty flag is set by [`ValkeyCdcHandle`](crate::pubsub_hub::ValkeyCdcHandle)
  /// when a peer commits a `SYS_ORG_ACL_DOC` row, so a steady-state command
  /// performs no metadata round trip. `force` bypasses the flag for a local
  /// write or a credential miss.
  ///
  /// The returned snapshot TSO is the scan's read timestamp when the scan ran,
  /// so a caller can record which ACL commits its refreshed policy already
  /// covers. A no-op returns `None`.
  ///
  /// # Errors
  ///
  /// Returns storage or wire decoding failures without replacing the in-memory table.
  pub(crate) async fn sync_acl_if_dirty(
    &self,
    org_id: OrgId,
    org_name: &str,
    force: bool,
  ) -> Result<Option<Tso>> {
    // A feed reconnect bumps the global generation, so an org that loaded
    // its table below the current generation must reload even when it never
    // ran a script and was never explicitly marked dirty.
    let observed = self.auth().plane().observe_org(org_id);
    let (resync_gen, resync) = {
      let sync = self.acl_sync.borrow();
      let resync = sync.resync_required(org_id);
      if !force && !resync && !sync.dirty.contains(&org_id) {
        return Ok(None);
      }
      (sync.resync_gen, resync)
    };
    // The control-plane client is the same one the CAS writes through, so a
    // read never observes a different keyspace than the commit it follows.
    let client = self.control_client();
    let begin = acl_doc_prefix(org_id, EngineKind::Valkey);
    let end = strinc(&begin).ok_or(Error::Protocol("valkey ACL prefix overflow"))?;
    let txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .map_err(|err| kv_error("valkey ACL scan begin failed", err))?;
    let snapshot_tso = txn.start_ts();
    let mut cursor = begin;
    let mut record_li = Vec::new();
    let mut role_li = Vec::new();
    while cursor < end {
      let page = txn
        .scan(&cursor, &end, 1_024)
        .await
        .map_err(|err| kv_error("valkey ACL scan failed", err))?;
      let page_len = page.len();
      if page_len == 0 {
        break;
      }
      if let Some((last, _)) = page.last() {
        let mut next = Vec::with_capacity(last.len().saturating_add(1));
        next.extend_from_slice(last);
        next.push(0);
        cursor = next;
      }
      for (_, raw) in page {
        let doc =
          AclDoc::decode(&raw).map_err(|_| Error::Protocol("corrupt valkey ACL document"))?;
        match doc.kind {
          AclDocKind::User => record_li.push(decode_acl_user(
            org_id,
            org_name,
            doc.name.as_str(),
            &doc.rule_raw,
          )?),
          AclDocKind::Role => {
            role_li.push(decode_acl_role(org_name, doc.name.as_str(), &doc.rule_raw)?)
          }
          _ => continue,
        }
      }
      if page_len < 1_024 {
        break;
      }
    }
    drop(txn);
    let stale = || {
      let sync = self.acl_sync.borrow();
      sync.resync_gen != resync_gen
        || sync
          .change_tso
          .get(&org_id)
          .is_some_and(|ts| *ts > snapshot_tso)
        || observed != self.auth().plane().observe_org(org_id)
    };
    if stale() {
      return Err(Error::Auth);
    }
    self.auth().replace_org_role_li(org_name, role_li);
    self.auth().replace_org_user_li(org_name, record_li)?;
    self
      .auth()
      .refresh_org_if_present(org_id, TimeoutBudget::empty())
      .await?;
    if stale() {
      return Err(Error::Auth);
    }
    let mut sync = self.acl_sync.borrow_mut();
    sync.dirty.remove(&org_id);
    sync.synced_gen.insert(org_id, resync_gen);
    if resync {
      // Every parked session scanned before this snapshot may have missed a
      // row the down feed never delivered, so the baseline advances
      // monotonically and forces those sessions through a full login.
      let slot = sync.resync_tso.entry(org_id).or_insert(0);
      *slot = (*slot).max(snapshot_tso);
    }
    Ok(Some(Tso::new(snapshot_tso)))
  }

  /// Applies one runtime ACL user with a transaction-scoped read-check-write CAS.
  ///
  /// The document is read inside the transaction that writes it, so two peers
  /// merging different clauses into the same user cannot overwrite each other:
  /// the loser conflicts at prewrite and retries from a fresh snapshot.
  async fn cas_set_acl_user(
    &self,
    org_id: OrgId,
    org_name: &str,
    user_name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<(AclUserRecord, Tso, Option<OrgRole>)> {
    let key = acl_doc_key(
      org_id,
      EngineKind::Valkey,
      AclDocKind::User.as_u8(),
      user_name,
    );
    let guard = acl_guard_key(org_id);
    let client = self.control_client();
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL txn begin failed", err))?;
      txn.ensure_primary(&guard);
      // Every ACL writer takes the org guard, then the user document and
      // only then any role document. The fixed `guard -> doc -> role` order
      // removes the cross-region cycle a batched lock could form.
      let Some(_) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&guard),
        attempt,
        "valkey ACL guard lock failed",
      )
      .await?
      else {
        continue;
      };
      let Some(value_li) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&key),
        attempt,
        "valkey ACL document lock failed",
      )
      .await?
      else {
        continue;
      };
      let existing = decode_existing_user(
        org_id,
        org_name,
        user_name,
        value_li.first().and_then(|value| value.as_deref()),
      );
      let existing = finish_acl_txn(&mut txn, existing).await?;
      let updated = self
        .auth()
        .preview_set_user_from(org_name, user_name, clause_li, existing);
      let updated = finish_acl_txn(&mut txn, updated).await?;
      // Every role reference is locked and rechecked under the org guard, so
      // a concurrent `ACL DELROLE` can never leave a dangling assignment.
      if !updated.role_name_li.is_empty() {
        let role_key_li: Vec<Vec<u8>> = updated
          .role_name_li
          .iter()
          .map(|name| {
            acl_doc_key(
              org_id,
              EngineKind::Valkey,
              AclDocKind::Role.as_u8(),
              name.as_str(),
            )
          })
          .collect();
        let Some(role_value_li) = lock_and_fetch_or_retry(
          &mut txn,
          &role_key_li,
          attempt,
          "valkey ACL role lock failed",
        )
        .await?
        else {
          continue;
        };
        if role_value_li.iter().any(Option::is_none) {
          let _ = txn.rollback_in_place().await;
          return Err(Error::Protocol("unknown ACL role"));
        }
      }
      // The authoritative `SYS_ORG_ROLE` row is written while the guard is
      // still held, so a concurrent `SETUSER`/`DELUSER` can never leave the ACL
      // document and the role row describing different users.
      let role = match self.auth().persist_runtime_role(&updated, org_id).await {
        Ok(role) => role,
        Err(err) => {
          let _ = txn.rollback_in_place().await;
          if cas_retryable(&err) && attempt + 1 < META_CAS_MAX_RETRY {
            cas_backoff_wait(attempt, TimeoutBudget::empty())
              .await
              .map_err(Error::Base)?;
            continue;
          }
          return Err(err);
        }
      };
      let doc = acl_doc_from_record(org_id, &updated);
      let doc = finish_acl_txn(&mut txn, doc).await?;
      let recorded = txn
        .record_mutation_li(vec![MutationEntry::put(&key, &doc)], &key)
        .map_err(|err| kv_error("valkey ACL document record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      let Some(commit_ts) =
        commit_cas_or_retry(&mut txn, attempt, "valkey ACL document commit failed").await?
      else {
        continue;
      };
      return Ok((updated, Tso::new(commit_ts), role));
    }
    Err(Error::Protocol(
      "valkey ACL document commit retry exhausted",
    ))
  }

  /// Applies `ACL SETUSER` by CAS-updating the org ACL document.
  ///
  /// # Errors
  ///
  /// Returns clause validation, codec, or KV commit errors without diverging local memory.
  pub(crate) async fn apply_acl_set_user(
    &self,
    org_id: OrgId,
    org_name: &str,
    user_name: &str,
    clause_li: &[Vec<u8>],
  ) -> Result<Tso> {
    let _snapshot_tso = self.sync_acl_if_dirty(org_id, org_name, true).await?;
    let (updated, commit_tso, role) = self
      .cas_set_acl_user(org_id, org_name, user_name, clause_li)
      .await?;
    if let Some(role) = role {
      self.auth().install_runtime_role(role)?;
    }
    self.auth().upsert_user(updated);
    self.advance_acl_change_tso(org_id, commit_tso.get());
    self
      .acl_sync
      .borrow_mut()
      .advance_user(org_id, user_name, commit_tso.get());
    Ok(commit_tso)
  }

  /// Deletes a batch of runtime ACL users from `<prefix>_sys`.
  ///
  /// The org guard and the target rows are locked before they are read, so
  /// the batch commits once and serializes with every other ACL writer.
  ///
  /// # Errors
  ///
  /// Returns storage errors without mutating in-memory users on a failed delete.
  pub(crate) async fn apply_acl_del_user_li(
    &self,
    org_id: OrgId,
    org_name: &str,
    raw_name_li: &[CmdArg<'_>],
  ) -> Result<AclDelUserOutcome> {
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
      return Ok(AclDelUserOutcome::Removed {
        removed: 0,
        commit_tso: Tso::ZERO,
      });
    }
    let key_li: Vec<Vec<u8>> = name_li
      .iter()
      .map(|name| acl_doc_key(org_id, EngineKind::Valkey, AclDocKind::User.as_u8(), name))
      .collect();
    let guard = acl_guard_key(org_id);
    let client = self.control_client();
    'attempt: for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), acl_txn_cfg(), TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey ACL delete txn begin failed", err))?;
      txn.ensure_primary(&guard);
      let Some(_) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&guard),
        attempt,
        "valkey ACL delete lock failed",
      )
      .await?
      else {
        continue;
      };
      // The guard waits for in-flight ACL writers, so this scan sees every commit.
      let synced = self.sync_acl_if_dirty(org_id, org_name, true).await;
      let snapshot_tso = finish_acl_txn(&mut txn, synced).await?;
      // A resident role needs its authoritative row; deleting only its override fakes success.
      for name in &name_li {
        if self.auth().is_resident_role(org_name, name) {
          let _ = txn.rollback_in_place().await;
          return Ok(AclDelUserOutcome::ResidentRole(Box::from(*name)));
        }
      }
      let Some(value_li) =
        lock_and_fetch_or_retry(&mut txn, &key_li, attempt, "valkey ACL delete lock failed")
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
        // The scan observed the absence, so parked sessions of the requested
        // names must not resume even though this node deleted no row.
        let tso = snapshot_tso.map_or(0, Tso::get);
        for name in &name_li {
          self.acl_sync.borrow_mut().advance_user(org_id, name, tso);
        }
        let _ = txn.rollback_in_place().await;
        return Ok(AclDelUserOutcome::Removed {
          removed: 0,
          commit_tso: Tso::ZERO,
        });
      }
      // The locked rows are decoded here, so the role rows dropped below are
      // exactly the ones the same transaction is about to delete.
      let mut deleted_record_li = Vec::with_capacity(existing_li.len());
      for (name, value) in name_li.iter().zip(value_li.iter()) {
        let Some(raw) = value else {
          continue;
        };
        let record = AclDoc::decode(raw)
          .map_err(|_| Error::Protocol("corrupt valkey ACL document"))
          .and_then(|doc| decode_acl_user(org_id, org_name, name, &doc.rule_raw));
        match record {
          Ok(record) => deleted_record_li.push(record),
          Err(err) => {
            let _ = txn.rollback_in_place().await;
            return Err(err);
          }
        }
      }
      // Dropping the authoritative role rows inside the guard critical section
      // keeps the ACL document and the role table in step even when a peer
      // concurrently runs `SETUSER`/`DELUSER` on the same org.
      for record in &deleted_record_li {
        if !record.is_runtime_role {
          continue;
        }
        if let Err(err) = self
          .auth()
          .persist_drop_runtime_role(org_id, record.role_id)
          .await
        {
          let _ = txn.rollback_in_place().await;
          if cas_retryable(&err) && attempt + 1 < META_CAS_MAX_RETRY {
            cas_backoff_wait(attempt, TimeoutBudget::empty())
              .await
              .map_err(Error::Base)?;
            continue 'attempt;
          }
          return Err(err);
        }
      }
      let mutation_li: Vec<MutationEntry> = key_li
        .iter()
        .zip(value_li.iter())
        .filter(|(_, value)| value.is_some())
        .map(|(key, _)| MutationEntry::delete(key))
        .collect();
      let recorded = txn
        .record_mutation_li(mutation_li, &key_li[0])
        .map_err(|err| kv_error("valkey ACL delete record failed", err));
      finish_acl_txn(&mut txn, recorded).await?;
      let Some(commit_ts) =
        commit_cas_or_retry(&mut txn, attempt, "valkey ACL delete commit failed").await?
      else {
        continue;
      };
      let commit_tso = Tso::new(commit_ts);
      let removed = u64::try_from(existing_li.len())
        .map_err(|_| Error::Protocol("valkey ACL delete count overflow"))?;
      for record in &deleted_record_li {
        if record.is_runtime_role {
          self
            .auth()
            .install_drop_runtime_role(org_id, record.role_id)?;
        }
      }
      for name in &existing_li {
        let _removed = self.auth().del_user(org_name, name);
      }
      // Revoke every requested name, including one a peer already removed.
      for name in &name_li {
        self
          .acl_sync
          .borrow_mut()
          .advance_user(org_id, name, commit_tso.get());
      }
      self.advance_acl_change_tso(org_id, commit_tso.get());
      return Ok(AclDelUserOutcome::Removed {
        removed,
        commit_tso,
      });
    }
    Err(Error::Protocol("valkey ACL delete retry exhausted"))
  }
}
