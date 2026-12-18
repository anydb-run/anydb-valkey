//! Script flush epoch tracking and script body persistence.

use core::slice::from_ref;
use std::{rc::Rc, time::Instant};

use anydb_base::{OrgId, TimeoutBudget, cas_backoff_wait};
use anydb_kv::{GcPd, GetReq, KvClient, MutationEntry, ReadMode, TiKvTxn, TxnCfg, TxnMode};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_store::SHA1_LEN;
use hio::r#trait::RemoteWake;

use super::{kv_error, lock_and_fetch_or_retry};
use crate::{
  error::{Error, Result},
  meta_codec::{decode_epoch, script_entry_key, script_epoch_key, script_range},
  meta_kv::META_CAS_MAX_RETRY,
  server::ValkeyServer,
};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Clears the local script cache when the peer flush epoch moved.
  ///
  /// A local `BoundedLru` hit is only trusted while the persisted epoch equals
  /// the one observed at cache population, so a `SCRIPT FLUSH` executed on any
  /// peer invalidates every other compute node even before its CDC event lands.
  ///
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of trusting a stale epoch.
  pub(crate) async fn sync_script_epoch(&self, org_id: OrgId) -> Result<()> {
    let remote_epoch = self.script_epoch(org_id).await?;
    let local_epoch = self
      .script_epoch
      .borrow()
      .get(&org_id)
      .copied()
      .unwrap_or(0);
    // Only a strictly newer flush epoch may discard the local script cache; an
    // older or equal snapshot leaves a newer local load intact.
    if remote_epoch <= local_epoch {
      return Ok(());
    }
    let mut map = self.lua.borrow_mut();
    let state = map.entry(org_id).or_default();
    state.script_store = Rc::new(ScriptStore::new());
    drop(map);
    self.script_epoch.borrow_mut().insert(org_id, remote_epoch);
    Ok(())
  }

  /// Records the epoch returned by one successful local `SCRIPT FLUSH`.
  ///
  /// The epoch only moves forward, so a delayed local observation can never
  /// roll the cache back below a flush that another peer already committed.
  pub(crate) fn record_script_epoch(&self, org_id: OrgId, epoch: u64) {
    let mut map = self.script_epoch.borrow_mut();
    let slot = map.entry(org_id).or_insert(0);
    *slot = (*slot).max(epoch);
  }

  /// Reads the persisted `SCRIPT FLUSH` epoch of one org.
  ///
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of assuming a zero epoch.
  pub(crate) async fn script_epoch(&self, org_id: OrgId) -> Result<u64> {
    let client = self.backend.client();
    let ts = client
      .tso()
      .await
      .map_err(|err| kv_error("valkey script tso failed", err))?;
    self.script_epoch_at(org_id, ts).await
  }

  /// Reads the persisted epoch at one already observed snapshot.
  async fn script_epoch_at(&self, org_id: OrgId, ts: u64) -> Result<u64> {
    let key = script_epoch_key(org_id);
    let mut raw_li = self
      .backend
      .client()
      .get(GetReq {
        key_li: vec![key],
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .map_err(|err| kv_error("valkey script epoch read failed", err))?;
    decode_epoch(raw_li.pop().flatten().as_deref())
  }

  /// Loads one script body from `SYS_VALKEY_SCRIPT` under the live flush epoch.
  ///
  /// The epoch and the body are read at the same snapshot, so a concurrent
  /// flush can never pair a fresh epoch with a row it already removed.
  ///
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of reporting `NOSCRIPT`.
  pub(crate) async fn load_script_source(
    &self,
    org_id: OrgId,
    sha1: &[u8; SHA1_LEN],
  ) -> Result<(u64, Option<Vec<u8>>)> {
    let (epoch, mut source_li) = self.load_script_source_many(org_id, &[*sha1]).await?;
    Ok((epoch, source_li.pop().flatten()))
  }

  /// Loads many script bodies under one snapshot and returns its flush epoch.
  ///
  /// All keys are read in a single `GetReq` after one epoch read at the same
  /// TSO, so `SCRIPT EXISTS` performs two round trips instead of one per digest
  /// and can validate local hits against the exact epoch it read.
  ///
  /// # Errors
  ///
  /// Returns storage or decoding failures instead of reporting `NOSCRIPT`.
  pub(crate) async fn load_script_source_many(
    &self,
    org_id: OrgId,
    sha_li: &[[u8; SHA1_LEN]],
  ) -> Result<(u64, Vec<Option<Vec<u8>>>)> {
    if sha_li.is_empty() {
      return Ok((0, Vec::new()));
    }
    let client = self.backend.client();
    let ts = client
      .tso()
      .await
      .map_err(|err| kv_error("valkey script tso failed", err))?;
    let epoch = self.script_epoch_at(org_id, ts).await?;
    let key_li = sha_li
      .iter()
      .map(|sha1| script_entry_key(org_id, sha1, epoch))
      .collect();
    let source_li = client
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await
      .map_err(|err| kv_error("valkey script read failed", err))?;
    Ok((epoch, source_li))
  }

  /// Persists one script body under the live flush epoch and returns that epoch.
  ///
  /// The epoch read and the row write share one transaction, so a concurrent
  /// `SCRIPT FLUSH` either wins the read-set conflict or advances the epoch
  /// before the write; a row is never persisted under an obsolete epoch.
  ///
  /// # Errors
  ///
  /// Returns storage failures without touching the local cache.
  pub(crate) async fn persist_script_live(
    &self,
    org_id: OrgId,
    sha1: &[u8; SHA1_LEN],
    src: &[u8],
  ) -> Result<u64> {
    let epoch_key = script_epoch_key(org_id);
    let client = self.backend.client();
    let cfg = TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::optimistic()
    };
    for attempt in 0..META_CAS_MAX_RETRY {
      let mut txn = TiKvTxn::begin(client.clone(), cfg, TimeoutBudget::empty())
        .await
        .map_err(|err| kv_error("valkey script txn begin failed", err))?;
      // The epoch row must be locked through the asynchronous pessimistic lock
      // path. A buffered `lock_key` is applied at prewrite time with
      // `for_update_ts > 0`, and a real TiKV 9 cluster then skips the version
      // check, so a concurrent `SCRIPT FLUSH` could be overwritten silently.
      // Taking the primary and fetching the row under the pessimistic lock keeps
      // the read and the write of every script load mutually exclusive with the
      // flush on a production cluster.
      txn.ensure_primary(&epoch_key);
      let Some(mut value_li) = lock_and_fetch_or_retry(
        &mut txn,
        from_ref(&epoch_key),
        attempt,
        "valkey script epoch lock failed",
      )
      .await?
      else {
        continue;
      };
      let cur_raw = value_li.pop().flatten();
      let epoch = match decode_epoch(cur_raw.as_deref()) {
        Ok(epoch) => epoch,
        Err(err) => {
          let _ = txn.rollback_in_place().await;
          return Err(err);
        }
      };
      let key = script_entry_key(org_id, sha1, epoch);
      if let Err(err) = txn.record_mutation_li(vec![MutationEntry::put(&key, src)], &key) {
        let _ = txn.rollback_in_place().await;
        return Err(kv_error("valkey script record failed", err));
      }
      match txn.commit_in_place().await {
        Ok(_) => return Ok(epoch),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          let _ = txn.rollback_in_place().await;
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        Err(err) => {
          let _ = txn.rollback_in_place().await;
          return Err(kv_error("valkey script commit failed", err));
        }
      }
    }
    Err(Error::Protocol("valkey script commit retry exhausted"))
  }

  /// Advances the org script flush epoch and drops every cached row.
  ///
  /// # Errors
  ///
  /// Returns storage failures and leaves the local cache untouched on failure.
  pub(crate) async fn flush_script(&self, org_id: OrgId) -> Result<u64> {
    let (begin, end) = script_range(org_id);
    self
      .backend
      .cas_clear_entry_li(&script_epoch_key(org_id), &begin, &end)
      .await
  }
}
