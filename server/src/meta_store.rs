//! Stateless KV-backed metadata synchronization and CAS write operations for [`ValkeyServer`].

use core::result::Result as CoreResult;

use anydb_base::{Error as BaseError, OrgId, TimeoutBudget, cas_backoff_wait, now_ms};
use anydb_engine_spi::EngineLoginReq;
use anydb_kv::{GcPd, KvClient, KvError, TiKvTxn};
use anydb_valkey_lua::Error as LuaError;
use hio::{sync::AbortToken, r#trait::RemoteWake};

use crate::{
  auth::ValkeyAclUser,
  error::{Error, Result},
  meta_kv::{META_CAS_MAX_RETRY, SESSION_ACL_COOLDOWN_MS},
  server::ValkeyServer,
  session::AclSyncClock,
};

#[path = "meta_function.rs"]
mod function;
#[path = "meta_script.rs"]
mod script;

/// Lookup inputs for refreshing ACL state after a credential mismatch.
pub(crate) struct AuthRefreshCtx<'a> {
  pub(crate) req: &'a EngineLoginReq<'a>,
  pub(crate) peer_host: Option<&'a str>,
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
  pub(crate) org_id: OrgId,
  pub(crate) org_name: &'a str,
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Resolves one login using pure org routing before authenticating against KV-synced ACLs.
  pub(crate) async fn resolve_login_synced(
    &self,
    req: &EngineLoginReq<'_>,
    peer_host: Option<&str>,
    timeout: TimeoutBudget,
    abort: &AbortToken,
    sync: &mut AclSyncClock,
  ) -> CoreResult<ValkeyAclUser, Error> {
    let (org_id, org_name) = self.auth().resolve_org(req, timeout, abort).await?;
    let now = now_ms();
    let session_fresh = sync.stamp.is_some_and(|(tid, at_ms)| {
      tid == org_id && now.saturating_sub(at_ms) < SESSION_ACL_COOLDOWN_MS
    });
    // A dirty org or a feed reconnect means the cached table is known to be
    // stale, so the cooldown can never suppress the mandatory reload.
    let must_sync = {
      let acl = self.acl_sync.borrow();
      acl.dirty.contains(&org_id) || acl.resync_required(org_id)
    };
    if must_sync || !session_fresh {
      // A cold session reloads the org ACL documents once, so a login sees
      // every peer commit even before its CDC event reaches this core. A hot
      // session relies on the dirty flag instead of polling.
      if let Some(snapshot_tso) = self
        .sync_acl_if_dirty(org_id, org_name.as_str(), true)
        .await?
      {
        sync.watermark = Some((org_id, snapshot_tso));
      }
      sync.stamp = Some((org_id, now));
    }
    let res = self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await;
    // Compare the resolved login, since the wire name may include an org
    // suffix. A password rotation invalidates even a hot session's snapshot.
    if let Ok(user) = &res
      && !self.stale_login(
        org_id,
        user.auth.identity.role_name.as_str(),
        sync.watermark,
      )
    {
      return res;
    }
    // A failed resolve may mean a peer just committed an ACL document and this
    // core has not consumed its CDC event yet, so reload once before
    // reporting the authentication failure.
    if let Some(snapshot_tso) = self
      .sync_acl_if_dirty(org_id, org_name.as_str(), true)
      .await?
    {
      sync.watermark = Some((org_id, snapshot_tso));
    }
    sync.stamp = Some((org_id, now_ms()));
    // The retry is the authoritative outcome: a credential that only exists in
    // the refreshed snapshot must succeed, and a retry failure (for example a
    // storage fault) must reach the caller instead of the first stale error.
    self
      .auth()
      .resolve_with_host(req, peer_host, timeout, abort)
      .await
  }

  /// Refreshes ACL overrides once after a password verification miss.
  pub(crate) async fn refresh_acl_after_auth_miss(
    &self,
    ctx: AuthRefreshCtx<'_>,
    sync: &mut AclSyncClock,
  ) -> Result<Option<ValkeyAclUser>> {
    let AuthRefreshCtx {
      req,
      peer_host,
      budget,
      abort,
      org_id,
      org_name,
    } = ctx;
    if let Some(snapshot_tso) = self.sync_acl_if_dirty(org_id, org_name, true).await? {
      sync.watermark = Some((org_id, snapshot_tso));
    }
    sync.stamp = Some((org_id, now_ms()));
    match self
      .auth()
      .resolve_with_host(req, peer_host, budget, abort)
      .await
    {
      Ok(user) => Ok(Some(user)),
      Err(Error::Auth) => Ok(None),
      Err(err) => Err(err),
    }
  }
}

/// Acquires pessimistic locks and fetches the existing value of every key.
///
/// Returns `Ok(None)` when the attempt failed with a retryable lock error, in
/// which case the transaction is already rolled back and the caller must
/// back off and restart its CAS loop. A terminal failure is returned as is.
///
/// # Errors
///
/// Returns the lock failure or a backoff deadline that expired.
pub(crate) async fn lock_and_fetch_or_retry<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  key_li: &[Vec<u8>],
  attempt: u32,
  message: &'static str,
) -> Result<Option<Vec<Option<Vec<u8>>>>> {
  match txn.lock_and_fetch_li(key_li, false, false).await {
    Ok(value_li) => Ok(Some(value_li)),
    // A deadlock or write conflict is resolved by restarting from a fresh
    // snapshot; reporting it as a protocol failure would make the caller give
    // up on a conflict that is expected under concurrency.
    Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
      let _ = txn.rollback_in_place().await;
      cas_backoff_wait(attempt, TimeoutBudget::empty())
        .await
        .map_err(Error::Base)?;
      Ok(None)
    }
    Err(err) => {
      let _ = txn.rollback_in_place().await;
      Err(kv_error(message, err))
    }
  }
}

/// Commits one CAS transaction, retrying a retryable failure from a fresh attempt.
///
/// Returns `Ok(None)` when the commit failed retryably, in which case the
/// transaction is already rolled back and the caller must restart its loop.
///
/// # Errors
///
/// Returns the terminal commit failure or an expired backoff deadline.
pub(crate) async fn commit_cas_or_retry<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  attempt: u32,
  message: &'static str,
) -> Result<Option<u64>> {
  match txn.commit_in_place().await {
    Ok(outcome) => Ok(Some(outcome.commit_ts)),
    Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
      let _ = txn.rollback_in_place().await;
      cas_backoff_wait(attempt, TimeoutBudget::empty())
        .await
        .map_err(Error::Base)?;
      Ok(None)
    }
    Err(err) => {
      let _ = txn.rollback_in_place().await;
      Err(kv_error(message, err))
    }
  }
}

/// Whether one server-layer failure may be resolved by retrying a CAS loop.
pub(crate) fn cas_retryable(err: &Error) -> bool {
  matches!(err, Error::Base(BaseError::Conflict | BaseError::Deadlock))
}

pub(crate) fn kv_error(msg: &'static str, err: KvError) -> Error {
  match BaseError::from(err) {
    BaseError::Canceled => Error::Base(BaseError::Canceled),
    BaseError::Timeout(kind) => Error::Base(BaseError::Timeout(kind)),
    _ => Error::Protocol(msg),
  }
}

pub(super) fn server_err_to_lua(err: Error) -> LuaError {
  match err {
    // Cancellation and statement timeout must stay typed so the caller can
    // distinguish them from an ordinary Lua runtime failure.
    Error::Base(base) => LuaError::Base(base),
    Error::Protocol(msg) => LuaError::Runtime(msg),
    _ => LuaError::Runtime("valkey metadata sync failed"),
  }
}
