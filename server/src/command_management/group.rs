use anydb_admin_proto::{GroupOp, group};
use anydb_base::{RoleScope, UserId, cpu};
use anydb_kv::{GcPd, KvClient};
use anydb_org::TiKvOrgStore;
use anydb_valkey_proto::{put_err_code, put_err_msg, put_integer};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use itoa::Buffer;

use super::ManagementIdentity;
use crate::{ValkeyServer, ValkeySession, error::Result};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves one non-directory management command. Returns true when handled.
  /// Applies one organization administrator's user group membership change.
  ///
  /// The organization comes from the authenticated session. The target user
  /// must already exist in that organization and the organization must be
  /// active. Membership lives in the shared metadata hash layout; only the
  /// platform manages group definitions and organization grants.
  pub(crate) async fn group_command(
    &self,
    session: &ValkeySession,
    identity: &ManagementIdentity,
    op: GroupOp,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if identity.scope > RoleScope::OrgAdmin {
      put_err_code(out, b"NOPERM", b"organization administrator required")?;
      return Ok(());
    }
    let [raw_group, raw_user] = arg_li else {
      put_err_msg(out, b"expected group id and user id")?;
      return Ok(());
    };
    let (Some(group), Some(user)) = (group::parse_group(raw_group), group::parse_user(raw_user))
    else {
      put_err_msg(out, b"invalid group or user id")?;
      return Ok(());
    };
    if let Err(err) = cpu::checkpoint() {
      put_err_msg(out, err.to_string().as_bytes())?;
      return Ok(());
    }
    let org_store = TiKvOrgStore::new(self.control_client().clone());
    let budget = Self::statement_budget(session);
    match org_store.get_org(identity.org_id, budget).await {
      Ok(Some(meta)) if !meta.suspended => {}
      Ok(Some(_)) => {
        put_err_code(out, b"NOPERM", b"organization is suspended")?;
        return Ok(());
      }
      Ok(None) => {
        put_err_code(out, b"NOORG", b"unknown organization")?;
        return Ok(());
      }
      Err(_) => {
        put_err_msg(out, b"organization directory unavailable")?;
        return Ok(());
      }
    }
    match org_store
      .get_user(identity.org_id, UserId::new(user), budget)
      .await
    {
      Ok(Some(record)) => {
        if matches!(op, GroupOp::Add) && record.disabled {
          put_err_code(out, b"NOPERM", b"user is disabled")?;
          return Ok(());
        }
      }
      Ok(None) => {
        put_err_code(out, b"NOUSER", b"unknown user")?;
        return Ok(());
      }
      Err(_) => {
        put_err_msg(out, b"user directory unavailable")?;
        return Ok(());
      }
    }
    let Ok(store) = self.backend.core.open_admin() else {
      put_err_msg(out, b"group store unavailable")?;
      return Ok(());
    };
    let org_id = identity.org_id.get();
    let grant = group::grant_key(org_id);
    let user_key = group::user_key(org_id, user);
    let mut buf = Buffer::new();
    let member = buf.format(group).as_bytes().to_vec();
    match op {
      GroupOp::Add => {
        match store
          .sadd_if_member(grant.as_bytes(), &member, user_key.as_bytes(), &member)
          .await
        {
          Ok(Some(changed)) => put_integer(out, if changed != 0 { 1 } else { 0 })?,
          Ok(None) => put_err_code(out, b"NOPERM", b"group is not granted to this organization")?,
          Err(_) => put_err_msg(out, b"group store unavailable")?,
        }
      }
      GroupOp::Remove => match store.srem(user_key.as_bytes(), &[member]).await {
        Ok(removed) => put_integer(out, if removed != 0 { 1 } else { 0 })?,
        Err(_) => put_err_msg(out, b"group store unavailable")?,
      },
    }
    Ok(())
  }
}
