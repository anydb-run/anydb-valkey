use anydb_admin_core::{Error as AdminError, GroupAdminSpi as _, TiKvAdminPlane};
use anydb_admin_proto::{GroupOp, group};
use anydb_base::{RoleScope, UserId, cpu};
use anydb_kv::{GcPd, KvClient};
use anydb_org::Error as OrgError;
use anydb_valkey_proto::{put_err_code, put_err_msg, put_integer};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use super::ManagementIdentity;
use crate::{ValkeyServer, ValkeySession, error::Result};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Applies one organization administrator's user group membership change.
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
    let (Some(group_id), Some(user_id)) = (group::parse_group(raw_group), group::parse_user(raw_user))
    else {
      put_err_msg(out, b"invalid group or user id")?;
      return Ok(());
    };
    if let Err(err) = cpu::checkpoint() {
      put_err_msg(out, err.to_string().as_bytes())?;
      return Ok(());
    }
    let plane = TiKvAdminPlane::new(self.control_client().clone());
    let admin_id = identity.as_admin_identity();
    let budget = Self::statement_budget(session);
    let outcome = match op {
      GroupOp::Add => {
        plane
          .add_user_group(&admin_id, None, UserId::new(user_id), group_id, budget)
          .await
      }
      GroupOp::Remove => {
        plane
          .remove_user_group(&admin_id, None, UserId::new(user_id), group_id, budget)
          .await
      }
    };
    match outcome {
      Ok(changed) => put_integer(out, i64::from(changed))?,
      Err(AdminError::GroupNotGranted) => {
        put_err_code(out, b"NOPERM", b"group is not granted to this organization")?;
      }
      Err(AdminError::Forbidden(msg)) => put_err_code(out, b"NOPERM", msg.as_bytes())?,
      Err(AdminError::Org(OrgError::UnknownOrg)) => {
        put_err_code(out, b"NOORG", b"unknown organization")?;
      }
      Err(AdminError::InvalidInput("unknown user")) => {
        put_err_code(out, b"NOUSER", b"unknown user")?;
      }
      Err(_) => put_err_msg(out, b"group store unavailable")?,
    }
    Ok(())
  }
}
