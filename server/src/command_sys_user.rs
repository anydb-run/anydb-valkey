//! Organization user and database membership directory operations.

use core::str::from_utf8;

use anydb_admin_proto::{UserDirectoryOp, parse_nonzero_u64};
use anydb_base::{DatabaseId, OrgId, RoleId, TimeoutBudget, Tso, UserId};
use anydb_kv::{GcPd, KvClient};
use anydb_org::{OrgInvalidation, TiKvOrgStore};
use anydb_valkey_proto::{put_bulk, put_err_code, put_err_msg, put_ok};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use itoa::Buffer;

use super::codec::{parse_engine, put_directory_error};
use crate::{ValkeyServer, error::Result};

/// One organization user directory invocation.
pub(super) struct UserDirectoryReq<'a> {
  pub(super) op: UserDirectoryOp,
  pub(super) org_id: OrgId,
  pub(super) arg_li: &'a [Vec<u8>],
  pub(super) budget: TimeoutBudget,
  pub(super) out: &'a mut LocalBufMut,
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  pub(super) async fn user_directory_command<C: KvClient + Clone + 'static>(
    &self,
    store: &TiKvOrgStore<C>,
    req: UserDirectoryReq<'_>,
  ) -> Result<()> {
    let UserDirectoryReq {
      op,
      org_id,
      arg_li,
      budget,
      out,
    } = req;
    match op {
      UserDirectoryOp::UserCreate => {
        let (name, dedicated) = match arg_li {
          [name] => (name, None),
          [name, dedicated] => {
            let Some(id) = parse_nonzero_u64(dedicated) else {
              put_err_msg(out, b"invalid dedicated database id")?;
              return Ok(());
            };
            (name, Some(DatabaseId::new(id)))
          }
          _ => {
            put_err_msg(out, b"expected user name [dedicated database id]")?;
            return Ok(());
          }
        };
        let Ok(name) = from_utf8(name) else {
          put_err_msg(out, b"invalid user name")?;
          return Ok(());
        };
        match store.create_user(org_id, name, dedicated, budget).await {
          Ok((user, commit)) => {
            self.apply_user_change(org_id, commit, Some(user.user_id), None);
            put_bulk(
              out,
              Some(Buffer::new().format(user.user_id.get()).as_bytes()),
            )?;
          }
          Err(err) => put_directory_error(out, err)?,
        }
      }
      UserDirectoryOp::UserBind => {
        let [user_id, engine, role_id] = arg_li else {
          put_err_msg(out, b"expected user id engine role id")?;
          return Ok(());
        };
        let (Some(user_id), Some(engine), Some(role_id)) = (
          parse_nonzero_u64(user_id),
          parse_engine(engine),
          parse_nonzero_u64(role_id),
        ) else {
          put_err_msg(out, b"invalid user binding parameters")?;
          return Ok(());
        };
        match store
          .bind_login(
            org_id,
            UserId::new(user_id),
            engine,
            RoleId::new(role_id),
            budget,
          )
          .await
        {
          Ok(commit) => {
            self.apply_user_change(
              org_id,
              commit,
              Some(UserId::new(user_id)),
              Some(RoleId::new(role_id)),
            );
            put_ok(out)?;
          }
          Err(err) => put_directory_error(out, err)?,
        }
      }
      UserDirectoryOp::UserRotate => {
        let [engine, role_id, verifier] = arg_li else {
          put_err_msg(out, b"expected engine role id verifier")?;
          return Ok(());
        };
        let (Some(engine), Some(role_id)) = (parse_engine(engine), parse_nonzero_u64(role_id))
        else {
          put_err_msg(out, b"invalid credential rotation parameters")?;
          return Ok(());
        };
        if verifier.is_empty() || verifier.len() > 1024 {
          put_err_msg(out, b"invalid credential verifier")?;
          return Ok(());
        }
        let Some(adapter) = self
          .auth
          .db_engine_li
          .iter()
          .find(|adapter| adapter.kind() == engine)
        else {
          put_err_code(out, b"NOENGINE", b"engine unavailable")?;
          return Ok(());
        };
        let credential = match adapter.credential(verifier) {
          Ok(credential) => credential,
          Err(err) => {
            put_directory_error(out, err)?;
            return Ok(());
          }
        };
        match store
          .rotate_credential(org_id, engine, RoleId::new(role_id), credential, budget)
          .await
        {
          Ok(commit) => {
            self.apply_user_change(org_id, commit, None, Some(RoleId::new(role_id)));
            put_ok(out)?;
          }
          Err(err) => put_directory_error(out, err)?,
        }
      }
      UserDirectoryOp::UserStop | UserDirectoryOp::UserResume => {
        let [raw] = arg_li else {
          put_err_msg(out, b"expected user id")?;
          return Ok(());
        };
        let Some(user_id) = parse_nonzero_u64(raw) else {
          put_err_msg(out, b"expected positive user id")?;
          return Ok(());
        };
        let user_id = UserId::new(user_id);
        let disabled = matches!(op, UserDirectoryOp::UserStop);
        match store
          .set_user_disabled(org_id, user_id, disabled, budget)
          .await
        {
          Ok(commit) => {
            self.apply_user_change(org_id, commit, Some(user_id), None);
            put_ok(out)?;
          }
          Err(err) => put_directory_error(out, err)?,
        }
      }
      UserDirectoryOp::DbGrant | UserDirectoryOp::DbRevoke => {
        let [db_id, user_id] = arg_li else {
          put_err_msg(out, b"expected database id user id")?;
          return Ok(());
        };
        let (Some(db_id), Some(user_id)) = (parse_nonzero_u64(db_id), parse_nonzero_u64(user_id))
        else {
          put_err_msg(out, b"expected positive database and user ids")?;
          return Ok(());
        };
        let (db_id, user_id) = (DatabaseId::new(db_id), UserId::new(user_id));
        let result = if matches!(op, UserDirectoryOp::DbGrant) {
          store.grant_db(org_id, db_id, user_id, budget).await
        } else {
          store.revoke_db(org_id, db_id, user_id, budget).await
        };
        match result {
          Ok(commit) => {
            self.apply_user_change(org_id, commit, Some(user_id), None);
            put_ok(out)?;
          }
          Err(err) => put_directory_error(out, err)?,
        }
      }
    }
    Ok(())
  }

  fn apply_user_change(
    &self,
    org_id: OrgId,
    commit: Option<Tso>,
    user_id: Option<UserId>,
    role_id: Option<RoleId>,
  ) {
    let Some(ts) = commit else {
      return;
    };
    self
      .auth()
      .plane()
      .apply_invalidation(OrgInvalidation::org(org_id, ts));
    {
      let mut sync = self.acl_sync.borrow_mut();
      sync.dirty.insert(org_id);
      let slot = sync.change_tso.entry(org_id).or_insert(0);
      *slot = (*slot).max(ts.get());
    }
    if let Some(user_id) = user_id {
      let _ = self.active.kill_user_id_in_org(org_id, user_id, None);
    }
    if let Some(role_id) = role_id {
      self
        .acl_sync
        .borrow_mut()
        .advance_role(org_id, role_id, ts.get());
      let _ = self.active.kill_role_in_org(org_id, role_id, None);
    }
  }
}
