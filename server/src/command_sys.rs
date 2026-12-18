//! Directory management commands shared by the platform and organization views.

use std::{str::from_utf8, time::Instant};

use anydb_admin_proto::{
  AdminEffect, AdminOp, DirectoryOp, UsageGapOp, UserDirectoryOp, admin_command,
};
use anydb_base::{OrgId, RoleScope, TimeoutBudget, cpu};
use anydb_kv::{GcPd, KvClient};
use anydb_org::{DbRequest, Error as OrgError, TiKvOrgStore};
use anydb_valkey_proto::{
  ErrReply, put_err_code, put_err_msg, put_err_reply, put_noauth, put_null,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  AdminPlane, ValkeyServer, ValkeySession, acl::DenyReason, command_acl::put_deny_reply,
  command_management::management_identity, error::Result,
};

#[path = "command_sys_codec.rs"]
mod codec;
#[path = "command_sys_user.rs"]
mod user;

use self::{
  codec::{
    org_pair, put_directory_error, put_org_error, put_org_id_error, put_org_reply, put_receipt,
    request, request_pair, request_parts,
  },
  user::UserDirectoryReq,
};

/// Identity-derived parameter format of one directory request.
#[derive(Clone, Copy)]
enum DirectoryActor {
  /// Trusted platform connection that names source and binding explicitly.
  Platform,
  /// Organization connection whose source and binding come from the directory.
  Org { org_id: OrgId },
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  pub(crate) async fn admin_command(
    &self,
    session: &mut ValkeySession,
    name: &[u8],
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if session.in_multi {
      session.txn.dirty = true;
      put_err_msg(out, b"management commands cannot be queued")?;
      return Ok(());
    }
    if self.auth.admin_plane != AdminPlane::Management {
      self.deny_admin(session, name, out)?;
      return Ok(());
    }
    let Some(identity) = management_identity(session) else {
      put_noauth(out)?;
      return Ok(());
    };
    let Some(command) = admin_command(name) else {
      self.deny_admin(session, name, out)?;
      return Ok(());
    };
    if session.policy.check(name, None, &[], 0).is_some() {
      self.deny_admin(session, name, out)?;
      return Ok(());
    }
    match command.op {
      AdminOp::Directory(op) => {
        let actor = if identity.platform {
          DirectoryActor::Platform
        } else {
          match op {
            // Platform organization operations are never available to organizations.
            DirectoryOp::OrgEnsure
            | DirectoryOp::OrgStop
            | DirectoryOp::OrgResume
            | DirectoryOp::OrgGet => {
              self.deny_admin(session, name, out)?;
              return Ok(());
            }
            // Only an organization administrator may provision databases.
            DirectoryOp::DbCreate if identity.scope > RoleScope::OrgAdmin => {
              self.deny_admin(session, name, out)?;
              return Ok(());
            }
            DirectoryOp::DbCreate | DirectoryOp::DbGet => DirectoryActor::Org {
              org_id: identity.org_id,
            },
          }
        };
        if command.effect == AdminEffect::Write && self.repl.borrow().is_replica(session.org_id()) {
          put_err_reply(out, ErrReply::ReadOnly)?;
          return Ok(());
        }
        self
          .directory_command(session, op, actor, arg_li, out)
          .await?;
      }
      AdminOp::User(op) => {
        if identity.scope > RoleScope::OrgAdmin {
          self.deny_admin(session, name, out)?;
          return Ok(());
        }
        if command.effect == AdminEffect::Write && self.repl.borrow().is_replica(session.org_id()) {
          put_err_reply(out, ErrReply::ReadOnly)?;
          return Ok(());
        }
        self
          .dispatch_user_directory(session, op, identity.org_id, arg_li, out)
          .await?;
      }
      AdminOp::Group(op) => {
        if identity.scope > RoleScope::OrgAdmin {
          self.deny_admin(session, name, out)?;
          return Ok(());
        }
        if command.effect == AdminEffect::Write && self.repl.borrow().is_replica(session.org_id()) {
          put_err_reply(out, ErrReply::ReadOnly)?;
          return Ok(());
        }
        self
          .group_command(session, &identity, op, arg_li, out)
          .await?;
      }
      AdminOp::UsageGap(UsageGapOp::Recover) => {
        if !identity.platform || identity.scope > RoleScope::OrgAdmin {
          self.deny_admin(session, name, out)?;
          return Ok(());
        }
        if command.effect == AdminEffect::Write && self.repl.borrow().is_replica(session.org_id()) {
          put_err_reply(out, ErrReply::ReadOnly)?;
          return Ok(());
        }
        self
          .serve_usage_gap_recover(session, &identity, name, arg_li, out)
          .await?;
      }
    }
    Ok(())
  }

  fn deny_admin(&self, session: &ValkeySession, name: &[u8], out: &mut LocalBufMut) -> Result<()> {
    self.acl_log_record(session, DenyReason::Command, name);
    put_deny_reply(out, name, DenyReason::Command)
  }

  async fn org_request(
    &self,
    org_id: OrgId,
    namespace: &[u8],
    ticket: &[u8],
    budget: TimeoutBudget,
    out: &mut LocalBufMut,
  ) -> Result<Option<DbRequest>> {
    let Some((namespace, ticket)) = request_pair(namespace, ticket) else {
      put_err_msg(out, b"invalid request identity")?;
      return Ok(None);
    };
    let store = TiKvOrgStore::new(self.control_client().clone());
    let (source, binding) = match store.lookup_org_binding(org_id, budget).await {
      Ok(Some(pair)) => pair,
      Ok(None) => {
        put_directory_error(out, OrgError::UnknownOrg)?;
        return Ok(None);
      }
      Err(err) => {
        put_directory_error(out, err)?;
        return Ok(None);
      }
    };
    let Some(req) = request_parts(source, binding, namespace, ticket) else {
      put_err_msg(out, b"invalid request identity")?;
      return Ok(None);
    };
    Ok(Some(req))
  }

  async fn dispatch_user_directory(
    &self,
    session: &ValkeySession,
    op: UserDirectoryOp,
    org_id: OrgId,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if let Err(err) = cpu::checkpoint() {
      put_err_msg(out, err.to_string().as_bytes())?;
      return Ok(());
    }
    let store = TiKvOrgStore::new(self.control_client().clone());
    let budget = session.statement_budget(Instant::now());
    self
      .user_directory_command(
        &store,
        UserDirectoryReq {
          op,
          org_id,
          arg_li,
          budget,
          out,
        },
      )
      .await
  }

  async fn directory_command(
    &self,
    session: &mut ValkeySession,
    op: DirectoryOp,
    actor: DirectoryActor,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if let Err(err) = cpu::checkpoint() {
      put_err_msg(out, err.to_string().as_bytes())?;
      return Ok(());
    }
    let store = TiKvOrgStore::new(self.control_client().clone());
    let budget = session.statement_budget(Instant::now());
    match op {
      DirectoryOp::DbCreate => {
        let (req, kind, name, verifier) = match actor {
          DirectoryActor::Platform => {
            let [source, binding, namespace, ticket, kind, name, verifier] = arg_li else {
              put_err_msg(
                out,
                b"expected source binding namespace ticket engine name verifier",
              )?;
              return Ok(());
            };
            let Some(req) = request(source, binding, namespace, ticket) else {
              put_err_msg(out, b"invalid request identity")?;
              return Ok(());
            };
            (req, kind.as_slice(), name.as_slice(), verifier.as_slice())
          }
          DirectoryActor::Org { org_id } => {
            let [namespace, ticket, kind, name, verifier] = arg_li else {
              put_err_msg(out, b"expected namespace ticket engine name verifier")?;
              return Ok(());
            };
            let Some(req) = self
              .org_request(org_id, namespace, ticket, budget, out)
              .await?
            else {
              return Ok(());
            };
            (req, kind.as_slice(), name.as_slice(), verifier.as_slice())
          }
        };
        let Some(engine) = self
          .auth
          .db_engine_li
          .iter()
          .find(|engine| engine.kind().as_str().as_bytes() == kind)
        else {
          put_err_code(out, b"NOENGINE", b"engine unavailable")?;
          return Ok(());
        };
        let Ok(name) = from_utf8(name) else {
          put_err_msg(out, b"invalid database name")?;
          return Ok(());
        };
        match store
          .create_db(req, engine.as_ref(), name, verifier, budget)
          .await
        {
          Ok(receipt) => put_receipt(out, req, receipt)?,
          Err(err) => put_directory_error(out, err)?,
        }
      }
      DirectoryOp::DbGet => {
        let req = match actor {
          DirectoryActor::Platform => {
            let [source, binding, namespace, ticket] = arg_li else {
              put_err_msg(out, b"expected source binding namespace ticket")?;
              return Ok(());
            };
            let Some(req) = request(source, binding, namespace, ticket) else {
              put_err_msg(out, b"invalid request identity")?;
              return Ok(());
            };
            req
          }
          DirectoryActor::Org { org_id } => {
            let [namespace, ticket] = arg_li else {
              put_err_msg(out, b"expected namespace ticket")?;
              return Ok(());
            };
            let Some(req) = self
              .org_request(org_id, namespace, ticket, budget, out)
              .await?
            else {
              return Ok(());
            };
            req
          }
        };
        match store.lookup_db(req, budget).await {
          Ok(Some(receipt)) => put_receipt(out, req, receipt)?,
          Ok(None) => put_null(out, session.version)?,
          Err(err) => put_directory_error(out, err)?,
        }
      }
      DirectoryOp::OrgEnsure => {
        let [source, binding] = arg_li else {
          put_org_error(out)?;
          return Ok(());
        };
        let Some((source, binding)) = org_pair(source, binding) else {
          put_org_id_error(out)?;
          return Ok(());
        };
        put_org_reply(
          out,
          session.version,
          store
            .ensure_bound_org(source, binding, budget)
            .await
            .map(Some),
        )?;
      }
      DirectoryOp::OrgStop | DirectoryOp::OrgResume => {
        let [source, binding] = arg_li else {
          put_org_error(out)?;
          return Ok(());
        };
        let Some((source, binding)) = org_pair(source, binding) else {
          put_org_id_error(out)?;
          return Ok(());
        };
        let suspended = matches!(op, DirectoryOp::OrgStop);
        let result = store
          .set_org_suspended(source, binding, suspended, budget)
          .await;
        if suspended && let Ok((org_id, commit_ts)) = result {
          // Fence local sessions before answering; the CDC echo still reaches
          // every peer node through the shared change stream.
          self.record_local_org_revoke(org_id, commit_ts);
        }
        put_org_reply(out, session.version, result.map(|(org_id, _)| Some(org_id)))?;
      }
      DirectoryOp::OrgGet => {
        let [source, binding] = arg_li else {
          put_org_error(out)?;
          return Ok(());
        };
        let Some((source, binding)) = org_pair(source, binding) else {
          put_org_id_error(out)?;
          return Ok(());
        };
        put_org_reply(
          out,
          session.version,
          store.lookup_bound_org(source, binding, budget).await,
        )?;
      }
    }
    Ok(())
  }
}
