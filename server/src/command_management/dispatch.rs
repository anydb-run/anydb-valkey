use std::time::Instant;

use anydb_admin_core::TiKvAdminPlane;
use anydb_base::TimeoutBudget;
use anydb_kv::{GcPd, KvClient};
use anydb_org::TiKvOrgStore;
use anydb_valkey_proto::{
  CmdArg, ErrReply, put_err_code, put_err_msg, put_err_reply, put_noauth, put_reply_frame,
};
use hio::{sync::AbortToken, r#trait::RemoteWake};
use hio_buf::LocalBufMut;

use super::{
  admin_store::{
    exec_admin_store_cmd, is_admin_hash_key, is_admin_store_cmd, is_admin_store_write_cmd,
  },
  management_identity, system_org,
  view::{ManagementGetReq, parse_view_key},
};
use crate::{
  ValkeyServer, ValkeySession,
  acl::{DenyReason, command_has_sub},
  command_acl::put_deny_reply,
  error::Result,
  reply::ReplySink,
};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  pub(crate) async fn management_command(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<bool> {
    let Some((name, args)) = arg_li.split_first() else {
      return Ok(false);
    };
    // Login, dialect and connection lifecycle keep the ordinary semantics.
    if name.eq_ignore_ascii_case(b"AUTH")
      || name.eq_ignore_ascii_case(b"HELLO")
      || name.eq_ignore_ascii_case(b"PING")
      || name.eq_ignore_ascii_case(b"QUIT")
      || name.eq_ignore_ascii_case(b"RESET")
    {
      return Ok(false);
    }
    if session.in_multi {
      session.txn.dirty = true;
      put_err_msg(
        out,
        b"transactions are not available on a management connection",
      )?;
      return Ok(true);
    }
    let Some(identity) = management_identity(session) else {
      put_noauth(out)?;
      return Ok(true);
    };
    // A suspended organization is visible only to the platform, even if an old connection survived.
    if !identity.platform {
      let store = TiKvOrgStore::new(self.control_client().clone());
      let budget = Self::statement_budget(session);
      match store.get_org(identity.org_id, budget).await {
        Ok(Some(meta)) if !meta.suspended => {}
        Ok(_) => {
          put_err_code(out, b"NOPERM", b"organization is suspended")?;
          return Ok(true);
        }
        Err(_) => {
          put_err_msg(out, b"organization directory unavailable")?;
          return Ok(true);
        }
      }
    }
    if name.eq_ignore_ascii_case(b"COMMAND") {
      return Ok(false);
    }
    if name.eq_ignore_ascii_case(b"CLIENT") {
      if !identity.platform
        && !args
          .first()
          .is_some_and(|sub| safe_management_client_sub(sub))
      {
        self.deny_management(session, name, out)?;
        return Ok(true);
      }
      return Ok(false);
    }
    if name.eq_ignore_ascii_case(b"REPLICAOF") || name.eq_ignore_ascii_case(b"SLAVEOF") {
      if !identity.platform {
        self.deny_management(session, name, out)?;
        return Ok(true);
      }
      let arg_cmd_li: Vec<CmdArg<'_>> = args
        .iter()
        .map(|raw| CmdArg::Borrowed(raw.as_slice()))
        .collect();
      if session.policy.check(name, None, &arg_cmd_li, 0).is_some() {
        self.deny_management(session, name, out)?;
        return Ok(true);
      }
      return Ok(false);
    }
    if identity.platform {
      let is_lua = name.eq_ignore_ascii_case(b"EVAL")
        || name.eq_ignore_ascii_case(b"EVALSHA")
        || name.eq_ignore_ascii_case(b"EVAL_RO")
        || name.eq_ignore_ascii_case(b"EVALSHA_RO")
        || name.eq_ignore_ascii_case(b"SCRIPT");
      if is_lua {
        let mut arg_cmd_li = Vec::with_capacity(arg_li.len());
        arg_cmd_li.push(CmdArg::Borrowed(name));
        for raw in args {
          arg_cmd_li.push(CmdArg::Borrowed(raw.as_slice()));
        }
        let sub = command_has_sub(name)
          .then(|| args.first().map(Vec::as_slice))
          .flatten();
        if session.policy.check(name, sub, &arg_cmd_li, 0).is_some() {
          self.deny_management(session, name, out)?;
          return Ok(true);
        }
        let is_lua_write = name.eq_ignore_ascii_case(b"EVAL")
          || name.eq_ignore_ascii_case(b"EVALSHA")
          || (name.eq_ignore_ascii_case(b"SCRIPT")
            && args.first().is_some_and(|sub| {
              sub.eq_ignore_ascii_case(b"LOAD") || sub.eq_ignore_ascii_case(b"FLUSH")
            }));
        if is_lua_write && self.repl.borrow().is_replica(system_org()) {
          put_err_reply(out, ErrReply::ReadOnly)?;
          return Ok(true);
        }
        if let Some(reply) = Box::pin(self.exec_admin_lua_cmd(session, name, args, abort)).await {
          put_reply_frame(out, &reply.as_frame(), session.version)?;
          return Ok(true);
        }
      }
      let is_view_read = name.eq_ignore_ascii_case(b"HGET")
        || name.eq_ignore_ascii_case(b"HMGET")
        || name.eq_ignore_ascii_case(b"HSCAN");
      let route_admin_store = is_admin_store_cmd(name)
        && (!is_view_read || args.first().is_some_and(|key| is_admin_hash_key(key)));
      if route_admin_store {
        let mut arg_cmd_li = Vec::with_capacity(arg_li.len());
        arg_cmd_li.push(CmdArg::Borrowed(name));
        for raw in args {
          arg_cmd_li.push(CmdArg::Borrowed(raw.as_slice()));
        }
        if session.policy.check(name, None, &arg_cmd_li, 0).is_some() {
          self.deny_management(session, name, out)?;
          return Ok(true);
        }
        if is_admin_store_write_cmd(name) && self.repl.borrow().is_replica(system_org()) {
          put_err_reply(out, ErrReply::ReadOnly)?;
          return Ok(true);
        }
        let plane = TiKvAdminPlane::new(self.control_client().clone());
        let budget = Self::statement_budget(session);
        let mut sink = ReplySink::wire(out, session.version);
        if exec_admin_store_cmd(
          &plane,
          Some(&identity),
          name,
          args,
          false,
          budget,
          &mut sink,
        )
        .await?
        {
          return Ok(true);
        }
      }
    }
    let view = if name.eq_ignore_ascii_case(b"HGET") || name.eq_ignore_ascii_case(b"HMGET") {
      Some(false)
    } else if name.eq_ignore_ascii_case(b"HSCAN") {
      Some(true)
    } else {
      None
    };
    let Some(for_scan) = view else {
      self.deny_management(session, name, out)?;
      return Ok(true);
    };
    let Some(key) = args.first() else {
      put_err_msg(out, b"invalid management view key")?;
      return Ok(true);
    };
    if session
      .policy
      .check(name, None, &[CmdArg::Borrowed(key)], 0)
      .is_some()
    {
      self.deny_management(session, name, out)?;
      return Ok(true);
    }
    let view_key = match parse_view_key(key, &identity, for_scan) {
      Ok(key) => key,
      Err(()) => {
        put_err_code(
          out,
          b"NOPERM",
          b"key is outside the authenticated management view",
        )?;
        return Ok(true);
      }
    };
    if for_scan {
      self
        .serve_management_scan(session, &identity, &view_key, args, out)
        .await?;
    } else {
      self
        .serve_management_get(ManagementGetReq {
          session,
          identity: &identity,
          view: &view_key,
          name,
          args,
          out,
        })
        .await?;
    }
    Ok(true)
  }

  pub(super) fn deny_management(
    &self,
    session: &ValkeySession,
    name: &[u8],
    out: &mut LocalBufMut,
  ) -> Result<()> {
    self.acl_log_record(session, DenyReason::Command, name);
    put_deny_reply(out, name, DenyReason::Command)
  }

  pub(super) fn statement_budget(session: &ValkeySession) -> TimeoutBudget {
    session.statement_budget(Instant::now())
  }
}

/// CLIENT subcommands without cross-organization side effects.
fn safe_management_client_sub(sub: &[u8]) -> bool {
  [
    b"ID".as_slice(),
    b"GETNAME",
    b"SETNAME",
    b"SETINFO",
    b"INFO",
    b"TRACKING",
    b"TRACKINGINFO",
    b"CACHING",
    b"GETREDIR",
    b"CAPA",
  ]
  .iter()
  .any(|allowed| sub.eq_ignore_ascii_case(allowed))
}
