//! The Valkey 9.2.1 `ACL` subcommands.

use core::str::from_utf8;

use anydb_base::{AuthCredential, EngineKind, OrgId, TimeoutBudget};
use anydb_kv::{GcPd, KvClient};
use anydb_org::TiKvOrgStore;
use anydb_valkey_proto::{
  CmdArg, RespFrame, RespVersion, SubArg, command_spec, command_spec_sub, encode, put_array_len,
  put_bulk, put_double, put_err_msg, put_integer, put_map_len, put_noauth, put_ok, put_set_len,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  acl::{ACL_LOG_MAX_CNT, command_has_sub, hex_lower, role_name_validate},
  auth::AclUserRecord,
  command::SessionControl,
  command_acl_reply::{
    acl_arity_ok, acl_cat, acl_genpass, acl_help, db_field_of, digest_add, dryrun_deny_message,
    parse_i64, protocol_text, put_command_not_found, put_subcommand_syntax_error,
  },
  error::Result,
  login_reply::{clamp_i64, put_str},
  meta_acl::AclDelUserOutcome,
  server::ValkeyServer,
  session::{CLIENT_NAME_MAX_BYTE, ValkeySession},
};

/// Default number of `ACL LOG` entries.
const ACL_LOG_DEFAULT_CNT: usize = 10;

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves every `ACL` subcommand with the upstream arity contract.
  pub(crate) async fn cmd_acl(
    &self,
    session: &mut ValkeySession,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Some(identity) = session.identity.as_ref() else {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    };
    let org_id = identity.org_id;
    let org_name = identity.org_name.clone();
    let sub = arg.sub;
    if !acl_arity_ok(sub, arg.arg_li.len()) {
      put_subcommand_syntax_error(out, sub)?;
      return Ok(SessionControl::Continue);
    }
    if sub.eq_ignore_ascii_case(b"WHOAMI") {
      put_bulk(out, Some(identity.role_name.as_str().as_bytes()))?;
    } else if sub.eq_ignore_ascii_case(b"LIST") {
      if !self
        .sync_acl_or_reply(org_id, org_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      self.acl_list(org_name.as_str(), out)?;
    } else if sub.eq_ignore_ascii_case(b"USERS") {
      if !self
        .sync_acl_or_reply(org_id, org_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      let user_li = self.acl_user_li(org_name.as_str(), out)?;
      let Some(user_li) = user_li else {
        return Ok(SessionControl::Continue);
      };
      put_array_len(out, Some(user_li.len()))?;
      for record in user_li {
        put_bulk(out, Some(record.name.as_str().as_bytes()))?;
      }
    } else if sub.eq_ignore_ascii_case(b"GETUSER") {
      if !self
        .sync_acl_or_reply(org_id, org_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      self.acl_get_user(org_name.as_str(), arg, session, out)?;
    } else if sub.eq_ignore_ascii_case(b"CAT") {
      acl_cat(arg, out)?;
    } else if sub.eq_ignore_ascii_case(b"SETUSER") {
      return self
        .acl_set_user(org_id, org_name.as_str(), arg, session, out)
        .await;
    } else if sub.eq_ignore_ascii_case(b"DELUSER") {
      self
        .acl_del_user(org_id, org_name.as_str(), arg, session, out)
        .await?;
    } else if sub.eq_ignore_ascii_case(b"GENPASS") {
      acl_genpass(arg, out)?;
    } else if sub.eq_ignore_ascii_case(b"DRYRUN") {
      if !self
        .sync_acl_or_reply(org_id, org_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      self.acl_dryrun(org_name.as_str(), arg, session, out)?;
    } else if sub.eq_ignore_ascii_case(b"DIGEST") {
      self.acl_digest(org_id, org_name.as_str(), out).await?;
    } else if sub.eq_ignore_ascii_case(b"LOG") {
      self.acl_log(arg, org_id, session.version, out)?;
    } else if sub.eq_ignore_ascii_case(b"SETROLE") {
      self
        .acl_set_role(org_id, org_name.as_str(), arg, out)
        .await?;
    } else if sub.eq_ignore_ascii_case(b"DELROLE") {
      self
        .acl_del_role(org_id, org_name.as_str(), arg, out)
        .await?;
    } else if sub.eq_ignore_ascii_case(b"GETROLE") {
      if !self
        .sync_acl_or_reply(org_id, org_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      self.acl_get_role(org_name.as_str(), arg, session.version, out)?;
    } else if sub.eq_ignore_ascii_case(b"ROLES") {
      if !self
        .sync_acl_or_reply(org_id, org_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      let role_li = self.auth().role_li(org_name.as_str());
      put_array_len(out, Some(role_li.len()))?;
      for role in role_li {
        put_bulk(out, Some(role.name.as_str().as_bytes()))?;
      }
    } else if sub.eq_ignore_ascii_case(b"LOAD") || sub.eq_ignore_ascii_case(b"SAVE") {
      put_err_msg(
        out,
        b"This instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command",
      )?;
    } else if sub.eq_ignore_ascii_case(b"HELP") {
      acl_help(out)?;
    } else {
      put_subcommand_syntax_error(out, sub)?;
    }
    Ok(SessionControl::Continue)
  }

  /// Synchronizes dirty ACL documents, returning `false` after writing an error.
  async fn sync_acl_or_reply(
    &self,
    org_id: OrgId,
    org_name: &str,
    out: &mut LocalBufMut,
  ) -> Result<bool> {
    match self.sync_acl_if_dirty(org_id, org_name, false).await {
      Ok(_) => Ok(true),
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        Ok(false)
      }
    }
  }

  /// Loads the ACL users of one org, writing an error and returning `None`.
  fn acl_user_li(
    &self,
    org_name: &str,
    out: &mut LocalBufMut,
  ) -> Result<Option<Vec<AclUserRecord>>> {
    match self.auth().user_li(org_name) {
      Ok(user_li) => Ok(Some(user_li)),
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        Ok(None)
      }
    }
  }

  fn acl_list(&self, org_name: &str, out: &mut LocalBufMut) -> Result<()> {
    let role_li = self.auth().role_li(org_name);
    let Some(user_li) = self.acl_user_li(org_name, out)? else {
      return Ok(());
    };
    put_array_len(out, Some(role_li.len().saturating_add(user_li.len())))?;
    for role in role_li {
      put_bulk(
        out,
        Some(role.policy.render_role(role.name.as_str()).as_bytes()),
      )?;
    }
    for record in user_li {
      let line = record.policy.render_user(
        record.name.as_str(),
        record.enabled,
        record.nopass,
        &record.verifier_li,
        &record.role_name_li,
      );
      put_bulk(out, Some(line.as_bytes()))?;
    }
    Ok(())
  }

  fn acl_get_user(
    &self,
    org_name: &str,
    arg: SubArg<'_>,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let Some(name) = arg.arg_li.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Ok(name) = from_utf8(name.as_bytes()) else {
      put_err_msg(out, b"invalid user name")?;
      return Ok(());
    };
    let record = match self.auth().get_user(org_name, name) {
      Ok(record) => record,
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(());
      }
    };
    let Some(record) = record else {
      encode(&RespFrame::Null, session.version, out)?;
      return Ok(());
    };
    let mut flag_li = vec![if record.enabled { "on" } else { "off" }];
    if record.nopass {
      flag_li.push("nopass");
    }
    put_map_len(out, session.version, Some(8))?;
    put_str(out, "flags")?;
    // Upstream emits the flag list as a RESP3 set and degrades to an array.
    put_set_len(out, session.version, Some(flag_li.len()))?;
    for flag in flag_li {
      put_bulk(out, Some(flag.as_bytes()))?;
    }
    put_str(out, "passwords")?;
    let pass_li: Vec<String> = record
      .verifier_li
      .iter()
      .filter_map(|verifier| match verifier {
        AuthCredential::ValkeySha256(digest) => Some(hex_lower(digest)),
        _ => None,
      })
      .collect();
    put_array_len(out, Some(pass_li.len()))?;
    for pass in pass_li {
      put_bulk(out, Some(pass.as_bytes()))?;
    }
    put_str(out, "commands")?;
    put_bulk(out, Some(record.policy.command_rule_str().as_bytes()))?;
    put_str(out, "keys")?;
    put_bulk(
      out,
      Some(record.policy.key_pattern_li().join(" ").as_bytes()),
    )?;
    put_str(out, "channels")?;
    put_bulk(
      out,
      Some(record.policy.channel_pattern_li().join(" ").as_bytes()),
    )?;
    put_str(out, "databases")?;
    put_bulk(out, Some(db_field_of(&record.policy).as_bytes()))?;
    put_str(out, "selectors")?;
    let selector_li = record.policy.extra_selector_field_li();
    put_array_len(out, Some(selector_li.len()))?;
    for [commands, keys, channels, databases] in selector_li {
      put_map_len(out, session.version, Some(4))?;
      put_str(out, "commands")?;
      put_bulk(out, Some(commands.as_bytes()))?;
      put_str(out, "keys")?;
      put_bulk(out, Some(keys.as_bytes()))?;
      put_str(out, "channels")?;
      put_bulk(out, Some(channels.as_bytes()))?;
      put_str(out, "databases")?;
      put_bulk(out, Some(databases.as_bytes()))?;
    }
    put_str(out, "roles")?;
    put_array_len(out, Some(record.role_name_li.len()))?;
    for role in &record.role_name_li {
      put_bulk(out, Some(role.as_str().as_bytes()))?;
    }
    Ok(())
  }

  async fn acl_set_user(
    &self,
    org_id: OrgId,
    org_name: &str,
    arg: SubArg<'_>,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Some(name) = arg.arg_li.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(SessionControl::Continue);
    };
    let Some(name) = protocol_text(name.as_bytes(), CLIENT_NAME_MAX_BYTE) else {
      put_err_msg(out, b"invalid user name")?;
      return Ok(SessionControl::Continue);
    };
    // Directory-managed logins are rotated and stopped only through their
    // dedicated management commands; ACL SETUSER must not bypass that path.
    let store = TiKvOrgStore::new(self.control_client().clone());
    let budget = TimeoutBudget::empty();
    let role_li = match store.list_role_li(org_id, budget).await {
      Ok(role_li) => role_li,
      Err(_) => {
        put_err_msg(out, b"organization directory unavailable")?;
        return Ok(SessionControl::Continue);
      }
    };
    let user_named = match store.get_user_by_name(org_id, name, budget).await {
      Ok(user) => user.is_some(),
      Err(_) => {
        put_err_msg(out, b"organization directory unavailable")?;
        return Ok(SessionControl::Continue);
      }
    };
    if user_named
      || role_li.iter().any(|role| {
        role.engine == EngineKind::Valkey && role.name.as_str() == name && role.user_id.is_some()
      })
    {
      put_err_msg(out, b"user is managed by the organization directory")?;
      return Ok(SessionControl::Continue);
    }
    let clause_li: Vec<Vec<u8>> = arg
      .arg_li
      .iter()
      .skip(1)
      .map(|clause| clause.as_bytes().to_vec())
      .collect();
    let commit_tso = match self
      .apply_acl_set_user(org_id, org_name, name, &clause_li)
      .await
    {
      Ok(commit_tso) => commit_tso,
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(SessionControl::Continue);
      }
    };
    let is_self = session
      .identity
      .as_ref()
      .is_some_and(|identity| identity.role_name.as_str() == name);
    let mut close = false;
    if is_self && let Some(record) = self.auth().user(org_name, name) {
      session.policy = self.auth().effective_policy(org_name, &record);
      // The local writer already carries this commit, so the watermark moves
      // forward before the CDC event of the same change can arrive. Publishing
      // it keeps the active table from treating the administrator as stale.
      session.acl_sync.watermark = Some((org_id, commit_tso));
      session.acl_sync.stamp = Some((org_id, anydb_base::now_ms()));
      self.active.sync(session);
      // A self-disable of a runtime-only user closes the connection because
      // its authoritative role row is now disabled. A resident role keeps its
      // session alive: its ACL document is only an override, and closing the
      // only administrator able to re-enable the account would strand it.
      close = !record.enabled && record.is_runtime_role;
    }
    // Every stale session of the changed user may hold a revoked credential,
    // command rule or channel pattern, so it reconnects before its next command.
    let _killed =
      self
        .active
        .kill_stale_in_org(org_id, Some(name), commit_tso, Some(session.client_id));
    put_ok(out)?;
    Ok(if close {
      SessionControl::Close
    } else {
      SessionControl::Continue
    })
  }

  async fn acl_del_user(
    &self,
    org_id: OrgId,
    org_name: &str,
    arg: SubArg<'_>,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if arg.arg_li.iter().any(|name| name.as_bytes() == b"default") {
      put_err_msg(out, b"The 'default' user cannot be removed")?;
      return Ok(());
    }
    // The delete transaction acquires the org guard and locks the target
    // rows before it reads them, so the resident/runtime split and the deleted
    // set come from one serialized snapshot of the persisted documents.
    match self
      .apply_acl_del_user_li(org_id, org_name, arg.arg_li)
      .await
    {
      Ok(AclDelUserOutcome::Removed {
        removed,
        commit_tso,
      }) => {
        for name in arg.arg_li {
          if let Ok(name) = from_utf8(name.as_bytes()) {
            let _killed = self.active.kill_stale_in_org(
              org_id,
              Some(name),
              commit_tso,
              Some(session.client_id),
            );
          }
        }
        put_integer(out, clamp_i64(removed))?;
      }
      Ok(AclDelUserOutcome::ResidentRole(name)) => {
        let mut msg = Vec::with_capacity(name.len() + 48);
        msg.extend_from_slice(b"The '");
        msg.extend_from_slice(name.as_bytes());
        msg.extend_from_slice(b"' user is a resident role and cannot be removed");
        put_err_msg(out, &msg)?;
      }
      Err(err) => put_err_msg(out, err.to_string().as_bytes())?,
    }
    Ok(())
  }

  fn acl_dryrun(
    &self,
    org_name: &str,
    arg: SubArg<'_>,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let [user, invocation @ ..] = arg.arg_li else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Ok(user) = from_utf8(user.as_bytes()) else {
      put_err_msg(out, b"invalid user name")?;
      return Ok(());
    };
    let Some(record) = self.auth().get_user(org_name, user)? else {
      let mut msg = Vec::new();
      msg.extend_from_slice(b"User '");
      msg.extend_from_slice(user.as_bytes());
      msg.extend_from_slice(b"' not found");
      put_err_msg(out, &msg)?;
      return Ok(());
    };
    let Some(name) = invocation.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let name = name.as_bytes();
    // A container command resolves through its subcommand row, so
    // `ACL DRYRUN u CONFIG GET *` checks the `CONFIG|GET` key and category
    // surface exactly like the dispatcher.
    let spec = if command_has_sub(name) {
      invocation
        .get(1)
        .and_then(|sub| command_spec_sub(name, sub.as_bytes()))
    } else {
      command_spec(name)
    };
    let Some(spec) = spec else {
      put_command_not_found(out, name)?;
      return Ok(());
    };
    if !spec.accepts_arg_cnt(invocation.len()) {
      put_err_msg(
        out,
        format!(
          "wrong number of arguments for '{}' command",
          String::from_utf8_lossy(spec.name)
        )
        .as_bytes(),
      )?;
      return Ok(());
    }
    let db_id = if session.in_multi {
      session.transaction_db_id.unwrap_or(session.db_id)
    } else {
      session.db_id
    };
    let policy = self.auth().effective_policy(org_name, &record);
    let sub = command_has_sub(name)
      .then(|| invocation.get(1).map(CmdArg::as_bytes))
      .flatten();
    if let Some(deny) = policy.check(name, sub, invocation, db_id.get()) {
      let object = invocation
        .get(deny.arg_idx)
        .map_or(spec.name, CmdArg::as_bytes);
      let msg = dryrun_deny_message(deny.reason, user, spec.name, object);
      put_bulk(out, Some(&msg))?;
      return Ok(());
    }
    put_ok(out)?;
    Ok(())
  }

  async fn acl_digest(&self, org_id: OrgId, org_name: &str, out: &mut LocalBufMut) -> Result<()> {
    if !self.sync_acl_or_reply(org_id, org_name, out).await? {
      return Ok(());
    }
    let role_li = self.auth().role_li(org_name);
    let Some(user_li) = self.acl_user_li(org_name, out)? else {
      return Ok(());
    };
    let mut digest = [0_u8; 32];
    for role in role_li {
      digest_add(
        &mut digest,
        b"role ",
        role.name.as_str(),
        role.policy.describe_role(),
      );
    }
    for record in user_li {
      digest_add(
        &mut digest,
        b"user ",
        record.name.as_str(),
        record.policy.describe_user(
          record.enabled,
          record.nopass,
          &record.verifier_li,
          &record.role_name_li,
        ),
      );
    }
    put_bulk(out, Some(hex_lower(&digest).as_bytes()))?;
    Ok(())
  }

  fn acl_log(
    &self,
    arg: SubArg<'_>,
    org_id: OrgId,
    version: RespVersion,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let count = match arg.arg_li.first() {
      Some(limit) if limit.as_bytes().eq_ignore_ascii_case(b"reset") => {
        self.acl_log.borrow_mut().reset(org_id);
        put_ok(out)?;
        return Ok(());
      }
      Some(limit) => match parse_i64(limit.as_bytes()) {
        Some(count) => usize::try_from(count.max(0))
          .unwrap_or_default()
          .min(ACL_LOG_MAX_CNT),
        None => {
          put_err_msg(out, b"value is not an integer or out of range")?;
          return Ok(());
        }
      },
      None => ACL_LOG_DEFAULT_CNT,
    };
    let now = anydb_base::now_ms();
    let log = self.acl_log.borrow();
    let entry_li: Vec<_> = log.entry_li(count, org_id).collect();
    put_array_len(out, Some(entry_li.len()))?;
    for entry in entry_li {
      put_map_len(out, version, Some(10))?;
      put_str(out, "count")?;
      put_integer(out, clamp_i64(entry.count))?;
      put_str(out, "reason")?;
      put_bulk(out, Some(entry.reason.as_str().as_bytes()))?;
      put_str(out, "context")?;
      put_bulk(out, Some(entry.context.as_bytes()))?;
      put_str(out, "object")?;
      put_bulk(out, Some(&entry.object))?;
      put_str(out, "username")?;
      put_bulk(out, Some(entry.username.as_bytes()))?;
      put_str(out, "age-seconds")?;
      // The age counts from the last identical event, matching upstream's
      // `ctime` update on aggregation.
      let age = now.saturating_sub(entry.last_ms) as f64 / 1_000.0;
      put_double(out, version, age)?;
      put_str(out, "client-info")?;
      let client_info = format!("id={}", entry.client_id);
      put_bulk(out, Some(client_info.as_bytes()))?;
      put_str(out, "entry-id")?;
      put_integer(out, clamp_i64(entry.entry_id))?;
      put_str(out, "timestamp-created")?;
      put_integer(out, clamp_i64(entry.created_ms))?;
      put_str(out, "timestamp-last-updated")?;
      put_integer(out, clamp_i64(entry.last_ms))?;
    }
    Ok(())
  }

  async fn acl_set_role(
    &self,
    org_id: OrgId,
    org_name: &str,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let Some(name) = arg.arg_li.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Ok(name) = role_name_validate(name.as_bytes()) else {
      put_err_msg(out, b"invalid role name")?;
      return Ok(());
    };
    let clause_li: Vec<Vec<u8>> = arg
      .arg_li
      .iter()
      .skip(1)
      .map(|clause| clause.as_bytes().to_vec())
      .collect();
    let commit_tso = match self
      .apply_acl_set_role(org_id, org_name, name, &clause_li)
      .await
    {
      Ok(commit_tso) => commit_tso,
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(());
      }
    };
    for user in self.auth().user_name_li_with_role(org_name, name) {
      let _killed = self
        .active
        .kill_stale_in_org(org_id, Some(&user), commit_tso, None);
    }
    put_ok(out)?;
    Ok(())
  }

  async fn acl_del_role(
    &self,
    org_id: OrgId,
    org_name: &str,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    match self
      .apply_acl_del_role_li(org_id, org_name, arg.arg_li)
      .await
    {
      Ok((removed, commit_tso)) => {
        // A role that lost its document must not stay alive in any session that
        // still holds selectors merged from the old definition. The member scan
        // above rejected assigned roles, so the user list is normally empty and
        // the kill is a cheap safety net for a racing grant.
        for raw in arg.arg_li {
          if let Ok(name) = from_utf8(raw.as_bytes()) {
            for user in self.auth().user_name_li_with_role(org_name, name) {
              let _killed = self
                .active
                .kill_stale_in_org(org_id, Some(&user), commit_tso, None);
            }
          }
        }
        put_integer(out, clamp_i64(removed))?;
      }
      Err(err) => put_err_msg(out, err.to_string().as_bytes())?,
    }
    Ok(())
  }

  fn acl_get_role(
    &self,
    org_name: &str,
    arg: SubArg<'_>,
    version: RespVersion,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let Some(name) = arg.arg_li.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Ok(name) = from_utf8(name.as_bytes()) else {
      put_err_msg(out, b"invalid role name")?;
      return Ok(());
    };
    let Some(role) = self.auth().role(org_name, name) else {
      encode(&RespFrame::Null, version, out)?;
      return Ok(());
    };
    let mut user_li = self.auth().user_name_li_with_role(org_name, name);
    // Hash-map iteration is unordered, so sort the members for a deterministic
    // reply that mirrors the upstream rax order.
    user_li.sort();
    put_map_len(out, version, Some(6))?;
    put_str(out, "commands")?;
    put_bulk(out, Some(role.policy.command_rule_str().as_bytes()))?;
    put_str(out, "keys")?;
    put_bulk(out, Some(role.policy.key_pattern_li().join(" ").as_bytes()))?;
    put_str(out, "channels")?;
    put_bulk(
      out,
      Some(role.policy.channel_pattern_li().join(" ").as_bytes()),
    )?;
    put_str(out, "databases")?;
    put_bulk(out, Some(db_field_of(&role.policy).as_bytes()))?;
    put_str(out, "selectors")?;
    let selector_li = role.policy.extra_selector_field_li();
    put_array_len(out, Some(selector_li.len()))?;
    for [commands, keys, channels, databases] in selector_li {
      put_map_len(out, version, Some(4))?;
      put_str(out, "commands")?;
      put_bulk(out, Some(commands.as_bytes()))?;
      put_str(out, "keys")?;
      put_bulk(out, Some(keys.as_bytes()))?;
      put_str(out, "channels")?;
      put_bulk(out, Some(channels.as_bytes()))?;
      put_str(out, "databases")?;
      put_bulk(out, Some(databases.as_bytes()))?;
    }
    put_str(out, "users")?;
    put_array_len(out, Some(user_li.len()))?;
    for user in user_li {
      put_bulk(out, Some(user.as_bytes()))?;
    }
    Ok(())
  }
}
