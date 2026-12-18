//! Administration and introspection commands: `ACL`, `CLIENT`, `COMMAND`, `INFO`.

use core::{mem::MaybeUninit, str::from_utf8};

use anydb_base::DatabaseId;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  COMMAND_SPEC_TABLE, CmdArg, CmdArgLi, CmdFlags, CommandArg, CommandSpec, InfoArg, KeyBeginSearch,
  KeyFind, RespFrame, SubArg, command_spec, encode, put_array_len, put_bulk, put_err_msg,
  put_integer, put_map_len, put_ok,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  acl::AclCatFlags,
  command::{SERVER_VERSION, SessionControl, put_arity_error},
  error::Result,
  login_reply::{clamp_i64, put_str},
  meta_codec::{client_core_id, client_node_id},
  server::ValkeyServer,
  session::ValkeySession,
};

mod client;
mod tracking;

pub(crate) use client::client_name_text;
use client::{
  KillTarget, client_info_line, client_kill_target, client_line, client_pause, set_client_info,
  set_client_name,
};
use tracking::{put_client_caching, put_tracking_info};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves `READONLY` and `READWRITE` by updating the session intent flag.
  pub(crate) fn cmd_read_mode(
    &self,
    session: &mut ValkeySession,
    name: &[u8],
    list: &CmdArgLi<'_>,
    out: &mut LocalBufMut,
    read_only: bool,
  ) -> Result<SessionControl> {
    if list.len() != 1 {
      put_arity_error(out, name)?;
      return Ok(SessionControl::Continue);
    }
    session.read_only = read_only;
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Serves `CLIENT SETNAME|GETNAME|ID|LIST|KILL`.
  pub(crate) async fn cmd_client(
    &self,
    session: &mut ValkeySession,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if arg.sub.eq_ignore_ascii_case(b"SETNAME") {
      let Some(name) = arg.arg_li.first() else {
        put_err_msg(out, b"wrong number of arguments")?;
        return Ok(SessionControl::Continue);
      };
      if set_client_name(session, name.as_bytes()) {
        put_ok(out)?;
      } else {
        put_err_msg(out, b"invalid client name")?;
      }
    } else if arg.sub.eq_ignore_ascii_case(b"GETNAME") {
      put_bulk(
        out,
        session
          .client_name
          .as_ref()
          .map(|name| name.as_str().as_bytes()),
      )?;
    } else if arg.sub.eq_ignore_ascii_case(b"ID") {
      put_integer(out, clamp_i64(session.client_id))?;
    } else if arg.sub.eq_ignore_ascii_case(b"LIST") {
      let line = client_line(session);
      put_bulk(out, Some(line.as_bytes()))?;
    } else if arg.sub.eq_ignore_ascii_case(b"INFO") {
      if !arg.arg_li.is_empty() {
        put_err_msg(out, b"wrong number of arguments for 'client|info' command")?;
        return Ok(SessionControl::Continue);
      }
      let line = client_info_line(session);
      put_bulk(out, Some(line.as_bytes()))?;
    } else if arg.sub.eq_ignore_ascii_case(b"SETINFO") {
      set_client_info(session, arg.arg_li, out)?;
    } else if arg.sub.eq_ignore_ascii_case(b"TRACKING") {
      self.client_tracking(session, arg.arg_li, out).await?;
    } else if arg.sub.eq_ignore_ascii_case(b"TRACKINGINFO") {
      if !arg.arg_li.is_empty() {
        put_err_msg(
          out,
          b"wrong number of arguments for 'client|trackinginfo' command",
        )?;
        return Ok(SessionControl::Continue);
      }
      put_tracking_info(session, out)?;
    } else if arg.sub.eq_ignore_ascii_case(b"CACHING") {
      put_client_caching(session, arg.arg_li, out)?;
    } else if arg.sub.eq_ignore_ascii_case(b"GETREDIR") {
      if !arg.arg_li.is_empty() {
        put_err_msg(
          out,
          b"wrong number of arguments for 'client|getredir' command",
        )?;
        return Ok(SessionControl::Continue);
      }
      let redirect = if session.tracking.enabled() {
        clamp_i64(session.tracking.cfg.redirect)
      } else {
        -1
      };
      put_integer(out, redirect)?;
    } else if arg.sub.eq_ignore_ascii_case(b"CAPA") {
      // Valkey acknowledges every declared capability and ignores names it
      // does not know, so the client handshake only needs a non-empty list.
      if arg.arg_li.is_empty() {
        put_err_msg(out, b"wrong number of arguments for 'client|capa' command")?;
      } else {
        put_ok(out)?;
      }
    } else if arg.sub.eq_ignore_ascii_case(b"PAUSE") {
      client_pause(self, arg.arg_li, out)?;
    } else if arg.sub.eq_ignore_ascii_case(b"UNPAUSE") {
      if !arg.arg_li.is_empty() {
        put_err_msg(
          out,
          b"wrong number of arguments for 'client|unpause' command",
        )?;
        return Ok(SessionControl::Continue);
      }
      self.active.unpause();
      put_ok(out)?;
    } else if arg.sub.eq_ignore_ascii_case(b"KILL") {
      match client_kill_target(arg.arg_li) {
        Some(KillTarget::Id(id)) => {
          if id == session.client_id {
            put_integer(out, 1)?;
            return Ok(SessionControl::Close);
          }
          let target_node = client_node_id(id);
          let target_core = client_core_id(id);
          let killed = if target_node == self.node_id() && target_core == self.core_id() {
            self.kill_session_by_id(session.org_id(), id)
          } else {
            // The target lives on another worker core or node, so the trusted
            // catalog cancel signal is consumed by the owning core's CDC
            // consumer, which validates the same org before aborting.
            self
              .backend
              .write_cancel_signal(self.control_client(), target_node, session.org_id(), id)
              .await?;
            1
          };
          put_integer(out, clamp_i64(killed))?;
        }
        Some(KillTarget::User { user, skip_me }) => {
          let Ok(user_name) = from_utf8(user) else {
            put_integer(out, 0)?;
            return Ok(SessionControl::Continue);
          };
          let org_name = session
            .identity
            .as_ref()
            .map_or("", |identity| identity.org_name.as_str());
          let skip_id = if skip_me {
            Some(session.client_id)
          } else {
            None
          };
          // With `SKIPME NO` the active table already holds this session, so
          // `kill_session_by_user` aborts, removes and counts it exactly once.
          // Adding it again would report `2` for a self-kill.
          let killed = self.kill_session_by_user(org_name, user_name, skip_id);
          // Every sibling core and every peer node observes the broadcast row
          // through its own CDC feed, so the kill is not limited to this core.
          self
            .backend
            .write_user_kill_signal(
              self.control_client(),
              session.org_id(),
              skip_id.unwrap_or(0),
              user_name.as_bytes(),
            )
            .await?;
          let self_match = !skip_me
            && session
              .identity
              .as_ref()
              .is_some_and(|identity| identity.role_name.as_str() == user_name);
          put_integer(out, clamp_i64(killed))?;
          if self_match {
            return Ok(SessionControl::Close);
          }
        }
        None => {
          put_err_msg(out, b"syntax error")?;
        }
      }
    } else {
      put_err_msg(out, b"unknown CLIENT subcommand")?;
    }
    Ok(SessionControl::Continue)
  }

  /// Serves `COMMAND [DOCS|INFO|COUNT]`.
  pub(crate) fn cmd_command(
    &self,
    session: &ValkeySession,
    arg: CommandArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    match arg.sub {
      Some(sub) if sub.eq_ignore_ascii_case(b"COUNT") => {
        put_integer(out, clamp_i64(top_level_spec().count() as u64))?;
      }
      Some(sub) if sub.eq_ignore_ascii_case(b"DOCS") => {
        let name_li: Vec<&[u8]> = arg.arg_li.iter().map(CmdArg::as_bytes).collect();
        let doc_li: Vec<&CommandSpec> = if name_li.is_empty() {
          top_level_spec().collect()
        } else {
          name_li
            .iter()
            .filter_map(|name| command_spec(name))
            .collect()
        };
        put_map_len(out, session.version, Some(doc_li.len()))?;
        for spec in doc_li {
          put_bulk(out, Some(spec.name))?;
          put_map_len(out, session.version, Some(4))?;
          put_str(out, "summary")?;
          put_bulk(out, Some(b"anydb valkey command"))?;
          put_str(out, "since")?;
          put_str(out, SERVER_VERSION)?;
          put_str(out, "group")?;
          put_bulk(out, Some(command_group(spec).as_bytes()))?;
          put_str(out, "arity")?;
          put_integer(out, i64::from(spec.arity))?;
        }
      }
      Some(sub) if sub.eq_ignore_ascii_case(b"INFO") => {
        let name_li: Vec<&[u8]> = arg.arg_li.iter().map(CmdArg::as_bytes).collect();
        if name_li.is_empty() {
          put_array_len(out, Some(top_level_spec().count()))?;
          for spec in top_level_spec() {
            put_command_entry(out, spec)?;
          }
        } else {
          // Unknown names keep their slot as a null entry so the reply stays
          // index-aligned with the request.
          put_array_len(out, Some(name_li.len()))?;
          for name in name_li {
            match command_spec(name) {
              Some(spec) => put_command_entry(out, spec)?,
              None => encode(&RespFrame::Null, session.version, out)?,
            }
          }
        }
      }
      Some(_) => {
        put_array_len(out, Some(0))?;
      }
      None => {
        put_array_len(out, Some(top_level_spec().count()))?;
        for spec in top_level_spec() {
          put_command_entry(out, spec)?;
        }
      }
    }
    Ok(SessionControl::Continue)
  }

  /// Serves `INFO [section ...]` with the requested sections only.
  pub(crate) async fn cmd_info(
    &self,
    session: &ValkeySession,
    arg: InfoArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let all = arg.section_li.is_empty()
      || arg.section_li.iter().any(|section| {
        let raw = section.as_bytes();
        raw.eq_ignore_ascii_case(b"all") || raw.eq_ignore_ascii_case(b"default")
      });
    let want = |name: &[u8]| {
      all
        || arg
          .section_li
          .iter()
          .any(|section| section.as_bytes().eq_ignore_ascii_case(name))
    };
    let name = session
      .identity
      .as_ref()
      .map_or("default", |identity| identity.role_name.as_str());
    let mut text = String::new();
    if want(b"server") {
      let resp = session.version.hello_ver();
      text.push_str(&format!(
        "# Server\r\nredis_version:{SERVER_VERSION}\r\nvalkey_version:{SERVER_VERSION}\r\nresp:{resp}\r\n"
      ));
    }
    if want(b"clients") {
      text.push_str(&format!(
        "# Clients\r\nconnected_clients:{}\r\nblocked_clients:{}\r\n",
        self.live_conn(),
        self.backend.blocked_cnt()
      ));
    }
    if want(b"stats") {
      text.push_str(&format!(
        "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\nvalkey_commit_warn_total:{}\r\nvalkey_commit_warn_last_index:{}\r\n",
        self.total_conn(),
        self.total_cmd(),
        self.backend.commit_warn_cnt(),
        encode_warn_name_li(&self.backend.commit_warn_name_li()),
      ));
    }
    if want(b"replication") {
      text.push_str("# Replication\r\n");
      text.push_str(&self.replication_info(session));
    }
    if want(b"memory") {
      let org_id = session.data_scope();
      let used_memory = if org_id.get() == 0 {
        0
      } else {
        self.backend.ensure_db(org_id, session.db_id, false).await?;
        let store = self.backend.open(org_id, session.db_id)?;
        store.org_used_memory().await?
      };
      let max_memory = self.backend.max_memory();
      let policy = self.backend.max_memory_policy();
      text.push_str(&format!(
        "# Memory\r\nused_memory:{used_memory}\r\nmaxmemory:{max_memory}\r\nmaxmemory_policy:{policy}\r\n"
      ));
    }
    if want(b"cpu") {
      text.push_str("# CPU\r\n");
      if let Some((sys, user)) = process_cpu_seconds() {
        text.push_str(&format!(
          "used_cpu_sys:{sys:.6}\r\nused_cpu_user:{user:.6}\r\n"
        ));
      }
    }
    if want(b"users") {
      text.push_str(&format!("# Users\r\nuser:{name}\r\n"));
    }
    if want(b"keyspace") && session.data_scope().get() != 0 {
      let org_id = session.data_scope();
      let mut db_id_li = self.backend.db_logical_li(org_id).await?;
      if !db_id_li.contains(&session.db_id.get()) {
        db_id_li.push(session.db_id.get());
      }
      db_id_li.sort_unstable();
      db_id_li.dedup();
      text.push_str("# Keyspace\r\n");
      for db_raw in db_id_li {
        let db_id = DatabaseId::new(db_raw);
        // Resolve first so a peer rotation is observed before the stat scan.
        self.backend.ensure_db(org_id, db_id, false).await?;
        let store = self.backend.open(org_id, db_id)?;
        let stat = store.db_key_stat().await?;
        if stat.key_cnt > 0 {
          text.push_str(&format!(
            "db{db_raw}:keys={},expires={},avg_ttl={}\r\n",
            stat.key_cnt, stat.expire_cnt, stat.avg_ttl_ms
          ));
        }
      }
    }
    put_bulk(out, Some(text.as_bytes()))?;
    Ok(SessionControl::Continue)
  }
}

/// Process CPU seconds split into system and user time.
///
/// `getrusage` reports the counters the kernel already accumulated for this
/// process, so the value is identical on Linux and macOS without parsing a
/// platform file.
#[cfg(unix)]
fn process_cpu_seconds() -> Option<(f64, f64)> {
  let mut usage = MaybeUninit::<libc::rusage>::uninit();
  // SAFETY: `getrusage` fills the structure on success; a failure leaves it
  // untouched, and the `assume_init` below only runs after success.
  if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
    return None;
  }
  // SAFETY: the call above returned success, so every field is initialized.
  let usage = unsafe { usage.assume_init() };
  /// Seconds represented by one `timeval` in the kernel ABI.
  fn seconds(t: libc::timeval) -> f64 {
    t.tv_sec as f64 + t.tv_usec as f64 / 1_000_000.0
  }
  Some((seconds(usage.ru_stime), seconds(usage.ru_utime)))
}

/// Process CPU counters are unavailable on non-Unix hosts.
#[cfg(not(unix))]
fn process_cpu_seconds() -> Option<(f64, f64)> {
  None
}

/// ACL group of one catalogue command, used by `COMMAND DOCS`.
fn command_group(spec: &CommandSpec) -> &'static str {
  AclCatFlags::CATEGORY_LI
    .iter()
    .find(|(_, flag)| spec.acl_cat.contains(*flag))
    .map_or("generic", |(name, _)| *name)
}

/// Every top-level command of the static catalogue.
fn top_level_spec() -> impl Iterator<Item = &'static CommandSpec> {
  COMMAND_SPEC_TABLE
    .iter()
    .filter(|spec| !spec.name.contains(&b'|'))
}

/// Writes one `COMMAND` catalogue entry from the static protocol metadata.
fn put_command_entry(out: &mut LocalBufMut, spec: &CommandSpec) -> Result<()> {
  put_array_len(out, Some(6))?;
  put_bulk(out, Some(spec.name))?;
  put_integer(out, i64::from(spec.arity))?;
  let flag_li = command_flag_li(spec.command_flag);
  put_array_len(out, Some(flag_li.len()))?;
  for flag in &flag_li {
    put_bulk(out, Some(flag.as_bytes()))?;
  }
  let (first, last, step) = legacy_key_range(spec);
  put_integer(out, first)?;
  put_integer(out, last)?;
  put_integer(out, step)?;
  Ok(())
}

/// Client-visible flag names of one command.
fn command_flag_li(flag: CmdFlags) -> Vec<&'static str> {
  const FLAG_LI: &[(CmdFlags, &str)] = &[
    (CmdFlags::CMD_WRITE, "write"),
    (CmdFlags::CMD_READONLY, "readonly"),
    (CmdFlags::CMD_DENYOOM, "denyoom"),
    (CmdFlags::CMD_ADMIN, "admin"),
    (CmdFlags::CMD_PUBSUB, "pubsub"),
    (CmdFlags::CMD_NOSCRIPT, "noscript"),
    (CmdFlags::CMD_BLOCKING, "blocking"),
    (CmdFlags::CMD_LOADING, "loading"),
    (CmdFlags::CMD_STALE, "stale"),
    (CmdFlags::CMD_SKIP_MONITOR, "skip_monitor"),
    (CmdFlags::CMD_ASKING, "asking"),
    (CmdFlags::CMD_FAST, "fast"),
    (CmdFlags::CMD_MOVABLE_KEYS, "movablekeys"),
    (CmdFlags::CMD_NO_AUTH, "no_auth"),
    (CmdFlags::CMD_MAY_REPLICATE, "may_replicate"),
  ];
  FLAG_LI
    .iter()
    .filter(|(known, _)| flag.contains(*known))
    .map(|(_, name)| *name)
    .collect()
}

/// Legacy `first_key`, `last_key` and `step` columns of one command.
fn legacy_key_range(spec: &CommandSpec) -> (i64, i64, i64) {
  let Some(key) = spec.key_spec_li.first() else {
    return (0, 0, 0);
  };
  let base = match key.begin_search {
    KeyBeginSearch::Index { pos } => i64::from(pos),
    KeyBeginSearch::Keyword { start_from, .. } => i64::from(start_from),
    KeyBeginSearch::Unknown => return (0, 0, 0),
  };
  match key.key_find {
    KeyFind::Range { last_key, step, .. } => (base, i64::from(last_key), i64::from(step)),
    // `KeyNum` resolves the first key relative to the begin-search position and
    // the key count is dynamic, so the last key spans the remaining arguments.
    KeyFind::KeyNum {
      first_key, step, ..
    } => (
      base.saturating_add(i64::from(first_key)),
      -1,
      i64::from(step),
    ),
    KeyFind::Unknown => (0, 0, 0),
  }
}

/// Encodes the last warning index names with escaped separators.
///
/// Index names may contain commas, so a bare comma join would be ambiguous.
/// Backslash and comma are escaped, keeping the field unambiguous.
fn encode_warn_name_li(name_li: &[Box<str>]) -> String {
  let mut out = String::new();
  for (idx, name) in name_li.iter().enumerate() {
    if idx > 0 {
      out.push(',');
    }
    for ch in name.chars() {
      if ch == '\\' || ch == ',' {
        out.push('\\');
      }
      out.push(ch);
    }
  }
  out
}

#[cfg(test)]
mod test {
  use super::encode_warn_name_li;

  #[test]
  fn warn_name_li_escapes_separator_and_backslash() {
    let name_li = [
      Box::from("plain"),
      Box::from("with,comma"),
      Box::from("with\\slash"),
    ];
    assert_eq!(
      encode_warn_name_li(&name_li),
      "plain,with\\,comma,with\\\\slash"
    );
    assert_eq!(encode_warn_name_li(&[]), "");
  }
}
