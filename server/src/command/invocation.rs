use super::*;

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Evaluates the unified ACL check of one invocation.
  ///
  /// Returns `true` after writing the denial, so the caller stops before any
  /// handler or queue mutation. The check is skipped for an unauthenticated
  /// session and for the two login commands, both flagged by the route table.
  pub(super) fn check_invocation(
    &self,
    session: &ValkeySession,
    name: &[u8],
    route: Option<CmdRoute>,
    list: &CmdArgLi<'_>,
    out: &mut LocalBufMut,
  ) -> Result<bool> {
    let is_login = route.is_some_and(|route| route.flag.contains(RouteFlag::LOG_IN));
    if session.identity.is_none() || is_login {
      return Ok(false);
    }
    let sub = sub_of(name, route, list);
    if route.is_some_and(|row| row.flag.contains(RouteFlag::MANAGEMENT))
      && session.database_id().is_some()
      && directory_denied(name, sub)
    {
      self.acl_log_record(session, DenyReason::Command, name);
      put_deny_reply(out, name, DenyReason::Command)?;
      return Ok(true);
    }
    // A command queued behind an earlier `SELECT` is evaluated against the
    // database the transaction has reached, not the one still selected on the
    // wire. `EXEC` replay clears `in_multi`, so it uses the replayed database.
    let db_id = if session.in_multi {
      session.transaction_db_id.unwrap_or(session.db_id)
    } else {
      session.db_id
    };
    let Some(deny) = session.policy.check(name, sub, list.arg_li(), db_id.get()) else {
      return Ok(false);
    };
    let object = deny_object(name, sub, deny, list.arg_li());
    self.acl_log_record(session, deny.reason, object);
    put_deny_reply(out, name, deny.reason)?;
    Ok(true)
  }
}
/// Lowercase command text shown by `CLIENT INFO`, including its subcommand.
///
/// A routed plain command borrows its static lowercase form, so the hot path
/// allocates nothing. Only a container with a subcommand argument folds both
/// parts into a fresh string.
pub(super) fn current_command(
  name: &[u8],
  route: Option<CmdRoute>,
  list: Option<&CmdArgLi<'_>>,
) -> Option<LocalHipStr<'static>> {
  let Some(text) = route_text(name) else {
    // An unrouted name (a Lua command or an unknown one) keeps the folded
    // runtime form; the display is best effort for those.
    return Some(LocalHipStr::from(
      String::from_utf8_lossy(name).to_ascii_lowercase(),
    ));
  };
  let sub_of_list = list.and_then(|list| {
    route
      .is_some_and(|route| route.flag.contains(RouteFlag::CONTAINER))
      .then(|| list.rest().first())
      .flatten()
  });
  match sub_of_list {
    Some(sub) => {
      let mut joined = String::from(text);
      joined.push('|');
      joined.push_str(&String::from_utf8_lossy(sub.as_bytes()).to_ascii_lowercase());
      Some(LocalHipStr::from(joined))
    }
    None => Some(LocalHipStr::from_static(text)),
  }
}

/// Classifies how a pause window gates one invocation.
///
/// Returns `None` when the invocation must bypass the pause check, either
/// because it is an unblockable management command, belongs to a replica
/// link, or fails command lookup or arity and must report its error at once.
/// Otherwise returns whether a `WRITE` pause suffices to hold it back.
pub(super) fn pause_block_kind(session: &ValkeySession, arg_li: &[Vec<u8>]) -> Option<bool> {
  let (name, args) = arg_li.split_first()?;
  let name = name.as_slice();
  if name.eq_ignore_ascii_case(b"CLIENT")
    && args
      .first()
      .is_some_and(|sub| sub.eq_ignore_ascii_case(b"PAUSE") || sub.eq_ignore_ascii_case(b"UNPAUSE"))
  {
    return None;
  }
  if session.repl_link.is_some() {
    return None;
  }
  let spec = invocation_spec(name, args)?;
  if !spec.accepts_arg_cnt(arg_li.len()) {
    return None;
  }
  if name.eq_ignore_ascii_case(b"EXEC") {
    let tx_write = session.txn.queue_li.iter().any(|owned| {
      owned
        .split_first()
        .is_some_and(|(cmd, cmd_arg)| may_replicate(cmd.as_slice(), cmd_arg))
    });
    return Some(tx_write);
  }
  Some(may_replicate(name, args))
}

/// Whether one invocation is a write or may-replicate command.
fn may_replicate(name: &[u8], args: &[Vec<u8>]) -> bool {
  invocation_spec(name, args).is_some_and(|spec| {
    spec.command_flag.contains(CmdFlags::CMD_WRITE)
      || spec.command_flag.contains(CmdFlags::CMD_MAY_REPLICATE)
      || spec.acl_cat.contains(AclCatFlags::WRITE)
  }) || replica_deny_cmd(name, args)
}

/// Whether `name` does not read or mutate an org logical database.
///
/// `FLUSHALL` is deliberately absent: it spans every database of an org, so
/// the caller has to require [`AclPolicy::allows_all_dbs`] explicitly. Routed
/// names resolve the flag from the perfect hash; the two unrouted Lua control
/// commands keep their explicit compares on this cold path.
pub(crate) fn is_db_independent_cmd(name: &[u8]) -> bool {
  resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::DB_FREE))
    || name.eq_ignore_ascii_case(b"FUNCTION")
    || name.eq_ignore_ascii_case(b"SCRIPT")
}

/// Object recorded in `ACL LOG` and rendered in the denial message.
///
/// A command denial names the full command (`CONFIG|GET`), while a database
/// denial without a concrete argument index also falls back to the full name,
/// matching the upstream log object.
pub(crate) fn deny_object<'a>(
  name: &'a [u8],
  sub: Option<&[u8]>,
  deny: Deny,
  arg_li: &'a [CmdArg<'a>],
) -> &'a [u8] {
  let full_name = || {
    sub
      .and_then(|sub| command_spec_sub(name, sub))
      .map_or(name, |spec| spec.name)
  };
  if deny.reason == DenyReason::Command || (deny.reason == DenyReason::Db && deny.arg_idx == 0) {
    return full_name();
  }
  arg_li
    .get(deny.arg_idx)
    .map_or_else(full_name, CmdArg::as_bytes)
}

/// Subcommand used by the ACL rule of one invocation.
///
/// The route table decides whether `name` is a container, so every path (main
/// dispatch, `MULTI` queue, Lua and `ACL DRYRUN`) resolves a subcommand with
/// the same rule; an unrouted name falls back to the static catalogue.
pub(super) fn sub_of<'a>(
  name: &[u8],
  route: Option<CmdRoute>,
  list: &'a CmdArgLi<'a>,
) -> Option<&'a [u8]> {
  let has_sub = route.is_some_and(|route| route.flag.contains(RouteFlag::CONTAINER))
    || (route.is_none() && command_has_sub(name));
  if has_sub {
    list.rest().first().map(CmdArg::as_bytes)
  } else {
    None
  }
}

/// Writes the error of one malformed `SELECT` argument.
///
/// A value that is not an integer at all is reported as an integer error,
/// while a well-formed negative or out-of-range index is handled separately as
/// `DB index is out of range`.
pub(crate) fn put_select_parse_error(out: &mut LocalBufMut, err: &ProtoError) -> Result<()> {
  if matches!(err, ProtoError::Integer) {
    put_err_msg(out, b"value is not an integer or out of range")?;
  } else {
    put_parse_error(out, b"SELECT", err)?;
  }
  Ok(())
}

/// Writes the wrong-arity error of one command.
pub(crate) fn put_arity_error(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  put_parse_error(out, name, &ProtoError::Arity)?;
  Ok(())
}

// A database owner has no authority over the listener or the org ACL.
fn directory_denied(name: &[u8], sub: Option<&[u8]>) -> bool {
  if name.eq_ignore_ascii_case(b"ACL") {
    return !sub.is_some_and(|sub| sub.eq_ignore_ascii_case(b"WHOAMI"));
  }
  if name.eq_ignore_ascii_case(b"CLIENT") {
    return !sub.is_some_and(|sub| {
      [
        b"ID".as_slice(),
        b"GETNAME",
        b"SETNAME",
        b"SETINFO",
        b"TRACKING",
        b"TRACKINGINFO",
        b"CACHING",
        b"GETREDIR",
      ]
      .iter()
      .any(|allowed| sub.eq_ignore_ascii_case(allowed))
    });
  }
  true
}
