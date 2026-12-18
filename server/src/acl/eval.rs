//! Whole-invocation ACL evaluation with the Valkey DB/CMD/KEY/CHANNEL priority.

use anydb_valkey_proto::{
  AclCatFlags, ChannelFlags, CmdArg, CmdFlags, CommandSpec, DbIdArgs, KeySpecFlags, command_spec,
  command_spec_sub,
};

use super::{
  category::command_category_li,
  policy::AclPolicy,
  selector::{AclSelector, PERM_ALL, PERM_READ, PERM_WRITE},
};
use crate::key_meta::selector_key_deny;

/// Dimension that denied one invocation, ordered by diagnostic priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum DenyReason {
  /// The logical database is outside the selector.
  Db,
  /// The command or subcommand is outside the selector.
  Command,
  /// One key argument is outside the selector.
  Key,
  /// One channel argument is outside the selector.
  Channel,
  /// The session failed authentication; recorded only in the ACL log.
  Auth,
}

impl DenyReason {
  /// Client-visible reason string of the `ACL LOG` entry.
  #[must_use]
  pub(crate) const fn as_str(self) -> &'static str {
    match self {
      Self::Db => "database",
      Self::Command => "command",
      Self::Key => "key",
      Self::Channel => "channel",
      Self::Auth => "auth",
    }
  }
}

/// One denial together with the highest failing argument index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Deny {
  /// Denied dimension.
  pub(crate) reason: DenyReason,
  /// Zero-based argument that caused the denial.
  pub(crate) arg_idx: usize,
}

/// One parsed command invocation shared by every selector check.
struct Invocation<'a, 'b> {
  /// Command name.
  name: &'a [u8],
  /// Subcommand when the command is a container.
  sub: Option<&'a [u8]>,
  /// First argument after the command name.
  first_arg: Option<&'a [u8]>,
  /// Categories of the resolved command or subcommand.
  categories: AclCatFlags,
  /// Static catalogue row of the command.
  spec: Option<&'static CommandSpec>,
  /// Complete argument list including the command name.
  arg_li: &'a [CmdArg<'b>],
  /// Currently selected database.
  db_id: u64,
}

impl AclPolicy {
  /// Evaluates one complete command invocation against every selector.
  ///
  /// The selectors are OR-ed: the invocation is allowed as soon as one selector
  /// allows the command, its keys, its channels and its databases. When every
  /// selector denies, the highest-priority reason wins, and within one reason
  /// the highest failing argument index is reported.
  #[must_use]
  pub(crate) fn check(
    &self,
    name: &[u8],
    sub: Option<&[u8]>,
    arg_li: &[CmdArg<'_>],
    db_id: u64,
  ) -> Option<Deny> {
    let invocation = Invocation {
      name,
      sub,
      first_arg: first_arg_of(arg_li, sub),
      categories: command_category_li(name, sub),
      spec: sub
        .and_then(|sub| command_spec_sub(name, sub))
        .or_else(|| command_spec(name)),
      arg_li,
      db_id,
    };
    let mut worst: Option<Deny> = None;
    for selector in self.selector_li() {
      let deny = selector_deny(selector, &invocation)?;
      if worst.is_none_or(|current| {
        deny.reason > current.reason
          || (deny.reason == current.reason && deny.arg_idx > current.arg_idx)
      }) {
        worst = Some(deny);
      }
    }
    worst
  }
}

/// Evaluates one selector and returns its first or highest-priority denial.
fn selector_deny(selector: &AclSelector, invocation: &Invocation<'_, '_>) -> Option<Deny> {
  if let Some(deny) = db_deny(selector, invocation) {
    return Some(deny);
  }
  // Upstream exempts `CMD_NO_AUTH` commands such as `RESET` from the command
  // bit check while keeping the pre-dispatch authentication gate.
  let no_auth = invocation
    .spec
    .is_some_and(|spec| spec.command_flag.contains(CmdFlags::CMD_NO_AUTH));
  if !no_auth
    && !selector.allows_command(
      invocation.name,
      invocation.sub,
      invocation.categories,
      invocation.first_arg,
    )
  {
    return Some(Deny {
      reason: DenyReason::Command,
      arg_idx: 0,
    });
  }
  if let Some(deny) = key_deny(selector, invocation) {
    return Some(deny);
  }
  if let Some(spec) = invocation.spec
    && let Some(deny) = channel_deny(selector, spec.channel_spec_li, invocation.arg_li)
  {
    return Some(deny);
  }
  None
}

/// Database-level denial of one selector.
fn db_deny(selector: &AclSelector, invocation: &Invocation<'_, '_>) -> Option<Deny> {
  let Some(spec) = invocation.spec else {
    // An unknown command has no declared key spec, so it still follows the
    // database rule of the selected database before dispatch rejects it.
    return (!selector.allows_db(invocation.db_id)).then_some(Deny {
      reason: DenyReason::Db,
      arg_idx: 0,
    });
  };
  let has_keys = spec
    .key_spec_li
    .iter()
    .any(|key| !key.flag.contains(KeySpecFlags::NOT_KEY));
  if let Some(position_li) = db_arg_positions(spec.db_id_arg, invocation.arg_li) {
    for pos in position_li {
      let Some(arg) = invocation.arg_li.get(pos) else {
        continue;
      };
      let Some(target) = parse_db(arg.as_bytes()) else {
        // A malformed database argument is reported by the command handler,
        // not by the ACL layer.
        continue;
      };
      if !selector.allows_db(target) {
        return Some(Deny {
          reason: DenyReason::Db,
          arg_idx: pos,
        });
      }
    }
    if has_keys && !selector.allows_db(invocation.db_id) {
      return Some(Deny {
        reason: DenyReason::Db,
        arg_idx: 0,
      });
    }
    return None;
  }
  if spec.command_flag.contains(CmdFlags::CMD_ALL_DBS) && !selector.allows_all_dbs() {
    return Some(Deny {
      reason: DenyReason::Db,
      arg_idx: 0,
    });
  }
  let restrict = has_keys
    || invocation.categories.contains(AclCatFlags::KEYSPACE)
    || invocation.categories.contains(AclCatFlags::READ)
    || invocation.categories.contains(AclCatFlags::WRITE);
  (restrict && !selector.allows_db(invocation.db_id)).then_some(Deny {
    reason: DenyReason::Db,
    arg_idx: 0,
  })
}

/// Absolute argument positions named by a database-id declaration.
fn db_arg_positions(db_id_arg: DbIdArgs, arg_li: &[CmdArg<'_>]) -> Option<Vec<usize>> {
  match db_id_arg {
    DbIdArgs::None => None,
    DbIdArgs::Position(position_li) => {
      Some(position_li.iter().map(|pos| usize::from(*pos)).collect())
    }
    DbIdArgs::Keyword { keyword, from } => {
      let from = usize::from(from);
      // `COPY` accepts `DB` after `REPLACE`, so every keyword occurrence names
      // a target database and the handler rejects a duplicate.
      let position_li: Vec<usize> = arg_li
        .iter()
        .enumerate()
        .skip(from)
        .filter(|(_, arg)| arg.as_bytes().eq_ignore_ascii_case(keyword))
        .filter_map(|(idx, _)| idx.checked_add(1))
        .collect();
      (!position_li.is_empty()).then_some(position_li)
    }
  }
}

/// Key-level denial of one selector.
///
/// The full key dimension of this selector is evaluated here from the
/// declarative key specs of the command catalogue, including the dynamic
/// `SET` and `BITFIELD` option-stream evaluation, so no caller can stitch a
/// command permission from one selector together with a key permission from
/// another.
fn key_deny(selector: &AclSelector, invocation: &Invocation<'_, '_>) -> Option<Deny> {
  selector_key_deny(
    selector,
    invocation.name,
    invocation.spec,
    invocation.arg_li,
  )
  .map(|arg_idx| Deny {
    reason: DenyReason::Key,
    arg_idx,
  })
}

/// First argument after the command name and its optional subcommand.
fn first_arg_of<'a>(arg_li: &'a [CmdArg<'_>], sub: Option<&[u8]>) -> Option<&'a [u8]> {
  arg_li
    .get(1 + usize::from(sub.is_some()))
    .map(CmdArg::as_bytes)
}

/// Channel-level denial of one selector.
fn channel_deny(
  selector: &AclSelector,
  channel_spec_li: &[anydb_valkey_proto::ChannelSpec],
  arg_li: &[CmdArg<'_>],
) -> Option<Deny> {
  for channel_spec in channel_spec_li {
    let checked = ChannelFlags::PUBLISH.bits() | ChannelFlags::SUBSCRIBE.bits();
    if channel_spec.flag.bits() & checked == 0 {
      continue;
    }
    let start = usize::from(channel_spec.start);
    let end = if channel_spec.count < 0 {
      arg_li.len()
    } else {
      start.saturating_add(usize::try_from(channel_spec.count).unwrap_or_default())
    };
    let is_pattern = channel_spec.flag.contains(ChannelFlags::PATTERN);
    for idx in start..end.min(arg_li.len()) {
      let Some(arg) = arg_li.get(idx) else {
        continue;
      };
      if !selector.allows_channel(arg.as_bytes(), is_pattern) {
        return Some(Deny {
          reason: DenyReason::Channel,
          arg_idx: idx,
        });
      }
    }
  }
  None
}

/// Key permission bits required by one declarative key spec.
///
/// `SET` and `BITFIELD` carry `VARIABLE_FLAGS`, so their required bits come
/// from the option stream instead of the static spec bits. Every other spec
/// derives its bits from the static flags.
pub(crate) fn key_perm(name: &[u8], flag: KeySpecFlags, arg_li: &[CmdArg<'_>]) -> u8 {
  if flag.contains(KeySpecFlags::VARIABLE_FLAGS) {
    if name.eq_ignore_ascii_case(b"SET") {
      return set_key_perm(arg_li);
    }
    if name.eq_ignore_ascii_case(b"BITFIELD") {
      return bitfield_key_perm(arg_li);
    }
  }
  let mut perm = 0;
  if flag.contains(KeySpecFlags::ACCESS) {
    perm |= PERM_READ;
  }
  if flag.contains(KeySpecFlags::INSERT)
    || flag.contains(KeySpecFlags::DELETE)
    || flag.contains(KeySpecFlags::UPDATE)
    || flag.contains(KeySpecFlags::OW)
    || flag.contains(KeySpecFlags::RM)
  {
    perm |= PERM_WRITE;
  }
  // A read-only spec such as `EXISTS` carries no read/write bit, so `0` keeps
  // its literal meaning: any matching key pattern is enough.
  perm
}

/// Required key bits of `SET`, which reads only when its option stream asks
/// for the old value with `GET`.
fn set_key_perm(arg_li: &[CmdArg<'_>]) -> u8 {
  let has_get = arg_li
    .iter()
    .skip(3)
    .any(|arg| arg.as_bytes().eq_ignore_ascii_case(b"GET"));
  if has_get { PERM_ALL } else { PERM_WRITE }
}

/// Required key bits of `BITFIELD`, which stays read-only while every operand
/// is `GET` or `OVERFLOW` and assumes write permission on a write operand or a
/// malformed operand stream.
fn bitfield_key_perm(arg_li: &[CmdArg<'_>]) -> u8 {
  let mut idx = 2_usize;
  while let Some(op) = arg_li.get(idx) {
    let remaining = arg_li.len().saturating_sub(idx.saturating_add(1));
    let raw = op.as_bytes();
    if raw.eq_ignore_ascii_case(b"GET") && remaining >= 2 {
      idx = idx.saturating_add(3);
    } else if (raw.eq_ignore_ascii_case(b"SET") || raw.eq_ignore_ascii_case(b"INCRBY"))
      && remaining >= 3
    {
      return PERM_ALL;
    } else if raw.eq_ignore_ascii_case(b"OVERFLOW") && remaining >= 1 {
      idx = idx.saturating_add(2);
    } else {
      return PERM_ALL;
    }
  }
  PERM_READ
}

/// Parses a strict decimal database index.
fn parse_db(raw: &[u8]) -> Option<u64> {
  if raw.is_empty() {
    return None;
  }
  let mut value = 0_u64;
  for byte in raw {
    if !byte.is_ascii_digit() {
      return None;
    }
    value = value
      .checked_mul(10)
      .and_then(|acc| acc.checked_add(u64::from(byte - b'0')))?;
  }
  Some(value)
}
