//! Redis protocol catalogue shared by the Valkey dispatcher and management clients.
use core::str::from_utf8;

use itoa::Buffer;

pub mod bill;
pub mod group;
pub mod usage;

pub const ORG_ENSURE: &str = "ANYDB.ORG.ENSURE";
pub const ORG_STOP: &str = "ANYDB.ORG.STOP";
pub const ORG_RESUME: &str = "ANYDB.ORG.RESUME";
pub const ORG_GET: &str = "ANYDB.ORG.GET";
pub const DB_CREATE: &str = "ANYDB.DB.CREATE";
pub const DB_GET: &str = "ANYDB.DB.GET";
pub const DB_GRANT: &str = "ANYDB.DB.GRANT";
pub const DB_REVOKE: &str = "ANYDB.DB.REVOKE";
pub const USER_CREATE: &str = "ANYDB.USER.CREATE";
pub const USER_BIND: &str = "ANYDB.USER.BIND";
pub const USER_ROTATE: &str = "ANYDB.USER.ROTATE";
pub const USER_STOP: &str = "ANYDB.USER.STOP";
pub const USER_RESUME: &str = "ANYDB.USER.RESUME";
pub const GROUP_ADD: &str = "ANYDB.GROUP.ADD";
pub const GROUP_REMOVE: &str = "ANYDB.GROUP.REMOVE";
pub const USAGE_GAP_RECOVER: &str = "ANYDB.USAGE.GAP.RECOVER";

/// Read/write nature of one management command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdminEffect {
  /// Does not modify directory or engine state.
  Read,
  /// Mutates directory state and is rejected on a replica.
  Write,
}

/// Directory operations served on the management listener.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DirectoryOp {
  /// Idempotently bind an organization source to a binding id.
  OrgEnsure,
  /// Stop access to one bound organization.
  OrgStop,
  /// Resume access to one bound organization.
  OrgResume,
  /// Read the nullable organization id bound to one source and binding.
  OrgGet,
  /// Create a database and its default user from one request ticket.
  DbCreate,
  /// Read one nullable published database creation receipt.
  DbGet,
}

/// Organization user and database grant operations served on the management listener.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UserDirectoryOp {
  /// Create one organization user record.
  UserCreate,
  /// Bind one existing login role to an existing user id.
  UserBind,
  /// Rotate the credential of one login role.
  UserRotate,
  /// Disable one user without touching its organization row.
  UserStop,
  /// Re-enable one previously disabled user.
  UserResume,
  /// Grant one user admission to one database.
  DbGrant,
  /// Revoke one database admission grant.
  DbRevoke,
}

/// Organization-visible CPU group membership operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GroupOp {
  /// Select one authorized group for one database user.
  Add,
  /// Clear one group selection, including after an organization grant was revoked.
  Remove,
}

/// Privileged usage recovery operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UsageGapOp {
  /// Reconciles one interrupted usage source from verified original evidence.
  Recover,
}

/// Operation identity used for exhaustive dispatch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdminOp {
  /// Platform and database directory operation.
  Directory(DirectoryOp),
  /// Organization user and grant directory operation.
  User(UserDirectoryOp),
  /// CPU group membership operation.
  Group(GroupOp),
  /// Privileged usage recovery operation.
  UsageGap(UsageGapOp),
}

/// One management command definition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdminCommand {
  /// Wire command name.
  pub name: &'static str,
  /// Operation identity.
  pub op: AdminOp,
  /// Read/write nature.
  pub effect: AdminEffect,
}

/// Every management command, one definition per wire name.
pub const ADMIN_COMMAND_LI: [AdminCommand; 16] = [
  AdminCommand {
    name: ORG_ENSURE,
    op: AdminOp::Directory(DirectoryOp::OrgEnsure),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: ORG_STOP,
    op: AdminOp::Directory(DirectoryOp::OrgStop),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: ORG_RESUME,
    op: AdminOp::Directory(DirectoryOp::OrgResume),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: ORG_GET,
    op: AdminOp::Directory(DirectoryOp::OrgGet),
    effect: AdminEffect::Read,
  },
  AdminCommand {
    name: DB_CREATE,
    op: AdminOp::Directory(DirectoryOp::DbCreate),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: DB_GET,
    op: AdminOp::Directory(DirectoryOp::DbGet),
    effect: AdminEffect::Read,
  },
  AdminCommand {
    name: USER_CREATE,
    op: AdminOp::User(UserDirectoryOp::UserCreate),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: USER_BIND,
    op: AdminOp::User(UserDirectoryOp::UserBind),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: USER_ROTATE,
    op: AdminOp::User(UserDirectoryOp::UserRotate),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: USER_STOP,
    op: AdminOp::User(UserDirectoryOp::UserStop),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: USER_RESUME,
    op: AdminOp::User(UserDirectoryOp::UserResume),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: DB_GRANT,
    op: AdminOp::User(UserDirectoryOp::DbGrant),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: DB_REVOKE,
    op: AdminOp::User(UserDirectoryOp::DbRevoke),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: GROUP_ADD,
    op: AdminOp::Group(GroupOp::Add),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: GROUP_REMOVE,
    op: AdminOp::Group(GroupOp::Remove),
    effect: AdminEffect::Write,
  },
  AdminCommand {
    name: USAGE_GAP_RECOVER,
    op: AdminOp::UsageGap(UsageGapOp::Recover),
    effect: AdminEffect::Write,
  },
];

/// Parses one canonical unsigned 64-bit decimal without leading zeros or signs.
#[must_use]
pub fn parse_u64(raw: &[u8]) -> Option<u64> {
  if raw.is_empty() || raw.len() > 20 || !raw.iter().all(u8::is_ascii_digit) {
    return None;
  }
  if raw.len() > 1 && raw[0] == b'0' {
    return None;
  }
  from_utf8(raw).ok()?.parse().ok()
}

/// Parses one canonical positive unsigned 64-bit decimal.
#[must_use]
pub fn parse_nonzero_u64(raw: &[u8]) -> Option<u64> {
  parse_u64(raw).filter(|&value| value != 0)
}

/// Parses one canonical positive unsigned 32-bit decimal.
#[must_use]
pub fn parse_nonzero_u32(raw: &[u8]) -> Option<u32> {
  parse_nonzero_u64(raw).and_then(|value| u32::try_from(value).ok())
}

/// Resolves one management command name case-insensitively.
#[must_use]
pub fn admin_command(name: &[u8]) -> Option<&'static AdminCommand> {
  ADMIN_COMMAND_LI
    .iter()
    .find(|command| command.name.as_bytes().eq_ignore_ascii_case(name))
}

/// Billing hashes are shared by native lookups and standard Valkey clients.
pub fn usage_key(org: u64, month: u32, user: Option<u64>) -> Option<String> {
  if !(100001..=999912).contains(&month) || !(1..=12).contains(&(month % 100)) {
    return None;
  }
  let mut org_buf = Buffer::new();
  let mut month_buf = Buffer::new();
  let mut user_buf = Buffer::new();
  let (tag, uid) = match user {
    Some(id) => (":user:", user_buf.format(id)),
    None => ("", ""),
  };
  Some(
    [
      "usage:",
      org_buf.format(org),
      ":",
      month_buf.format(month),
      tag,
      uid,
    ]
    .concat(),
  )
}
