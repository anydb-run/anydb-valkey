//! Reply helpers and strict arity table of the `ACL` subcommands.

use core::str::from_utf8;

use anydb_valkey_proto::{SubArg, put_array_len, put_bulk, put_err_msg};
use getrandom::fill as fill_random;
use hio_buf::LocalBufMut;
use sha2::{Digest, Sha256};

use crate::{
  acl::{AclPolicy, DenyReason, category_command_li, category_flag, category_name_li, hex_lower},
  command_acl::sanitize_reply_text,
  error::Result,
};

/// Largest `ACL GENPASS` size in bits.
const GENPASS_MAX_BIT: u64 = 4_096;
/// Default `ACL GENPASS` size in bits.
const GENPASS_DEFAULT_BIT: i64 = 256;

/// Whether one `ACL` subcommand accepts the supplied argument count.
///
/// The bounds mirror `acl.c:3739-4283`: a create/delete form needs at least one
/// name, a single-target query rejects every extra argument and a no-argument
/// form stays strictly empty.
pub(crate) fn acl_arity_ok(sub: &[u8], arg_cnt: usize) -> bool {
  if sub.eq_ignore_ascii_case(b"SETUSER")
    || sub.eq_ignore_ascii_case(b"SETROLE")
    || sub.eq_ignore_ascii_case(b"DELUSER")
    || sub.eq_ignore_ascii_case(b"DELROLE")
  {
    // The create forms accept a name with no rule, while the delete forms need
    // at least one name.
    return arg_cnt >= 1;
  }
  if sub.eq_ignore_ascii_case(b"DRYRUN") {
    return arg_cnt >= 2;
  }
  if sub.eq_ignore_ascii_case(b"GETUSER") || sub.eq_ignore_ascii_case(b"GETROLE") {
    return arg_cnt == 1;
  }
  if sub.eq_ignore_ascii_case(b"CAT")
    || sub.eq_ignore_ascii_case(b"GENPASS")
    || sub.eq_ignore_ascii_case(b"LOG")
  {
    return arg_cnt <= 1;
  }
  arg_cnt == 0
}

/// Writes the upstream unknown-subcommand or wrong-arity message.
pub(crate) fn put_subcommand_syntax_error(out: &mut LocalBufMut, sub: &[u8]) -> Result<()> {
  let sub = sanitize_reply_text(sub);
  let mut msg = Vec::with_capacity(sub.len() + 72);
  msg.extend_from_slice(b"Unknown subcommand or wrong number of arguments for '");
  msg.extend_from_slice(&sub);
  msg.extend_from_slice(b"'. Try ACL HELP.");
  put_err_msg(out, &msg)?;
  Ok(())
}

pub(crate) fn acl_cat(arg: SubArg<'_>, out: &mut LocalBufMut) -> Result<()> {
  match arg.arg_li.first() {
    Some(category_arg) => {
      let Some(flag) = category_flag(category_arg.as_bytes()) else {
        put_err_msg(out, b"unknown command category")?;
        return Ok(());
      };
      let command_li: Vec<&str> = category_command_li(flag).collect();
      put_array_len(out, Some(command_li.len()))?;
      for command in command_li {
        put_bulk(out, Some(command.as_bytes()))?;
      }
    }
    None => {
      let name_li: Vec<&str> = category_name_li().collect();
      put_array_len(out, Some(name_li.len()))?;
      for name in name_li {
        put_bulk(out, Some(name.as_bytes()))?;
      }
    }
  }
  Ok(())
}

pub(crate) fn acl_genpass(arg: SubArg<'_>, out: &mut LocalBufMut) -> Result<()> {
  let bits = match arg.arg_li.first() {
    Some(raw) => match parse_i64(raw.as_bytes()) {
      Some(bits) => bits,
      None => {
        put_err_msg(out, b"value is not an integer or out of range")?;
        return Ok(());
      }
    },
    None => GENPASS_DEFAULT_BIT,
  };
  if bits <= 0 || u64::try_from(bits).unwrap_or_default() > GENPASS_MAX_BIT {
    put_err_msg(
      out,
      b"ACL GENPASS argument must be the number of bits for the output password, a positive number up to 4096",
    )?;
    return Ok(());
  }
  let chars = usize::try_from(bits).unwrap_or_default().div_ceil(4);
  let byte_cnt = chars.div_ceil(2);
  let mut raw = vec![0_u8; byte_cnt];
  if fill_random(&mut raw).is_err() {
    put_err_msg(out, b"The crypto provider could not supply random bytes")?;
    return Ok(());
  }
  let pass = hex_lower(&raw);
  put_bulk(
    out,
    Some(pass.get(..chars).unwrap_or(pass.as_str()).as_bytes()),
  )?;
  Ok(())
}

pub(crate) fn acl_help(out: &mut LocalBufMut) -> Result<()> {
  const HELP_LI: [&str; 18] = [
    "CAT [<category>]",
    "DELUSER <username> [<username> ...]",
    "DIGEST",
    "DRYRUN <username> <command> [<arg> ...]",
    "GETUSER <username>",
    "GENPASS [<bits>]",
    "SETROLE <rolename> <rule> [<rule> ...]",
    "DELROLE <rolename> [<rolename> ...]",
    "GETROLE <rolename>",
    "ROLES",
    "LIST",
    "LOAD",
    "LOG [<count> | RESET]",
    "SAVE",
    "SETUSER <username> <rule> [<rule> ...]",
    "USERS",
    "WHOAMI",
    "HELP",
  ];
  put_array_len(out, Some(HELP_LI.len()))?;
  for line in HELP_LI {
    put_bulk(out, Some(line.as_bytes()))?;
  }
  Ok(())
}

pub(crate) fn digest_add(digest: &mut [u8; 32], keyword: &[u8], name: &str, line: String) {
  let mut hasher = Sha256::new();
  hasher.update(keyword);
  hasher.update(name.as_bytes());
  hasher.update(b" ");
  hasher.update(line.as_bytes());
  let entry = hasher.finalize();
  for (slot, byte) in digest.iter_mut().zip(entry.iter()) {
    *slot ^= byte;
  }
}

/// Writes the upstream `Command '<name>' not found` error.
pub(crate) fn put_command_not_found(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  let name = sanitize_reply_text(name);
  let mut msg = Vec::with_capacity(name.len() + 24);
  msg.extend_from_slice(b"Command '");
  msg.extend_from_slice(&name);
  msg.extend_from_slice(b"' not found");
  put_err_msg(out, &msg)?;
  Ok(())
}

/// Builds the verbose `ACL DRYRUN` denial text of one user.
///
/// The wording follows `getAclErrorMessage` with `verbose = 1`, so a client
/// receives the same sentence as the upstream server.
pub(crate) fn dryrun_deny_message(
  reason: DenyReason,
  user: &str,
  full_name: &[u8],
  object: &[u8],
) -> Vec<u8> {
  let user = user.as_bytes();
  let mut msg = Vec::new();
  msg.extend_from_slice(b"User ");
  msg.extend_from_slice(user);
  match reason {
    DenyReason::Command | DenyReason::Auth => {
      msg.extend_from_slice(b" has no permissions to run the '");
      msg.extend_from_slice(full_name);
      msg.extend_from_slice(b"' command");
    }
    DenyReason::Key => {
      msg.extend_from_slice(b" has no permissions to access the '");
      msg.extend_from_slice(object);
      msg.extend_from_slice(b"' key");
    }
    DenyReason::Channel => {
      msg.extend_from_slice(b" has no permissions to access the '");
      msg.extend_from_slice(object);
      msg.extend_from_slice(b"' channel");
    }
    DenyReason::Db => {
      msg.extend_from_slice(b" has no permissions to access database ");
      msg.extend_from_slice(object);
    }
  }
  msg
}

/// Database field of `GETUSER`/`GETROLE`: `alldbs`, `db=...` or empty.
pub(crate) fn db_field_of(policy: &AclPolicy) -> String {
  match policy.db_clause() {
    None => String::from("alldbs"),
    Some(clause) if clause == "resetdbs" => String::new(),
    Some(clause) => clause,
  }
}

pub(crate) fn parse_i64(raw: &[u8]) -> Option<i64> {
  from_utf8(raw).ok()?.parse().ok()
}

pub(crate) fn protocol_text(raw: &[u8], max: usize) -> Option<&str> {
  if raw.is_empty() || raw.len() > max {
    return None;
  }
  if raw.iter().any(|byte| *byte < 0x21 || *byte > 0x7e) {
    return None;
  }
  from_utf8(raw).ok()
}
