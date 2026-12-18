//! `ACL SETUSER` and `ACL SETROLE` clause application.

use anydb_base::AuthCredential;
use anydb_org::{ConnLeaseStore, OrgLoader};
use hipstr::LocalHipStr;

use super::{AclRoleRecord, AclUserRecord, ValkeyAuth, sha256};
use crate::{
  acl::{AclPolicy, merge_selector_argument_li, role_name_validate},
  error::{Error, Result},
};

/// Applies one merged user clause sequence to `record`.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for a malformed clause, an unknown role or an
/// invalid password hash.
pub(crate) fn apply_user_clause_li<L: OrgLoader, S: ConnLeaseStore>(
  auth: &ValkeyAuth<L, S>,
  org_name: &str,
  record: &mut AclUserRecord,
  clause_li: &[Vec<u8>],
) -> Result<()> {
  for clause in merge_selector_argument_li(clause_li)? {
    if clause.eq_ignore_ascii_case(b"on") {
      record.enabled = true;
    } else if clause.eq_ignore_ascii_case(b"off") {
      record.enabled = false;
    } else if clause.eq_ignore_ascii_case(b"nopass") {
      record.nopass = true;
      record.pass_reset = false;
      record.verifier_li.clear();
    } else if clause.eq_ignore_ascii_case(b"resetpass") {
      record.nopass = false;
      record.pass_reset = true;
      record.verifier_li.clear();
    } else if clause.eq_ignore_ascii_case(b"reset") {
      record.enabled = false;
      record.nopass = false;
      record.pass_reset = true;
      record.verifier_li.clear();
      record.role_name_li.clear();
      record.policy = AclPolicy::restrictive();
    } else if clause.eq_ignore_ascii_case(b"resetroles") {
      record.role_name_li.clear();
    } else if let Some(spec) = strip_ascii_prefix_ignore_case(&clause, b"role=") {
      record.role_name_li = resolve_role_li(auth, org_name, spec)?;
    } else if let Some(password) = clause.strip_prefix(b">") {
      add_verifier(record, AuthCredential::ValkeySha256(sha256(password)));
    } else if let Some(password) = clause.strip_prefix(b"<") {
      remove_verifier(record, &AuthCredential::ValkeySha256(sha256(password)))?;
    } else if let Some(digest) = clause.strip_prefix(b"#") {
      add_verifier(record, AuthCredential::ValkeySha256(parse_hash(digest)?));
    } else if let Some(digest) = clause.strip_prefix(b"!") {
      remove_verifier(record, &AuthCredential::ValkeySha256(parse_hash(digest)?))?;
    } else {
      record.policy.apply_clause(&clause)?;
    }
  }
  Ok(())
}

/// Applies one merged role clause sequence to `record`.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for a user-only clause, a malformed selector or
/// an unknown selector clause.
pub(crate) fn apply_role_clause_li(
  record: &mut AclRoleRecord,
  clause_li: &[Vec<u8>],
) -> Result<()> {
  for clause in merge_selector_argument_li(clause_li)? {
    if is_user_only_clause(&clause) {
      return Err(Error::Protocol("user-only clause in ACL role"));
    }
    record.policy.apply_clause(&clause)?;
  }
  Ok(())
}

/// Whether one clause may only be applied to a user, never to a role.
fn is_user_only_clause(clause: &[u8]) -> bool {
  if clause.eq_ignore_ascii_case(b"on")
    || clause.eq_ignore_ascii_case(b"off")
    || clause.eq_ignore_ascii_case(b"nopass")
    || clause.eq_ignore_ascii_case(b"resetpass")
    || clause.eq_ignore_ascii_case(b"reset")
    || clause.eq_ignore_ascii_case(b"resetroles")
  {
    return true;
  }
  matches!(clause.first(), Some(&b'>' | &b'<' | &b'#' | &b'!'))
    || clause.starts_with_ignore_ascii_case(b"role=")
    || clause.starts_with_ignore_ascii_case(b"host:")
    || clause.starts_with_ignore_ascii_case(b"!host:")
}

/// Adds one verifier unless it is already present.
fn add_verifier(record: &mut AclUserRecord, verifier: AuthCredential) {
  record.nopass = false;
  record.pass_reset = false;
  if !record.verifier_li.contains(&verifier) {
    record.verifier_li.push(verifier);
  }
}

/// Removes one verifier, rejecting an unknown password.
fn remove_verifier(record: &mut AclUserRecord, verifier: &AuthCredential) -> Result<()> {
  let Some(idx) = record
    .verifier_li
    .iter()
    .position(|current| current == verifier)
  else {
    return Err(Error::Protocol("ACL password does not exist"));
  };
  record.verifier_li.remove(idx);
  Ok(())
}

/// Resolves a comma-separated role list, rejecting unknown or empty names.
fn resolve_role_li<L: OrgLoader, S: ConnLeaseStore>(
  auth: &ValkeyAuth<L, S>,
  org_name: &str,
  spec: &[u8],
) -> Result<Vec<LocalHipStr<'static>>> {
  if spec.is_empty() || spec.first() == Some(&b',') || spec.last() == Some(&b',') {
    return Err(Error::Protocol("invalid ACL role list"));
  }
  let mut role_name_li = Vec::new();
  for name in spec.split(|byte| *byte == b',') {
    let name = role_name_validate(name)?;
    if auth.role(org_name, name).is_none() {
      return Err(Error::Protocol("unknown ACL role"));
    }
    if !role_name_li
      .iter()
      .any(|current: &LocalHipStr<'static>| current.as_str() == name)
    {
      role_name_li.push(LocalHipStr::from(name.to_owned()));
    }
  }
  Ok(role_name_li)
}

/// Parses one exactly 64-character lowercase hexadecimal password hash.
pub(crate) fn parse_hash(raw: &[u8]) -> Result<[u8; 32]> {
  if raw.len() != 64 {
    return Err(Error::Protocol(
      "ACL password hash must be 64 hex characters",
    ));
  }
  let mut out = [0_u8; 32];
  for (idx, pair) in raw.as_chunks::<2>().0.iter().enumerate() {
    let high = hex_digit(pair.first().copied())?;
    let low = hex_digit(pair.last().copied())?;
    out[idx] = (high << 4) | low;
  }
  Ok(out)
}

/// Decodes one lowercase hexadecimal digit.
fn hex_digit(raw: Option<u8>) -> Result<u8> {
  match raw {
    Some(byte @ b'0'..=b'9') => Ok(byte - b'0'),
    Some(byte @ b'a'..=b'f') => Ok(byte - b'a' + 10),
    _ => Err(Error::Protocol("ACL password hash must be lowercase hex")),
  }
}

/// Strips a leading ASCII prefix case-insensitively.
fn strip_ascii_prefix_ignore_case<'a>(raw: &'a [u8], prefix: &[u8]) -> Option<&'a [u8]> {
  let head = raw.get(..prefix.len())?;
  if head.eq_ignore_ascii_case(prefix) {
    Some(raw.get(prefix.len()..).unwrap_or(&[]))
  } else {
    None
  }
}

/// Case-insensitive `starts_with` for one byte slice.
trait StartsWithIgnoreCase {
  /// Whether the slice starts with `prefix`.
  fn starts_with_ignore_ascii_case(&self, prefix: &[u8]) -> bool;
}

impl StartsWithIgnoreCase for [u8] {
  fn starts_with_ignore_ascii_case(&self, prefix: &[u8]) -> bool {
    self
      .get(..prefix.len())
      .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
  }
}
