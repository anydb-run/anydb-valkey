//! Valkey ACL clauses, selectors, RBAC roles and whole-invocation evaluation.
//!
//! Every permission lives in an [`anydb_org::AclRecord`] of the
//! `<prefix>_sys` control plane or in one `SYS_ORG_ACL_DOC` document. A
//! compiled [`AclPolicy`] answers the hot questions of a session: may the user
//! touch this key, run this command, mention this channel and reach this
//! database.

mod category;
mod command_rule;
mod eval;
mod host;
mod log;
mod pattern_text;
mod policy;
mod selector;

use core::str::from_utf8;

use anydb_base::{OrgId, RoleId, Tso};
pub(crate) use anydb_valkey_proto::AclCatFlags;
pub(crate) use category::{
  category_command_li, category_flag, category_name_li, command_category_li, command_has_sub,
};
pub(crate) use eval::{Deny, DenyReason, key_perm};
pub(crate) use host::canonical_host;
use ihash::{HashMap, HashSet};
pub(crate) use log::{ACL_LOG_MAX_CNT, AclDeny, AclLog};
pub(crate) use policy::hex_lower;
pub use policy::{ACL_FLAG_ALLOW, ACL_FLAG_DB, AclPolicy};
pub(crate) use selector::{AclSelector, PERM_ALL, PERM_READ, PERM_WRITE};

use crate::error::{Error, Result};

/// Merges parenthesized selector arguments spread across several clauses.
///
/// A selector definition may arrive either as one argument or as several
/// arguments with an opening `(` and a closing `)`. Nested parentheses, an
/// orphan closing parenthesis and an unbalanced single argument are rejected
/// before any clause is applied.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for any unbalanced parenthesis.
pub(crate) fn merge_selector_argument_li(clause_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
  let mut merged_li = Vec::with_capacity(clause_li.len());
  let mut open: Option<Vec<u8>> = None;
  for clause in clause_li {
    if let Some(mut selector) = open.take() {
      if !parenthesis_free_clause(clause) && clause.contains(&b'(') {
        return Err(Error::Protocol("nested parenthesis in ACL selector"));
      }
      selector.push(b' ');
      selector.extend_from_slice(clause);
      match clause.iter().position(|byte| *byte == b')') {
        Some(idx) if idx + 1 == clause.len() => merged_li.push(selector),
        Some(_) => return Err(Error::Protocol("unbalanced parenthesis in ACL selector")),
        None => open = Some(selector),
      }
      continue;
    }
    if clause.first() == Some(&b'(') {
      let inner = clause.get(1..).unwrap_or(&[]);
      if inner.contains(&b'(') {
        return Err(Error::Protocol("nested parenthesis in ACL selector"));
      }
      match inner.iter().position(|byte| *byte == b')') {
        Some(idx) if idx + 1 == inner.len() => merged_li.push(clause.clone()),
        Some(_) => return Err(Error::Protocol("unbalanced parenthesis in ACL selector")),
        None => open = Some(clause.clone()),
      }
      continue;
    }
    if !parenthesis_free_clause(clause) && !parenthesis_balanced(clause) {
      return Err(Error::Protocol("unbalanced parenthesis in ACL selector"));
    }
    merged_li.push(clause.clone());
  }
  if open.is_some() {
    return Err(Error::Protocol("unmatched parenthesis in ACL selector"));
  }
  Ok(merged_li)
}

/// Whether one clause carries a credential or pattern payload whose
/// parentheses are data rather than selector syntax.
///
/// A password such as `>p@ss(123` and a key glob such as `~foo(bar*` are valid
/// arguments, so their parenthesis bytes must never be treated as unbalanced
/// selector delimiters.
fn parenthesis_free_clause(clause: &[u8]) -> bool {
  matches!(
    clause.first(),
    Some(b'>' | b'<' | b'#' | b'!' | b'~' | b'%' | b'&')
  )
}

/// Whether one standalone argument carries a balanced parenthesis pair.
fn parenthesis_balanced(clause: &[u8]) -> bool {
  let mut depth = 0_i32;
  for byte in clause {
    match byte {
      b'(' => depth += 1,
      b')' => {
        depth -= 1;
        if depth < 0 {
          return false;
        }
      }
      _ => {}
    }
  }
  depth == 0
}

/// Validates one role name and returns its printable form.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for an empty name, a non-printable byte, a comma,
/// a quote or a backslash.
pub(crate) fn role_name_validate(raw: &[u8]) -> Result<&str> {
  if raw.is_empty() {
    return Err(Error::Protocol("ACL role name cannot be empty"));
  }
  for byte in raw {
    if !(0x21..=0x7e).contains(byte) || matches!(byte, b',' | b'"' | b'\'' | b'\\') {
      return Err(Error::Protocol("invalid ACL role name"));
    }
  }
  from_utf8(raw).map_err(|_| Error::Protocol("invalid ACL role name"))
}

/// Consolidated ACL invalidation state of one server core.
///
/// The dirty set, the reconnect generation, the per-org scan baselines and
/// the per-user commit watermarks all describe the same cache. Keeping them in
/// one cell makes an update observable as a single borrow and removes the six
/// independent `Rc` fragments the listener and CDC handle used to clone.
#[derive(Default)]
pub(crate) struct AclSyncState {
  /// Orgs whose runtime ACL documents changed and need a reload.
  pub(crate) dirty: HashSet<OrgId>,
  /// Generation bumped by every feed reconnect.
  pub(crate) resync_gen: u64,
  /// Last global ACL generation each org loaded from the control plane.
  pub(crate) synced_gen: HashMap<OrgId, u64>,
  /// Monotonic ACL snapshot TSO of the last post-reconnect reload per org.
  pub(crate) resync_tso: HashMap<OrgId, u64>,
  /// Latest ACL commit TSO of each org.
  pub(crate) change_tso: HashMap<OrgId, u64>,
  /// Latest ACL commit TSO of each authenticated user.
  user_change_tso: HashMap<OrgId, HashMap<Box<str>, u64>>,
  /// Latest org-plane commit TSO of each login role.
  role_change_tso: HashMap<(OrgId, RoleId), u64>,
  /// Latest committed organization revocation TSO observed by this core.
  revoke_committed_tso: HashMap<OrgId, u64>,
  /// Latest committed organization revocation whose local sessions were disconnected.
  revoke_disconnected_tso: HashMap<OrgId, u64>,
}

/// Locally observed delivery state of one organization revocation.
///
/// `committed_ts` is the latest revocation committed in the change stream or
/// local directory write. `disconnected_ts` is the latest revocation whose
/// stale local sessions have been aborted. `complete` stays false while a feed
/// reconnect gap has not been re-confirmed for the organization.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RevokeStatus {
  /// Organization the status describes.
  pub org_id: OrgId,
  /// Latest committed revocation timestamp observed by this core.
  pub committed_ts: Tso,
  /// Latest revocation whose stale local sessions have been disconnected.
  pub disconnected_ts: Tso,
  /// Whether every observed revocation is disconnected and re-confirmed.
  pub complete: bool,
}

impl AclSyncState {
  pub(crate) fn resync_required(&self, org: OrgId) -> bool {
    self.synced_gen.get(&org).copied().unwrap_or(0) < self.resync_gen
  }

  /// Check both credential changes and the baseline after a feed reconnect.
  pub(crate) fn login_change_tso(&self, org: OrgId, user: &str) -> Option<u64> {
    self
      .user_change_tso
      .get(&org)
      .and_then(|by_user| by_user.get(user))
      .copied()
      .max(self.resync_tso.get(&org).copied())
  }

  /// Advances the login-role change watermark.
  pub(crate) fn advance_role(&mut self, org: OrgId, role_id: RoleId, tso: u64) {
    let slot = self.role_change_tso.entry((org, role_id)).or_insert(0);
    *slot = (*slot).max(tso);
  }

  /// Latest change TSO of one login role.
  pub(crate) fn role_change_tso(&self, org: OrgId, role_id: RoleId) -> Option<u64> {
    self.role_change_tso.get(&(org, role_id)).copied()
  }

  /// Local writes and out-of-order CDC events share one monotonic watermark.
  pub(crate) fn advance_user(&mut self, org: OrgId, user: &str, tso: u64) {
    let by_user = self.user_change_tso.entry(org).or_default();
    if let Some(slot) = by_user.get_mut(user) {
      *slot = (*slot).max(tso);
    } else {
      by_user.insert(Box::from(user), tso);
    }
  }

  /// Records the latest committed organization revocation observed by this core.
  pub(crate) fn record_revoke_committed(&mut self, org: OrgId, tso: u64) {
    let slot = self.revoke_committed_tso.entry(org).or_insert(0);
    *slot = (*slot).max(tso);
  }

  /// Records the latest revocation whose stale sessions were disconnected.
  pub(crate) fn record_revoke_disconnected(&mut self, org: OrgId, tso: u64) {
    let slot = self.revoke_disconnected_tso.entry(org).or_insert(0);
    *slot = (*slot).max(tso);
  }

  /// Snapshots the revocation delivery status of one organization.
  pub(crate) fn revoke_status(&self, org: OrgId) -> RevokeStatus {
    let committed = self.revoke_committed_tso.get(&org).copied().unwrap_or(0);
    let disconnected = self.revoke_disconnected_tso.get(&org).copied().unwrap_or(0);
    // A revocation only stops being stale once its org has re-confirmed the
    // current feed generation. Until then a gap may hide a newer commit.
    let complete = !self.resync_required(org) && disconnected >= committed;
    RevokeStatus {
      org_id: org,
      committed_ts: Tso::new(committed),
      disconnected_ts: Tso::new(disconnected),
      complete,
    }
  }
}
