//! Bounded ACL denial log shared by the `ACL LOG` subcommand.

use std::collections::VecDeque;

use anydb_base::{OrgId, now_ms};

use super::eval::DenyReason;

/// Maximum retained denial entries of one org.
pub(crate) const ACL_LOG_MAX_CNT: usize = 128;
/// Maximum retained denial entries across every org of one core.
pub(crate) const ACL_LOG_TOTAL_CNT: usize = 512;

/// One aggregated ACL denial entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AclLogEntry {
  /// Org owning the denying session.
  pub(crate) org_id: OrgId,
  /// Strictly increasing entry identifier.
  pub(crate) entry_id: u64,
  /// Number of identical denials aggregated into this entry.
  pub(crate) count: u64,
  /// Denied dimension.
  pub(crate) reason: DenyReason,
  /// Invocation context: `toplevel`, `multi`, `lua` or `script`.
  pub(crate) context: &'static str,
  /// Command or key that was denied.
  pub(crate) object: Vec<u8>,
  /// Authenticated user name, or `default` before login.
  pub(crate) username: String,
  /// Time of the most recent identical denial.
  pub(crate) last_ms: u64,
  /// Time the entry was first recorded.
  pub(crate) created_ms: u64,
  /// Wire client identifier of the denying session.
  pub(crate) client_id: u64,
}

/// One denial observed by the ACL log.
pub(crate) struct AclDeny<'a> {
  /// Org owning the denying session.
  pub(crate) org_id: OrgId,
  /// Denied dimension.
  pub(crate) reason: DenyReason,
  /// Invocation context: `toplevel`, `multi`, `lua` or `script`.
  pub(crate) context: &'static str,
  /// Command or key that was denied.
  pub(crate) object: &'a [u8],
  /// Authenticated user name, or `default` before login.
  pub(crate) username: &'a str,
  /// Wire client identifier of the denying session.
  pub(crate) client_id: u64,
}

/// Bounded denial ring.
///
/// The queue keeps the newest-first order through constant-time front
/// operations instead of shifting every entry on each insert.
#[derive(Debug, Default)]
pub(crate) struct AclLog {
  entry_li: VecDeque<AclLogEntry>,
  next_id: u64,
}

impl AclLog {
  /// Records one denial, aggregating an identical recent entry.
  pub(crate) fn record(&mut self, deny: AclDeny<'_>) {
    let AclDeny {
      org_id,
      reason,
      context,
      object,
      username,
      client_id,
    } = deny;
    let now = now_ms();
    let matched = self.entry_li.iter().position(|entry| {
      entry.org_id == org_id
        && entry.reason == reason
        && entry.context == context
        && entry.object == object
        && entry.username == username
    });
    if let Some(idx) = matched
      && let Some(mut entry) = self.entry_li.remove(idx)
    {
      // An aggregated hit is the most recent event, so it moves to the head
      // exactly like a fresh entry and the log stays newest-first.
      entry.count = entry.count.saturating_add(1);
      entry.last_ms = now;
      entry.client_id = client_id;
      self.entry_li.push_front(entry);
      return;
    }
    let org_cnt = self
      .entry_li
      .iter()
      .filter(|entry| entry.org_id == org_id)
      .count();
    if org_cnt >= ACL_LOG_MAX_CNT
      && let Some(pos) = self
        .entry_li
        .iter()
        .rposition(|entry| entry.org_id == org_id)
    {
      self.entry_li.remove(pos);
    }
    self.next_id = self.next_id.saturating_add(1);
    self.entry_li.push_front(AclLogEntry {
      org_id,
      entry_id: self.next_id,
      count: 1,
      reason,
      context,
      object: object.to_vec(),
      username: username.to_owned(),
      last_ms: now,
      created_ms: now,
      client_id,
    });
    self.entry_li.truncate(ACL_LOG_TOTAL_CNT);
  }

  /// Drops every retained entry of one org.
  pub(crate) fn reset(&mut self, org_id: OrgId) {
    self.entry_li.retain(|entry| entry.org_id != org_id);
  }

  /// Entries of one org newest first, limited to `count`.
  pub(crate) fn entry_li(&self, count: usize, org_id: OrgId) -> impl Iterator<Item = &AclLogEntry> {
    self
      .entry_li
      .iter()
      .filter(move |entry| entry.org_id == org_id)
      .take(count)
  }
}
