//! `SLOWLOG GET|LEN|RESET` over one per-core ring buffer.
//!
//! The active loop measures every command and records the ones that exceed
//! [`SLOWLOG_THRESHOLD_US`]. The ring has a fixed capacity, so a hot key can
//! never grow this core's memory, and no entry ever crosses a core or node
//! boundary.

use core::str::from_utf8;
use std::{collections::VecDeque, net::SocketAddr};

use anydb_admin_proto::DB_CREATE;
use anydb_base::OrgId;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{CmdArg, put_array_len, put_bulk, put_err_msg, put_integer, put_ok};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  cmd_table::{RouteFlag, resolve},
  command::SessionControl,
  error::Result,
  login_reply::clamp_i64,
  server::ValkeyServer,
  session::ValkeySession,
};

/// Default ring capacity of one org on one worker core.
pub const SLOWLOG_CAP: usize = 128;
/// Hard cap of the whole slow-log ring of one worker core.
pub const SLOWLOG_TOTAL_CAP: usize = 512;
/// Default execution time that marks one command as slow, in microseconds.
pub const SLOWLOG_THRESHOLD_US: u64 = 10_000;
/// Largest argument count retained by one entry.
pub const SLOWLOG_ARG_MAX_CNT: usize = 32;
/// Largest argument payload retained by one entry.
pub const SLOWLOG_ARG_MAX_BYTE: usize = 128;
/// Default number of entries returned by `SLOWLOG GET`.
pub const SLOWLOG_GET_DEFAULT_CNT: usize = 10;

/// One recorded slow command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SlowEntry {
  /// Org owning the issuing session.
  pub org_id: OrgId,
  /// Monotonic entry identifier.
  pub id: u64,
  /// Unix time at which the command finished, in seconds.
  pub timestamp_sec: u64,
  /// Unix sub-second part at which the command finished, in microseconds.
  pub timestamp_usec: u32,
  /// Measured execution time in microseconds.
  pub duration_us: u64,
  /// Command name and trimmed arguments.
  pub arg_li: Vec<Vec<u8>>,
  /// Peer address of the issuing connection.
  pub client_addr: Option<SocketAddr>,
  /// Client name of the issuing connection.
  pub client_name: String,
}

/// Fixed-capacity ring of slow commands of one worker core.
#[derive(Debug)]
pub(crate) struct SlowLog {
  entry_li: VecDeque<SlowEntry>,
  next_id: u64,
}

impl SlowLog {
  /// Builds an empty ring.
  pub(crate) fn new() -> Self {
    Self {
      entry_li: VecDeque::with_capacity(SLOWLOG_CAP),
      next_id: 0,
    }
  }

  /// Records one command that exceeded the threshold.
  pub(crate) fn record(
    &mut self,
    session: &ValkeySession,
    arg_li: &[CmdArg<'_>],
    duration_us: u64,
  ) {
    let org_id = session.data_scope();
    let Some(entry) = slow_entry(self.next_id, org_id, session, arg_li, duration_us) else {
      return;
    };
    self.next_id = self.next_id.saturating_add(1);
    // Keep one org below its own bound so a single hot org cannot evict
    // the retained entries of every other org.
    let org_cnt = self
      .entry_li
      .iter()
      .filter(|held| held.org_id == org_id)
      .count();
    if org_cnt >= SLOWLOG_CAP
      && let Some(pos) = self.entry_li.iter().position(|held| held.org_id == org_id)
    {
      self.entry_li.remove(pos);
    }
    if self.entry_li.len() >= SLOWLOG_TOTAL_CAP {
      self.entry_li.pop_front();
    }
    self.entry_li.push_back(entry);
  }

  /// Number of entries recorded for one org.
  #[inline]
  pub(crate) fn len(&self, org_id: OrgId) -> usize {
    self
      .entry_li
      .iter()
      .filter(|entry| entry.org_id == org_id)
      .count()
  }

  /// Newest entries of one org first, limited to `cnt`.
  pub(crate) fn get(&self, cnt: usize, org_id: OrgId) -> impl Iterator<Item = &SlowEntry> {
    self
      .entry_li
      .iter()
      .rev()
      .filter(move |entry| entry.org_id == org_id)
      .take(cnt)
  }

  /// Drops every entry recorded for one org.
  pub(crate) fn reset(&mut self, org_id: OrgId) {
    self.entry_li.retain(|entry| entry.org_id != org_id);
  }
}

/// Builds one entry from the command that just finished.
fn slow_entry(
  id: u64,
  org_id: OrgId,
  session: &ValkeySession,
  arg_li: &[CmdArg<'_>],
  duration_us: u64,
) -> Option<SlowEntry> {
  // The executor-cached wall clock with a system fallback, so a direct call
  // outside a reactor never panics on a missing executor.
  let now_us = u64::try_from(anydb_base::now_us()).unwrap_or(u64::MAX);
  let mut kept = Vec::with_capacity(arg_li.len().min(SLOWLOG_ARG_MAX_CNT));
  for arg in arg_li.iter().take(SLOWLOG_ARG_MAX_CNT) {
    let raw = arg.as_bytes();
    let end = raw.len().min(SLOWLOG_ARG_MAX_BYTE);
    kept.push(raw[..end].to_vec());
  }
  Some(SlowEntry {
    org_id,
    id,
    timestamp_sec: now_us / 1_000_000,
    timestamp_usec: u32::try_from(now_us % 1_000_000).unwrap_or(0),
    duration_us,
    arg_li: kept,
    client_addr: session.peer,
    client_name: session
      .client_name
      .as_ref()
      .map_or_else(String::new, |name| name.as_str().to_owned()),
  })
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Records one command in the per-core slow-log ring.
  ///
  /// The frame arrives as owned bytes; the borrowed view is built only when an
  /// entry is actually recorded.
  pub fn slowlog_record(&self, session: &ValkeySession, arg_li: &[Vec<u8>], duration_us: u64) {
    if duration_us < SLOWLOG_THRESHOLD_US {
      return;
    }
    if arg_li.first().is_some_and(|name| {
      name.eq_ignore_ascii_case(DB_CREATE.as_bytes())
        || resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::LOG_IN))
    }) {
      return;
    }
    // The borrowed view is materialized only for an entry that is recorded.
    let view: Vec<CmdArg<'_>> = arg_li
      .iter()
      .map(|raw| CmdArg::Borrowed(raw.as_slice()))
      .collect();
    self
      .slowlog
      .borrow_mut()
      .record(session, &view, duration_us);
  }

  /// Serves `SLOWLOG GET|LEN|RESET`.
  pub(crate) fn cmd_slowlog(
    &self,
    session: &ValkeySession,
    arg_li: &[CmdArg<'_>],
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let org_id = session.data_scope();
    let Some(sub) = arg_li.first().map(CmdArg::as_bytes) else {
      put_err_msg(out, b"wrong number of arguments for 'slowlog' command")?;
      return Ok(SessionControl::Continue);
    };
    if sub.eq_ignore_ascii_case(b"LEN") {
      if arg_li.len() != 1 {
        put_err_msg(out, b"wrong number of arguments for 'slowlog|len' command")?;
        return Ok(SessionControl::Continue);
      }
      let len = self.slowlog.borrow().len(org_id);
      put_integer(out, i64::try_from(len).unwrap_or(i64::MAX))?;
      return Ok(SessionControl::Continue);
    }
    if sub.eq_ignore_ascii_case(b"RESET") {
      if arg_li.len() != 1 {
        put_err_msg(
          out,
          b"wrong number of arguments for 'slowlog|reset' command",
        )?;
        return Ok(SessionControl::Continue);
      }
      self.slowlog.borrow_mut().reset(org_id);
      put_ok(out)?;
      return Ok(SessionControl::Continue);
    }
    if !sub.eq_ignore_ascii_case(b"GET") {
      put_err_msg(
        out,
        b"unknown subcommand or wrong number of arguments for 'slowlog'",
      )?;
      return Ok(SessionControl::Continue);
    }
    let cnt = match arg_li.get(1).map(CmdArg::as_bytes) {
      None => SLOWLOG_GET_DEFAULT_CNT,
      Some(raw) => match parse_get_cnt(raw) {
        Some(cnt) => cnt,
        None => {
          put_err_msg(out, b"value is not an integer or out of range")?;
          return Ok(SessionControl::Continue);
        }
      },
    };
    let log = self.slowlog.borrow();
    put_array_len(out, Some(cnt.min(log.len(org_id))))?;
    for entry in log.get(cnt, org_id) {
      put_array_len(out, Some(6))?;
      put_integer(out, clamp_i64(entry.id))?;
      put_integer(out, clamp_i64(entry.timestamp_sec))?;
      put_integer(out, clamp_i64(entry.duration_us))?;
      put_array_len(out, Some(entry.arg_li.len()))?;
      for arg in &entry.arg_li {
        put_bulk(out, Some(arg))?;
      }
      match entry.client_addr {
        Some(addr) => put_bulk(out, Some(addr.to_string().as_bytes()))?,
        None => put_bulk(out, Some(b""))?,
      }
      put_bulk(out, Some(entry.client_name.as_bytes()))?;
    }
    Ok(SessionControl::Continue)
  }
}

/// Parses one `SLOWLOG GET` count; `-1` means every entry.
fn parse_get_cnt(raw: &[u8]) -> Option<usize> {
  let text = from_utf8(raw).ok()?;
  let value = text.parse::<i64>().ok()?;
  if value < -1 {
    return None;
  }
  if value == -1 {
    return Some(SLOWLOG_CAP);
  }
  usize::try_from(value).ok()
}
