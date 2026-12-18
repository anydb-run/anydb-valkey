//! Per-core registry of active Valkey sessions and their kill handles.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  time::Duration,
};
use std::collections::VecDeque;

use anydb_base::{OrgId, RoleId, Tso, UserId};
use hio::{
  Either, select,
  sync::{AbortSource, AbortToken, Notify},
  time::{now_ms, sleep},
};
use hipstr::LocalHipStr;
use ihash::HashMap;

use crate::session::ValkeySession;

/// Number of broadcast kill signals one core remembers as already applied.
const KILL_SIGNAL_SEEN_MAX: usize = 256;

/// Live connection identity and kill handle tracked per worker core.
pub(crate) struct ActiveSession {
  /// Real organization used for authorization, revocation and billing.
  pub(crate) org_id: OrgId,
  /// Data scope of the selected named database, used by tracking redirects.
  pub(crate) data_scope: OrgId,
  pub(crate) org_name: LocalHipStr<'static>,
  pub(crate) user: LocalHipStr<'static>,
  pub(crate) role_id: RoleId,
  pub(crate) user_id: Option<UserId>,
  /// Snapshot TSO of the ACL scan that produced this session's policy.
  pub(crate) acl_sync_tso: Tso,
  /// Candidate org and snapshot of an in-flight reauthentication.
  ///
  /// A revocation that arrives while `AUTH` awaits its connection lease must
  /// spare a login whose snapshot already covers the revocation, while a
  /// failed authentication never advances the committed session watermark.
  pending_login: Option<(OrgId, Tso)>,
  pub(crate) abort: AbortSource,
}

/// Scope of an active `CLIENT PAUSE` window.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum PauseMode {
  /// No pause is active.
  #[default]
  None,
  /// Only write commands are held back.
  Write,
  /// Every command except `CLIENT UNPAUSE` is held back.
  All,
}

/// Outcome of waiting for a `CLIENT PAUSE` window to release a command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PauseWait {
  /// The caller may execute its command.
  Ready,
  /// The statement timeout elapsed while the pause was still active.
  TimedOut,
  /// The connection or listener was aborted during the wait.
  Canceled,
}

/// Active pause window of one worker core.
#[derive(Default)]
struct PauseWindow {
  mode: PauseMode,
  /// Runtime monotonic deadline in milliseconds, zero when idle.
  deadline_ms: u64,
}

/// Per-core active session registry used by `CLIENT KILL` and `CLIENT PAUSE`.
///
/// The table also owns the connection sequence of its reactor. Every listener
/// sharing one table (plaintext and TLS of the same core) allocates from the
/// same sequence, so their wire `client_id` values never collide.
#[derive(Default)]
pub struct ActiveSessionTable {
  session: RefCell<HashMap<u64, ActiveSession>>,
  seq: Cell<u64>,
  /// Pause window shared by every listener of this worker core.
  pause: RefCell<PauseWindow>,
  /// Whether a pause window may still be active, checked on the command path.
  pause_active: Cell<bool>,
  /// Wake signal broadcast when a pause is lifted.
  pause_wake: Notify,
  /// Origin identifiers of broadcast kills already applied by this core.
  ///
  /// A reconnected CDC feed may redeliver an old row; replaying it after a new
  /// login of the same user would tear down a session the operator never
  /// targeted, so the origin is remembered for a bounded window. The queue
  /// evicts from the front in constant time instead of shifting the tail.
  kill_seen: RefCell<VecDeque<[u8; 16]>>,
}

impl ActiveSessionTable {
  /// Creates an empty session registry.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Allocates the next strictly increasing connection sequence of this core.
  ///
  /// The counter starts at one, so zero stays reserved as the invalid wire id.
  #[inline]
  pub fn next_seq(&self) -> u64 {
    let seq = self.seq.get().wrapping_add(1).max(1);
    self.seq.set(seq);
    seq
  }

  /// Registers one active connection's kill handle.
  pub(crate) fn register(&self, session: &ValkeySession, abort: AbortSource) {
    let (org_name, user) = active_identity(session);
    let role_id = session
      .identity
      .as_ref()
      .map_or(RoleId::new(0), |id| id.role_id);
    let user_id = session.identity.as_ref().and_then(|id| id.user_id);
    self.session.borrow_mut().insert(
      session.client_id,
      ActiveSession {
        org_id: session.org_id(),
        data_scope: session.data_scope(),
        org_name,
        user,
        role_id,
        user_id,
        acl_sync_tso: active_acl_sync_tso(session),
        pending_login: None,
        abort,
      },
    );
  }

  /// Marks a candidate login of one active connection while `AUTH` awaits.
  ///
  /// A revocation only spares the connection when the pending snapshot already
  /// covers the revocation timestamp of the same organization.
  pub(crate) fn set_pending_login(&self, client_id: u64, org_id: OrgId, tso: Tso) {
    if let Some(entry) = self.session.borrow_mut().get_mut(&client_id) {
      entry.pending_login = Some((org_id, tso));
    }
  }

  /// Drops an in-flight login marker after a failed reauthentication.
  pub(crate) fn clear_pending_login(&self, client_id: u64) {
    if let Some(entry) = self.session.borrow_mut().get_mut(&client_id) {
      entry.pending_login = None;
    }
  }

  /// Refreshes tracked org/user metadata after `AUTH` or `HELLO AUTH`.
  pub(crate) fn sync(&self, session: &ValkeySession) {
    if let Some(entry) = self.session.borrow_mut().get_mut(&session.client_id) {
      let (org_name, user) = active_identity(session);
      entry.org_id = session.org_id();
      entry.data_scope = session.data_scope();
      entry.org_name = org_name;
      entry.user = user;
      entry.role_id = session
        .identity
        .as_ref()
        .map_or(RoleId::new(0), |id| id.role_id);
      entry.user_id = session.identity.as_ref().and_then(|id| id.user_id);
      entry.acl_sync_tso = active_acl_sync_tso(session);
      entry.pending_login = None;
    }
  }

  /// Whether one data scope holds an active connection with `client_id`.
  #[must_use]
  pub(crate) fn has_scope_client(&self, data_scope: OrgId, client_id: u64) -> bool {
    self
      .session
      .borrow()
      .get(&client_id)
      .is_some_and(|entry| entry.data_scope == data_scope)
  }

  /// Removes one closed or parked connection from active tracking.
  pub(crate) fn remove(&self, client_id: u64) {
    self.session.borrow_mut().remove(&client_id);
  }

  /// Kills one active connection by wire `client_id` inside `org_id`.
  ///
  /// The org must match the registered session, so a forged or colliding
  /// identifier from another org can never abort this connection even if it
  /// reaches the owning core.
  pub(crate) fn kill_by_id(&self, org_id: OrgId, client_id: u64) -> u64 {
    let mut map = self.session.borrow_mut();
    let matches = map
      .get(&client_id)
      .is_some_and(|entry| entry.org_id == org_id);
    if !matches {
      return 0;
    }
    if let Some(entry) = map.remove(&client_id) {
      entry.abort.abort();
      1
    } else {
      0
    }
  }

  /// Kills every active connection in `org_name` authenticated as `user`.
  pub(crate) fn kill_by_user(
    &self,
    org_name: &str,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id
        && entry.org_name.as_str() == org_name
        && entry.user.as_str() == user
      {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Kills every active connection of `org_id` authenticated as `user`.
  pub(crate) fn kill_user_in_org(
    &self,
    org_id: OrgId,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id && entry.org_id == org_id && entry.user.as_str() == user {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Applies one broadcast user kill exactly once per origin signal.
  pub(crate) fn kill_user_once(
    &self,
    origin: [u8; 16],
    org_id: OrgId,
    user: &str,
    skip_client_id: Option<u64>,
  ) -> u64 {
    {
      let mut seen = self.kill_seen.borrow_mut();
      if seen.contains(&origin) {
        return 0;
      }
      if seen.len() >= KILL_SIGNAL_SEEN_MAX {
        seen.pop_front();
      }
      seen.push_back(origin);
    }
    self.kill_user_in_org(org_id, user, skip_client_id)
  }

  /// Kills the active connections of one org whose ACL snapshot predates
  /// `commit_tso`.
  ///
  /// A session that synced its ACL after the commit already carries the new
  /// document, so an in-flight CDC notification for that commit must not
  /// disconnect it.
  pub(crate) fn kill_stale_in_org(
    &self,
    org_id: OrgId,
    user: Option<&str>,
    commit_tso: Tso,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id
        && entry.org_id == org_id
        && user.is_none_or(|name| entry.user.as_str() == name)
        && entry.acl_sync_tso < commit_tso
        && entry
          .pending_login
          .is_none_or(|(pending_org, pending_ts)| pending_org != org_id || pending_ts < commit_tso)
      {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Kills every active connection of one org bound to `user_id`.
  pub(crate) fn kill_user_id_in_org(
    &self,
    org_id: OrgId,
    user_id: UserId,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id && entry.org_id == org_id && entry.user_id == Some(user_id) {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Kills every active connection of one org authenticated as one role.
  pub(crate) fn kill_role_in_org(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    skip_client_id: Option<u64>,
  ) -> u64 {
    let mut map = self.session.borrow_mut();
    let mut killed = 0_u64;
    map.retain(|&id, entry| {
      if Some(id) != skip_client_id && entry.org_id == org_id && entry.role_id == role_id {
        entry.abort.abort();
        killed = killed.saturating_add(1);
        false
      } else {
        true
      }
    });
    killed
  }

  /// Whether a `CLIENT PAUSE` window may still be active on this core.
  #[inline]
  pub(crate) fn has_pause(&self) -> bool {
    self.pause_active.get()
  }

  /// Installs or extends the per-core `CLIENT PAUSE` window.
  ///
  /// A newer pause never shortens the active deadline and never relaxes an
  /// active mode, matching the upstream merge of `CLIENT PAUSE` requests.
  pub(crate) fn pause(&self, timeout_ms: u64, all: bool) {
    let now = now_ms();
    let end = now.saturating_add(timeout_ms);
    let requested = if all {
      PauseMode::All
    } else {
      PauseMode::Write
    };
    let mut window = self.pause.borrow_mut();
    let active = window.mode != PauseMode::None && now < window.deadline_ms;
    let (mode, deadline) = if active {
      let mode = if window.mode == PauseMode::All || requested == PauseMode::All {
        PauseMode::All
      } else {
        PauseMode::Write
      };
      (mode, window.deadline_ms.max(end))
    } else {
      (requested, end)
    };
    if deadline <= now {
      window.mode = PauseMode::None;
      window.deadline_ms = 0;
      self.pause_active.set(false);
    } else {
      window.mode = mode;
      window.deadline_ms = deadline;
      self.pause_active.set(true);
    }
  }

  /// Lifts the pause window and releases every waiting command.
  pub(crate) fn unpause(&self) {
    let wake = {
      let mut window = self.pause.borrow_mut();
      let wake = window.mode != PauseMode::None && self.pause_active.get();
      window.mode = PauseMode::None;
      window.deadline_ms = 0;
      wake
    };
    self.pause_active.set(false);
    if wake {
      self.pause_wake.notify_waiter_li();
    }
  }

  /// Waits until the pause window releases this command.
  ///
  /// `timeout_ms` is the statement budget of the invocation; zero means no
  /// budget. Every waiter arms only its own timer against the runtime wheel,
  /// so there is no global pause timer or polling loop.
  pub(crate) async fn await_pause<F: Future<Output = ()>>(
    &self,
    need_write: bool,
    timeout_ms: u64,
    abort: &AbortToken,
    mut stop: Pin<&mut F>,
  ) -> PauseWait {
    let stmt_end = (timeout_ms > 0).then(|| now_ms().saturating_add(timeout_ms));
    loop {
      let now = now_ms();
      let wait_end = {
        let mut window = self.pause.borrow_mut();
        if window.mode == PauseMode::None || now >= window.deadline_ms {
          window.mode = PauseMode::None;
          window.deadline_ms = 0;
          self.pause_active.set(false);
          return PauseWait::Ready;
        }
        if window.mode == PauseMode::Write && !need_write {
          return PauseWait::Ready;
        }
        match stmt_end {
          Some(stmt_end) if now >= stmt_end => return PauseWait::TimedOut,
          Some(stmt_end) => window.deadline_ms.min(stmt_end),
          None => window.deadline_ms,
        }
      };
      let remaining_ms = wait_end.saturating_sub(now).max(1);
      let wake = self.pause_wake.notified();
      let timer = sleep(Duration::from_millis(remaining_ms));
      match select(select(stop.as_mut(), abort.aborted()), select(wake, timer)).await {
        Either::Left(_) => return PauseWait::Canceled,
        Either::Right(_) => {}
      }
    }
  }

  /// Number of live connections tracked on this core.
  #[must_use]
  pub fn len(&self) -> usize {
    self.session.borrow().len()
  }

  /// Whether no connection is tracked on this core.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.session.borrow().is_empty()
  }
}

/// Resolves whenever either listener shutdown or session kill triggers.
pub(crate) async fn await_either_abort(abort: &AbortToken, kill: &AbortToken) {
  let _ = select(abort.aborted(), kill.aborted()).await;
}

/// ACL watermark of one session, zero before its identity org synced.
fn active_acl_sync_tso(session: &ValkeySession) -> Tso {
  let org_id = session.org_id();
  session
    .acl_sync
    .watermark
    .filter(|(synced_org, _)| *synced_org == org_id)
    .map_or(Tso::ZERO, |(_, tso)| tso)
}

fn active_identity(session: &ValkeySession) -> (LocalHipStr<'static>, LocalHipStr<'static>) {
  match &session.identity {
    Some(id) => (id.org_name.clone(), id.role_name.clone()),
    None => (LocalHipStr::from(""), LocalHipStr::from("")),
  }
}
