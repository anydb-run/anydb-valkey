//! Per-command write commit timestamp capture scoped to one polled future.

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};

thread_local! {
  static ACTIVE_WRITE_LOG: RefCell<Option<Rc<WriteCommitLog>>> = const { RefCell::new(None) };
}

/// Committed `(org, database, commit_ts)` record of one write transaction.
pub type WriteCommitEntry = (OrgId, DatabaseId, u64);

/// Committed write timestamps observed while polling one foreground write.
#[derive(Debug, Default)]
pub struct WriteCommitLog {
  entry_li: RefCell<Vec<WriteCommitEntry>>,
}

impl WriteCommitLog {
  /// Builds an empty write-commit log.
  #[must_use]
  pub fn new() -> Rc<Self> {
    Rc::new(Self::default())
  }

  /// Appends one committed `(org_id, db_id, commit_ts)` entry.
  pub fn record(&self, org_id: OrgId, db_id: DatabaseId, commit_ts: u64) {
    if commit_ts == 0 {
      return;
    }
    self.entry_li.borrow_mut().push((org_id, db_id, commit_ts));
  }

  /// Clears any entries captured during a retried attempt.
  pub fn clear(&self) {
    self.entry_li.borrow_mut().clear();
  }

  /// Drains every captured `(org_id, db_id, commit_ts)` entry.
  #[must_use]
  pub fn take(&self) -> Vec<WriteCommitEntry> {
    self.entry_li.borrow_mut().drain(..).collect()
  }
}

/// Records one committed write into the currently polled command log, if any.
pub(crate) fn record_write_commit(org_id: OrgId, db_id: DatabaseId, commit_ts: u64) {
  if commit_ts == 0 {
    return;
  }
  ACTIVE_WRITE_LOG.with(|slot| {
    if let Some(log) = slot.borrow().as_ref() {
      log.record(org_id, db_id, commit_ts);
    }
  });
}

/// Restores the outer active write log when a single poll returns or unwinds.
struct WriteCommitGuard {
  prev: Option<Rc<WriteCommitLog>>,
}

impl WriteCommitGuard {
  /// Installs `log` as the active thread-local write sink for the duration of one poll.
  fn enter(log: &Rc<WriteCommitLog>) -> Self {
    let prev = ACTIVE_WRITE_LOG.with(|slot| slot.borrow_mut().replace(Rc::clone(log)));
    Self { prev }
  }
}

impl Drop for WriteCommitGuard {
  fn drop(&mut self) {
    let prev = self.prev.take();
    ACTIVE_WRITE_LOG.with(|slot| {
      *slot.borrow_mut() = prev;
    });
  }
}

/// Future wrapper that routes committed write timestamps to one command's [`WriteCommitLog`].
pub struct WriteCommitFuture<F> {
  log: Rc<WriteCommitLog>,
  inner: Pin<Box<F>>,
}

impl<F: Future> Future for WriteCommitFuture<F> {
  type Output = F::Output;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let _guard = WriteCommitGuard::enter(&self.log);
    self.inner.as_mut().poll(cx)
  }
}

/// Wraps `fut` so write commits executed during its polls are recorded into `log`.
pub fn track_write_commit<F: Future>(log: Rc<WriteCommitLog>, fut: F) -> WriteCommitFuture<F> {
  WriteCommitFuture {
    log,
    inner: Box::pin(fut),
  }
}
