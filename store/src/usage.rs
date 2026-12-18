//! Exact per-row storage ownership records and committed transition capture.
//!
//! Every live user row owns one record beside it under the database head's
//! `O` tag. The record carries the durable billing holder and the encoded row
//! bytes (key plus value). User scans never read that tag and the maintained
//! memory counters skip it. Transitions are captured only after a commit
//! succeeds through a poll-scoped thread-local log installed by the caller.

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::key::{KEYSPACE_HEAD_LEN, version_end, version_start};

/// Tag byte identifying an ownership record inside one database namespace.
pub(crate) const OWNER_TAG: u8 = b'O';
/// Encoded width of one ownership record value.
pub const USAGE_OWNER_VALUE_LEN: usize = 24;

/// Durable holder and encoded logical bytes of one row state.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageOwnerByte {
  /// Billing holder identifier; zero encodes the unassigned holder.
  pub owner: Option<u64>,
  /// Encoded row bytes of the key plus its value.
  pub byte: u64,
}

/// Decoded ownership record of one row.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UsageOwnerRecord {
  /// Durable holder and encoded byte count.
  pub holder: StorageOwnerByte,
  /// Logical database owning the row.
  pub db_id: DatabaseId,
}

/// One committed exact transition of a row's durable holder and byte count.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValkeyStorageTransition {
  /// Org owning the row.
  pub org_id: OrgId,
  /// Logical database owning the row.
  pub db_id: DatabaseId,
  /// Physical row key identifying the logical object.
  pub key: Vec<u8>,
  /// Effective time in Unix milliseconds; zero is filled with the commit time.
  pub at_ms: u64,
  /// Holder and bytes before the committed mutation.
  pub before: Option<StorageOwnerByte>,
  /// Holder and bytes after the committed mutation.
  pub after: Option<StorageOwnerByte>,
}

/// Encoded ownership record value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct OwnerValue {
  owner: U64,
  byte: U64,
  db_id: U64,
}

/// Builds the ownership record key beside one user row key.
#[must_use]
pub fn usage_owner_key(row_key: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(row_key.len().saturating_add(1));
  let split = KEYSPACE_HEAD_LEN.min(row_key.len());
  out.extend_from_slice(&row_key[..split]);
  out.push(OWNER_TAG);
  out.extend_from_slice(&row_key[split..]);
  out
}

/// Recovers the user row key from one ownership record key.
#[must_use]
pub fn usage_owner_row_key(owner_key: &[u8]) -> Option<Vec<u8>> {
  if owner_key.len() <= KEYSPACE_HEAD_LEN || owner_key.get(KEYSPACE_HEAD_LEN) != Some(&OWNER_TAG) {
    return None;
  }
  let mut out = Vec::with_capacity(owner_key.len().saturating_sub(1));
  out.extend_from_slice(&owner_key[..KEYSPACE_HEAD_LEN]);
  out.extend_from_slice(owner_key.get(KEYSPACE_HEAD_LEN + 1..)?);
  Some(out)
}

/// Whether one physical key is an ownership record of its database.
#[inline]
#[must_use]
pub fn is_usage_owner_key(key: &[u8]) -> bool {
  key.len() > KEYSPACE_HEAD_LEN && key.get(KEYSPACE_HEAD_LEN) == Some(&OWNER_TAG)
}

/// Inclusive and exclusive bounds of every ownership record of one version.
#[must_use]
pub(crate) fn usage_owner_version_range(
  org_id: OrgId,
  phys: crate::PhysDb,
  version: u64,
) -> (Vec<u8>, Vec<u8>) {
  (
    usage_owner_key(&version_start(org_id, phys, version)),
    usage_owner_key(&version_end(org_id, phys, version)),
  )
}

/// Inclusive and exclusive bounds of every ownership record of one database.
#[must_use]
pub(crate) fn usage_owner_db_range(org_id: OrgId, phys: crate::PhysDb) -> (Vec<u8>, Vec<u8>) {
  let head = crate::db_prefix(org_id, phys);
  let mut begin = Vec::with_capacity(head.len() + 1);
  begin.extend_from_slice(&head);
  begin.push(OWNER_TAG);
  let mut end = Vec::with_capacity(head.len() + 1);
  end.extend_from_slice(&head);
  end.push(OWNER_TAG + 1);
  (begin, end)
}

/// Encodes one ownership record value.
#[must_use]
pub fn encode_usage_owner(
  holder: StorageOwnerByte,
  db_id: DatabaseId,
) -> [u8; USAGE_OWNER_VALUE_LEN] {
  let value = OwnerValue {
    owner: U64::new(holder.owner.unwrap_or(0)),
    byte: U64::new(holder.byte),
    db_id: U64::new(db_id.get()),
  };
  let mut out = [0_u8; USAGE_OWNER_VALUE_LEN];
  out.copy_from_slice(value.as_bytes());
  out
}

/// Decodes one ownership record value.
#[must_use]
pub fn decode_usage_owner(raw: &[u8]) -> Option<UsageOwnerRecord> {
  let value = OwnerValue::read_from_bytes(raw).ok()?;
  let owner = value.owner.get();
  Some(UsageOwnerRecord {
    holder: StorageOwnerByte {
      owner: (owner != 0).then_some(owner),
      byte: value.byte.get(),
    },
    db_id: DatabaseId::new(value.db_id.get()),
  })
}

thread_local! {
  static ACTIVE_ACTOR: RefCell<Option<Option<u64>>> = const { RefCell::new(None) };
  static ACTIVE_USAGE_LOG: RefCell<Option<ActiveUsageLog>> = const { RefCell::new(None) };
}

/// Thread-local command-scoped transition log.
type ActiveUsageLog = Rc<RefCell<Vec<ValkeyStorageTransition>>>;

/// Current durable actor of the running command, if one was installed.
#[inline]
#[must_use]
pub(crate) fn current_usage_actor() -> Option<u64> {
  ACTIVE_ACTOR.with(|slot| slot.borrow().flatten())
}

/// Restores the outer actor when leaving one future poll.
struct ActorGuard {
  prev: Option<Option<u64>>,
}

impl ActorGuard {
  fn enter(owner: Option<u64>) -> Self {
    let prev = ACTIVE_ACTOR.with(|slot| slot.borrow_mut().replace(owner));
    Self { prev }
  }
}

impl Drop for ActorGuard {
  fn drop(&mut self) {
    ACTIVE_ACTOR.with(|slot| {
      *slot.borrow_mut() = self.prev.take();
    });
  }
}

/// Restores the outer transition log when leaving one future poll.
struct LogGuard {
  prev: Option<Rc<RefCell<Vec<ValkeyStorageTransition>>>>,
}

impl LogGuard {
  fn enter(log: &Rc<RefCell<Vec<ValkeyStorageTransition>>>) -> Self {
    let prev = ACTIVE_USAGE_LOG.with(|slot| slot.borrow_mut().replace(Rc::clone(log)));
    Self { prev }
  }
}

impl Drop for LogGuard {
  fn drop(&mut self) {
    ACTIVE_USAGE_LOG.with(|slot| {
      *slot.borrow_mut() = self.prev.take();
    });
  }
}

/// Creates an empty committed-transition log for one command.
#[must_use]
pub fn storage_usage_log() -> Rc<RefCell<Vec<ValkeyStorageTransition>>> {
  Rc::new(RefCell::new(Vec::new()))
}

/// Whether the running poll has a command-scoped transition log.
#[inline]
#[must_use]
pub(crate) fn has_active_usage_log() -> bool {
  ACTIVE_USAGE_LOG.with(|slot| slot.borrow().is_some())
}

/// Appends one committed transition batch into the active command log.
pub(crate) fn record_storage_transition_li(transition_li: &mut [ValkeyStorageTransition]) -> bool {
  let Some(log) = ACTIVE_USAGE_LOG.with(|slot| slot.borrow().clone()) else {
    return false;
  };
  let mut out = log.borrow_mut();
  for transition in transition_li.iter_mut() {
    if transition.before == transition.after {
      continue;
    }
    // Merge same-time transitions of one object even when other keys were
    // touched in between, so several Lua calls on one key before the script
    // returns stay one final object state.
    if let Some(pos) = out.iter().rposition(|last| {
      last.org_id == transition.org_id
        && last.db_id == transition.db_id
        && last.key == transition.key
        && last.at_ms == transition.at_ms
        && last.after == transition.before
    }) {
      out[pos].after = transition.after;
      if out[pos].before == out[pos].after {
        out.remove(pos);
      }
      continue;
    }
    out.push(transition.clone());
  }
  true
}

/// Future wrapper installing the durable actor and transition log during polls.
pub struct StorageUsageFuture<F> {
  owner: Option<u64>,
  log: Rc<RefCell<Vec<ValkeyStorageTransition>>>,
  inner: Pin<Box<F>>,
}

impl<F: Future> Future for StorageUsageFuture<F> {
  type Output = F::Output;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let _actor = ActorGuard::enter(self.owner);
    let _log = LogGuard::enter(&self.log);
    self.inner.as_mut().poll(cx)
  }
}

/// Wraps `fut` so its store commits attribute rows to `owner` and record
/// exact transitions into `log`.
pub fn track_storage_usage<F: Future>(
  owner: Option<u64>,
  log: Rc<RefCell<Vec<ValkeyStorageTransition>>>,
  fut: F,
) -> StorageUsageFuture<F> {
  StorageUsageFuture {
    owner,
    log,
    inner: Box::pin(fut),
  }
}
