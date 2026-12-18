//! Shared transaction, expiry-queue and write-context primitives.

use core::mem;

use anydb_kv::{KvClient, TiKvTxn};
use ihash::HashMap;

use crate::{DbMapEntry, ValkeyMeta, gc::DB_MAP_LEASE_TSO, store::View};

/// Largest set of distinct expired containers held for the next drain.
pub const DEFERRED_EXPIRE_MAX: usize = 1_024;

/// User key and metadata of one expired container.
pub type ExpiredEntry = (Vec<u8>, ValkeyMeta);
/// Expired containers discovered by one read.
pub type ExpiredLi = Vec<ExpiredEntry>;
/// Metadata slots and their expired containers.
pub type MetaLoad = (Vec<Option<ValkeyMeta>>, ExpiredLi);

/// Lease a writer holds between validating the database map and its commit.
///
/// [`crate::ValkeyStore::fence_db_map`] re-reads the `SYS_VALKEY_DB_MAP` row
/// of the bound logical database at a fresh leader timestamp before the write
/// commits. That read doubles as the lease acquisition: the writer keeps the
/// right to land its rows in [`Self::entry`] until
/// [`Self::valid_until_ts`]. A rotation that retires the physical database
/// enqueues its whole-database GC task with the start TSO of its own
/// transaction, and the drain releases the range one
/// [`crate::gc::DB_MAP_LEASE_TSO`] window after that stamp, so every writer
/// that validated the old entry and commits inside its lease lands before the
/// destroy runs, while a writer that reads the new entry aborts with
/// [`crate::Error::DbEpochMismatch`]. Holding the commit inside the window is
/// a premise of the fence rather than something enforced here; `r4f2a` binds
/// it through [`Self::covers`]. The struct is the reusable seam `r4f2a`
/// consumes for engines that stage cross-database writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DbMapLease {
  /// Logical database whose map row the holder validated.
  pub logical_db_id: u64,
  /// Validated physical binding of that logical database.
  pub entry: DbMapEntry,
  /// Full TSO of the leader read that validated the entry.
  pub acquired_ts: u64,
}

impl DbMapLease {
  /// Last TSO this lease still fences its entry.
  ///
  /// A commit at or before this timestamp may land in `entry`; a rotation
  /// observed after `acquired_ts` invalidates the lease instead.
  #[inline]
  #[must_use]
  pub fn valid_until_ts(&self) -> u64 {
    self.acquired_ts.saturating_add(DB_MAP_LEASE_TSO)
  }

  /// Whether this lease still names the binding a commit would target.
  ///
  /// `commit_ts` is the timestamp the fenced write would commit at; a
  /// rotation that moved the map row after `acquired_ts` fails the entry
  /// comparison and the caller must re-resolve and restage. A commit stamp
  /// earlier than `acquired_ts` means the fence was not acquired before the
  /// write landed, so the lease never covered that write either.
  #[inline]
  #[must_use]
  pub fn covers(&self, logical_db_id: u64, entry: DbMapEntry, commit_ts: u64) -> bool {
    self.logical_db_id == logical_db_id
      && self.entry.db_epoch == entry.db_epoch
      && self.entry.phys.org_gen() == entry.phys.org_gen()
      && self.entry.phys.space() == entry.phys.space()
      && self.entry.phys.id() == entry.phys.id()
      && commit_ts >= self.acquired_ts
      && commit_ts <= self.valid_until_ts()
  }
}

/// Deduplicated and bounded queue of containers awaiting background expiry.
#[derive(Debug, Default)]
pub(crate) struct DeferredExpire {
  pub(crate) entry_by_key: HashMap<Vec<u8>, ValkeyMeta>,
  /// Expired entries dropped because the queue reached [`DEFERRED_EXPIRE_MAX`].
  ///
  /// A dropped entry stays expired in the store and is rediscovered by the
  /// next foreground read, so this counter marks that rediscovery is pending.
  pub(crate) overflow_cnt: u64,
}

impl DeferredExpire {
  /// Adds one deferred batch, ignoring keys that are already queued.
  pub(crate) fn push(&mut self, expired_li: ExpiredLi) {
    self.insert_bounded(expired_li);
  }

  /// Restores entries taken by [`Self::take`] within the shared queue cap.
  ///
  /// A concurrent batch that refilled the queue may leave no room to restore
  /// every taken entry. Excess entries are counted in [`Self::overflow_cnt`]
  /// and stay expired so a later read rediscovers them.
  pub(crate) fn restore(&mut self, expired_li: ExpiredLi) {
    self.insert_bounded(expired_li);
  }

  /// Inserts entries up to the cap and counts every dropped entry.
  fn insert_bounded(&mut self, expired_li: ExpiredLi) {
    for (key, meta) in expired_li {
      if self.entry_by_key.contains_key(&key) {
        continue;
      }
      if self.entry_by_key.len() >= DEFERRED_EXPIRE_MAX {
        self.overflow_cnt = self.overflow_cnt.saturating_add(1);
        continue;
      }
      self.entry_by_key.insert(key, meta);
    }
  }

  /// Takes every queued entry, leaving the queue empty.
  pub(crate) fn take(&mut self) -> ExpiredLi {
    mem::take(&mut self.entry_by_key).into_iter().collect()
  }
}

/// Per-transaction container version allocator.
///
/// The first allocation reuses the transaction start timestamp, cutting one PD
/// TSO round trip. A transaction that writes several containers needs a
/// distinct globally unique version per container, so later allocations ask
/// the cluster TSO. Keeping the counter beside the transaction instead of on
/// the shared engine prevents two interleaved commands from consuming each
/// other's sequence.
pub(crate) struct VersionSeq<'a, B: KvClient + 'static> {
  pub(crate) txn: &'a TiKvTxn<B>,
  pub(crate) seq: u64,
}

impl<'a, B: KvClient + 'static> VersionSeq<'a, B> {
  /// Binds one allocator to its transaction.
  #[inline]
  pub(crate) fn new(txn: &'a TiKvTxn<B>) -> Self {
    Self { txn, seq: 0 }
  }
}

/// Previous container and new TTL of one whole-body container write.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MetaDst<'a> {
  /// Metadata row currently stored at the key.
  pub(crate) old: Option<&'a ValkeyMeta>,
  /// Absolute expiry deadline of the new body.
  pub(crate) expire_at_ms: u64,
}

/// Transaction and read view shared by one container write.
pub(crate) struct TxnCtx<'a, 'b, B: KvClient + 'static> {
  /// Transaction that will commit the mutation batch.
  pub(crate) txn: &'a TiKvTxn<B>,
  /// Read view opened by that transaction.
  pub(crate) view: &'a View<'b, B>,
}

#[cfg(test)]
mod test {
  use super::{DEFERRED_EXPIRE_MAX, DeferredExpire, ExpiredLi};
  use crate::{ValkeyMeta, ValkeyType};

  fn expired_li(base: u64) -> ExpiredLi {
    (0_u64..u64::try_from(DEFERRED_EXPIRE_MAX).unwrap())
      .map(|idx| {
        let key = base.saturating_add(idx).to_be_bytes().to_vec();
        (key, ValkeyMeta::new(ValkeyType::String, 0))
      })
      .collect()
  }

  #[test]
  fn restore_keeps_the_queue_cap_and_counts_overflow() {
    let mut queue = DeferredExpire::default();
    queue.push(expired_li(0));
    let taken = queue.take();
    queue.push(expired_li(u64::try_from(DEFERRED_EXPIRE_MAX).unwrap()));
    queue.restore(taken);
    assert_eq!(queue.entry_by_key.len(), DEFERRED_EXPIRE_MAX);
    assert_eq!(
      queue.overflow_cnt,
      u64::try_from(DEFERRED_EXPIRE_MAX).unwrap(),
      "excess restored entries must stay rediscoverable instead of growing the queue"
    );
    let taken = queue.take();
    queue.push(expired_li(u64::try_from(DEFERRED_EXPIRE_MAX * 2).unwrap()));
    queue.restore(taken);
    assert_eq!(queue.entry_by_key.len(), DEFERRED_EXPIRE_MAX);
    assert_eq!(
      queue.overflow_cnt,
      u64::try_from(DEFERRED_EXPIRE_MAX * 2).unwrap()
    );
  }
}
