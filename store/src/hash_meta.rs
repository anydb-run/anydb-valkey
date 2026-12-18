//! Kvrocks-style fixed hash metadata carried in `ValkeyMeta::ext_header`.
//!
//! An external hash stores one fixed record beside its versioned field rows:
//! the count of fields without a deadline plus the smallest and largest field
//! deadline. `HLEN` therefore answers without touching the expiry count shards
//! when no deadline passed or every deadline already passed, and a container
//! whose every field expired is reported as absent without touching a data
//! row. The record is a `zerocopy` `#[repr(C)]` structure so no byte offset is
//! assembled by hand.

use core::mem::size_of;

use anydb_kv::{KvClient, MutOp, MutationEntry};
use ihash::HashMap;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  AdaptiveCounter, CounterDelta, Error, Result, ValkeyMeta, ValkeyStore, ValkeyType, decode_meta,
  encode_meta,
  hash::{HashField, hash_inline_decode, hash_is_external},
  key::{COUNTER_SHARD_CNT, counter_slot_key},
  store::View,
};

/// Encoded width of [`HashMetadata`].
pub(crate) const HASH_META_LEN: usize = size_of::<HashMetadata>();
/// Metadata flag marking at least one field deadline.
pub(crate) const HASH_FLAG_TTL: u8 = 0x01;

/// Fixed hash metadata stored in [`ValkeyMeta::ext_header`].
#[repr(C)]
#[derive(
  Debug,
  Clone,
  Copy,
  Default,
  PartialEq,
  Eq,
  FromBytes,
  Immutable,
  IntoBytes,
  KnownLayout,
  Unaligned,
)]
pub(crate) struct HashMetadata {
  /// Bit set describing the hash, currently only [`HASH_FLAG_TTL`].
  pub flag: u8,
  /// Number of stored fields without a deadline.
  pub persist_cnt: U64,
  /// Smallest stored field deadline, or zero when every field is persistent.
  pub min_exptime: U64,
  /// Largest stored field deadline, or zero when every field is persistent.
  pub max_exptime: U64,
}

impl HashMetadata {
  /// Builds one record from a complete field list.
  #[must_use]
  pub(crate) fn of_field_li(field_li: &[HashField]) -> Self {
    let mut persist_cnt = 0_u64;
    let mut min = u64::MAX;
    let mut max = 0_u64;
    for field in field_li {
      if field.expire_at_ms == 0 {
        persist_cnt = persist_cnt.saturating_add(1);
      } else {
        min = min.min(field.expire_at_ms);
        max = max.max(field.expire_at_ms);
      }
    }
    Self {
      flag: if max == 0 { 0 } else { HASH_FLAG_TTL },
      persist_cnt: U64::new(persist_cnt),
      min_exptime: U64::new(if min == u64::MAX { 0 } else { min }),
      max_exptime: U64::new(max),
    }
  }

  /// Whether every stored field deadline already passed.
  ///
  /// A zero persistent count proves every stored field carries a deadline; the
  /// largest deadline then bounds all of them.
  #[inline]
  #[must_use]
  pub(crate) fn all_expired(self, now: u64) -> bool {
    self.persist_cnt.get() == 0 && self.max_exptime.get() != 0 && self.max_exptime.get() <= now
  }
}

/// Decodes the fixed record of one external hash.
pub(crate) fn hash_meta_decode(meta: &ValkeyMeta) -> Result<HashMetadata> {
  let (record, rest) =
    HashMetadata::read_from_prefix(&meta.ext_header).map_err(|_| Error::CorruptHash)?;
  if !rest.is_empty() || meta.ext_header.len() != HASH_META_LEN {
    return Err(Error::CorruptHash);
  }
  Ok(record)
}

/// Encodes the fixed record into one metadata row.
pub(crate) fn hash_meta_encode(meta: &mut ValkeyMeta, record: HashMetadata) {
  meta.ext_header.clear();
  meta.ext_header.extend_from_slice(record.as_bytes());
}

/// Fixed record of an external hash whose stored fields are all persistent.
///
/// Fixtures and importers that seed an external hash without writing its field
/// rows use this record so the metadata row keeps the canonical layout.
#[must_use]
pub fn hash_meta_empty() -> Vec<u8> {
  HashMetadata::default().as_bytes().to_vec()
}

/// Whether one hash carries any field deadline.
///
/// A checked point read uses this to decide whether it needs a fresh PD time:
/// a hash without field deadlines never expires through this call, so its
/// cached snapshot timestamp stays a safe expiry clock.
pub(crate) fn hash_has_deadline(meta: &ValkeyMeta) -> Result<bool> {
  if meta.kind != ValkeyType::Hash {
    return Ok(false);
  }
  if hash_is_external(meta) {
    return Ok(hash_meta_decode(meta)?.min_exptime.get() != 0);
  }
  Ok(
    hash_inline_decode(&meta.ext_header)?
      .iter()
      .any(|field| field.expire_at_ms != 0),
  )
}

/// Whether every stored field of one live hash already expired.
///
/// An inline hash is decoded directly; an external hash answers from its fixed
/// metadata record without touching a data row. A malformed payload is a real
/// corruption error, never an absent container.
pub(crate) fn hash_all_expired(meta: &ValkeyMeta, now: u64) -> Result<bool> {
  if meta.kind != ValkeyType::Hash {
    return Ok(false);
  }
  if hash_is_external(meta) {
    return Ok(hash_meta_decode(meta)?.all_expired(now));
  }
  let field_li = hash_inline_decode(&meta.ext_header)?;
  Ok(
    !field_li.is_empty()
      && field_li
        .iter()
        .all(|field| field.expire_at_ms != 0 && field.expire_at_ms <= now),
  )
}

/// Incremental change set of one hash metadata record.
#[derive(Debug, Clone, Default)]
pub(crate) struct HashMetaDelta {
  /// Signed change of the persistent field count.
  persist_delta: i64,
  /// Signed per-deadline field count change of this command.
  expiry_delta: HashMap<u64, i64>,
}

impl HashMetaDelta {
  /// Whether this change set would rewrite the record.
  #[inline]
  #[must_use]
  pub(crate) fn is_empty(&self) -> bool {
    self.persist_delta == 0 && self.expiry_delta.is_empty()
  }

  /// Signed per-deadline count changes of this command.
  #[inline]
  #[must_use]
  fn expiry_delta(&self) -> &HashMap<u64, i64> {
    &self.expiry_delta
  }

  /// Records one persistent field insertion or removal.
  #[inline]
  pub(crate) fn persist(&mut self, delta: i64) {
    self.persist_delta = self.persist_delta.saturating_add(delta);
  }

  /// Records one newly stored deadline.
  #[inline]
  pub(crate) fn add_deadline(&mut self, deadline: u64) {
    self.adjust_deadline(deadline, 1);
  }

  /// Records one removed deadline.
  #[inline]
  pub(crate) fn drop_deadline(&mut self, deadline: u64) {
    self.adjust_deadline(deadline, -1);
  }

  /// Applies one signed deadline count change.
  fn adjust_deadline(&mut self, deadline: u64, delta: i64) {
    if deadline == 0 {
      return;
    }
    let base = match self.expiry_delta.get(&deadline) {
      Some(current) => *current,
      None => 0,
    };
    let next = base.saturating_add(delta);
    if next == 0 {
      self.expiry_delta.remove(&deadline);
    } else {
      self.expiry_delta.insert(deadline, next);
    }
  }

  /// Whether this change set inserts at least one deadline.
  #[inline]
  #[must_use]
  fn has_added(&self) -> bool {
    self.expiry_delta.values().any(|delta| *delta > 0)
  }

  /// Signed count change of one exact deadline.
  #[inline]
  #[must_use]
  fn deadline_delta(&self, deadline: u64) -> i64 {
    match self.expiry_delta.get(&deadline) {
      Some(delta) => *delta,
      None => 0,
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Rewrites the fixed record of one external hash after a mutation.
  ///
  /// The latest pending metadata write of the same command is the base, so the
  /// inline counter update that may have promoted the length representation is
  /// preserved. A pending delete of the metadata row (the container became
  /// empty) suppresses the rewrite.
  ///
  /// Sharded external hashes keep this record in place while writers mutate
  /// field rows without locking `meta_key` exclusively. The record update
  /// therefore runs inside the same transaction as the rows it describes; a
  /// concurrent container delete takes the exclusive metadata lock and conflicts
  /// instead of orphaning rows.
  pub(crate) async fn hash_meta_finish(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    fallback: &ValkeyMeta,
    delta: &HashMetaDelta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if delta.is_empty() || !hash_is_external(fallback) {
      return Ok(());
    }
    let meta_key = self.meta_key_of(key);
    let base = match mutation_li.iter().rev().find(|entry| entry.key == meta_key) {
      Some(entry) => match entry.op {
        MutOp::Put => decode_meta(&entry.value)?,
        MutOp::Delete => return Ok(()),
        MutOp::Lock => fallback.clone(),
        _ => fallback.clone(),
      },
      None => fallback.clone(),
    };
    let current = hash_meta_decode(&base)?;
    let has_expiry_change = !delta.expiry_delta().is_empty();
    // Sharded hashes without field deadlines treat every row as persistent and
    // skip updating `persist_cnt` on `meta_key` so slot additions stay lock-free.
    if base.len_mode != 0 && current.flag & HASH_FLAG_TTL == 0 && !has_expiry_change {
      return Ok(());
    }
    if has_expiry_change {
      self
        .hash_expiry_apply(view, base.version, delta.expiry_delta(), mutation_li)
        .await?;
    }
    let enabling_ttl = base.len_mode != 0 && current.flag & HASH_FLAG_TTL == 0 && delta.has_added();
    let mut next = current;
    let persist_base = if enabling_ttl {
      let shard_li = self.counter_value_li(view, base.version).await?;
      let total = AdaptiveCounter::total(&shard_li);
      // Fence every counter shard so concurrent slot additions/deletions that
      // assumed no field TTLs existed conflict and retry with `HASH_FLAG_TTL`.
      for (slot, val) in (0..COUNTER_SHARD_CNT).zip(shard_li) {
        let slot_key = counter_slot_key(self.org_id, self.phys_db.get(), base.version, slot);
        if !mutation_li.iter().any(|entry| entry.key == slot_key) {
          mutation_li.push(MutationEntry::put(&slot_key, &CounterDelta::encode(val)));
        }
      }
      total
    } else {
      current.persist_cnt.get()
    };
    let persist = i128::from(persist_base) + i128::from(delta.persist_delta);
    next.persist_cnt = U64::new(u64::try_from(persist).map_err(|_| Error::Overflow)?);
    let (mut min, mut max) = (current.min_exptime.get(), current.max_exptime.get());
    // Only removing an extreme deadline can move a recorded bound; an interior
    // removal leaves both bounds intact and scans nothing.
    if current.min_exptime.get() != 0 && delta.deadline_delta(current.min_exptime.get()) < 0 {
      min = self
        .hash_expiry_bound(
          view,
          base.version,
          current.min_exptime.get(),
          false,
          delta.expiry_delta(),
        )
        .await?;
    }
    if current.max_exptime.get() != 0 && delta.deadline_delta(current.max_exptime.get()) < 0 {
      max = self
        .hash_expiry_bound(
          view,
          base.version,
          current.max_exptime.get(),
          true,
          delta.expiry_delta(),
        )
        .await?;
    }
    for (&deadline, &net) in delta.expiry_delta() {
      if deadline == 0 || net <= 0 {
        continue;
      }
      min = if min == 0 {
        deadline
      } else {
        min.min(deadline)
      };
      max = max.max(deadline);
    }
    next.min_exptime = U64::new(min);
    next.max_exptime = U64::new(max);
    next.flag = if max == 0 { 0 } else { HASH_FLAG_TTL };
    if next == current {
      return Ok(());
    }
    let mut written = base;
    hash_meta_encode(&mut written, next);
    // The caller may already have staged this metadata row, so rewrite the
    // pending entry in place instead of appending a second put of one key.
    let encoded = encode_meta(&written)?;
    if let Some(entry) = mutation_li
      .iter_mut()
      .rev()
      .find(|entry| entry.key == meta_key && entry.op == MutOp::Put)
    {
      entry.value = encoded;
      return Ok(());
    }
    mutation_li.push(MutationEntry::put(&meta_key, &encoded));
    Ok(())
  }
}
