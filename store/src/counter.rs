//! Adaptive inline-or-sharded cardinality counters.
//!
//! A cold container keeps its exact length inline in `ValkeyMeta::exact_len`,
//! so a normal write costs one metadata mutation and stays well inside the
//! 64-mutation one-phase-commit budget. Only a concurrent-writer conflict or a
//! cardinality above [`ADAPTIVE_COUNTER_SPLIT_THRESHOLD`] promotes the counter
//! to 64 independent shard rows; every later increment then touches exactly one
//! shard and accumulates onto the value read in the same snapshot.

use anydb_base::OrgId;
use anydb_kv::{KvClient, MutOp, MutationEntry};
use ihash::{HashMap, hash64};
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::I64,
};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{COUNTER_SHARD_CNT, SYS_VALKEY_PUBSUB, counter_slot_key},
  phys_db::PhysDb,
  store::View,
  system_key::{pubsub_key_ts, wake_signal_key, wake_signal_range},
};

/// Whether `meta` is an external Set, Hash, ZSet or AutoID List using sharded counters.
#[inline]
#[must_use]
pub fn is_sharded_counter_container(meta: &ValkeyMeta) -> bool {
  meta.len_mode != 0
    && meta.owns_external_rows()
    && matches!(
      meta.kind,
      ValkeyType::Set | ValkeyType::Hash | ValkeyType::ZSet | ValkeyType::List
    )
}

/// Number of counter shards after promotion.
pub const ADAPTIVE_COUNTER_SHARD_CNT: u8 = COUNTER_SHARD_CNT;
/// Cardinality above which a cold counter promotes to sharded storage.
pub const ADAPTIVE_COUNTER_SPLIT_THRESHOLD: i64 = 1 << 20;
/// Largest mutation count a one-phase commit accepts.
pub const ONE_PC_MAX_MUTATION_CNT: usize = 64;

/// Number of shards as a `usize`.
const SHARD_CNT: usize = COUNTER_SHARD_CNT as usize;

/// Fixed one-byte payload selecting a counter shard.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub struct CounterShardKey {
  /// Shard slot.
  pub slot: u8,
}

/// Fixed big-endian count stored in one shard row and signed increment value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
pub struct CounterDelta {
  /// Shard count or signed increment.
  pub delta: I64,
}

impl CounterDelta {
  /// Encodes one signed shard count.
  #[inline]
  #[must_use]
  pub fn encode(delta: i64) -> [u8; 8] {
    let raw = Self {
      delta: I64::new(delta),
    };
    let mut out = [0_u8; 8];
    out.copy_from_slice(raw.as_bytes());
    out
  }

  /// Decodes one signed shard count.
  pub fn decode(raw: &[u8]) -> Result<i64> {
    let arr: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptMeta)?;
    Ok(i64::from_be_bytes(arr))
  }
}

/// Mutation plan produced by one counter update.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CounterPlan {
  /// The inline length is updated in the metadata row.
  Inline {
    /// Next exact length.
    len: i64,
  },
  /// One shard row receives the increment.
  Shard {
    /// Target shard.
    slot: u8,
    /// Signed increment.
    delta: i64,
  },
  /// The inline total seeds shard zero before the target shard is touched.
  Promote {
    /// Inline total observed before promotion.
    base: i64,
    /// Target shard of this increment.
    slot: u8,
    /// Signed increment.
    delta: i64,
  },
}

impl CounterPlan {
  /// Number of mutations the plan itself contributes.
  #[inline]
  #[must_use]
  pub const fn mutation_cnt(self) -> usize {
    match self {
      Self::Inline { .. } | Self::Shard { .. } => 1,
      Self::Promote { .. } => 2,
    }
  }
}

/// Cardinality state of one container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdaptiveCounter {
  len: i64,
  sharded: bool,
}

impl AdaptiveCounter {
  /// Builds a cold inline counter.
  #[inline]
  #[must_use]
  pub const fn cold(len: i64) -> Self {
    Self {
      len,
      sharded: false,
    }
  }

  /// Recovers the counter state carried by one metadata row.
  #[inline]
  #[must_use]
  pub const fn from_meta(meta: &ValkeyMeta) -> Self {
    if meta.len_mode == 0 {
      Self::cold(meta.exact_len)
    } else {
      Self {
        len: -1,
        sharded: true,
      }
    }
  }

  /// Shard selected by one member or field key.
  #[inline]
  #[must_use]
  pub fn shard_of(key: &[u8]) -> u8 {
    (hash64(key) % u64::from(ADAPTIVE_COUNTER_SHARD_CNT)) as u8
  }

  /// Exact length while the counter is still inline.
  #[inline]
  #[must_use]
  pub const fn len(self) -> i64 {
    self.len
  }

  /// Whether the inline counter observed no element.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    self.len == 0
  }

  /// Whether this counter already promoted to shards.
  #[inline]
  #[must_use]
  pub const fn sharded(self) -> bool {
    self.sharded
  }

  /// Applies one cardinality delta selected by its member key.
  #[inline]
  pub fn apply(&mut self, key: &[u8], delta: i64) -> Result<CounterPlan> {
    self.apply_slot(Self::shard_of(key), delta)
  }

  /// Applies one cardinality delta to an explicit shard.
  ///
  /// A result above the split threshold promotes the counter lazily; the
  /// previous inline total seeds shard zero so no count is lost.
  pub fn apply_slot(&mut self, slot: u8, delta: i64) -> Result<CounterPlan> {
    if self.sharded {
      return Ok(CounterPlan::Shard { slot, delta });
    }
    let next = self.len.checked_add(delta).ok_or(Error::Overflow)?;
    if next < 0 {
      return Err(Error::Overflow);
    }
    if next > ADAPTIVE_COUNTER_SPLIT_THRESHOLD {
      let base = self.len;
      self.len = -1;
      self.sharded = true;
      return Ok(CounterPlan::Promote { base, slot, delta });
    }
    self.len = next;
    Ok(CounterPlan::Inline { len: next })
  }

  /// Promotes on a detected concurrent-writer conflict.
  ///
  /// Returns whether the state changed. A cold counter keeps its total as the
  /// seed of shard zero, so the promotion is lossless.
  pub fn promote_on_conflict(&mut self) -> bool {
    if self.sharded {
      return false;
    }
    self.sharded = true;
    self.len = -1;
    true
  }

  /// Sums one snapshot of the 64 shard rows.
  #[inline]
  #[must_use]
  pub fn total(shard_li: &[i64]) -> u64 {
    let total = shard_li
      .iter()
      .fold(0_i64, |sum, value| sum.saturating_add(*value));
    u64::try_from(total.max(0)).unwrap_or(u64::MAX)
  }

  /// Appends the shard mutations of one plan.
  ///
  /// `scope` is `(org, database, version)` of the container that owns the
  /// counter. `shard_li` is the shard snapshot read in the same transaction and
  /// is updated in place, so several plans that target one shard accumulate
  /// onto its latest value instead of overwriting each other.
  pub fn push_mutation_li(
    &self,
    scope: (OrgId, PhysDb, u64),
    plan: CounterPlan,
    shard_li: &mut [i64],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    match plan {
      CounterPlan::Inline { .. } => {}
      CounterPlan::Shard { slot, delta } => {
        push_shard(scope, slot, delta, shard_li, mutation_li);
      }
      CounterPlan::Promote { base, slot, delta } => {
        // The inline total always seeds shard zero; the promoting increment is
        // merged into that same row when it targets shard zero.
        let seed_delta = if slot == 0 { delta } else { 0 };
        if base != 0 || slot == 0 {
          let seed = base.saturating_add(seed_delta).max(0);
          push_slot(scope, 0, seed, mutation_li);
          if let Some(value) = shard_li.get_mut(0) {
            *value = seed;
          }
        }
        if slot != 0 {
          push_shard(scope, slot, delta, shard_li, mutation_li);
        }
      }
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Reads the requested counter shards of one container version.
  pub(crate) async fn counter_slot_value_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    slot_li: &[u8],
  ) -> Result<Vec<i64>> {
    if slot_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = slot_li
      .iter()
      .map(|&slot| counter_slot_key(self.org_id, self.phys_db.get(), version, slot))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    let mut out = Vec::with_capacity(value_li.len());
    for raw in value_li {
      out.push(match raw {
        Some(raw) => CounterDelta::decode(&raw)?,
        None => 0,
      });
    }
    Ok(out)
  }

  /// Reads all 64 counter shards of one container version.
  pub(crate) async fn counter_value_li(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<Vec<i64>> {
    let slot_li: Vec<u8> = (0..COUNTER_SHARD_CNT).collect();
    self.counter_slot_value_li(view, version, &slot_li).await
  }

  /// Captures the 64 counter shards when `meta` uses sharded Set/Hash/ZSet
  /// counters so multi-transaction relocations and `WATCH` detect concurrent
  /// slot writes.
  pub async fn sharded_counter_snapshot(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Option<Vec<i64>>> {
    if is_sharded_counter_container(meta) {
      Ok(Some(self.counter_value_li(view, meta.version).await?))
    } else {
      Ok(None)
    }
  }

  /// Latest sharded wake-signal timestamp committed for `key`, or zero.
  pub async fn sharded_wake_ts(&self, view: &View<'_, B>, key: &[u8]) -> Result<u64> {
    let (begin, end) = wake_signal_range(self.org_id, self.phys_db.get(), key);
    let pair_li = self
      .view_scan_system_reverse(view, SYS_VALKEY_PUBSUB, &begin, &end, 1)
      .await?;
    Ok(
      pair_li
        .first()
        .and_then(|(row_key, _)| pubsub_key_ts(row_key))
        .unwrap_or(0),
    )
  }

  /// Total cardinality of one container, inline or sharded.
  pub(crate) async fn counter_total(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<u64> {
    if meta.len_mode == 0 {
      return u64::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta);
    }
    let shard_li = self.counter_value_li(view, meta.version).await?;
    Ok(AdaptiveCounter::total(&shard_li))
  }

  /// Applies one delta-by-shard change set and returns a non-zero marker while
  /// the container remains live (or the exact inline total), or `0` when the
  /// container was dropped.
  ///
  /// A pure non-cardinality-changing mutation (`delta_by_slot.is_empty()`)
  /// still commits the metadata row unchanged so concurrent retirement paths
  /// (`DEL`/`EXPIRE`/`MOVE`/`RENAME`) conflict on that row, while skipping any
  /// 64-shard read when already sharded.
  ///
  /// A cold counter stays inline in the metadata row; crossing the split
  /// threshold lazily writes the inline total into shard zero and then touches
  /// only the shards named by `delta_by_slot`. A sharded pure addition reads
  /// and updates only the touched shards without touching the metadata row; a
  /// sharded deletion reads all 64 shards to detect emptiness and fences
  /// zero-crossing or negative-going updates against concurrent deletions.
  pub(crate) async fn counter_apply(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    delta_by_slot: &HashMap<u8, i64>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if delta_by_slot.is_empty() || delta_by_slot.values().all(|&delta| delta == 0) {
      // A write that does not change the cardinality still commits the metadata
      // row unchanged, so the write leaves a conflict-checked version behind:
      // a concurrent `DEL`/`EXPIRE`/`MOVE`/`RENAME` of the same container
      // conflicts on this row instead of silently discarding the subkey writes
      // this command staged, whichever transaction commits first.
      self.push_meta_put(key, meta, mutation_li)?;
      if meta.len_mode == 0 {
        return u64::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta);
      }
      return Ok(1);
    }
    let delta_sum = delta_by_slot
      .values()
      .fold(0_i128, |sum, delta| sum.saturating_add(i128::from(*delta)));
    let scope = (self.org_id, self.phys_db.get(), meta.version);
    if meta.len_mode == 0 {
      let total = u64::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
      let next = i128::from(total).saturating_add(delta_sum);
      if next <= 0 {
        self.push_drop(key, meta, mutation_li).await?;
        return Ok(0);
      }
      let mut shard_li = vec![0_i64; SHARD_CNT];
      let mut counter = AdaptiveCounter::from_meta(meta);
      let mut pair_li: Vec<(u8, i64)> = delta_by_slot
        .iter()
        .map(|(&slot, &delta)| (slot, delta))
        .collect();
      pair_li.sort_unstable_by_key(|(slot, _)| *slot);
      for (slot, delta) in pair_li {
        let plan = counter.apply_slot(slot, delta)?;
        counter.push_mutation_li(scope, plan, &mut shard_li, mutation_li);
      }
      let mut next_meta = meta.clone();
      if counter.sharded() {
        next_meta.len_mode = 1;
        next_meta.exact_len = -1;
      } else {
        next_meta.len_mode = 0;
        next_meta.exact_len = counter.len();
      }
      self.push_meta_put(key, &next_meta, mutation_li)?;
      return u64::try_from(next).map_err(|_| Error::Overflow);
    }

    // Sharded pure additions never empty a live container, so they read and
    // write only the touched counter shards without pinning the metadata row.
    if delta_by_slot.values().all(|&delta| delta >= 0) {
      let mut slot_li: Vec<u8> = delta_by_slot
        .iter()
        .filter_map(|(&slot, &delta)| (delta != 0).then_some(slot))
        .collect();
      slot_li.sort_unstable();
      let cur_li = self
        .counter_slot_value_li(view, meta.version, &slot_li)
        .await?;
      for (slot, cur) in slot_li.into_iter().zip(cur_li) {
        let delta = delta_by_slot.get(&slot).copied().unwrap_or(0);
        if delta == 0 {
          continue;
        }
        push_slot(scope, slot, cur.saturating_add(delta), mutation_li);
      }
      let wake_key = wake_signal_key(self.org_id, self.phys_db.get(), key, view.start_ts());
      mutation_li.push(MutationEntry::put(&wake_key, b""));
      return Ok(u64::try_from(delta_sum).unwrap_or(1).max(1));
    }

    // Sharded deletions must know whether the container reaches zero.
    let mut shard_li = self.counter_value_li(view, meta.version).await?;
    let total = AdaptiveCounter::total(&shard_li);
    let next = i128::from(total).saturating_add(delta_sum);
    if next <= 0 {
      self.push_drop(key, meta, mutation_li).await?;
      return Ok(0);
    }
    let had_negative = shard_li.iter().any(|&val| val < 0);
    let mut pair_li: Vec<(u8, i64)> = delta_by_slot
      .iter()
      .map(|(&slot, &delta)| (slot, delta))
      .collect();
    pair_li.sort_unstable_by_key(|(slot, _)| *slot);
    let mut counter = AdaptiveCounter::from_meta(meta);
    let mut crossed_zero = false;
    let mut went_negative = false;
    for (slot, delta) in pair_li {
      let plan = counter.apply_slot(slot, delta)?;
      counter.push_mutation_li(scope, plan, &mut shard_li, mutation_li);
      if delta < 0 {
        let after = shard_li.get(usize::from(slot)).copied().unwrap_or(0);
        if after <= 0 {
          crossed_zero = true;
        }
        if after < 0 {
          went_negative = true;
        }
      }
    }
    // A deletion that drives a non-zero slot negative consumes credit seeded
    // into another slot (such as slot zero on promotion), so it must conflict
    // with any concurrent deletion on those positive slots.
    if went_negative {
      for (idx, &val) in shard_li.iter().enumerate() {
        if val > 0 {
          push_slot_if_absent(scope, idx as u8, val, mutation_li);
        }
      }
    }
    // Serialize zero-crossing and negative-balance deletions on the metadata
    // row so concurrent last deletions in distinct slots cannot both miss zero.
    if crossed_zero || had_negative || went_negative {
      self.push_meta_put(key, meta, mutation_li)?;
    } else {
      let wake_key = wake_signal_key(self.org_id, self.phys_db.get(), key, view.start_ts());
      mutation_li.push(MutationEntry::put(&wake_key, b""));
    }
    u64::try_from(next).map_err(|_| Error::Overflow)
  }

  /// Appends or replaces a metadata `Put` entry for `key`.
  pub(crate) fn push_meta_put(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let meta_key = self.meta_key_of(key);
    let encoded = crate::encode_meta(meta)?;
    match mutation_li
      .iter_mut()
      .rev()
      .find(|entry| entry.key == meta_key)
    {
      Some(entry) => {
        entry.op = MutOp::Put;
        entry.value = encoded;
      }
      None => mutation_li.push(MutationEntry::put(&meta_key, &encoded)),
    }
    Ok(())
  }
}

fn push_shard(
  scope: (OrgId, PhysDb, u64),
  slot: u8,
  delta: i64,
  shard_li: &mut [i64],
  mutation_li: &mut Vec<MutationEntry>,
) {
  if delta == 0 {
    return;
  }
  let idx = usize::from(slot);
  let cur = shard_li.get(idx).copied().unwrap_or(0);
  // Keep the signed balance: a delete can land on a shard that never held an
  // increment when the inline base was seeded into shard zero, and the summed
  // total must still reach zero once every element is gone.
  let next = cur.saturating_add(delta);
  if let Some(value) = shard_li.get_mut(idx) {
    *value = next;
  }
  push_slot(scope, slot, next, mutation_li);
}

/// Appends one shard write, replacing an earlier write to the same row.
///
/// A batch processes its shards in map order, so shard zero can be seeded by a
/// promotion and then touched again by a later increment. Keeping at most one
/// mutation per row lets the last accumulated value win without sending a
/// duplicate key to the transaction buffer.
fn push_slot(
  scope: (OrgId, PhysDb, u64),
  slot: u8,
  value: i64,
  mutation_li: &mut Vec<MutationEntry>,
) {
  let (org_id, phys, version) = scope;
  let key = counter_slot_key(org_id, phys, version, slot);
  let encoded = CounterDelta::encode(value);
  match mutation_li.iter_mut().find(|entry| entry.key == key) {
    Some(entry) => entry.value = encoded.to_vec(),
    None => mutation_li.push(MutationEntry::put(&key, &encoded)),
  }
}

/// Appends one shard write only when the batch has not already staged that row.
fn push_slot_if_absent(
  scope: (OrgId, PhysDb, u64),
  slot: u8,
  value: i64,
  mutation_li: &mut Vec<MutationEntry>,
) {
  let (org_id, phys, version) = scope;
  let key = counter_slot_key(org_id, phys, version, slot);
  if !mutation_li.iter().any(|entry| entry.key == key) {
    mutation_li.push(MutationEntry::put(&key, &CounterDelta::encode(value)));
  }
}
