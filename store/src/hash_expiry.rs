//! Time-ordered expiry count shards of external Hash versions.
//!
//! Every expiring field contributes one count to each maintained prefix node of
//! its big-endian deadline, from [`HASH_EXPIRY_LEVEL_BASE`] up to
//! [`HASH_EXPIRY_LEVEL_CNT`] (`level 8` is the complete millisecond timestamp).
//! A prefix query reads one bounded top range plus at most one bounded sibling
//! range per remaining level, so counting expired fields never scans one row per
//! expired field. Field rows and their count shards change in the same
//! transaction, and reads judge every field with one logical clock.

use core::mem::size_of;

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;

use crate::{
  Error, HASH_EXPIRY_LEVEL_BASE, HASH_EXPIRY_LEVEL_CNT, Result, ValkeyStore,
  hash::HashField,
  key::{SubTag, hash_expiry_key, sub_key},
  store::View,
};

/// Largest number of sibling prefix rows summed at one tree level.
const EXPIRY_SIBLING_PAGE: u32 = 256;
/// Leaf rows examined per page while searching for a new deadline bound.
const EXPIRY_BOUND_PAGE: u32 = 64;
/// Encoded length of one leaf payload: level byte plus the big-endian deadline.
const EXPIRY_LEAF_PAYLOAD_LEN: usize = 1 + size_of::<u64>();
/// Longest prefix key payload of the count tree.
const EXPIRY_MAX_PREFIX_LEN: usize = HASH_EXPIRY_LEVEL_CNT as usize;

/// Decodes one stored expiry count.
fn expiry_count_decode(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw.try_into().map_err(|_| Error::CorruptHash)?;
  Ok(u64::from_be_bytes(bytes))
}

/// Appends one expiry count tree write.
fn push_count_put(key: Vec<u8>, cnt: u64, mutation_li: &mut Vec<MutationEntry>) {
  mutation_li.push(MutationEntry::put(&key, &cnt.to_be_bytes()));
}

/// Appends one expiry count tree delete.
fn push_count_delete(key: Vec<u8>, mutation_li: &mut Vec<MutationEntry>) {
  mutation_li.push(MutationEntry::delete(&key));
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Builds one ordered expiry count node key.
  fn expiry_key_of(&self, version: u64, level: u8, prefix: &[u8]) -> Vec<u8> {
    hash_expiry_key(self.org_id, self.phys_db.get(), version, level, prefix)
  }

  /// Common prefix of every expiry count row of one version.
  fn expiry_prefix_of(&self, version: u64) -> Vec<u8> {
    sub_key(
      self.org_id,
      self.phys_db.get(),
      version,
      SubTag::Expiry,
      b"",
    )
  }

  /// Accumulates node-level counts of one deadline delta set.
  fn expiry_node_delta(
    &self,
    version: u64,
    deadline_delta: &HashMap<u64, i64>,
  ) -> HashMap<Vec<u8>, i128> {
    let mut node_delta: HashMap<Vec<u8>, i128> = HashMap::default();
    for (&deadline, &delta) in deadline_delta {
      if deadline == 0 || delta == 0 {
        continue;
      }
      let bytes = deadline.to_be_bytes();
      for level in HASH_EXPIRY_LEVEL_BASE..=HASH_EXPIRY_LEVEL_CNT {
        let prefix = &bytes[..usize::from(level)];
        let key = self.expiry_key_of(version, level, prefix);
        let slot = node_delta.entry(key).or_insert(0);
        *slot += i128::from(delta);
      }
    }
    node_delta
  }

  /// Builds the sorted non-zero node deltas shared by build and apply paths.
  fn expiry_node_li(
    &self,
    version: u64,
    deadline_delta: &HashMap<u64, i64>,
  ) -> Vec<(Vec<u8>, i128)> {
    let mut node_li: Vec<(Vec<u8>, i128)> = self
      .expiry_node_delta(version, deadline_delta)
      .into_iter()
      .filter(|(_, delta)| *delta != 0)
      .collect();
    node_li.sort_unstable_by(|left, right| left.0.cmp(&right.0));
    node_li
  }

  /// Writes the expiry count tree of a brand new external hash version.
  ///
  /// A fresh version owns no existing count row, so the caller only stages the
  /// aggregated puts without reading any node first.
  pub(crate) fn hash_expiry_build(
    &self,
    version: u64,
    field_li: &[HashField],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let mut deadline_delta: HashMap<u64, i64> = HashMap::default();
    for field in field_li {
      if field.expire_at_ms == 0 {
        continue;
      }
      let slot = deadline_delta.entry(field.expire_at_ms).or_insert(0);
      *slot = slot.checked_add(1).ok_or(Error::Overflow)?;
    }
    if deadline_delta.is_empty() {
      return Ok(());
    }
    for (key, delta) in self.expiry_node_li(version, &deadline_delta) {
      let cnt = u64::try_from(delta).map_err(|_| Error::Overflow)?;
      if cnt != 0 {
        push_count_put(key, cnt, mutation_li);
      }
    }
    Ok(())
  }

  /// Applies one deadline delta set to the expiry count tree in this transaction.
  pub(crate) async fn hash_expiry_apply(
    &self,
    view: &View<'_, B>,
    version: u64,
    deadline_delta: &HashMap<u64, i64>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if deadline_delta.is_empty() {
      return Ok(());
    }
    let node_li = self.expiry_node_li(version, deadline_delta);
    if node_li.is_empty() {
      return Ok(());
    }
    let key_li: Vec<Vec<u8>> = node_li.iter().map(|(key, _)| key.clone()).collect();
    let raw_li = self.view_get_li(view, key_li).await?;
    for ((key, delta), raw) in node_li.into_iter().zip(raw_li) {
      let current = match raw {
        Some(raw) => expiry_count_decode(&raw)?,
        None => 0,
      };
      let next = i128::from(current) + delta;
      if next < 0 {
        return Err(Error::CorruptHash);
      }
      let next = u64::try_from(next).map_err(|_| Error::Overflow)?;
      if next == 0 {
        push_count_delete(key, mutation_li);
      } else {
        push_count_put(key, next, mutation_li);
      }
    }
    Ok(())
  }

  /// Sums every stored count in the half-open key range `[begin, end)`.
  ///
  /// Paging keeps one top-level range bounded while still returning the exact
  /// total when old deadline prefixes exist.
  async fn expiry_range_sum(&self, view: &View<'_, B>, begin: &[u8], end: &[u8]) -> Result<u64> {
    if begin >= end {
      return Ok(0);
    }
    let mut cnt = 0_u64;
    let mut cursor = begin.to_vec();
    loop {
      let pair_li = self
        .view_scan(view, &cursor, end, EXPIRY_SIBLING_PAGE)
        .await?;
      for (_, raw) in &pair_li {
        cnt = cnt.saturating_add(expiry_count_decode(raw)?);
      }
      if pair_li.len() < EXPIRY_SIBLING_PAGE as usize {
        return Ok(cnt);
      }
      let last = pair_li.last().ok_or(Error::CorruptHash)?;
      if last.0.as_slice() >= end {
        return Ok(cnt);
      }
      cursor = last.0.clone();
      cursor.push(0);
    }
  }

  /// Counts the stored deadlines not after `now`.
  ///
  /// The query sums the bounded level-base range below the target prefix and
  /// then at most one bounded sibling range per deeper level. Pages therefore
  /// stay bounded by the prefix domain rather than the expired field count.
  pub(crate) async fn hash_expired_cnt(
    &self,
    view: &View<'_, B>,
    version: u64,
    now: u64,
  ) -> Result<u64> {
    let target = now.to_be_bytes();
    let base_len = usize::from(HASH_EXPIRY_LEVEL_BASE);
    let base_prefix = target.get(..base_len).ok_or(Error::CorruptHash)?;
    let zero_prefix = [0_u8; EXPIRY_MAX_PREFIX_LEN];
    let base_begin = self.expiry_key_of(version, HASH_EXPIRY_LEVEL_BASE, &zero_prefix[..base_len]);
    let base_end = self.expiry_key_of(version, HASH_EXPIRY_LEVEL_BASE, base_prefix);
    let mut cnt = self.expiry_range_sum(view, &base_begin, &base_end).await?;
    for idx in base_len..EXPIRY_MAX_PREFIX_LEN {
      let digit = target.get(idx).copied().ok_or(Error::CorruptHash)?;
      if digit == 0 {
        continue;
      }
      let level = u8::try_from(idx + 1).map_err(|_| Error::TooLarge)?;
      let mut begin_prefix = Vec::with_capacity(idx + 1);
      begin_prefix.extend_from_slice(&target[..idx]);
      begin_prefix.push(0);
      let mut end_prefix = begin_prefix.clone();
      *end_prefix.last_mut().ok_or(Error::CorruptHash)? = digit;
      let begin = self.expiry_key_of(version, level, &begin_prefix);
      let end = self.expiry_key_of(version, level, &end_prefix);
      let pair_li = self
        .view_scan(view, &begin, &end, EXPIRY_SIBLING_PAGE)
        .await?;
      for (_, raw) in pair_li {
        cnt = cnt.saturating_add(expiry_count_decode(&raw)?);
      }
    }
    let leaf = self.expiry_key_of(version, HASH_EXPIRY_LEVEL_CNT, &target);
    let raw = self
      .view_get_li(view, vec![leaf])
      .await?
      .into_iter()
      .next()
      .flatten();
    if let Some(raw) = raw {
      cnt = cnt.saturating_add(expiry_count_decode(&raw)?);
    }
    Ok(cnt)
  }

  /// Finds the next stored deadline at or past `from` that remains after
  /// applying `deadline_delta`, or zero when no deadline remains.
  ///
  /// Forward search starts at `from` inclusive; reverse search starts at `from`
  /// inclusive and walks down. Only called when `from` is the current extreme
  /// bound that this command may remove, so an interior removal never scans.
  pub(crate) async fn hash_expiry_bound(
    &self,
    view: &View<'_, B>,
    version: u64,
    from: u64,
    reverse: bool,
    deadline_delta: &HashMap<u64, i64>,
  ) -> Result<u64> {
    let prefix = self.expiry_prefix_of(version);
    let start = self.expiry_key_of(version, HASH_EXPIRY_LEVEL_CNT, &0_u64.to_be_bytes());
    let end = sub_key(
      self.org_id,
      self.phys_db.get(),
      version,
      SubTag::Expiry,
      &[HASH_EXPIRY_LEVEL_CNT + 1],
    );
    let from_key = self.expiry_key_of(version, HASH_EXPIRY_LEVEL_CNT, &from.to_be_bytes());
    let mut cursor = if reverse {
      let mut key = from_key;
      key.push(0);
      key
    } else {
      from_key
    };
    loop {
      let pair_li = if reverse {
        self
          .view_scan_reverse(view, &start, &cursor, EXPIRY_BOUND_PAGE)
          .await?
      } else {
        self
          .view_scan(view, &cursor, &end, EXPIRY_BOUND_PAGE)
          .await?
      };
      if pair_li.is_empty() {
        return Ok(0);
      }
      let page_len = pair_li.len();
      for (row_key, raw) in &pair_li {
        let payload = row_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptHash)?;
        if payload.len() != EXPIRY_LEAF_PAYLOAD_LEN
          || payload.first().copied() != Some(HASH_EXPIRY_LEVEL_CNT)
        {
          return Err(Error::CorruptHash);
        }
        let deadline = u64::from_be_bytes(
          payload[1..EXPIRY_LEAF_PAYLOAD_LEN]
            .try_into()
            .map_err(|_| Error::CorruptHash)?,
        );
        let stored = expiry_count_decode(raw)?;
        let delta = match deadline_delta.get(&deadline) {
          Some(delta) => *delta,
          None => 0,
        };
        let remaining = i128::from(stored) + i128::from(delta);
        if remaining > 0 {
          return Ok(deadline);
        }
      }
      let last = pair_li.last().ok_or(Error::CorruptHash)?;
      if reverse {
        if last.0.as_slice() <= start.as_slice() {
          return Ok(0);
        }
        cursor = last.0.clone();
      } else {
        if last.0.as_slice() >= end.as_slice() {
          return Ok(0);
        }
        cursor = last.0.clone();
        cursor.push(0);
      }
      if page_len < EXPIRY_BOUND_PAGE as usize {
        return Ok(0);
      }
    }
  }
}
