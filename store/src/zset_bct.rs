//! Multi-level dynamic anchor directory of large sorted sets.
//!
//! The tree is absent until the first rank query of a set that exceeds
//! [`ZSET_BCT_MIN_CARD`], so timestamp and delayed-queue workloads that only
//! call `ZADD`, `ZREM`, `ZRANGEBYSCORE` or `ZPOPMIN` never pay a tree write.
//! Once materialized, level zero holds leaf buckets whose start is a
//! prefix-free `(score, member)` order key, so equal-score members split on
//! member boundaries. Higher levels group consecutive nodes with a bounded
//! fanout. Every node spreads its count and byte weight over
//! [`ZSET_BCT_SHARD_CNT`] shard rows keyed by the contributing element, so
//! concurrent writers never serialize on one root or bucket count.

use anydb_kv::{KvClient, MutOp, MutationEntry};
use ihash::HashMap;
use zerocopy::byteorder::big_endian::U64;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType, decode_meta, encode_meta,
  store::View,
  zset::{
    ZSET_BCT_LEAF_BYTE_MAX, ZSET_BCT_LEAF_BYTE_MIN, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEAF_MIN,
    ZSET_BCT_MIN_CARD, ZSET_BCT_SHARD_CNT_USIZE, zset_bct_level_cnt, zset_bct_order_key,
    zset_header_decode,
  },
  zset_bct_root::{zset_bct_locate_idx, zset_bct_locate_idx_or_first},
};

pub(crate) mod model;

#[cfg(test)]
mod alert;
mod build;
mod dir;
mod fix;
mod select;

#[cfg(test)]
use self::alert::{
  ALERT_CORRUPT, ALERT_FAILED, ALERT_QUARANTINE_FAILED, ALERT_RETRY_EXHAUSTED, pause_gate,
  push_alert,
};
use self::{
  fix::ZBctFixer,
  model::{ZBctMetric, ZBctNode, ZBctNodeKey, zset_bct_elem_byte_cnt, zset_bct_shard_of},
};

/// Largest number of splits and merges applied by one maintenance pass.
const BCT_REBALANCE_BUDGET: usize = 64;
/// Largest number of directory maintenance scan steps in one pass.
///
/// One step covers one hint at one directory level, including its locate and
/// repeat scans. Each level scan reads one node range of at most
/// [`crate::zset::ZSET_BCT_ROOT_FANOUT`] children and
/// [`crate::zset::ZSET_BCT_SHARD_CNT`] shard rows per child, so the total
/// maintenance scan work stays bounded by this constant and the fanout.
const BCT_DIR_SCAN_BUDGET: usize = BCT_REBALANCE_BUDGET * 32;
/// Attempts of one post-commit maintenance pass.
const BCT_MAINTAIN_RETRY: usize = 3;

/// One score transition applied to the tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ZBctChange {
  /// Sortable score before the mutation, if the member existed.
  pub old_sortable: Option<u64>,
  /// Sortable score after the mutation, if the member still exists.
  pub new_sortable: Option<u64>,
  /// Member bytes shared by the old and new index position.
  pub member: Vec<u8>,
}

impl ZBctChange {
  /// Builds one score transition.
  #[inline]
  #[must_use]
  pub(crate) fn new(old_sortable: Option<u64>, new_sortable: Option<u64>, member: Vec<u8>) -> Self {
    Self {
      old_sortable,
      new_sortable,
      member,
    }
  }
}

/// Aggregated signed delta fields of one order key.
struct ZBctDeltaAgg {
  /// Signed element count delta.
  count: i64,
  /// Signed weighted byte delta.
  byte_cnt: i64,
  /// Shard row selected by the element hash.
  shard: u8,
}

/// One aggregated signed delta at one encoded order key.
#[derive(Debug, Clone)]
struct ZBctDeltaKey {
  /// Encoded order key of the moved element.
  key: Vec<u8>,
  /// Shard row selected by the element hash.
  shard: u8,
  /// Signed element count delta.
  count: i64,
  /// Signed weighted byte delta.
  byte_cnt: i64,
}

/// One directory node work item during a batched apply pass.
struct ZBctWork {
  /// Directory level of the node.
  level: u8,
  /// Snapshot node loaded before any staged mutation.
  node: ZBctNode,
  /// Exclusive end of the parent range for the node's children.
  range_end: Option<Vec<u8>>,
  /// Sorted key deltas assigned to this node.
  key_li: Vec<ZBctDeltaKey>,
}

/// One rewritten node staged for the final mutation diff.
struct ZBctDirty {
  /// Directory level of the node.
  level: u8,
  /// Snapshot start key.
  old_start: Vec<u8>,
  /// Start key after the pass.
  new_start: Vec<u8>,
  /// Snapshot cells.
  old_cell: [ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
  /// Cells after the pass.
  cell: [ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Runs the post-commit tree maintenance as a bounded best effort.
  ///
  /// The caller already committed its primary write, so no maintenance failure
  /// may surface as a command error and make the client replay that write. The
  /// pass is fenced by `expected_version`: a key that was replaced, expired or
  /// retyped after the commit is left untouched. Retryable conflicts are
  /// absorbed by a bounded retry; any remaining failure is reported through the
  /// out-of-band alert queue and the untrusted tree is disabled so later rank
  /// queries fall back to the exact index scan instead of trusting bad counts.
  pub(crate) async fn zset_bct_maintain(
    &self,
    key: &[u8],
    expected_version: u64,
    hint_li: &[Vec<u8>],
  ) {
    if crate::multi_txn_active::<B>() {
      return;
    }
    #[cfg(test)]
    pause_gate().await;
    for _ in 0..BCT_MAINTAIN_RETRY {
      match self
        .zset_bct_rebalance(key, expected_version, hint_li)
        .await
      {
        Ok(()) => return,
        Err(Error::Kv(err)) if err.is_retryable() => {}
        Err(err) => {
          #[cfg(test)]
          {
            let kind = match err {
              Error::CorruptMeta | Error::CorruptZSet => ALERT_CORRUPT,
              _ => ALERT_FAILED,
            };
            push_alert(key, expected_version, kind);
          }
          let _ = err;
          self.zset_bct_quarantine(key, expected_version).await;
          return;
        }
      }
    }
    #[cfg(test)]
    push_alert(key, expected_version, ALERT_RETRY_EXHAUSTED);
    self.zset_bct_quarantine(key, expected_version).await;
  }

  /// Disables an untrusted tree after a bounded maintenance failure.
  async fn zset_bct_quarantine(&self, key: &[u8], expected_version: u64) {
    for _ in 0..BCT_MAINTAIN_RETRY {
      match self.zset_bct_quarantine_once(key, expected_version).await {
        Ok(()) => return,
        Err(Error::Kv(err)) if err.is_retryable() => {}
        Err(_) => {
          #[cfg(test)]
          push_alert(key, expected_version, ALERT_QUARANTINE_FAILED);
          return;
        }
      }
    }
    #[cfg(test)]
    push_alert(key, expected_version, ALERT_QUARANTINE_FAILED);
  }

  /// Clears the BCT flag of the fenced container in one small transaction.
  ///
  /// Clearing the flag makes every rank query use the exact index scan and lets
  /// the next rank query rebuild the tree from that exact source. The stale
  /// anchor rows stay behind until that rebuild replaces them.
  async fn zset_bct_quarantine_once(&self, key: &[u8], expected_version: u64) -> Result<()> {
    let txn = self.begin_standalone_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let (mut meta_li, _expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(mut meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if !zset_bct_fence_matches(&meta, expected_version) {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    meta.set_bct_enabled(false);
    self.push_meta(key, &meta, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await
  }

  /// Applies score transitions to every directory level along each key path.
  ///
  /// Each delta lands on the shard row selected by the moved element's own
  /// hash at every level, so a hot leaf never serializes on a single root
  /// count. Nodes are loaded once per touched path, mutated in memory and
  /// written as a shard-level diff. Returns every directory node start whose
  /// first child disappeared in this write, plus one bucket hint when a leaf
  /// crossed its count or byte bounds, so the post-commit pass repairs every
  /// affected directory path instead of a single location.
  pub(crate) async fn zset_bct_apply(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    change_li: &[ZBctChange],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<Vec<u8>>> {
    if !meta.bct_enabled() || change_li.is_empty() {
      return Ok(Vec::new());
    }
    let delta_li = build_delta_li(change_li)?;
    if delta_li.is_empty() {
      return Ok(Vec::new());
    }
    let version = meta.version;
    let top = zset_bct_level_cnt(meta)?;
    let top_node_li = self
      .zset_bct_level_node_li(view, version, top, None, None)
      .await?;
    if top_node_li.is_empty() {
      return Ok(
        delta_li
          .first()
          .map(|delta| vec![delta.key.clone()])
          .unwrap_or_default(),
      );
    }
    let mut top_group_li: Vec<Vec<ZBctDeltaKey>> = vec![Vec::new(); top_node_li.len()];
    for delta in delta_li {
      let idx = zset_bct_locate_idx_or_first(&top_node_li, &delta.key);
      if let Some(group) = top_group_li.get_mut(idx) {
        group.push(delta);
      }
    }
    let mut stack = Vec::new();
    for (idx, key_li) in top_group_li.into_iter().enumerate() {
      if key_li.is_empty() {
        continue;
      }
      let Some(node) = top_node_li.get(idx).cloned() else {
        return Err(Error::CorruptZSet);
      };
      let range_end = top_node_li.get(idx + 1).map(|next| next.start.clone());
      stack.push(ZBctWork {
        level: top,
        node,
        range_end,
        key_li,
      });
    }
    let mut dirty_li: Vec<ZBctDirty> = Vec::new();
    let mut leaf_row_delta = 0_i64;
    let mut hint_li: Vec<Vec<u8>> = Vec::new();
    while let Some(work) = stack.pop() {
      let old_start = work.node.start.clone();
      let mut new_start = old_start.clone();
      let old_cell = work.node.cell;
      let mut cell = old_cell;
      let start_removed = work
        .key_li
        .iter()
        .any(|delta| delta.key == old_start && delta.count < 0);
      if work.level == 0 {
        for delta in &work.key_li {
          if let Some(slot) = cell.get_mut(usize::from(delta.shard)) {
            slot.shift(delta.count, delta.byte_cnt);
          }
        }
        if let Some(first) = work.key_li.first()
          && first.key.as_slice() < old_start.as_slice()
        {
          new_start = first.key.clone();
        }
        if zset_bct_leaf_needs_rebalance(&cell) {
          if cell.iter().all(|slot| slot.is_zero()) {
            hint_li.push(old_start.clone());
          } else {
            hint_li.push(new_start.clone());
          }
        }
        leaf_row_delta = leaf_row_delta
          .saturating_add(zset_bct_row_cnt(&cell).saturating_sub(zset_bct_row_cnt(&old_cell)));
        dirty_li.push(ZBctDirty {
          level: 0,
          old_start,
          new_start,
          old_cell,
          cell,
        });
        continue;
      }
      for delta in &work.key_li {
        if let Some(slot) = cell.get_mut(usize::from(delta.shard)) {
          slot.shift(delta.count, delta.byte_cnt);
        }
      }
      if let Some(first) = work.key_li.first()
        && first.key.as_slice() < old_start.as_slice()
      {
        new_start = first.key.clone();
      }
      let node_survives = !cell.iter().all(|slot| slot.is_zero());
      if start_removed && new_start == old_start && node_survives {
        hint_li.push(old_start.clone());
      }
      dirty_li.push(ZBctDirty {
        level: work.level,
        old_start: old_start.clone(),
        new_start,
        old_cell,
        cell,
      });
      let child_level = work.level - 1;
      let child_li = self
        .zset_bct_level_node_li(
          view,
          version,
          child_level,
          Some(&old_start),
          work.range_end.as_deref(),
        )
        .await?;
      if child_li.is_empty() {
        return Err(Error::CorruptZSet);
      }
      let mut child_group_li: Vec<Vec<ZBctDeltaKey>> = vec![Vec::new(); child_li.len()];
      for delta in work.key_li {
        let idx = zset_bct_locate_idx_or_first(&child_li, &delta.key);
        if let Some(group) = child_group_li.get_mut(idx) {
          group.push(delta);
        }
      }
      for (idx, key_li) in child_group_li.into_iter().enumerate() {
        if key_li.is_empty() {
          continue;
        }
        let Some(node) = child_li.get(idx).cloned() else {
          return Err(Error::CorruptZSet);
        };
        let range_end = child_li
          .get(idx + 1)
          .map(|next| next.start.clone())
          .or_else(|| work.range_end.clone());
        stack.push(ZBctWork {
          level: child_level,
          node,
          range_end,
          key_li,
        });
      }
    }
    // A parent whose old start lost its first child node entirely keeps that
    // stale key when the deleted child key itself is no longer part of this
    // batch, so also derive a hint from the structural child result.
    for dirty in &dirty_li {
      if dirty.level == 0
        || dirty.new_start != dirty.old_start
        || dirty.cell.iter().all(|slot| slot.is_zero())
      {
        continue;
      }
      let child_level = dirty.level - 1;
      let child_gone = dirty_li.iter().any(|child| {
        child.level == child_level
          && child.old_start == dirty.old_start
          && child.cell.iter().all(|slot| slot.is_zero())
      });
      if child_gone {
        hint_li.push(dirty.old_start.clone());
      }
    }
    let zero = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
    for dirty in dirty_li {
      if dirty.old_start != dirty.new_start {
        self.zset_bct_delete_node_row(
          version,
          dirty.level,
          &dirty.old_start,
          &dirty.old_cell,
          mutation_li,
        );
        self.zset_bct_write_node_diff(
          ZBctNodeKey {
            version,
            level: dirty.level,
            start: &dirty.new_start,
          },
          &zero,
          &dirty.cell,
          mutation_li,
        );
      } else {
        self.zset_bct_write_node_diff(
          ZBctNodeKey {
            version,
            level: dirty.level,
            start: &dirty.old_start,
          },
          &dirty.old_cell,
          &dirty.cell,
          mutation_li,
        );
      }
    }
    if leaf_row_delta != 0 {
      self.zset_bct_patch_leaf_cnt(key, meta, leaf_row_delta, mutation_li)?;
    }
    hint_li.sort();
    hint_li.dedup();
    Ok(hint_li)
  }

  /// Adds a leaf shard-row delta to the leaf anchor count of the staged
  /// metadata row, preserving every other field staged by the command.
  fn zset_bct_patch_leaf_cnt(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    delta: i64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    self.zset_bct_patch_meta(key, meta, mutation_li, |next| {
      let mut header = zset_header_decode(next)?;
      header.leaf_cnt = U64::new(header.leaf_cnt.get().saturating_add_signed(delta));
      header.encode(next);
      Ok(())
    })
  }

  /// Applies one metadata patch to the staged metadata row when present, or
  /// stages a fresh metadata row otherwise.
  fn zset_bct_patch_meta<F>(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
    patch: F,
  ) -> Result<()>
  where
    F: FnOnce(&mut ValkeyMeta) -> Result<()>,
  {
    let meta_key = self.meta_key_of(key);
    if let Some(entry) = mutation_li
      .iter_mut()
      .rev()
      .find(|entry| entry.key == meta_key && entry.op == MutOp::Put)
    {
      let mut next = decode_meta(&entry.value)?;
      patch(&mut next)?;
      entry.value = encode_meta(&next)?;
      return Ok(());
    }
    let mut next = meta.clone();
    patch(&mut next)?;
    self.push_meta(key, &next, mutation_li)
  }

  /// Splits and merges out-of-range buckets after the metadata commit.
  ///
  /// The pass never loads the whole leaf level into memory: one paged sweep
  /// folds raw shard rows into bucket anchors and collects the out-of-range
  /// starts, then every fix reads only its own finite shard rows and its
  /// neighbour. Even without a bucket fix it repairs every directory start
  /// reported by the write and collapses redundant levels. It first fences the
  /// container by `expected_version`, kind and expiry, so a key that was
  /// replaced after the primary commit is never touched.
  pub(crate) async fn zset_bct_rebalance(
    &self,
    key: &[u8],
    expected_version: u64,
    hint_li: &[Vec<u8>],
  ) -> Result<()> {
    let txn = self.begin_standalone_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let (mut meta_li, _expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if !zset_bct_fence_matches(&meta, expected_version) {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    let old_leaf_cnt = zset_header_decode(&meta)?.leaf_cnt.get();
    let top = zset_bct_level_cnt(&meta)?;
    let mut budget = BCT_REBALANCE_BUDGET;
    let mut fixer = ZBctFixer::new(self, meta.version, top, &mut mutation_li);
    let mut work_li = Vec::with_capacity(hint_li.len());
    for hint in hint_li {
      if let Some(bucket_start) = fixer.locate_level_start(&view, 0, hint).await? {
        work_li.push(bucket_start);
      }
    }
    work_li.sort();
    work_li.dedup();
    if work_li.is_empty()
      && old_leaf_cnt == 0
      && self.zset_card_view(&view, &meta).await? > ZSET_BCT_MIN_CARD
    {
      drop(fixer);
      self
        .zset_bct_build(&view, key, &meta, &mut mutation_li)
        .await?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    let mut idx = 0_usize;
    while idx < work_li.len() && budget > 0 {
      let start = work_li.get(idx).cloned().ok_or(Error::CorruptZSet)?;
      idx += 1;
      let next_li = fixer.fix_bucket(&view, &start, &mut budget).await?;
      for next_start in next_li {
        work_li.push(next_start);
      }
    }
    fixer.normalize_directory(&view, hint_li).await?;
    let (changed, row_delta, new_top) = fixer.finish();
    let leaf_cnt = old_leaf_cnt.saturating_add_signed(row_delta);
    if changed || row_delta != 0 || new_top != top {
      let mut next_meta = meta;
      let mut header = zset_header_decode(&next_meta)?;
      header.leaf_cnt = U64::new(leaf_cnt);
      header.level_cnt = U64::new(u64::from(new_top));
      header.encode(&mut next_meta);
      self.push_meta(key, &next_meta, &mut mutation_li)?;
    }
    self.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// Exact ascending rank of one index position.
  pub(crate) async fn zset_bct_rank(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    sortable: u64,
    member: &[u8],
  ) -> Result<u64> {
    let target = zset_bct_order_key(sortable, member);
    let top = zset_bct_level_cnt(meta)?;
    let mut rank = 0_u64;
    let mut begin: Option<Vec<u8>> = None;
    let mut range_end: Option<Vec<u8>> = None;
    for level in (0..=top).rev() {
      let node_li = self
        .zset_bct_level_node_li(
          view,
          meta.version,
          level,
          begin.as_deref(),
          range_end.as_deref(),
        )
        .await?;
      if node_li.is_empty() {
        return Err(Error::CorruptZSet);
      }
      let Some(idx) = zset_bct_locate_idx(&node_li, &target) else {
        return Err(Error::CorruptZSet);
      };
      for node in &node_li[..idx] {
        rank = rank.saturating_add(node.total_count());
      }
      let node = node_li.get(idx).ok_or(Error::CorruptZSet)?;
      begin = Some(node.start.clone());
      range_end = node_li
        .get(idx + 1)
        .map(|next| next.start.clone())
        .or(range_end);
      if level == 0 {
        let start_key = self.zset_bct_index_key_of_order(meta.version, &node.start)?;
        let end_key = self.zset_bct_index_key_of_order(meta.version, &target)?;
        if start_key < end_key {
          rank = rank.saturating_add(self.zset_count_range(view, &start_key, &end_key).await?);
        }
        return Ok(rank);
      }
    }
    Ok(rank)
  }
}

/// Number of nonzero shard rows carried by one cell array.
fn zset_bct_row_cnt(cell: &[ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE]) -> i64 {
  let mut cnt = 0_i64;
  for slot in cell {
    if !slot.is_zero() {
      cnt = cnt.saturating_add(1);
    }
  }
  cnt
}

/// Whether one leaf node needs the post-commit rebalance pass.
fn zset_bct_leaf_needs_rebalance(cell: &[ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE]) -> bool {
  let mut count = 0_u64;
  let mut byte_cnt = 0_u64;
  for slot in cell {
    count = count.saturating_add(slot.count);
    byte_cnt = byte_cnt.saturating_add(slot.byte_cnt);
  }
  count == 0
    || count > ZSET_BCT_LEAF_MAX
    || byte_cnt > ZSET_BCT_LEAF_BYTE_MAX
    || (count < ZSET_BCT_LEAF_MIN && byte_cnt < ZSET_BCT_LEAF_BYTE_MIN)
}

/// Builds the sorted aggregated delta list of one score-change batch.
fn build_delta_li(change_li: &[ZBctChange]) -> Result<Vec<ZBctDeltaKey>> {
  let mut map: HashMap<Vec<u8>, ZBctDeltaAgg> = HashMap::default();
  for change in change_li {
    let weight =
      i64::try_from(zset_bct_elem_byte_cnt(&change.member)).map_err(|_| Error::TooLarge)?;
    if let Some(sortable) = change.old_sortable {
      let key = zset_bct_order_key(sortable, &change.member);
      let shard = zset_bct_shard_of(sortable, &change.member);
      let slot = map.entry(key).or_insert(ZBctDeltaAgg {
        count: 0,
        byte_cnt: 0,
        shard,
      });
      slot.count = slot.count.saturating_sub(1);
      slot.byte_cnt = slot.byte_cnt.saturating_sub(weight);
    }
    if let Some(sortable) = change.new_sortable {
      let key = zset_bct_order_key(sortable, &change.member);
      let shard = zset_bct_shard_of(sortable, &change.member);
      let slot = map.entry(key).or_insert(ZBctDeltaAgg {
        count: 0,
        byte_cnt: 0,
        shard,
      });
      slot.count = slot.count.saturating_add(1);
      slot.byte_cnt = slot.byte_cnt.saturating_add(weight);
    }
  }
  let mut out: Vec<ZBctDeltaKey> = map
    .into_iter()
    .filter(|(_, agg)| agg.count != 0 || agg.byte_cnt != 0)
    .map(|(key, agg)| ZBctDeltaKey {
      key,
      shard: agg.shard,
      count: agg.count,
      byte_cnt: agg.byte_cnt,
    })
    .collect();
  out.sort_unstable_by(|left, right| left.key.cmp(&right.key));
  Ok(out)
}

/// Whether a reloaded metadata row still names the container the primary write
/// committed into.
///
/// `load_meta_view` already turns an expired slot into `None`, so this check
/// covers the remaining fence dimensions: a retyped key or a new version under
/// the same name must never receive the old container's tree maintenance.
fn zset_bct_fence_matches(meta: &ValkeyMeta, expected_version: u64) -> bool {
  meta.kind == ValkeyType::ZSet && meta.version == expected_version && meta.bct_enabled()
}
