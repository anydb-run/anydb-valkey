//! Directory level maintenance for splits, merges and level collapse.
//!
//! Every node above the leaf level groups a bounded fanout of consecutive
//! children. A leaf split inserts one child into its parent chain and splits
//! any parent group that exceeds the fanout, creating a new root when the top
//! splits. A leaf merge removes a child and locally folds adjacent directory
//! nodes whose children fit one node, then collapses redundant top levels.

use anydb_kv::KvClient;

use super::{
  fix::ZBctFixer,
  model::{ZBctMetric, ZBctNode},
};
use crate::{
  Error, Result,
  store::View,
  zset::{ZSET_BCT_LEVEL_MAX, ZSET_BCT_ROOT_FANOUT, ZSET_BCT_SHARD_CNT_USIZE},
  zset_bct_root::zset_bct_locate_idx,
};

impl<B: KvClient + 'static> ZBctFixer<'_, B> {
  /// Computes the ancestor node start of `key` at every directory level.
  pub(super) async fn ancestor_path(
    &self,
    view: &View<'_, B>,
    key: &[u8],
  ) -> Result<Vec<Option<Vec<u8>>>> {
    let mut path = vec![None; usize::from(self.top).saturating_add(1)];
    let mut begin: Option<Vec<u8>> = None;
    let mut range_end: Option<Vec<u8>> = None;
    for level in (1..=self.top).rev() {
      let node_li = self
        .level_node_li(view, level, begin.as_deref(), range_end.as_deref())
        .await?;
      let Some(idx) = zset_bct_locate_idx(&node_li, key) else {
        return Err(Error::CorruptZSet);
      };
      let Some(node) = node_li.get(idx) else {
        return Err(Error::CorruptZSet);
      };
      if let Some(slot) = path.get_mut(usize::from(level)) {
        *slot = Some(node.start.clone());
      }
      let next_end = node_li
        .get(idx + 1)
        .map(|next| next.start.clone())
        .or(range_end);
      begin = Some(node.start.clone());
      range_end = next_end;
    }
    Ok(path)
  }

  /// Reads one level with staged node replacements applied.
  pub(super) async fn level_node_li(
    &self,
    view: &View<'_, B>,
    level: u8,
    begin: Option<&[u8]>,
    end: Option<&[u8]>,
  ) -> Result<Vec<ZBctNode>> {
    let mut node_li = self
      .store
      .zset_bct_level_node_li(view, self.version, level, begin, end)
      .await?;
    for ((row_level, start), state) in &self.state {
      if *row_level != level {
        continue;
      }
      if begin.is_some_and(|begin| start.as_slice() < begin)
        || end.is_some_and(|end| start.as_slice() >= end)
      {
        continue;
      }
      node_li.retain(|node| node.start != *start);
      if !state.cell.iter().all(|cell| cell.is_zero()) {
        node_li.push(ZBctNode {
          start: start.clone(),
          cell: state.cell,
        });
      }
    }
    node_li.sort_by(|left, right| left.start.cmp(&right.start));
    Ok(node_li)
  }

  /// Adds or subtracts one cell array from an ancestor node.
  pub(super) async fn apply_node_delta(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
    delta: &[ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
    add: bool,
  ) -> Result<()> {
    self.ensure_loaded(view, level, start).await?;
    let state = self
      .state
      .get_mut(&(level, start.to_vec()))
      .ok_or(Error::CorruptZSet)?;
    for (slot, delta) in state.cell.iter_mut().zip(delta.iter()) {
      if add {
        slot.add(*delta);
      } else {
        slot.sub(*delta);
      }
    }
    Ok(())
  }

  /// Merges the right node of one level into its left sibling and moves the
  /// right cells through their directory ancestors.
  pub(super) async fn merge_node_pair(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    left_start: &[u8],
    right_start: &[u8],
  ) -> Result<()> {
    let left_node = self
      .load_node(view, level, left_start)
      .await?
      .ok_or(Error::CorruptZSet)?;
    let right_node = self
      .load_node(view, level, right_start)
      .await?
      .ok_or(Error::CorruptZSet)?;
    let mut combined = left_node.cell;
    for (slot, right) in combined.iter_mut().zip(right_node.cell.iter()) {
      slot.add(*right);
    }
    let move_cell = right_node.cell;
    let left_path = self.ancestor_path(view, left_start).await?;
    let right_path = self.ancestor_path(view, right_start).await?;
    let zero = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
    self.set_loaded_cell(level, left_start, combined)?;
    self.set_loaded_cell(level, right_start, zero)?;
    for lvl in (level.saturating_add(1))..=self.top {
      let left_ancestor = left_path.get(usize::from(lvl)).and_then(Option::as_deref);
      let right_ancestor = right_path.get(usize::from(lvl)).and_then(Option::as_deref);
      match (left_ancestor, right_ancestor) {
        (Some(left_key), Some(right_key)) if left_key != right_key => {
          self
            .apply_node_delta(view, lvl, left_key, &move_cell, true)
            .await?;
          self
            .apply_node_delta(view, lvl, right_key, &move_cell, false)
            .await?;
        }
        (Some(_), Some(_)) => {}
        _ => return Err(Error::CorruptZSet),
      }
    }
    self
      .relocate_first_child(view, &right_path, level.saturating_add(1))
      .await
  }

  /// Repairs the first-child start of every ancestor on a removed node path.
  ///
  /// Each ancestor is checked against its first surviving child after the
  /// removal, not only against the removed start, so an older stale lower
  /// bound is corrected as well. A node that itself vanished is skipped and
  /// its parent is corrected on the next level.
  async fn relocate_first_child(
    &mut self,
    view: &View<'_, B>,
    right_path: &[Option<Vec<u8>>],
    start_level: u8,
  ) -> Result<()> {
    if start_level > self.top {
      return Ok(());
    }
    for level in start_level..=self.top {
      let Some(path_start) = right_path
        .get(usize::from(level))
        .and_then(Option::as_deref)
      else {
        break;
      };
      if self.load_node(view, level, path_start).await?.is_none() {
        continue;
      }
      let next = self.next_start(view, level, path_start).await?;
      let child_li = self
        .level_node_li(view, level - 1, Some(path_start), next.as_deref())
        .await?;
      let Some(first) = child_li.first() else {
        return Err(Error::CorruptZSet);
      };
      if first.start.as_slice() != path_start {
        self.rekey_node(level, path_start, &first.start)?;
      }
    }
    Ok(())
  }

  /// Splits any parent group that overflowed after inserting one child node.
  pub(super) async fn propagate_split(
    &mut self,
    view: &View<'_, B>,
    child_level: u8,
    inserted_start: &[u8],
  ) -> Result<()> {
    let fanout = usize::try_from(ZSET_BCT_ROOT_FANOUT)
      .map_err(|_| Error::TooLarge)?
      .max(1);
    let mut level = child_level;
    let mut inserted = inserted_start.to_vec();
    loop {
      let parent_level = level.checked_add(1).ok_or(Error::CorruptZSet)?;
      if parent_level > self.top {
        return Err(Error::CorruptZSet);
      }
      let path = self.ancestor_path(view, &inserted).await?;
      let parent_start = path
        .get(usize::from(parent_level))
        .and_then(|slot| slot.clone())
        .ok_or(Error::CorruptZSet)?;
      let next_parent = self.next_start(view, parent_level, &parent_start).await?;
      let child_li = self
        .level_node_li(view, level, Some(&parent_start), next_parent.as_deref())
        .await?;
      if child_li.len() <= fanout {
        return Ok(());
      }
      if child_li.len() > fanout.saturating_mul(2) {
        return Err(Error::TooLarge);
      }
      let split_idx = child_li.len() / 2;
      let right_child_li = child_li.get(split_idx..).ok_or(Error::CorruptZSet)?;
      let right_start = right_child_li
        .first()
        .ok_or(Error::CorruptZSet)?
        .start
        .clone();
      let mut right_cell = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
      for child in right_child_li {
        for (slot, cell) in right_cell.iter_mut().zip(child.cell.iter()) {
          slot.add(*cell);
        }
      }
      let parent_node = self
        .load_node(view, parent_level, &parent_start)
        .await?
        .ok_or(Error::CorruptZSet)?;
      let mut left_cell = parent_node.cell;
      for (slot, right) in left_cell.iter_mut().zip(right_cell.iter()) {
        slot.sub(*right);
      }
      self.set_loaded_cell(parent_level, &parent_start, left_cell)?;
      self
        .create_node(view, parent_level, &right_start, right_cell)
        .await?;
      if parent_level == self.top {
        let top_li = self.level_node_li(view, parent_level, None, None).await?;
        let first = top_li.first().ok_or(Error::CorruptZSet)?;
        let root_start = first.start.clone();
        let mut root_cell = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
        for node in &top_li {
          for (slot, cell) in root_cell.iter_mut().zip(node.cell.iter()) {
            slot.add(*cell);
          }
        }
        let new_top = parent_level.checked_add(1).ok_or(Error::TooLarge)?;
        if new_top > ZSET_BCT_LEVEL_MAX {
          return Err(Error::TooLarge);
        }
        self
          .create_node(view, new_top, &root_start, root_cell)
          .await?;
        self.top = new_top;
        return Ok(());
      }
      level = parent_level;
      inserted = right_start;
    }
  }

  /// Repairs stale first-child starts and merges sparse adjacent directory
  /// nodes for every affected write start, then collapses redundant top
  /// levels. Each start is repaired at every level above the leaf, so one
  /// batch that emptied several directory heads leaves no stale anchor behind.
  /// Every hint-level step and every merge consumes one unit of a bounded
  /// directory budget; exceeding it fails the maintenance pass so the tree is
  /// quarantined instead of scanning without bound.
  pub(super) async fn normalize_directory(
    &mut self,
    view: &View<'_, B>,
    hint_li: &[Vec<u8>],
  ) -> Result<()> {
    for hint in hint_li {
      for level in 1..=self.top {
        if self.dir_scan_budget == 0 {
          return Err(Error::TooLarge);
        }
        self.dir_scan_budget -= 1;
        let Some(mut start) = self.locate_level_start(view, level, hint).await? else {
          continue;
        };
        start = self.repair_level_start(view, level, &start).await?;
        while self.dir_budget > 0 {
          if self.dir_scan_budget == 0 {
            return Err(Error::TooLarge);
          }
          self.dir_scan_budget -= 1;
          if !self.try_merge_dir_at(view, level, &start).await? {
            break;
          }
          self.dir_budget -= 1;
          let Some(next_start) = self.locate_level_start(view, level, hint).await? else {
            break;
          };
          start = self.repair_level_start(view, level, &next_start).await?;
        }
      }
    }
    self.collapse_top(view).await
  }

  /// Finds the existing directory node at `level` nearest to `hint`.
  pub(super) async fn locate_level_start(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    hint: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    if self.load_node(view, level, hint).await?.is_some() {
      return Ok(Some(hint.to_vec()));
    }
    if let Some(prev) = self.prev_start(view, level, hint).await? {
      return Ok(Some(prev));
    }
    self.next_start(view, level, hint).await
  }

  /// Resets one existing directory node start to its first surviving child.
  async fn repair_level_start(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
  ) -> Result<Vec<u8>> {
    if self.load_node(view, level, start).await?.is_none() {
      return Err(Error::CorruptZSet);
    }
    let next = self.next_start(view, level, start).await?;
    let child_li = self
      .level_node_li(view, level - 1, Some(start), next.as_deref())
      .await?;
    let Some(first) = child_li.first() else {
      return Err(Error::CorruptZSet);
    };
    if first.start.as_slice() != start {
      self.rekey_node(level, start, &first.start)?;
      return Ok(first.start.clone());
    }
    Ok(start.to_vec())
  }

  /// Tries to merge the node at `start` with one adjacent sibling whose
  /// combined children fit a single directory node.
  async fn try_merge_dir_at(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
  ) -> Result<bool> {
    let fanout = usize::try_from(ZSET_BCT_ROOT_FANOUT)
      .map_err(|_| Error::TooLarge)?
      .max(1);
    let next = self.next_start(view, level, start).await?;
    let a_cnt = self
      .dir_child_cnt(view, level, start, next.as_deref())
      .await?;
    if let Some(next_start) = next {
      let next_next = self.next_start(view, level, &next_start).await?;
      let b_cnt = self
        .dir_child_cnt(view, level, &next_start, next_next.as_deref())
        .await?;
      if a_cnt.saturating_add(b_cnt) <= fanout {
        self
          .merge_node_pair(view, level, start, &next_start)
          .await?;
        return Ok(true);
      }
    }
    if let Some(prev) = self.prev_start(view, level, start).await? {
      let p_cnt = self.dir_child_cnt(view, level, &prev, Some(start)).await?;
      if p_cnt.saturating_add(a_cnt) <= fanout {
        self.merge_node_pair(view, level, &prev, start).await?;
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Counts children of one directory node range.
  async fn dir_child_cnt(
    &self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
    end: Option<&[u8]>,
  ) -> Result<usize> {
    if let Some(end) = end
      && start >= end
    {
      return Ok(0);
    }
    let child_level = level.checked_sub(1).ok_or(Error::CorruptZSet)?;
    let child_li = self
      .level_node_li(view, child_level, Some(start), end)
      .await?;
    Ok(child_li.len())
  }

  /// Removes redundant top levels while one child node already covers the top.
  async fn collapse_top(&mut self, view: &View<'_, B>) -> Result<()> {
    while self.top > 1 {
      let child_level = self.top - 1;
      let child_li = self.level_node_li(view, child_level, None, None).await?;
      if child_li.len() > 1 {
        break;
      }
      if child_li.is_empty() {
        return Err(Error::CorruptZSet);
      }
      let top_li = self.level_node_li(view, self.top, None, None).await?;
      let zero = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
      for node in top_li {
        self.ensure_loaded(view, self.top, &node.start).await?;
        self.set_loaded_cell(self.top, &node.start, zero)?;
      }
      self.top -= 1;
    }
    Ok(())
  }
}
