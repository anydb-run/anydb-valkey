//! Leaf bucket split and merge decisions and their streaming implementations.

use anydb_kv::KvClient;

use super::{
  super::model::{ZBctMetric, ZBctNode},
  ZBctFixer, cell_bad_metric, combined_fits,
};
use crate::{
  Error, Result,
  store::View,
  zset::{
    ZSET_BCT_LEAF_BYTE_MAX, ZSET_BCT_LEAF_BYTE_MIN, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEAF_MIN,
    ZSET_BCT_SHARD_CNT_USIZE, ZSET_SWEEP_PAGE,
  },
  zset_bct_root::zset_bct_index_row_decode,
};

impl<B: KvClient + 'static> ZBctFixer<'_, B> {
  /// Fixes one out-of-range bucket and returns boundaries that still need a
  /// recheck by the caller's bounded work queue.
  pub(in crate::zset_bct) async fn fix_bucket(
    &mut self,
    view: &View<'_, B>,
    start: &[u8],
    budget: &mut usize,
  ) -> Result<Vec<Vec<u8>>> {
    let Some(node) = self.load_node(view, 0, start).await? else {
      return Ok(Vec::new());
    };
    let count = node.total_count();
    let byte_cnt = node.total_byte_cnt();
    if count > ZSET_BCT_LEAF_MAX || byte_cnt > ZSET_BCT_LEAF_BYTE_MAX {
      if count <= 1 || *budget == 0 {
        return Ok(Vec::new());
      }
      *budget -= 1;
      return self.split_bucket(view, start, &node).await;
    }
    if count < ZSET_BCT_LEAF_MIN && byte_cnt < ZSET_BCT_LEAF_BYTE_MIN {
      if *budget == 0 {
        return Ok(Vec::new());
      }
      if let Some(surviving) = self.merge_bucket(view, start, &node).await? {
        *budget -= 1;
        if let Some(merged) = self.load_node(view, 0, &surviving).await? {
          let mut out = Vec::new();
          if cell_bad_metric(&merged.cell) {
            out.push(surviving.clone());
          }
          if let Some(prev) = self.prev_start(view, 0, &surviving).await?
            && let Some(prev_node) = self.load_node(view, 0, &prev).await?
            && cell_bad_metric(&prev_node.cell)
            && combined_fits(&prev_node, &merged)
          {
            out.push(prev);
          }
          if let Some(next) = self.next_start(view, 0, &surviving).await?
            && let Some(next_node) = self.load_node(view, 0, &next).await?
            && cell_bad_metric(&next_node.cell)
            && combined_fits(&merged, &next_node)
          {
            out.push(next);
          }
          return Ok(out);
        }
      }
    }
    Ok(Vec::new())
  }

  /// Splits one oversized bucket at a streaming index boundary.
  pub(super) async fn split_bucket(
    &mut self,
    view: &View<'_, B>,
    start: &[u8],
    node: &ZBctNode,
  ) -> Result<Vec<Vec<u8>>> {
    let old_cell = node.cell;
    let total_count = node.total_count();
    let total_byte_cnt = node.total_byte_cnt();
    let next_start = self.next_start(view, 0, start).await?;
    let start_key = self
      .store
      .zset_bct_index_key_of_order(self.version, start)?;
    let end_key = match next_start {
      Some(next) => self
        .store
        .zset_bct_index_key_of_order(self.version, &next)?,
      None => self.store.zset_index_range(self.version).1,
    };
    let prefix = self.store.zset_index_range(self.version).0;
    let target_count = if total_count > ZSET_BCT_LEAF_MAX.saturating_mul(2) {
      ZSET_BCT_LEAF_MAX
    } else {
      (total_count / 2).max(1)
    };
    let target_byte_cnt = if total_byte_cnt > ZSET_BCT_LEAF_BYTE_MAX.saturating_mul(2) {
      ZSET_BCT_LEAF_BYTE_MAX
    } else {
      (total_byte_cnt / 2).max(1)
    };
    let mut left_cell = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
    let mut left_count = 0_u64;
    let mut left_byte_cnt = 0_u64;
    let mut boundary: Option<Vec<u8>> = None;
    let mut cursor = start_key;
    'scan: while cursor < end_key {
      let pair_li = self
        .store
        .view_scan(view, &cursor, &end_key, ZSET_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let index_row = zset_bct_index_row_decode(&prefix, &row_key)?;
        let (order_key, shard, weight) = (index_row.order_key, index_row.shard, index_row.weight);
        let stop = left_count > 0
          && (left_count >= target_count
            || left_byte_cnt >= target_byte_cnt
            || left_count.saturating_add(1) > ZSET_BCT_LEAF_MAX
            || left_byte_cnt.saturating_add(weight) > ZSET_BCT_LEAF_BYTE_MAX
            || weight > ZSET_BCT_LEAF_BYTE_MAX);
        if stop {
          boundary = Some(order_key);
          break 'scan;
        }
        if let Some(slot) = left_cell.get_mut(usize::from(shard)) {
          let weight_delta = i64::try_from(weight).map_err(|_| Error::TooLarge)?;
          slot.shift(1, weight_delta);
        }
        left_count = left_count.saturating_add(1);
        left_byte_cnt = left_byte_cnt.saturating_add(weight);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    let Some(right_start) = boundary else {
      return Ok(Vec::new());
    };
    if left_count == 0 {
      return Ok(Vec::new());
    }
    let mut right_cell = old_cell;
    for (slot, left) in right_cell.iter_mut().zip(left_cell.iter()) {
      slot.sub(*left);
    }
    if right_cell.iter().all(|cell| cell.is_zero()) {
      return Ok(Vec::new());
    }
    self.set_loaded_cell(0, start, left_cell)?;
    self.create_node(view, 0, &right_start, right_cell).await?;
    self.propagate_split(view, 0, &right_start).await?;
    let mut out = Vec::new();
    if cell_bad_metric(&left_cell) {
      out.push(start.to_vec());
    }
    if cell_bad_metric(&right_cell) {
      out.push(right_start);
    }
    Ok(out)
  }

  /// Merges one undersized bucket into a fitting neighbour and returns the
  /// surviving left bucket start when a merge occurred.
  async fn merge_bucket(
    &mut self,
    view: &View<'_, B>,
    start: &[u8],
    node: &ZBctNode,
  ) -> Result<Option<Vec<u8>>> {
    if let Some(left_start) = self.prev_start(view, 0, start).await?
      && let Some(left_node) = self.load_node(view, 0, &left_start).await?
      && combined_fits(&left_node, node)
    {
      self.merge_leaf_pair(view, &left_start, start).await?;
      return Ok(Some(left_start));
    }
    if let Some(right_start) = self.next_start(view, 0, start).await?
      && let Some(right_node) = self.load_node(view, 0, &right_start).await?
      && combined_fits(node, &right_node)
    {
      self.merge_leaf_pair(view, start, &right_start).await?;
      return Ok(Some(start.to_vec()));
    }
    Ok(None)
  }

  /// Folds two adjacent leaf nodes into the left start and propagates the
  /// moved cells through their directory ancestors.
  async fn merge_leaf_pair(
    &mut self,
    view: &View<'_, B>,
    left_start: &[u8],
    right_start: &[u8],
  ) -> Result<()> {
    self
      .merge_node_pair(view, 0, left_start, right_start)
      .await?;
    let hint_li = [left_start.to_vec()];
    self.normalize_directory(view, &hint_li).await
  }
}
