//! Local split and merge maintenance over the sharded leaf buckets.
//!
//! The maintenance pass never holds the whole leaf level: one paged sweep
//! folds raw shard rows into bucket anchors and keeps only the out-of-range
//! starts, then every fix reads its own finite shard rows and its neighbour
//! from the same transaction snapshot. Splits stream the index range up to the
//! partition boundary instead of materializing a bucket, and merges fold the
//! finite shard cells of two adjacent buckets while updating the directory
//! ancestors that separate them.

mod bucket;
#[cfg(test)]
mod test;

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;

use super::model::{ZBctMetric, ZBctNode, ZBctNodeKey, zset_bct_metric_bad};
use crate::{
  Error, Result, ValkeyStore,
  store::View,
  zset::{ZSET_BCT_LEAF_BYTE_MAX, ZSET_BCT_LEAF_MAX, ZSET_BCT_SHARD_CNT_USIZE},
};

/// Sharded cell array of one tree node.
type ZBctCell = [ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE];

/// One cached node state of the pass: snapshot origin and current cells.
pub(super) struct NodeState {
  /// Snapshot start key owning `snapshot_cell`, or `None` for a node created
  /// during this pass or a tombstone that only hides an old row.
  pub(super) snapshot_start: Option<Vec<u8>>,
  /// Cells as the transaction snapshot holds them.
  pub(super) snapshot_cell: [ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
  /// Cells after the staged fixes of this pass at the map key start.
  pub(super) cell: [ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
  /// Snapshot rows retired by a key collision that this entry replaced.
  pub(super) stale_li: Vec<(Vec<u8>, ZBctCell)>,
}

/// Local split and merge worker over cached nodes of one pass.
pub(super) struct ZBctFixer<'a, B: KvClient + 'static> {
  pub(super) store: &'a ValkeyStore<B>,
  pub(super) version: u64,
  pub(super) top: u8,
  pub(super) state: HashMap<(u8, Vec<u8>), NodeState>,
  pub(super) mutation_li: &'a mut Vec<MutationEntry>,
  pub(super) dir_budget: usize,
  pub(super) dir_scan_budget: usize,
}

impl<'a, B: KvClient + 'static> ZBctFixer<'a, B> {
  /// Builds one worker anchored at a transaction snapshot.
  pub(super) fn new(
    store: &'a ValkeyStore<B>,
    version: u64,
    top: u8,
    mutation_li: &'a mut Vec<MutationEntry>,
  ) -> Self {
    Self {
      store,
      version,
      top,
      state: HashMap::default(),
      mutation_li,
      dir_budget: super::BCT_REBALANCE_BUDGET,
      dir_scan_budget: super::BCT_DIR_SCAN_BUDGET,
    }
  }

  /// Loads one node current state, caching its snapshot cells on first use.
  pub(super) async fn load_node(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
  ) -> Result<Option<ZBctNode>> {
    let key = (level, start.to_vec());
    if let Some(state) = self.state.get(&key) {
      if state.cell.iter().all(|cell| cell.is_zero()) {
        return Ok(None);
      }
      return Ok(Some(ZBctNode {
        start: start.to_vec(),
        cell: state.cell,
      }));
    }
    let Some(node) = self
      .store
      .zset_bct_node_read(view, self.version, level, start)
      .await?
    else {
      return Ok(None);
    };
    self.state.insert(
      key,
      NodeState {
        snapshot_start: Some(start.to_vec()),
        snapshot_cell: node.cell,
        cell: node.cell,
        stale_li: Vec::new(),
      },
    );
    Ok(Some(node))
  }

  /// Ensures one node has a state entry, seeding it from the snapshot.
  pub(super) async fn ensure_loaded(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
  ) -> Result<()> {
    let key = (level, start.to_vec());
    if self.state.contains_key(&key) {
      return Ok(());
    }
    let cell = match self
      .store
      .zset_bct_node_read(view, self.version, level, start)
      .await?
    {
      Some(node) => node.cell,
      None => [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE],
    };
    self.state.insert(
      key,
      NodeState {
        snapshot_start: Some(start.to_vec()),
        snapshot_cell: cell,
        cell,
        stale_li: Vec::new(),
      },
    );
    Ok(())
  }

  /// Replaces the cells of an already loaded node.
  pub(super) fn set_loaded_cell(
    &mut self,
    level: u8,
    start: &[u8],
    cell: [ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
  ) -> Result<()> {
    let state = self
      .state
      .get_mut(&(level, start.to_vec()))
      .ok_or(Error::CorruptZSet)?;
    state.cell = cell;
    Ok(())
  }

  /// Inserts a fresh bucket node, taking over a logical zero tombstone of the
  /// same start so its snapshot origin still yields the correct row diff.
  pub(super) async fn create_node(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
    cell: [ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
  ) -> Result<()> {
    let key = (level, start.to_vec());
    if let Some(state) = self.state.get_mut(&key) {
      if !state.cell.iter().all(|cell| cell.is_zero()) {
        return Err(Error::CorruptZSet);
      }
      state.cell = cell;
      return Ok(());
    }
    if self
      .store
      .zset_bct_node_read(view, self.version, level, start)
      .await?
      .is_some()
    {
      return Err(Error::CorruptZSet);
    }
    self.state.insert(
      key,
      NodeState {
        snapshot_start: None,
        snapshot_cell: [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE],
        cell,
        stale_li: Vec::new(),
      },
    );
    Ok(())
  }

  /// Moves one staged node to a new start key while keeping its rows and
  /// snapshot origin separate so the old row is retired and the new row is
  /// written independently. A zero tombstone at the new start is taken over
  /// and its snapshot row is retired with the moved state.
  pub(super) fn rekey_node(&mut self, level: u8, old_start: &[u8], new_start: &[u8]) -> Result<()> {
    if old_start == new_start {
      return Ok(());
    }
    let old_key = (level, old_start.to_vec());
    let new_key = (level, new_start.to_vec());
    let mut live = self.state.remove(&old_key).ok_or(Error::CorruptZSet)?;
    let zero = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
    let snapshot_start = live.snapshot_start.take();
    let snapshot_cell = live.snapshot_cell;
    live.snapshot_cell = zero;
    if let Some(tomb) = self.state.remove(&new_key) {
      if !tomb.cell.iter().all(|cell| cell.is_zero()) {
        return Err(Error::CorruptZSet);
      }
      if let Some(tomb_start) = tomb.snapshot_start
        && !tomb.snapshot_cell.iter().all(|cell| cell.is_zero())
      {
        live.stale_li.push((tomb_start, tomb.snapshot_cell));
      }
      live.stale_li.extend(tomb.stale_li);
    }
    self.state.insert(
      old_key,
      NodeState {
        snapshot_start,
        snapshot_cell,
        cell: zero,
        stale_li: Vec::new(),
      },
    );
    self.state.insert(new_key, live);
    Ok(())
  }

  /// Next existing node start at one level, honoring staged state.
  pub(super) async fn next_start(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    let mut candidate: Option<Vec<u8>> = None;
    for ((row_level, key), state) in &self.state {
      if *row_level != level || key.as_slice() <= start {
        continue;
      }
      if state.cell.iter().all(|cell| cell.is_zero()) {
        continue;
      }
      if candidate
        .as_ref()
        .is_none_or(|current| key.as_slice() < current.as_slice())
      {
        candidate = Some(key.clone());
      }
    }
    let mut cursor = start.to_vec();
    loop {
      let Some(next) = self
        .store
        .zset_bct_next_node_start(view, self.version, level, &cursor)
        .await?
      else {
        break;
      };
      if next.as_slice() <= start {
        cursor = next;
        continue;
      }
      let deleted = self
        .state
        .get(&(level, next.clone()))
        .is_some_and(|state| state.cell.iter().all(|cell| cell.is_zero()));
      if deleted {
        cursor = next;
        continue;
      }
      if candidate
        .as_ref()
        .is_none_or(|current| next.as_slice() < current.as_slice())
      {
        candidate = Some(next);
      }
      break;
    }
    Ok(candidate)
  }

  /// Previous existing node start at one level, honoring staged state.
  pub(super) async fn prev_start(
    &mut self,
    view: &View<'_, B>,
    level: u8,
    start: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    let mut candidate: Option<Vec<u8>> = None;
    for ((row_level, key), state) in &self.state {
      if *row_level != level || key.as_slice() >= start {
        continue;
      }
      if state.cell.iter().all(|cell| cell.is_zero()) {
        continue;
      }
      if candidate
        .as_ref()
        .is_none_or(|current| key.as_slice() > current.as_slice())
      {
        candidate = Some(key.clone());
      }
    }
    let mut cursor = start.to_vec();
    loop {
      let Some(prev) = self
        .store
        .zset_bct_prev_node_start(view, self.version, level, &cursor)
        .await?
      else {
        break;
      };
      if prev.as_slice() >= start {
        cursor = prev;
        continue;
      }
      let deleted = self
        .state
        .get(&(level, prev.clone()))
        .is_some_and(|state| state.cell.iter().all(|cell| cell.is_zero()));
      if deleted {
        cursor = prev;
        continue;
      }
      if candidate
        .as_ref()
        .is_none_or(|current| prev.as_slice() > current.as_slice())
      {
        candidate = Some(prev);
      }
      break;
    }
    Ok(candidate)
  }

  /// Writes every staged node diff and returns whether the tree changed, the
  /// raw leaf-row count delta and the resulting top directory level.
  pub(super) fn finish(&mut self) -> (bool, i64, u8) {
    let Self {
      store,
      version,
      top,
      state,
      mutation_li,
      ..
    } = self;
    let zero = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
    let mut changed = false;
    let mut row_delta = 0_i64;
    for ((level, start), node_state) in state.iter() {
      for (stale_start, stale_cell) in &node_state.stale_li {
        store.zset_bct_delete_node_row(*version, *level, stale_start, stale_cell, mutation_li);
        if *level == 0 {
          // Only the leaf level feeds the synced leaf row count.
          let stale_cnt = stale_cell.iter().filter(|cell| !cell.is_zero()).count() as i64;
          row_delta = row_delta.saturating_sub(stale_cnt);
        }
        changed = true;
      }
      let old_row_cnt = node_state
        .snapshot_cell
        .iter()
        .filter(|cell| !cell.is_zero())
        .count() as i64;
      let new_row_cnt = node_state
        .cell
        .iter()
        .filter(|cell| !cell.is_zero())
        .count() as i64;
      match &node_state.snapshot_start {
        Some(snapshot_start) if snapshot_start != start => {
          if node_state.snapshot_cell != zero {
            store.zset_bct_delete_node_row(
              *version,
              *level,
              snapshot_start,
              &node_state.snapshot_cell,
              mutation_li,
            );
            changed = true;
          }
          if node_state.cell != zero {
            store.zset_bct_write_node_diff(
              ZBctNodeKey {
                version: *version,
                level: *level,
                start,
              },
              &zero,
              &node_state.cell,
              mutation_li,
            );
            changed = true;
          }
          if *level == 0 {
            row_delta = row_delta.saturating_add(new_row_cnt - old_row_cnt);
          }
        }
        Some(_) => {
          if node_state.snapshot_cell != node_state.cell {
            store.zset_bct_write_node_diff(
              ZBctNodeKey {
                version: *version,
                level: *level,
                start,
              },
              &node_state.snapshot_cell,
              &node_state.cell,
              mutation_li,
            );
            changed = true;
          }
          if *level == 0 {
            row_delta = row_delta.saturating_add(new_row_cnt - old_row_cnt);
          }
        }
        None => {
          if node_state.cell != zero {
            store.zset_bct_write_node_diff(
              ZBctNodeKey {
                version: *version,
                level: *level,
                start,
              },
              &zero,
              &node_state.cell,
              mutation_li,
            );
            changed = true;
            if *level == 0 {
              row_delta = row_delta.saturating_add(new_row_cnt);
            }
          }
        }
      }
    }
    (changed, row_delta, *top)
  }
}

/// Whether one cell array needs a rebalance pass.
fn cell_bad_metric(cell: &[ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE]) -> bool {
  let mut total = ZBctMetric::default();
  for cell in cell {
    total.add(*cell);
  }
  total.count == 0 || zset_bct_metric_bad(total)
}

/// Whether two neighboring leaf nodes fit one leaf after merging.
fn combined_fits(left: &ZBctNode, right: &ZBctNode) -> bool {
  let count = left.total_count().saturating_add(right.total_count());
  let byte_cnt = left.total_byte_cnt().saturating_add(right.total_byte_cnt());
  count <= ZSET_BCT_LEAF_MAX && byte_cnt <= ZSET_BCT_LEAF_BYTE_MAX
}
