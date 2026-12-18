//! Paged access to the multi-level directory of large sorted sets.
//!
//! Every level stores one sharded row set per node. Level zero holds leaf
//! buckets, level one groups leaf buckets and each higher level groups the
//! level below, so a rank query descends one bounded group per level instead
//! of scanning sibling leaves. Counts and byte weights are folded from the
//! finite shard rows of the nodes in the requested range.

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  Error, Result, ValkeyStore,
  store::View,
  zset::{
    ZItem, ZSET_BCT_SHARD_CNT, ZSET_BCT_SHARD_CNT_USIZE, ZSET_SWEEP_PAGE, zset_bct_order_key,
    zset_bct_row_prefix, zset_index_decode, zset_sortable_decode,
  },
  zset_bct::model::{
    ZBctIndexRow, ZBctMetric, ZBctNode, ZBctNodeKey, ZBctRecord, zset_bct_cell_decode,
    zset_bct_entry_key_order, zset_bct_level_end_key, zset_bct_level_key, zset_bct_order_index_key,
    zset_bct_shard_of,
  },
};

/// Raw anchor rows read by one page of a level scan.
const BCT_LEVEL_PAGE: u32 = 1_024;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Reads the nodes of one level whose start lies in `[begin, end)`.
  ///
  /// A `None` bound names the start or exclusive end of the complete level.
  /// Raw shard rows are folded into one node per start key; only one page of
  /// rows is held at a time.
  pub(crate) async fn zset_bct_level_node_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    level: u8,
    begin: Option<&[u8]>,
    end: Option<&[u8]>,
  ) -> Result<Vec<ZBctNode>> {
    if let (Some(begin), Some(end)) = (begin, end)
      && begin >= end
    {
      return Ok(Vec::new());
    }
    let row_prefix = zset_bct_row_prefix(self.org_id, self.phys_db.get(), version);
    let begin_key = zset_bct_level_key(self.org_id, self.phys_db.get(), version, level, begin);
    let end_key = match end {
      Some(end) => zset_bct_level_key(self.org_id, self.phys_db.get(), version, level, Some(end)),
      None => zset_bct_level_end_key(self.org_id, self.phys_db.get(), version, level),
    };
    let mut cursor = begin_key;
    let mut out: Vec<ZBctNode> = Vec::new();
    while cursor < end_key {
      let pair_li = self
        .view_scan(view, &cursor, &end_key, BCT_LEVEL_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let row = zset_bct_cell_decode(&row_prefix, &row_key)?;
        if row.level != level {
          return Err(Error::CorruptZSet);
        }
        let metric = ZBctRecord::decode(&raw)?;
        if out.last().is_some_and(|node| node.start == row.order_key) {
          let node = out.last_mut().ok_or(Error::CorruptZSet)?;
          let slot = node
            .cell
            .get_mut(usize::from(row.shard))
            .ok_or(Error::CorruptZSet)?;
          slot.add(metric);
        } else {
          let mut node = ZBctNode::new(row.order_key);
          let slot = node
            .cell
            .get_mut(usize::from(row.shard))
            .ok_or(Error::CorruptZSet)?;
          slot.add(metric);
          out.push(node);
        }
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < BCT_LEVEL_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Reads one node at one exact start key.
  pub(crate) async fn zset_bct_node_read(
    &self,
    view: &View<'_, B>,
    version: u64,
    level: u8,
    order_key: &[u8],
  ) -> Result<Option<ZBctNode>> {
    let row_prefix = zset_bct_row_prefix(self.org_id, self.phys_db.get(), version);
    let begin_key = zset_bct_level_key(
      self.org_id,
      self.phys_db.get(),
      version,
      level,
      Some(order_key),
    );
    let end_key = zset_bct_level_end_key(self.org_id, self.phys_db.get(), version, level);
    let pair_li = self
      .view_scan(view, &begin_key, &end_key, u32::from(ZSET_BCT_SHARD_CNT))
      .await?;
    let mut node = ZBctNode::new(order_key.to_vec());
    let mut found = false;
    for (row_key, raw) in pair_li {
      let row = zset_bct_cell_decode(&row_prefix, &row_key)?;
      if row.level != level {
        return Err(Error::CorruptZSet);
      }
      if row.order_key.as_slice() != order_key {
        if row.order_key.as_slice() > order_key {
          break;
        }
        continue;
      }
      let metric = ZBctRecord::decode(&raw)?;
      let slot = node
        .cell
        .get_mut(usize::from(row.shard))
        .ok_or(Error::CorruptZSet)?;
      slot.add(metric);
      found = true;
    }
    Ok(found.then_some(node))
  }

  /// Finds the start key of the next node at one level after `order_key`.
  pub(crate) async fn zset_bct_next_node_start(
    &self,
    view: &View<'_, B>,
    version: u64,
    level: u8,
    order_key: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    let row_prefix = zset_bct_row_prefix(self.org_id, self.phys_db.get(), version);
    let begin_key = zset_bct_entry_key_order(
      self.org_id,
      self.phys_db.get(),
      version,
      level,
      order_key,
      ZSET_BCT_SHARD_CNT,
    );
    let end_key = zset_bct_level_end_key(self.org_id, self.phys_db.get(), version, level);
    let pair_li = self.view_scan(view, &begin_key, &end_key, 1).await?;
    let Some((row_key, _)) = pair_li.first() else {
      return Ok(None);
    };
    let row = zset_bct_cell_decode(&row_prefix, row_key)?;
    if row.level != level {
      return Err(Error::CorruptZSet);
    }
    Ok((row.order_key.as_slice() != order_key).then_some(row.order_key))
  }

  /// Finds the start key of the previous node at one level before `order_key`.
  pub(crate) async fn zset_bct_prev_node_start(
    &self,
    view: &View<'_, B>,
    version: u64,
    level: u8,
    order_key: &[u8],
  ) -> Result<Option<Vec<u8>>> {
    let row_prefix = zset_bct_row_prefix(self.org_id, self.phys_db.get(), version);
    let begin_key = zset_bct_level_key(self.org_id, self.phys_db.get(), version, level, None);
    let end_key = zset_bct_level_key(
      self.org_id,
      self.phys_db.get(),
      version,
      level,
      Some(order_key),
    );
    let pair_li = self
      .view_scan_reverse(view, &begin_key, &end_key, 1)
      .await?;
    let Some((row_key, _)) = pair_li.first() else {
      return Ok(None);
    };
    let row = zset_bct_cell_decode(&row_prefix, row_key)?;
    if row.level != level {
      return Err(Error::CorruptZSet);
    }
    Ok(Some(row.order_key))
  }

  /// Stages the shard row differences between two cell arrays of one node.
  pub(crate) fn zset_bct_write_node_diff(
    &self,
    node: ZBctNodeKey<'_>,
    old: &[ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
    next: &[ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    for (shard, (old_cell, next_cell)) in old.iter().zip(next.iter()).enumerate() {
      if old_cell == next_cell {
        continue;
      }
      let key = zset_bct_entry_key_order(
        self.org_id,
        self.phys_db.get(),
        node.version,
        node.level,
        node.start,
        shard as u8,
      );
      if next_cell.is_zero() {
        mutation_li.push(MutationEntry::delete(&key));
      } else {
        let raw = ZBctRecord::encode(*next_cell);
        mutation_li.push(MutationEntry::put(&key, &raw));
      }
    }
  }

  /// Stages deletion of every nonzero shard row of one node.
  pub(crate) fn zset_bct_delete_node_row(
    &self,
    version: u64,
    level: u8,
    start: &[u8],
    old: &[ZBctMetric; ZSET_BCT_SHARD_CNT_USIZE],
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let zero = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
    self.zset_bct_write_node_diff(
      ZBctNodeKey {
        version,
        level,
        start,
      },
      old,
      &zero,
      mutation_li,
    );
  }

  /// Builds the index row key that starts at an encoded order key.
  pub(crate) fn zset_bct_index_key_of_order(
    &self,
    version: u64,
    order_key: &[u8],
  ) -> Result<Vec<u8>> {
    zset_bct_order_index_key(self.org_id, self.phys_db.get(), version, order_key)
  }

  /// Counts index rows strictly inside one half-open range.
  pub(crate) async fn zset_count_range(
    &self,
    view: &View<'_, B>,
    start: &[u8],
    end: &[u8],
  ) -> Result<u64> {
    let mut cursor = start.to_vec();
    let mut cnt = 0_u64;
    while cursor.as_slice() < end {
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      cnt = cnt.saturating_add(u64::try_from(page_len).map_err(|_| Error::TooLarge)?);
      cursor = pair_li
        .last()
        .map(|(row_key, _)| {
          let mut next = row_key.clone();
          next.push(0);
          next
        })
        .ok_or(Error::CorruptZSet)?;
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(cnt)
  }

  /// Fills the requested ascending offsets of one index range in bounded pages.
  ///
  /// `pick_li` holds `(slot, offset)` pairs sorted by strictly increasing
  /// offset. Each page requests only the rows needed up to the last offset, so
  /// a small sample never sweeps beyond its farthest rank.
  pub(crate) async fn zset_index_pick_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    range: (&[u8], &[u8]),
    pick_li: &[(usize, u64)],
    out_li: &mut [Option<ZItem>],
  ) -> Result<()> {
    let (start, end) = range;
    if pick_li.is_empty() || start >= end {
      return Ok(());
    }
    let last_offset = match pick_li.last() {
      Some((_, offset)) => *offset,
      None => return Ok(()),
    };
    let prefix = self.zset_index_range(version).0;
    let page_max = u64::from(ZSET_SWEEP_PAGE);
    let mut cursor = start.to_vec();
    let mut row_idx = 0_u64;
    let mut pick_idx = 0_usize;
    while pick_idx < pick_li.len() && cursor.as_slice() < end {
      let remain = last_offset.saturating_sub(row_idx).saturating_add(1);
      let remain = remain.min(page_max);
      let need = match u32::try_from(remain) {
        Ok(need) => need,
        Err(_) => ZSET_SWEEP_PAGE,
      };
      let pair_li = self.view_scan(view, &cursor, end, need).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        while let Some((slot, offset)) = pick_li.get(pick_idx).copied() {
          if offset != row_idx {
            break;
          }
          let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
          let item = ZItem::new(zset_sortable_decode(sortable), member);
          let dest = out_li.get_mut(slot).ok_or(Error::CorruptZSet)?;
          *dest = Some(item);
          pick_idx += 1;
        }
        row_idx = row_idx.saturating_add(1);
        cursor = row_key;
        cursor.push(0);
        if pick_idx >= pick_li.len() {
          return Ok(());
        }
      }
      if u64::try_from(page_len).map_err(|_| Error::TooLarge)? < u64::from(need) {
        break;
      }
    }
    Ok(())
  }
}

/// Index of the last node whose start is not above `target`.
#[must_use]
pub(crate) fn zset_bct_locate_idx(node_li: &[ZBctNode], target: &[u8]) -> Option<usize> {
  let pos = node_li.partition_point(|node| node.start.as_slice() <= target);
  pos.checked_sub(1)
}

/// Decodes one index row into its encoded order key, shard and byte weight.
pub(crate) fn zset_bct_index_row_decode(prefix: &[u8], key: &[u8]) -> Result<ZBctIndexRow> {
  let (sortable, member) = zset_index_decode(prefix, key)?;
  let order_key = zset_bct_order_key(sortable, &member);
  let shard = zset_bct_shard_of(sortable, &member);
  let weight =
    u64::try_from(key.len().saturating_sub(prefix.len())).map_err(|_| Error::TooLarge)?;
  Ok(ZBctIndexRow {
    order_key,
    shard,
    weight,
  })
}

/// Returns the owning node index, defaulting to the first node for keys below
/// the range start.
#[must_use]
pub(crate) fn zset_bct_locate_idx_or_first(node_li: &[ZBctNode], target: &[u8]) -> usize {
  let pos = node_li.partition_point(|node| node.start.as_slice() <= target);
  pos.saturating_sub(1)
}
