//! Rank-driven element selection over the multi-level directory.
//!
//! One ascending rank list descends each directory level once per touched
//! parent range, groups the ranks by leaf node and reads each leaf through the
//! shared index-page selector. Restoring the caller's draw order stays with the
//! sampling command, so rank queries and `ZRANDMEMBER` share one selector.

use anydb_kv::KvClient;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  store::View,
  zset::{ZItem, zset_bct_level_cnt},
};

/// Ranks waiting to descend one directory range.
struct ZBctRankGroup {
  /// Inclusive start order key of the node range, when bounded.
  begin: Option<Vec<u8>>,
  /// Exclusive end order key of the node range, when bounded.
  end: Option<Vec<u8>>,
  /// `(result slot, offset inside this range)` pairs in ascending offset order.
  pick_li: Vec<(usize, u64)>,
}

/// One rank resolved to a leaf node and a local offset inside that leaf.
struct ZBctLeafPick {
  /// Caller result slot.
  slot: usize,
  /// Encoded start order key of the leaf.
  start: Vec<u8>,
  /// Encoded start order key of the next leaf, when one follows.
  end: Option<Vec<u8>>,
  /// Offset inside the leaf.
  offset: u64,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Selects the element at one ascending rank.
  pub(crate) async fn zset_bct_seek(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    rank: u64,
  ) -> Result<Option<ZItem>> {
    let mut item_li = self.zset_bct_select_li(view, meta, &[rank]).await?;
    Ok(item_li.pop().flatten())
  }

  /// Selects the elements at strictly ascending ranks in one shared descent.
  ///
  /// The returned list aligns with `rank_li`; a rank beyond the directory
  /// totals yields `None`. Touched siblings share one directory range read and
  /// one leaf page scan group, so a small sample reads only its own leaves.
  pub(crate) async fn zset_bct_select_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    rank_li: &[u64],
  ) -> Result<Vec<Option<ZItem>>> {
    if rank_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut out_li = vec![None; rank_li.len()];
    let top = zset_bct_level_cnt(meta)?;
    let mut group_li = vec![ZBctRankGroup {
      begin: None,
      end: None,
      pick_li: rank_li.iter().copied().enumerate().collect(),
    }];
    let mut leaf_pick_li: Vec<ZBctLeafPick> = Vec::new();
    for level in (0..=top).rev() {
      let mut next_group_li: Vec<ZBctRankGroup> = Vec::new();
      for group in group_li {
        if group.pick_li.is_empty() {
          continue;
        }
        let node_li = self
          .zset_bct_level_node_li(
            view,
            meta.version,
            level,
            group.begin.as_deref(),
            group.end.as_deref(),
          )
          .await?;
        if node_li.is_empty() {
          return Err(Error::CorruptZSet);
        }
        let mut pick_idx = 0_usize;
        let mut node_idx = 0_usize;
        let mut acc = 0_u64;
        while let Some((_, offset)) = group.pick_li.get(pick_idx).copied() {
          let mut target = None;
          while node_idx < node_li.len() {
            let node = node_li.get(node_idx).ok_or(Error::CorruptZSet)?;
            let total = node.total_count();
            let next = acc.saturating_add(total);
            if offset < next {
              target = Some((total, next));
              break;
            }
            acc = next;
            node_idx += 1;
          }
          let Some((total, next)) = target else {
            break;
          };
          if total == 0 {
            acc = next;
            node_idx += 1;
            continue;
          }
          let node = node_li.get(node_idx).ok_or(Error::CorruptZSet)?;
          let range_start = node.start.clone();
          let range_end = match node_li.get(node_idx + 1) {
            Some(next_node) => Some(next_node.start.clone()),
            None => group.end.clone(),
          };
          if level == 0 {
            while let Some((slot, pick_offset)) = group.pick_li.get(pick_idx).copied() {
              if pick_offset >= next {
                break;
              }
              let local = pick_offset.checked_sub(acc).ok_or(Error::CorruptZSet)?;
              leaf_pick_li.push(ZBctLeafPick {
                slot,
                start: range_start.clone(),
                end: range_end.clone(),
                offset: local,
              });
              pick_idx += 1;
            }
          } else {
            let mut sub_pick_li = Vec::new();
            while let Some((slot, pick_offset)) = group.pick_li.get(pick_idx).copied() {
              if pick_offset >= next {
                break;
              }
              let local = pick_offset.checked_sub(acc).ok_or(Error::CorruptZSet)?;
              sub_pick_li.push((slot, local));
              pick_idx += 1;
            }
            if !sub_pick_li.is_empty() {
              next_group_li.push(ZBctRankGroup {
                begin: Some(range_start),
                end: range_end,
                pick_li: sub_pick_li,
              });
            }
          }
          acc = next;
          node_idx += 1;
        }
      }
      if level == 0 {
        break;
      }
      group_li = next_group_li;
      if group_li.is_empty() {
        break;
      }
    }
    let mut leaf_idx = 0_usize;
    while leaf_idx < leaf_pick_li.len() {
      let start = leaf_pick_li
        .get(leaf_idx)
        .ok_or(Error::CorruptZSet)?
        .start
        .clone();
      let end = leaf_pick_li
        .get(leaf_idx)
        .ok_or(Error::CorruptZSet)?
        .end
        .clone();
      let mut group_end = leaf_idx + 1;
      while let Some(next_pick) = leaf_pick_li.get(group_end) {
        if next_pick.start != start || next_pick.end != end {
          break;
        }
        group_end += 1;
      }
      let pick_li: Vec<(usize, u64)> = leaf_pick_li
        .get(leaf_idx..group_end)
        .ok_or(Error::CorruptZSet)?
        .iter()
        .map(|pick| (pick.slot, pick.offset))
        .collect();
      let start_key = self.zset_bct_index_key_of_order(meta.version, &start)?;
      let end_key = match &end {
        Some(next) => self.zset_bct_index_key_of_order(meta.version, next)?,
        None => self.zset_index_range(meta.version).1,
      };
      self
        .zset_index_pick_li(
          view,
          meta.version,
          (&start_key, &end_key),
          &pick_li,
          &mut out_li,
        )
        .await?;
      leaf_idx = group_end;
    }
    Ok(out_li)
  }
}
