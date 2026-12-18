//! Materialization of the multi-level anchor directory for one large set.
//!
//! The build scans every index row once, groups the rows into leaf buckets
//! bounded by both element count and byte weight and writes the leaf and
//! directory levels in one dedicated transaction, so ordinary writes never pay
//! for a tree they never rank against.

use anydb_kv::{KvClient, MutationEntry};
use zerocopy::byteorder::big_endian::U64;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  zset::{
    ZSET_BCT_LEAF_BYTE_MAX, ZSET_BCT_LEAF_MAX, ZSET_BCT_LEVEL_MAX, ZSET_BCT_MIN_CARD,
    ZSET_BCT_ROOT_FANOUT, ZSET_SWEEP_PAGE, ZSetHeader, zset_bct_row_prefix, zset_is_inline,
  },
  zset_bct::model::{ZBctNode, ZBctRecord, zset_bct_entry_key_order, zset_bct_level_end_key},
  zset_bct_root::zset_bct_index_row_decode,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Builds the anchor directory before a rank query needs it.
  ///
  /// The build runs in its own transaction, so the command that asked for the
  /// first rank observes the committed anchors with a fresh snapshot. This is
  /// the deferred build step: ordinary writes never rebuild the tree and the
  /// first rank query pays one bounded index sweep.
  pub(crate) async fn zset_bct_ensure(&self, key: &[u8]) -> Result<()> {
    if crate::multi_txn_active::<B>() {
      return Ok(());
    }
    let txn = self.begin_standalone_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if meta.bct_enabled()
      || zset_is_inline(&meta)
      || meta.kind != ValkeyType::ZSet
      || self.zset_card_view(&view, &meta).await? <= ZSET_BCT_MIN_CARD
    {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    self
      .zset_bct_build(&view, key, &meta, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// Scans every index row once and writes the sharded directory levels.
  pub(super) async fn zset_bct_build(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<ValkeyMeta> {
    self
      .zset_bct_clear_row(view, meta.version, mutation_li)
      .await?;
    let (start, end) = self.zset_index_range(meta.version);
    let mut leaf_li: Vec<ZBctNode> = Vec::new();
    let mut leaf_row_cnt = 0_u64;
    let mut cur_node: Option<ZBctNode> = None;
    let mut cur_count = 0_u64;
    let mut cur_byte_cnt = 0_u64;
    let mut cursor = start.clone();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let row = zset_bct_index_row_decode(&start, &row_key)?;
        let (order_key, shard, weight) = (row.order_key, row.shard, row.weight);
        let overflow_count = cur_count >= ZSET_BCT_LEAF_MAX;
        let overflow_byte =
          cur_count > 0 && cur_byte_cnt.saturating_add(weight) > ZSET_BCT_LEAF_BYTE_MAX;
        if cur_node.is_some() && (overflow_count || overflow_byte) {
          if let Some(node) = cur_node.take() {
            leaf_row_cnt = leaf_row_cnt.saturating_add(node.row_cnt());
            self.zset_bct_write_new_node(meta.version, 0, &node, mutation_li);
            leaf_li.push(node);
          }
          cur_count = 0;
          cur_byte_cnt = 0;
        }
        if cur_node.is_none() {
          cur_node = Some(ZBctNode::new(order_key));
        }
        let node = cur_node.as_mut().ok_or(Error::CorruptZSet)?;
        let slot = node
          .cell
          .get_mut(usize::from(shard))
          .ok_or(Error::CorruptZSet)?;
        let weight_delta = i64::try_from(weight).map_err(|_| Error::TooLarge)?;
        slot.shift(1, weight_delta);
        cur_count = cur_count.saturating_add(1);
        cur_byte_cnt = cur_byte_cnt.saturating_add(weight);
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    if let Some(node) = cur_node.take() {
      leaf_row_cnt = leaf_row_cnt.saturating_add(node.row_cnt());
      self.zset_bct_write_new_node(meta.version, 0, &node, mutation_li);
      leaf_li.push(node);
    }
    if leaf_li.is_empty() {
      return Err(Error::CorruptZSet);
    }
    let top = self.zset_bct_build_level(meta.version, leaf_li, mutation_li)?;
    let mut next = meta.clone();
    next.set_bct_enabled(true);
    let header = ZSetHeader {
      leaf_cnt: U64::new(leaf_row_cnt),
      level_cnt: U64::new(u64::from(top)),
    };
    header.encode(&mut next);
    self.push_meta(key, &next, mutation_li)?;
    Ok(next)
  }

  /// Builds and writes directory levels above the leaf nodes.
  fn zset_bct_build_level(
    &self,
    version: u64,
    leaf_li: Vec<ZBctNode>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u8> {
    let fanout = usize::try_from(ZSET_BCT_ROOT_FANOUT)
      .map_err(|_| Error::TooLarge)?
      .max(1);
    let mut child_li = leaf_li;
    let mut level = 1_u8;
    loop {
      let mut parent_li: Vec<ZBctNode> = Vec::with_capacity(child_li.len().div_ceil(fanout));
      for chunk in child_li.chunks(fanout) {
        let first = chunk.first().ok_or(Error::CorruptZSet)?;
        let mut parent = ZBctNode::new(first.start.clone());
        for child in chunk {
          parent.add_node(child);
        }
        self.zset_bct_write_new_node(version, level, &parent, mutation_li);
        parent_li.push(parent);
      }
      if parent_li.len() <= 1 {
        return Ok(level);
      }
      if level >= ZSET_BCT_LEVEL_MAX {
        return Err(Error::TooLarge);
      }
      child_li = parent_li;
      level += 1;
    }
  }

  /// Writes every nonzero shard row of one fresh node.
  fn zset_bct_write_new_node(
    &self,
    version: u64,
    level: u8,
    node: &ZBctNode,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    for (shard, cell) in node.cell.iter().enumerate() {
      if cell.is_zero() {
        continue;
      }
      let key = zset_bct_entry_key_order(
        self.org_id,
        self.phys_db.get(),
        version,
        level,
        &node.start,
        shard as u8,
      );
      let raw = ZBctRecord::encode(*cell);
      mutation_li.push(MutationEntry::put(&key, &raw));
    }
  }

  /// Stages deletion of every existing anchor row of one version.
  pub(super) async fn zset_bct_clear_row(
    &self,
    view: &View<'_, B>,
    version: u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let begin = zset_bct_row_prefix(self.org_id, self.phys_db.get(), version);
    let end = zset_bct_level_end_key(self.org_id, self.phys_db.get(), version, ZSET_BCT_LEVEL_MAX);
    let mut cursor = begin.clone();
    while cursor < end {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        mutation_li.push(MutationEntry::delete(&row_key));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(())
  }
}
