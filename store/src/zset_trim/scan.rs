//! Paged index and primary-row scans backing trims and pops.

use anydb_kv::KvClient;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  store::View,
  zset::{
    ZItem, ZSET_SWEEP_PAGE, zset_data_start, zset_index_decode, zset_score_decode,
    zset_sortable_decode, zset_sortable_encode,
  },
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Scans index rows in one range and returns their sortable scores.
  pub(super) async fn zset_scan_index_scored(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: &[u8],
    end: &[u8],
  ) -> Result<Vec<(u64, Vec<u8>)>> {
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = self.zset_index_range(version).0;
    let mut cursor = start.to_vec();
    let mut out = Vec::new();
    loop {
      if cursor.as_slice() >= end {
        break;
      }
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
        out.push((sortable, member));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Scans primary rows in one range and returns their stored sortable score.
  pub(super) async fn zset_scan_data_scored(
    &self,
    view: &View<'_, B>,
    version: u64,
    start: &[u8],
    end: &[u8],
  ) -> Result<Vec<(u64, Vec<u8>)>> {
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = zset_data_start(self.org_id, self.phys_db.get(), version);
    let mut cursor = start.to_vec();
    let mut out = Vec::new();
    loop {
      if cursor.as_slice() >= end {
        break;
      }
      let pair_li = self.view_scan(view, &cursor, end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, value) in pair_li {
        let member = row_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptZSet)?
          .to_vec();
        let score = zset_score_decode(&value)?;
        out.push((zset_sortable_encode(score), member));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Streams `count` index elements from the lowest score upwards.
  pub(super) async fn zset_head_item_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cnt: usize,
  ) -> Result<Vec<ZItem>> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor = start.clone();
    let mut out = Vec::new();
    while out.len() < cnt {
      if cursor >= end {
        break;
      }
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        if out.len() >= cnt {
          return Ok(out);
        }
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Streams `count` index elements from the highest score downwards.
  ///
  /// The reverse scan starts at the exclusive end of the index, so the work is
  /// bounded by the requested count instead of the container cardinality.
  pub(super) async fn zset_top_item_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cnt: usize,
  ) -> Result<Vec<ZItem>> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor = end;
    let mut out = Vec::new();
    while out.len() < cnt {
      if cursor <= start {
        break;
      }
      let pair_li = self
        .view_scan_reverse(view, &start, &cursor, ZSET_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let next_cursor = pair_li.last().map(|(row_key, _)| row_key.clone());
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        if out.len() >= cnt {
          return Ok(out);
        }
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
      cursor = next_cursor.ok_or(Error::CorruptZSet)?;
    }
    Ok(out)
  }
}
