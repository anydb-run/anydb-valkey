//! Unified chunk row access and local chunk modification for lists.
//!
//! Both chunked and AutoID lists store ordered variable-length chunks keyed by
//! a fixed-width order-preserving payload. A per-version directory row tracks
//! every chunk payload and its element count, so a local edit reaches only the
//! affected chunks instead of scanning the whole container.

use core::mem::take;
use std::collections::VecDeque;

use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{LIST_CHUNK_BYTE_MAX, list_chunk_payload_key},
  chunk::{ListChunk, decode_list_chunk, encode_list_chunk},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::ListSide,
  list_dir::ListDir,
  list_ext::chunk_width,
  list_payload::{encode_payload, parse_payload, payload_base, try_payload_after},
};

/// Rows returned by one large chunk scan page.
pub(crate) const CHUNK_SCAN_PAGE: u32 = 1_024;
/// Rows returned by one bounded local-edit scan page.
pub(crate) const CHUNK_SCAN_BATCH: u32 = 64;
/// Chunk keys fetched by one batched range read.
const RANGE_FETCH_BATCH: usize = 64;
/// Encoded overhead of one element length prefix.
const ITEM_OVERHEAD: usize = 4;

/// One decoded chunk row with its full ordered payload.
#[derive(Debug, Clone)]
pub(crate) struct ChunkRow {
  /// Order-preserving payload after the `SubTag::Data` prefix.
  pub payload: Vec<u8>,
  /// Base signed sequence shared by split extensions.
  pub base_seq: i64,
  /// Decoded chunk body.
  pub chunk: ListChunk,
}

/// Encoded byte cost of one list element inside a chunk.
#[inline]
fn item_cost(item: &[u8]) -> usize {
  item.len().saturating_add(ITEM_OVERHEAD)
}

/// Total encoded byte cost of one element sequence.
pub(crate) fn item_byte_cnt(item_li: &[Vec<u8>]) -> usize {
  item_li
    .iter()
    .fold(0_usize, |sum, item| sum.saturating_add(item_cost(item)))
}

/// Whether one element sequence fits one mutable chunk.
pub(crate) fn chunk_fits(item_li: &[Vec<u8>], width: usize, byte_max: usize) -> bool {
  item_li.len() <= width && (item_li.len() <= 1 || item_byte_cnt(item_li) <= byte_max)
}

/// Packs one element sequence into full-width chunks.
///
/// This is the stable initial layout: normal elements fill a chunk up to the
/// item and byte ceiling, while an oversized element always occupies its own
/// chunk so later local edits can isolate it without touching its neighbours.
pub(crate) fn pack_chunk(item_li: &[Vec<u8>], width: usize, byte_max: usize) -> Vec<Vec<Vec<u8>>> {
  let mut out = Vec::new();
  let mut cur: Vec<Vec<u8>> = Vec::new();
  let mut byte_cnt = 0_usize;
  for item in item_li {
    let cost = item_cost(item);
    let oversized = width == 1 || cost > byte_max;
    if oversized {
      if !cur.is_empty() {
        out.push(take(&mut cur));
        byte_cnt = 0;
      }
      out.push(vec![item.clone()]);
      continue;
    }
    if !cur.is_empty() && (cur.len() >= width || byte_cnt.saturating_add(cost) > byte_max) {
      out.push(take(&mut cur));
      byte_cnt = 0;
    }
    byte_cnt = byte_cnt.saturating_add(cost);
    cur.push(item.clone());
  }
  if !cur.is_empty() {
    out.push(cur);
  }
  out
}

/// Splits one overflowing chunk into bounded balanced chunks.
pub(crate) fn split_chunk_item(
  item_li: Vec<Vec<u8>>,
  width: usize,
  byte_max: usize,
) -> Vec<Vec<Vec<u8>>> {
  if chunk_fits(&item_li, width, byte_max) {
    return vec![item_li];
  }
  let mut out = Vec::new();
  let mut segment: Vec<Vec<u8>> = Vec::new();
  for item in item_li {
    let oversized = width == 1 || item_cost(&item) > byte_max;
    if oversized {
      split_segment(&mut out, take(&mut segment), width, byte_max);
      out.push(vec![item]);
    } else {
      segment.push(item);
    }
  }
  split_segment(&mut out, segment, width, byte_max);
  out
}

/// Recursively balances one run of normal elements into fitting chunks.
fn split_segment(
  out: &mut Vec<Vec<Vec<u8>>>,
  item_li: Vec<Vec<u8>>,
  width: usize,
  byte_max: usize,
) {
  if item_li.is_empty() {
    return;
  }
  if chunk_fits(&item_li, width, byte_max) {
    out.push(item_li);
    return;
  }
  let cap = (item_li.len() / 2).max(1).min(width);
  let mut end = 0_usize;
  let mut byte_cnt = 0_usize;
  for item in item_li.iter().take(cap) {
    let cost = item_cost(item);
    if end > 0 && byte_cnt.saturating_add(cost) > byte_max {
      break;
    }
    byte_cnt = byte_cnt.saturating_add(cost);
    end += 1;
  }
  let end = end.max(1).min(item_li.len().saturating_sub(1)).max(1);
  let mut left = item_li;
  let right = left.split_off(end);
  split_segment(out, left, width, byte_max);
  split_segment(out, right, width, byte_max);
}

/// Builds one chunk body with no boundary offset.
#[inline]
pub(crate) fn chunk_of(item_li: Vec<Vec<u8>>) -> ListChunk {
  ListChunk {
    item_li: VecDeque::from(item_li),
  }
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Reads one bounded page of ordered chunk rows.
  ///
  /// `cursor` starts at [`Self::list_chunk_begin`] for forward scans and at
  /// [`Self::list_chunk_end`] for reverse scans, and is advanced past the last
  /// returned row.
  pub(crate) async fn list_chunk_page(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    forward: bool,
    cursor: &mut Vec<u8>,
    limit: u32,
  ) -> Result<Vec<ChunkRow>> {
    let prefix = self.data_start(version);
    let end = self.data_end(version);
    let pair_li = if forward {
      self
        .store
        .view_scan(&ctx.view(), cursor, &end, limit)
        .await?
    } else {
      self
        .store
        .view_scan_reverse(&ctx.view(), &prefix, cursor, limit)
        .await?
    };
    let mut out = Vec::with_capacity(pair_li.len());
    for (row_key, raw) in pair_li {
      let payload = row_key
        .strip_prefix(prefix.as_slice())
        .ok_or(Error::CorruptList)?
        .to_vec();
      if forward {
        *cursor = row_key;
        cursor.push(0);
      } else {
        *cursor = row_key;
      }
      let (base_seq, _) = parse_payload(&payload)?;
      let chunk = decode_list_chunk(&raw)?;
      out.push(ChunkRow {
        payload,
        base_seq,
        chunk,
      });
    }
    Ok(out)
  }

  /// Initial forward scan cursor of one version.
  pub(crate) fn list_chunk_begin(&self, version: u64) -> Vec<u8> {
    self.data_start(version)
  }

  /// Initial reverse scan cursor of one version.
  pub(crate) fn list_chunk_end(&self, version: u64) -> Vec<u8> {
    self.data_end(version)
  }

  /// Reads one chunk row by its full payload.
  pub(crate) async fn list_chunk_read(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    payload: &[u8],
  ) -> Result<Option<ListChunk>> {
    let key = list_chunk_payload_key(self.org_id(), self.phys_db(), version, payload);
    let mut value_li = self.store.view_get_li(&ctx.view(), vec![key]).await?;
    match value_li.pop().flatten() {
      Some(raw) => Ok(Some(decode_list_chunk(&raw)?)),
      None => Ok(None),
    }
  }

  /// Writes one chunk row under its full payload.
  pub(crate) fn list_chunk_write(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    payload: &[u8],
    chunk: &ListChunk,
  ) -> Result<()> {
    let key = list_chunk_payload_key(self.org_id(), self.phys_db(), version, payload);
    let raw = encode_list_chunk(chunk)?;
    ctx.mutation_li.push(MutationEntry::put(&key, &raw));
    Ok(())
  }

  /// Deletes one chunk row under its full payload.
  pub(crate) fn list_chunk_delete(&self, ctx: &mut TxnCtx<'_, B>, version: u64, payload: &[u8]) {
    let key = list_chunk_payload_key(self.org_id(), self.phys_db(), version, payload);
    ctx.mutation_li.push(MutationEntry::delete(&key));
  }

  /// Returns the first or last chunk row of one version.
  pub(crate) async fn list_chunk_boundary(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    side: ListSide,
  ) -> Result<Option<ChunkRow>> {
    let Some(payload) = self.list_dir_boundary_payload(ctx, version, side).await? else {
      return Ok(None);
    };
    let chunk = self
      .list_chunk_read(ctx, version, &payload)
      .await?
      .ok_or(Error::CorruptList)?;
    let (base_seq, _) = parse_payload(&payload)?;
    Ok(Some(ChunkRow {
      payload,
      base_seq,
      chunk,
    }))
  }

  /// Reads every live element of one version in logical order.
  pub(crate) async fn list_chunk_read_all(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
  ) -> Result<Vec<Vec<u8>>> {
    let mut cursor = self.list_chunk_begin(version);
    let mut out = Vec::new();
    loop {
      let row_li = self
        .list_chunk_page(ctx, version, true, &mut cursor, CHUNK_SCAN_PAGE)
        .await?;
      let page_len = row_li.len();
      for row in row_li {
        out.extend(row.chunk.item_li);
      }
      if page_len < CHUNK_SCAN_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Reads positions `[begin, end)` of one version in logical order.
  ///
  /// The directory locates only the chunks overlapping the range, so a tail
  /// range never scans or fetches the unrelated prefix.
  pub(crate) async fn list_chunk_read_range(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    len: usize,
    begin: usize,
    end: usize,
  ) -> Result<Vec<Vec<u8>>> {
    if begin >= end {
      return Ok(Vec::new());
    }
    let want_li = self
      .list_dir_range_entry(ctx, version, len, begin, end)
      .await?;
    let mut out = Vec::new();
    for batch in want_li.chunks(RANGE_FETCH_BATCH) {
      let key_li: Vec<Vec<u8>> = batch
        .iter()
        .map(|(payload, ..)| {
          list_chunk_payload_key(self.org_id(), self.phys_db(), version, payload)
        })
        .collect();
      let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
      for ((_, skip, take, cnt), raw) in batch.iter().zip(value_li) {
        let raw = raw.ok_or(Error::CorruptList)?;
        let chunk = decode_list_chunk(&raw)?;
        if chunk.item_li.len() != *cnt {
          return Err(Error::CorruptList);
        }
        out.extend(chunk.item_li.iter().skip(*skip).take(*take).cloned());
      }
    }
    Ok(out)
  }

  /// Locates the chunk and offset holding one logical index.
  pub(crate) async fn list_chunk_locate(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    index: usize,
    len: usize,
  ) -> Result<(ChunkRow, usize)> {
    if index >= len {
      return Err(Error::BadIndex);
    }
    let (payload, offset, cnt) = self.list_dir_locate(ctx, version, len, index).await?;
    let chunk = self
      .list_chunk_read(ctx, version, &payload)
      .await?
      .ok_or(Error::CorruptList)?;
    if chunk.item_li.len() != cnt {
      return Err(Error::CorruptList);
    }
    let (base_seq, _) = parse_payload(&payload)?;
    Ok((
      ChunkRow {
        payload,
        base_seq,
        chunk,
      },
      offset,
    ))
  }

  /// Pops up to `count` elements from one list boundary.
  pub(crate) async fn list_chunk_pop_item_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    side: ListSide,
    count: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let mut dir = ListDir::new();
    let out = self
      .list_chunk_pop_item_dir(ctx, version, &mut dir, side, count)
      .await?;
    self.list_dir_store(ctx, version, &mut dir)?;
    Ok(out)
  }

  /// Pops elements using an already loaded version directory.
  pub(crate) async fn list_chunk_pop_item_dir(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    dir: &mut ListDir,
    side: ListSide,
    count: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let mut out = Vec::new();
    if count == 0 {
      return Ok(out);
    }
    let forward = side.is_left();
    let mut cursor = if forward {
      self.list_chunk_begin(version)
    } else {
      self.list_chunk_end(version)
    };
    let mut done = false;
    while out.len() < count && !done {
      let remaining = count.saturating_sub(out.len());
      let page_limit = remaining.clamp(1, CHUNK_SCAN_BATCH as usize) as u32;
      let row_li = self
        .list_chunk_page(ctx, version, forward, &mut cursor, page_limit)
        .await?;
      let page_len = row_li.len();
      for row in row_li {
        let mut item_li = row.chunk.item_li;
        let take = (count - out.len()).min(item_li.len());
        if take == 0 {
          return Err(Error::CorruptList);
        }
        match side {
          ListSide::Left => out.extend(item_li.drain(..take)),
          ListSide::Right => {
            let split = item_li.len() - take;
            out.extend(item_li.drain(split..).rev());
          }
        }
        if item_li.is_empty() {
          self.list_chunk_delete(ctx, version, &row.payload);
          dir.remove(&row.payload);
        } else {
          let chunk = ListChunk { item_li };
          dir.insert(&row.payload, chunk.item_li.len());
          self.list_chunk_write(ctx, version, &row.payload, &chunk)?;
        }
        if out.len() >= count {
          done = true;
          break;
        }
      }
      if page_len < page_limit as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Prepends or appends `item_li` to a chunked list boundary.
  ///
  /// `side` is the command side: `Left` accepts `LPUSH` argument order and
  /// reverses it into logical order, `Right` accepts `RPUSH` argument order.
  pub(crate) async fn list_chunk_push_item_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    if item_li.is_empty() {
      return Ok(());
    }
    let mut dir = ListDir::new();
    self
      .list_chunk_push_item_dir(ctx, meta, &mut dir, side, item_li)
      .await?;
    self.list_dir_store(ctx, meta.version, &mut dir)?;
    Ok(())
  }

  /// Prepends or appends elements using an already loaded version directory.
  pub(crate) async fn list_chunk_push_item_dir(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    dir: &mut ListDir,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    if item_li.is_empty() {
      return Ok(());
    }
    let added_logical: Vec<Vec<u8>> = match side {
      ListSide::Right => item_li.to_vec(),
      ListSide::Left => item_li.iter().rev().cloned().collect(),
    };
    match side {
      ListSide::Right => {
        self
          .list_chunk_append_right(ctx, meta, dir, added_logical)
          .await?;
      }
      ListSide::Left => {
        self
          .list_chunk_prepend_left(ctx, meta, dir, added_logical)
          .await?;
      }
    }
    Ok(())
  }

  async fn list_chunk_append_right(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    dir: &mut ListDir,
    added: Vec<Vec<u8>>,
  ) -> Result<()> {
    let version = meta.version;
    let width = usize::try_from(chunk_width(meta)?).map_err(|_| Error::CorruptList)?;
    let byte_max = LIST_CHUNK_BYTE_MAX;
    let mut next_base = 0_i64;
    let mut offset = 0_usize;
    if let Some(payload) = self
      .list_dir_boundary_payload(ctx, version, ListSide::Right)
      .await?
    {
      let row_chunk = self
        .list_chunk_read(ctx, version, &payload)
        .await?
        .ok_or(Error::CorruptList)?;
      let base_seq = payload_base(&payload)?;
      let old_item_li: Vec<Vec<u8>> = row_chunk.item_li.iter().cloned().collect();
      let mut merged = old_item_li;
      let mut byte_cnt = item_byte_cnt(&merged);
      while offset < added.len() {
        let cost = item_cost(&added[offset]);
        if merged.len() >= width
          || cost > byte_max
          || (!merged.is_empty() && byte_cnt.saturating_add(cost) > byte_max)
        {
          break;
        }
        byte_cnt = byte_cnt.saturating_add(cost);
        merged.push(added[offset].clone());
        offset += 1;
      }
      if offset > 0 {
        let chunk = chunk_of(merged);
        dir.insert(&payload, chunk.item_li.len());
        self.list_chunk_write(ctx, version, &payload, &chunk)?;
      }
      next_base = base_seq.checked_add(1).ok_or(Error::CorruptList)?;
    }
    for group in pack_chunk(&added[offset..], width, byte_max) {
      let payload = encode_payload(next_base, 0)?;
      let item_cnt = group.len();
      let chunk = chunk_of(group);
      self.list_chunk_write(ctx, version, &payload, &chunk)?;
      dir.insert(&payload, item_cnt);
      next_base = next_base.checked_add(1).ok_or(Error::CorruptList)?;
    }
    Ok(())
  }

  async fn list_chunk_prepend_left(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    dir: &mut ListDir,
    added: Vec<Vec<u8>>,
  ) -> Result<()> {
    let version = meta.version;
    let width = usize::try_from(chunk_width(meta)?).map_err(|_| Error::CorruptList)?;
    let byte_max = LIST_CHUNK_BYTE_MAX;
    let mut first_base = 0_i64;
    let mut remaining_end = added.len();
    if let Some(payload) = self
      .list_dir_boundary_payload(ctx, version, ListSide::Left)
      .await?
    {
      let row_chunk = self
        .list_chunk_read(ctx, version, &payload)
        .await?
        .ok_or(Error::CorruptList)?;
      first_base = payload_base(&payload)?;
      let old_item_li: Vec<Vec<u8>> = row_chunk.item_li.iter().cloned().collect();
      let old_byte_cnt = item_byte_cnt(&old_item_li);
      let mut take = 0_usize;
      let mut new_byte_cnt = 0_usize;
      while take < added.len() {
        let idx = added.len() - 1 - take;
        let cost = item_cost(&added[idx]);
        if old_item_li.len().saturating_add(take).saturating_add(1) > width
          || cost > byte_max
          || old_byte_cnt
            .saturating_add(new_byte_cnt)
            .saturating_add(cost)
            > byte_max
        {
          break;
        }
        new_byte_cnt = new_byte_cnt.saturating_add(cost);
        take += 1;
      }
      if take > 0 {
        let mut merged: Vec<Vec<u8>> = added[added.len() - take..].to_vec();
        merged.extend(old_item_li);
        let chunk = chunk_of(merged);
        dir.insert(&payload, chunk.item_li.len());
        self.list_chunk_write(ctx, version, &payload, &chunk)?;
      }
      remaining_end = added.len() - take;
    }
    let remaining = &added[..remaining_end];
    let group_li = pack_chunk(remaining, width, byte_max);
    let group_cnt = i64::try_from(group_li.len()).map_err(|_| Error::BadCount)?;
    let start_base = first_base.checked_sub(group_cnt).ok_or(Error::BadCount)?;
    for (idx, group) in group_li.into_iter().enumerate() {
      let seq = start_base
        .checked_add(i64::try_from(idx).map_err(|_| Error::BadCount)?)
        .ok_or(Error::BadCount)?;
      let payload = encode_payload(seq, 0)?;
      let item_cnt = group.len();
      let chunk = chunk_of(group);
      self.list_chunk_write(ctx, version, &payload, &chunk)?;
      dir.insert(&payload, item_cnt);
    }
    Ok(())
  }

  /// Reads one boundary element of one list version.
  pub(crate) async fn list_chunk_peek_one(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    side: ListSide,
  ) -> Result<Vec<u8>> {
    let Some(row) = self.list_chunk_boundary(ctx, version, side).await? else {
      return Err(Error::CorruptList);
    };
    let item = if side.is_left() {
      row.chunk.item_li.into_iter().next()
    } else {
      row.chunk.item_li.into_iter().next_back()
    };
    item.ok_or(Error::CorruptList)
  }

  /// Writes one fresh chunked version from an element sequence.
  pub(crate) fn write_chunk_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    width: i64,
    item_li: &[Vec<u8>],
  ) -> Result<i64> {
    self.write_chunk_seq_from(ctx, version, width, 0, item_li)
  }

  /// Writes packed chunks starting at a base sequence and returns the next one.
  pub(crate) fn write_chunk_seq_from(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    width: i64,
    seq_start: i64,
    item_li: &[Vec<u8>],
  ) -> Result<i64> {
    let width_usize = usize::try_from(width).map_err(|_| Error::CorruptList)?;
    let group_li = pack_chunk(item_li, width_usize, LIST_CHUNK_BYTE_MAX);
    let mut seq = seq_start;
    let mut dir = ListDir::new();
    for group in group_li {
      let payload = encode_payload(seq, 0)?;
      let item_cnt = group.len();
      let chunk = chunk_of(group);
      self.list_chunk_write(ctx, version, &payload, &chunk)?;
      dir.insert(&payload, item_cnt);
      seq = seq.checked_add(1).ok_or(Error::BadCount)?;
    }
    self.list_dir_store(ctx, version, &mut dir)?;
    Ok(seq)
  }

  /// Rewrites one overflowing chunk into one or more chunk rows.
  ///
  /// Rebalances the shared base sequence group when no rank gap remains, and
  /// updates the directory entries of every written chunk.
  pub(crate) async fn write_split_chunk(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    dir: &mut ListDir,
    original: &[u8],
    group_li: Vec<Vec<Vec<u8>>>,
  ) -> Result<()> {
    if group_li.is_empty()
      || self
        .list_dir_get_effective(ctx, version, dir, original)
        .await?
        .is_none()
    {
      return Err(Error::CorruptList);
    }
    let mut first_payload = original.to_vec();
    let mut payload_li = Vec::with_capacity(group_li.len());
    if group_li.len() > 1 {
      let mut rebalanced = false;
      loop {
        payload_li.clear();
        payload_li.push(first_payload.clone());
        let upper = self
          .list_dir_next_effective(ctx, version, dir, &first_payload)
          .await?;
        let mut prev = first_payload.clone();
        let mut ok = true;
        for _ in 1..group_li.len() {
          let Some(next) = try_payload_after(&prev, upper.as_deref())? else {
            ok = false;
            break;
          };
          payload_li.push(next.clone());
          prev = next;
        }
        if ok {
          break;
        }
        if rebalanced {
          return Err(Error::CorruptList);
        }
        rebalanced = true;
        first_payload = self
          .list_chunk_rebalance_base(ctx, version, dir, &first_payload)
          .await?;
      }
    } else {
      payload_li.push(first_payload.clone());
    }
    for (payload, group) in payload_li.into_iter().zip(group_li) {
      let item_cnt = group.len();
      let chunk = chunk_of(group);
      self.list_chunk_write(ctx, version, &payload, &chunk)?;
      dir.insert(&payload, item_cnt);
    }
    Ok(())
  }
}
