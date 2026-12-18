//! Local list insertion and removal over the unified chunk layout.
//!
//! Small edits rewrite only the chunks they touch and the list directory. A
//! removal that spans many chunks switches to an unseen new version whose
//! chunks are written in bounded transactions and published once.

use std::collections::{BTreeMap, BTreeSet};

use anydb_kv::{KvClient, KvError};
use anydb_valkey_store::{ADAPTIVE_COUNTER_SHARD_CNT, AdaptiveCounter, ValkeyMeta, ValkeyType};
use hio::r#trait::RemoteWake;

use crate::{
  autoid::auto_slot,
  cfg::{LIST_CHUNK_BYTE_MAX, LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE},
  chunk::decode_inline_item_li,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list_chunk_row::{CHUNK_SCAN_BATCH, chunk_fits, chunk_of, item_byte_cnt, split_chunk_item},
  list_dir::ListDir,
  list_ext::chunk_width,
  list_payload::payload_base,
};

/// Chunk edits a single removal transaction may stage before rewriting.
const EDIT_CHUNK_MAX: usize = 32;
/// Number of AutoID length counter shards as a `usize`.
const SHARD_CNT: usize = ADAPTIVE_COUNTER_SHARD_CNT as usize;

/// One planned chunk rewrite of a local removal.
struct ChunkEdit {
  /// Full ordered payload of the chunk row.
  payload: Vec<u8>,
  /// Base sequence used for counter shard accounting.
  base_seq: i64,
  /// Remaining items after the removal.
  item_li: Vec<Vec<u8>>,
  /// Number of removed elements in this chunk.
  removed: usize,
}

/// Outcome of one removal planning pass.
enum RemovePlan {
  /// No element matched, so nothing is written.
  None,
  /// A bounded local edit set applied inside the current transaction.
  Local {
    /// Total removed count.
    removed: usize,
    /// Per-chunk final content.
    edit_li: Vec<ChunkEdit>,
  },
  /// Too many chunks changed; rewrite under an unseen new version.
  Rewrite,
}

/// Removed elements of one full-list match pass.
struct Removed {
  /// Kept elements in logical order.
  item_li: Vec<Vec<u8>>,
  /// Number of removed elements.
  cnt: u64,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `LINSERT`: inserts before or after the first pivot occurrence.
  pub(crate) async fn list_insert(
    &self,
    key: &[u8],
    before: bool,
    pivot: &[u8],
    value: &[u8],
  ) -> Result<i64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    if meta.encoding_tag() == LIST_ENC_INLINE {
      let mut item_li = decode_inline_item_li(&meta.ext_header)?;
      let Some(pos) = item_li.iter().position(|item| item.as_slice() == pivot) else {
        self.store.finish_txn(txn, mutation_li).await?;
        return Ok(-1);
      };
      let at = if before { pos } else { pos + 1 };
      item_li.insert(at, value.to_vec());
      let len = self
        .list_rewrite_txn(&mut ctx, key, &meta, &item_li)
        .await?;
      self.store.finish_txn(txn, mutation_li).await?;
      self.dispatch_key(key, 1)?;
      return i64::try_from(len).map_err(|_| Error::BadCount);
    }
    let width = usize::try_from(chunk_width(&meta)?).map_err(|_| Error::CorruptList)?;
    let mut dir = ListDir::new();
    let mut cursor = self.list_chunk_begin(meta.version);
    let mut new_len = 0_usize;
    let mut found = false;
    let mut page_limit = 1_u32;
    while !found {
      let row_li = self
        .list_chunk_page(&mut ctx, meta.version, true, &mut cursor, page_limit)
        .await?;
      if row_li.is_empty() {
        break;
      }
      let page_len = row_li.len();
      for row in row_li {
        let mut item_li: Vec<Vec<u8>> = row.chunk.item_li.into_iter().collect();
        let Some(pos) = item_li.iter().position(|item| item.as_slice() == pivot) else {
          continue;
        };
        // Validate the directory count through a bounded scan so the touched
        // row is not fetched twice by commit-time accounting.
        let mut dir_cursor = self.list_dir_key(meta.version, &row.payload);
        let dir_page = self
          .list_dir_page(&mut ctx, meta.version, true, &mut dir_cursor, 1)
          .await?;
        let dir_cnt = dir_page
          .into_iter()
          .find_map(|(payload, cnt)| (payload == row.payload).then_some(cnt))
          .ok_or(Error::CorruptList)?;
        if dir_cnt != item_li.len() {
          return Err(Error::CorruptList);
        }
        let at = if before { pos } else { pos + 1 };
        item_li.insert(at, value.to_vec());
        dir.seed(&row.payload, dir_cnt);
        let group_li = if chunk_fits(&item_li, width, LIST_CHUNK_BYTE_MAX) {
          vec![item_li]
        } else if item_li.len() > dir_cnt
          && chunk_fits(&item_li[..dir_cnt], width, LIST_CHUNK_BYTE_MAX)
        {
          // Keep the original payload count so the touched directory row is
          // unchanged and only the new overflow row is staged.
          let tail = item_li.split_off(dir_cnt);
          vec![item_li, tail]
        } else {
          split_chunk_item(item_li, width, LIST_CHUNK_BYTE_MAX)
        };
        self
          .write_split_chunk(&mut ctx, meta.version, &mut dir, &row.payload, group_li)
          .await?;
        self.list_dir_store(&mut ctx, meta.version, &mut dir)?;
        new_len = self
          .apply_insert_len(&mut ctx, key, &meta, row.base_seq)
          .await?;
        found = true;
        break;
      }
      if !found {
        if page_len < page_limit as usize {
          break;
        }
        page_limit = page_limit.saturating_mul(2).min(CHUNK_SCAN_BATCH);
      }
    }
    if !found {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(-1);
    }
    self.store.finish_txn(txn, mutation_li).await?;
    self.dispatch_key(key, 1)?;
    i64::try_from(new_len).map_err(|_| Error::BadCount)
  }

  async fn apply_insert_len(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    base_seq: i64,
  ) -> Result<usize> {
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let old_len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptList)?;
        let new_len = old_len.checked_add(1).ok_or(Error::BadCount)?;
        let mut next = meta.clone();
        next.kind = ValkeyType::List;
        next.exact_len = i64::try_from(new_len).map_err(|_| Error::BadCount)?;
        self.store.push_meta(key, &next, ctx.mutation_li)?;
        Ok(new_len)
      }
      LIST_ENC_AUTOID => {
        let mut shard_li = self.auto_shard_li(ctx, meta.version).await?;
        let old_len =
          usize::try_from(AdaptiveCounter::total(&shard_li)).map_err(|_| Error::CorruptList)?;
        let mut delta = [0_i64; SHARD_CNT];
        let slot = auto_slot(base_seq)?;
        delta[slot] = delta[slot].saturating_add(1);
        self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
        self.store.push_meta(key, meta, ctx.mutation_li)?;
        old_len.checked_add(1).ok_or(Error::BadCount)
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// `LREM`: removes matching elements and returns the removed count.
  pub(crate) async fn list_rem(&self, key: &[u8], count: i64, element: &[u8]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    if meta.encoding_tag() == LIST_ENC_INLINE {
      let item_li = decode_inline_item_li(&meta.ext_header)?;
      let removed = remove_match_li(item_li, count, element)?;
      if removed.cnt == 0 {
        self.store.finish_txn(txn, mutation_li).await?;
        return Ok(0);
      }
      self
        .list_rewrite_txn(&mut ctx, key, &meta, &removed.item_li)
        .await?;
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(removed.cnt);
    }
    let plan = self.list_rem_plan(&mut ctx, &meta, count, element).await?;
    match plan {
      RemovePlan::None => {
        self.store.finish_txn(txn, mutation_li).await?;
        Ok(0)
      }
      RemovePlan::Local { removed, edit_li } => {
        self
          .apply_rem_edit(&mut ctx, key, &meta, removed, edit_li)
          .await?;
        self.store.finish_txn(txn, mutation_li).await?;
        Ok(u64::try_from(removed).map_err(|_| Error::CorruptList)?)
      }
      RemovePlan::Rewrite => {
        self.store.finish_txn(txn, mutation_li).await?;
        self.list_rem_rewrite(key, &meta, count, element).await
      }
    }
  }

  async fn list_rem_plan(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    count: i64,
    element: &[u8],
  ) -> Result<RemovePlan> {
    let forward = count >= 0;
    let limit = match count {
      0 => usize::MAX,
      _ => match usize::try_from(count.unsigned_abs()) {
        Ok(value) => value,
        Err(_) => usize::MAX,
      },
    };
    let mut cursor = if forward {
      self.list_chunk_begin(meta.version)
    } else {
      self.list_chunk_end(meta.version)
    };
    let mut removed = 0_usize;
    let mut edit_li = Vec::new();
    let mut done = false;
    let mut page_limit = 1_u32;
    while removed < limit && !done {
      let row_li = self
        .list_chunk_page(ctx, meta.version, forward, &mut cursor, page_limit)
        .await?;
      if row_li.is_empty() {
        break;
      }
      let page_len = row_li.len();
      for row in row_li {
        let item_li: Vec<Vec<u8>> = row.chunk.item_li.into_iter().collect();
        let limit_here = limit.saturating_sub(removed);
        let chunk_len = item_li.len();
        let (kept, removed_here) = remove_chunk_match(item_li, forward, limit_here, element);
        if removed_here == 0 {
          continue;
        }
        let dir_cnt = self
          .list_dir_get(ctx, meta.version, &row.payload)
          .await?
          .ok_or(Error::CorruptList)?;
        if dir_cnt != chunk_len {
          return Err(Error::CorruptList);
        }
        removed = removed.saturating_add(removed_here);
        edit_li.push(ChunkEdit {
          payload: row.payload,
          base_seq: row.base_seq,
          item_li: kept,
          removed: removed_here,
        });
        if edit_li.len() > EDIT_CHUNK_MAX {
          return Ok(RemovePlan::Rewrite);
        }
        if removed >= limit {
          done = true;
          break;
        }
      }
      if !done {
        if page_len < page_limit as usize {
          break;
        }
        page_limit = page_limit.saturating_mul(2).min(CHUNK_SCAN_BATCH);
      }
    }
    if removed == 0 {
      return Ok(RemovePlan::None);
    }
    Ok(RemovePlan::Local { removed, edit_li })
  }

  async fn apply_rem_edit(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    removed: usize,
    edit_li: Vec<ChunkEdit>,
  ) -> Result<()> {
    let width = usize::try_from(chunk_width(meta)?).map_err(|_| Error::CorruptList)?;
    let mut dir = ListDir::new();
    let mut final_map: BTreeMap<Vec<u8>, Vec<Vec<u8>>> = BTreeMap::new();
    let mut queue: BTreeSet<Vec<u8>> = BTreeSet::new();
    let mut delta = [0_i64; SHARD_CNT];
    for edit in edit_li {
      let slot = auto_slot(edit.base_seq)?;
      delta[slot] =
        delta[slot].saturating_sub(i64::try_from(edit.removed).map_err(|_| Error::CorruptList)?);
      queue.insert(edit.payload.clone());
      final_map.insert(edit.payload, edit.item_li);
    }
    let mut deleted: BTreeSet<Vec<u8>> = BTreeSet::new();
    let mut write_map: BTreeMap<Vec<u8>, Vec<Vec<u8>>> = BTreeMap::new();
    while let Some(payload) = queue.pop_first() {
      let Some(mut item_li) = final_map.remove(&payload) else {
        continue;
      };
      if item_li.is_empty() {
        deleted.insert(payload);
        continue;
      }
      if item_li.len().saturating_mul(2) <= width
        && let Some(next_payload) = self
          .list_dir_next_payload(ctx, meta.version, &payload)
          .await?
        && final_map.contains_key(&next_payload)
        && !deleted.contains(&next_payload)
        && payload_base(&payload)? == payload_base(&next_payload)?
        && let Some(next_item) = final_map.remove(&next_payload)
      {
        queue.remove(&next_payload);
        if pair_fits(&item_li, &next_item, width) {
          item_li.extend(next_item);
          deleted.insert(next_payload);
        } else {
          final_map.insert(next_payload.clone(), next_item);
          queue.insert(next_payload);
        }
      }
      deleted.remove(&payload);
      write_map.insert(payload, item_li);
    }
    for payload in &deleted {
      self.list_chunk_delete(ctx, meta.version, payload);
      dir.remove(payload);
    }
    for (payload, item_li) in write_map {
      dir.insert(&payload, item_li.len());
      let chunk = chunk_of(item_li);
      self.list_chunk_write(ctx, meta.version, &payload, &chunk)?;
    }
    self.list_dir_store(ctx, meta.version, &mut dir)?;
    self.apply_rem_len(ctx, key, meta, removed, &delta).await
  }

  async fn apply_rem_len(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    removed: usize,
    delta: &[i64; SHARD_CNT],
  ) -> Result<()> {
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let old_len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptList)?;
        let new_len = old_len.checked_sub(removed).ok_or(Error::CorruptList)?;
        if new_len == 0 {
          self.store.push_drop(key, meta, ctx.mutation_li).await?;
          self.forget_append(key);
        } else {
          let mut next = meta.clone();
          next.exact_len = i64::try_from(new_len).map_err(|_| Error::BadCount)?;
          self.store.push_meta(key, &next, ctx.mutation_li)?;
        }
        Ok(())
      }
      LIST_ENC_AUTOID => {
        let mut shard_li = self.auto_shard_li(ctx, meta.version).await?;
        let old_len =
          usize::try_from(AdaptiveCounter::total(&shard_li)).map_err(|_| Error::CorruptList)?;
        let new_len = old_len.checked_sub(removed).ok_or(Error::CorruptList)?;
        if new_len == 0 {
          self.store.push_drop(key, meta, ctx.mutation_li).await?;
          self.forget_append(key);
        } else {
          self.auto_counter_apply(ctx, meta, delta, &mut shard_li)?;
          self.store.push_meta(key, meta, ctx.mutation_li)?;
        }
        Ok(())
      }
      _ => Err(Error::CorruptList),
    }
  }

  async fn list_rem_rewrite(
    &self,
    key: &[u8],
    old_meta: &ValkeyMeta,
    count: i64,
    element: &[u8],
  ) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(cur_meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    if cur_meta != *old_meta {
      self.store.finish_txn(txn, mutation_li).await?;
      return Err(Error::Kv(KvError::Conflict));
    }
    let (all_item_li, digest) = self.list_chunk_snapshot(&mut ctx, cur_meta.version).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    let removed = remove_match_li(all_item_li, count, element)?;
    if removed.cnt == 0 {
      return Ok(0);
    }
    self
      .list_rewrite_snapshot(key, &cur_meta, digest, &removed.item_li)
      .await?;
    Ok(removed.cnt)
  }
}

fn pair_fits(left: &[Vec<u8>], right: &[Vec<u8>], width: usize) -> bool {
  let len = left.len().saturating_add(right.len());
  if len > width {
    return false;
  }
  if len <= 1 {
    return true;
  }
  item_byte_cnt(left).saturating_add(item_byte_cnt(right)) <= LIST_CHUNK_BYTE_MAX
}

fn remove_chunk_match(
  item_li: Vec<Vec<u8>>,
  forward: bool,
  limit: usize,
  element: &[u8],
) -> (Vec<Vec<u8>>, usize) {
  remove_match(item_li, forward, limit, element)
}

/// Removes up to `limit` matches from one side of an element sequence.
fn remove_match(
  item_li: Vec<Vec<u8>>,
  forward: bool,
  limit: usize,
  element: &[u8],
) -> (Vec<Vec<u8>>, usize) {
  let mut removed = 0_usize;
  let mut kept = Vec::with_capacity(item_li.len());
  if forward {
    for item in item_li {
      if removed < limit && item.as_slice() == element {
        removed += 1;
      } else {
        kept.push(item);
      }
    }
  } else {
    for item in item_li.into_iter().rev() {
      if removed < limit && item.as_slice() == element {
        removed += 1;
      } else {
        kept.push(item);
      }
    }
    kept.reverse();
  }
  (kept, removed)
}

fn remove_match_li(item_li: Vec<Vec<u8>>, count: i64, element: &[u8]) -> Result<Removed> {
  let limit = if count == 0 {
    usize::MAX
  } else {
    match usize::try_from(count.unsigned_abs()) {
      Ok(value) => value,
      Err(_) => usize::MAX,
    }
  };
  let (kept_li, removed) = remove_match(item_li, count >= 0, limit, element);
  Ok(Removed {
    item_li: kept_li,
    cnt: u64::try_from(removed).map_err(|_| Error::CorruptList)?,
  })
}
