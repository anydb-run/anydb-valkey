//! Interval trimming of chunked lists over the chunk directory.
//!
//! A normal trim deletes whole chunks outside the keep range and trims at most
//! the two boundary chunks, paging the directory from both ends without loading
//! the kept interior. A trim whose chunk deletion count exceeds the inline
//! budget builds a fresh unseen version and hands the old version to GC.

use std::ops::Range;

use anydb_kv::{KvClient, KvError};
use anydb_valkey_store::{ADAPTIVE_COUNTER_SHARD_CNT, AdaptiveCounter, ValkeyMeta, ValkeyType};
use hio::r#trait::RemoteWake;

use crate::{
  autoid::auto_slot,
  cfg::{LIST_ENC_AUTOID, LIST_ENC_CHUNKED},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::normalize_range,
  list_chunk_row::chunk_of,
  list_dir::ListDir,
  list_payload::payload_base,
};

/// Largest number of chunks a single in-place trim may delete.
pub(crate) const TRIM_INPLACE_CHUNK_MAX: usize = 128;
/// Survivors below which a trim that drops chunks rewrites the list.
pub(crate) const TRIM_REWRITE_KEEP_MAX: usize = 64;
/// Directory rows read by one boundary scan page.
const TRIM_DIR_PAGE: u32 = 64;
/// Number of AutoID length counter shards as a `usize`.
const SHARD_CNT: usize = ADAPTIVE_COUNTER_SHARD_CNT as usize;

/// One in-place trim action of a chunk directory entry.
pub(crate) enum TrimAction {
  /// The whole chunk falls outside the keep range.
  Delete {
    /// Full chunk payload.
    payload: Vec<u8>,
    /// Chunk element count reported by the directory.
    removed: usize,
  },
  /// The chunk partially overlaps the keep range.
  Trim {
    /// Full chunk payload.
    payload: Vec<u8>,
    /// Chunk element count expected inside the stored chunk.
    cnt: usize,
    /// Offset of the first kept element in the chunk.
    keep_start: usize,
    /// Number of kept elements in the chunk.
    keep_len: usize,
    /// Number of dropped elements in the chunk.
    removed: usize,
  },
}

/// Plan of one trim before any mutation is staged.
pub(crate) enum TrimPlan {
  /// The trim must switch to a fresh unseen version.
  Rewrite,
  /// The trim applies the listed in-place actions.
  InPlace(Vec<TrimAction>),
}

/// Whether a scan so far requires the rewrite path.
fn needs_rewrite(deleted: usize, kept: usize) -> bool {
  deleted > TRIM_INPLACE_CHUNK_MAX || (deleted > 0 && kept <= TRIM_REWRITE_KEEP_MAX)
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Applies one in-place trim using the directory to touch only boundaries.
  pub(crate) async fn list_trim_inplace(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    action_li: Vec<TrimAction>,
    range: Range<usize>,
  ) -> Result<()> {
    let Range { start: begin, end } = range;
    let mut dir = ListDir::new();
    let mut delta = [0_i64; SHARD_CNT];
    for action in action_li {
      match action {
        TrimAction::Delete { payload, removed } => {
          let chunk = self
            .list_chunk_read(ctx, meta.version, &payload)
            .await?
            .ok_or(Error::CorruptList)?;
          if chunk.item_li.len() != removed {
            return Err(Error::CorruptList);
          }
          self.list_chunk_delete(ctx, meta.version, &payload);
          dir.remove(&payload);
          if meta.encoding_tag() == LIST_ENC_AUTOID {
            let slot = auto_slot(payload_base(&payload)?)?;
            delta[slot] =
              delta[slot].saturating_sub(i64::try_from(removed).map_err(|_| Error::CorruptList)?);
          }
        }
        TrimAction::Trim {
          payload,
          cnt,
          keep_start,
          keep_len,
          removed,
        } => {
          let mut item_li: Vec<Vec<u8>> = self
            .list_chunk_read(ctx, meta.version, &payload)
            .await?
            .ok_or(Error::CorruptList)?
            .item_li
            .into_iter()
            .collect();
          if item_li.len() != cnt {
            return Err(Error::CorruptList);
          }
          let keep_end = keep_start.checked_add(keep_len).ok_or(Error::CorruptList)?;
          if keep_end > item_li.len() {
            return Err(Error::CorruptList);
          }
          item_li.drain(..keep_start);
          item_li.truncate(keep_len);
          if item_li.len() != keep_len {
            return Err(Error::CorruptList);
          }
          dir.insert(&payload, item_li.len());
          let chunk = chunk_of(item_li);
          self.list_chunk_write(ctx, meta.version, &payload, &chunk)?;
          if meta.encoding_tag() == LIST_ENC_AUTOID {
            let slot = auto_slot(payload_base(&payload)?)?;
            delta[slot] =
              delta[slot].saturating_sub(i64::try_from(removed).map_err(|_| Error::CorruptList)?);
          }
        }
      }
    }
    self.list_dir_store(ctx, meta.version, &mut dir)?;
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let mut next = meta.clone();
        next.kind = ValkeyType::List;
        next.exact_len = i64::try_from(end.saturating_sub(begin)).map_err(|_| Error::BadCount)?;
        self.store.push_meta(key, &next, ctx.mutation_li)?;
        Ok(())
      }
      LIST_ENC_AUTOID => {
        let mut shard_li = self.auto_shard_li(ctx, meta.version).await?;
        self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
        let expected = u64::try_from(end.saturating_sub(begin)).map_err(|_| Error::CorruptList)?;
        if AdaptiveCounter::total(&shard_li) != expected {
          return Err(Error::CorruptList);
        }
        self.store.push_meta(key, meta, ctx.mutation_li)?;
        Ok(())
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Plans one in-place trim by paging only the chunks outside the keep range.
  pub(crate) async fn list_trim_plan(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    len: usize,
    begin: usize,
    end: usize,
  ) -> Result<TrimPlan> {
    let kept = end.saturating_sub(begin);
    let mut action_li = Vec::new();
    let mut deleted = 0_usize;
    let mut left_pos = 0_usize;
    let mut end_in_left_chunk = false;
    if begin > 0 {
      let mut cursor = self.list_dir_start(version);
      let mut done = false;
      while !done {
        let page = self
          .list_dir_page(ctx, version, true, &mut cursor, TRIM_DIR_PAGE)
          .await?;
        if page.is_empty() {
          return Err(Error::CorruptList);
        }
        let page_len = page.len();
        for (payload, cnt) in page {
          let c1 = left_pos.checked_add(cnt).ok_or(Error::CorruptList)?;
          if c1 <= begin {
            deleted = deleted.saturating_add(1);
            if needs_rewrite(deleted, kept) {
              return Ok(TrimPlan::Rewrite);
            }
            action_li.push(TrimAction::Delete {
              payload,
              removed: cnt,
            });
            left_pos = c1;
            if left_pos == begin {
              done = true;
              break;
            }
            continue;
          }
          let keep_start = begin.checked_sub(left_pos).ok_or(Error::CorruptList)?;
          if end <= c1 {
            let keep_len = end.checked_sub(begin).ok_or(Error::CorruptList)?;
            if keep_len == 0 || keep_start.saturating_add(keep_len) > cnt {
              return Err(Error::CorruptList);
            }
            let removed = cnt.checked_sub(keep_len).ok_or(Error::CorruptList)?;
            action_li.push(TrimAction::Trim {
              payload,
              cnt,
              keep_start,
              keep_len,
              removed,
            });
            left_pos = c1;
            end_in_left_chunk = true;
          } else {
            let keep_len = c1.checked_sub(begin).ok_or(Error::CorruptList)?;
            if keep_len > cnt {
              return Err(Error::CorruptList);
            }
            let removed = cnt.checked_sub(keep_len).ok_or(Error::CorruptList)?;
            action_li.push(TrimAction::Trim {
              payload,
              cnt,
              keep_start,
              keep_len,
              removed,
            });
            left_pos = c1;
          }
          done = true;
          break;
        }
        if !done && page_len < TRIM_DIR_PAGE as usize {
          return Err(Error::CorruptList);
        }
      }
    }
    if end < len {
      let mut tail = len;
      let mut reached = false;
      let mut cursor = self.list_dir_end(version);
      while !reached {
        let page = self
          .list_dir_page(ctx, version, false, &mut cursor, TRIM_DIR_PAGE)
          .await?;
        if page.is_empty() {
          return Err(Error::CorruptList);
        }
        let page_len = page.len();
        for (payload, cnt) in page {
          let c0 = tail.checked_sub(cnt).ok_or(Error::CorruptList)?;
          if c0 >= end {
            deleted = deleted.saturating_add(1);
            if needs_rewrite(deleted, kept) {
              return Ok(TrimPlan::Rewrite);
            }
            action_li.push(TrimAction::Delete {
              payload,
              removed: cnt,
            });
            tail = c0;
            if tail == end {
              reached = true;
              break;
            }
            continue;
          }
          if end_in_left_chunk {
            if tail != left_pos {
              return Err(Error::CorruptList);
            }
            reached = true;
            break;
          }
          let keep_len = end.checked_sub(c0).ok_or(Error::CorruptList)?;
          if keep_len == 0 || keep_len > cnt || c0 < left_pos {
            return Err(Error::CorruptList);
          }
          let removed = cnt.checked_sub(keep_len).ok_or(Error::CorruptList)?;
          if removed == 0 {
            return Err(Error::CorruptList);
          }
          action_li.push(TrimAction::Trim {
            payload,
            cnt,
            keep_start: 0,
            keep_len,
            removed,
          });
          reached = true;
          break;
        }
        if !reached && page_len < TRIM_DIR_PAGE as usize {
          return Err(Error::CorruptList);
        }
      }
    }
    Ok(TrimPlan::InPlace(action_li))
  }

  /// Validates the complete directory shape before switching to a rewrite.
  pub(crate) async fn list_trim_validate_dir(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    len: usize,
  ) -> Result<()> {
    let dir = self.list_dir_load(ctx, version).await?;
    if !dir.matches_len(len)? {
      return Err(Error::CorruptList);
    }
    Ok(())
  }

  /// Rewrites a large trim into one unseen version.
  pub(crate) async fn list_trim_rewrite(
    &self,
    key: &[u8],
    old_meta: &ValkeyMeta,
    start: i64,
    stop: i64,
  ) -> Result<()> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(cur_meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if cur_meta != *old_meta {
      self.store.finish_txn(txn, mutation_li).await?;
      return Err(Error::Kv(KvError::Conflict));
    }
    let (all_item_li, digest) = self.list_chunk_snapshot(&mut ctx, cur_meta.version).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    // Re-normalize against the snapshot actually read. An AutoID metadata row
    // keeps its version and exact length while pushes and pops only move the
    // length shards, so the range from the first transaction may be stale.
    let kept = match normalize_range(start, stop, all_item_li.len()) {
      Some((begin, end)) => all_item_li
        .get(begin..end)
        .ok_or(Error::CorruptList)?
        .to_vec(),
      None => Vec::new(),
    };
    self
      .list_rewrite_snapshot(key, &cur_meta, digest, &kept)
      .await
  }
}
