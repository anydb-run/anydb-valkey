//! Lock-free AutoID queue mode for hot append-contended lists.
//!
//! Promotion rewrites the list once into ordered chunks whose sequence comes
//! from an `anydb_autoid` window: every producer owns its own chunk row, so a
//! multi-core append never contends on the shared metadata key. The length is
//! the shared `AdaptiveCounter` over the same 64 shards large hashes use, read
//! once per command in `i64` form, so a write never scans the shards twice.

use anydb_autoid::AutoIdKind;
use anydb_base::xxh3_64;
use anydb_kv::KvClient;
use anydb_valkey_store::{
  ADAPTIVE_COUNTER_SHARD_CNT, AdaptiveCounter, CounterDelta, ValkeyMeta, ValkeyType,
};
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{
    LIST_CHUNK_BYTE_MAX, LIST_ENC_AUTOID, LIST_LEN_MODE_SHARDED, queue_head_seq_key, queue_seq_key,
  },
  chunk::decode_list_chunk,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::ListSide,
  list_chunk_row::{chunk_of, pack_chunk},
  list_dir::ListDir,
  list_ext::{chunk_width, set_chunk_width},
  list_payload::{encode_payload, payload_base},
};

/// Rows read by one page of an AutoID chunk sweep.
const AUTOID_SWEEP_PAGE: u32 = 1_024;
/// Number of length counter shards as a `usize`.
const SHARD_CNT: usize = ADAPTIVE_COUNTER_SHARD_CNT as usize;

/// Inputs of one AutoID push batch.
struct AutoPush<'a> {
  /// User key whose sequence window is reserved.
  key: &'a [u8],
  /// Live metadata of the pushing list.
  meta: &'a ValkeyMeta,
  /// Command side the batch is pushed to.
  side: ListSide,
  /// Whether `meta.version` was freshly allocated in this transaction.
  fresh_version: bool,
  /// Whether the caller needs the accurate total length across all shards.
  need_len: bool,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Sums the adaptive counter of one AutoID list.
  pub(crate) async fn auto_len(&self, ctx: &mut TxnCtx<'_, B>, meta: &ValkeyMeta) -> Result<usize> {
    let counter = AdaptiveCounter::from_meta(meta);
    if !counter.sharded() {
      return usize::try_from(counter.len()).map_err(|_| Error::CorruptList);
    }
    let shard_li = self.auto_shard_li(ctx, meta.version).await?;
    usize::try_from(AdaptiveCounter::total(&shard_li)).map_err(|_| Error::CorruptList)
  }

  /// Reads all 64 counter shards of one version in `i64` form.
  pub(crate) async fn auto_shard_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
  ) -> Result<Vec<i64>> {
    let key_li: Vec<Vec<u8>> = (0..SHARD_CNT)
      .map(|slot| self.counter_key(version, slot as u8))
      .collect();
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    let mut out = Vec::with_capacity(SHARD_CNT);
    for raw in value_li {
      out.push(match raw {
        Some(raw) => CounterDelta::decode(&raw)?,
        None => 0,
      });
    }
    Ok(out)
  }

  /// Reads only the shard slots touched by non-zero entries in `delta`.
  async fn auto_touched_shard_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    delta: &[i64; SHARD_CNT],
  ) -> Result<Vec<i64>> {
    let mut slot_li = Vec::new();
    let mut key_li = Vec::new();
    for (slot, &d) in delta.iter().enumerate() {
      if d != 0 {
        slot_li.push(slot);
        key_li.push(self.counter_key(version, slot as u8));
      }
    }
    let mut out = vec![0_i64; SHARD_CNT];
    if key_li.is_empty() {
      return Ok(out);
    }
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    for (slot, raw) in slot_li.into_iter().zip(value_li) {
      if let Some(raw) = raw {
        out[slot] = CounterDelta::decode(&raw)?;
      }
    }
    Ok(out)
  }

  /// Applies signed shard deltas onto one shard snapshot already read.
  pub(crate) fn auto_counter_apply(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    delta: &[i64; SHARD_CNT],
    shard_li: &mut [i64],
  ) -> Result<()> {
    let mut counter = AdaptiveCounter::from_meta(meta);
    for (slot, delta) in delta.iter().enumerate() {
      if *delta == 0 {
        continue;
      }
      let plan = counter.apply_slot(slot as u8, *delta)?;
      counter.push_mutation_li(
        (self.org_id(), self.phys_db(), meta.version),
        plan,
        shard_li,
        ctx.mutation_li,
      );
    }
    Ok(())
  }

  /// Spins one element between the two ends of one AutoID list in place.
  pub(crate) async fn auto_spin_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side_from: ListSide,
    side_to: ListSide,
  ) -> Result<Vec<u8>> {
    let mut dir = ListDir::new();
    let mut delta = [0_i64; SHARD_CNT];
    let Some(payload) = self
      .list_dir_boundary_payload(ctx, meta.version, side_from)
      .await?
    else {
      return Err(Error::CorruptList);
    };
    let base_seq = payload_base(&payload)?;
    let mut chunk = self
      .list_chunk_read(ctx, meta.version, &payload)
      .await?
      .ok_or(Error::CorruptList)?;
    let item = if side_from.is_left() {
      chunk.item_li.pop_front().ok_or(Error::CorruptList)?
    } else {
      chunk.item_li.pop_back().ok_or(Error::CorruptList)?
    };
    let slot = auto_slot(base_seq)?;
    delta[slot] = delta[slot].saturating_sub(1);
    if chunk.item_li.is_empty() {
      self.list_chunk_delete(ctx, meta.version, &payload);
      dir.remove(&payload);
    } else {
      dir.insert(&payload, chunk.item_li.len());
      self.list_chunk_write(ctx, meta.version, &payload, &chunk)?;
    }
    self
      .store
      .emit_wake_signal(key, ctx.txn.start_ts(), ctx.mutation_li);
    let queue_seq = xxh3_64(key);
    let seq_key = match side_to {
      ListSide::Right => queue_seq_key(self.org_id(), self.phys_db(), queue_seq),
      ListSide::Left => queue_head_seq_key(self.org_id(), self.phys_db(), queue_seq),
    };
    let budget = ctx.txn.budget();
    let range = self
      .autoid
      .alloc_batch_budget(
        seq_key,
        AutoIdKind::Sequence,
        1,
        self.store.now_ms(&ctx.view()),
        budget,
      )
      .await?;
    let id = *range.start();
    let seq_new = match side_to {
      ListSide::Right => id,
      ListSide::Left => -id,
    };
    let chunk_new = chunk_of(vec![item.clone()]);
    let payload = encode_payload(seq_new, 0)?;
    self.list_chunk_write(ctx, meta.version, &payload, &chunk_new)?;
    dir.insert(&payload, 1);
    let slot_new = auto_slot(seq_new)?;
    delta[slot_new] = delta[slot_new].saturating_add(1);
    let mut shard_li = self
      .auto_touched_shard_li(ctx, meta.version, &delta)
      .await?;
    self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
    self.list_dir_store(ctx, meta.version, &mut dir)?;
    Ok(item)
  }

  /// Appends or prepends a batch under one reserved AutoID window without
  /// taking an exclusive lock on `meta_key`.
  pub(crate) async fn auto_push_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    if item_li.is_empty() {
      return self.auto_len(ctx, meta).await;
    }
    self
      .store
      .emit_wake_signal(key, ctx.txn.start_ts(), ctx.mutation_li);
    let mut dir = ListDir::new();
    let push = AutoPush {
      key,
      meta,
      side,
      fresh_version: false,
      need_len: true,
    };
    let new_len = self
      .auto_push_with_dir(ctx, &push, item_li, &mut dir)
      .await?;
    self.list_dir_store(ctx, meta.version, &mut dir)?;
    Ok(new_len)
  }

  /// Appends or prepends a batch without reading untouched shards when caller ignores length.
  pub(crate) async fn auto_push_no_len_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    if item_li.is_empty() {
      return Ok(());
    }
    self
      .store
      .emit_wake_signal(key, ctx.txn.start_ts(), ctx.mutation_li);
    let mut dir = ListDir::new();
    let push = AutoPush {
      key,
      meta,
      side,
      fresh_version: false,
      need_len: false,
    };
    let _ = self
      .auto_push_with_dir(ctx, &push, item_li, &mut dir)
      .await?;
    self.list_dir_store(ctx, meta.version, &mut dir)?;
    Ok(())
  }

  /// Writes one AutoID push batch using an already loaded directory.
  async fn auto_push_with_dir(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    push: &AutoPush<'_>,
    item_li: &[Vec<u8>],
    dir: &mut ListDir,
  ) -> Result<usize> {
    let AutoPush {
      key,
      meta,
      side,
      fresh_version,
      need_len,
    } = *push;
    let width = usize::try_from(chunk_width(meta)?).map_err(|_| Error::CorruptList)?;
    let group_li = pack_chunk(item_li, width, LIST_CHUNK_BYTE_MAX);
    let group_cnt = group_li.len();
    let queue_seq = xxh3_64(key);
    let seq_key = match side {
      ListSide::Right => queue_seq_key(self.org_id(), self.phys_db(), queue_seq),
      ListSide::Left => queue_head_seq_key(self.org_id(), self.phys_db(), queue_seq),
    };
    let budget = ctx.txn.budget();
    let range = self
      .autoid
      .alloc_batch_budget(
        seq_key,
        AutoIdKind::Sequence,
        u64::try_from(group_cnt).map_err(|_| Error::BadCount)?,
        self.store.now_ms(&ctx.view()),
        budget,
      )
      .await?;
    let start = *range.start();
    let mut delta = [0_i64; SHARD_CNT];
    for (idx, group) in group_li.into_iter().enumerate() {
      let id = start
        .checked_add(i64::try_from(idx).map_err(|_| Error::BadCount)?)
        .ok_or(Error::BadCount)?;
      let seq = match side {
        ListSide::Right => id,
        ListSide::Left => -id,
      };
      let item_cnt = group.len();
      let chunk_item_li = match side {
        ListSide::Right => group,
        ListSide::Left => group.into_iter().rev().collect(),
      };
      let chunk = chunk_of(chunk_item_li);
      let payload = encode_payload(seq, 0)?;
      self.list_chunk_write(ctx, meta.version, &payload, &chunk)?;
      dir.insert(&payload, item_cnt);
      let slot = auto_slot(seq)?;
      delta[slot] =
        delta[slot].saturating_add(i64::try_from(item_cnt).map_err(|_| Error::BadCount)?);
    }
    let mut shard_li = if fresh_version {
      vec![0_i64; SHARD_CNT]
    } else if need_len {
      self.auto_shard_li(ctx, meta.version).await?
    } else {
      self
        .auto_touched_shard_li(ctx, meta.version, &delta)
        .await?
    };
    let total_before = AdaptiveCounter::total(&shard_li);
    self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
    Ok(
      usize::try_from(total_before)
        .map_err(|_| Error::CorruptList)?
        .saturating_add(item_li.len()),
    )
  }

  /// Pops up to `count` elements from one side of an AutoID list.
  pub(crate) async fn auto_pop_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    count: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let mut shard_li = self.auto_shard_li(ctx, meta.version).await?;
    let total_before =
      usize::try_from(AdaptiveCounter::total(&shard_li)).map_err(|_| Error::CorruptList)?;
    if total_before == 0 {
      self.store.push_drop(key, meta, ctx.mutation_li).await?;
      self.forget_append(key);
      return Ok(Vec::new());
    }
    if count == 0 {
      return Ok(Vec::new());
    }
    let mut dir = ListDir::new();
    let prefix = self.data_start(meta.version);
    let end = self.data_end(meta.version);
    let mut cursor_front = prefix.clone();
    let mut cursor_back = end.clone();
    let mut delta = [0_i64; SHARD_CNT];
    let mut out = Vec::new();
    while out.len() < count {
      let limit = (count - out.len()).min(AUTOID_SWEEP_PAGE as usize);
      let page = u32::try_from(limit).map_err(|_| Error::BadCount)?;
      let pair_li = match side {
        ListSide::Left => {
          self
            .store
            .view_scan(&ctx.view(), &cursor_front, &end, page)
            .await?
        }
        ListSide::Right => {
          self
            .store
            .view_scan_reverse(&ctx.view(), &prefix, &cursor_back, page)
            .await?
        }
      };
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let payload = row_key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptList)?
          .to_vec();
        let base_seq = payload_base(&payload)?;
        match side {
          ListSide::Left => {
            cursor_front = row_key;
            cursor_front.push(0);
          }
          ListSide::Right => cursor_back = row_key,
        }
        let mut chunk = decode_list_chunk(&raw)?;
        let take = (count - out.len()).min(chunk.item_li.len());
        if take == 0 {
          continue;
        }
        match side {
          ListSide::Left => out.extend(chunk.item_li.drain(..take)),
          ListSide::Right => {
            let split = chunk.item_li.len() - take;
            out.extend(chunk.item_li.drain(split..).rev());
          }
        }
        let slot = auto_slot(base_seq)?;
        delta[slot] =
          delta[slot].saturating_sub(i64::try_from(take).map_err(|_| Error::CorruptList)?);
        if chunk.item_li.is_empty() {
          self.list_chunk_delete(ctx, meta.version, &payload);
          dir.remove(&payload);
        } else {
          dir.insert(&payload, chunk.item_li.len());
          self.list_chunk_write(ctx, meta.version, &payload, &chunk)?;
        }
        if out.len() >= count {
          break;
        }
      }
      if page_len < limit {
        break;
      }
    }
    let had_negative = shard_li.iter().any(|&val| val < 0);
    self.auto_counter_apply(ctx, meta, &delta, &mut shard_li)?;
    if !out.is_empty() && out.len() < total_before {
      self.list_dir_store(ctx, meta.version, &mut dir)?;
      let crossed_zero = delta
        .iter()
        .enumerate()
        .any(|(slot, &d)| d < 0 && shard_li.get(slot).copied().unwrap_or(0) <= 0);
      if had_negative || crossed_zero {
        self.store.push_meta(key, meta, ctx.mutation_li)?;
      } else {
        self
          .store
          .emit_wake_signal(key, ctx.txn.start_ts(), ctx.mutation_li);
      }
    }
    if out.len() >= total_before {
      self.store.push_drop(key, meta, ctx.mutation_li).await?;
      self.forget_append(key);
    }
    Ok(out)
  }

  /// Reads the element at one boundary of an AutoID list.
  pub(crate) async fn auto_peek_one(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    side: ListSide,
  ) -> Result<Option<Vec<u8>>> {
    let Some(row) = self.list_chunk_boundary(ctx, meta.version, side).await? else {
      return Ok(None);
    };
    Ok(if side.is_left() {
      row.chunk.item_li.into_iter().next()
    } else {
      row.chunk.item_li.into_iter().next_back()
    })
  }

  /// Rewrites one list into AutoID mode under a fresh version.
  pub(crate) async fn auto_promote_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    old: &ValkeyMeta,
    item_li: &[Vec<u8>],
  ) -> Result<()> {
    let version = self.alloc_version(ctx, Some(old)).await?;
    let mut meta = ValkeyMeta::new(ValkeyType::List, version);
    meta.expire_at_ms = old.expire_at_ms;
    meta.encoding = LIST_ENC_AUTOID;
    meta.len_mode = LIST_LEN_MODE_SHARDED;
    meta.exact_len = -1;
    set_chunk_width(&mut meta, self.chunk())?;
    let mut dir = ListDir::new();
    let push = AutoPush {
      key,
      meta: &meta,
      side: ListSide::Right,
      fresh_version: true,
      need_len: false,
    };
    self
      .auto_push_with_dir(ctx, &push, item_li, &mut dir)
      .await?;
    self.list_dir_store(ctx, meta.version, &mut dir)?;
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.push_version_gc(old, self.gc_ts(ctx), ctx.mutation_li)?;
    self.forget_append(key);
    Ok(())
  }
}

/// Shard slot of one chunk sequence.
pub(crate) fn auto_slot(seq: i64) -> Result<usize> {
  usize::try_from(seq.rem_euclid(SHARD_CNT as i64)).map_err(|_| Error::CorruptList)
}
