//! Physical list row access: inline metadata, unified chunks and length views.
//!
//! Chunked and AutoID lists share one ordered chunk layout. Every mutation
//! touches only the chunks it edits plus the list length directory, and a
//! large rewrite builds a fresh unseen version before one metadata publish.

use core::result::Result as CoreResult;

use anydb_base::cpu;
use anydb_kv::KvClient;
use anydb_valkey_store::{
  Error as StoreError, NoHook, RestoreCfg, TxnHook, ValkeyMeta, ValkeyType, key_hash8,
};
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{LIST_CHUNK_BYTE_MAX, LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE},
  chunk::{decode_inline_item_li, encode_inline_item_li},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list::{ListPop, ListSide, inline_fits, list_check},
  list_chunk_row::{ChunkRow, chunk_fits, split_chunk_item},
  list_dir::ListDir,
  list_ext::{chunk_width, set_chunk_width},
  list_payload::payload_base,
};

/// Largest number of keys whose append count stays resident.
pub(crate) const MAX_APPEND_TRACK_KEY: usize = 1 << 14;

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Loads one list metadata row and drops it when it already expired.
  pub(crate) async fn list_load_meta(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self
      .store
      .load_meta_view(&ctx.view(), &[key.to_vec()])
      .await?;
    self.drop_expired(ctx, &expired_li).await?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      list_check(meta)?;
    }
    Ok(meta)
  }

  /// Number of live elements under the stored encoding.
  pub(crate) async fn list_len_view(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<usize> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => Ok(decode_inline_item_li(&meta.ext_header)?.len()),
      LIST_ENC_CHUNKED => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptList),
      LIST_ENC_AUTOID => self.auto_len(ctx, meta).await,
      _ => Err(Error::CorruptList),
    }
  }

  /// Reads every live element of one list.
  pub(crate) async fn list_read_all(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<Vec<u8>>> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => decode_inline_item_li(&meta.ext_header),
      LIST_ENC_CHUNKED | LIST_ENC_AUTOID => self.list_chunk_read_all(ctx, meta.version).await,
      _ => Err(Error::CorruptList),
    }
  }

  /// Reads positions `[begin, end)` of one list.
  pub(crate) async fn list_read_range(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    len: usize,
    begin: usize,
    end: usize,
  ) -> Result<Vec<Vec<u8>>> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => {
        let item_li = decode_inline_item_li(&meta.ext_header)?;
        Ok(item_li.get(begin..end).ok_or(Error::BadIndex)?.to_vec())
      }
      LIST_ENC_CHUNKED | LIST_ENC_AUTOID => {
        self
          .list_chunk_read_range(ctx, meta.version, len, begin, end)
          .await
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Reads one position of one list.
  pub(crate) async fn list_get(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    index: usize,
    len: usize,
  ) -> Result<Option<Vec<u8>>> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => Ok(decode_inline_item_li(&meta.ext_header)?.get(index).cloned()),
      LIST_ENC_CHUNKED | LIST_ENC_AUTOID => {
        if index >= len {
          return Ok(None);
        }
        let (row, off) = self
          .list_chunk_locate(ctx, meta.version, index, len)
          .await?;
        Ok(row.chunk.item_li.get(off).cloned())
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Overwrites one position, splitting an overflowing chunk locally.
  pub(crate) async fn list_set(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    index: usize,
    value: &[u8],
  ) -> Result<()> {
    match meta.encoding_tag() {
      LIST_ENC_INLINE => {
        let mut item_li = decode_inline_item_li(&meta.ext_header)?;
        let slot = item_li.get_mut(index).ok_or(Error::BadIndex)?;
        *slot = value.to_vec();
        if !inline_fits(&item_li, self.inline_max(), self.chunk()) {
          return self
            .list_rewrite_txn(ctx, key, meta, &item_li)
            .await
            .map(|_| ());
        }
        let mut next = meta.clone();
        next.kind = ValkeyType::List;
        next.encoding = LIST_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::BadCount)?;
        next.ext_header = encode_inline_item_li(&item_li)?;
        self.store.push_meta(key, &next, ctx.mutation_li)?;
        Ok(())
      }
      LIST_ENC_CHUNKED | LIST_ENC_AUTOID => {
        let len = self.list_len_view(ctx, meta).await?;
        let (payload, off, cnt) = self.list_dir_locate(ctx, meta.version, len, index).await?;
        let chunk = self
          .list_chunk_read(ctx, meta.version, &payload)
          .await?
          .ok_or(Error::CorruptList)?;
        if chunk.item_li.len() != cnt {
          return Err(Error::CorruptList);
        }
        let base_seq = payload_base(&payload)?;
        let row = ChunkRow {
          payload,
          base_seq,
          chunk,
        };
        let mut item_li: Vec<Vec<u8>> = row.chunk.item_li.into_iter().collect();
        let slot = item_li.get_mut(off).ok_or(Error::BadIndex)?;
        *slot = value.to_vec();
        let width = usize::try_from(chunk_width(meta)?).map_err(|_| Error::CorruptList)?;
        let group_li = if chunk_fits(&item_li, width, LIST_CHUNK_BYTE_MAX) {
          vec![item_li]
        } else {
          split_chunk_item(item_li, width, LIST_CHUNK_BYTE_MAX)
        };
        let mut dir = ListDir::new();
        dir.seed(&row.payload, cnt);
        self
          .write_split_chunk(ctx, meta.version, &mut dir, &row.payload, group_li)
          .await?;
        self.list_dir_store(ctx, meta.version, &mut dir)?;
        // The rewrite changes chunk rows without the metadata row, so it must
        // advance `mod_seq` on the metadata row against concurrent `WATCH` / `DEL`.
        self.store.push_meta(key, meta, ctx.mutation_li)?;
        Ok(())
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Rewrites a list under the best fitting encoding.
  pub(crate) async fn list_rewrite_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    old: &ValkeyMeta,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    self.list_store_txn(ctx, key, Some(old), item_li).await
  }

  /// Creates or rewrites a list from an optional previous container.
  pub(crate) async fn list_store_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    old: Option<&ValkeyMeta>,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    let len = item_li.len();
    if len == 0 {
      if let Some(old) = old {
        self.store.push_drop(key, old, ctx.mutation_li).await?;
        self.forget_append(key);
      }
      return Ok(0);
    }
    if let Some(old_meta) = old
      && old_meta.encoding_tag() == LIST_ENC_AUTOID
    {
      return self
        .list_rewrite_autoid_txn(ctx, key, old_meta, item_li)
        .await;
    }
    let expire_at_ms = old.map_or(0, |meta| meta.expire_at_ms);
    let chunk = self.chunk();
    if inline_fits(item_li, self.inline_max(), chunk) {
      let ext_header = encode_inline_item_li(item_li)?;
      let same_version = old.is_some_and(|meta| meta.encoding_tag() == LIST_ENC_INLINE);
      if same_version {
        let mut next = old.ok_or(Error::CorruptList)?.clone();
        next.kind = ValkeyType::List;
        next.encoding = LIST_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
        next.ext_header = ext_header;
        self.store.push_meta(key, &next, ctx.mutation_li)?;
        return Ok(len);
      }
      let version = self.alloc_version(ctx, old).await?;
      let mut meta = ValkeyMeta::new(ValkeyType::List, version);
      meta.expire_at_ms = expire_at_ms;
      meta.encoding = LIST_ENC_INLINE;
      meta.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
      meta.ext_header = ext_header;
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
      if let Some(old) = old {
        self.push_version_gc(old, self.gc_ts(ctx), ctx.mutation_li)?;
      }
      return Ok(len);
    }
    let version = self.alloc_version(ctx, old).await?;
    let mut meta = ValkeyMeta::new(ValkeyType::List, version);
    meta.expire_at_ms = expire_at_ms;
    meta.encoding = LIST_ENC_CHUNKED;
    meta.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
    set_chunk_width(&mut meta, chunk)?;
    self.write_chunk_li(ctx, version, chunk, item_li)?;
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    if let Some(old) = old {
      self.push_version_gc(old, self.gc_ts(ctx), ctx.mutation_li)?;
    }
    Ok(len)
  }

  /// Rewrites an AutoID list without leaving the lock-free append mode.
  async fn list_rewrite_autoid_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    old: &ValkeyMeta,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    self.auto_promote_txn(ctx, key, old, item_li).await?;
    Ok(item_li.len())
  }

  /// Atomically restores a list payload in one transaction with a secondary-index hook.
  ///
  /// Returns `Ok(false)` when a live key exists and `replace` is false (`BUSYKEY`).
  pub async fn restore_list_with_hook<H, E>(
    &self,
    key: &[u8],
    item_li: &[Vec<u8>],
    cfg: RestoreCfg,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    if cfg.ttl_ms < 0 {
      return Err(Error::Store(StoreError::Overflow).into());
    }
    let txn = self.store.begin_txn().await.map_err(Error::from)?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let expire_at_ms = if cfg.ttl_ms == 0 {
      0
    } else {
      let raw_ttl = u64::try_from(cfg.ttl_ms).map_err(|_| Error::Store(StoreError::Overflow))?;
      if cfg.absttl {
        raw_ttl
      } else {
        now
          .checked_add(raw_ttl)
          .ok_or(Error::Store(StoreError::Overflow))?
      }
    };
    let replace = cfg.replace;
    let (mut meta_li, expired_li) = self
      .store
      .load_meta_view(&ctx.view(), &[key.to_vec()])
      .await
      .map_err(Error::from)?;
    let existing = meta_li.pop().flatten();
    if existing.is_some() && !replace {
      self.drop_expired(&mut ctx, &expired_li).await?;
      self
        .store
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    }
    let old = existing
      .as_ref()
      .or_else(|| expired_li.first().map(|(_, meta)| meta));
    if let Some(old_meta) = old {
      self.drop_container(&mut ctx, key, old_meta).await?;
    }
    if !item_li.is_empty() && (expire_at_ms == 0 || expire_at_ms > now) {
      let len = item_li.len();
      let chunk = self.chunk();
      let version = self.alloc_version(&ctx, old).await?;
      if inline_fits(item_li, self.inline_max(), chunk) {
        let ext_header = encode_inline_item_li(item_li)?;
        let mut meta = ValkeyMeta::new(ValkeyType::List, version);
        meta.expire_at_ms = expire_at_ms;
        meta.encoding = LIST_ENC_INLINE;
        meta.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
        meta.ext_header = ext_header;
        self
          .store
          .push_meta(key, &meta, ctx.mutation_li)
          .map_err(Error::from)?;
      } else {
        let mut meta = ValkeyMeta::new(ValkeyType::List, version);
        meta.expire_at_ms = expire_at_ms;
        meta.encoding = LIST_ENC_CHUNKED;
        meta.exact_len = i64::try_from(len).map_err(|_| Error::BadCount)?;
        set_chunk_width(&mut meta, chunk)?;
        self.write_chunk_li(&mut ctx, version, chunk, item_li)?;
        self
          .store
          .push_meta(key, &meta, ctx.mutation_li)
          .map_err(Error::from)?;
      }
    }
    self
      .store
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(true)
  }

  /// Appends or prepends elements and returns the new length.
  pub(crate) async fn list_push(
    &self,
    key: &[u8],
    side: ListSide,
    item_li: &[Vec<u8>],
    only_existing: bool,
  ) -> Result<u64> {
    self
      .list_push_with_hook(key, side, item_li, only_existing, &NoHook)
      .await
  }

  /// Appends or prepends elements onto a list with a secondary-index hook.
  pub(crate) async fn list_push_with_hook<H, E>(
    &self,
    key: &[u8],
    side: ListSide,
    item_li: &[Vec<u8>],
    only_existing: bool,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    if item_li.len() > self.cfg.max_item_cnt {
      return Err(Error::BadCount.into());
    }
    if item_li.is_empty() {
      return self.llen(key).await.map_err(E::from);
    }
    let txn = self.store.begin_txn().await.map_err(Error::from)?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let len = match meta {
      None if only_existing => {
        self
          .store
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(0);
      }
      None => {
        self.tick_append(key);
        let all_item_li = ordered_push(Vec::new(), side, item_li);
        self
          .list_store_txn(&mut ctx, key, None, &all_item_li)
          .await?;
        all_item_li.len()
      }
      Some(meta) => match meta.encoding_tag() {
        LIST_ENC_AUTOID => {
          self
            .auto_push_txn(&mut ctx, key, &meta, side, item_li)
            .await?
        }
        LIST_ENC_INLINE | LIST_ENC_CHUNKED => {
          if self.tick_append(key) >= self.cfg.autoid_promote_append_cnt {
            let old_item_li = self.list_read_all(&mut ctx, &meta).await?;
            let all_item_li = ordered_push(old_item_li, side, item_li);
            let len = all_item_li.len();
            self
              .auto_promote_txn(&mut ctx, key, &meta, &all_item_li)
              .await?;
            len
          } else {
            self
              .list_push_existing_txn(&mut ctx, key, &meta, side, item_li)
              .await?
          }
        }
        _ => return Err(Error::CorruptList.into()),
      },
    };
    self
      .store
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    self.dispatch_key(key, item_li.len())?;
    u64::try_from(len).map_err(|_| E::from(Error::BadCount))
  }

  /// Appends or prepends to an inline or chunked list.
  async fn list_push_existing_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    if meta.encoding_tag() == LIST_ENC_INLINE {
      let merged_item_li = ordered_push(decode_inline_item_li(&meta.ext_header)?, side, item_li);
      return self
        .list_store_txn(ctx, key, Some(meta), &merged_item_li)
        .await;
    }
    self
      .list_push_chunked_txn(ctx, key, meta, side, item_li)
      .await
  }

  async fn list_push_chunked_txn(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    item_li: &[Vec<u8>],
  ) -> Result<usize> {
    let old_len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptList)?;
    let new_len = old_len.checked_add(item_li.len()).ok_or(Error::BadCount)?;
    self
      .list_chunk_push_item_li(ctx, meta, side, item_li)
      .await?;
    let mut next = meta.clone();
    next.kind = ValkeyType::List;
    next.exact_len = i64::try_from(new_len).map_err(|_| Error::BadCount)?;
    self.store.push_meta(key, &next, ctx.mutation_li)?;
    Ok(new_len)
  }

  /// Removes up to `count` elements from one side.
  pub(crate) async fn list_pop(
    &self,
    key: &[u8],
    side: ListSide,
    count: u64,
  ) -> Result<Vec<Vec<u8>>> {
    self.list_pop_with_hook(key, side, count, &NoHook).await
  }

  /// Removes up to `count` elements from one side with a secondary-index hook.
  pub(crate) async fn list_pop_with_hook<H, E>(
    &self,
    key: &[u8],
    side: ListSide,
    count: u64,
    hook: &H,
  ) -> CoreResult<Vec<Vec<u8>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    if count == 0 {
      return Ok(Vec::new());
    }
    let txn = self.store.begin_txn().await.map_err(Error::from)?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self
        .store
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(Vec::new());
    };
    let take = match usize::try_from(count) {
      Ok(take) => take,
      Err(_) => usize::MAX,
    };
    let out = match meta.encoding_tag() {
      LIST_ENC_INLINE => {
        let mut rest_item_li = decode_inline_item_li(&meta.ext_header)?;
        let take = take.min(rest_item_li.len());
        let out = if side.is_left() {
          rest_item_li.drain(..take).collect()
        } else {
          let split = rest_item_li.len() - take;
          let mut popped = rest_item_li.split_off(split);
          popped.reverse();
          popped
        };
        if rest_item_li.is_empty() {
          self
            .store
            .push_drop(key, &meta, ctx.mutation_li)
            .await
            .map_err(Error::from)?;
          self.forget_append(key);
        } else {
          let mut next = meta.clone();
          next.exact_len = i64::try_from(rest_item_li.len()).map_err(|_| Error::BadCount)?;
          next.ext_header = encode_inline_item_li(&rest_item_li)?;
          self
            .store
            .push_meta(key, &next, ctx.mutation_li)
            .map_err(Error::from)?;
        }
        out
      }
      LIST_ENC_CHUNKED => {
        self
          .list_pop_chunked(&mut ctx, key, &meta, side, take)
          .await?
      }
      LIST_ENC_AUTOID => self.auto_pop_txn(&mut ctx, key, &meta, side, take).await?,
      _ => return Err(Error::CorruptList.into()),
    };
    self
      .store
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(out)
  }

  /// Pops from the first non-empty key in argument order.
  pub(crate) async fn list_pop_any(
    &self,
    key_li: &[Vec<u8>],
    side: ListSide,
    count: u64,
  ) -> Result<Option<ListPop>> {
    self
      .list_pop_any_with_hook(key_li, side, count, &NoHook)
      .await
  }

  /// Pops from the first non-empty key in argument order with a secondary-index hook.
  pub(crate) async fn list_pop_any_with_hook<H, E>(
    &self,
    key_li: &[Vec<u8>],
    side: ListSide,
    count: u64,
    hook: &H,
  ) -> CoreResult<Option<ListPop>, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    for key in key_li {
      cpu::checkpoint().map_err(Error::from)?;
      let item_li = self
        .list_pop_with_hook::<H, E>(key, side, count, hook)
        .await?;
      if !item_li.is_empty() {
        return Ok(Some(ListPop {
          key: key.clone(),
          item_li,
        }));
      }
    }
    Ok(None)
  }

  async fn list_pop_chunked(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
    count: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let old_len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptList)?;
    let out = self
      .list_chunk_pop_item_li(ctx, meta.version, side, count)
      .await?;
    if out.is_empty() {
      return Ok(out);
    }
    let new_len = old_len.checked_sub(out.len()).ok_or(Error::CorruptList)?;
    if new_len == 0 {
      self.store.push_drop(key, meta, ctx.mutation_li).await?;
      self.forget_append(key);
    } else {
      let mut next = meta.clone();
      next.exact_len = i64::try_from(new_len).map_err(|_| Error::BadCount)?;
      self.store.push_meta(key, &next, ctx.mutation_li)?;
    }
    Ok(out)
  }

  /// Increments the append counter of one key and returns the new value.
  pub(crate) fn tick_append(&self, key: &[u8]) -> u64 {
    let hash = key_hash8(key);
    let mut map = self.append_cnt.borrow_mut();
    if !map.contains_key(&hash)
      && map.len() >= MAX_APPEND_TRACK_KEY
      && let Some(victim) = map.keys().next().copied()
    {
      map.remove(&victim);
    }
    let cnt = map.entry(hash).or_insert(0);
    *cnt = cnt.saturating_add(1);
    *cnt
  }

  /// Drops the append counter of one key once its container is gone.
  pub(crate) fn forget_append(&self, key: &[u8]) {
    self.append_cnt.borrow_mut().remove(&key_hash8(key));
  }
}

fn ordered_push(mut base: Vec<Vec<u8>>, side: ListSide, item_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  match side {
    ListSide::Right => {
      base.extend_from_slice(item_li);
      base
    }
    ListSide::Left => {
      let mut out = Vec::with_capacity(base.len().saturating_add(item_li.len()));
      out.extend(item_li.iter().rev().cloned());
      out.append(&mut base);
      out
    }
  }
}
