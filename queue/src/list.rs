//! Chunked signed-sequence lists over inline metadata and versioned chunks.
//!
//! Chunked and AutoID lists preserve logical order through ordered rows whose
//! payload starts with the comparable base sequence and may carry a fractional
//! extension after a local split. Small lists stay inline in the metadata row;
//! a larger list promotes once to versioned chunk rows. Every mutation reads
//! and writes through one optimistic transaction, so a concurrent writer of the
//! same key conflicts instead of losing an update.

use core::{result::Result as CoreResult, slice::from_ref};
use std::collections::VecDeque;

use anydb_kv::KvClient;
use anydb_valkey_store::{Error as StoreError, NoHook, TxnHook, ValkeyMeta, ValkeyType};
use hio::r#trait::RemoteWake;

use crate::{
  cfg::{LIST_ENC_AUTOID, LIST_ENC_CHUNKED, LIST_ENC_INLINE},
  chunk::{decode_inline_item_li, encode_inline_item_li},
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list_dir::ListDir,
  list_trim::TrimPlan,
};

/// Source and destination sides of one list move.
#[derive(Debug, Clone, Copy)]
struct MoveSide {
  /// Side popped from the source.
  from: ListSide,
  /// Side pushed onto the destination.
  to: ListSide,
}

/// Side of a list one command reads or appends from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ListSide {
  /// Head of the list, the `L` side.
  Left,
  /// Tail of the list, the `R` side.
  Right,
}

impl ListSide {
  /// Whether this side is the head.
  #[inline]
  #[must_use]
  pub const fn is_left(self) -> bool {
    matches!(self, Self::Left)
  }
}

/// One list population result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPop {
  /// Key that produced the elements.
  pub key: Vec<u8>,
  /// Popped elements in pop order.
  pub item_li: Vec<Vec<u8>>,
}

/// Whether one list metadata row uses a supported encoding.
pub(crate) fn list_check(meta: &ValkeyMeta) -> Result<()> {
  if meta.kind != ValkeyType::List {
    return Err(Error::WrongType);
  }
  match meta.encoding_tag() {
    LIST_ENC_INLINE | LIST_ENC_CHUNKED | LIST_ENC_AUTOID => Ok(()),
    _ => Err(Error::CorruptList),
  }
}

/// Serialized byte count of one inline list payload.
pub(crate) fn inline_len(item_li: &[Vec<u8>]) -> usize {
  item_li.iter().fold(4_usize, |acc, item| {
    acc.saturating_add(4).saturating_add(item.len())
  })
}

/// Whether one list still fits inline.
pub(crate) fn inline_fits(item_li: &[Vec<u8>], inline_max: usize, chunk: i64) -> bool {
  // `chunk` comes from `cfg.chunk_item_max`, validated to `1..=64`.
  item_li.len() <= chunk as usize && inline_len(item_li) <= inline_max
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `LPUSH`: prepends elements and returns the new length.
  pub async fn lpush(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<u64> {
    self.list_push(key, ListSide::Left, item_li, false).await
  }

  /// `LPUSH` with a secondary-index hook running in the same transaction.
  pub async fn lpush_with_hook<H, E>(
    &self,
    key: &[u8],
    item_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    self
      .list_push_with_hook(key, ListSide::Left, item_li, false, hook)
      .await
  }

  /// `LPUSHX`: prepends elements only when the key exists.
  pub async fn lpushx(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<u64> {
    self.list_push(key, ListSide::Left, item_li, true).await
  }

  /// `LPUSHX` with a secondary-index hook running in the same transaction.
  pub async fn lpushx_with_hook<H, E>(
    &self,
    key: &[u8],
    item_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    self
      .list_push_with_hook(key, ListSide::Left, item_li, true, hook)
      .await
  }

  /// `RPUSH`: appends elements and returns the new length.
  pub async fn rpush(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<u64> {
    self.list_push(key, ListSide::Right, item_li, false).await
  }

  /// `RPUSH` with a secondary-index hook running in the same transaction.
  pub async fn rpush_with_hook<H, E>(
    &self,
    key: &[u8],
    item_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    self
      .list_push_with_hook(key, ListSide::Right, item_li, false, hook)
      .await
  }

  /// `RPUSHX`: appends elements only when the key exists.
  pub async fn rpushx(&self, key: &[u8], item_li: &[Vec<u8>]) -> Result<u64> {
    self.list_push(key, ListSide::Right, item_li, true).await
  }

  /// `RPUSHX` with a secondary-index hook running in the same transaction.
  pub async fn rpushx_with_hook<H, E>(
    &self,
    key: &[u8],
    item_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    self
      .list_push_with_hook(key, ListSide::Right, item_li, true, hook)
      .await
  }

  /// `LPOP`: removes up to `count` elements from the head.
  pub async fn lpop(&self, key: &[u8], count: u64) -> Result<Vec<Vec<u8>>> {
    self.list_pop(key, ListSide::Left, count).await
  }

  /// `LPOP` with a secondary-index hook running in the same transaction.
  pub async fn lpop_with_hook<H, E>(
    &self,
    key: &[u8],
    count: u64,
    hook: &H,
  ) -> CoreResult<Vec<Vec<u8>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    self
      .list_pop_with_hook(key, ListSide::Left, count, hook)
      .await
  }

  /// `RPOP`: removes up to `count` elements from the tail.
  pub async fn rpop(&self, key: &[u8], count: u64) -> Result<Vec<Vec<u8>>> {
    self.list_pop(key, ListSide::Right, count).await
  }

  /// `RPOP` with a secondary-index hook running in the same transaction.
  pub async fn rpop_with_hook<H, E>(
    &self,
    key: &[u8],
    count: u64,
    hook: &H,
  ) -> CoreResult<Vec<Vec<u8>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    self
      .list_pop_with_hook(key, ListSide::Right, count, hook)
      .await
  }

  /// `LLEN`: number of live elements.
  pub async fn llen(&self, key: &[u8]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let len = match &meta {
      Some(meta) => self.list_len_view(&mut ctx, meta).await?,
      None => 0,
    };
    self.store.finish_txn(txn, mutation_li).await?;
    u64::try_from(len).map_err(|_| Error::BadCount)
  }

  /// `LINDEX`: element at a positive or negative index.
  pub async fn lindex(&self, key: &[u8], index: i64) -> Result<Option<Vec<u8>>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let out = match &meta {
      None => None,
      Some(meta) => {
        let len = self.list_len_view(&mut ctx, meta).await?;
        match normalize_index(index, len) {
          Some(idx) => self.list_get(&mut ctx, meta, idx, len).await?,
          None => None,
        }
      }
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LRANGE`: inclusive range with negative index support.
  pub async fn lrange(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.list_load_meta(&mut ctx, key).await?;
    let out = match &meta {
      None => Vec::new(),
      Some(meta) => {
        let len = self.list_len_view(&mut ctx, meta).await?;
        match normalize_range(start, stop, len) {
          Some((begin, end)) => {
            self
              .list_read_range(&mut ctx, meta, len, begin, end)
              .await?
          }
          None => Vec::new(),
        }
      }
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `LSET`: overwrites one element.
  pub async fn lset(&self, key: &[u8], index: i64, value: &[u8]) -> Result<bool> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    let len = self.list_len_view(&mut ctx, &meta).await?;
    let Some(idx) = normalize_index(index, len) else {
      return Err(Error::BadIndex);
    };
    self.list_set(&mut ctx, key, &meta, idx, value).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `LTRIM`: keeps the inclusive range and discards everything else.
  pub async fn ltrim(&self, key: &[u8], start: i64, stop: i64) -> Result<()> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.list_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    let len = self.list_len_view(&mut ctx, &meta).await?;
    let Some((begin, end)) = normalize_range(start, stop, len) else {
      self.store.push_drop(key, &meta, ctx.mutation_li).await?;
      self.forget_append(key);
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(());
    };
    if begin == 0 && end == len {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(());
    }
    match meta.encoding_tag() {
      LIST_ENC_INLINE => {
        let item_li = decode_inline_item_li(&meta.ext_header)?;
        let kept = item_li.get(begin..end).ok_or(Error::BadIndex)?.to_vec();
        self.list_rewrite_txn(&mut ctx, key, &meta, &kept).await?;
      }
      LIST_ENC_CHUNKED | LIST_ENC_AUTOID => {
        match self
          .list_trim_plan(&mut ctx, meta.version, len, begin, end)
          .await?
        {
          TrimPlan::Rewrite => {
            self
              .list_trim_validate_dir(&mut ctx, meta.version, len)
              .await?;
            self.store.finish_txn(txn, mutation_li).await?;
            return self.list_trim_rewrite(key, &meta, start, stop).await;
          }
          TrimPlan::InPlace(action_li) => {
            self
              .list_trim_inplace(&mut ctx, key, &meta, action_li, begin..end)
              .await?;
          }
        }
      }
      _ => return Err(Error::CorruptList),
    }
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// `LINSERT`: inserts before or after the first pivot occurrence.
  pub async fn linsert(&self, key: &[u8], before: bool, pivot: &[u8], value: &[u8]) -> Result<i64> {
    self.list_insert(key, before, pivot, value).await
  }

  /// `LREM`: removes matching elements and returns the removed count.
  pub async fn lrem(&self, key: &[u8], count: i64, element: &[u8]) -> Result<u64> {
    self.list_rem(key, count, element).await
  }

  /// `LMOVE`: atomically moves one element between two lists.
  ///
  /// A chunked source or destination only reads and rewrites its boundary
  /// chunk and keeps its version, so moving one element of a huge list never
  /// materializes the interior chunks.
  pub async fn lmove(
    &self,
    src: &[u8],
    dst: &[u8],
    from_left: bool,
    to_left: bool,
  ) -> Result<Option<Vec<u8>>> {
    self
      .lmove_with_hook(src, dst, from_left, to_left, &NoHook)
      .await
  }

  /// `LMOVE` with a secondary-index hook running in the same transaction.
  pub async fn lmove_with_hook<H, E>(
    &self,
    src: &[u8],
    dst: &[u8],
    from_left: bool,
    to_left: bool,
    hook: &H,
  ) -> CoreResult<Option<Vec<u8>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    let side_from = if from_left {
      ListSide::Left
    } else {
      ListSide::Right
    };
    let side_to = if to_left {
      ListSide::Left
    } else {
      ListSide::Right
    };
    let txn = self.store.begin_txn().await.map_err(Error::from)?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let key_li = if src == dst {
      vec![src.to_vec()]
    } else {
      vec![src.to_vec(), dst.to_vec()]
    };
    let (meta_li, expired_li) = self
      .store
      .load_meta_view(&ctx.view(), &key_li)
      .await
      .map_err(Error::from)?;
    self.drop_expired(&mut ctx, &expired_li).await?;
    let src_meta = meta_li.first().cloned().flatten();
    let dst_meta = if src == dst {
      src_meta.clone()
    } else {
      meta_li.get(1).cloned().flatten()
    };
    let mut hook_key_li: Vec<&[u8]> = expired_li.iter().map(|(k, _)| k.as_slice()).collect();
    if !hook_key_li.contains(&src) {
      hook_key_li.push(src);
    }
    if !hook_key_li.contains(&dst) {
      hook_key_li.push(dst);
    }
    let Some(src_meta) = src_meta else {
      self
        .store
        .finish_txn_with_hook(txn, mutation_li, &hook_key_li, hook)
        .await?;
      return Ok(None);
    };
    list_check(&src_meta)?;
    if let Some(dst_meta) = &dst_meta {
      list_check(dst_meta)?;
    }
    let src_len = self.list_len_view(&mut ctx, &src_meta).await?;
    if src_len == 0 {
      self
        .store
        .finish_txn_with_hook(txn, mutation_li, &hook_key_li, hook)
        .await?;
      return Ok(None);
    }
    let item = if src == dst {
      let move_side = MoveSide {
        from: side_from,
        to: side_to,
      };
      self
        .lmove_self(&mut ctx, src, &src_meta, src_len, move_side)
        .await?
    } else {
      let item = self.lmove_pop(&mut ctx, src, &src_meta, side_from).await?;
      self
        .lmove_push(&mut ctx, dst, dst_meta.as_ref(), side_to, &item)
        .await?;
      item
    };
    self
      .store
      .finish_txn_with_hook(txn, mutation_li, &hook_key_li, hook)
      .await?;
    self.dispatch_key(dst, 1)?;
    Ok(Some(item))
  }

  /// Rotates one element inside a single list.
  async fn lmove_self(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    len: usize,
    move_side: MoveSide,
  ) -> Result<Vec<u8>> {
    let MoveSide {
      from: side_from,
      to: side_to,
    } = move_side;
    // A same-side move is a no-op and a single element rotates to itself, so
    // both forms are carried by this peek short-circuit; `auto_spin_txn` only
    // takes lists holding two or more elements.
    if side_from == side_to || len == 1 {
      return self.list_peek_one(ctx, meta, side_from).await;
    }
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let head_payload = self
          .list_dir_boundary_payload(ctx, meta.version, ListSide::Left)
          .await?
          .ok_or(Error::CorruptList)?;
        let tail_payload = self
          .list_dir_boundary_payload(ctx, meta.version, ListSide::Right)
          .await?
          .ok_or(Error::CorruptList)?;
        let mut dir = ListDir::new();
        if head_payload == tail_payload {
          let mut chunk = self
            .list_chunk_read(ctx, meta.version, &head_payload)
            .await?
            .ok_or(Error::CorruptList)?;
          let item = match side_from {
            ListSide::Left => {
              let item = chunk.item_li.pop_front().ok_or(Error::CorruptList)?;
              chunk.item_li.push_back(item.clone());
              item
            }
            ListSide::Right => {
              let item = chunk.item_li.pop_back().ok_or(Error::CorruptList)?;
              chunk.item_li.push_front(item.clone());
              item
            }
          };
          // The rotation rewrites a chunk row without touching the metadata
          // row, so it has to share-lock it against a concurrent `DEL`.
          self.store.push_meta(key, meta, ctx.mutation_li)?;
          self.list_chunk_write(ctx, meta.version, &head_payload, &chunk)?;
          return Ok(item);
        }
        let item = self
          .list_chunk_pop_item_dir(ctx, meta.version, &mut dir, side_from, 1)
          .await?
          .into_iter()
          .next()
          .ok_or(Error::CorruptList)?;
        self
          .list_chunk_push_item_dir(ctx, meta, &mut dir, side_to, from_ref(&item))
          .await?;
        self.list_dir_store(ctx, meta.version, &mut dir)?;
        self.store.push_meta(key, meta, ctx.mutation_li)?;
        Ok(item)
      }
      LIST_ENC_INLINE => {
        let mut item_li = VecDeque::from(decode_inline_item_li(&meta.ext_header)?);
        let item = match side_from {
          ListSide::Left => {
            let item = item_li.pop_front().ok_or(Error::CorruptList)?;
            item_li.push_back(item.clone());
            item
          }
          ListSide::Right => {
            let item = item_li.pop_back().ok_or(Error::CorruptList)?;
            item_li.push_front(item.clone());
            item
          }
        };
        // `VecDeque` keeps both ends O(1); the rewrite only needs a slice.
        self
          .list_rewrite_txn(ctx, key, meta, item_li.make_contiguous())
          .await?;
        Ok(item)
      }
      LIST_ENC_AUTOID => {
        // Rotate in place: the pop and the push merge their counter deltas into
        // one write and never drop the container, so a same-key `LMOVE` keeps
        // the data and the reported length exact even for a single element.
        self.auto_spin_txn(ctx, key, meta, side_from, side_to).await
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Removes one element from the source list.
  async fn lmove_pop(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    side: ListSide,
  ) -> Result<Vec<u8>> {
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let item = self
          .list_chunk_pop_item_li(ctx, meta.version, side, 1)
          .await?
          .into_iter()
          .next()
          .ok_or(Error::CorruptList)?;
        let old_len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptList)?;
        let new_len = old_len.checked_sub(1).ok_or(Error::CorruptList)?;
        if new_len == 0 {
          self.store.push_drop(key, meta, ctx.mutation_li).await?;
          self.forget_append(key);
        } else {
          let mut next = meta.clone();
          next.exact_len = i64::try_from(new_len).map_err(|_| Error::BadCount)?;
          self.store.push_meta(key, &next, ctx.mutation_li)?;
        }
        Ok(item)
      }
      LIST_ENC_INLINE => {
        let mut item_li = VecDeque::from(decode_inline_item_li(&meta.ext_header)?);
        let item = if side.is_left() {
          item_li.pop_front().ok_or(Error::CorruptList)?
        } else {
          item_li.pop_back().ok_or(Error::CorruptList)?
        };
        if item_li.is_empty() {
          self.store.push_drop(key, meta, ctx.mutation_li).await?;
          self.forget_append(key);
        } else {
          let mut next = meta.clone();
          next.kind = ValkeyType::List;
          next.encoding = LIST_ENC_INLINE;
          next.len_mode = 0;
          next.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::BadCount)?;
          next.ext_header = encode_inline_item_li(item_li.make_contiguous())?;
          self.store.push_meta(key, &next, ctx.mutation_li)?;
        }
        Ok(item)
      }
      LIST_ENC_AUTOID => {
        let mut out = self.auto_pop_txn(ctx, key, meta, side, 1).await?;
        out.pop().ok_or(Error::CorruptList)
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Appends one element to the destination list.
  async fn lmove_push(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: Option<&ValkeyMeta>,
    side: ListSide,
    item: &[u8],
  ) -> Result<()> {
    let Some(meta) = meta else {
      return self
        .list_store_txn(ctx, key, None, &[item.to_vec()])
        .await
        .map(|_| ());
    };
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => {
        let old_len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptList)?;
        let new_len = old_len.checked_add(1).ok_or(Error::BadCount)?;
        self
          .list_chunk_push_item_li(ctx, meta, side, &[item.to_vec()])
          .await?;
        let mut next = meta.clone();
        next.exact_len = i64::try_from(new_len).map_err(|_| Error::BadCount)?;
        self.store.push_meta(key, &next, ctx.mutation_li)?;
        Ok(())
      }
      LIST_ENC_INLINE => {
        let mut item_li = VecDeque::from(decode_inline_item_li(&meta.ext_header)?);
        if side.is_left() {
          item_li.push_front(item.to_vec());
        } else {
          item_li.push_back(item.to_vec());
        }
        let item_slice = item_li.make_contiguous();
        if inline_fits(item_slice, self.inline_max(), self.chunk()) {
          let mut next = meta.clone();
          next.kind = ValkeyType::List;
          next.encoding = LIST_ENC_INLINE;
          next.len_mode = 0;
          next.exact_len = i64::try_from(item_slice.len()).map_err(|_| Error::BadCount)?;
          next.ext_header = encode_inline_item_li(item_slice)?;
          self.store.push_meta(key, &next, ctx.mutation_li)?;
          Ok(())
        } else {
          self
            .list_store_txn(ctx, key, Some(meta), item_slice)
            .await
            .map(|_| ())
        }
      }
      LIST_ENC_AUTOID => {
        self
          .auto_push_no_len_txn(ctx, key, meta, side, &[item.to_vec()])
          .await
      }
      _ => Err(Error::CorruptList),
    }
  }

  /// Reads the element at one boundary of a list.
  async fn list_peek_one(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    side: ListSide,
  ) -> Result<Vec<u8>> {
    match meta.encoding_tag() {
      LIST_ENC_CHUNKED => self.list_chunk_peek_one(ctx, meta.version, side).await,
      LIST_ENC_INLINE => {
        let item_li = decode_inline_item_li(&meta.ext_header)?;
        if side.is_left() {
          item_li.into_iter().next()
        } else {
          item_li.into_iter().next_back()
        }
        .ok_or(Error::CorruptList)
      }
      LIST_ENC_AUTOID => self
        .auto_peek_one(ctx, meta, side)
        .await?
        .ok_or(Error::CorruptList),
      _ => Err(Error::CorruptList),
    }
  }

  /// `LMPOP`: pops from the first non-empty key in argument order.
  pub async fn lmpop(
    &self,
    key_li: &[Vec<u8>],
    from_left: bool,
    count: u64,
  ) -> Result<Option<ListPop>> {
    self
      .lmpop_with_hook(key_li, from_left, count, &NoHook)
      .await
  }

  /// `LMPOP` with a secondary-index hook running in the same transaction.
  pub async fn lmpop_with_hook<H, E>(
    &self,
    key_li: &[Vec<u8>],
    from_left: bool,
    count: u64,
    hook: &H,
  ) -> CoreResult<Option<ListPop>, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    if count == 0 {
      return Err(Error::BadOption.into());
    }
    let side = if from_left {
      ListSide::Left
    } else {
      ListSide::Right
    };
    self.list_pop_any_with_hook(key_li, side, count, hook).await
  }
}

/// Normalizes one index against the current length.
pub(crate) fn normalize_index(index: i64, len: usize) -> Option<usize> {
  let len_i = i64::try_from(len).ok()?;
  let idx = if index < 0 {
    len_i.checked_add(index)?
  } else {
    index
  };
  if idx < 0 || idx >= len_i {
    return None;
  }
  usize::try_from(idx).ok()
}

/// Normalizes an inclusive range to a half-open position pair.
pub(crate) fn normalize_range(start: i64, stop: i64, len: usize) -> Option<(usize, usize)> {
  let len_i = i64::try_from(len).ok()?;
  if len_i == 0 {
    return None;
  }
  let mut begin = if start < 0 { len_i + start } else { start };
  let mut end = if stop < 0 { len_i + stop } else { stop };
  begin = begin.max(0);
  end = end.min(len_i - 1);
  if begin > end || begin >= len_i {
    return None;
  }
  Some((usize::try_from(begin).ok()?, usize::try_from(end + 1).ok()?))
}
