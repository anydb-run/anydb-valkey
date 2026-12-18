//! `ZPOPMIN`, `ZPOPMAX` and `ZMPOP` over inline and external sorted sets.

use anydb_kv::{KvClient, MutationEntry};

use super::TrimCtx;
use crate::{
  Error, Result, ValkeyStore,
  store::View,
  store_ctx::MetaDst,
  zset::{ZItem, zset_is_inline, zset_item_sort, zset_sortable_encode},
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZPOPMIN`: removes and returns the lowest-scored elements.
  pub async fn zpopmin(&self, key: &[u8], count: Option<i64>) -> Result<Vec<ZItem>> {
    self.zset_pop(key, count, false).await
  }

  /// `ZPOPMAX`: removes and returns the highest-scored elements.
  pub async fn zpopmax(&self, key: &[u8], count: Option<i64>) -> Result<Vec<ZItem>> {
    self.zset_pop(key, count, true).await
  }

  async fn zset_pop(&self, key: &[u8], count: Option<i64>, max: bool) -> Result<Vec<ZItem>> {
    let raw_cnt = count.unwrap_or(1);
    if raw_cnt < 0 {
      return Err(Error::BadCount);
    }
    let cnt = usize::try_from(raw_cnt).unwrap_or(usize::MAX);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    if cnt == 0 {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    }
    let (popped_li, hint_li) = self
      .zset_pop_limited(
        &TrimCtx {
          txn: &txn,
          view: &view,
          key,
          meta: &meta,
        },
        (cnt, max),
        &mut mutation_li,
      )
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    if !hint_li.is_empty() {
      self.zset_bct_maintain(key, meta.version, &hint_li).await;
    }
    Ok(popped_li)
  }

  /// `ZMPOP`: pops from the first non-empty key of a list.
  pub async fn zmpop(
    &self,
    key_li: &[Vec<u8>],
    min: bool,
    count: Option<i64>,
  ) -> Result<Option<(Vec<u8>, Vec<ZItem>)>> {
    let raw_cnt = count.unwrap_or(1);
    if raw_cnt < 0 {
      return Err(Error::BadCount);
    }
    let cnt = usize::try_from(raw_cnt).unwrap_or(usize::MAX);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta_li = self
      .zset_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let mut popped = None;
    let mut hint_li = Vec::new();
    let mut maintain_version = None;
    for (key, slot) in key_li.iter().zip(meta_li) {
      let Some(meta) = slot else {
        continue;
      };
      if self.zset_card_view(&view, &meta).await? == 0 {
        continue;
      }
      let (item_li, repair_li) = self
        .zset_pop_limited(
          &TrimCtx {
            txn: &txn,
            view: &view,
            key,
            meta: &meta,
          },
          (cnt, !min),
          &mut mutation_li,
        )
        .await?;
      if !item_li.is_empty() {
        maintain_version = Some(meta.version);
        hint_li = repair_li;
        popped = Some((key.clone(), item_li));
        break;
      }
    }
    self.finish_txn(txn, mutation_li).await?;
    if !hint_li.is_empty()
      && let Some((key, _)) = &popped
      && let Some(version) = maintain_version
    {
      self.zset_bct_maintain(key, version, &hint_li).await;
    }
    Ok(popped)
  }

  /// Pops up to `cnt` elements from one already loaded sorted set.
  async fn zset_pop_limited(
    &self,
    ctx: &TrimCtx<'_, '_, B>,
    span: (usize, bool),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<(Vec<ZItem>, Vec<Vec<u8>>)> {
    let (cnt, max) = span;
    let TrimCtx {
      txn,
      view,
      key,
      meta,
    } = *ctx;
    if zset_is_inline(meta) {
      let mut item_li = self.zset_item_li(view, meta).await?;
      zset_item_sort(&mut item_li);
      let (mut popped, kept) = zset_split_tail(item_li, cnt, max);
      if max {
        popped.reverse();
      }
      if !popped.is_empty() {
        self
          .zset_store(
            txn,
            key,
            MetaDst {
              old: Some(meta),
              expire_at_ms: meta.expire_at_ms,
            },
            kept,
            mutation_li,
          )
          .await?;
      }
      return Ok((popped, Vec::new()));
    }
    let popped = if max {
      self.zset_top_item_li(view, meta, cnt).await?
    } else {
      self.zset_head_item_li(view, meta, cnt).await?
    };
    if popped.is_empty() {
      return Ok((popped, Vec::new()));
    }
    let scored_li: Vec<(u64, Vec<u8>)> = popped
      .iter()
      .map(|item| (zset_sortable_encode(item.score), item.member.clone()))
      .collect();
    let (_, hint_li) = self
      .zset_remove_scored(view, key, meta, &scored_li, mutation_li)
      .await?;
    Ok((popped, hint_li))
  }
}

/// Splits an ascending element list into the popped tail and the kept head.
fn zset_split_tail(mut item_li: Vec<ZItem>, cnt: usize, max: bool) -> (Vec<ZItem>, Vec<ZItem>) {
  let take = cnt.min(item_li.len());
  if max {
    let kept = item_li.split_off(item_li.len() - take);
    (kept, item_li)
  } else {
    let popped: Vec<ZItem> = item_li.drain(..take).collect();
    (popped, item_li)
  }
}
