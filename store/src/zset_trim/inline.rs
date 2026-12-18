//! Inline sorted-set trim helpers that rewrite the metadata payload directly.

use anydb_kv::{KvClient, MutationEntry};

use super::TrimCtx;
use crate::{
  Error, Result, ValkeyStore,
  store_ctx::MetaDst,
  zset::{ZItem, ZLexBound, ZScoreBound, zset_item_sort},
  zset_bound::{zset_lex_match, zset_rank_bound, zset_score_match},
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  pub(super) async fn zset_trim_inline_score(
    &self,
    ctx: &TrimCtx<'_, '_, B>,
    bound: (ZScoreBound, ZScoreBound),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let (min, max) = bound;
    let item_li = self.zset_item_li(ctx.view, ctx.meta).await?;
    let total = item_li.len();
    let kept: Vec<ZItem> = item_li
      .into_iter()
      .filter(|item| !zset_score_match(item.score, min, max))
      .collect();
    let removed = u64::try_from(total - kept.len()).map_err(|_| Error::TooLarge)?;
    if removed > 0 {
      self
        .zset_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          kept,
          mutation_li,
        )
        .await?;
    }
    Ok(removed)
  }

  pub(super) async fn zset_trim_inline_lex(
    &self,
    ctx: &TrimCtx<'_, '_, B>,
    bound: (&ZLexBound, &ZLexBound),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let (min, max) = bound;
    let item_li = self.zset_item_li(ctx.view, ctx.meta).await?;
    let total = item_li.len();
    let kept: Vec<ZItem> = item_li
      .into_iter()
      .filter(|item| !zset_lex_match(&item.member, min, max))
      .collect();
    let removed = u64::try_from(total - kept.len()).map_err(|_| Error::TooLarge)?;
    if removed > 0 {
      self
        .zset_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          kept,
          mutation_li,
        )
        .await?;
    }
    Ok(removed)
  }

  pub(super) async fn zset_trim_inline_rank(
    &self,
    ctx: &TrimCtx<'_, '_, B>,
    span: (i64, i64),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let (start, stop) = span;
    let mut item_li = self.zset_item_li(ctx.view, ctx.meta).await?;
    zset_item_sort(&mut item_li);
    let card = u64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
    let Some((first, last)) = zset_rank_bound(start, stop, card) else {
      return Ok(0);
    };
    let begin = usize::try_from(first).map_err(|_| Error::TooLarge)?;
    let end = usize::try_from(last).map_err(|_| Error::TooLarge)?;
    let removed = end.saturating_sub(begin).saturating_add(1);
    item_li.drain(begin..=end);
    let removed = u64::try_from(removed).map_err(|_| Error::TooLarge)?;
    self
      .zset_store(
        ctx.txn,
        ctx.key,
        MetaDst {
          old: Some(ctx.meta),
          expire_at_ms: ctx.meta.expire_at_ms,
        },
        item_li,
        mutation_li,
      )
      .await?;
    Ok(removed)
  }
}
