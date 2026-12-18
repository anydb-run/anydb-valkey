//! Sorted-set removal, trimming and pop commands.
//!
//! Range trimming resolves the affected index or primary-row range first, then
//! removes every matched element through the same dual-index path as `ZREM`.
//! The scanned sortable score is passed straight to the removal helper, so a
//! trim never re-reads the primary rows it just indexed. `ZPOPMIN` walks the
//! index forward and `ZPOPMAX` walks it backward, which keeps both pop ends
//! bounded by the requested count instead of the container size.

mod inline;
mod pop;
mod scan;
#[cfg(test)]
mod test;

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  zset::{
    ZLexBound, ZSET_BCT_MIN_CARD, ZScoreBound, zset_is_inline, zset_lex_range, zset_score_range,
    zset_sortable_encode,
  },
  zset_bound::{zset_rank_bound, zset_score_bound_check},
  zset_store::{ZsetTrimJob, ZsetTrimSpan},
};

/// Deleted element count above which a dominant external trim rebuilds a fresh version.
const ZSET_TRIM_REWRITE_MIN: u64 = 1_024;

/// Largest deleted-row batch the single-transaction in-place path may materialize.
///
/// In-place deletion stages one data delete and one index delete per removed
/// member, so its write set grows linearly with `removed` even when the removed
/// slice is a tiny fraction of a huge container. Beyond this batch the trim
/// switches to the streamed fresh-version rewrite whose page write set stays
/// constant.
const ZSET_TRIM_ROW_DELETE_MAX: u64 = 4_096;

/// Whether a local trim removes enough of the container to justify a full rewrite.
///
/// A large collection trimmed by a small absolute slice keeps using bounded
/// row deletions only until the deleted batch reaches
/// [`ZSET_TRIM_ROW_DELETE_MAX`], which keeps every single-transaction write set
/// bounded instead of growing with an unbounded removed count.
fn zset_trim_rewrite_needed(card: u64, removed: u64) -> bool {
  removed >= ZSET_TRIM_REWRITE_MIN
    && (removed.saturating_mul(2) >= card || removed >= ZSET_TRIM_ROW_DELETE_MAX)
}

/// Whether one score range covers every possible element.
fn zset_score_covers_all(min: ZScoreBound, max: ZScoreBound) -> bool {
  let lower = matches!(min, ZScoreBound::NegInf)
    || matches!(min, ZScoreBound::Incl(score) if score == f64::NEG_INFINITY);
  let upper = matches!(max, ZScoreBound::PosInf)
    || matches!(max, ZScoreBound::Incl(score) if score == f64::INFINITY);
  lower && upper
}

/// Whether one lexicographic range covers every possible member.
fn zset_lex_covers_all(min: &ZLexBound, max: &ZLexBound) -> bool {
  let lower =
    matches!(min, ZLexBound::NegInf) || matches!(min, ZLexBound::Incl(member) if member.is_empty());
  matches!(max, ZLexBound::PosInf) && lower
}

/// Borrowed state shared by one inline sorted-set trim.
struct TrimCtx<'a, 'b, B: KvClient + 'static> {
  txn: &'a TiKvTxn<B>,
  view: &'a View<'b, B>,
  key: &'a [u8],
  meta: &'a ValkeyMeta,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Drops a sorted set whose whole logical content is removed.
  ///
  /// The metadata row and every sharded counter slot belong to the same
  /// optimistic transaction, so a concurrent writer of the loaded generation
  /// conflicts at prewrite instead of stranding rows under a retired version.
  async fn zset_trim_drop_full(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if meta.kind != ValkeyType::ZSet {
      return Err(Error::CorruptMeta);
    }
    self.push_drop(key, meta, mutation_li).await
  }

  /// `ZREMRANGEBYSCORE`: removes every element inside the score bounds.
  pub async fn zremrangebyscore(
    &self,
    key: &[u8],
    min: ZScoreBound,
    max: ZScoreBound,
  ) -> Result<u64> {
    self
      .zremrangebyscore_with_hook(key, min, max, &NoHook)
      .await
  }

  /// `ZREMRANGEBYSCORE` with a secondary-index hook running in the same transaction.
  pub async fn zremrangebyscore_with_hook<H, E>(
    &self,
    key: &[u8],
    min: ZScoreBound,
    max: ZScoreBound,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    zset_score_bound_check(min, max)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(0);
    };
    let card = self.zset_card_view(&view, &meta).await?;
    if zset_score_covers_all(min, max) {
      self
        .zset_trim_drop_full(key, &meta, &mut mutation_li)
        .await?;
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(card);
    }
    let (removed, hint_li) = if zset_is_inline(&meta) {
      let ctx = TrimCtx {
        txn: &txn,
        view: &view,
        key,
        meta: &meta,
      };
      (
        self
          .zset_trim_inline_score(&ctx, (min, max), &mut mutation_li)
          .await?,
        Vec::new(),
      )
    } else {
      let Some((start, end)) =
        zset_score_range(self.org_id, self.phys_db.get(), meta.version, min, max)
      else {
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(0);
      };
      let removed = self.zset_count_range(&view, &start, &end).await?;
      if removed == 0 {
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(0);
      }
      if removed == card {
        self
          .zset_trim_drop_full(key, &meta, &mut mutation_li)
          .await?;
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(card);
      }
      if zset_trim_rewrite_needed(card, removed) {
        self
          .zset_trim_rewrite(
            txn,
            ZsetTrimJob {
              key,
              old_meta: &meta,
              card,
              removed,
              span: ZsetTrimSpan::Score { start, end },
            },
          )
          .await?;
        return Ok(removed);
      }
      let scored_li = self
        .zset_scan_index_scored(&view, meta.version, &start, &end)
        .await?;
      self
        .zset_remove_scored(&view, key, &meta, &scored_li, &mut mutation_li)
        .await?
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    if !hint_li.is_empty() {
      self.zset_bct_maintain(key, meta.version, &hint_li).await;
    }
    Ok(removed)
  }

  /// `ZREMRANGEBYLEX`: removes every element inside the member bounds.
  pub async fn zremrangebylex(&self, key: &[u8], min: &ZLexBound, max: &ZLexBound) -> Result<u64> {
    self.zremrangebylex_with_hook(key, min, max, &NoHook).await
  }

  /// `ZREMRANGEBYLEX` with a secondary-index hook running in the same transaction.
  pub async fn zremrangebylex_with_hook<H, E>(
    &self,
    key: &[u8],
    min: &ZLexBound,
    max: &ZLexBound,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(0);
    };
    let card = self.zset_card_view(&view, &meta).await?;
    if zset_lex_covers_all(min, max) {
      self
        .zset_trim_drop_full(key, &meta, &mut mutation_li)
        .await?;
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(card);
    }
    let (removed, hint_li) = if zset_is_inline(&meta) {
      let ctx = TrimCtx {
        txn: &txn,
        view: &view,
        key,
        meta: &meta,
      };
      (
        self
          .zset_trim_inline_lex(&ctx, (min, max), &mut mutation_li)
          .await?,
        Vec::new(),
      )
    } else {
      let Some((start, end)) =
        zset_lex_range(self.org_id, self.phys_db.get(), meta.version, min, max)
      else {
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(0);
      };
      let removed = self.zset_count_range(&view, &start, &end).await?;
      if removed == 0 {
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(0);
      }
      if removed == card {
        self
          .zset_trim_drop_full(key, &meta, &mut mutation_li)
          .await?;
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(card);
      }
      if zset_trim_rewrite_needed(card, removed) {
        self
          .zset_trim_rewrite(
            txn,
            ZsetTrimJob {
              key,
              old_meta: &meta,
              card,
              removed,
              span: ZsetTrimSpan::Lex { start, end },
            },
          )
          .await?;
        return Ok(removed);
      }
      let scored_li = self
        .zset_scan_data_scored(&view, meta.version, &start, &end)
        .await?;
      self
        .zset_remove_scored(&view, key, &meta, &scored_li, &mut mutation_li)
        .await?
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    if !hint_li.is_empty() {
      self.zset_bct_maintain(key, meta.version, &hint_li).await;
    }
    Ok(removed)
  }

  /// `ZREMRANGEBYRANK`: removes every element inside the rank interval.
  pub async fn zremrangebyrank(&self, key: &[u8], start: i64, stop: i64) -> Result<u64> {
    self
      .zremrangebyrank_with_hook(key, start, stop, &NoHook)
      .await
  }

  /// `ZREMRANGEBYRANK` with a secondary-index hook running in the same transaction.
  pub async fn zremrangebyrank_with_hook<H, E>(
    &self,
    key: &[u8],
    start: i64,
    stop: i64,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let mut ensured = false;
    loop {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let mut mutation_li = Vec::new();
      let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(0);
      };
      let card = self.zset_card_view(&view, &meta).await?;
      let Some((first, last)) = zset_rank_bound(start, stop, card) else {
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(0);
      };
      let removed = last.saturating_sub(first).saturating_add(1);
      if first == 0 && last == card.saturating_sub(1) {
        self
          .zset_trim_drop_full(key, &meta, &mut mutation_li)
          .await?;
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(card);
      }
      if zset_is_inline(&meta) {
        let ctx = TrimCtx {
          txn: &txn,
          view: &view,
          key,
          meta: &meta,
        };
        let removed = self
          .zset_trim_inline_rank(&ctx, (start, stop), &mut mutation_li)
          .await?;
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        return Ok(removed);
      }
      if zset_trim_rewrite_needed(card, removed) {
        self
          .zset_trim_rewrite(
            txn,
            ZsetTrimJob {
              key,
              old_meta: &meta,
              card,
              removed,
              span: ZsetTrimSpan::Rank { first, last },
            },
          )
          .await?;
        return Ok(removed);
      }
      if !ensured && !meta.bct_enabled() && card > ZSET_BCT_MIN_CARD {
        self
          .finish_txn_with_hook(txn, mutation_li, &[key], hook)
          .await?;
        self.zset_bct_ensure(key).await?;
        ensured = true;
        continue;
      }
      let (item_li, meta_eff) = self
        .zset_range_index(&view, &meta, (start, stop, false))
        .await?;
      let (removed_out, hint_li) = if item_li.is_empty() {
        (0, Vec::new())
      } else {
        let scored_li: Vec<(u64, Vec<u8>)> = item_li
          .into_iter()
          .map(|item| (zset_sortable_encode(item.score), item.member))
          .collect();
        self
          .zset_remove_scored(&view, key, &meta_eff, &scored_li, &mut mutation_li)
          .await?
      };
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      if !hint_li.is_empty() {
        self
          .zset_bct_maintain(key, meta_eff.version, &hint_li)
          .await;
      }
      return Ok(removed_out);
    }
  }
}
