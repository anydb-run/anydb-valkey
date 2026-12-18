//! Sorted-set range and rank queries.
//!
//! `BYSCORE` walks the score-order index, `BYLEX` walks the primary rows in
//! member order, and rank-based access reaches the first element through the
//! adaptive tree before streaming the requested span. Rank queries materialize
//! the tree lazily once a set exceeds [`ZSET_BCT_MIN_CARD`].

use core::result::Result as CoreResult;

use anydb_kv::KvClient;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  store_ctx::MetaDst,
  zset::{
    ZItem, ZLexBound, ZRangeBy, ZRangeCfg, ZRankOutcome, ZSET_BCT_MIN_CARD, ZSET_SWEEP_PAGE,
    ZScoreBound, zset_data_start, zset_index_decode, zset_is_inline, zset_item_sort,
    zset_lex_range, zset_score_decode, zset_score_range, zset_sortable_decode,
    zset_sortable_encode,
  },
  zset_bound::{
    zset_apply_limit, zset_bound_check, zset_lex_match, zset_rank_bound, zset_score_match,
  },
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZRANGE` family: returns elements selected by rank, score or member bytes.
  pub async fn zrange(&self, key: &[u8], by: &ZRangeBy, cfg: ZRangeCfg) -> Result<Vec<ZItem>> {
    zset_bound_check(by)?;
    let mut ensured = false;
    loop {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let mut mutation_li = Vec::new();
      let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
        self.finish_txn(txn, mutation_li).await?;
        return Ok(Vec::new());
      };
      if !ensured
        && matches!(by, ZRangeBy::Index { .. })
        && !zset_is_inline(&meta)
        && !meta.bct_enabled()
        && !crate::multi_txn_active::<B>()
        && self.zset_card_view(&view, &meta).await? > ZSET_BCT_MIN_CARD
      {
        self.finish_txn(txn, mutation_li).await?;
        self.zset_bct_ensure(key).await?;
        ensured = true;
        continue;
      }
      let item_li = self.zset_range_compute(&view, &meta, by, cfg).await?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(item_li);
    }
  }

  /// `ZRANGESTORE`: replaces `dst` with the selected range of `src`.
  pub async fn zrange_store(
    &self,
    dst: &[u8],
    src: &[u8],
    by: &ZRangeBy,
    cfg: ZRangeCfg,
  ) -> Result<u64> {
    self
      .zrange_store_with_hook(dst, src, by, cfg, &NoHook)
      .await
  }

  /// `ZRANGESTORE` with a secondary-index hook running in the same transaction.
  pub async fn zrange_store_with_hook<H, E>(
    &self,
    dst: &[u8],
    src: &[u8],
    by: &ZRangeBy,
    cfg: ZRangeCfg,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    zset_bound_check(by)?;
    let mut ensured = false;
    let (txn, mut mutation_li, item_li) = loop {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let mut mutation_li = Vec::new();
      let item_li = match self.zset_load_view(&view, src, &mut mutation_li).await? {
        Some(meta) => {
          if !ensured
            && matches!(by, ZRangeBy::Index { .. })
            && !zset_is_inline(&meta)
            && !meta.bct_enabled()
            && !crate::multi_txn_active::<B>()
            && self.zset_card_view(&view, &meta).await? > ZSET_BCT_MIN_CARD
          {
            self.finish_txn(txn, mutation_li).await?;
            self.zset_bct_ensure(src).await?;
            ensured = true;
            continue;
          }
          self.zset_range_compute(&view, &meta, by, cfg).await?
        }
        None => Vec::new(),
      };
      break (txn, mutation_li, item_li);
    };
    let view = View::Txn(&txn);
    let cnt = u64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
    let dst_meta = self
      .zset_load_dst_view(&view, dst, &mut mutation_li)
      .await?;
    self
      .zset_store(
        &txn,
        dst,
        MetaDst {
          old: dst_meta.as_ref(),
          expire_at_ms: 0,
        },
        item_li,
        &mut mutation_li,
      )
      .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
      .await?;
    Ok(cnt)
  }

  async fn zset_range_compute(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    by: &ZRangeBy,
    cfg: ZRangeCfg,
  ) -> Result<Vec<ZItem>> {
    let mut item_li = match by {
      ZRangeBy::Index { start, stop } => {
        self
          .zset_range_index(view, meta, (*start, *stop, cfg.rev))
          .await?
          .0
      }
      ZRangeBy::Score { min, max } => {
        let take = cfg
          .limit
          .map_or(usize::MAX, |(offset, count)| offset.saturating_add(count));
        self
          .zset_range_score(view, meta, (*min, *max), (cfg.rev, take))
          .await?
      }
      ZRangeBy::Lex { min, max } => self.zset_range_lex(view, meta, min, max).await?,
    };
    if cfg.rev {
      item_li.reverse();
    }
    zset_apply_limit(&mut item_li, cfg.limit);
    Ok(item_li)
  }

  /// `ZCOUNT`: elements whose score lies inside the given bounds.
  pub async fn zcount(&self, key: &[u8], min: ZScoreBound, max: ZScoreBound) -> Result<u64> {
    let by = ZRangeBy::Score { min, max };
    zset_bound_check(&by)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let cnt = if zset_is_inline(&meta) {
      let item_li = self.zset_item_li(&view, &meta).await?;
      u64::try_from(
        item_li
          .iter()
          .filter(|item| zset_score_match(item.score, min, max))
          .count(),
      )
      .map_err(|_| Error::TooLarge)?
    } else {
      let range = zset_score_range(self.org_id, self.phys_db.get(), meta.version, min, max);
      match range {
        Some((start, end)) if start < end => self.zset_count_range(&view, &start, &end).await?,
        _ => 0,
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  /// `ZLEXCOUNT`: elements whose member bytes lie inside the given bounds.
  pub async fn zlexcount(&self, key: &[u8], min: &ZLexBound, max: &ZLexBound) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let cnt = if zset_is_inline(&meta) {
      let item_li = self.zset_item_li(&view, &meta).await?;
      u64::try_from(
        item_li
          .iter()
          .filter(|item| zset_lex_match(&item.member, min, max))
          .count(),
      )
      .map_err(|_| Error::TooLarge)?
    } else {
      let range = zset_lex_range(self.org_id, self.phys_db.get(), meta.version, min, max);
      match range {
        Some((start, end)) if start < end => self.zset_count_range(&view, &start, &end).await?,
        _ => 0,
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  /// `ZRANK`: ascending rank of one member.
  pub async fn zrank(&self, key: &[u8], member: &[u8]) -> Result<Option<ZRankOutcome>> {
    self.zset_rank_of(key, member, false).await
  }

  /// `ZREVRANK`: descending rank of one member.
  pub async fn zrevrank(&self, key: &[u8], member: &[u8]) -> Result<Option<ZRankOutcome>> {
    self.zset_rank_of(key, member, true).await
  }

  async fn zset_rank_of(
    &self,
    key: &[u8],
    member: &[u8],
    rev: bool,
  ) -> Result<Option<ZRankOutcome>> {
    let mut ensured = false;
    loop {
      let txn = self.begin_txn().await?;
      let view = View::Txn(&txn);
      let mut mutation_li = Vec::new();
      let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
        self.finish_txn(txn, mutation_li).await?;
        return Ok(None);
      };
      let Some(score) = self.zset_member_score(&view, &meta, member).await? else {
        self.finish_txn(txn, mutation_li).await?;
        return Ok(None);
      };
      let card = self.zset_card_view(&view, &meta).await?;
      if !ensured
        && !zset_is_inline(&meta)
        && !meta.bct_enabled()
        && card > ZSET_BCT_MIN_CARD
        && !crate::multi_txn_active::<B>()
      {
        self.finish_txn(txn, mutation_li).await?;
        self.zset_bct_ensure(key).await?;
        ensured = true;
        continue;
      }
      let asc = if zset_is_inline(&meta) {
        let live = self.zset_item_li(&view, &meta).await?;
        zset_inline_rank(&live, member).ok_or(Error::CorruptZSet)?
      } else if meta.bct_enabled() {
        self
          .zset_bct_rank(&view, &meta, zset_sortable_encode(score), member)
          .await?
      } else {
        let start = self.zset_index_range(meta.version).0;
        let end = self.zset_index_key_of(meta.version, zset_sortable_encode(score), member);
        if start < end {
          self.zset_count_range(&view, &start, &end).await?
        } else {
          0
        }
      };
      self.finish_txn(txn, mutation_li).await?;
      let rank = if rev {
        card.saturating_sub(1).saturating_sub(asc)
      } else {
        asc
      };
      return Ok(Some(ZRankOutcome { rank, score }));
    }
  }

  async fn zset_member_score(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    member: &[u8],
  ) -> Result<Option<f64>> {
    if zset_is_inline(meta) {
      let live = self.zset_item_li(view, meta).await?;
      return Ok(
        live
          .into_iter()
          .find(|item| item.member == member)
          .map(|item| item.score),
      );
    }
    Ok(
      self
        .zset_score_li(view, meta.version, &[member.to_vec()])
        .await?
        .into_iter()
        .next()
        .flatten(),
    )
  }

  /// Rank-based range, returned in ascending order.
  pub(crate) async fn zset_range_index(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    span: (i64, i64, bool),
  ) -> Result<(Vec<ZItem>, ValkeyMeta)> {
    let (start, stop, rev) = span;
    let card = self.zset_card_view(view, meta).await?;
    let Some((first, last)) = zset_rank_bound(start, stop, card) else {
      return Ok((Vec::new(), meta.clone()));
    };
    let (first, last) = if rev {
      (
        card.saturating_sub(1).saturating_sub(last),
        card.saturating_sub(1).saturating_sub(first),
      )
    } else {
      (first, last)
    };
    if !meta.bct_enabled() {
      let item_li = self.zset_item_li(view, meta).await?;
      let begin = usize::try_from(first).map_err(|_| Error::TooLarge)?;
      let end = usize::try_from(last).map_err(|_| Error::TooLarge)?;
      let item_li = item_li
        .into_iter()
        .skip(begin)
        .take(end.saturating_sub(begin).saturating_add(1))
        .collect();
      return Ok((item_li, meta.clone()));
    }
    let Some(first_item) = self.zset_bct_seek(view, meta, first).await? else {
      return Ok((Vec::new(), meta.clone()));
    };
    let cnt = last.saturating_sub(first).saturating_add(1);
    let item_li = self
      .zset_index_item_from(view, meta, &first_item, cnt)
      .await?;
    Ok((item_li, meta.clone()))
  }

  /// Score-based range in ascending score order.
  async fn zset_range_score(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    bound: (ZScoreBound, ZScoreBound),
    window: (bool, usize),
  ) -> Result<Vec<ZItem>> {
    let (min, max) = bound;
    let (rev, take) = window;
    if zset_is_inline(meta) {
      let mut item_li = self.zset_item_li(view, meta).await?;
      item_li.retain(|item| zset_score_match(item.score, min, max));
      zset_item_sort(&mut item_li);
      return Ok(item_li);
    }
    let Some((start, end)) =
      zset_score_range(self.org_id, self.phys_db.get(), meta.version, min, max)
    else {
      return Ok(Vec::new());
    };
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = self.zset_index_range(meta.version).0;
    let mut out = Vec::new();
    if rev {
      // A reverse `BYSCORE` with `LIMIT` starts at the exclusive upper bound,
      // so the work is bounded by the requested window instead of the whole
      // score interval.
      let mut cursor = end;
      while out.len() < take {
        let pair_li = self
          .view_scan_reverse(view, &start, &cursor, ZSET_SWEEP_PAGE)
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let page_len = pair_li.len();
        let next_cursor = pair_li.last().map(|(row_key, _)| row_key.clone());
        for (row_key, _) in pair_li {
          let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
          out.push(ZItem::new(zset_sortable_decode(sortable), member));
          if out.len() >= take {
            break;
          }
        }
        if page_len < ZSET_SWEEP_PAGE as usize {
          break;
        }
        cursor = next_cursor.ok_or(Error::CorruptZSet)?;
      }
      out.reverse();
      return Ok(out);
    }
    let mut cursor = start.clone();
    while out.len() < take {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        if out.len() >= take {
          break;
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

  /// Member-byte range in ascending member order.
  async fn zset_range_lex(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    min: &ZLexBound,
    max: &ZLexBound,
  ) -> Result<Vec<ZItem>> {
    if zset_is_inline(meta) {
      let mut item_li = self.zset_item_li(view, meta).await?;
      item_li.retain(|item| zset_lex_match(&item.member, min, max));
      item_li.sort_by(|left, right| left.member.cmp(&right.member));
      return Ok(item_li);
    }
    let Some((start, end)) =
      zset_lex_range(self.org_id, self.phys_db.get(), meta.version, min, max)
    else {
      return Ok(Vec::new());
    };
    if start >= end {
      return Ok(Vec::new());
    }
    let prefix = zset_data_start(self.org_id, self.phys_db.get(), meta.version);
    let mut cursor = start.clone();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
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
        out.push(ZItem::new(score, member));
        cursor = row_key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Streams `count` index elements starting at `first`.
  async fn zset_index_item_from(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    first: &ZItem,
    count: u64,
  ) -> Result<Vec<ZItem>> {
    if count == 0 {
      return Ok(Vec::new());
    }
    let start = self.zset_index_key_of(
      meta.version,
      zset_sortable_encode(first.score),
      &first.member,
    );
    let end = self.zset_index_range(meta.version).1;
    let prefix = self.zset_index_range(meta.version).0;
    let mut cursor = start;
    let mut out = Vec::new();
    while u64::try_from(out.len()).unwrap_or(u64::MAX) < count {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        if u64::try_from(out.len()).unwrap_or(u64::MAX) >= count {
          break;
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

  /// Reads every sorted-set member in ascending score order strictly through `view`.
  pub async fn zset_snapshot_at(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<ZItem>> {
    if meta.kind != ValkeyType::ZSet {
      return Err(Error::WrongType);
    }
    self
      .zset_range_compute(
        view,
        meta,
        &ZRangeBy::Index { start: 0, stop: -1 },
        ZRangeCfg::default(),
      )
      .await
  }
}

/// Position of one member in an ascending inline element slice.
fn zset_inline_rank(item_li: &[ZItem], member: &[u8]) -> Option<u64> {
  u64::try_from(item_li.iter().position(|item| item.member == member)?).ok()
}
