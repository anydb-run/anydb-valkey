//! Sorted-set random sampling and cursor scanning.
//!
//! `ZRANDMEMBER` draws uniform ranks in `[0, N)`, resolves them through the
//! shared rank selector and restores the caller's draw order, so equal-score
//! members and sparse score ranges are sampled by element count instead of by
//! score gaps. A set below the tree threshold uses the same rank selector over
//! direct index-page scans without materializing the directory. `ZSCAN` walks
//! the index from an opaque element cursor with an explicit work budget, so a
//! selective `MATCH` resumes instead of sweeping the whole container.

use anydb_base::glob_match;
use anydb_kv::KvClient;
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  rand::{mix64, partial_shuffle_with, rand_below_u64},
  store::View,
  zset::{
    ZItem, ZRandMember, ZScanCfg, ZScanCursor, ZScanPage, zset_index_decode, zset_is_inline,
    zset_item_sort, zset_sortable_decode, zset_sortable_encode,
  },
};

/// Elements requested from one `ZSCAN` page when `COUNT` is omitted.
pub const ZSCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `ZSCAN` page, regardless of the requested `COUNT`.
pub const ZSCAN_MAX_COUNT: usize = 4_096;
/// Rows one `ZSCAN` call may examine per requested element.
pub const ZSCAN_WORK_FACTOR: usize = 10;
/// Largest negative `ZRANDMEMBER` repetition count accepted in one call.
const ZRANDMEMBER_MAX: u64 = 1_000_000;

/// Random source used by sorted-set sampling, either seeded or injected.
enum SampleRng<'a, F> {
  /// Seeded xorshift state, replaced by the per-command seed on first use.
  Seed(u64),
  /// Caller-supplied draw returning a value reduced modulo the bound.
  Custom(&'a mut F),
}

impl<F: FnMut(u64) -> u64> SampleRng<'_, F> {
  /// Replaces the placeholder seed with the per-command seed.
  #[inline]
  fn seed_if_default(&mut self, seed: u64) {
    if let Self::Seed(state) = self {
      *state = seed;
    }
  }

  /// Returns a uniformly distributed value below `bound`.
  #[inline]
  fn below(&mut self, bound: u64) -> u64 {
    if bound <= 1 {
      return 0;
    }
    match self {
      Self::Seed(state) => rand_below_u64(state, bound),
      Self::Custom(draw) => draw(bound) % bound,
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZRANDMEMBER`: returns one element, a distinct sample or a repeated sample.
  pub async fn zrandmember(&self, key: &[u8], count: Option<i64>) -> Result<ZRandMember> {
    self
      .zrandmember_inner::<fn(u64) -> u64>(key, count, SampleRng::Seed(0))
      .await
  }

  /// `ZRANDMEMBER` driven by a caller-supplied draw function `draw(bound) -> 0..bound`.
  pub async fn zrandmember_with<F>(
    &self,
    key: &[u8],
    count: Option<i64>,
    mut draw: F,
  ) -> Result<ZRandMember>
  where
    F: FnMut(u64) -> u64,
  {
    self
      .zrandmember_inner(key, count, SampleRng::Custom(&mut draw))
      .await
  }

  async fn zrandmember_inner<F>(
    &self,
    key: &[u8],
    count: Option<i64>,
    mut rng: SampleRng<'_, F>,
  ) -> Result<ZRandMember>
  where
    F: FnMut(u64) -> u64,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(zrandmember_empty(count));
    };
    if count.is_some_and(|cnt| cnt < 0 && cnt.unsigned_abs() > ZRANDMEMBER_MAX) {
      self.finish_txn(txn, mutation_li).await?;
      return Err(Error::TooLarge);
    }
    rng.seed_if_default(mix64(view.start_ts() ^ meta.version) | 1);
    let out = if zset_is_inline(&meta) {
      let item_li = self.zset_item_li(&view, &meta).await?;
      self.zset_sample_inline(item_li, count, &mut rng)?
    } else {
      self
        .zset_sample_external(&view, &meta, count, &mut rng)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Samples one inline container by its sorted element ranks.
  fn zset_sample_inline<F: FnMut(u64) -> u64>(
    &self,
    mut item_li: Vec<ZItem>,
    count: Option<i64>,
    rng: &mut SampleRng<'_, F>,
  ) -> Result<ZRandMember> {
    let len = item_li.len();
    let card = u64::try_from(len).map_err(|_| Error::TooLarge)?;
    let out = match count {
      None => {
        if len == 0 {
          ZRandMember::Item(None)
        } else {
          let idx = usize::try_from(rng.below(card)).map_err(|_| Error::TooLarge)?;
          ZRandMember::Item(item_li.get(idx).cloned())
        }
      }
      Some(cnt) if cnt >= 0 => {
        let take = usize::try_from(cnt).map_err(|_| Error::TooLarge)?.min(len);
        partial_shuffle_with(&mut item_li, take, |rem| rng.below(rem));
        item_li.truncate(take);
        ZRandMember::ItemList(item_li)
      }
      Some(cnt) => {
        let repeat = usize::try_from(cnt.unsigned_abs()).map_err(|_| Error::TooLarge)?;
        let mut out = Vec::with_capacity(repeat);
        if len > 0 {
          for _ in 0..repeat {
            let idx = usize::try_from(rng.below(card)).map_err(|_| Error::TooLarge)?;
            if let Some(item) = item_li.get(idx) {
              out.push(item.clone());
            }
          }
        }
        ZRandMember::ItemList(out)
      }
    };
    Ok(out)
  }

  /// Samples one external container by uniform element ranks in one snapshot.
  async fn zset_sample_external<F: FnMut(u64) -> u64>(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    count: Option<i64>,
    rng: &mut SampleRng<'_, F>,
  ) -> Result<ZRandMember> {
    let card = self.zset_card_view(view, meta).await?;
    let card_len = match usize::try_from(card) {
      Ok(card_len) => card_len,
      Err(_) => usize::MAX,
    };
    let out = match count {
      None => {
        if card == 0 {
          ZRandMember::Item(None)
        } else {
          let rank = rng.below(card);
          let mut item_li = self.zset_sample_rank_li(view, meta, &[rank]).await?;
          ZRandMember::Item(item_li.pop())
        }
      }
      Some(cnt) if cnt >= 0 => {
        let take = usize::try_from(cnt)
          .map_err(|_| Error::TooLarge)?
          .min(card_len);
        if take == 0 {
          return Ok(ZRandMember::ItemList(Vec::new()));
        }
        if take >= card_len {
          let mut item_li = self.zset_item_li(view, meta).await?;
          let len = item_li.len();
          partial_shuffle_with(&mut item_li, len, |rem| rng.below(rem));
          ZRandMember::ItemList(item_li)
        } else {
          let take_u64 = u64::try_from(take).map_err(|_| Error::TooLarge)?;
          let rank_li = zset_draw_distinct_rank(rng, card, take_u64)?;
          ZRandMember::ItemList(self.zset_sample_rank_li(view, meta, &rank_li).await?)
        }
      }
      Some(cnt) => {
        let repeat = usize::try_from(cnt.unsigned_abs()).map_err(|_| Error::TooLarge)?;
        if repeat == 0 || card == 0 {
          ZRandMember::ItemList(Vec::new())
        } else {
          let mut rank_li = Vec::with_capacity(repeat);
          for _ in 0..repeat {
            rank_li.push(rng.below(card));
          }
          ZRandMember::ItemList(self.zset_sample_rank_li(view, meta, &rank_li).await?)
        }
      }
    };
    Ok(out)
  }

  /// Fetches the elements at drawn ranks and restores the draw order.
  async fn zset_sample_rank_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    draw_rank_li: &[u64],
  ) -> Result<Vec<ZItem>> {
    if draw_rank_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut pair_li: Vec<(u64, usize)> = draw_rank_li
      .iter()
      .copied()
      .enumerate()
      .map(|(draw, rank)| (rank, draw))
      .collect();
    pair_li.sort_unstable();
    let mut unique_rank_li: Vec<u64> = Vec::new();
    let mut map_li: Vec<(usize, usize)> = Vec::with_capacity(pair_li.len());
    for (rank, draw) in pair_li {
      let unique_idx = if unique_rank_li.last().copied() == Some(rank) {
        unique_rank_li
          .len()
          .checked_sub(1)
          .ok_or(Error::CorruptZSet)?
      } else {
        unique_rank_li.push(rank);
        unique_rank_li
          .len()
          .checked_sub(1)
          .ok_or(Error::CorruptZSet)?
      };
      map_li.push((unique_idx, draw));
    }
    let unique_item_li = self
      .zset_select_rank_li(view, meta, &unique_rank_li)
      .await?;
    if unique_item_li.len() != unique_rank_li.len() {
      return Err(Error::CorruptZSet);
    }
    let mut out: Vec<Option<ZItem>> = vec![None; draw_rank_li.len()];
    for (unique_idx, draw_idx) in map_li {
      let item = unique_item_li.get(unique_idx).ok_or(Error::CorruptZSet)?;
      let slot = out.get_mut(draw_idx).ok_or(Error::CorruptZSet)?;
      *slot = Some(item.clone());
    }
    out
      .into_iter()
      .map(|slot| slot.ok_or(Error::CorruptZSet))
      .collect()
  }

  /// Resolves sorted unique ranks through the tree or direct index pages.
  async fn zset_select_rank_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    rank_li: &[u64],
  ) -> Result<Vec<ZItem>> {
    let opt_li = if meta.bct_enabled() {
      self.zset_bct_select_li(view, meta, rank_li).await?
    } else {
      let (start, end) = self.zset_index_range(meta.version);
      let pick_li: Vec<(usize, u64)> = rank_li.iter().copied().enumerate().collect();
      let mut out_li = vec![None; rank_li.len()];
      self
        .zset_index_pick_li(view, meta.version, (&start, &end), &pick_li, &mut out_li)
        .await?;
      out_li
    };
    if opt_li.len() != rank_li.len() {
      return Err(Error::CorruptZSet);
    }
    opt_li
      .into_iter()
      .map(|item| item.ok_or(Error::CorruptZSet))
      .collect()
  }

  /// `ZSCAN`: walks the score-order index from an opaque element cursor.
  pub async fn zscan(&self, key: &[u8], cursor: &ZScanCursor, cfg: &ZScanCfg) -> Result<ZScanPage> {
    let count = if cfg.count == 0 {
      ZSCAN_DEFAULT_COUNT
    } else {
      cfg.count.min(ZSCAN_MAX_COUNT)
    };
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(ZScanPage::default());
    };
    let page = if zset_is_inline(&meta) {
      zset_scan_inline(&self.zset_item_li(&view, &meta).await?, cursor, cfg, count)
    } else {
      self
        .zset_scan_external(&view, &meta, cursor, cfg, count)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(page)
  }

  async fn zset_scan_external(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cursor: &ZScanCursor,
    cfg: &ZScanCfg,
    count: usize,
  ) -> Result<ZScanPage> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor_key = match &cursor.after {
      Some(item) => {
        let mut key =
          self.zset_index_key_of(meta.version, zset_sortable_encode(item.score), &item.member);
        key.push(0);
        key
      }
      None => start.clone(),
    };
    let budget = count.saturating_mul(ZSCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut item_li = Vec::with_capacity(count);
    let mut last = None;
    let mut exhausted = false;
    while item_li.len() < count && scanned < budget {
      // Fetch a useful batch even for a small result count, so a selective
      // pattern costs one round trip per bounded page instead of one row.
      let need = (budget - scanned).min((count - item_li.len()).max(64));
      let need = u64::try_from(need).map_err(|_| Error::TooLarge)?;
      let need = u32::try_from(need.min(u64::from(u32::MAX))).map_err(|_| Error::TooLarge)?;
      let pair_li = self.view_scan(view, &cursor_key, &end, need).await?;
      if pair_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = pair_li.len();
      let mut full = false;
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        let item = ZItem::new(zset_sortable_decode(sortable), member);
        last = Some(item.clone());
        if zset_pattern_match(cfg, &item.member) {
          item_li.push(item);
        }
        cursor_key = row_key;
        cursor_key.push(0);
        if item_li.len() >= count {
          full = true;
          break;
        }
      }
      scanned = scanned.saturating_add(page_len);
      if full {
        break;
      }
      if page_len < usize::try_from(need).map_err(|_| Error::TooLarge)? {
        exhausted = true;
        break;
      }
    }
    Ok(ZScanPage {
      cursor: if exhausted {
        ZScanCursor::start()
      } else {
        ZScanCursor { after: last }
      },
      item_li,
    })
  }
}

/// Empty `ZRANDMEMBER` reply shape for a missing key or an empty container.
fn zrandmember_empty(count: Option<i64>) -> ZRandMember {
  match count {
    Some(_) => ZRandMember::ItemList(Vec::new()),
    None => ZRandMember::Item(None),
  }
}

/// Draws `take` distinct uniform ranks from `[0, card)` by sparse Fisher-Yates.
fn zset_draw_distinct_rank<F: FnMut(u64) -> u64>(
  rng: &mut SampleRng<'_, F>,
  card: u64,
  take: u64,
) -> Result<Vec<u64>> {
  let capacity = usize::try_from(take).map_err(|_| Error::TooLarge)?;
  let mut swapped: HashMap<u64, u64> = HashMap::with_capacity(capacity);
  let mut rank_li = Vec::with_capacity(capacity);
  for step in 0..take {
    let rem = card.checked_sub(step).ok_or(Error::CorruptZSet)?;
    let pick = step.saturating_add(rng.below(rem));
    let chosen = match swapped.get(&pick) {
      Some(chosen) => *chosen,
      None => pick,
    };
    if pick != step {
      let step_val = match swapped.get(&step) {
        Some(step_val) => *step_val,
        None => step,
      };
      swapped.insert(pick, step_val);
    }
    rank_li.push(chosen);
  }
  Ok(rank_li)
}

fn zset_scan_inline(
  item_li: &[ZItem],
  cursor: &ZScanCursor,
  cfg: &ZScanCfg,
  count: usize,
) -> ZScanPage {
  let mut item_li = item_li.to_vec();
  zset_item_sort(&mut item_li);
  let mut out = Vec::with_capacity(count);
  let mut last = None;
  let mut exhausted = true;
  for item in item_li {
    if !zset_after(&item, cursor.after.as_ref()) {
      continue;
    }
    last = Some(item.clone());
    if zset_pattern_match(cfg, &item.member) {
      out.push(item);
      if out.len() >= count {
        exhausted = false;
        break;
      }
    }
  }
  ZScanPage {
    cursor: if exhausted {
      ZScanCursor::start()
    } else {
      ZScanCursor { after: last }
    },
    item_li: out,
  }
}

fn zset_after(item: &ZItem, after: Option<&ZItem>) -> bool {
  let Some(after) = after else {
    return true;
  };
  let left = (zset_sortable_encode(item.score), item.member.as_slice());
  let right = (zset_sortable_encode(after.score), after.member.as_slice());
  left > right
}

fn zset_pattern_match(cfg: &ZScanCfg, member: &[u8]) -> bool {
  match cfg.pattern.as_deref() {
    Some(pattern) => glob_match(pattern, member),
    None => true,
  }
}
