//! Bounded `SSCAN` cursor and dense-slot `SRANDMEMBER` / `SPOP` sampling.
//!
//! `SSCAN` walks the ordered `D` rows of one version from an opaque member
//! cursor, so a page costs one ordered `Scan` and never materialises the whole
//! set. `SRANDMEMBER` and `SPOP` read the 64 exact per-slot cardinalities in
//! one snapshot batch, assign uniform global sequence numbers across non-empty
//! slots (without replacement for positive counts and with replacement for
//! negative counts), and fetch unique `(slot, pos)` reverse rows in bounded
//! row-and-byte batches before restoring the drawn output order.

use core::{mem::take, result::Result as CoreResult};

use anydb_base::glob_match;
use anydb_kv::KvClient;
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore,
  key::COUNTER_SHARD_CNT,
  rand::{mix64, partial_shuffle_with, rand_below_u64},
  set::{set_inline_decode, set_is_inline},
  store::View,
  store_ctx::TxnCtx,
};

/// Number of hash slots per external set.
const SHARD_CNT: usize = COUNTER_SHARD_CNT as usize;
/// Members requested from one `SSCAN` page when `COUNT` is omitted.
pub const SSCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `SSCAN` page, regardless of the requested `COUNT`.
pub const SSCAN_MAX_COUNT: usize = 4_096;
/// Rows one `SSCAN` call may examine per requested result.
const SSCAN_WORK_FACTOR: usize = 10;
/// Rows read by one continued `SSCAN` page.
const SSCAN_SCAN_PAGE: usize = 1_024;
/// Largest negative repeat count accepted by one `SRANDMEMBER`.
const SRANDMEMBER_MAX: u64 = 1_000_000;
/// Maximum reverse-index rows fetched in one sampling batch.
const SAMPLE_BATCH_ROWS: usize = 1_024;
/// Initial probe cap before the average member byte size is known.
const SAMPLE_PROBE_ROWS: usize = 64;
/// Soft byte budget of one sampling batch read.
const SAMPLE_BATCH_BYTES: usize = 1 << 20;

/// Random source used by set sampling, either seeded xorshift or injected draws.
enum SampleRng<'a, F> {
  Seed(u64),
  Custom(&'a mut F),
}

impl<F: FnMut(u64) -> u64> SampleRng<'_, F> {
  #[inline]
  fn seed_if_default(&mut self, seed: u64) {
    if let Self::Seed(state) = self {
      *state = seed;
    }
  }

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

/// Opaque `SSCAN` cursor built from the last examined member.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SScanCursor {
  /// Member to resume after; `None` starts a fresh scan.
  pub member: Option<Vec<u8>>,
}

impl SScanCursor {
  /// Cursor that starts a fresh scan.
  #[inline]
  #[must_use]
  pub const fn start() -> Self {
    Self { member: None }
  }

  /// Whether this cursor starts a fresh scan.
  #[inline]
  #[must_use]
  pub fn is_start(&self) -> bool {
    self.member.is_none()
  }
}

/// Options of one `SSCAN` page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SScanCfg {
  /// Optional glob matched against member bytes.
  pub pattern: Option<Vec<u8>>,
  /// Maximum number of matched members returned.
  pub count: usize,
}

impl SScanCfg {
  /// Page size actually requested, never zero and never unbounded.
  #[inline]
  #[must_use]
  pub fn page_size(&self) -> usize {
    if self.count == 0 {
      SSCAN_DEFAULT_COUNT
    } else {
      self.count.min(SSCAN_MAX_COUNT)
    }
  }
}

/// One `SSCAN` page and its continuation cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SScanPage {
  /// Cursor to pass to the next call; [`SScanCursor::start`] means finished.
  pub cursor: SScanCursor,
  /// Matched members of this page.
  pub member_li: Vec<Vec<u8>>,
}

/// Result shape of one `SRANDMEMBER` or `SPOP`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SRandMember {
  /// Single member form, `None` when the key is missing or empty.
  Member(Option<Vec<u8>>),
  /// Member list form used whenever a count was supplied.
  MemberList(Vec<Vec<u8>>),
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SSCAN`: walks live members in opaque member-cursor order.
  pub async fn sscan(&self, key: &[u8], cursor: &SScanCursor, cfg: &SScanCfg) -> Result<SScanPage> {
    let count = cfg.page_size();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.set_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(SScanPage::default());
    };
    let page = if set_is_inline(&meta) {
      self.sscan_inline(&meta, cursor, cfg, count)?
    } else {
      self
        .sscan_external(&view, &meta, cursor, cfg, count)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(page)
  }

  /// `SRANDMEMBER`: returns one member, a distinct sample or a repeated sample.
  pub async fn srandmember(&self, key: &[u8], count: Option<i64>) -> Result<SRandMember> {
    self
      .srandmember_inner::<fn(u64) -> u64>(key, count, SampleRng::Seed(0))
      .await
  }

  /// `SRANDMEMBER` driven by a caller-supplied draw function `draw(bound) -> 0..bound`.
  pub async fn srandmember_with<F>(
    &self,
    key: &[u8],
    count: Option<i64>,
    mut draw: F,
  ) -> Result<SRandMember>
  where
    F: FnMut(u64) -> u64,
  {
    self
      .srandmember_inner(key, count, SampleRng::Custom(&mut draw))
      .await
  }

  async fn srandmember_inner<F>(
    &self,
    key: &[u8],
    count: Option<i64>,
    mut rng: SampleRng<'_, F>,
  ) -> Result<SRandMember>
  where
    F: FnMut(u64) -> u64,
  {
    if count.is_some_and(|cnt| cnt < 0 && cnt.unsigned_abs() > SRANDMEMBER_MAX) {
      return Err(Error::TooLarge);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.set_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(empty_rand(count));
    };
    rng.seed_if_default(self.set_sample_seed(&view, &meta));
    let out = match count {
      None => SRandMember::Member(self.set_sample_one(&view, &meta, &mut rng).await?),
      Some(0) => SRandMember::MemberList(Vec::new()),
      Some(cnt) if cnt > 0 => {
        let take = usize::try_from(cnt).map_err(|_| Error::TooLarge)?;
        SRandMember::MemberList(
          self
            .set_sample_distinct(&view, &meta, take, &mut rng)
            .await?,
        )
      }
      Some(cnt) => {
        let take = usize::try_from(cnt.unsigned_abs()).map_err(|_| Error::TooLarge)?;
        SRandMember::MemberList(self.set_sample_repeat(&view, &meta, take, &mut rng).await?)
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `SPOP`: removes and returns one member or a distinct sample.
  pub async fn spop(&self, key: &[u8], count: Option<i64>) -> Result<SRandMember> {
    self.spop_with_hook(key, count, &NoHook).await
  }

  /// `SPOP` with a secondary-index hook running in the same transaction.
  pub async fn spop_with_hook<H, E>(
    &self,
    key: &[u8],
    count: Option<i64>,
    hook: &H,
  ) -> CoreResult<SRandMember, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .spop_inner::<fn(u64) -> u64, H, E>(key, count, SampleRng::Seed(0), hook)
      .await
  }

  /// `SPOP` driven by a caller-supplied draw function `draw(bound) -> 0..bound`.
  pub async fn spop_with<F>(
    &self,
    key: &[u8],
    count: Option<i64>,
    mut draw: F,
  ) -> Result<SRandMember>
  where
    F: FnMut(u64) -> u64,
  {
    self
      .spop_inner(key, count, SampleRng::Custom(&mut draw), &NoHook)
      .await
  }

  async fn spop_inner<F, H, E>(
    &self,
    key: &[u8],
    count: Option<i64>,
    mut rng: SampleRng<'_, F>,
    hook: &H,
  ) -> CoreResult<SRandMember, E>
  where
    F: FnMut(u64) -> u64,
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if count.is_some_and(|cnt| cnt < 0) {
      return Err(Error::BadCount.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.set_load_view(&view, key, &mut mutation_li).await? else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(empty_rand(count));
    };
    rng.seed_if_default(self.set_sample_seed(&view, &meta));
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    let out = match count {
      None => {
        let member = self.set_sample_one(&view, &meta, &mut rng).await?;
        if let Some(member) = &member {
          let member_li = [member.clone()];
          self
            .set_remove_member_li(&ctx, key, &meta, &member_li, &mut mutation_li)
            .await?;
        }
        SRandMember::Member(member)
      }
      Some(cnt) => {
        let take = usize::try_from(cnt).map_err(|_| Error::TooLarge)?;
        let member_li = self
          .set_sample_distinct(&view, &meta, take, &mut rng)
          .await?;
        if !member_li.is_empty() {
          self
            .set_remove_member_li(&ctx, key, &meta, &member_li, &mut mutation_li)
            .await?;
        }
        SRandMember::MemberList(member_li)
      }
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(out)
  }

  /// Builds one per-command sampling seed without spending a TSO round trip.
  ///
  /// The transaction start timestamp and the container version are both
  /// PD-issued values, so their mixing is unique per command yet free.
  fn set_sample_seed(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> u64 {
    mix64(view.start_ts() ^ meta.version) | 1
  }

  /// Draws one member uniformly from an inline or external set.
  async fn set_sample_one<F: FnMut(u64) -> u64>(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    rng: &mut SampleRng<'_, F>,
  ) -> Result<Option<Vec<u8>>> {
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      if live.is_empty() {
        return Ok(None);
      }
      let bound = u64::try_from(live.len()).unwrap_or(u64::MAX);
      let idx = usize::try_from(rng.below(bound)).unwrap_or(0);
      return Ok(live.get(idx).cloned());
    }
    let slot_len_li = self.set_all_slot_len(view, meta.version).await?;
    let prefix_li = slot_prefix_li(&slot_len_li)?;
    let total = prefix_li[SHARD_CNT];
    if total == 0 {
      return Ok(None);
    }
    let pick = rng.below(total);
    let (slot, pos) = locate_slot_pos(&prefix_li, pick)?;
    let key = self.set_index_key_of(meta.version, slot, pos);
    let raw = self.view_get_li(view, vec![key]).await?.pop().flatten();
    Ok(Some(raw.ok_or(Error::CorruptSet)?))
  }

  /// Draws up to `take` distinct members without replacement.
  async fn set_sample_distinct<F: FnMut(u64) -> u64>(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    take: usize,
    rng: &mut SampleRng<'_, F>,
  ) -> Result<Vec<Vec<u8>>> {
    if take == 0 {
      return Ok(Vec::new());
    }
    if set_is_inline(meta) {
      let mut live = set_inline_decode(&meta.ext_header)?;
      let take = take.min(live.len());
      partial_shuffle_with(&mut live, take, |rem| rng.below(rem));
      live.truncate(take);
      return Ok(live);
    }
    let slot_len_li = self.set_all_slot_len(view, meta.version).await?;
    let prefix_li = slot_prefix_li(&slot_len_li)?;
    let total = prefix_li[SHARD_CNT];
    if total == 0 {
      return Ok(Vec::new());
    }
    let total_usize = usize::try_from(total).unwrap_or(usize::MAX);
    if take >= total_usize {
      // The reply itself is bounded by the cardinality, so reading every
      // member is output-bound rather than a sampling fallback.
      let mut live = self.set_member_li(view, meta).await?;
      let len = live.len();
      partial_shuffle_with(&mut live, len, |rem| rng.below(rem));
      return Ok(live);
    }
    let take_u64 = u64::try_from(take).map_err(|_| Error::TooLarge)?;
    // Sparse Fisher-Yates over the dense global range `0..total` allocates
    // O(take) state without materialising the container.
    let mut swapped: HashMap<u64, u64> = HashMap::with_capacity(take);
    let mut pick_li: Vec<(u8, u64)> = Vec::with_capacity(take);
    for step in 0..take_u64 {
      let rem = total - step;
      let pick = step + rng.below(rem);
      let chosen = swapped.get(&pick).copied().unwrap_or(pick);
      if pick != step {
        let step_val = swapped.get(&step).copied().unwrap_or(step);
        swapped.insert(pick, step_val);
      }
      pick_li.push(locate_slot_pos(&prefix_li, chosen)?);
    }
    drop(swapped);
    self
      .set_fetch_index_batch_li(view, meta.version, &pick_li, true)
      .await
  }

  /// Draws `take` members with replacement in bounded row-and-byte batches.
  async fn set_sample_repeat<F: FnMut(u64) -> u64>(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    take: usize,
    rng: &mut SampleRng<'_, F>,
  ) -> Result<Vec<Vec<u8>>> {
    if take == 0 {
      return Ok(Vec::new());
    }
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      if live.is_empty() {
        return Ok(Vec::new());
      }
      let bound = u64::try_from(live.len()).unwrap_or(u64::MAX);
      let mut out = Vec::with_capacity(take);
      for _ in 0..take {
        let idx = usize::try_from(rng.below(bound)).unwrap_or(0);
        if let Some(member) = live.get(idx) {
          out.push(member.clone());
        }
      }
      return Ok(out);
    }
    let slot_len_li = self.set_all_slot_len(view, meta.version).await?;
    let prefix_li = slot_prefix_li(&slot_len_li)?;
    let total = prefix_li[SHARD_CNT];
    if total == 0 {
      return Ok(Vec::new());
    }
    let mut pick_li = Vec::with_capacity(take);
    for _ in 0..take {
      let pick = rng.below(total);
      pick_li.push(locate_slot_pos(&prefix_li, pick)?);
    }
    self
      .set_fetch_index_batch_li(view, meta.version, &pick_li, false)
      .await
  }

  /// Fetches unique `(slot, pos)` reverse rows in row-and-byte batches, then
  /// restores the caller's drawn output order.
  async fn set_fetch_index_batch_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    pick_li: &[(u8, u64)],
    distinct: bool,
  ) -> Result<Vec<Vec<u8>>> {
    let mut unique_li: Vec<(u8, u64)> = pick_li.to_vec();
    unique_li.sort_unstable();
    unique_li.dedup();
    let mut fetched_li: Vec<Vec<u8>> = Vec::with_capacity(unique_li.len());
    let mut offset = 0_usize;
    let mut seen_row = 0_usize;
    let mut seen_byte = 0_usize;
    while offset < unique_li.len() {
      let row_cap = seen_byte
        .checked_div(seen_row)
        .map_or(SAMPLE_PROBE_ROWS, |avg| {
          (SAMPLE_BATCH_BYTES / avg.max(1)).clamp(1, SAMPLE_BATCH_ROWS)
        });
      let mut key_li = Vec::with_capacity((unique_li.len() - offset).min(row_cap));
      let mut req_byte = 0_usize;
      while offset < unique_li.len() && key_li.len() < row_cap {
        let (slot, pos) = unique_li[offset];
        let key = self.set_index_key_of(version, slot, pos);
        if !key_li.is_empty() && req_byte.saturating_add(key.len()) > SAMPLE_BATCH_BYTES {
          break;
        }
        req_byte = req_byte.saturating_add(key.len());
        key_li.push(key);
        offset += 1;
      }
      let key_len = key_li.first().map_or(0, Vec::len);
      let raw_li = self.view_get_li(view, key_li).await?;
      for raw in raw_li {
        let member = raw.ok_or(Error::CorruptSet)?;
        seen_row = seen_row.saturating_add(1);
        seen_byte = seen_byte
          .saturating_add(key_len)
          .saturating_add(member.len());
        fetched_li.push(member);
      }
    }
    let mut out = Vec::with_capacity(pick_li.len());
    for &(slot, pos) in pick_li {
      let idx = unique_li
        .binary_search(&(slot, pos))
        .map_err(|_| Error::CorruptSet)?;
      let member = if distinct {
        take(&mut fetched_li[idx])
      } else {
        fetched_li[idx].clone()
      };
      out.push(member);
    }
    Ok(out)
  }

  fn sscan_inline(
    &self,
    meta: &ValkeyMeta,
    cursor: &SScanCursor,
    cfg: &SScanCfg,
    count: usize,
  ) -> Result<SScanPage> {
    let mut live = set_inline_decode(&meta.ext_header)?;
    live.sort_unstable();
    let start = cursor.member.as_deref();
    let mut member_li = Vec::with_capacity(count);
    let mut last = None;
    let mut finished = true;
    for member in live {
      if start.is_some_and(|start| member.as_slice() <= start) {
        continue;
      }
      if member_li.len() >= count {
        finished = false;
        break;
      }
      if cfg
        .pattern
        .as_deref()
        .is_some_and(|pattern| !glob_match(pattern, &member))
      {
        continue;
      }
      last = Some(member.clone());
      member_li.push(member);
    }
    let cursor = if finished {
      SScanCursor::start()
    } else {
      SScanCursor { member: last }
    };
    Ok(SScanPage { cursor, member_li })
  }

  async fn sscan_external(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cursor: &SScanCursor,
    cfg: &SScanCfg,
    count: usize,
  ) -> Result<SScanPage> {
    let (start, end) = self.set_data_range(meta.version);
    let prefix = start.clone();
    let mut begin = match &cursor.member {
      Some(member) => {
        let mut key = self.set_data_key_of(meta.version, member);
        key.push(0);
        key
      }
      None => start,
    };
    let budget = count.saturating_mul(SSCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut member_li = Vec::with_capacity(count);
    let mut last = None;
    let mut exhausted = false;
    while member_li.len() < count && scanned < budget {
      // A selective match must keep reading a page even when one result is
      // still missing, so the page length is independent from the remaining
      // result quota. An unfiltered scan stays as small as its missing reply.
      let want = if cfg.pattern.is_some() {
        if scanned == 0 {
          count.min(SSCAN_SCAN_PAGE)
        } else {
          SSCAN_SCAN_PAGE
        }
      } else {
        count - member_li.len()
      };
      let need = want.min(budget - scanned);
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let page_li = self.view_scan(view, &begin, &end, need).await?;
      if page_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = page_li.len();
      let mut examined = 0_usize;
      let mut full = false;
      for (key, _) in page_li {
        begin = key.clone();
        begin.push(0);
        examined = examined.saturating_add(1);
        let member = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptSet)?
          .to_vec();
        last = Some(member.clone());
        if cfg
          .pattern
          .as_deref()
          .is_some_and(|pattern| !glob_match(pattern, &member))
        {
          continue;
        }
        member_li.push(member);
        if member_li.len() >= count {
          full = true;
          break;
        }
      }
      scanned = scanned.saturating_add(examined);
      if full {
        break;
      }
      if page_len < usize::try_from(need).unwrap_or(usize::MAX) {
        exhausted = true;
        break;
      }
    }
    let cursor = if exhausted {
      SScanCursor::start()
    } else {
      SScanCursor { member: last }
    };
    Ok(SScanPage { cursor, member_li })
  }
}

fn empty_rand(count: Option<i64>) -> SRandMember {
  match count {
    None => SRandMember::Member(None),
    Some(_) => SRandMember::MemberList(Vec::new()),
  }
}

/// Prefix sums of the 64 exact per-slot cardinalities.
fn slot_prefix_li(slot_len_li: &[u64; SHARD_CNT]) -> Result<[u64; SHARD_CNT + 1]> {
  let mut prefix_li = [0_u64; SHARD_CNT + 1];
  for (idx, &len) in slot_len_li.iter().enumerate() {
    prefix_li[idx + 1] = prefix_li[idx].checked_add(len).ok_or(Error::Overflow)?;
  }
  Ok(prefix_li)
}

/// Maps one dense global index `0..total` onto `(slot, slot_local_pos)`.
fn locate_slot_pos(prefix_li: &[u64; SHARD_CNT + 1], global_idx: u64) -> Result<(u8, u64)> {
  if global_idx >= prefix_li[SHARD_CNT] {
    return Err(Error::CorruptSet);
  }
  let slot_idx = prefix_li[1..].partition_point(|&end| end <= global_idx);
  let pos = global_idx - prefix_li[slot_idx];
  let slot = u8::try_from(slot_idx).map_err(|_| Error::CorruptSet)?;
  Ok((slot, pos))
}
