//! Bounded `HSCAN` cursor and `HRANDFIELD` sampling.
//!
//! `HSCAN` walks the ordered `D` rows of one version from an opaque field
//! cursor, so a page costs one ordered `Scan` and never materialises the whole
//! hash. Expired fields are filtered and removed lazily on the way. The work
//! of one call is bounded independently from `COUNT`, letting a selective
//! `MATCH` resume instead of sweeping the whole container.

use core::slice::from_ref;

use anydb_base::glob_match;
use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashSet};

use crate::{
  Error, Result, ValkeyStore,
  hash::{
    HRandField, HRandFieldCfg, HashField, HashViewCtx, hash_inline_decode, hash_inline_live,
    hash_is_inline, hash_live, hash_row_decode, hash_row_expire,
  },
  hash_meta::HashMetaDelta,
  key::{KeyValue, counter_shard_of},
  rand::{partial_shuffle, rand_below, rand_next},
  store::View,
};

/// Rows requested from one `HSCAN` page when `COUNT` is omitted.
pub const HSCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `HSCAN` page, regardless of the requested `COUNT`.
pub const HSCAN_MAX_COUNT: usize = 4_096;
/// Rows one `HSCAN` call may examine per requested result.
pub const HSCAN_WORK_FACTOR: usize = 10;
/// Rows read by one continued `HSCAN` page.
const HSCAN_SCAN_PAGE: usize = 1_024;
/// Soft byte budget of one continued `HSCAN` page.
const HSCAN_SCAN_BYTES: usize = 1 << 20;
/// Largest negative `HRANDFIELD` repetition count accepted in one call.
const HRANDFIELD_MAX: usize = 1_000_000;
/// Extra random slot attempts per requested distinct field.
const SAMPLE_ATTEMPT_FACTOR: usize = 4;
/// Fixed random slot attempts granted before a bounded cursor sweep.
const SAMPLE_ATTEMPT_BASE: usize = 8;
/// Rows examined by one page of the bounded sampling sweep.
const SAMPLE_SWEEP_PAGE: u32 = 128;

/// Accumulated cleanup caused by one sampling call.
#[derive(Default)]
struct HashSampleDelta {
  delta_by_slot: HashMap<u8, i64>,
  meta_delta: HashMetaDelta,
  pruned: HashSet<Vec<u8>>,
}

/// Mutable output of one sampling call.
struct HashSampleSink<'a> {
  out: &'a mut Vec<HashField>,
  seen: &'a mut HashSet<Vec<u8>>,
  target: usize,
}

/// Opaque `HSCAN` cursor built from the last examined field.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HScanCursor {
  /// Field to resume after; `None` starts a fresh scan.
  pub field: Option<Vec<u8>>,
}

use crate::store_ctx::MetaDst;
impl HScanCursor {
  /// Cursor that starts a fresh scan.
  #[inline]
  #[must_use]
  pub const fn start() -> Self {
    Self { field: None }
  }

  /// Whether this cursor starts a fresh scan.
  #[inline]
  #[must_use]
  pub fn is_start(&self) -> bool {
    self.field.is_none()
  }
}

/// Options of one `HSCAN` page.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HScanCfg {
  /// Optional glob matched against field names.
  pub pattern: Option<Vec<u8>>,
  /// Maximum number of matched fields returned.
  pub count: usize,
  /// Return field names without values.
  pub no_value: bool,
}

impl HScanCfg {
  /// Page size actually requested, never zero and never unbounded.
  #[inline]
  #[must_use]
  pub fn page_size(&self) -> usize {
    if self.count == 0 {
      HSCAN_DEFAULT_COUNT
    } else {
      self.count.min(HSCAN_MAX_COUNT)
    }
  }
}

/// One `HSCAN` page and its continuation cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HScanPage {
  /// Cursor to pass to the next call; [`HScanCursor::start`] means finished.
  pub cursor: HScanCursor,
  /// Matched pairs of this page; values are empty when `NOVALUES` is set.
  pub pair_li: Vec<KeyValue>,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `HSCAN`: walks live fields in opaque field-cursor order.
  pub async fn hscan(&self, key: &[u8], cursor: &HScanCursor, cfg: &HScanCfg) -> Result<HScanPage> {
    let count = cfg.page_size();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(HScanPage::default());
    };
    let now = self.now_ms(&view);
    let ctx = HashViewCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
      now,
    };
    let page = if hash_is_inline(&meta) {
      self
        .hscan_inline(&ctx, cursor, cfg, count, &mut mutation_li)
        .await?
    } else {
      self
        .hscan_external(&ctx, cursor, cfg, count, &mut mutation_li)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(page)
  }

  /// `HRANDFIELD`: returns one field, a distinct sample or a repeated sample.
  pub async fn hrandfield(&self, key: &[u8], cfg: &HRandFieldCfg) -> Result<HRandField> {
    if cfg.with_value && cfg.count.is_none() {
      return Err(Error::BadOption);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let start_ts = view.start_ts();
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(empty_rand(cfg));
    };
    let now = self.now_ms(&view);
    let ctx = HashViewCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
      now,
    };
    // Reuse timestamps the transaction already owns instead of spending a TSO
    // round trip purely to seed a sampling cursor.
    let mut state = (start_ts ^ meta.version) | 1;
    let card = self.counter_total(&view, &meta).await?;
    let outcome = match cfg.count {
      None => {
        let pool = self
          .hash_sample_pool(&ctx, 1, card, &mut state, &mut mutation_li)
          .await?;
        pool
          .into_iter()
          .next()
          .map_or(HRandField::Field(None), |field| {
            HRandField::Field(Some(field.field))
          })
      }
      Some(count) if count >= 0 => {
        let take = usize::try_from(count)
          .map_err(|_| Error::TooLarge)?
          .min(usize::try_from(card).unwrap_or(usize::MAX));
        let mut pool = self
          .hash_sample_pool(&ctx, take, card, &mut state, &mut mutation_li)
          .await?;
        for idx in 0..pool.len() {
          let swap = idx + rand_below(&mut state, pool.len() - idx);
          pool.swap(idx, swap);
        }
        pool.truncate(take);
        rand_list(pool, cfg.with_value)
      }
      Some(count) => {
        let repeat = usize::try_from(count.unsigned_abs()).map_err(|_| Error::TooLarge)?;
        if repeat > HRANDFIELD_MAX {
          return Err(Error::TooLarge);
        }
        let pool = self
          .hash_sample_pool(
            &ctx,
            repeat.min(usize::try_from(card).unwrap_or(usize::MAX)),
            card,
            &mut state,
            &mut mutation_li,
          )
          .await?;
        if pool.is_empty() {
          rand_list(Vec::new(), cfg.with_value)
        } else {
          let mut chosen = Vec::with_capacity(repeat);
          for _ in 0..repeat {
            let idx = rand_below(&mut state, pool.len());
            chosen.push(pool[idx].clone());
          }
          rand_list(chosen, cfg.with_value)
        }
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(outcome)
  }

  /// Draws up to `target` distinct live fields through random slot seeks.
  ///
  /// A request larger than half the cardinality streams the live rows once,
  /// which is bounded by the size of the reply. Smaller requests probe random
  /// slots and never materialize the whole hash.
  async fn hash_sample_pool(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    target: usize,
    card: u64,
    state: &mut u64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<HashField>> {
    if target == 0 {
      return Ok(Vec::new());
    }
    if hash_is_inline(ctx.meta) {
      let (live, changed) = hash_inline_live(hash_inline_decode(&ctx.meta.ext_header)?, ctx.now);
      if changed || live.is_empty() {
        self
          .hash_store(
            ctx.txn,
            ctx.key,
            MetaDst {
              old: Some(ctx.meta),
              expire_at_ms: ctx.meta.expire_at_ms,
            },
            live.clone(),
            mutation_li,
          )
          .await?;
      }
      let target = target.min(live.len());
      let mut pool = live;
      for idx in 0..target {
        let swap = idx + rand_below(state, pool.len() - idx);
        pool.swap(idx, swap);
      }
      pool.truncate(target);
      return Ok(pool);
    }
    let card = usize::try_from(card).unwrap_or(usize::MAX);
    if target.saturating_mul(2) >= card {
      let mut scan = self
        .hash_live_scan(ctx.view, ctx.meta, ctx.now, mutation_li)
        .await?;
      if scan.changed {
        self
          .counter_apply(
            ctx.view,
            ctx.key,
            ctx.meta,
            &scan.delta_by_slot,
            mutation_li,
          )
          .await?;
        self
          .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &scan.meta_delta, mutation_li)
          .await?;
      }
      // A plain prefix truncation would always drop the dictionary-order tail,
      // so shuffle `target` slots before taking the reply.
      partial_shuffle(&mut scan.field_li, target, state);
      return Ok(scan.field_li.into_iter().take(target).collect());
    }
    let mut out: Vec<HashField> = Vec::with_capacity(target);
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    let budget = target
      .saturating_mul(SAMPLE_ATTEMPT_FACTOR)
      .saturating_add(SAMPLE_ATTEMPT_BASE);
    let mut delta = HashSampleDelta::default();
    let mut attempt = 0_usize;
    while out.len() < target && attempt < budget {
      attempt += 1;
      match self
        .hash_sample_one(ctx, state, &mut delta, mutation_li)
        .await?
      {
        Some(field) => {
          if seen.insert(field.field.clone()) {
            out.push(field);
          }
        }
        None => break,
      }
    }
    if out.len() < target {
      self
        .hash_sample_sweep(
          ctx,
          state,
          &mut HashSampleSink {
            out: &mut out,
            seen: &mut seen,
            target,
          },
          &mut delta,
          mutation_li,
        )
        .await?;
    }
    if !delta.delta_by_slot.is_empty() || !delta.meta_delta.is_empty() {
      self
        .counter_apply(
          ctx.view,
          ctx.key,
          ctx.meta,
          &delta.delta_by_slot,
          mutation_li,
        )
        .await?;
      self
        .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &delta.meta_delta, mutation_li)
        .await?;
    }
    Ok(out)
  }

  /// Draws one live field through one random slot and prunes expired rows.
  async fn hash_sample_one(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    state: &mut u64,
    delta: &mut HashSampleDelta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<HashField>> {
    for _ in 0..8 {
      let Some(field) = self
        .hash_seek_field(ctx.view, ctx.meta.version, state)
        .await?
      else {
        return Ok(None);
      };
      if delta.pruned.contains(&field) {
        continue;
      }
      let row = self
        .hash_field_row_li(ctx.view, ctx.meta.version, from_ref(&field))
        .await?
        .into_iter()
        .next()
        .flatten();
      let Some((expire, value)) = row else {
        continue;
      };
      if hash_live(expire, ctx.now) {
        return Ok(Some(HashField {
          expire_at_ms: expire,
          field,
          value,
        }));
      }
      delta.pruned.insert(field.clone());
      self.hash_prune_field(ctx.meta.version, expire, &field, delta, mutation_li);
    }
    Ok(None)
  }

  /// Sweeps one bounded cursor range until enough distinct live fields exist.
  async fn hash_sample_sweep(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    state: &mut u64,
    sink: &mut HashSampleSink<'_>,
    delta: &mut HashSampleDelta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let (start, end) = self.hash_range(ctx.meta.version);
    let mut begin = start.clone();
    begin.extend_from_slice(&rand_next(state).to_be_bytes());
    let mut wrapped = false;
    loop {
      let pair_li = self
        .view_scan(ctx.view, &begin, &end, SAMPLE_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        if wrapped {
          return Ok(());
        }
        wrapped = true;
        begin = start.clone();
        continue;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let field = row_key
          .strip_prefix(start.as_slice())
          .ok_or(Error::CorruptHash)?
          .to_vec();
        begin = row_key;
        begin.push(0);
        let (expire, value) = hash_row_decode(&raw)?;
        if !hash_live(expire, ctx.now) {
          if delta.pruned.insert(field.clone()) {
            self.hash_prune_field(ctx.meta.version, expire, &field, delta, mutation_li);
          }
          continue;
        }
        if sink.seen.insert(field.clone()) {
          sink.out.push(HashField {
            expire_at_ms: expire,
            field,
            value,
          });
          if sink.out.len() >= sink.target {
            return Ok(());
          }
        }
      }
      if page_len < SAMPLE_SWEEP_PAGE as usize {
        if wrapped {
          return Ok(());
        }
        wrapped = true;
        begin = start.clone();
      }
    }
  }

  /// Removes one expired field row, its expiry count tree entry and one
  /// counter credit.
  fn hash_prune_field(
    &self,
    version: u64,
    expire: u64,
    field: &[u8],
    delta: &mut HashSampleDelta,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    self.push_row_delete(version, field, mutation_li);
    delta.meta_delta.drop_deadline(expire);
    *delta
      .delta_by_slot
      .entry(counter_shard_of(field))
      .or_insert(0) -= 1;
  }

  /// Seeks one random slot inside the ordered field rows of one version.
  async fn hash_seek_field(
    &self,
    view: &View<'_, B>,
    version: u64,
    state: &mut u64,
  ) -> Result<Option<Vec<u8>>> {
    let (start, end) = self.hash_range(version);
    let mut begin = start.clone();
    begin.extend_from_slice(&rand_next(state).to_be_bytes());
    if let Some((key, _)) = self
      .view_scan(view, &begin, &end, 1)
      .await?
      .into_iter()
      .next()
    {
      return Ok(Some(
        key
          .strip_prefix(start.as_slice())
          .ok_or(Error::CorruptHash)?
          .to_vec(),
      ));
    }
    let Some((key, _)) = self
      .view_scan(view, &start, &end, 1)
      .await?
      .into_iter()
      .next()
    else {
      return Ok(None);
    };
    Ok(Some(
      key
        .strip_prefix(start.as_slice())
        .ok_or(Error::CorruptHash)?
        .to_vec(),
    ))
  }

  async fn hscan_inline(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    cursor: &HScanCursor,
    cfg: &HScanCfg,
    count: usize,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<HScanPage> {
    let (mut live, changed) = hash_inline_live(hash_inline_decode(&ctx.meta.ext_header)?, ctx.now);
    if changed || live.is_empty() {
      self
        .hash_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          live.clone(),
          mutation_li,
        )
        .await?;
    }
    live.sort_by(|left, right| left.field.cmp(&right.field));
    let start = cursor.field.as_deref();
    let mut pair_li = Vec::with_capacity(count);
    let mut last = None;
    let mut finished = true;
    for field in &live {
      if start.is_some_and(|start| field.field.as_slice() <= start) {
        continue;
      }
      if pair_li.len() >= count {
        finished = false;
        break;
      }
      if cfg
        .pattern
        .as_deref()
        .is_some_and(|pattern| !glob_match(pattern, &field.field))
      {
        continue;
      }
      let value = if cfg.no_value {
        Vec::new()
      } else {
        field.value.clone()
      };
      pair_li.push((field.field.clone(), value));
      last = Some(field.field.clone());
    }
    let cursor = if finished {
      HScanCursor::start()
    } else {
      HScanCursor { field: last }
    };
    Ok(HScanPage { cursor, pair_li })
  }

  async fn hscan_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    cursor: &HScanCursor,
    cfg: &HScanCfg,
    count: usize,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<HScanPage> {
    let (start, end) = self.hash_range(ctx.meta.version);
    let prefix = start.clone();
    let mut begin = match &cursor.field {
      Some(field) => {
        let mut key = self.hash_field_key_of(ctx.meta.version, field);
        key.push(0);
        key
      }
      None => start,
    };
    let budget = count.saturating_mul(HSCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut scanned_bytes = 0_usize;
    let mut pair_li = Vec::with_capacity(count);
    let mut last = None;
    let mut exhausted = false;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut meta_delta = HashMetaDelta::default();
    while pair_li.len() < count && scanned < budget {
      // Keep the read page independent from the remaining result quota so a
      // single missing match does not degrade into one row per remote read.
      let want = if cfg.pattern.is_some() {
        if scanned == 0 {
          count.min(HSCAN_SCAN_PAGE)
        } else {
          Self::hscan_page_rows(scanned, scanned_bytes)
        }
      } else {
        count - pair_li.len()
      };
      let need = want.min(budget - scanned);
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let page_li = self.view_scan(ctx.view, &begin, &end, need).await?;
      if page_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = page_li.len();
      let mut examined = 0_usize;
      let mut stop = false;
      for (key, raw) in page_li {
        let field = key
          .strip_prefix(prefix.as_slice())
          .ok_or(Error::CorruptHash)?
          .to_vec();
        scanned_bytes = scanned_bytes
          .saturating_add(key.len())
          .saturating_add(raw.len());
        examined = examined.saturating_add(1);
        begin = key;
        begin.push(0);
        last = Some(field.clone());
        let expire = hash_row_expire(&raw).ok_or(Error::CorruptHash)?;
        if !hash_live(expire, ctx.now) {
          self.push_row_delete(ctx.meta.version, &field, mutation_li);
          meta_delta.drop_deadline(expire);
          *delta_by_slot.entry(counter_shard_of(&field)).or_insert(0) -= 1;
          continue;
        }
        if cfg
          .pattern
          .as_deref()
          .is_some_and(|pattern| !glob_match(pattern, &field))
        {
          continue;
        }
        // Values are copied only for a live, matching field that must carry
        // one; expired rows and NOVALUES replies stay borrowed.
        let value = if cfg.no_value {
          Vec::new()
        } else {
          raw.get(8..).ok_or(Error::CorruptHash)?.to_vec()
        };
        pair_li.push((field, value));
        if pair_li.len() >= count {
          stop = true;
          break;
        }
      }
      scanned = scanned.saturating_add(examined);
      if stop {
        break;
      }
      if page_len < usize::try_from(need).unwrap_or(usize::MAX) {
        exhausted = true;
        break;
      }
    }
    if !delta_by_slot.is_empty() {
      self
        .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
        .await?;
      self
        .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
        .await?;
    }
    let cursor = if exhausted {
      HScanCursor::start()
    } else {
      HScanCursor { field: last }
    };
    Ok(HScanPage { cursor, pair_li })
  }

  /// Rows that fit one continued `HSCAN` page under the byte budget.
  fn hscan_page_rows(scanned: usize, scanned_bytes: usize) -> usize {
    let avg = (scanned_bytes / scanned.max(1)).max(1);
    (HSCAN_SCAN_BYTES / avg).clamp(1, HSCAN_SCAN_PAGE)
  }
}

fn empty_rand(cfg: &HRandFieldCfg) -> HRandField {
  match cfg.count {
    None => HRandField::Field(None),
    Some(_) => rand_list(Vec::new(), cfg.with_value),
  }
}

fn rand_list(field_li: Vec<HashField>, with_value: bool) -> HRandField {
  if with_value {
    HRandField::PairList(
      field_li
        .into_iter()
        .map(|field| (field.field, field.value))
        .collect(),
    )
  } else {
    HRandField::FieldList(field_li.into_iter().map(|field| field.field).collect())
  }
}
