//! Sorted-set membership and score commands.
//!
//! Every mutation runs in one optimistic transaction that also reads the
//! metadata row, so a concurrent writer of the same container forces a
//! prewrite conflict instead of losing an update. Score updates rewrite the
//! value row and move the index row; a new member additionally bumps one of the
//! 64 counter shards. The adaptive tree only receives deltas when it is already
//! materialized, which keeps plain add/remove workloads free of tree writes.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};
use ihash::{HashMap, HashMapExt, HashSet};

/// Applies one `ZADD` call.
use crate::store_ctx::MetaDst;
use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore,
  key::counter_shard_of,
  store::View,
  zset::{
    ZAddCfg, ZAddOutcome, ZItem, zset_inline_decode, zset_inline_score, zset_is_inline,
    zset_score_encode, zset_score_norm, zset_sortable_encode,
  },
  zset_bct::ZBctChange,
};
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZADD`: inserts or updates elements according to `cfg`.
  pub async fn zadd(&self, key: &[u8], item_li: &[ZItem], cfg: ZAddCfg) -> Result<ZAddOutcome> {
    self.zadd_with_hook(key, item_li, cfg, &NoHook).await
  }

  /// `ZADD` with a secondary-index hook running in the same transaction.
  pub async fn zadd_with_hook<H, E>(
    &self,
    key: &[u8],
    item_li: &[ZItem],
    cfg: ZAddCfg,
    hook: &H,
  ) -> CoreResult<ZAddOutcome, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    zset_add_cfg_check(cfg, item_li.len())?;
    let item_li = zset_item_ordered(item_li)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.zset_load_view(&view, key, &mut mutation_li).await?;
    let (outcome, hint_li) = if item_li.is_empty() {
      (ZAddOutcome::default(), Vec::new())
    } else {
      match meta.as_ref() {
        None if cfg.xx => (ZAddOutcome::default(), Vec::new()),
        None => (
          self
            .zset_add_new(&txn, key, &item_li, cfg, &mut mutation_li)
            .await?,
          Vec::new(),
        ),
        Some(meta) if zset_is_inline(meta) => (
          self
            .zset_add_inline(&txn, key, meta, (&item_li, cfg), &mut mutation_li)
            .await?,
          Vec::new(),
        ),
        Some(meta) => {
          self
            .zset_add_external(&view, key, meta, (&item_li, cfg), &mut mutation_li)
            .await?
        }
      }
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    if !hint_li.is_empty()
      && let Some(version) = meta.as_ref().map(|meta| meta.version)
    {
      self.zset_bct_maintain(key, version, &hint_li).await;
    }
    Ok(outcome)
  }

  /// `ZINCRBY`: increments one member score by `delta`.
  pub async fn zincrby(&self, key: &[u8], member: &[u8], delta: f64) -> Result<f64> {
    self.zincrby_with_hook(key, member, delta, &NoHook).await
  }

  /// `ZINCRBY` with a secondary-index hook running in the same transaction.
  pub async fn zincrby_with_hook<H, E>(
    &self,
    key: &[u8],
    member: &[u8],
    delta: f64,
    hook: &H,
  ) -> CoreResult<f64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let item_li = [ZItem::new(delta, member.to_vec())];
    let cfg = ZAddCfg {
      incr: true,
      ..ZAddCfg::default()
    };
    let outcome = self
      .zadd_with_hook::<H, E>(key, &item_li, cfg, hook)
      .await?;
    outcome.score.ok_or_else(|| Error::BadOption.into())
  }

  /// `ZSCORE`: score of one member.
  pub async fn zscore(&self, key: &[u8], member: &[u8]) -> Result<Option<f64>> {
    let view = self.point_view().await?;
    let (meta, expired_li) = self.zset_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    let score = if zset_is_inline(&meta) {
      zset_inline_score(&meta, member)?
    } else {
      self
        .zset_score_li(&view, meta.version, &[member.to_vec()])
        .await?
        .into_iter()
        .next()
        .flatten()
    };
    self.defer_expired(expired_li);
    Ok(score)
  }

  /// `ZMSCORE`: scores of several members, `None` for missing ones.
  pub async fn zmscore(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<Vec<Option<f64>>> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.zset_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(vec![None; member_li.len()]);
    };
    let out = if zset_is_inline(&meta) {
      let live = zset_inline_decode(&meta.ext_header)?;
      let score_by_member: HashMap<Vec<u8>, f64> = live
        .into_iter()
        .map(|item| (item.member, item.score))
        .collect();
      member_li
        .iter()
        .map(|member| score_by_member.get(member).copied())
        .collect()
    } else {
      self.zset_score_li(&view, meta.version, member_li).await?
    };
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// `ZCARD`: number of elements.
  pub async fn zcard(&self, key: &[u8]) -> Result<u64> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.zset_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(0);
    };
    let card = self.zset_card_view(&view, &meta).await;
    self.defer_expired(expired_li);
    card
  }

  /// `ZREM`: removes members and returns how many existed.
  pub async fn zrem(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<u64> {
    self.zrem_with_hook(key, member_li, &NoHook).await
  }

  /// `ZREM` with a secondary-index hook running in the same transaction.
  pub async fn zrem_with_hook<H, E>(
    &self,
    key: &[u8],
    member_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let member_li = zset_member_unique(member_li);
    if member_li.is_empty() {
      return Ok(0);
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(0);
    };
    let (removed, hint_li) = if zset_is_inline(&meta) {
      (
        self
          .zset_remove_inline(&txn, key, &meta, &member_li, &mut mutation_li)
          .await?,
        Vec::new(),
      )
    } else {
      self
        .zset_remove_external(&view, key, &meta, &member_li, &mut mutation_li)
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

  /// Inserts the first version of one sorted set.
  async fn zset_add_new(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    item_li: &[ZItem],
    cfg: ZAddCfg,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<ZAddOutcome> {
    // A repeated member is still evaluated pair by pair, so `NX` rejects the
    // second occurrence of a member first added by the same command. The
    // member index keeps one add pass at `O(N + M)` instead of rescanning the
    // accumulated list for every requested element.
    let mut live: Vec<ZItem> = Vec::with_capacity(item_li.len());
    let mut pos: HashMap<&[u8], usize> = HashMap::with_capacity(item_li.len());
    let mut incr_score = None;
    for item in item_li {
      let old = pos
        .get(item.member.as_slice())
        .copied()
        .map(|idx| live[idx].score);
      let next = zset_next_score(cfg, old, item.score)?;
      if !zset_add_allowed(cfg, old, next) {
        continue;
      }
      match pos.get(item.member.as_slice()).copied() {
        Some(idx) => live[idx].score = next,
        None => {
          pos.insert(item.member.as_slice(), live.len());
          live.push(ZItem::new(next, item.member.clone()));
        }
      }
      if cfg.incr {
        incr_score = Some(next);
      }
    }
    let added = u64::try_from(live.len()).map_err(|_| Error::TooLarge)?;
    if !live.is_empty() {
      self
        .zset_store(
          txn,
          key,
          MetaDst {
            old: None,
            expire_at_ms: 0,
          },
          live,
          mutation_li,
        )
        .await?;
    }
    Ok(ZAddOutcome {
      added,
      changed: 0,
      score: incr_score,
    })
  }

  /// Applies `ZADD` to one inline container.
  async fn zset_add_inline(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    meta: &ValkeyMeta,
    batch: (&[ZItem], ZAddCfg),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<ZAddOutcome> {
    let (item_li, cfg) = batch;
    let mut live = zset_inline_decode(&meta.ext_header)?;
    // Index the live members by borrow so one add pass costs `O(N + M)`
    // instead of rescanning `live` for every requested element. New scores
    // live in a parallel vector, so the borrowed index never sees a mutation.
    let live_len = live.len();
    let mut score_li: Vec<f64> = live.iter().map(|item| item.score).collect();
    let mut new_li: Vec<Vec<u8>> = Vec::new();
    let mut pos: HashMap<&[u8], usize> = HashMap::with_capacity(live_len + item_li.len());
    for (idx, item) in live.iter().enumerate() {
      pos.insert(item.member.as_slice(), idx);
    }
    let mut incr_score = None;
    for item in item_li {
      let found = pos.get(item.member.as_slice()).copied();
      let old = found.map(|idx| score_li[idx]);
      let next = zset_next_score(cfg, old, item.score)?;
      if !zset_add_allowed(cfg, old, next) {
        continue;
      }
      match found {
        Some(idx) => score_li[idx] = next,
        None => {
          let idx = live_len + new_li.len();
          pos.insert(item.member.as_slice(), idx);
          score_li.push(next);
          new_li.push(item.member.clone());
        }
      }
      if cfg.incr {
        incr_score = Some(next);
      }
    }
    drop(pos);
    let added = u64::try_from(new_li.len()).map_err(|_| Error::TooLarge)?;
    let mut changed = 0_u64;
    for (item, next) in live.iter_mut().zip(score_li.iter().copied()) {
      if item.score != next {
        item.score = next;
        changed += 1;
      }
    }
    live.extend(
      new_li
        .into_iter()
        .zip(score_li.into_iter().skip(live_len))
        .map(|(member, score)| ZItem::new(score, member)),
    );
    if added > 0 || changed > 0 {
      self
        .zset_store(
          txn,
          key,
          MetaDst {
            old: Some(meta),
            expire_at_ms: meta.expire_at_ms,
          },
          live,
          mutation_li,
        )
        .await?;
    }
    Ok(ZAddOutcome {
      added,
      changed,
      score: incr_score,
    })
  }

  /// Applies `ZADD` to one external container.
  async fn zset_add_external(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    batch: (&[ZItem], ZAddCfg),
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<(ZAddOutcome, Vec<Vec<u8>>)> {
    let (item_li, cfg) = batch;
    let member_li: Vec<Vec<u8>> = item_li.iter().map(|item| item.member.clone()).collect();
    let unique_li = zset_member_unique(&member_li);
    let position_map: HashMap<&[u8], usize> = unique_li
      .iter()
      .enumerate()
      .map(|(idx, member)| (member.as_slice(), idx))
      .collect();
    let old_li = self.zset_score_li(view, meta.version, &unique_li).await?;
    let mut cur_li = old_li.clone();
    let mut incr_score = None;
    // Every pair is evaluated against the score left by the preceding pair of
    // the same command, matching Valkey's sequential `NX`/`XX`/`GT`/`LT`
    // semantics for a member repeated in one `ZADD`.
    for item in item_li {
      let idx = *position_map
        .get(item.member.as_slice())
        .ok_or(Error::CorruptZSet)?;
      let old = cur_li.get(idx).copied().flatten();
      let next = zset_next_score(cfg, old, item.score)?;
      if !zset_add_allowed(cfg, old, next) {
        continue;
      }
      if let Some(slot) = cur_li.get_mut(idx) {
        *slot = Some(next);
      }
      if cfg.incr {
        incr_score = Some(next);
      }
    }
    let mut added = 0_u64;
    let mut changed = 0_u64;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut change_li = Vec::new();
    for (idx, member) in unique_li.iter().enumerate() {
      let old = old_li.get(idx).copied().flatten();
      let next = cur_li.get(idx).copied().flatten();
      if old == next {
        continue;
      }
      let Some(next) = next else {
        continue;
      };
      let next_sortable = zset_sortable_encode(next);
      let data_key = self.zset_data_key_of(meta.version, member);
      mutation_li.push(MutationEntry::put(&data_key, &zset_score_encode(next)));
      let index_key = self.zset_index_key_of(meta.version, next_sortable, member);
      mutation_li.push(MutationEntry::put(&index_key, &[]));
      match old {
        Some(old_score) => {
          let old_sortable = zset_sortable_encode(old_score);
          let old_index = self.zset_index_key_of(meta.version, old_sortable, member);
          mutation_li.push(MutationEntry::delete(&old_index));
          change_li.push(ZBctChange::new(
            Some(old_sortable),
            Some(next_sortable),
            member.clone(),
          ));
          changed += 1;
        }
        None => {
          change_li.push(ZBctChange::new(None, Some(next_sortable), member.clone()));
          *delta_by_slot.entry(counter_shard_of(member)).or_insert(0) += 1;
          added += 1;
        }
      }
    }
    let remain = if added > 0 || changed > 0 {
      self
        .counter_apply(view, key, meta, &delta_by_slot, mutation_li)
        .await?
    } else {
      0
    };
    let hint_li = if !change_li.is_empty() && (delta_by_slot.is_empty() || remain > 0) {
      self
        .zset_bct_apply(view, key, meta, &change_li, mutation_li)
        .await?
    } else {
      Vec::new()
    };
    Ok((
      ZAddOutcome {
        added,
        changed,
        score: incr_score,
      },
      hint_li,
    ))
  }

  /// Removes members from one inline container.
  pub(crate) async fn zset_remove_inline(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    meta: &ValkeyMeta,
    member_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let live = zset_inline_decode(&meta.ext_header)?;
    let drop_set: HashSet<&[u8]> = member_li.iter().map(Vec::as_slice).collect();
    let total = live.len();
    let kept: Vec<ZItem> = live
      .into_iter()
      .filter(|item| !drop_set.contains(item.member.as_slice()))
      .collect();
    let removed = u64::try_from(total - kept.len()).map_err(|_| Error::TooLarge)?;
    if removed > 0 {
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
    Ok(removed)
  }

  /// Removes members from one external container.
  pub(crate) async fn zset_remove_external(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    member_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<(u64, Vec<Vec<u8>>)> {
    let score_li = self.zset_score_li(view, meta.version, member_li).await?;
    let mut scored_li = Vec::with_capacity(member_li.len());
    for (member, score) in member_li.iter().zip(score_li) {
      if let Some(score) = score {
        scored_li.push((zset_sortable_encode(score), member.clone()));
      }
    }
    self
      .zset_remove_scored(view, key, meta, &scored_li, mutation_li)
      .await
  }

  /// Removes members whose sortable score is already known.
  ///
  /// Trimming scans the score index itself, so reusing the scanned score avoids
  /// a second `BatchGet` of the primary rows.
  pub(crate) async fn zset_remove_scored(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    scored_li: &[(u64, Vec<u8>)],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<(u64, Vec<Vec<u8>>)> {
    let mut removed = 0_u64;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut change_li = Vec::new();
    for (sortable, member) in scored_li {
      let data_key = self.zset_data_key_of(meta.version, member);
      mutation_li.push(MutationEntry::delete(&data_key));
      let index_key = self.zset_index_key_of(meta.version, *sortable, member);
      mutation_li.push(MutationEntry::delete(&index_key));
      change_li.push(ZBctChange::new(Some(*sortable), None, member.clone()));
      *delta_by_slot.entry(counter_shard_of(member)).or_insert(0) -= 1;
      removed += 1;
    }
    let mut hint_li = Vec::new();
    if removed > 0 {
      let remain = self
        .counter_apply(view, key, meta, &delta_by_slot, mutation_li)
        .await?;
      if remain > 0 {
        hint_li = self
          .zset_bct_apply(view, key, meta, &change_li, mutation_li)
          .await?;
      }
    }
    Ok((removed, hint_li))
  }
}

/// Validates one `ZADD` option set.
fn zset_add_cfg_check(cfg: ZAddCfg, item_cnt: usize) -> Result<()> {
  if (cfg.nx && cfg.xx)
    || (cfg.gt && cfg.lt)
    || (cfg.nx && (cfg.gt || cfg.lt))
    || (cfg.incr && item_cnt != 1)
  {
    return Err(Error::BadOption);
  }
  Ok(())
}

/// Computes the score a `ZADD` item would store.
fn zset_next_score(cfg: ZAddCfg, old: Option<f64>, raw: f64) -> Result<f64> {
  if cfg.incr {
    match old {
      Some(score) => zset_score_norm(score + raw),
      None => zset_score_norm(raw),
    }
  } else {
    zset_score_norm(raw)
  }
}

/// Whether one item passes the `NX`/`XX`/`GT`/`LT` conditions.
fn zset_add_allowed(cfg: ZAddCfg, old: Option<f64>, next: f64) -> bool {
  match old {
    Some(old) => {
      if cfg.nx {
        return false;
      }
      if cfg.gt && next <= old {
        return false;
      }
      if cfg.lt && next >= old {
        return false;
      }
      true
    }
    None => !cfg.xx,
  }
}

/// First occurrence of every distinct requested member.
fn zset_member_unique(member_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  let mut seen: HashSet<&[u8]> = HashSet::default();
  let mut out = Vec::with_capacity(member_li.len());
  for member in member_li {
    if seen.insert(member.as_slice()) {
      out.push(member.clone());
    }
  }
  out
}

/// Normalizes every element score while preserving the request order.
///
/// A member repeated in one `ZADD` stays repeated here so the conditions of
/// every pair are evaluated sequentially against the evolving score.
fn zset_item_ordered(item_li: &[ZItem]) -> Result<Vec<ZItem>> {
  let mut out = Vec::with_capacity(item_li.len());
  for item in item_li {
    out.push(ZItem::new(
      zset_score_norm(item.score)?,
      item.member.clone(),
    ));
  }
  Ok(out)
}
