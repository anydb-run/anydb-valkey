//! Valkey 9.x conditional and TTL-combined Hash commands (`HGETDEL`, `HGETEX`, `HSETEX`).

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyStore,
  hash::{
    HashField, HashViewCtx, field_position, field_position_map, hash_inline_decode,
    hash_inline_live, hash_is_inline, hash_live, unique_field_li,
  },
  hash_meta::HashMetaDelta,
  key::{KeyValue, counter_shard_of},
  store::{View, pair_last_index_li},
  store_ctx::MetaDst,
};

/// Expiration option shared by `HGETEX` and `HSETEX` (negative values rejected; zero expires immediately).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashExpire {
  /// Relative seconds.
  Ex(i64),
  /// Relative milliseconds.
  Px(i64),
  /// Absolute Unix seconds.
  ExAt(i64),
  /// Absolute Unix milliseconds.
  PxAt(i64),
}

impl HashExpire {
  fn deadline(self, now: u64) -> Result<u64> {
    let (amount, unit_ms, relative) = match self {
      Self::Ex(n) => (n, 1_000_u64, true),
      Self::Px(n) => (n, 1_u64, true),
      Self::ExAt(n) => (n, 1_000_u64, false),
      Self::PxAt(n) => (n, 1_u64, false),
    };
    if amount < 0 {
      return Err(Error::InvalidExpire);
    }
    let scaled = u64::try_from(amount)
      .map_err(|_| Error::InvalidExpire)?
      .checked_mul(unit_ms)
      .ok_or(Error::InvalidExpire)?;
    if relative {
      now.checked_add(scaled).ok_or(Error::InvalidExpire)
    } else {
      Ok(scaled)
    }
  }
}

/// Expiry action of `HGETEX`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HashGetExOpt {
  /// Leave existing field TTLs untouched.
  #[default]
  Keep,
  /// Clear field TTLs.
  Persist,
  /// Apply the given expiration.
  Expire(HashExpire),
}

/// Key-level condition of `HSETEX`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HashKeyCond {
  /// Always allow creation or update.
  #[default]
  None,
  /// Only apply when the hash key does not exist.
  Nx,
  /// Only apply when the hash key already exists.
  Xx,
}

/// Field-level condition of `HSETEX`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HashFieldCond {
  /// Always allow inserting or overwriting fields.
  #[default]
  None,
  /// Only apply when none of the target fields exist.
  Fnx,
  /// Only apply when every target field already exists.
  Fxx,
}

/// Expiry mode of `HSETEX`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HSetExExpire {
  /// Written fields have no TTL.
  #[default]
  None,
  /// Preserve existing field TTLs; new fields have no TTL.
  KeepTtl,
  /// Apply the given expiration to every written field.
  Expire(HashExpire),
}

/// Options of `HSETEX`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HSetExCfg {
  /// Key-level condition (`NX`/`XX`).
  pub key_cond: HashKeyCond,
  /// Field-level condition (`FNX`/`FXX`).
  pub field_cond: HashFieldCond,
  /// Field expiration behavior.
  pub expire: HSetExExpire,
}

#[derive(Debug, Clone, Copy)]
enum ExpireAction {
  Keep,
  Persist,
  ExpireNow,
  SetDeadline(u64),
}

#[derive(Debug, Clone, Copy)]
struct HSetExPlan {
  field_cond: HashFieldCond,
  keep_ttl: bool,
  expire_now: bool,
  deadline: u64,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `HGETDEL`: atomically reads and deletes the requested hash fields.
  pub async fn hgetdel(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    self.hgetdel_with_hook(key, field_li, &NoHook).await
  }

  /// `HGETDEL` with a secondary-index hook running in the same transaction.
  pub async fn hgetdel_with_hook<H, E>(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<Vec<Option<Vec<u8>>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(vec![None; field_li.len()]);
    };
    let now = self.now_ms(&view);
    let mut out = Vec::with_capacity(field_li.len());
    if hash_is_inline(&meta) {
      let (mut live, mut changed) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
      for field in field_li {
        if let Some(pos) = live
          .iter()
          .position(|item| item.field.as_slice() == field.as_slice())
        {
          let removed = live.remove(pos);
          out.push(Some(removed.value));
          changed = true;
        } else {
          out.push(None);
        }
      }
      if changed {
        self
          .hash_store(
            &txn,
            key,
            MetaDst {
              old: Some(&meta),
              expire_at_ms: meta.expire_at_ms,
            },
            live,
            &mut mutation_li,
          )
          .await?;
      }
    } else {
      let unique_li = unique_field_li(field_li);
      let position_map = field_position_map(&unique_li);
      let mut row_li = self
        .hash_field_row_li(&view, meta.version, &unique_li)
        .await?;
      let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
      let mut meta_delta = HashMetaDelta::default();
      for (idx, row) in row_li.iter_mut().enumerate() {
        if let Some((expire, _)) = row
          && !hash_live(*expire, now)
        {
          self.push_row_delete(meta.version, &unique_li[idx], &mut mutation_li);
          meta_delta.drop_deadline(*expire);
          *delta_by_slot
            .entry(counter_shard_of(&unique_li[idx]))
            .or_insert(0) -= 1;
          *row = None;
        }
      }
      for field in field_li {
        let idx = field_position(&position_map, field)?;
        if let Some((expire, value)) = row_li[idx].take() {
          self.push_row_delete(meta.version, field, &mut mutation_li);
          if expire > 0 {
            meta_delta.drop_deadline(expire);
          } else {
            meta_delta.persist(-1);
          }
          *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
          out.push(Some(value));
        } else {
          out.push(None);
        }
      }
      if !delta_by_slot.is_empty() || !meta_delta.is_empty() {
        self
          .counter_apply(&view, key, &meta, &delta_by_slot, &mut mutation_li)
          .await?;
        self
          .hash_meta_finish(&view, key, &meta, &meta_delta, &mut mutation_li)
          .await?;
      }
    }
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(out)
  }

  /// `HGETEX`: reads fields and optionally updates or clears their TTLs.
  pub async fn hgetex(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    opt: HashGetExOpt,
  ) -> Result<Vec<Option<Vec<u8>>>> {
    self.hgetex_with_hook(key, field_li, opt, &NoHook).await
  }

  /// `HGETEX` with a secondary-index hook running in the same transaction.
  pub async fn hgetex_with_hook<H, E>(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    opt: HashGetExOpt,
    hook: &H,
  ) -> CoreResult<Vec<Option<Vec<u8>>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    let action = match opt {
      HashGetExOpt::Keep => ExpireAction::Keep,
      HashGetExOpt::Persist => ExpireAction::Persist,
      HashGetExOpt::Expire(expire) => {
        let deadline = expire.deadline(now)?;
        if deadline <= now {
          ExpireAction::ExpireNow
        } else {
          ExpireAction::SetDeadline(deadline)
        }
      }
    };
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(vec![None; field_li.len()]);
    };
    let mut out = Vec::with_capacity(field_li.len());
    if hash_is_inline(&meta) {
      let (mut live, mut changed) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
      for field in field_li {
        let Some(pos) = live
          .iter()
          .position(|item| item.field.as_slice() == field.as_slice())
        else {
          out.push(None);
          continue;
        };
        out.push(Some(live[pos].value.clone()));
        match action {
          ExpireAction::Keep => {}
          ExpireAction::Persist => {
            if live[pos].expire_at_ms != 0 {
              live[pos].expire_at_ms = 0;
              changed = true;
            }
          }
          ExpireAction::SetDeadline(deadline) => {
            if live[pos].expire_at_ms != deadline {
              live[pos].expire_at_ms = deadline;
              changed = true;
            }
          }
          ExpireAction::ExpireNow => {
            live.remove(pos);
            changed = true;
          }
        }
      }
      if changed || live.is_empty() {
        self
          .hash_store(
            &txn,
            key,
            MetaDst {
              old: Some(&meta),
              expire_at_ms: meta.expire_at_ms,
            },
            live,
            &mut mutation_li,
          )
          .await?;
      }
    } else {
      let unique_li = unique_field_li(field_li);
      let position_map = field_position_map(&unique_li);
      let mut row_li = self
        .hash_field_row_li(&view, meta.version, &unique_li)
        .await?;
      let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
      let mut meta_delta = HashMetaDelta::default();
      for (idx, row) in row_li.iter_mut().enumerate() {
        if let Some((expire, _)) = row
          && !hash_live(*expire, now)
        {
          self.push_row_delete(meta.version, &unique_li[idx], &mut mutation_li);
          meta_delta.drop_deadline(*expire);
          *delta_by_slot
            .entry(counter_shard_of(&unique_li[idx]))
            .or_insert(0) -= 1;
          *row = None;
        }
      }
      let mut dirty_li = vec![false; unique_li.len()];
      for field in field_li {
        let idx = field_position(&position_map, field)?;
        match &mut row_li[idx] {
          None => out.push(None),
          Some((expire, value)) => {
            out.push(Some(value.clone()));
            match action {
              ExpireAction::Keep => {}
              ExpireAction::Persist => {
                if *expire != 0 {
                  meta_delta.drop_deadline(*expire);
                  meta_delta.persist(1);
                  *expire = 0;
                  dirty_li[idx] = true;
                }
              }
              ExpireAction::SetDeadline(deadline) => {
                if *expire != deadline {
                  if *expire > 0 {
                    meta_delta.drop_deadline(*expire);
                  } else {
                    meta_delta.persist(-1);
                  }
                  meta_delta.add_deadline(deadline);
                  *expire = deadline;
                  dirty_li[idx] = true;
                }
              }
              ExpireAction::ExpireNow => {
                if let Some((old_exp, _)) = row_li[idx].take() {
                  self.push_row_delete(meta.version, field, &mut mutation_li);
                  if old_exp > 0 {
                    meta_delta.drop_deadline(old_exp);
                  } else {
                    meta_delta.persist(-1);
                  }
                  *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
                  dirty_li[idx] = false;
                }
              }
            }
          }
        }
      }
      for (idx, row) in row_li.iter().enumerate() {
        if !dirty_li[idx] {
          continue;
        }
        if let Some((expire, value)) = row {
          self.hash_put_row(
            meta.version,
            &unique_li[idx],
            *expire,
            value,
            &mut mutation_li,
          );
        }
      }
      if !delta_by_slot.is_empty() || !meta_delta.is_empty() {
        self
          .counter_apply(&view, key, &meta, &delta_by_slot, &mut mutation_li)
          .await?;
        self
          .hash_meta_finish(&view, key, &meta, &meta_delta, &mut mutation_li)
          .await?;
      }
    }
    if matches!(action, ExpireAction::ExpireNow) {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
    } else {
      self.finish_txn(txn, mutation_li).await?;
    }
    Ok(out)
  }

  /// `HSETEX`: sets fields conditionally with optional field-level TTLs.
  pub async fn hsetex(&self, key: &[u8], pair_li: &[KeyValue], cfg: HSetExCfg) -> Result<bool> {
    self.hsetex_with_hook(key, pair_li, cfg, &NoHook).await
  }

  /// `HSETEX` with a secondary-index hook running in the same transaction.
  pub async fn hsetex_with_hook<H, E>(
    &self,
    key: &[u8],
    pair_li: &[KeyValue],
    cfg: HSetExCfg,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hash_load_view(&view, key, &mut mutation_li).await?;
    if (cfg.key_cond == HashKeyCond::Nx && meta.is_some())
      || (cfg.key_cond == HashKeyCond::Xx && meta.is_none())
    {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    }
    let now = self.now_ms(&view);
    let (keep_ttl, expire_now, deadline) = match cfg.expire {
      HSetExExpire::None => (false, false, 0_u64),
      HSetExExpire::KeepTtl => (true, false, 0_u64),
      HSetExExpire::Expire(expire) => {
        let deadline = expire.deadline(now)?;
        if deadline <= now {
          (false, true, 0_u64)
        } else {
          (false, false, deadline)
        }
      }
    };
    let idx_li = pair_last_index_li(pair_li);
    match &meta {
      None => {
        if cfg.field_cond == HashFieldCond::Fxx {
          self
            .finish_txn_with_hook(txn, mutation_li, &[key], hook)
            .await?;
          return Ok(false);
        }
        if !expire_now && !idx_li.is_empty() {
          let field_li: Vec<HashField> = idx_li
            .iter()
            .map(|idx| {
              let (field, value) = &pair_li[*idx];
              HashField {
                expire_at_ms: deadline,
                field: field.clone(),
                value: value.clone(),
              }
            })
            .collect();
          self
            .hash_store(
              &txn,
              key,
              MetaDst {
                old: None,
                expire_at_ms: 0,
              },
              field_li,
              &mut mutation_li,
            )
            .await?;
        }
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut live, mut changed) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        let cond_fail = match cfg.field_cond {
          HashFieldCond::None => false,
          HashFieldCond::Fnx => pair_li.iter().any(|(field, _)| {
            live
              .iter()
              .any(|item| item.field.as_slice() == field.as_slice())
          }),
          HashFieldCond::Fxx => pair_li.iter().any(|(field, _)| {
            !live
              .iter()
              .any(|item| item.field.as_slice() == field.as_slice())
          }),
        };
        if cond_fail {
          if changed {
            self
              .hash_store(
                &txn,
                key,
                MetaDst {
                  old: Some(meta),
                  expire_at_ms: meta.expire_at_ms,
                },
                live,
                &mut mutation_li,
              )
              .await?;
          }
          self
            .finish_txn_with_hook(txn, mutation_li, &[key], hook)
            .await?;
          return Ok(false);
        }
        for idx in &idx_li {
          let (field, value) = &pair_li[*idx];
          if expire_now {
            if let Some(pos) = live
              .iter()
              .position(|item| item.field.as_slice() == field.as_slice())
            {
              live.remove(pos);
              changed = true;
            }
          } else if let Some(existing) = live
            .iter_mut()
            .find(|item| item.field.as_slice() == field.as_slice())
          {
            if !keep_ttl {
              existing.expire_at_ms = deadline;
            }
            existing.value = value.clone();
            changed = true;
          } else {
            live.push(HashField {
              expire_at_ms: if keep_ttl { 0 } else { deadline },
              field: field.clone(),
              value: value.clone(),
            });
            changed = true;
          }
        }
        if changed || live.is_empty() {
          self
            .hash_store(
              &txn,
              key,
              MetaDst {
                old: Some(meta),
                expire_at_ms: meta.expire_at_ms,
              },
              live,
              &mut mutation_li,
            )
            .await?;
        }
      }
      Some(meta) => {
        let ctx = HashViewCtx {
          txn: &txn,
          view: &view,
          key,
          meta,
          now,
        };
        let plan = HSetExPlan {
          field_cond: cfg.field_cond,
          keep_ttl,
          expire_now,
          deadline,
        };
        if !self
          .hsetex_external(&ctx, pair_li, &idx_li, plan, &mut mutation_li)
          .await?
        {
          self
            .finish_txn_with_hook(txn, mutation_li, &[key], hook)
            .await?;
          return Ok(false);
        }
      }
    }
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(true)
  }

  async fn hsetex_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    pair_li: &[KeyValue],
    idx_li: &[usize],
    plan: HSetExPlan,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<bool> {
    let HSetExPlan {
      field_cond,
      keep_ttl,
      expire_now,
      deadline,
    } = plan;
    let field_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let mut row_li = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &field_li)
      .await?;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut meta_delta = HashMetaDelta::default();
    for (pos, row) in row_li.iter_mut().enumerate() {
      if let Some((expire, _)) = row
        && !hash_live(*expire, ctx.now)
      {
        self.push_row_delete(ctx.meta.version, &field_li[pos], mutation_li);
        meta_delta.drop_deadline(*expire);
        *delta_by_slot
          .entry(counter_shard_of(&field_li[pos]))
          .or_insert(0) -= 1;
        *row = None;
      }
    }
    let cond_fail = match field_cond {
      HashFieldCond::None => false,
      HashFieldCond::Fnx => row_li.iter().any(Option::is_some),
      HashFieldCond::Fxx => row_li.iter().any(Option::is_none),
    };
    if cond_fail {
      if !delta_by_slot.is_empty() || !meta_delta.is_empty() {
        self
          .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
          .await?;
        self
          .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
          .await?;
      }
      return Ok(false);
    }
    for (position, idx) in idx_li.iter().enumerate() {
      let (field, value) = &pair_li[*idx];
      if expire_now {
        if let Some((old_expire, _)) = row_li[position].take() {
          self.push_row_delete(ctx.meta.version, field, mutation_li);
          if old_expire > 0 {
            meta_delta.drop_deadline(old_expire);
          } else {
            meta_delta.persist(-1);
          }
          *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
        }
      } else {
        match row_li[position].as_ref() {
          Some((old_expire, _)) => {
            let next_expire = if keep_ttl { *old_expire } else { deadline };
            if next_expire != *old_expire {
              if *old_expire > 0 {
                meta_delta.drop_deadline(*old_expire);
              } else {
                meta_delta.persist(-1);
              }
              if next_expire > 0 {
                meta_delta.add_deadline(next_expire);
              } else {
                meta_delta.persist(1);
              }
            }
            self.hash_put_row(ctx.meta.version, field, next_expire, value, mutation_li);
          }
          None => {
            let next_expire = if keep_ttl { 0 } else { deadline };
            if next_expire > 0 {
              meta_delta.add_deadline(next_expire);
            } else {
              meta_delta.persist(1);
            }
            *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
            self.hash_put_row(ctx.meta.version, field, next_expire, value, mutation_li);
          }
        }
      }
    }
    if !delta_by_slot.is_empty() || !meta_delta.is_empty() {
      self
        .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
        .await?;
      self
        .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
        .await?;
    }
    Ok(true)
  }
}
