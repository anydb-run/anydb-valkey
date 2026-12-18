//! Valkey 9 field-level TTL commands.
//!
//! Every field row stores its absolute deadline in milliseconds. The setter
//! family returns one status per requested field using the Valkey 9 codes:
//! `-2` for a missing key or field, `0` when the condition rejected the write,
//! `1` when the deadline was stored and `2` when the field was deleted because
//! the deadline was already in the past.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry};
use ihash::HashMap;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyStore,
  hash::{
    FieldExpireCond, HashViewCtx, field_position, field_position_map, hash_inline_decode,
    hash_inline_live, hash_is_inline, hash_live, unique_field_li,
  },
  hash_meta::HashMetaDelta,
  key::counter_shard_of,
  store::View,
};

/// Relative or absolute field deadline request.
#[derive(Debug, Clone, Copy)]
struct ExpireSpec {
  /// Raw command amount.
  amount: i64,
  /// Milliseconds per command unit.
  unit_ms: u64,
  /// Whether `amount` is relative to the view clock.
  relative: bool,
}

/// One field deadline edit with its condition.
#[derive(Debug, Clone, Copy)]
struct ExpireEdit {
  /// Absolute deadline in Unix milliseconds.
  deadline: u64,
  /// Condition guarding the write.
  cond: FieldExpireCond,
}

/// TTL read shape selected by the four read commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HashTtlKind {
  /// Remaining whole seconds.
  RemainingSec,
  /// Remaining milliseconds.
  RemainingMs,
  /// Absolute Unix seconds.
  AbsSec,
  /// Absolute Unix milliseconds.
  AbsMs,
}

use crate::store_ctx::MetaDst;
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `HEXPIRE`: sets a relative TTL in seconds on one or more fields.
  pub async fn hexpire(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    second: i64,
    cond: FieldExpireCond,
  ) -> Result<Vec<i64>> {
    self
      .hexpire_with_hook(key, field_li, second, cond, &NoHook)
      .await
  }

  /// `HEXPIRE` with a secondary-index hook running in the same transaction.
  pub async fn hexpire_with_hook<H, E>(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    second: i64,
    cond: FieldExpireCond,
    hook: &H,
  ) -> CoreResult<Vec<i64>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .hash_expire_apply(
        key,
        field_li,
        ExpireSpec {
          amount: second,
          unit_ms: 1_000,
          relative: true,
        },
        cond,
        hook,
      )
      .await
  }

  /// `HPEXPIRE`: sets a relative TTL in milliseconds on one or more fields.
  pub async fn hpexpire(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    milli: i64,
    cond: FieldExpireCond,
  ) -> Result<Vec<i64>> {
    self
      .hpexpire_with_hook(key, field_li, milli, cond, &NoHook)
      .await
  }

  /// `HPEXPIRE` with a secondary-index hook running in the same transaction.
  pub async fn hpexpire_with_hook<H, E>(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    milli: i64,
    cond: FieldExpireCond,
    hook: &H,
  ) -> CoreResult<Vec<i64>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .hash_expire_apply(
        key,
        field_li,
        ExpireSpec {
          amount: milli,
          unit_ms: 1,
          relative: true,
        },
        cond,
        hook,
      )
      .await
  }

  /// `HEXPIREAT`: sets an absolute Unix-seconds deadline.
  pub async fn hexpire_at(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    second: i64,
    cond: FieldExpireCond,
  ) -> Result<Vec<i64>> {
    self
      .hexpire_at_with_hook(key, field_li, second, cond, &NoHook)
      .await
  }

  /// `HEXPIREAT` with a secondary-index hook running in the same transaction.
  pub async fn hexpire_at_with_hook<H, E>(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    second: i64,
    cond: FieldExpireCond,
    hook: &H,
  ) -> CoreResult<Vec<i64>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .hash_expire_apply(
        key,
        field_li,
        ExpireSpec {
          amount: second,
          unit_ms: 1_000,
          relative: false,
        },
        cond,
        hook,
      )
      .await
  }

  /// `HPEXPIREAT`: sets an absolute Unix-millisecond deadline.
  pub async fn hpexpire_at(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    milli: i64,
    cond: FieldExpireCond,
  ) -> Result<Vec<i64>> {
    self
      .hpexpire_at_with_hook(key, field_li, milli, cond, &NoHook)
      .await
  }

  /// `HPEXPIREAT` with a secondary-index hook running in the same transaction.
  pub async fn hpexpire_at_with_hook<H, E>(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    milli: i64,
    cond: FieldExpireCond,
    hook: &H,
  ) -> CoreResult<Vec<i64>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .hash_expire_apply(
        key,
        field_li,
        ExpireSpec {
          amount: milli,
          unit_ms: 1,
          relative: false,
        },
        cond,
        hook,
      )
      .await
  }

  /// `HTTL`: remaining seconds per field.
  pub async fn httl(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<Vec<i64>> {
    self
      .hash_ttl_query(key, field_li, HashTtlKind::RemainingSec)
      .await
  }

  /// `HPTTL`: remaining milliseconds per field.
  pub async fn hpttl(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<Vec<i64>> {
    self
      .hash_ttl_query(key, field_li, HashTtlKind::RemainingMs)
      .await
  }

  /// `HEXPIRETIME`: absolute Unix-seconds deadline per field.
  pub async fn hexpiretime(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<Vec<i64>> {
    self
      .hash_ttl_query(key, field_li, HashTtlKind::AbsSec)
      .await
  }

  /// `HPEXPIRETIME`: absolute Unix-millisecond deadline per field.
  pub async fn hpexpiretime(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<Vec<i64>> {
    self.hash_ttl_query(key, field_li, HashTtlKind::AbsMs).await
  }

  /// `HPERSIST`: removes the TTL of one or more fields.
  pub async fn hpersist(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<Vec<i64>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(vec![-2; field_li.len()]);
    };
    let now = self.now_ms(&view);
    let ctx = HashViewCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
      now,
    };
    let status_li = if hash_is_inline(&meta) {
      self
        .hpersist_inline(&ctx, field_li, &mut mutation_li)
        .await?
    } else {
      self
        .hpersist_external(&ctx, field_li, &mut mutation_li)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(status_li)
  }

  async fn hash_expire_apply<H, E>(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    spec: ExpireSpec,
    cond: FieldExpireCond,
    hook: &H,
  ) -> CoreResult<Vec<i64>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    let deadline = if spec.relative {
      expire_relative(spec.amount, spec.unit_ms, now)?
    } else {
      expire_absolute(spec.amount, spec.unit_ms)?
    };
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(vec![-2; field_li.len()]);
    };
    let ctx = HashViewCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
      now,
    };
    let status_li = if hash_is_inline(&meta) {
      self
        .hash_expire_inline(
          &ctx,
          field_li,
          ExpireEdit { deadline, cond },
          &mut mutation_li,
        )
        .await?
    } else {
      self
        .hash_expire_external(&ctx, field_li, deadline, cond, &mut mutation_li)
        .await?
    };
    // Only an immediately deleted field changes the indexed document; storing
    // a future deadline rewrites the field rows without touching the index.
    if status_li.contains(&2) {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
    } else {
      self.finish_txn(txn, mutation_li).await?;
    }
    Ok(status_li)
  }

  async fn hash_expire_inline(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field_li: &[Vec<u8>],
    edit: ExpireEdit,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<i64>> {
    let (mut live, mut changed) =
      hash_inline_live(hash_inline_decode(&ctx.meta.ext_header)?, ctx.now);
    let mut status_li = Vec::with_capacity(field_li.len());
    for field in field_li {
      let Some(idx) = live
        .iter()
        .position(|item| item.field.as_slice() == field.as_slice())
      else {
        status_li.push(-2);
        continue;
      };
      let current = live[idx].expire_at_ms;
      if !expire_accept(edit.cond, current, edit.deadline) {
        status_li.push(0);
        continue;
      }
      if edit.deadline == 0 || edit.deadline <= ctx.now {
        live.remove(idx);
        changed = true;
        status_li.push(2);
      } else {
        live[idx].expire_at_ms = edit.deadline;
        changed = true;
        status_li.push(1);
      }
    }
    if changed || live.is_empty() {
      self
        .hash_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          live,
          mutation_li,
        )
        .await?;
    }
    Ok(status_li)
  }

  async fn hash_expire_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field_li: &[Vec<u8>],
    deadline: u64,
    cond: FieldExpireCond,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<i64>> {
    let unique_li = unique_field_li(field_li);
    let position_map = field_position_map(&unique_li);
    let mut row_li = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &unique_li)
      .await?;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut meta_delta = HashMetaDelta::default();
    for (idx, row) in row_li.iter_mut().enumerate() {
      if let Some((expire, _)) = row
        && !hash_live(*expire, ctx.now)
      {
        self.push_row_delete(ctx.meta.version, &unique_li[idx], mutation_li);
        meta_delta.drop_deadline(*expire);
        *delta_by_slot
          .entry(counter_shard_of(&unique_li[idx]))
          .or_insert(0) -= 1;
        *row = None;
      }
    }
    let mut dirty_li = vec![false; unique_li.len()];
    let mut status_li = Vec::with_capacity(field_li.len());
    let mut changed = !meta_delta.is_empty();
    for field in field_li {
      let idx = field_position(&position_map, field)?;
      let Some((current, _)) = row_li[idx].as_ref() else {
        status_li.push(-2);
        continue;
      };
      let current = *current;
      if !expire_accept(cond, current, deadline) {
        status_li.push(0);
        continue;
      }
      if deadline == 0 || deadline <= ctx.now {
        self.push_row_delete(ctx.meta.version, field, mutation_li);
        if current > 0 {
          meta_delta.drop_deadline(current);
        } else {
          meta_delta.persist(-1);
        }
        *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
        row_li[idx] = None;
        status_li.push(2);
        changed = true;
      } else {
        if current != deadline {
          if current > 0 {
            meta_delta.drop_deadline(current);
          } else {
            meta_delta.persist(-1);
          }
          meta_delta.add_deadline(deadline);
        }
        if let Some(slot) = row_li[idx].as_mut() {
          slot.0 = deadline;
        }
        dirty_li[idx] = true;
        changed = true;
        status_li.push(1);
      }
    }
    for (idx, row) in row_li.iter().enumerate() {
      if !dirty_li[idx] {
        continue;
      }
      if let Some((expire, value)) = row {
        self.hash_put_row(
          ctx.meta.version,
          &unique_li[idx],
          *expire,
          value,
          mutation_li,
        );
      }
    }
    if !delta_by_slot.is_empty() || changed {
      self
        .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
        .await?;
      self
        .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
        .await?;
    }
    Ok(status_li)
  }

  async fn hash_ttl_query(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
    kind: HashTtlKind,
  ) -> Result<Vec<i64>> {
    // The four field-TTL reads run on one standalone leader snapshot and stage
    // no mutation at all: pinning a hot sharded hash under the exclusive
    // `share_meta` lock serialized every concurrent sub-row write behind a
    // read, and the lazy cleanup the lock used to protect is already owned by
    // the write paths and the background drain. Rows whose deadline passed
    // answer `-2` and keep their cleanup for the next write or drain.
    let view = self.snapshot_view().await?;
    let (meta, _expired) = self.hash_load_read(&view, key).await?;
    let Some(meta) = meta else {
      return Ok(vec![-2; field_li.len()]);
    };
    let now = self.now_ms(&view);
    if hash_is_inline(&meta) {
      let (live, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
      let mut status_li = Vec::with_capacity(field_li.len());
      for field in field_li {
        let value = live
          .iter()
          .find(|item| item.field.as_slice() == field.as_slice())
          .map_or(-2, |item| ttl_value(kind, item.expire_at_ms, now));
        status_li.push(value);
      }
      Ok(status_li)
    } else {
      let unique_li = unique_field_li(field_li);
      let position_map = field_position_map(&unique_li);
      let row_li = self
        .hash_field_row_li(&view, meta.version, &unique_li)
        .await?;
      let value_li: Vec<i64> = row_li
        .iter()
        .map(|row| match row {
          Some((expire, _)) if hash_live(*expire, now) => ttl_value(kind, *expire, now),
          _ => -2,
        })
        .collect();
      let mut status_li = Vec::with_capacity(field_li.len());
      for field in field_li {
        let idx = field_position(&position_map, field)?;
        status_li.push(value_li[idx]);
      }
      Ok(status_li)
    }
  }

  async fn hpersist_inline(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<i64>> {
    let (mut live, mut changed) =
      hash_inline_live(hash_inline_decode(&ctx.meta.ext_header)?, ctx.now);
    let mut status_li = Vec::with_capacity(field_li.len());
    for field in field_li {
      let Some(idx) = live
        .iter()
        .position(|item| item.field.as_slice() == field.as_slice())
      else {
        status_li.push(-2);
        continue;
      };
      if live[idx].expire_at_ms == 0 {
        status_li.push(-1);
      } else {
        live[idx].expire_at_ms = 0;
        changed = true;
        status_li.push(1);
      }
    }
    if changed {
      self
        .hash_store(
          ctx.txn,
          ctx.key,
          MetaDst {
            old: Some(ctx.meta),
            expire_at_ms: ctx.meta.expire_at_ms,
          },
          live,
          mutation_li,
        )
        .await?;
    }
    Ok(status_li)
  }

  async fn hpersist_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<i64>> {
    let unique_li = unique_field_li(field_li);
    let position_map = field_position_map(&unique_li);
    let mut row_li = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &unique_li)
      .await?;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut meta_delta = HashMetaDelta::default();
    let mut dirty_li = vec![false; unique_li.len()];
    let mut status_li = Vec::with_capacity(field_li.len());
    for field in field_li {
      let idx = field_position(&position_map, field)?;
      let Some(current) = row_li[idx].as_ref().map(|(expire, _)| *expire) else {
        status_li.push(-2);
        continue;
      };
      if !hash_live(current, ctx.now) {
        self.push_row_delete(ctx.meta.version, field, mutation_li);
        meta_delta.drop_deadline(current);
        *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
        row_li[idx] = None;
        status_li.push(-2);
      } else if current == 0 {
        status_li.push(-1);
      } else {
        meta_delta.drop_deadline(current);
        meta_delta.persist(1);
        if let Some(slot) = row_li[idx].as_mut() {
          slot.0 = 0;
        }
        dirty_li[idx] = true;
        status_li.push(1);
      }
    }
    for (idx, row) in row_li.iter().enumerate() {
      if !dirty_li[idx] {
        continue;
      }
      if let Some((expire, value)) = row {
        self.hash_put_row(
          ctx.meta.version,
          &unique_li[idx],
          *expire,
          value,
          mutation_li,
        );
      }
    }
    if !delta_by_slot.is_empty() || dirty_li.iter().any(|dirty| *dirty) {
      self
        .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
        .await?;
      self
        .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
        .await?;
    }
    Ok(status_li)
  }
}

fn expire_relative(amount: i64, unit_ms: u64, now: u64) -> Result<u64> {
  if amount <= 0 {
    return Ok(0);
  }
  let delta = u64::try_from(amount)
    .map_err(|_| Error::Overflow)?
    .checked_mul(unit_ms)
    .ok_or(Error::Overflow)?;
  now.checked_add(delta).ok_or(Error::Overflow)
}

fn expire_absolute(amount: i64, unit_ms: u64) -> Result<u64> {
  if amount <= 0 {
    return Ok(0);
  }
  u64::try_from(amount)
    .map_err(|_| Error::Overflow)?
    .checked_mul(unit_ms)
    .ok_or(Error::Overflow)
}

fn expire_accept(cond: FieldExpireCond, current: u64, deadline: u64) -> bool {
  match cond {
    FieldExpireCond::Always => true,
    FieldExpireCond::Nx => current == 0,
    FieldExpireCond::Xx => current != 0,
    FieldExpireCond::Gt => current != 0 && deadline > current,
    FieldExpireCond::Lt => current == 0 || deadline < current,
  }
}

fn ttl_value(kind: HashTtlKind, expire_at_ms: u64, now: u64) -> i64 {
  if expire_at_ms == 0 {
    return -1;
  }
  match kind {
    HashTtlKind::RemainingSec => {
      let remaining = expire_at_ms.saturating_sub(now);
      i64::try_from(remaining.saturating_add(500) / 1_000).unwrap_or(i64::MAX)
    }
    HashTtlKind::RemainingMs => i64::try_from(expire_at_ms.saturating_sub(now)).unwrap_or(i64::MAX),
    HashTtlKind::AbsSec => {
      i64::try_from(expire_at_ms.saturating_add(500) / 1_000).unwrap_or(i64::MAX)
    }
    HashTtlKind::AbsMs => i64::try_from(expire_at_ms).unwrap_or(i64::MAX),
  }
}
