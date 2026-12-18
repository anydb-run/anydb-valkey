//! External Hash mutation helpers shared by the Hash command family.

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashSet};

use crate::{
  Error, Result, ValkeyStore,
  hash::{HashViewCtx, hash_inline_decode, hash_inline_live, hash_live},
  hash_meta::HashMetaDelta,
  key::{KeyValue, counter_shard_of},
  number::{format_float, normalize_zero, parse_f64, parse_i64},
  store_ctx::MetaDst,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  pub(crate) async fn hset_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    pair_li: &[KeyValue],
    idx_li: &[usize],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if idx_li.is_empty() {
      return Ok(0);
    }
    let field_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let row_li = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &field_li)
      .await?;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut meta_delta = HashMetaDelta::default();
    let mut cnt = 0_u64;
    for (position, idx) in idx_li.iter().enumerate() {
      let (field, value) = &pair_li[*idx];
      match row_li.get(position).and_then(Option::as_ref) {
        Some((expire, _)) => {
          // `HSET` overwrites the value and clears any field-level TTL.
          if *expire > 0 {
            meta_delta.drop_deadline(*expire);
            meta_delta.persist(1);
          }
          self.hash_put_row(ctx.meta.version, field, 0, value, mutation_li);
          if !hash_live(*expire, ctx.now) {
            cnt += 1;
          }
        }
        None => {
          self.hash_put_row(ctx.meta.version, field, 0, value, mutation_li);
          meta_delta.persist(1);
          *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
          cnt += 1;
        }
      }
    }
    self
      .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
      .await?;
    self
      .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
      .await?;
    Ok(cnt)
  }

  pub(crate) async fn hsetnx_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field: &[u8],
    value: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<bool> {
    let row = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &[field.to_vec()])
      .await?
      .into_iter()
      .next()
      .flatten();
    let mut meta_delta = HashMetaDelta::default();
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let applied = match row {
      Some((expire, _)) if hash_live(expire, ctx.now) => return Ok(false),
      Some((expire, _)) => {
        if expire > 0 {
          meta_delta.drop_deadline(expire);
        }
        self.hash_put_row(ctx.meta.version, field, 0, value, mutation_li);
        meta_delta.persist(1);
        true
      }
      None => {
        self.hash_put_row(ctx.meta.version, field, 0, value, mutation_li);
        meta_delta.persist(1);
        *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
        true
      }
    };
    self
      .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
      .await?;
    self
      .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
      .await?;
    Ok(applied)
  }

  pub(crate) async fn hdel_inline(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    requested: &HashSet<&[u8]>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let (mut live, changed) = hash_inline_live(hash_inline_decode(&ctx.meta.ext_header)?, ctx.now);
    let total = live.len();
    live.retain(|field| !requested.contains(field.field.as_slice()));
    let cnt = u64::try_from(total - live.len()).map_err(|_| Error::TooLarge)?;
    if cnt > 0 || changed {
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
    Ok(cnt)
  }

  /// Deletes only the requested field rows, never sweeping the whole hash.
  ///
  /// Rows whose deadline already passed are removed as well, but only live
  /// fields count toward the reply; every removed row also removes its deadline
  /// from the expiry count tree and decrements the owning counter shard.
  pub(crate) async fn hdel_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    requested: &HashSet<&[u8]>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    let field_li: Vec<Vec<u8>> = requested.iter().map(|field| field.to_vec()).collect();
    let row_li = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &field_li)
      .await?;
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let mut meta_delta = HashMetaDelta::default();
    let mut cnt = 0_u64;
    for (field, row) in field_li.iter().zip(row_li) {
      let Some((expire, _)) = row else {
        continue;
      };
      self.push_row_delete(ctx.meta.version, field, mutation_li);
      if expire > 0 {
        meta_delta.drop_deadline(expire);
      } else {
        meta_delta.persist(-1);
      }
      *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) -= 1;
      if hash_live(expire, ctx.now) {
        cnt += 1;
      }
    }
    if delta_by_slot.is_empty() && meta_delta.is_empty() {
      return Ok(0);
    }
    self
      .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
      .await?;
    self
      .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
      .await?;
    Ok(cnt)
  }

  pub(crate) async fn hincr_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field: &[u8],
    delta: i64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<i64> {
    let row = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &[field.to_vec()])
      .await?
      .into_iter()
      .next()
      .flatten();
    let mut meta_delta = HashMetaDelta::default();
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let (next, deadline) = match row {
      Some((expire, value)) if hash_live(expire, ctx.now) => (
        parse_i64(&value)?
          .checked_add(delta)
          .ok_or(Error::Overflow)?,
        expire,
      ),
      Some((expire, _)) => {
        if expire > 0 {
          meta_delta.drop_deadline(expire);
        }
        meta_delta.persist(1);
        (delta, 0)
      }
      None => {
        meta_delta.persist(1);
        *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
        (delta, 0)
      }
    };
    self.hash_put_row(
      ctx.meta.version,
      field,
      deadline,
      next.to_string().as_bytes(),
      mutation_li,
    );
    self
      .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
      .await?;
    self
      .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
      .await?;
    Ok(next)
  }

  pub(crate) async fn hincr_float_external(
    &self,
    ctx: &HashViewCtx<'_, '_, B>,
    field: &[u8],
    delta: f64,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<f64> {
    let row = self
      .hash_field_row_li(ctx.view, ctx.meta.version, &[field.to_vec()])
      .await?
      .into_iter()
      .next()
      .flatten();
    let mut meta_delta = HashMetaDelta::default();
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::default();
    let (next, deadline) = match row {
      Some((expire, value)) if hash_live(expire, ctx.now) => {
        let next = parse_f64(&value)? + delta;
        if !next.is_finite() {
          return Err(Error::Overflow);
        }
        (next, expire)
      }
      Some((expire, _)) => {
        if expire > 0 {
          meta_delta.drop_deadline(expire);
        }
        meta_delta.persist(1);
        (delta, 0)
      }
      None => {
        meta_delta.persist(1);
        *delta_by_slot.entry(counter_shard_of(field)).or_insert(0) += 1;
        (delta, 0)
      }
    };
    self.hash_put_row(
      ctx.meta.version,
      field,
      deadline,
      format_float(next).as_bytes(),
      mutation_li,
    );
    self
      .counter_apply(ctx.view, ctx.key, ctx.meta, &delta_by_slot, mutation_li)
      .await?;
    self
      .hash_meta_finish(ctx.view, ctx.key, ctx.meta, &meta_delta, mutation_li)
      .await?;
    Ok(normalize_zero(next))
  }
}
