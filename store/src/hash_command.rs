//! Valkey Hash commands over inline metadata and versioned external rows.
//!
//! Every mutation runs in one optimistic transaction that also reads the
//! metadata row, so a concurrent writer of the same container forces a
//! prewrite conflict instead of losing an update. Point reads use one snapshot
//! and only defer expired containers to the background GC drain, while the
//! full-container reads (`HGETALL`/`HKEYS`/`HVALS`) prune expired field rows
//! during their own sweep so a later write never has to revisit them.

use core::result::Result as CoreResult;

use anydb_kv::KvClient;
use ihash::{HashMap, HashSet};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  hash::{
    HashField, HashViewCtx, field_position, field_position_map, hash_inline_decode,
    hash_inline_has, hash_inline_live, hash_is_external, hash_is_inline, hash_live, hash_row_live,
    unique_field_li,
  },
  hash_meta::{HASH_FLAG_TTL, hash_has_deadline, hash_meta_decode},
  key::KeyValue,
  number::{format_float, normalize_zero, parse_f64, parse_i64},
  store::{View, pair_last_index_li},
  store_ctx::MetaDst,
};
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `HSET`: writes one or more field/value pairs and returns the new field count.
  pub async fn hset(&self, key: &[u8], pair_li: &[KeyValue]) -> Result<u64> {
    self.hset_with_hook(key, pair_li, &NoHook).await
  }

  /// `HSET` with a secondary-index hook running in the same transaction.
  pub async fn hset_with_hook<H, E>(
    &self,
    key: &[u8],
    pair_li: &[KeyValue],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let idx_li = pair_last_index_li(pair_li);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hash_load_view(&view, key, &mut mutation_li).await?;
    let now = self.now_ms(&view);
    let new_cnt = match &meta {
      None => {
        let field_li: Vec<HashField> = idx_li
          .iter()
          .map(|idx| HashField {
            expire_at_ms: 0,
            field: pair_li[*idx].0.clone(),
            value: pair_li[*idx].1.clone(),
          })
          .collect();
        let cnt = u64::try_from(field_li.len()).map_err(|_| Error::TooLarge)?;
        if !field_li.is_empty() {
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
        cnt
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut field_li, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        // Index the live fields by borrow so one add pass costs `O(N + M)`
        // instead of rescanning the payload for every requested field. The
        // updates are staged first and applied after the index is dropped, so
        // the borrowed keys never see the mutation of the payload.
        let mut pos: HashMap<&[u8], usize> =
          HashMap::with_capacity_and_hasher(field_li.len() + idx_li.len(), Default::default());
        for (slot, item) in field_li.iter().enumerate() {
          pos.insert(item.field.as_slice(), slot);
        }
        let mut update_li: Vec<(usize, &Vec<u8>)> = Vec::new();
        let mut new_li: Vec<HashField> = Vec::new();
        let mut cnt = 0_u64;
        for idx in &idx_li {
          let (field, value) = &pair_li[*idx];
          match pos.get(field.as_slice()).copied() {
            Some(slot) => update_li.push((slot, value)),
            None => {
              new_li.push(HashField {
                expire_at_ms: 0,
                field: field.clone(),
                value: value.clone(),
              });
              cnt += 1;
            }
          }
        }
        drop(pos);
        for (slot, value) in update_li {
          // `HSET` overwrites the value and clears any field-level TTL.
          let existing = &mut field_li[slot];
          existing.expire_at_ms = 0;
          existing.value = value.clone();
        }
        field_li.extend(new_li);
        self
          .hash_store(
            &txn,
            key,
            MetaDst {
              old: Some(meta),
              expire_at_ms: meta.expire_at_ms,
            },
            field_li,
            &mut mutation_li,
          )
          .await?;
        cnt
      }
      Some(meta) => {
        let ctx = HashViewCtx {
          txn: &txn,
          view: &view,
          key,
          meta,
          now,
        };
        self
          .hset_external(&ctx, pair_li, &idx_li, &mut mutation_li)
          .await?
      }
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(new_cnt)
  }

  /// `HGET`: reads one field value.
  pub async fn hget(&self, key: &[u8], field: &[u8]) -> Result<Option<Vec<u8>>> {
    let view = self.point_view().await?;
    let (meta, expired_li) = self.hash_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(None);
    };
    // A checked point read reuses its cached snapshot, so the snapshot clock
    // may lag behind the real deadline even after the metadata loader refreshed
    // it. Field expiries must be judged against a fresh clock, never the cached
    // snapshot of a read-only connection.
    let now = if hash_has_deadline(&meta)? {
      self.expiry_now_ms(&view, true).await?
    } else {
      self.now_ms(&view)
    };
    let out = if hash_is_inline(&meta) {
      let (field_li, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
      field_li
        .iter()
        .find(|item| item.field.as_slice() == field)
        .map(|item| item.value.clone())
    } else {
      let row = self
        .hash_field_row_li(&view, meta.version, &[field.to_vec()])
        .await?
        .into_iter()
        .next()
        .flatten();
      match row {
        Some((expire, value)) if hash_live(expire, now) => Some(value),
        _ => None,
      }
    };
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// `HMGET`: reads several field values, preserving request order.
  pub async fn hmget(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.hash_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(vec![None; field_li.len()]);
    };
    let now = self.now_ms(&view);
    let mut out = Vec::with_capacity(field_li.len());
    if hash_is_inline(&meta) {
      let (live, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
      // One borrowed dictionary replaces the linear rescan per requested field,
      // so the read costs `O(N + M)` for any batch size.
      let value_by_field: HashMap<&[u8], Vec<u8>> = live
        .iter()
        .map(|item| (item.field.as_slice(), item.value.clone()))
        .collect();
      for field in field_li {
        out.push(value_by_field.get(field.as_slice()).cloned());
      }
    } else {
      let unique_li = unique_field_li(field_li);
      let row_li = self
        .hash_field_row_li(&view, meta.version, &unique_li)
        .await?;
      let mut value_li: Vec<Option<Vec<u8>>> = Vec::with_capacity(row_li.len());
      for row in row_li {
        value_li.push(match row {
          Some((expire, value)) if hash_live(expire, now) => Some(value),
          _ => None,
        });
      }
      let position_map = field_position_map(&unique_li);
      for field in field_li {
        let idx = field_position(&position_map, field)?;
        out.push(value_li.get(idx).cloned().flatten());
      }
    }
    self.defer_expired(expired_li);
    Ok(out)
  }

  /// `HSETNX`: writes one field only when it does not exist.
  pub async fn hsetnx(&self, key: &[u8], field: &[u8], value: &[u8]) -> Result<bool> {
    self.hsetnx_with_hook(key, field, value, &NoHook).await
  }

  /// `HSETNX` with a secondary-index hook running in the same transaction.
  pub async fn hsetnx_with_hook<H, E>(
    &self,
    key: &[u8],
    field: &[u8],
    value: &[u8],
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
    let now = self.now_ms(&view);
    let applied = match &meta {
      None => {
        let field_li = vec![HashField {
          expire_at_ms: 0,
          field: field.to_vec(),
          value: value.to_vec(),
        }];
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
        true
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut live, changed) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        if live.iter().any(|item| item.field.as_slice() == field) {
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
          false
        } else {
          live.push(HashField {
            expire_at_ms: 0,
            field: field.to_vec(),
            value: value.to_vec(),
          });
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
          true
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
        self
          .hsetnx_external(&ctx, field, value, &mut mutation_li)
          .await?
      }
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(applied)
  }

  /// `HDEL`: removes fields and drops the container once nothing is left.
  pub async fn hdel(&self, key: &[u8], field_li: &[Vec<u8>]) -> Result<u64> {
    self.hdel_with_hook(key, field_li, &NoHook).await
  }

  /// `HDEL` with a secondary-index hook running in the same transaction.
  pub async fn hdel_with_hook<H, E>(
    &self,
    key: &[u8],
    field_li: &[Vec<u8>],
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
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      return self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await
        .map(|()| 0)
        .map_err(E::from);
    };
    let now = self.now_ms(&view);
    let mut requested: HashSet<&[u8]> = HashSet::default();
    for field in field_li {
      requested.insert(field.as_slice());
    }
    let ctx = HashViewCtx {
      txn: &txn,
      view: &view,
      key,
      meta: &meta,
      now,
    };
    let cnt = if hash_is_inline(&meta) {
      self.hdel_inline(&ctx, &requested, &mut mutation_li).await?
    } else {
      self
        .hdel_external(&ctx, &requested, &mut mutation_li)
        .await?
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(cnt)
  }

  /// `HINCRBY`: adds a signed integer to one field.
  pub async fn hincrby(&self, key: &[u8], field: &[u8], delta: i64) -> Result<i64> {
    self.hincrby_with_hook(key, field, delta, &NoHook).await
  }

  /// `HINCRBY` with a secondary-index hook running in the same transaction.
  pub async fn hincrby_with_hook<H, E>(
    &self,
    key: &[u8],
    field: &[u8],
    delta: i64,
    hook: &H,
  ) -> CoreResult<i64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hash_load_view(&view, key, &mut mutation_li).await?;
    let now = self.now_ms(&view);
    let next = match &meta {
      None => {
        let field_li = vec![HashField {
          expire_at_ms: 0,
          field: field.to_vec(),
          value: delta.to_string().into_bytes(),
        }];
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
        delta
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut live, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        let next = match live.iter_mut().find(|item| item.field.as_slice() == field) {
          Some(item) => {
            let next = parse_i64(&item.value)?
              .checked_add(delta)
              .ok_or(Error::Overflow)?;
            item.value = next.to_string().into_bytes();
            next
          }
          None => {
            live.push(HashField {
              expire_at_ms: 0,
              field: field.to_vec(),
              value: delta.to_string().into_bytes(),
            });
            delta
          }
        };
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
        next
      }
      Some(meta) => {
        let ctx = HashViewCtx {
          txn: &txn,
          view: &view,
          key,
          meta,
          now,
        };
        self
          .hincr_external(&ctx, field, delta, &mut mutation_li)
          .await?
      }
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(next)
  }

  /// `HINCRBYFLOAT`: adds a finite float to one field.
  pub async fn hincrbyfloat(&self, key: &[u8], field: &[u8], delta: f64) -> Result<f64> {
    self
      .hincrbyfloat_with_hook(key, field, delta, &NoHook)
      .await
  }

  /// `HINCRBYFLOAT` with a secondary-index hook running in the same transaction.
  pub async fn hincrbyfloat_with_hook<H, E>(
    &self,
    key: &[u8],
    field: &[u8],
    delta: f64,
    hook: &H,
  ) -> CoreResult<f64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if !delta.is_finite() {
      return Err(Error::BadFloat.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.hash_load_view(&view, key, &mut mutation_li).await?;
    let now = self.now_ms(&view);
    let next = match &meta {
      None => {
        let field_li = vec![HashField {
          expire_at_ms: 0,
          field: field.to_vec(),
          value: format_float(delta).into_bytes(),
        }];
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
        delta
      }
      Some(meta) if hash_is_inline(meta) => {
        let (mut live, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
        let next = match live.iter_mut().find(|item| item.field.as_slice() == field) {
          Some(item) => {
            let next = parse_f64(&item.value)? + delta;
            if !next.is_finite() {
              return Err(Error::Overflow.into());
            }
            item.value = format_float(next).into_bytes();
            next
          }
          None => {
            live.push(HashField {
              expire_at_ms: 0,
              field: field.to_vec(),
              value: format_float(delta).into_bytes(),
            });
            delta
          }
        };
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
        next
      }
      Some(meta) => {
        let ctx = HashViewCtx {
          txn: &txn,
          view: &view,
          key,
          meta,
          now,
        };
        self
          .hincr_float_external(&ctx, field, delta, &mut mutation_li)
          .await?
      }
    };
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(normalize_zero(next))
  }

  /// `HEXISTS`: whether one field is live.
  ///
  /// Only the eight-byte deadline prefix of the field row is examined, so the
  /// value bytes are never copied.
  pub async fn hexists(&self, key: &[u8], field: &[u8]) -> Result<bool> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.hash_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(false);
    };
    let now = self.now_ms(&view);
    let found = if hash_is_inline(&meta) {
      hash_inline_has(&meta, field, now)?
    } else {
      let raw_li = self
        .view_get_li(&view, vec![self.hash_field_key_of(meta.version, field)])
        .await?;
      raw_li
        .first()
        .and_then(Option::as_ref)
        .is_some_and(|raw| hash_row_live(raw, now))
    };
    self.defer_expired(expired_li);
    Ok(found)
  }

  /// `HLEN`: number of live fields.
  pub async fn hlen(&self, key: &[u8]) -> Result<u64> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.hash_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(0);
    };
    let now = self.now_ms(&view);
    let cnt = self.hlen_view(&view, &meta, now).await?;
    self.defer_expired(expired_li);
    Ok(cnt)
  }

  /// `HLEN` over metadata already loaded from `view`.
  pub(crate) async fn hlen_view(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    now: u64,
  ) -> Result<u64> {
    if meta.kind != ValkeyType::Hash {
      return Err(Error::WrongType);
    }
    let cnt = if hash_is_inline(meta) {
      let (live, _) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
      u64::try_from(live.len()).map_err(|_| Error::TooLarge)?
    } else if hash_is_external(meta) {
      let record = hash_meta_decode(meta)?;
      let total = self.counter_total(view, meta).await?;
      // A sharded hash without TTL flags, a persistent count that covers every
      // stored row, or a smallest deadline still in the future proves that no
      // field expired: the answer is O(1).
      if record.min_exptime.get() == 0
        || (meta.len_mode != 0 && record.flag & HASH_FLAG_TTL == 0)
        || record.persist_cnt.get() >= total
        || record.min_exptime.get() > now
      {
        total
      } else if record.max_exptime.get() != 0 && record.max_exptime.get() <= now {
        // Every stored deadline already passed, so only the persistent fields
        // remain without reading a single expiry count shard.
        record.persist_cnt.get().min(total)
      } else {
        let expired = self.hash_expired_cnt(view, meta.version, now).await?;
        total.saturating_sub(expired)
      }
    } else {
      return Err(Error::CorruptMeta);
    };
    Ok(cnt)
  }

  /// `HKEYS`: every live field name.
  pub async fn hkeys(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
    let live = self.hash_read_live(key).await?;
    Ok(live.into_iter().map(|field| field.field).collect())
  }

  /// `HVALS`: every live field value.
  pub async fn hvals(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
    let live = self.hash_read_live(key).await?;
    Ok(live.into_iter().map(|field| field.value).collect())
  }

  /// `HGETALL`: every live field/value pair.
  pub async fn hgetall(&self, key: &[u8]) -> Result<Vec<KeyValue>> {
    let live = self.hash_read_live(key).await?;
    Ok(
      live
        .into_iter()
        .map(|field| (field.field, field.value))
        .collect(),
    )
  }

  /// Reads every live field of one hash and lazily prunes expired rows.
  ///
  /// `HGETALL`/`HKEYS`/`HVALS` already sweep the whole container, so removing
  /// the expired rows costs no extra scan. The cleanup runs inside one
  /// transaction: a sharded external hash pins its metadata row with a shared
  /// lock, and an inline hash rewrites its payload only when a field expired.
  async fn hash_read_live(&self, key: &[u8]) -> Result<Vec<HashField>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.hash_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let now = self.now_ms(&view);
    let live = if hash_is_inline(&meta) {
      let (live, changed) = hash_inline_live(hash_inline_decode(&meta.ext_header)?, now);
      if changed || live.is_empty() {
        self
          .hash_store(
            &txn,
            key,
            MetaDst {
              old: Some(&meta),
              expire_at_ms: meta.expire_at_ms,
            },
            live.clone(),
            &mut mutation_li,
          )
          .await?;
      }
      live
    } else {
      let scan = self
        .hash_live_scan(&view, &meta, now, &mut mutation_li)
        .await?;
      if scan.changed {
        self
          .counter_apply(&view, key, &meta, &scan.delta_by_slot, &mut mutation_li)
          .await?;
        self
          .hash_meta_finish(&view, key, &meta, &scan.meta_delta, &mut mutation_li)
          .await?;
      }
      scan.field_li
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(live)
  }
}
