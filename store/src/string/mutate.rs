//! String mutation commands over optimistic transactions and chunk rows.

use core::result::Result as CoreResult;

use anydb_kv::KvClient;

use super::{GetExOpt, SetCfg, SetOutcome};
use crate::{
  Error, NoHook, Result, TxnHook, ValkeyStore, ValkeyType,
  key::{KeyValue, STRING_MAX_BYTES},
  number::{format_float, normalize_zero, parse_f64},
  store::{View, WriteOpt, pair_last_index_li},
  store_ctx::VersionSeq,
  string_chunk::{SpanWrite, write_span},
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `GETDEL`: reads and deletes one string in a single transaction.
  ///
  /// A missing key returns `None` without a write. A non-string container is a
  /// `WRONGTYPE` failure and stays untouched.
  pub async fn get_del(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
    self.get_del_with_hook(key, &NoHook).await
  }

  /// `GETDEL` with a secondary-index hook running in the same transaction.
  pub async fn get_del_with_hook<H, E>(
    &self,
    key: &[u8],
    hook: &H,
  ) -> CoreResult<Option<Vec<u8>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(meta) = meta_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(None);
    };
    if meta.kind != ValkeyType::String {
      return Err(Error::WrongType.into());
    }
    let value = self.read_value_view(&view, &meta).await?;
    self.push_drop(key, &meta, &mut mutation_li).await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(Some(value))
  }

  /// `GETEX`: reads one string and applies an optional TTL change atomically.
  ///
  /// Every `EX`/`PX`/`EXAT`/`PXAT` argument must be strictly positive; a
  /// non-positive value is a protocol error and never deletes the key. An
  /// absolute deadline already in the past expires the key after returning
  /// its value, matching the Valkey semantics.
  pub async fn get_ex(&self, key: &[u8], expire: GetExOpt) -> Result<Option<Vec<u8>>> {
    self.get_ex_with_hook(key, expire, &NoHook).await
  }

  /// `GETEX` with a secondary-index hook running in the same transaction.
  pub async fn get_ex_with_hook<H, E>(
    &self,
    key: &[u8],
    expire: GetExOpt,
    hook: &H,
  ) -> CoreResult<Option<Vec<u8>>, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    let deadline = expire.deadline(now)?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(mut meta) = meta_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(None);
    };
    if meta.kind != ValkeyType::String {
      return Err(Error::WrongType.into());
    }
    let value = self.read_value_view(&view, &meta).await?;
    if let Some(deadline) = deadline {
      if deadline != 0 && deadline <= now {
        self.push_drop(key, &meta, &mut mutation_li).await?;
      } else {
        meta.expire_at_ms = deadline;
        self.push_meta(key, &meta, &mut mutation_li)?;
      }
    }
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(Some(value))
  }

  /// `SET`: writes one string value with optional expiry and existence guards.
  pub async fn set(&self, key: &[u8], value: &[u8], cfg: SetCfg) -> Result<SetOutcome> {
    self.set_with_hook(key, value, cfg, &NoHook).await
  }

  /// `SET` with a secondary-index hook running in the same transaction.
  pub async fn set_with_hook<H, E>(
    &self,
    key: &[u8],
    value: &[u8],
    cfg: SetCfg,
    hook: &H,
  ) -> CoreResult<SetOutcome, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.set_cond_with_hook(key, value, cfg, None, hook).await
  }

  /// `MSET`: writes every pair atomically with no TTL.
  pub async fn mset(&self, pair_li: &[KeyValue]) -> Result<()> {
    self
      .mset_with_hook(pair_li, false, &NoHook)
      .await
      .map(|_| ())
  }

  /// `MSETNX`: writes every pair only when none of the keys exists.
  pub async fn msetnx(&self, pair_li: &[KeyValue]) -> Result<bool> {
    self.mset_with_hook(pair_li, true, &NoHook).await
  }

  /// Commit the last value per key and return the application flag.
  /// A failed NX can still remove an expired string.
  pub async fn mset_with_hook<H, E>(
    &self,
    pair_li: &[KeyValue],
    nx: bool,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if pair_li.is_empty() {
      return Ok(true);
    }
    let idx_li = pair_last_index_li(pair_li);
    let key_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut alloc = VersionSeq::new(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    if nx && meta_li.iter().any(Option::is_some) {
      self
        .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
        .await?;
      return Ok(false);
    }
    for (idx, old) in idx_li.iter().zip(meta_li.iter()) {
      let (key, value) = &pair_li[*idx];
      // The first pair reuses the transaction start timestamp; later pairs get
      // their own globally unique version.
      let version = self.next_version_from_txn(&mut alloc, old.as_ref()).await?;
      self
        .push_write(
          key,
          old.as_ref(),
          value,
          WriteOpt {
            version,
            expire_at_ms: 0,
          },
          &mut mutation_li,
        )
        .await?;
    }
    self
      .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
      .await?;
    Ok(true)
  }

  /// `INCR`: increments one integer value by one.
  pub async fn incr(&self, key: &[u8]) -> Result<i64> {
    self.incr_by(key, 1).await
  }

  /// `INCR` with a secondary-index hook running in the same transaction.
  pub async fn incr_with_hook<H, E>(&self, key: &[u8], hook: &H) -> CoreResult<i64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.incr_by_with_hook(key, 1, hook).await
  }

  /// `DECR`: decrements one integer value by one.
  pub async fn decr(&self, key: &[u8]) -> Result<i64> {
    self.incr_by(key, -1).await
  }

  /// `DECR` with a secondary-index hook running in the same transaction.
  pub async fn decr_with_hook<H, E>(&self, key: &[u8], hook: &H) -> CoreResult<i64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.incr_by_with_hook(key, -1, hook).await
  }

  /// `INCRBY`: adds a signed delta to one integer value.
  pub async fn incr_by(&self, key: &[u8], delta: i64) -> Result<i64> {
    self.incr_by_with_hook(key, delta, &NoHook).await
  }

  /// `INCRBY` with a secondary-index hook running in the same transaction.
  pub async fn incr_by_with_hook<H, E>(
    &self,
    key: &[u8],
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
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    let current = match &old_meta {
      Some(meta) => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType.into());
        }
        self.read_int64(&view, meta).await?
      }
      None => 0,
    };
    let next = current.checked_add(delta).ok_or(Error::Overflow)?;
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let text = next.to_string();
    let version = self.next_version(&txn, old_meta.as_ref()).await?;
    self
      .push_write(
        key,
        old_meta.as_ref(),
        text.as_bytes(),
        WriteOpt {
          version,
          expire_at_ms,
        },
        &mut mutation_li,
      )
      .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(next)
  }

  /// `DECRBY`: subtracts a signed delta from one integer value.
  pub async fn decr_by(&self, key: &[u8], delta: i64) -> Result<i64> {
    self.decr_by_with_hook(key, delta, &NoHook).await
  }

  /// `DECRBY` with a secondary-index hook running in the same transaction.
  pub async fn decr_by_with_hook<H, E>(
    &self,
    key: &[u8],
    delta: i64,
    hook: &H,
  ) -> CoreResult<i64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .incr_by_with_hook(key, delta.checked_neg().ok_or(Error::Overflow)?, hook)
      .await
  }

  /// `INCRBYFLOAT`: adds a finite float and stores its shortest exact form.
  pub async fn incr_by_float(&self, key: &[u8], delta: f64) -> Result<f64> {
    self.incr_by_float_with_hook(key, delta, &NoHook).await
  }

  /// `INCRBYFLOAT` with a secondary-index hook running in the same transaction.
  pub async fn incr_by_float_with_hook<H, E>(
    &self,
    key: &[u8],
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
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    let current = match &old_meta {
      Some(meta) => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType.into());
        }
        parse_f64(&self.read_value_view(&view, meta).await?)?
      }
      None => 0.0,
    };
    let next = current + delta;
    if !next.is_finite() {
      return Err(Error::Overflow.into());
    }
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let text = format_float(next);
    let version = self.next_version(&txn, old_meta.as_ref()).await?;
    self
      .push_write(
        key,
        old_meta.as_ref(),
        text.as_bytes(),
        WriteOpt {
          version,
          expire_at_ms,
        },
        &mut mutation_li,
      )
      .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(normalize_zero(next))
  }

  /// `APPEND`: appends bytes and returns the resulting length.
  pub async fn append(&self, key: &[u8], value: &[u8]) -> Result<usize> {
    self.append_with_hook(key, value, &NoHook).await
  }

  /// `APPEND` with a secondary-index hook running in the same transaction.
  pub async fn append_with_hook<H, E>(
    &self,
    key: &[u8],
    value: &[u8],
    hook: &H,
  ) -> CoreResult<usize, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    if let Some(meta) = &old_meta
      && meta.kind != ValkeyType::String
    {
      return Err(Error::WrongType.into());
    }
    let old_len = match &old_meta {
      Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?,
      None => 0,
    };
    if value.is_empty() {
      if old_meta.is_none() {
        let version = self.next_version(&txn, None).await?;
        self
          .push_write(
            key,
            None,
            &[],
            WriteOpt {
              version,
              expire_at_ms: 0,
            },
            &mut mutation_li,
          )
          .await?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(old_len);
    }
    if old_len.saturating_add(value.len()) > STRING_MAX_BYTES {
      return Err(Error::TooLarge.into());
    }
    let version = match &old_meta {
      Some(meta) => meta.version,
      None => self.next_version(&txn, None).await?,
    };
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let len = write_span(
      self,
      &view,
      SpanWrite {
        key,
        old: old_meta.as_ref(),
        version,
        offset: old_len,
        value,
        expire_at_ms,
      },
      &mut mutation_li,
    )
    .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(len)
  }

  /// `SETRANGE`: overwrites bytes at an offset and returns the new length.
  pub async fn set_range(&self, key: &[u8], offset: usize, value: &[u8]) -> Result<usize> {
    self.set_range_with_hook(key, offset, value, &NoHook).await
  }

  /// `SETRANGE` with a secondary-index hook running in the same transaction.
  pub async fn set_range_with_hook<H, E>(
    &self,
    key: &[u8],
    offset: usize,
    value: &[u8],
    hook: &H,
  ) -> CoreResult<usize, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    if let Some(meta) = &old_meta
      && meta.kind != ValkeyType::String
    {
      return Err(Error::WrongType.into());
    }
    let old_len = match &old_meta {
      Some(meta) => usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?,
      None => 0,
    };
    if value.is_empty() {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(old_len);
    }
    let end = offset.checked_add(value.len()).ok_or(Error::TooLarge)?;
    if end > STRING_MAX_BYTES {
      return Err(Error::TooLarge.into());
    }
    let version = match &old_meta {
      Some(meta) => meta.version,
      None => self.next_version(&txn, None).await?,
    };
    let expire_at_ms = old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms);
    let len = write_span(
      self,
      &view,
      SpanWrite {
        key,
        old: old_meta.as_ref(),
        version,
        offset,
        value,
        expire_at_ms,
      },
      &mut mutation_li,
    )
    .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(len)
  }
}
