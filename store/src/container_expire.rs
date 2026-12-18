//! Container expiry commands over the versioned metadata row.
//!
//! An absolute deadline already in the past deletes the container in the same
//! transaction that reads it, and the caller's secondary-index hook then
//! removes the document of the key. A future deadline only rewrites the
//! metadata row, so no index row changes.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, container::ExpireCond, store::View,
};

/// Whether an expire argument is relative to now or an absolute timestamp.
#[derive(Clone, Copy)]
enum ExpireBasis {
  Relative,
  Absolute,
}

/// TTL input of one expire command before it becomes an absolute deadline.
#[derive(Clone, Copy)]
struct ExpireArg {
  amount: i64,
  unit_ms: u64,
  basis: ExpireBasis,
}

impl ExpireArg {
  /// A TTL added to the current clock.
  const fn relative(amount: i64, unit_ms: u64) -> Self {
    Self {
      amount,
      unit_ms,
      basis: ExpireBasis::Relative,
    }
  }

  /// An absolute timestamp that is not offset by the current clock.
  const fn absolute(amount: i64, unit_ms: u64) -> Self {
    Self {
      amount,
      unit_ms,
      basis: ExpireBasis::Absolute,
    }
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `EXPIRE`: sets a relative TTL in seconds.
  pub async fn expire(&self, key: &[u8], seconds: i64) -> Result<bool> {
    self.expire_with_hook(key, seconds, &NoHook).await
  }

  /// `EXPIRE` with a secondary-index hook running in the same transaction.
  pub async fn expire_with_hook<H, E>(
    &self,
    key: &[u8],
    seconds: i64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .expire_ms_with_cond(
        key,
        ExpireArg::relative(seconds, 1_000),
        ExpireCond::Always,
        hook,
      )
      .await
  }

  /// `PEXPIRE`: sets a relative TTL in milliseconds.
  pub async fn pexpire(&self, key: &[u8], millis: i64) -> Result<bool> {
    self.pexpire_with_hook(key, millis, &NoHook).await
  }

  /// `PEXPIRE` with a secondary-index hook running in the same transaction.
  pub async fn pexpire_with_hook<H, E>(
    &self,
    key: &[u8],
    millis: i64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .expire_ms_with_cond(
        key,
        ExpireArg::relative(millis, 1),
        ExpireCond::Always,
        hook,
      )
      .await
  }

  /// `EXPIREAT`: sets an absolute Unix-seconds deadline.
  pub async fn expire_at(&self, key: &[u8], seconds: i64) -> Result<bool> {
    self.expire_at_with_hook(key, seconds, &NoHook).await
  }

  /// `EXPIREAT` with a secondary-index hook running in the same transaction.
  pub async fn expire_at_with_hook<H, E>(
    &self,
    key: &[u8],
    seconds: i64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .expire_ms_with_cond(
        key,
        ExpireArg::absolute(seconds, 1_000),
        ExpireCond::Always,
        hook,
      )
      .await
  }

  /// `PEXPIREAT`: sets an absolute Unix-millisecond deadline.
  pub async fn pexpire_at(&self, key: &[u8], millis: i64) -> Result<bool> {
    self.pexpire_at_with_hook(key, millis, &NoHook).await
  }

  /// `PEXPIREAT` with a secondary-index hook running in the same transaction.
  pub async fn pexpire_at_with_hook<H, E>(
    &self,
    key: &[u8],
    millis: i64,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .expire_ms_with_cond(
        key,
        ExpireArg::absolute(millis, 1),
        ExpireCond::Always,
        hook,
      )
      .await
  }

  /// Stores a future deadline; a TTL-only change leaves every index row as is.
  async fn store_expire(
    &self,
    txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
    key: &[u8],
    meta: ValkeyMeta,
  ) -> Result<bool> {
    self.push_meta(key, &meta, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `EXPIRE` with a NX/XX/GT/LT condition.
  pub async fn expire_cond(&self, key: &[u8], seconds: i64, cond: ExpireCond) -> Result<bool> {
    self
      .expire_cond_with_hook(key, seconds, cond, &NoHook)
      .await
  }

  /// `EXPIRE` with a condition and a secondary-index hook running in `txn`.
  pub async fn expire_cond_with_hook<H, E>(
    &self,
    key: &[u8],
    seconds: i64,
    cond: ExpireCond,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .expire_ms_with_cond(key, ExpireArg::relative(seconds, 1_000), cond, hook)
      .await
  }

  /// `PEXPIRE` with a NX/XX/GT/LT condition.
  pub async fn pexpire_cond(&self, key: &[u8], millis: i64, cond: ExpireCond) -> Result<bool> {
    self
      .pexpire_cond_with_hook(key, millis, cond, &NoHook)
      .await
  }

  /// `PEXPIRE` with a condition and a secondary-index hook running in `txn`.
  pub async fn pexpire_cond_with_hook<H, E>(
    &self,
    key: &[u8],
    millis: i64,
    cond: ExpireCond,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .expire_ms_with_cond(key, ExpireArg::relative(millis, 1), cond, hook)
      .await
  }

  /// `EXPIREAT` with a NX/XX/GT/LT condition.
  pub async fn expire_at_cond(&self, key: &[u8], seconds: i64, cond: ExpireCond) -> Result<bool> {
    self
      .expire_at_cond_with_hook(key, seconds, cond, &NoHook)
      .await
  }

  /// `EXPIREAT` with a condition and a secondary-index hook running in `txn`.
  pub async fn expire_at_cond_with_hook<H, E>(
    &self,
    key: &[u8],
    seconds: i64,
    cond: ExpireCond,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .expire_ms_with_cond(key, ExpireArg::absolute(seconds, 1_000), cond, hook)
      .await
  }

  /// `PEXPIREAT` with a NX/XX/GT/LT condition.
  pub async fn pexpire_at_cond(&self, key: &[u8], millis: i64, cond: ExpireCond) -> Result<bool> {
    self
      .pexpire_at_cond_with_hook(key, millis, cond, &NoHook)
      .await
  }

  /// `PEXPIREAT` with a condition and a secondary-index hook running in `txn`.
  pub async fn pexpire_at_cond_with_hook<H, E>(
    &self,
    key: &[u8],
    millis: i64,
    cond: ExpireCond,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .expire_ms_with_cond(key, ExpireArg::absolute(millis, 1), cond, hook)
      .await
  }

  async fn expire_ms_with_cond<H, E>(
    &self,
    key: &[u8],
    arg: ExpireArg,
    cond: ExpireCond,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    // Valkey validates the TTL deadline before looking up the key, so an
    // overflowing argument still fails when the key is absent or expired.
    let deadline = expire_deadline(arg, now)?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(mut meta) = meta_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    };
    if !cond.accepts(meta.expire_at_ms, deadline) {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    }
    if deadline == 0 || deadline <= now {
      self.push_drop(key, &meta, &mut mutation_li).await?;
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(true);
    }
    meta.expire_at_ms = deadline;
    Ok(self.store_expire(txn, mutation_li, key, meta).await?)
  }
}

/// Converts one expire argument into an absolute millisecond deadline.
///
/// Non-positive arguments clamp to zero so they expire immediately. Relative
/// deadlines add the observed clock and reject overflow, while absolute
/// deadlines only scale the supplied timestamp.
fn expire_deadline(arg: ExpireArg, now: u64) -> Result<u64> {
  if arg.amount <= 0 {
    return Ok(0);
  }
  let unit = i64::try_from(arg.unit_ms).map_err(|_| Error::Overflow)?;
  let scaled = arg.amount.checked_mul(unit).ok_or(Error::Overflow)?;
  let deadline = match arg.basis {
    ExpireBasis::Relative => {
      let base = i64::try_from(now).map_err(|_| Error::Overflow)?;
      scaled.checked_add(base).ok_or(Error::Overflow)?
    }
    ExpireBasis::Absolute => scaled,
  };
  u64::try_from(deadline).map_err(|_| Error::Overflow)
}
