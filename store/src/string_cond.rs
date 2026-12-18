//! Valkey 9.x conditional string commands (`SET IFEQ/IFNE`, `MSETEX`, `DELEX`, `INCREX`).

use core::result::Result as CoreResult;

use anydb_kv::KvClient;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyStore, ValkeyType,
  key::KeyValue,
  number::{format_float, normalize_zero, parse_f64},
  store::{View, WriteOpt, pair_last_index_li},
  store_ctx::VersionSeq,
  string::{Expire, SetCfg, SetOutcome},
};

/// Value comparison predicate shared by `SET IFEQ/IFNE`, `DELEX`, and `DELIFEQ`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ValueCond<'a> {
  /// Apply only when the key exists as a string equal to the target bytes.
  Eq(&'a [u8]),
  /// Apply only when the key's string value differs from the target bytes.
  Ne(&'a [u8]),
}

/// Options of one `MSETEX` command.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MSetExCfg {
  /// Only apply when none of the keys exist.
  pub nx: bool,
  /// Only apply when every key already exists.
  pub xx: bool,
  /// Expiry attached to every written key.
  pub expire: Option<Expire>,
  /// Keep each existing key's TTL instead of clearing it.
  pub keep_ttl: bool,
}

/// Key existence condition of `INCREX`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IncrexCond {
  /// Always allow creation or update.
  #[default]
  None,
  /// Only apply when the key does not exist.
  Nx,
  /// Only apply when the key already exists.
  Xx,
}

/// Expiry action of `INCREX`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IncrexExpire {
  /// Preserve existing TTL (or none for a new key).
  #[default]
  Keep,
  /// Clear any existing TTL.
  Persist,
  /// Apply the given expiration.
  Set(Expire),
}

/// Increment mode and optional bounds of `INCREX`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum IncrexDelta {
  /// Signed 64-bit integer increment (default `+1`).
  Int {
    by: i64,
    lbound: Option<i64>,
    ubound: Option<i64>,
  },
  /// Finite double-precision float increment.
  Float {
    by: f64,
    lbound: Option<f64>,
    ubound: Option<f64>,
  },
}

/// Options of one `INCREX` command.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct IncrexCfg {
  /// Key existence condition.
  pub cond: IncrexCond,
  /// Expiry behavior.
  pub expire: IncrexExpire,
  /// Only apply the expiry when the key currently has no TTL.
  pub enx: bool,
  /// Clamp to `[lbound, ubound]` instead of rejecting out-of-bounds updates.
  pub saturate: bool,
  /// Integer or float increment specification.
  pub delta: IncrexDelta,
}

/// Result of one `INCREX` execution.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum IncrexOutcome {
  /// Integer mode result `[value, applied_delta]`.
  Int { value: i64, applied: i64 },
  /// Float mode result `[value, applied_delta]`.
  Float { value: f64, applied: f64 },
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SET` with optional `IFEQ`/`IFNE` value predicate and secondary-index hook.
  pub async fn set_cond_with_hook<H, E>(
    &self,
    key: &[u8],
    value: &[u8],
    cfg: SetCfg,
    cond: Option<ValueCond<'_>>,
    hook: &H,
  ) -> CoreResult<SetOutcome, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if (cfg.nx && cfg.xx) || (cond.is_some() && (cfg.nx || cfg.xx)) {
      return Err(Error::BadOption.into());
    }
    if cfg.keep_ttl && cfg.expire.is_some() {
      return Err(Error::BadOption.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    let deadline = match cfg.expire {
      Some(expire) => Some(expire.deadline(now)?),
      None => None,
    };
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let old_meta = meta_li.pop().flatten();
    let old_value = match &old_meta {
      Some(meta) if cfg.get || cond.is_some() => {
        if meta.kind != ValkeyType::String {
          return Err(Error::WrongType.into());
        }
        Some(self.read_value_view(&view, meta).await?)
      }
      _ => None,
    };
    let cond_ok = match cond {
      None => true,
      Some(ValueCond::Eq(target)) => old_value.as_deref() == Some(target),
      Some(ValueCond::Ne(target)) => old_value.as_deref() != Some(target),
    };
    let exists = old_meta.is_some();
    if !cond_ok || (cfg.nx && exists) || (cfg.xx && !exists) {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(SetOutcome {
        applied: false,
        old: if cfg.get { old_value } else { None },
      });
    }
    if deadline.is_some_and(|deadline| deadline <= now) {
      if let Some(meta) = &old_meta {
        self.push_drop(key, meta, &mut mutation_li).await?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(SetOutcome {
        applied: true,
        old: if cfg.get { old_value } else { None },
      });
    }
    let expire_at_ms = if cfg.keep_ttl {
      old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms)
    } else {
      deadline.unwrap_or(0)
    };
    let version = self.next_version(&txn, old_meta.as_ref()).await?;
    self
      .push_write(
        key,
        old_meta.as_ref(),
        value,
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
    Ok(SetOutcome {
      applied: true,
      old: if cfg.get { old_value } else { None },
    })
  }

  /// `MSETEX`: atomically sets multiple keys with optional `NX`/`XX` and expiry.
  pub async fn msetex_with_hook<H, E>(
    &self,
    pair_li: &[KeyValue],
    cfg: MSetExCfg,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if (cfg.nx && cfg.xx) || (cfg.keep_ttl && cfg.expire.is_some()) {
      return Err(Error::BadOption.into());
    }
    if pair_li.is_empty() {
      return Ok(true);
    }
    let idx_li = pair_last_index_li(pair_li);
    let key_li: Vec<Vec<u8>> = idx_li.iter().map(|idx| pair_li[*idx].0.clone()).collect();
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    let deadline = match cfg.expire {
      Some(expire) => Some(expire.deadline(now)?),
      None => None,
    };
    let mut alloc = VersionSeq::new(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let key_ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
    if (cfg.nx && meta_li.iter().any(Option::is_some))
      || (cfg.xx && meta_li.iter().any(Option::is_none))
    {
      self
        .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
        .await?;
      return Ok(false);
    }
    if deadline.is_some_and(|deadline| deadline <= now) {
      for (key, old) in key_li.iter().zip(meta_li.iter()) {
        if let Some(meta) = old {
          self.push_drop(key, meta, &mut mutation_li).await?;
        }
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
        .await?;
      return Ok(true);
    }
    for (idx, old) in idx_li.iter().zip(meta_li.iter()) {
      let (key, value) = &pair_li[*idx];
      let expire_at_ms = if cfg.keep_ttl {
        old.as_ref().map_or(0, |meta| meta.expire_at_ms)
      } else {
        deadline.unwrap_or(0)
      };
      let version = self.next_version_from_txn(&mut alloc, old.as_ref()).await?;
      self
        .push_write(
          key,
          old.as_ref(),
          value,
          WriteOpt {
            version,
            expire_at_ms,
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

  /// `DELEX` / `DELIFEQ`: deletes `key` if it exists as a string satisfying `cond`.
  pub async fn delex(&self, key: &[u8], cond: ValueCond<'_>) -> Result<(bool, usize)> {
    self.delex_with_hook(key, cond, &NoHook).await
  }

  /// `DELEX` / `DELIFEQ` with a secondary-index hook running in the same transaction.
  pub async fn delex_with_hook<H, E>(
    &self,
    key: &[u8],
    cond: ValueCond<'_>,
    hook: &H,
  ) -> CoreResult<(bool, usize), E>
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
      return Ok((false, 0));
    };
    if meta.kind != ValkeyType::String {
      return Err(Error::WrongType.into());
    }
    let value = self.read_value_view(&view, &meta).await?;
    let matched = match cond {
      ValueCond::Eq(target) => value.as_slice() == target,
      ValueCond::Ne(target) => value.as_slice() != target,
    };
    if !matched {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok((false, 0));
    }
    let removed = usize::try_from(meta.exact_len).unwrap_or(value.len());
    self.push_drop(key, &meta, &mut mutation_li).await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok((true, removed))
  }

  /// `INCREX`: conditional bounded increment with optional expiry.
  pub async fn increx(&self, key: &[u8], cfg: IncrexCfg) -> Result<IncrexOutcome> {
    self.increx_with_hook(key, cfg, &NoHook).await
  }

  /// `INCREX` with a secondary-index hook running in the same transaction.
  pub async fn increx_with_hook<H, E>(
    &self,
    key: &[u8],
    cfg: IncrexCfg,
    hook: &H,
  ) -> CoreResult<IncrexOutcome, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if cfg.enx && !matches!(cfg.expire, IncrexExpire::Set(_)) {
      return Err(Error::BadOption.into());
    }
    if let IncrexDelta::Float { by, lbound, ubound } = cfg.delta {
      if !by.is_finite() {
        return Err(Error::BadFloat.into());
      }
      if lbound.unwrap_or(f64::MIN) > ubound.unwrap_or(f64::MAX) {
        return Err(Error::BadOption.into());
      }
    } else if let IncrexDelta::Int { lbound, ubound, .. } = cfg.delta
      && lbound.unwrap_or(i64::MIN) > ubound.unwrap_or(i64::MAX)
    {
      return Err(Error::BadOption.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    let deadline = match cfg.expire {
      IncrexExpire::Set(expire) => Some(expire.deadline(now)?),
      IncrexExpire::Keep | IncrexExpire::Persist => None,
    };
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
    let exists = old_meta.is_some();
    match cfg.delta {
      IncrexDelta::Int { by, lbound, ubound } => {
        let old = match &old_meta {
          Some(meta) => self.read_int64(&view, meta).await?,
          None => 0,
        };
        if (cfg.cond == IncrexCond::Nx && exists) || (cfg.cond == IncrexCond::Xx && !exists) {
          self
            .finish_txn_with_hook(txn, mutation_li, &[key], hook)
            .await?;
          return Ok(IncrexOutcome::Int {
            value: old,
            applied: 0,
          });
        }
        let lo = lbound.unwrap_or(i64::MIN);
        let hi = ubound.unwrap_or(i64::MAX);
        let (value, applied) = match old.checked_add(by) {
          Some(computed) if computed >= lo && computed <= hi => (computed, computed - old),
          Some(computed) => {
            if !cfg.saturate {
              self
                .finish_txn_with_hook(txn, mutation_li, &[key], hook)
                .await?;
              return Ok(IncrexOutcome::Int {
                value: old,
                applied: 0,
              });
            }
            let target = if computed > hi { hi } else { lo };
            let applied = target.checked_sub(old).ok_or(Error::AppliedOverflow)?;
            (target, applied)
          }
          None => {
            if !cfg.saturate {
              self
                .finish_txn_with_hook(txn, mutation_li, &[key], hook)
                .await?;
              return Ok(IncrexOutcome::Int {
                value: old,
                applied: 0,
              });
            }
            let target = if by > 0 { hi } else { lo };
            let applied = target.checked_sub(old).ok_or(Error::AppliedOverflow)?;
            (target, applied)
          }
        };
        let apply_expire = deadline.is_some()
          && !(cfg.enx && old_meta.as_ref().is_some_and(|meta| meta.expire_at_ms > 0));
        if apply_expire && deadline.is_some_and(|deadline| deadline <= now) {
          if let Some(meta) = &old_meta {
            self.push_drop(key, meta, &mut mutation_li).await?;
          }
          self
            .finish_txn_with_hook(txn, mutation_li, &[key], hook)
            .await?;
          return Ok(IncrexOutcome::Int { value, applied });
        }
        let expire_at_ms = if apply_expire {
          deadline.unwrap_or(0)
        } else if cfg.expire == IncrexExpire::Persist {
          0
        } else {
          old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms)
        };
        let text = value.to_string();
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
        Ok(IncrexOutcome::Int { value, applied })
      }
      IncrexDelta::Float { by, lbound, ubound } => {
        let old = match &old_meta {
          Some(meta) => {
            let raw = self.read_value_view(&view, meta).await?;
            if is_inf_literal(&raw) {
              return Err(Error::Infinity.into());
            }
            parse_f64(&raw)?
          }
          None => 0.0,
        };
        if (cfg.cond == IncrexCond::Nx && exists) || (cfg.cond == IncrexCond::Xx && !exists) {
          self
            .finish_txn_with_hook(txn, mutation_li, &[key], hook)
            .await?;
          return Ok(IncrexOutcome::Float {
            value: normalize_zero(old),
            applied: 0.0,
          });
        }
        let lo = lbound.unwrap_or(f64::MIN);
        let hi = ubound.unwrap_or(f64::MAX);
        let computed = old + by;
        let (out_of_bounds, upper_violation) = if !computed.is_finite() {
          (true, computed.is_sign_positive())
        } else if ubound.is_some() && computed > hi {
          (true, true)
        } else if lbound.is_some() && computed < lo {
          (true, false)
        } else {
          (false, false)
        };
        let (value, applied) = if out_of_bounds {
          if !cfg.saturate {
            self
              .finish_txn_with_hook(txn, mutation_li, &[key], hook)
              .await?;
            return Ok(IncrexOutcome::Float {
              value: normalize_zero(old),
              applied: 0.0,
            });
          }
          let target = if upper_violation { hi } else { lo };
          let applied = target - old;
          if !target.is_finite() || !applied.is_finite() {
            return Err(Error::AppliedInfinity.into());
          }
          (target, applied)
        } else {
          (computed, computed - old)
        };
        let value = normalize_zero(value);
        let applied = normalize_zero(applied);
        let apply_expire = deadline.is_some()
          && !(cfg.enx && old_meta.as_ref().is_some_and(|meta| meta.expire_at_ms > 0));
        if apply_expire && deadline.is_some_and(|deadline| deadline <= now) {
          if let Some(meta) = &old_meta {
            self.push_drop(key, meta, &mut mutation_li).await?;
          }
          self
            .finish_txn_with_hook(txn, mutation_li, &[key], hook)
            .await?;
          return Ok(IncrexOutcome::Float { value, applied });
        }
        let expire_at_ms = if apply_expire {
          deadline.unwrap_or(0)
        } else if cfg.expire == IncrexExpire::Persist {
          0
        } else {
          old_meta.as_ref().map_or(0, |meta| meta.expire_at_ms)
        };
        let text = format_float(value);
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
        Ok(IncrexOutcome::Float { value, applied })
      }
    }
  }
}

fn is_inf_literal(raw: &[u8]) -> bool {
  let trimmed = raw.trim_ascii();
  trimmed.eq_ignore_ascii_case(b"inf")
    || trimmed.eq_ignore_ascii_case(b"+inf")
    || trimmed.eq_ignore_ascii_case(b"-inf")
}
