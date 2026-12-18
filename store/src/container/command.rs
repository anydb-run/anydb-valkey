//! Container lifecycle commands over metadata rows and their GC markers.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutOp, MutationEntry};
use ihash::HashSet;

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType, encode_meta, store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `EXISTS`: counts live occurrences of the supplied keys.
  pub async fn exists(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    let view = self.snapshot_view().await?;
    let (meta_li, expired_li) = self.load_meta_view(&view, key_li).await?;
    let cnt = meta_li.iter().filter(|meta| meta.is_some()).count() as u64;
    self.defer_expired(expired_li);
    Ok(cnt)
  }

  /// `DEL`: removes containers and queues their external versions for GC.
  pub async fn del(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    self.del_with_hook(key_li, &NoHook).await
  }

  /// `DEL` with a secondary-index hook running in the same transaction.
  pub async fn del_with_hook<H, E>(&self, key_li: &[Vec<u8>], hook: &H) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let mut seen: HashSet<&[u8]> = HashSet::default();
    let mut unique_key_li = Vec::with_capacity(key_li.len());
    for key in key_li {
      if seen.insert(key.as_slice()) {
        unique_key_li.push(key.clone());
      }
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (meta_li, expired_li) = self.load_meta_view(&view, &unique_key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let mut cnt = 0_u64;
    for (key, meta) in unique_key_li.iter().zip(meta_li.iter()) {
      if let Some(meta) = meta {
        self.push_drop(key, meta, &mut mutation_li).await?;
        cnt += 1;
      }
    }
    let key_ref_li: Vec<&[u8]> = unique_key_li.iter().map(Vec::as_slice).collect();
    self
      .finish_txn_with_hook(txn, mutation_li, &key_ref_li, hook)
      .await?;
    Ok(cnt)
  }

  /// `UNLINK`: background form of `DEL`.
  pub async fn unlink(&self, key_li: &[Vec<u8>]) -> Result<u64> {
    self.unlink_with_hook(key_li, &NoHook).await
  }

  /// `UNLINK` with a secondary-index hook running in the same transaction.
  pub async fn unlink_with_hook<H, E>(&self, key_li: &[Vec<u8>], hook: &H) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.del_with_hook(key_li, hook).await
  }

  /// `TYPE`: stored container kind of one live key.
  pub async fn type_of(&self, key: &[u8]) -> Result<Option<ValkeyType>> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let kind = meta_li.pop().flatten().map(|meta| meta.kind);
    self.defer_expired(expired_li);
    Ok(kind)
  }

  /// `TTL`: remaining seconds, `-1` without expiry and `-2` when absent.
  pub async fn ttl(&self, key: &[u8]) -> Result<i64> {
    let pttl = self.pttl(key).await?;
    Ok(match pttl {
      -2 | -1 => pttl,
      millis => millis.saturating_add(500) / 1000,
    })
  }

  /// `PTTL`: remaining milliseconds, `-1` without expiry and `-2` when absent.
  pub async fn pttl(&self, key: &[u8]) -> Result<i64> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.defer_expired(expired_li);
      return Ok(-2);
    };
    let pttl = if meta.expire_at_ms == 0 {
      -1
    } else {
      let remaining = meta.expire_at_ms.saturating_sub(self.now_ms(&view));
      i64::try_from(remaining).unwrap_or(i64::MAX)
    };
    self.defer_expired(expired_li);
    Ok(pttl)
  }

  /// Buffers one metadata row write of the bound user key.
  pub fn push_meta(
    &self,
    key: &[u8],
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let meta_key = self.meta_key_of(key);
    let encoded = encode_meta(meta)?;
    match mutation_li
      .iter_mut()
      .rev()
      .find(|entry| entry.key == meta_key)
    {
      Some(entry) => {
        entry.op = MutOp::Put;
        entry.value = encoded;
      }
      None => mutation_li.push(MutationEntry::put(&meta_key, &encoded)),
    }
    Ok(())
  }

  /// `PERSIST`: removes the TTL of one live key.
  pub async fn persist(&self, key: &[u8]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let Some(mut meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    if meta.expire_at_ms == 0 {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    meta.expire_at_ms = 0;
    self.push_meta(key, &meta, &mut mutation_li)?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `EXPIRETIME`: absolute Unix-seconds deadline, `-1` or `-2`.
  pub async fn expire_time(&self, key: &[u8]) -> Result<i64> {
    self.abs_expire_time(key, 1_000).await
  }

  /// `PEXPIRETIME`: absolute Unix-millisecond deadline, `-1` or `-2`.
  pub async fn pexpire_time(&self, key: &[u8]) -> Result<i64> {
    self.abs_expire_time(key, 1).await
  }

  /// `DBSIZE`: number of live containers.
  pub async fn db_size(&self) -> Result<u64> {
    Ok(self.db_memory_stat().await?.key_cnt)
  }

  async fn abs_expire_time(&self, key: &[u8], unit_ms: u64) -> Result<i64> {
    let view = self.snapshot_view().await?;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let out = match meta_li.pop().flatten() {
      None => -2,
      Some(meta) if meta.expire_at_ms == 0 => -1,
      Some(meta) => i64::try_from(meta.expire_at_ms / unit_ms).unwrap_or(i64::MAX),
    };
    self.defer_expired(expired_li);
    Ok(out)
  }
}
