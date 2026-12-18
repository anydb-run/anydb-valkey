//! Atomic `RENAME` and `RENAMENX` over container metadata and counter shards.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  CounterDelta, Error, NoHook, Result, TxnHook, ValkeyStore,
  counter::is_sharded_counter_container,
  key::{COUNTER_SHARD_CNT, counter_slot_key},
  store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `RENAME`: moves one container onto another key, replacing the target.
  pub async fn rename(&self, src: &[u8], dst: &[u8]) -> Result<()> {
    self.rename_with_hook(src, dst, &NoHook).await
  }

  /// `RENAME` with a secondary-index hook running in the same transaction.
  pub async fn rename_with_hook<H, E>(&self, src: &[u8], dst: &[u8], hook: &H) -> CoreResult<(), E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.rename_inner(src, dst, false, hook).await.map(|_| ())
  }

  /// `RENAMENX`: moves one container only when the target does not exist.
  pub async fn rename_nx(&self, src: &[u8], dst: &[u8]) -> Result<bool> {
    self.rename_nx_with_hook(src, dst, &NoHook).await
  }

  /// `RENAMENX` with a secondary-index hook running in the same transaction.
  pub async fn rename_nx_with_hook<H, E>(
    &self,
    src: &[u8],
    dst: &[u8],
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.rename_inner(src, dst, true, hook).await
  }

  async fn rename_inner<H, E>(
    &self,
    src: &[u8],
    dst: &[u8],
    nx: bool,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if src == dst {
      let view = self.snapshot_view().await?;
      let (mut meta_li, expired_li) = self.load_meta_view(&view, &[src.to_vec()]).await?;
      let exists = meta_li.pop().flatten().is_some();
      self.defer_expired(expired_li);
      return match (exists, nx) {
        (true, false) => Ok(true),
        (true, true) => Ok(false),
        (false, _) => Err(Error::NoSuchKey.into()),
      };
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let key_li = vec![src.to_vec(), dst.to_vec()];
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let mut mutation_li = Vec::new();
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, &mut mutation_li).await?;
    }
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[src, dst], hook)
        .await?;
      return Err(Error::NoSuchKey.into());
    };
    if nx && dst_meta.is_some() {
      self
        .finish_txn_with_hook(txn, mutation_li, &[src, dst], hook)
        .await?;
      return Ok(false);
    }
    if let Some(meta) = &dst_meta {
      self.push_drop(dst, meta, &mut mutation_li).await?;
    }
    if is_sharded_counter_container(&src_meta) {
      // `RENAME` preserves the physical version under `dst`, so rewrite every
      // counter shard unchanged to conflict with concurrent sharded writers on
      // `src` without changing the summed cardinality.
      let shard_li = self.counter_value_li(&view, src_meta.version).await?;
      for (slot, val) in (0..COUNTER_SHARD_CNT).zip(shard_li) {
        let slot_key = counter_slot_key(self.org_id, self.phys_db.get(), src_meta.version, slot);
        mutation_li.push(MutationEntry::put(&slot_key, &CounterDelta::encode(val)));
      }
    }
    self.push_meta(dst, &src_meta, &mut mutation_li)?;
    // The version rows keep their physical version, so the source metadata
    // row is dropped without queueing GC: the target now owns that interval.
    let src_meta_key = self.meta_key_of(src);
    mutation_li.push(MutationEntry::delete(&src_meta_key));
    self
      .finish_txn_with_hook(txn, mutation_li, &[src, dst], hook)
      .await?;
    Ok(true)
  }
}
