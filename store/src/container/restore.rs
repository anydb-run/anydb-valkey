//! Atomic `RESTORE` of a decoded payload into one container version.

use core::result::Result as CoreResult;

use anydb_base::JsonbDoc;
use anydb_kv::KvClient;

use super::{RestoreCfg, RestoreSpec};
use crate::{
  Error, HashField, TxnHook, ValkeyStore,
  hook::JsonWriteHook,
  store::{View, WriteOpt},
  store_ctx::MetaDst,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Atomically restores a string, hash, set, or sorted-set payload in one transaction.
  ///
  /// Returns `Ok(false)` without replacing when the key already exists live and
  /// `replace` is false (`BUSYKEY`), while still reclaiming expired containers
  /// and synchronizing secondary indexes through `hook`.
  pub async fn restore_with_hook<H, E>(
    &self,
    key: &[u8],
    spec: RestoreSpec,
    cfg: RestoreCfg,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    if cfg.ttl_ms < 0 {
      return Err(Error::Overflow.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let now = self.now_ms(&view);
    let expire_at_ms = if cfg.ttl_ms == 0 {
      0
    } else {
      let raw_ttl = u64::try_from(cfg.ttl_ms).map_err(|_| Error::Overflow)?;
      if cfg.absttl {
        raw_ttl
      } else {
        now.checked_add(raw_ttl).ok_or(Error::Overflow)?
      }
    };
    let replace = cfg.replace;
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let existing = meta_li.pop().flatten();
    let mut mutation_li = Vec::new();
    if existing.is_some() && !replace {
      for (expired_key, meta) in &expired_li {
        self.push_drop(expired_key, meta, &mut mutation_li).await?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    }
    let old = existing
      .as_ref()
      .or_else(|| expired_li.first().map(|(_, meta)| meta));
    if expire_at_ms != 0 && expire_at_ms <= now {
      if let Some(old_meta) = old {
        self.push_drop(key, old_meta, &mut mutation_li).await?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(true);
    }
    let dst = MetaDst { old, expire_at_ms };
    let mut json_doc = None;
    match spec {
      RestoreSpec::String(raw) => {
        let version = self.next_version(&txn, old).await?;
        self
          .push_write(
            key,
            old,
            &raw,
            WriteOpt {
              version,
              expire_at_ms,
            },
            &mut mutation_li,
          )
          .await?;
      }
      RestoreSpec::Hash(field_li) => {
        let live_li: Vec<HashField> = field_li
          .into_iter()
          .filter(|f| f.expire_at_ms == 0 || f.expire_at_ms > now)
          .collect();
        self
          .hash_store(&txn, key, dst, live_li, &mut mutation_li)
          .await?;
      }
      RestoreSpec::Set(member_li) => {
        self
          .set_store(&txn, key, dst, member_li, &mut mutation_li)
          .await?;
      }
      RestoreSpec::ZSet(item_li) => {
        self
          .zset_store(&txn, key, dst, item_li, &mut mutation_li)
          .await?;
      }
      RestoreSpec::Hll(wire) => {
        let version = self.next_version(&txn, old).await?;
        self
          .stage_hll_wire(
            key,
            old,
            &wire,
            WriteOpt {
              version,
              expire_at_ms,
            },
            &mut mutation_li,
          )
          .await?;
      }
      RestoreSpec::Json(raw) => {
        let version = self.next_version(&txn, old).await?;
        json_doc = Some(
          self
            .stage_json_wire(
              key,
              old,
              &raw,
              WriteOpt {
                version,
                expire_at_ms,
              },
              &mut mutation_li,
            )
            .await?,
        );
      }
    }
    if let Some(doc) = &json_doc {
      let doc_li: [Option<&JsonbDoc>; 1] = [Some(doc)];
      let write_hook = JsonWriteHook::new(hook, &doc_li);
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], &write_hook)
        .await?;
    } else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
    }
    Ok(true)
  }
}
