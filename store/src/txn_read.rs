//! Read helpers used by transactional secondary-index hooks.
//!
//! Every helper reads through the caller's transaction, so a hook observes the
//! container mutations that were staged in the same transaction. Expired field
//! rows are filtered without staging cleanup, because the hook never owns the
//! commit decision of the data command.

use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  Result, ValkeyStore, ValkeyType,
  hash::{hash_inline_decode, hash_inline_live, hash_is_inline, hash_live},
  key::KeyValue,
  store::View,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Stored type of one key as seen through `txn`, including staged writes.
  pub async fn type_of_txn(&self, txn: &TiKvTxn<B>, key: &[u8]) -> Result<Option<ValkeyType>> {
    let view = View::Txn(txn);
    let (mut meta_li, _) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    Ok(meta_li.pop().flatten().map(|meta| meta.kind))
  }

  /// Every live field pair of one hash as seen through `txn`.
  pub async fn hash_pair_li_txn(&self, txn: &TiKvTxn<B>, key: &[u8]) -> Result<Vec<KeyValue>> {
    let view = View::Txn(txn);
    let (meta, _) = self.hash_load_read(&view, key).await?;
    let Some(meta) = meta else {
      return Ok(Vec::new());
    };
    let now = self.now_ms(&view);
    let field_li = if hash_is_inline(&meta) {
      hash_inline_live(hash_inline_decode(&meta.ext_header)?, now).0
    } else {
      self
        .hash_scan_all(&view, meta.version)
        .await?
        .into_iter()
        .filter(|field| hash_live(field.expire_at_ms, now))
        .collect()
    };
    Ok(
      field_li
        .into_iter()
        .map(|field| (field.field, field.value))
        .collect(),
    )
  }

  /// Encoded document of one JSON key as seen through `txn`.
  pub async fn json_byte_txn(&self, txn: &TiKvTxn<B>, key: &[u8]) -> Result<Option<Vec<u8>>> {
    let view = View::Txn(txn);
    let (mut meta_li, _) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    match meta_li.pop().flatten() {
      Some(meta) if meta.kind == ValkeyType::Json => {
        let doc = self.json_doc_view(&view, &meta).await?;
        Ok(Some(doc.as_bytes().to_vec()))
      }
      _ => Ok(None),
    }
  }
}
