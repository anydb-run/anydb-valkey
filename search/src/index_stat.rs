//! Shared statistics and tag normalization helpers for persisted search indexes.

use anydb_fts_core::to_tsvector;
use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  error::{Error, Result},
  record::{FieldStat, decode_stat},
};

/// Normalizes one tag according to case sensitivity.
pub(crate) fn normalize_tag(raw: &str, case_sensitive: bool) -> Box<str> {
  let tag = raw.trim();
  if case_sensitive {
    Box::from(tag)
  } else {
    Box::from(tag.to_lowercase())
  }
}

/// Decodes one internal node identifier.
pub(crate) fn node_of(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::Corrupt(Box::from("node mapping width")))?;
  Ok(u64::from_be_bytes(bytes))
}

/// Token count of one text field.
pub(crate) fn field_len(text: &str, cfg: anydb_fts_core::TsConfig) -> u64 {
  to_tsvector(text, cfg)
    .lexeme_li()
    .iter()
    .map(|lexeme| (lexeme.position_cnt() as u64).max(1))
    .sum()
}

pub(crate) async fn read_stat<B: KvClient + Clone + 'static>(
  txn: &TiKvTxn<B>,
  key: &[u8],
) -> Result<(u64, u64)> {
  match txn.get(key).await? {
    Some(raw) => decode_stat(&raw),
    None => Ok((0, 0)),
  }
}

pub(crate) async fn read_field_stat<B: KvClient + Clone + 'static>(
  txn: &TiKvTxn<B>,
  key: &[u8],
) -> Result<FieldStat> {
  let (doc_cnt, total_len) = read_stat(txn, key).await?;
  Ok(FieldStat { doc_cnt, total_len })
}
