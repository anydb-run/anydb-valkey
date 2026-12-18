//! Alias resolution and writes for the persisted search registry.

use anydb_base::WireWriter;
use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  codec::{Reader, read_str},
  engine::SearchEngine,
  error::{Error, Result},
  record::IndexRecord,
  schema_gen,
};

impl<B: KvClient + Clone + 'static> SearchEngine<B> {
  pub(crate) async fn resolve_alias(&self, txn: &mut TiKvTxn<B>, name: &str) -> Result<Box<str>> {
    let Some(raw) = txn.get(&self.key().alias_key(name)?).await? else {
      return Ok(Box::from(name));
    };
    decode_alias(&raw)
  }

  pub(crate) async fn alias_write(&self, alias: &str, target: &str, update: bool) -> Result<()> {
    let mut txn = self.begin().await?;
    let real_target = self.resolve_alias(&mut txn, target).await?;
    let target_key = self.key().record_key(&real_target)?;
    let target_raw = txn
      .get(&target_key)
      .await?
      .ok_or_else(|| Error::IndexMissing(Box::from(target)))?;
    // An alias may not shadow a real index name; the two share one namespace.
    if txn.get(&self.key().record_key(alias)?).await?.is_some() {
      return Err(Error::IndexExists(Box::from(alias)));
    }
    let alias_key = self.key().alias_key(alias)?;
    let existing = match txn.get(&alias_key).await? {
      Some(raw) => Some(decode_alias(&raw)?),
      None => None,
    };
    match (update, &existing) {
      (true, None) => return Err(Error::IndexMissing(Box::from(alias))),
      (false, Some(_)) => return Err(Error::IndexExists(Box::from(alias))),
      _ => {}
    }
    if let Some(old_target) = &existing
      && old_target.as_ref() != real_target.as_ref()
    {
      self
        .remove_alias_from_record(&mut txn, old_target, alias)
        .await?;
    }
    let mut record = IndexRecord::decode(&target_raw)?;
    record.add_alias(alias)?;
    txn.put(&target_key, &record.encode()?)?;
    let mut alias_raw = WireWriter::with_capacity(16);
    alias_raw.text(&real_target)?;
    txn.put(&alias_key, &alias_raw.buf)?;
    schema_gen::bump(&mut txn, &self.key().schema_gen_key(), self.epoch.as_ref()).await?;
    let lease = self.fence(&mut txn).await?;
    self.commit_fenced(txn, lease).await?;
    Ok(())
  }

  pub(crate) async fn remove_alias_from_record(
    &self,
    txn: &mut TiKvTxn<B>,
    name: &str,
    alias: &str,
  ) -> Result<()> {
    let key = self.key().record_key(name)?;
    let raw = txn
      .get(&key)
      .await?
      .ok_or_else(|| Error::IndexMissing(Box::from(name)))?;
    let mut record = IndexRecord::decode(&raw)?;
    if !record.remove_alias(alias) {
      return Err(Error::Corrupt(Box::from("alias missing from index record")));
    }
    txn.put(&key, &record.encode()?)?;
    Ok(())
  }
}

/// Decodes one alias row.
pub(crate) fn decode_alias(raw: &[u8]) -> Result<Box<str>> {
  let mut reader = Reader::new(raw);
  let target = read_str(&mut reader)?;
  if !reader.is_empty() {
    return Err(Error::Corrupt(Box::from("alias trailing bytes")));
  }
  Ok(target)
}
