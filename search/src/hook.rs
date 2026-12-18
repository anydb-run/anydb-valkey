//! Transactional write hooks shared by Hash and JSON mutations.
//!
//! Every hook reads the per-database `schema_gen` row before doing any work and
//! stages a shared lock fence on it, so a concurrent definition change aborts
//! a stale write instead of skipping an index or writing orphan rows. A missing
//! row means no search index exists, so the hook scans no records, parses no
//! payload and touches no index row, but it still stages the shared lock
//! mutation on the generation key. A transaction that called a hook is
//! therefore never read-only and degrades from one-phase to two-phase commit;
//! a failed transaction must be discarded so the fence is never committed. An
//! unchanged generation reuses the cached index list of this engine.
//!
//! Each hook returns the names of every matched index that declares a vector
//! field. The caller commits the transaction and then flushes exactly those
//! indexes, so the pending HNSW merges of a second or third index are never
//! missed.

use core::{mem::size_of, slice, str};
use std::{collections::BTreeMap, rc::Rc};

use anydb_base::{JsonbRef, TimeoutBudget, cpu, tso_physical_ms};
use anydb_fts::{GinDocKey, GinWriteKey};
use anydb_index::{
  ADJACENCY_TAG, Handle, KvHnsw, decode_adjacency, encode_vector as encode_hnsw_vector,
};
use anydb_kv::{KvClient, TiKvTxn};
use anydb_valkey_store::zset_sortable_encode;

mod posting;

use crate::{
  codec::norm_float,
  document::{Document, FieldValue},
  engine::SearchEngine,
  error::{Error, Result},
  index::{SearchIndex, check_field_type},
  index_stat::normalize_tag,
  jsondoc::{json_doc_from_raw, json_document},
  record::StoredDoc,
  schema::{FieldKind, FieldSource, FieldSpec, OnKind},
  schema_gen,
  sort::{delete_row, put_row},
  store::{FixedDocAlloc, TxnGinStore},
  vector::{VectorAlgo, validate_vector},
};

/// One modified hash field name and optional replacement payload (`None` deletes).
pub type HashFieldPatch = (Vec<u8>, Option<Vec<u8>>);

/// Index kinds claiming one document key.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexClaim {
  /// A Hash index claims the key.
  pub hash: bool,
  /// A JSON index claims the key.
  pub json: bool,
}

impl IndexClaim {
  /// Whether no registered index claims the key.
  #[inline]
  #[must_use]
  pub const fn is_empty(self) -> bool {
    !self.hash && !self.json
  }
}

/// Encoded width of one `FLOAT32` vector element.
const F32_BYTES: usize = size_of::<f32>();

/// One raw binary hash field and its value.
pub type RawHashField = (Vec<u8>, Vec<u8>);

impl<B: KvClient + Clone + 'static> SearchEngine<B> {
  /// Transactional hash-write hook over already typed field values.
  ///
  /// The caller owns the commit. After committing, flush every returned index
  /// so any pending HNSW merge becomes visible to KNN search.
  pub async fn on_hash_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    field_map: &BTreeMap<Box<str>, FieldValue>,
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let mut flush_li = Vec::new();
    for index in index_li.iter() {
      if index.on() != OnKind::Hash || !index.schema().matches_prefix(key) {
        continue;
      }
      let doc = Document {
        doc_id: index.resolve_doc_id(txn, key).await?,
        key: Box::from(key),
        field_map: field_map.clone(),
      };
      index
        .add_document(txn, &doc, TimeoutBudget::empty())
        .await?;
      push_flush_name(index, &mut flush_li);
    }
    Ok(flush_li)
  }

  /// Transactional hash-write hook over raw binary field bytes.
  ///
  /// Every matched index decodes the fields through its own schema, so a field
  /// that one index stores as text can still be a `dim * 4` byte little-endian
  /// `FLOAT32` vector for another index. A value that does not decode for one
  /// schema is skipped for that index only.
  pub async fn on_hash_raw_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    field_li: &[RawHashField],
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let mut flush_li = Vec::new();
    for index in index_li.iter() {
      if index.on() != OnKind::Hash || !index.schema().matches_prefix(key) {
        continue;
      }
      let doc = Document {
        doc_id: index.resolve_doc_id(txn, key).await?,
        key: Box::from(key),
        field_map: raw_hash_field_map(index, field_li),
      };
      index
        .add_document(txn, &doc, TimeoutBudget::empty())
        .await?;
      push_flush_name(index, &mut flush_li);
    }
    Ok(flush_li)
  }

  /// Incremental hash-write hook applying only modified fields onto already
  /// indexed documents. Returns `None` if any matched index has not indexed
  /// `key` yet so the caller can fall back to loading all hash fields.
  pub async fn on_hash_raw_patch(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    patch_li: &[HashFieldPatch],
  ) -> Result<Option<Vec<Box<str>>>> {
    let index_li = self.hook_index_li(txn).await?;
    let mut matched: Vec<(&SearchIndex, u64, StoredDoc)> = Vec::new();
    for index in index_li.iter() {
      if index.on() != OnKind::Hash || !index.schema().matches_prefix(key) {
        continue;
      }
      let Some(node_id) = index.node_of_key(txn, key).await? else {
        return Ok(None);
      };
      let Some(old) = index.read_doc(txn, node_id).await? else {
        return Ok(None);
      };
      matched.push((index, node_id, old));
    }
    let mut flush_li = Vec::new();
    for (index, node_id, old) in matched {
      let mut field_map = old.field_map.clone();
      apply_raw_hash_patch(index, &mut field_map, patch_li);
      let doc = Document {
        doc_id: old.doc_id,
        key: Box::from(key),
        field_map,
      };
      index
        .update_document(txn, &old, node_id, &doc, TimeoutBudget::empty())
        .await?;
      push_flush_name(index, &mut flush_li);
    }
    Ok(Some(flush_li))
  }

  /// Transactional JSON-write hook.
  ///
  /// The payload is parsed only after at least one JSON index claims the key,
  /// so a database without a matching index pays no decoding cost and accepts
  /// even a malformed payload. The caller owns the commit and then flushes
  /// every returned index.
  pub async fn on_json_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    raw: &[u8],
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let match_li = json_match_li(&index_li, key);
    if match_li.is_empty() {
      return Ok(Vec::new());
    }
    let doc = json_doc_from_raw(raw)?;
    self
      .apply_json_write(txn, key, &match_li, doc.as_ref())
      .await
  }

  /// Transactional JSON-write hook over one already validated document view.
  ///
  /// The JSON edit path hands over the document it just serialized, so the
  /// hook neither rereads the stored payload nor copies and revalidates the
  /// whole document. The caller owns the commit and then flushes every
  /// returned index.
  pub async fn on_json_ref_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    doc: JsonbRef<'_>,
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let match_li = json_match_li(&index_li, key);
    if match_li.is_empty() {
      return Ok(Vec::new());
    }
    self.apply_json_write(txn, key, &match_li, doc).await
  }

  /// Projects one validated document onto every matched JSON index.
  async fn apply_json_write(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    match_li: &[&SearchIndex],
    doc: JsonbRef<'_>,
  ) -> Result<Vec<Box<str>>> {
    let mut flush_li = Vec::new();
    for index in match_li {
      let doc_id = index.resolve_doc_id(txn, key).await?;
      let document = json_document(index, key, doc_id, doc);
      index
        .add_document(txn, &document, TimeoutBudget::empty())
        .await?;
      push_flush_name(index, &mut flush_li);
    }
    Ok(flush_li)
  }

  /// Transactional key-delete hook over a batch of keys.
  ///
  /// Checks `schema_gen_key` at most once per transaction and deduplicates
  /// index names needing post-commit flush.
  pub async fn on_key_li_delete(
    &self,
    txn: &mut TiKvTxn<B>,
    key_li: &[&[u8]],
  ) -> Result<Vec<Box<str>>> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let index_li = self.hook_index_li(txn).await?;
    let mut flush_li = Vec::new();
    for key in key_li {
      for index in index_li.iter() {
        if !index.schema().matches_prefix(key) {
          continue;
        }
        if index.remove_key(txn, key, TimeoutBudget::empty()).await? {
          push_flush_name(index, &mut flush_li);
        }
      }
    }
    Ok(flush_li)
  }

  /// Transactional key-delete hook.
  ///
  /// A key that no index ever stored changes no row and is not reported, so the
  /// caller can drop the transaction when it staged no other mutation.
  pub async fn on_key_delete(&self, txn: &mut TiKvTxn<B>, key: &[u8]) -> Result<Vec<Box<str>>> {
    self.on_key_delete_filter(txn, key, None).await
  }

  /// Transactional key-delete hook restricted to one document kind.
  ///
  /// A Hash write only has to remove the JSON document previously stored under
  /// the same key, and a JSON write only the Hash document. Keeping the index
  /// of the kind being written out of this removal avoids deleting and
  /// rewriting the same rows inside one transaction.
  pub async fn on_key_delete_kind(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    on: OnKind,
  ) -> Result<Vec<Box<str>>> {
    self.on_key_delete_filter(txn, key, Some(on)).await
  }

  /// Removes `key` from every matching index of `filter`, or of both kinds.
  async fn on_key_delete_filter(
    &self,
    txn: &mut TiKvTxn<B>,
    key: &[u8],
    filter: Option<OnKind>,
  ) -> Result<Vec<Box<str>>> {
    let index_li = self.hook_index_li(txn).await?;
    let mut flush_li = Vec::new();
    for index in index_li.iter() {
      if filter.is_some_and(|on| index.on() != on) || !index.schema().matches_prefix(key) {
        continue;
      }
      if index.remove_key(txn, key, TimeoutBudget::empty()).await? {
        push_flush_name(index, &mut flush_li);
      }
    }
    Ok(flush_li)
  }

  /// Index kinds claiming `key`, reusing the cached generation.
  pub async fn claim_key(&self, txn: &mut TiKvTxn<B>, key: &[u8]) -> Result<IndexClaim> {
    let mut claim_li = self.claim_key_li(txn, &[key]).await?;
    Ok(claim_li.pop().unwrap_or_default())
  }

  /// Claims for every key in one multi-key transaction, checking `schema_gen`
  /// at most once per transaction.
  pub async fn claim_key_li(
    &self,
    txn: &mut TiKvTxn<B>,
    key_li: &[&[u8]],
  ) -> Result<Vec<IndexClaim>> {
    let index_li = self.hook_index_li(txn).await?;
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      let mut claim = IndexClaim::default();
      for index in index_li.iter() {
        if !index.schema().matches_prefix(key) {
          continue;
        }
        match index.on() {
          OnKind::Hash => claim.hash = true,
          OnKind::Json => claim.json = true,
        }
      }
      out.push(claim);
    }
    Ok(out)
  }

  /// Index list of the current generation, skipping KV reads and shared locks
  /// once a database is observed with zero indexes until a schema bump occurs,
  /// and checking `schema_gen_key` at most once per transaction.
  async fn hook_index_li(&self, txn: &mut TiKvTxn<B>) -> Result<Rc<Vec<SearchIndex>>> {
    let scope = self.key().scope();
    let zero_key = schema_gen::ZERO_GEN_BIT
      | schema_gen::current_epoch(self.epoch.as_ref(), scope.org_id, scope.phys_db);
    if let Some(empty_li) = self.cached_index_li(zero_key) {
      return Ok(empty_li);
    }
    let txn_ts = txn.start_ts();
    if let Some(index_li) = self.cached_txn_index_li(txn_ts) {
      return Ok(index_li);
    }
    let Some(generation) = schema_gen::read_fenced(txn, &self.key().schema_gen_key()).await? else {
      let empty = Rc::new(Vec::new());
      self.cache_index_li(zero_key, 0, Rc::clone(&empty));
      return Ok(empty);
    };
    if let Some(index_li) = self.cached_index_li(generation) {
      self.cache_index_li(generation, txn_ts, Rc::clone(&index_li));
      return Ok(index_li);
    }
    let index_li = Rc::new(self.scan_index_li(txn).await?);
    self.cache_index_li(generation, txn_ts, Rc::clone(&index_li));
    Ok(index_li)
  }
}

/// JSON indexes claiming `key` in prefix-matching order.
fn json_match_li<'a>(index_li: &'a [SearchIndex], key: &[u8]) -> Vec<&'a SearchIndex> {
  index_li
    .iter()
    .filter(|index| index.on() == OnKind::Json && index.schema().matches_prefix(key))
    .collect()
}

/// Records one index name when its schema declares a vector field.
fn push_flush_name(index: &SearchIndex, flush_li: &mut Vec<Box<str>>) {
  if index
    .schema()
    .field_li
    .iter()
    .any(|spec| matches!(spec.kind, FieldKind::Vector { .. }))
  {
    flush_li.push(index.schema().name.clone());
  }
}

/// Projects raw hash field bytes onto the schema of one index.
///
/// Unknown fields stay as UTF-8 text for `RETURN`, mirroring a typed document
/// that carries every stored field. A value that does not decode for its
/// declared type is skipped for this index only.
fn raw_hash_field_map(
  index: &SearchIndex,
  field_li: &[RawHashField],
) -> BTreeMap<Box<str>, FieldValue> {
  let schema = index.schema();
  let mut map = BTreeMap::new();
  for (field, raw) in field_li {
    let Ok(name) = str::from_utf8(field) else {
      continue;
    };
    let mut matched = false;
    // Several attributes may read one source field under distinct aliases, so
    // every declaration whose source name matches receives the typed value.
    for spec in &schema.field_li {
      let source_match = match &spec.source {
        FieldSource::Key(key) => key.as_ref() == name,
        FieldSource::Json(_) => false,
      };
      if !source_match {
        continue;
      }
      matched = true;
      if let Some(value) = raw_field_value(&spec.kind, raw) {
        map.insert(spec.name.clone(), value);
      }
    }
    if !matched && let Ok(text) = str::from_utf8(raw) {
      map.insert(Box::from(name), FieldValue::Text(Box::from(text)));
    }
  }
  map
}

fn apply_raw_hash_patch(
  index: &SearchIndex,
  map: &mut BTreeMap<Box<str>, FieldValue>,
  patch_li: &[HashFieldPatch],
) {
  let schema = index.schema();
  for (field, raw_opt) in patch_li {
    let Ok(name) = str::from_utf8(field) else {
      continue;
    };
    let mut matched = false;
    for spec in &schema.field_li {
      let source_match = match &spec.source {
        FieldSource::Key(key) => key.as_ref() == name,
        FieldSource::Json(_) => false,
      };
      if !source_match {
        continue;
      }
      matched = true;
      match raw_opt
        .as_deref()
        .and_then(|raw| raw_field_value(&spec.kind, raw))
      {
        Some(value) => {
          map.insert(spec.name.clone(), value);
        }
        None => {
          map.remove(&spec.name);
        }
      }
    }
    if !matched {
      match raw_opt.as_deref().and_then(|raw| str::from_utf8(raw).ok()) {
        Some(text) => {
          map.insert(Box::from(name), FieldValue::Text(Box::from(text)));
        }
        None => {
          map.remove(name);
        }
      }
    }
  }
}

/// Decodes one raw hash value according to its declared field kind.
fn raw_field_value(kind: &FieldKind, raw: &[u8]) -> Option<FieldValue> {
  match kind {
    FieldKind::Text { .. } => str::from_utf8(raw)
      .ok()
      .map(|text| FieldValue::Text(Box::from(text))),
    FieldKind::Tag { .. } => str::from_utf8(raw)
      .ok()
      .map(|text| FieldValue::Tag(Box::from(text))),
    FieldKind::Numeric => str::from_utf8(raw)
      .ok()?
      .parse::<f64>()
      .ok()
      .filter(|value| value.is_finite())
      .map(FieldValue::Number),
    FieldKind::Vector { dim, .. } => raw_vector(raw, *dim).map(FieldValue::Vector),
  }
}

/// Decodes one `dim * 4` byte little-endian `FLOAT32` vector.
fn raw_vector(raw: &[u8], dim: usize) -> Option<Box<[f32]>> {
  if raw.len() != dim.checked_mul(F32_BYTES)? {
    return None;
  }
  let mut out = Vec::with_capacity(dim);
  let (chunk_li, rest) = raw.as_chunks::<F32_BYTES>();
  if !rest.is_empty() {
    return None;
  }
  for chunk in chunk_li {
    let value = f32::from_le_bytes(*chunk);
    if !value.is_finite() {
      return None;
    }
    out.push(value);
  }
  Some(out.into_boxed_slice())
}
