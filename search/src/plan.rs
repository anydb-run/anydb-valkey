//! Query planning and posting-set evaluation over one TiKV snapshot.
//!
//! A text leaf is tokenized once, before any document is visited, and every
//! posting lookup goes through the shared sharded GIN engine. Numeric and tag
//! leaves scan their own ordered posting rows, so evaluating a filter never
//! touches the document table.

use core::{future::Future, str::from_utf8};

use anydb_base::{TimeoutBudget, cpu, strinc};
use anydb_fts::DocSet;
use anydb_fts_core::{TsConfig, TsQuery, phraseto_tsquery, plainto_tsquery, to_tsvector};
use anydb_index::KvHnsw;
use anydb_kv::{KvClient, TiKvTxn};
use anydb_valkey_store::zset_sortable_encode;

use crate::{
  codec::{SCAN_PAGE, norm_float, prefix_fail},
  error::{Error, Result},
  index::SearchIndex,
  index_stat::normalize_tag,
  key::tag_of_posting_key,
  param::{ParamBag, ParamValue},
  query::{Bound, QueryExpr, TagAtom, TextKind},
  schema::{FieldKind, FieldSpec},
  store::TxnGinStore,
  vector::{decode_vector, distance, parse_vector_text},
};

/// One tokenized text leaf used by both matching and scoring.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TextLeaf {
  /// Fields the leaf is scoped to.
  pub field_id_li: Vec<u32>,
  /// Exact lexemes.
  pub term_li: Vec<Box<str>>,
  /// Optional prefix.
  pub prefix: Option<Box<str>>,
  /// Field weights aligned with `field_id_li`.
  pub weight_li: Vec<f64>,
}

/// Tokenizes one query into the leaves scoring needs.
///
/// Every field contributes its own leaf because `NOSTEM` fields use a
/// different tokenizer than the rest of the schema.
pub(crate) fn text_leaf_li(
  index: &SearchIndex,
  expr: &QueryExpr,
  verbatim: bool,
  no_stopwords: bool,
  infield_li: &[Box<str>],
) -> Result<Vec<TextLeaf>> {
  let mut out = Vec::new();
  collect_leaf_li(index, expr, verbatim, no_stopwords, infield_li, &mut out)?;
  Ok(out)
}

/// Picks the tokenizer applied to one field at query time.
fn field_tokenizer(
  index: &SearchIndex,
  spec: &FieldSpec,
  verbatim: bool,
  no_stopwords: bool,
) -> TsConfig {
  if verbatim || no_stopwords {
    TsConfig::Simple
  } else {
    spec.tokenizer(index.schema().tokenizer)
  }
}

fn collect_leaf_li(
  index: &SearchIndex,
  expr: &QueryExpr,
  verbatim: bool,
  no_stopwords: bool,
  infield_li: &[Box<str>],
  out: &mut Vec<TextLeaf>,
) -> Result<()> {
  match expr {
    QueryExpr::Text { field, kind } => {
      for field_id in text_field_id_li(index, field.as_deref(), infield_li)? {
        let spec = index
          .schema()
          .field_li
          .get(field_id as usize)
          .ok_or_else(|| Error::Schema(Box::from("field id out of range")))?;
        if spec.no_index {
          continue;
        }
        let tokenizer = field_tokenizer(index, spec, verbatim, no_stopwords);
        let (term_li, prefix) = match kind {
          TextKind::Term(text) | TextKind::Phrase(text) => (
            to_tsvector(text, tokenizer)
              .lexeme_li()
              .iter()
              .map(|lexeme| Box::from(lexeme.text()))
              .collect(),
            None,
          ),
          TextKind::Prefix(prefix) => (
            Vec::new(),
            Some(match TsQuery::prefix(prefix) {
              TsQuery::Prefix(ref normalized) => Box::from(normalized.as_str()),
              _ => prefix.clone(),
            }),
          ),
        };
        out.push(TextLeaf {
          field_id_li: vec![field_id],
          term_li,
          prefix,
          weight_li: vec![spec.kind.text_weight().map_or(1.0, f64::from)],
        });
      }
    }
    QueryExpr::And(item_li) | QueryExpr::Or(item_li) => {
      for item in item_li {
        collect_leaf_li(index, item, verbatim, no_stopwords, infield_li, out)?;
      }
    }
    // Negated terms exclude documents; they must not inflate relevance.
    QueryExpr::Not(_) => {}
    QueryExpr::All
    | QueryExpr::NumericRange { .. }
    | QueryExpr::TagAny { .. }
    | QueryExpr::VectorRange { .. } => {}
  }
  Ok(())
}

/// Resolves the text fields one leaf is scoped to.
pub(crate) fn text_field_id_li(
  index: &SearchIndex,
  field: Option<&str>,
  infield_li: &[Box<str>],
) -> Result<Vec<u32>> {
  if let Some(name) = field {
    return index.text_field_id_li(Some(name));
  }
  if infield_li.is_empty() {
    return index.text_field_id_li(None);
  }
  let mut out = Vec::with_capacity(infield_li.len());
  for name in infield_li {
    let (field_id, spec) = index.field(name)?;
    if !matches!(spec.kind, FieldKind::Text { .. }) {
      return Err(Error::FieldType {
        field: name.clone(),
        expected: "TEXT",
      });
    }
    out.push(field_id);
  }
  Ok(out)
}

/// Builds the shared `TsQuery` of one text leaf.
pub(crate) fn leaf_tsquery(kind: &TextKind, tokenizer: TsConfig) -> Result<TsQuery> {
  Ok(match kind {
    TextKind::Term(text) => plainto_tsquery(text, tokenizer)?,
    TextKind::Prefix(prefix) => TsQuery::prefix(prefix),
    TextKind::Phrase(text) => phraseto_tsquery(text, tokenizer)?,
  })
}

/// Query-wide inputs shared by every recursive evaluation step.
pub(crate) struct QueryCtx<'a> {
  /// Target index.
  pub index: &'a SearchIndex,
  /// `VERBATIM` forces the simple tokenizer.
  pub verbatim: bool,
  /// `NOSTOPWORDS` forces the simple tokenizer.
  pub no_stopwords: bool,
  /// `INFIELDS` restriction.
  pub infield_li: &'a [Box<str>],
  /// Bound parameters.
  pub param_bag: &'a ParamBag,
  /// Statement budget.
  pub budget: TimeoutBudget,
}

impl QueryCtx<'_> {
  /// Tokenizer applied to one field at query time.
  fn field_tokenizer(&self, spec: &FieldSpec) -> TsConfig {
    field_tokenizer(self.index, spec, self.verbatim, self.no_stopwords)
  }

  /// Evaluates one filter expression into a document set.
  ///
  /// The recursive branches box their child future so one query plan does not
  /// produce an infinitely sized async body.
  pub(crate) fn eval<'a, B: KvClient + Clone + 'static>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    expr: &'a QueryExpr,
  ) -> impl Future<Output = Result<DocSet>> + 'a {
    Box::pin(async move {
      cpu::checkpoint()?;
      let index = self.index;
      let budget = self.budget;
      match expr {
        QueryExpr::All => all_doc_set(index, &mut *txn).await,
        QueryExpr::Text { field, kind } => {
          let field_id_li = text_field_id_li(index, field.as_deref(), self.infield_li)?;
          let mut out = DocSet::new();
          for field_id in field_id_li {
            let spec = index
              .schema()
              .field_li
              .get(field_id as usize)
              .ok_or_else(|| Error::Schema(Box::from("field id out of range")))?;
            if spec.no_index {
              continue;
            }
            let query = leaf_tsquery(kind, self.field_tokenizer(spec))?;
            if is_empty_query(&query) {
              continue;
            }
            let gin = index.gin(field_id, spec)?;
            let mut store = TxnGinStore::new(&mut *txn);
            let doc_id_li = gin.search(&mut store, &query, budget).await?;
            for doc_id in doc_id_li {
              out.insert(doc_id);
            }
          }
          Ok(out)
        }
        QueryExpr::NumericRange { field, min, max } => {
          numeric_set(index, &mut *txn, field, *min, *max).await
        }
        QueryExpr::TagAny { field, atom_li } => tag_set(index, &mut *txn, field, atom_li).await,
        QueryExpr::VectorRange {
          field,
          radius,
          param,
        } => {
          let (field_id, spec) = index.field(field)?;
          let (dim, metric) = match &spec.kind {
            FieldKind::Vector { dim, metric, .. } => (*dim, *metric),
            _ => {
              return Err(Error::FieldType {
                field: field.clone(),
                expected: "VECTOR",
              });
            }
          };
          let value = resolve_param(self.param_bag, param, dim)?;
          // A radius query needs every vector inside the ball. Scanning the
          // stored vectors is exact and independent of the document count,
          // unlike a `k`-bounded graph search whose `ef` would grow with the
          // whole index.
          let mut out = DocSet::new();
          scan_vector_field(index, &mut *txn, field_id, dim, |node_id, vector| {
            if distance(metric, &value, vector)? <= *radius {
              out.insert(node_id);
            }
            Ok(())
          })
          .await?;
          Ok(out)
        }
        QueryExpr::And(item_li) => {
          if item_li.is_empty() {
            return Ok(DocSet::new());
          }
          let mut out = self.eval(&mut *txn, &item_li[0]).await?;
          for item in &item_li[1..] {
            cpu::checkpoint()?;
            if out.is_empty() {
              break;
            }
            let other = self.eval(&mut *txn, item).await?;
            out.and_assign(&other);
          }
          Ok(out)
        }
        QueryExpr::Or(item_li) => {
          let mut out = DocSet::new();
          for item in item_li {
            cpu::checkpoint()?;
            let other = self.eval(&mut *txn, item).await?;
            out.or_assign(&other);
          }
          Ok(out)
        }
        QueryExpr::Not(inner) => {
          let mut universe = all_doc_set(index, &mut *txn).await?;
          let excluded = self.eval(&mut *txn, inner).await?;
          universe.difference_assign(&excluded);
          Ok(universe)
        }
      }
    })
  }
}

fn is_empty_query(query: &TsQuery) -> bool {
  matches!(query, TsQuery::And(item_li) if item_li.is_empty())
}

/// Resolves one vector parameter.
pub(crate) fn resolve_param(param_bag: &ParamBag, name: &str, dim: usize) -> Result<Vec<f32>> {
  match param_bag.get(name) {
    // A text vector that happens to be exactly `dim * 4` bytes would decode as
    // a binary little-endian payload and silently produce wrong values, so an
    // unambiguous textual form is parsed first. Every other blob keeps the
    // standard `dim * 4` byte little-endian `f32` decoding.
    Some(ParamValue::Blob(raw)) => {
      if let Some(value) = text_param_vector(raw, dim) {
        return Ok(value);
      }
      decode_vector(raw, dim)
    }
    Some(ParamValue::Text(text)) => parse_vector_text(text, dim),
    None => Err(Error::MissingParam(Box::from(name))),
  }
}

/// Parses a blob that spells an explicit textual vector.
///
/// Only a bracketed list or a string made solely of decimal-vector characters
/// qualifies, and the parsed element count must match `dim`. Any other blob is
/// left to the binary decoder.
fn text_param_vector(raw: &[u8], dim: usize) -> Option<Vec<f32>> {
  let text = from_utf8(raw).ok()?;
  let trimmed = text.trim();
  let bracketed = trimmed.len() >= 2 && trimmed.starts_with('[') && trimmed.ends_with(']');
  let numeric = text.bytes().all(|byte| {
    byte.is_ascii_digit()
      || matches!(
        byte,
        b'+' | b'-' | b'.' | b'e' | b'E' | b',' | b' ' | b'\t' | b'\n' | b'\r'
      )
  });
  if !bracketed && !numeric {
    return None;
  }
  parse_vector_text(text, dim).ok()
}

/// Every live document of one index.
pub(crate) async fn all_doc_set<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
) -> Result<DocSet> {
  let prefix = index.key().doc_prefix(index.index_id());
  let end = strinc(&prefix).ok_or_else(prefix_fail)?;
  let mut cursor = prefix;
  let mut out = DocSet::new();
  loop {
    cpu::checkpoint()?;
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, _) in page {
      cpu::checkpoint()?;
      out.insert(node_of_posting_key(&key)?);
    }
    if short {
      break;
    }
  }
  Ok(out)
}

/// Numeric posting range of one field.
async fn numeric_set<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field: &str,
  min: Option<Bound>,
  max: Option<Bound>,
) -> Result<DocSet> {
  let (field_id, spec) = index.field(field)?;
  if !matches!(spec.kind, FieldKind::Numeric) {
    return Err(Error::FieldType {
      field: Box::from(field),
      expected: "NUMERIC",
    });
  }
  let base = index.key().numeric_prefix(index.index_id(), field_id);
  let begin = match min {
    Some(bound) => numeric_bound_key(&base, bound, true),
    None => base.clone(),
  };
  let end = match max {
    Some(bound) => numeric_bound_key(&base, bound, false),
    None => strinc(&base).ok_or_else(prefix_fail)?,
  };
  if begin >= end {
    return Ok(DocSet::new());
  }
  let mut cursor = begin;
  let mut out = DocSet::new();
  loop {
    cpu::checkpoint()?;
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, _) in page {
      cpu::checkpoint()?;
      out.insert(node_of_posting_key(&key)?);
    }
    if short {
      break;
    }
  }
  Ok(out)
}

/// Builds the lower or upper sortable key of one numeric bound.
fn numeric_bound_key(base: &[u8], bound: Bound, lower: bool) -> Vec<u8> {
  let sortable = zset_sortable_encode(norm_float(bound.value));
  let mut key = base.to_vec();
  let sortable = if lower {
    if bound.inclusive {
      sortable
    } else {
      sortable.saturating_add(1)
    }
  } else if bound.inclusive {
    sortable.saturating_add(1)
  } else {
    sortable
  };
  key.extend_from_slice(&sortable.to_be_bytes());
  key
}

/// Tag posting set of one field.
async fn tag_set<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field: &str,
  atom_li: &[TagAtom],
) -> Result<DocSet> {
  let (field_id, spec) = index.field(field)?;
  let Some((_, case_sensitive)) = spec.kind.tag_cfg() else {
    return Err(Error::FieldType {
      field: Box::from(field),
      expected: "TAG",
    });
  };
  let mut out = DocSet::new();
  for atom in atom_li {
    cpu::checkpoint()?;
    let value = normalize_tag(&atom.value, case_sensitive);
    if atom.prefix {
      scan_tag_prefix(index, txn, field_id, value.as_bytes(), &mut out).await?;
    } else {
      let prefix = index
        .key()
        .tag_value_prefix(index.index_id(), field_id, value.as_bytes())?;
      scan_tag_range(txn, &prefix, &mut out).await?;
    }
  }
  Ok(out)
}

async fn scan_tag_range<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
  out: &mut DocSet,
) -> Result<()> {
  scan_posting_page(txn, prefix, out).await
}

/// Scans every tag posting of one field and keeps matching prefixes.
async fn scan_tag_prefix<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field_id: u32,
  value_prefix: &[u8],
  out: &mut DocSet,
) -> Result<()> {
  let base = index.key().tag_prefix(index.index_id(), field_id);
  let end = strinc(&base).ok_or_else(prefix_fail)?;
  let mut cursor = base.clone();
  loop {
    cpu::checkpoint()?;
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, _) in page {
      cpu::checkpoint()?;
      let node_id = node_of_posting_key(&key)?;
      let tag = tag_of_posting_key(&key, &base)?;
      if tag.starts_with(value_prefix) {
        out.insert(node_id);
      }
    }
    if short {
      break;
    }
  }
  Ok(())
}

async fn scan_posting_page<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
  out: &mut DocSet,
) -> Result<()> {
  let end = strinc(prefix).ok_or_else(prefix_fail)?;
  let mut cursor = prefix.to_vec();
  loop {
    cpu::checkpoint()?;
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, _) in page {
      cpu::checkpoint()?;
      out.insert(node_of_posting_key(&key)?);
    }
    if short {
      break;
    }
  }
  Ok(())
}

/// Streams every persisted vector row of one field through `visit`.
pub(crate) async fn scan_vector_field<B: KvClient + Clone + 'static, F>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field_id: u32,
  dim: usize,
  mut visit: F,
) -> Result<()>
where
  F: FnMut(u64, &[f32]) -> Result<()>,
{
  let prefix = index.vector_tag_prefix(field_id);
  let end = strinc(&prefix).ok_or_else(prefix_fail)?;
  let mut cursor = prefix;
  loop {
    cpu::checkpoint()?;
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, raw) in page {
      cpu::checkpoint()?;
      // Persisted vector rows store `scatter(node)`, unlike `all_doc_set`.
      let node_id = KvHnsw::unscatter(node_of_posting_key(&key)?);
      let vector = anydb_index::decode_vector(&raw)?;
      if vector.len() == dim {
        visit(node_id, &vector)?;
      }
    }
    if short {
      break;
    }
  }
  Ok(())
}

/// Builds the next scan cursor after one key.
pub(crate) fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = key.to_vec();
  out.push(0);
  out
}

/// Extracts the trailing internal node of one posting key.
fn node_of_posting_key(key: &[u8]) -> Result<u64> {
  let start = key
    .len()
    .checked_sub(8)
    .ok_or_else(|| Error::Corrupt(Box::from("posting key width")))?;
  let raw: [u8; 8] = key[start..]
    .try_into()
    .map_err(|_| Error::Corrupt(Box::from("posting key width")))?;
  Ok(u64::from_be_bytes(raw))
}
