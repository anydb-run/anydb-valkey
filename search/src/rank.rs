//! BM25 and TF-IDF scoring over persisted posting statistics.
//!
//! Term frequency and document length come from the stored `TsVector` of each
//! document. Document frequency is read once per `(field, term)` pair, and the
//! average field length is read from an O(1) statistics row, so a query never
//! recomputes the vocabulary-wide average per hit.

use anydb_base::{TimeoutBudget, cpu};
use anydb_fts::codec::decode_vector;
use anydb_fts_core::TsVector;
use anydb_kv::{KvClient, TiKvTxn};
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  index::SearchIndex,
  plan::TextLeaf,
  record::FieldStat,
  store::{TxnGinStore, batch_get_chunk},
};

/// Document frequency keyed by field and term (or prefix).
type DfMap = HashMap<(u32, Box<str>), u32>;

/// Text scoring model selected by `SCORER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScoringMode {
  /// Okapi BM25 with `k1 = 1.2`, `b = 0.75`.
  #[default]
  Bm25,
  /// Classic term-frequency inverse-document-frequency.
  TfIdf,
  /// TF-IDF normalized by the document length.
  TfIdfDocNorm,
  /// Disjunction maximum over term scores.
  DisMax,
  /// Raw term frequency.
  DocScore,
}

impl ScoringMode {
  /// Parses one `SCORER` argument.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("BM25")
      || raw.eq_ignore_ascii_case("BM25STD")
      || raw.eq_ignore_ascii_case("BM25-STD")
    {
      Some(Self::Bm25)
    } else if raw.eq_ignore_ascii_case("TFIDF") || raw.eq_ignore_ascii_case("TF-IDF") {
      Some(Self::TfIdf)
    } else if raw.eq_ignore_ascii_case("TFIDF.DOCNORM") || raw.eq_ignore_ascii_case("TFIDF-DOCNORM")
    {
      Some(Self::TfIdfDocNorm)
    } else if raw.eq_ignore_ascii_case("DISMAX") {
      Some(Self::DisMax)
    } else if raw.eq_ignore_ascii_case("DOCSCORE") {
      Some(Self::DocScore)
    } else {
      None
    }
  }
}

const K1: f64 = 1.2;
const B: f64 = 0.75;

/// Scores every candidate node of one query.
pub(crate) async fn score_node_li<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  leaf_li: &[TextLeaf],
  node_li: &[u64],
  mode: ScoringMode,
  budget: TimeoutBudget,
) -> Result<HashMap<u64, f64>> {
  if leaf_li.is_empty() || node_li.is_empty() {
    return Ok(HashMap::new());
  }
  let (doc_cnt, _) = index.index_stat(txn).await?;
  let field_id_li = used_field_li(leaf_li);
  let mut field_stat_map: HashMap<u32, FieldStat> = HashMap::new();
  for field_id in &field_id_li {
    cpu::checkpoint()?;
    field_stat_map.insert(*field_id, index.field_stat(txn, *field_id).await?);
  }
  let doc_vector_map = load_doc_vector_map(index, txn, &field_id_li, node_li).await?;
  let df_map = document_freq_map(index, txn, leaf_li, budget).await?;
  let mut out = HashMap::with_capacity(node_li.len());
  for &node_id in node_li {
    cpu::checkpoint()?;
    let mut total = 0.0_f64;
    for leaf in leaf_li {
      for (field_id, weight) in leaf.field_id_li.iter().zip(&leaf.weight_li) {
        let Some(vector) = doc_vector_map.get(&(*field_id, node_id)) else {
          continue;
        };
        let doc_len = doc_len(vector);
        let field_stat = field_stat_map.get(field_id).copied().unwrap_or_default();
        let ctx = ScoreCtx {
          doc_cnt,
          field_stat,
          df_map: &df_map,
          mode,
        };
        let leaf_score = score_field(leaf, *field_id, vector, doc_len, &ctx);
        total += leaf_score * weight;
      }
    }
    out.insert(node_id, total);
  }
  Ok(out)
}

fn used_field_li(leaf_li: &[TextLeaf]) -> Vec<u32> {
  let mut field_id_li = Vec::new();
  for leaf in leaf_li {
    for field_id in &leaf.field_id_li {
      if !field_id_li.contains(field_id) {
        field_id_li.push(*field_id);
      }
    }
  }
  field_id_li
}

async fn load_doc_vector_map<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field_id_li: &[u32],
  node_li: &[u64],
) -> Result<HashMap<(u32, u64), TsVector>> {
  let mut out = HashMap::with_capacity(node_li.len());
  for field_id in field_id_li {
    cpu::checkpoint()?;
    let spec = index
      .schema()
      .field_li
      .get(*field_id as usize)
      .ok_or_else(|| Error::Schema(Box::from("field id out of range")))?;
    let gin = index.gin(*field_id, spec)?;
    let key_space = gin.key();
    let key_li: Vec<Vec<u8>> = node_li
      .iter()
      .map(|node_id| key_space.doc_vector_key(*node_id))
      .collect();
    let raw_li = batch_get_chunk(txn, &key_li).await?;
    for (node_id, raw) in node_li.iter().zip(raw_li) {
      cpu::checkpoint()?;
      let Some(raw) = raw else {
        continue;
      };
      out.insert((*field_id, *node_id), decode_vector(&raw)?);
    }
  }
  Ok(out)
}

async fn document_freq_map<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  leaf_li: &[TextLeaf],
  budget: TimeoutBudget,
) -> Result<DfMap> {
  let mut out = HashMap::new();
  for leaf in leaf_li {
    cpu::checkpoint()?;
    for field_id in &leaf.field_id_li {
      cpu::checkpoint()?;
      let spec = index
        .schema()
        .field_li
        .get(*field_id as usize)
        .ok_or_else(|| Error::Schema(Box::from("field id out of range")))?;
      let gin = index.gin(*field_id, spec)?;
      let mut store = TxnGinStore::new(&mut *txn);
      // The miss check reads the map before the scan, so a repeated term pays
      // one hash probe instead of a second inverted-index pass.
      if let Some(prefix) = &leaf.prefix
        && !out.contains_key(&(*field_id, prefix.clone()))
      {
        let len = gin.prefix_doc_set(&mut store, prefix, budget).await?.len();
        let df = u32::try_from(len)
          .map_err(|_| Error::Corrupt(Box::from("document frequency overflow")))?;
        out.insert((*field_id, prefix.clone()), df);
      }
      for term in &leaf.term_li {
        cpu::checkpoint()?;
        if out.contains_key(&(*field_id, term.clone())) {
          continue;
        }
        let len = gin.lexeme_doc_set(&mut store, term, budget).await?.len();
        let df = u32::try_from(len)
          .map_err(|_| Error::Corrupt(Box::from("document frequency overflow")))?;
        out.insert((*field_id, term.clone()), df);
      }
    }
  }
  Ok(out)
}

/// Inputs shared by every term of one document and field.
struct ScoreCtx<'a> {
  doc_cnt: u64,
  field_stat: FieldStat,
  df_map: &'a DfMap,
  mode: ScoringMode,
}

fn score_field(
  leaf: &TextLeaf,
  field_id: u32,
  vector: &TsVector,
  doc_len: u64,
  ctx: &ScoreCtx<'_>,
) -> f64 {
  let avg_len = ctx.field_stat.average_len();
  let mut total = 0.0_f64;
  let mut best = 0.0_f64;
  if let Some(prefix) = &leaf.prefix {
    let mut term_freq = 0_u64;
    for lexeme in vector.lexeme_li() {
      if lexeme.text().starts_with(prefix.as_ref()) {
        term_freq = term_freq.saturating_add(lexeme.position_cnt() as u64);
      }
    }
    if term_freq > 0 {
      let doc_freq = ctx
        .df_map
        .get(&(field_id, prefix.clone()))
        .copied()
        .unwrap_or(0);
      let score = term_score(ctx.mode, ctx.doc_cnt, doc_freq, term_freq, doc_len, avg_len);
      total += score;
      best = best.max(score);
    }
  }
  for term in &leaf.term_li {
    let term_freq = vector
      .lexeme_li()
      .iter()
      .find(|lexeme| lexeme.text() == term.as_ref())
      .map_or(0, |lexeme| lexeme.position_cnt() as u64);
    if term_freq == 0 {
      continue;
    }
    let doc_freq = ctx
      .df_map
      .get(&(field_id, term.clone()))
      .copied()
      .unwrap_or(0);
    let score = term_score(ctx.mode, ctx.doc_cnt, doc_freq, term_freq, doc_len, avg_len);
    total += score;
    best = best.max(score);
  }
  if ctx.mode == ScoringMode::DisMax {
    best
  } else {
    total
  }
}

fn doc_len(vector: &TsVector) -> u64 {
  vector
    .lexeme_li()
    .iter()
    .map(|lexeme| (lexeme.position_cnt() as u64).max(1))
    .sum()
}

fn term_score(
  mode: ScoringMode,
  doc_cnt: u64,
  doc_freq: u32,
  term_freq: u64,
  doc_len: u64,
  avg_len: f64,
) -> f64 {
  let n = doc_cnt.max(1) as f64;
  let df = f64::from(doc_freq).max(0.5);
  let tf = term_freq as f64;
  match mode {
    ScoringMode::Bm25 => {
      let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
      let norm = K1 * (1.0 - B + B * (doc_len as f64) / avg_len);
      idf * (tf * (K1 + 1.0)) / (tf + norm)
    }
    ScoringMode::TfIdf => {
      let idf = ((n + 1.0) / (df + 1.0)).ln() + 1.0;
      tf * idf
    }
    ScoringMode::TfIdfDocNorm => {
      let idf = ((n + 1.0) / (df + 1.0)).ln() + 1.0;
      tf * idf / (doc_len.max(1) as f64)
    }
    ScoringMode::DocScore => tf,
    ScoringMode::DisMax => {
      let idf = ((n + 1.0) / (df + 1.0)).ln() + 1.0;
      tf * idf
    }
  }
}
