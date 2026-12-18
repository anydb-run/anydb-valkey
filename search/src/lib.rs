//! Valkey 9 `FT.*` full-text search persisted in TiKV.
//!
//! Schemas, document rows, tokenized postings, tag and numeric postings and the
//! HNSW graph all live in TiKV through [`anydb_fts::ShardedGin`] and
//! [`anydb_index::KvHnswIndex`]. The engine keeps no in-memory index island:
//! every node resolves the same rows from the shared cluster, so a schema
//! created on one instance and a document written on another are immediately
//! visible to the next `FT.SEARCH`.
//!
//! [`SearchEngine`] owns only the keyspace binding and the org/database
//! scope. [`SearchIndex`] is a stateless view of one persisted definition, and
//! the transactional hooks `on_hash_write` / `on_json_write` / `on_key_delete`
//! keep the indexes synchronized with live Hash and JSON mutations.

#![cfg_attr(docsrs, feature(doc_cfg))]

use anydb_index::VectorMetric;

mod aggregate;
mod arg;
mod cfg;
mod cmd;
mod codec;
mod cursor;
mod cursor_engine;
mod document;
mod engine;
mod engine_alias;
mod error;
mod expr;
mod hook;
mod index;
mod index_stat;
mod jsondoc;
mod key;
mod lex;
mod option;
mod param;
mod plan;
mod query;
mod rank;
mod record;
mod scan;
mod schema;
mod schema_gen;
mod search;
mod search_knn;
mod sort;
mod store;
mod value;
mod vector;

pub use aggregate::{
  AggPipeline, AggRow, AggStage, AggregateReply, ApplyStage, GroupStage, ReduceFunc, ReduceSpec,
  aggregate,
};
pub use cfg::{SearchCfg, document_vector, parse_query};
pub use cursor::{
  CursorKind, CursorSeed, CursorState, DEFAULT_CURSOR_EXPIRES_MS, DEFAULT_CURSOR_MAX_IDLE_MS,
};
pub use document::{Document, FieldValue};
pub use engine::{CursorReply, IndexInfo, SearchEngine, SearchEngineScope};
pub use error::{Error, Result};
pub use expr::{BinOp, Expr, FuncKind, UnOp};
pub use hook::{IndexClaim, RawHashField};
pub use index::SearchIndex;
pub use key::{
  RowScope, SEARCH_META_ROOT_TAG, SEARCH_META_VERSION, ValkeySearchKey, parse_schema_gen_key,
};
pub use option::{Limit, NumericFilter, ReturnSpec, SearchOption, SortOrder, SortSpec};
pub use param::{ParamBag, ParamValue};
pub use query::{
  Bound, KnnClause, MAX_KNN_K, MAX_QUERY_DEPTH, MAX_QUERY_LEN, MAX_QUERY_NODE, MAX_QUERY_TOKEN,
  ParsedQuery, QueryExpr, TagAtom, TextKind,
};
pub use rank::ScoringMode;
pub use record::ROW_FORMAT_VER;
pub use schema::{
  DEFAULT_HNSW_EF_CONSTRUCTION, DEFAULT_HNSW_EF_RUNTIME, DEFAULT_HNSW_M, FieldKind, FieldSource,
  FieldSpec, IndexSchema, JsonStep, MAX_FIELD_CNT, MAX_INDEX_NAME_LEN, MAX_VECTOR_DIM, OnKind,
};
pub use schema_gen::{EPOCH_SHARD_CNT, SchemaEpoch, bump_local as bump_local_schema_gen};
pub use search::{SCORE_FIELD, SearchHit, SearchReply};
pub use value::AggValue;
pub use vector::{VectorAlgo, distance as vector_distance, parse_vector_metric};

impl FieldKind {
  /// Distance metric name reported by `FT.INFO`.
  #[must_use]
  pub const fn vector_metric_name(&self) -> Option<&'static str> {
    match self {
      Self::Vector { metric, .. } => Some(match metric {
        VectorMetric::Cosine => "COSINE",
        VectorMetric::L2 => "L2",
        VectorMetric::InnerProduct => "IP",
      }),
      _ => None,
    }
  }
}
