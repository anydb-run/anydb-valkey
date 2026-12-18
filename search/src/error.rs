//! Failures raised by the Valkey `FT.*` layer.

use core::result::Result as CoreResult;

use anydb_base::Error as BaseError;
use anydb_fts::Error as FtsError;
use anydb_fts_core::TsError;
use anydb_index::Error as IndexError;
use anydb_kv::KvError;
use thiserror::Error;

/// Valkey Search configuration, index and query failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// The shared GIN engine rejected the index identity or a posting row.
  #[error(transparent)]
  Fts(#[from] FtsError),
  /// The multilingual tokenizer rejected a document or query.
  #[error(transparent)]
  Ts(#[from] TsError),
  /// The persisted HNSW index rejected a vector or graph row.
  #[error(transparent)]
  Index(#[from] IndexError),
  /// The TiKV transaction or client failed.
  #[error(transparent)]
  Kv(#[from] KvError),
  /// The shared Valkey keyspace rejected a fence read or row layout.
  #[error(transparent)]
  Store(#[from] anydb_valkey_store::Error),
  /// The persisted database map no longer matches the engine binding.
  #[error("valkey database epoch changed")]
  DbEpochMismatch,
  /// The index name is empty, too long or carries a reserved prefix.
  #[error("invalid valkey search index name")]
  InvalidName,
  /// An index with the same name is already registered.
  #[error("search index `{0}` already exists")]
  IndexExists(Box<str>),
  /// The requested index is not registered.
  #[error("search index `{0}` does not exist")]
  IndexMissing(Box<str>),
  /// The schema declaration is malformed or internally inconsistent.
  #[error("invalid search schema: {0}")]
  Schema(Box<str>),
  /// A persisted metadata or document row does not follow its layout.
  #[error("corrupt search row: {0}")]
  Corrupt(Box<str>),
  /// A query references a field that is absent from the schema.
  #[error("unknown search field `{0}`")]
  UnknownField(Box<str>),
  /// A document field value does not match its declared schema type.
  #[error("field `{field}` expects {expected}")]
  FieldType {
    /// Offending field.
    field: Box<str>,
    /// Declared type name.
    expected: &'static str,
  },
  /// A numeric document field is `NaN` or infinite.
  #[error("field `{0}` is not a finite number")]
  InvalidNumber(Box<str>),
  /// A vector element is `NaN` or infinite.
  #[error("vector element {0} is not finite")]
  VectorNotFinite(usize),
  /// A vector does not match the declared dimension.
  #[error("vector dimension mismatch: expected {expected}, got {got}")]
  VectorDim {
    /// Schema dimension.
    expected: usize,
    /// Supplied dimension.
    got: usize,
  },
  /// A KNN or range query references a missing parameter.
  #[error("missing query parameter `{0}`")]
  MissingParam(Box<str>),
  /// A query parameter payload cannot be decoded.
  #[error("invalid query parameter `{0}`")]
  InvalidParam(Box<str>),
  /// The query text does not follow the supported grammar.
  #[error("query syntax error: {0}")]
  QuerySyntax(Box<str>),
  /// The query exceeds the bounded nesting depth.
  #[error("query exceeds maximum nesting depth")]
  QueryDepth,
  /// The query exceeds the bounded token budget.
  #[error("query exceeds maximum token count")]
  QueryTokenLimit,
  /// The aggregate pipeline does not follow the supported grammar.
  #[error("aggregate syntax error: {0}")]
  AggregateSyntax(Box<str>),
  /// A sort key cannot be compared.
  #[error("unknown sort field `{0}`")]
  SortField(Box<str>),
  /// A stored value carries an unexpected runtime type.
  #[error("value type mismatch for `{0}`")]
  ValueType(Box<str>),
  /// A command argument is outside the accepted grammar.
  #[error("search argument `{0}` is invalid")]
  InvalidArg(Box<str>),
  /// The command is recognized but its requested operation is unsupported.
  #[error("unsupported search operation: {0}")]
  Unsupported(Box<str>),
  /// A stable document number is already bound to a different key.
  #[error("document number {0} is already bound to another key")]
  DuplicateDocId(u64),
  /// A document key does not match any prefix declared by the index.
  #[error("document key `{0}` does not match any index prefix")]
  PrefixMismatch(Box<str>),
  /// The requested cursor does not exist or was already consumed.
  #[error("search cursor `{0}` does not exist")]
  CursorMissing(Box<str>),
}

/// Result alias for Valkey Search operations.
pub type Result<T> = CoreResult<T, Error>;
