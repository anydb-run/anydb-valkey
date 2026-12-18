use core::{fmt, result::Result as CoreResult};

use anydb_base::Error as BaseError;
use anydb_valkey_store::Error as StoreError;
use thiserror::Error;

/// Valkey JSON document failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// The Valkey store layout rejected a key or payload.
  #[error(transparent)]
  Store(#[from] StoreError),
  /// The JSON text is malformed or cannot be serialized.
  #[error("SYNTAXERR invalid json document: {0}")]
  Text(String),
  /// The JSONPath query is malformed or uses an unsupported form.
  #[error("SYNTAXERR invalid json path: {0}")]
  Path(String),
  /// The path selected no value.
  #[error("NONEXISTENT json path does not exist")]
  PathNotFound,
  /// More than one value matched a single-value command.
  #[error("WRONGTYPE json path must select exactly one value")]
  PathMulti,
  /// The selected value is not an integer.
  #[error("WRONGTYPE json value is not an integer")]
  NotInteger,
  /// The selected value is not a number.
  #[error("WRONGTYPE json value is not a number")]
  NotNumber,
  /// The selected value is not a string.
  #[error("WRONGTYPE json value is not a string")]
  NotString,
  /// The selected value is not an array.
  #[error("WRONGTYPE json value is not an array")]
  NotArray,
  /// The selected value is not an object.
  #[error("WRONGTYPE json value is not an object")]
  NotObject,
  /// The selected value is not a boolean.
  #[error("WRONGTYPE json value is not a boolean")]
  NotBool,
  /// An array index leaves the valid range.
  #[error("OUTOFBOUNDARIES json array index is out of range")]
  IndexRange,
  /// Arithmetic on JSON numbers overflowed its result type.
  #[error("OVERFLOW json number overflow")]
  Overflow,
  /// A missing key can only be created through the root path.
  #[error("NONEXISTENT json document must be created at the root path")]
  RootCreation,
}

impl Error {
  /// Rejects an internally inconsistent layout that a validated JSONB value
  /// can never expose.
  #[inline]
  pub(crate) fn layout() -> Self {
    Self::Base(BaseError::InvalidText("jsonb layout is inconsistent"))
  }

  /// Wraps a parser error as a one-line RESP-safe document error.
  #[inline]
  pub(crate) fn text(err: impl fmt::Display) -> Self {
    Self::Text(err.to_string().replace(['\r', '\n'], " "))
  }
}

/// Result alias for Valkey JSON operations.
pub type Result<T> = CoreResult<T, Error>;
