//! Valkey server failures crossing the listener, session and ACL layers.

use core::result::Result as CoreResult;
use std::io::Error as IoError;

use anydb_base::Error as BaseError;
use anydb_kv::KvError;
use anydb_valkey_proto::Error as RespError;
use anydb_valkey_queue::Error as QueueError;
use anydb_valkey_search::Error as SearchError;
use anydb_valkey_store::Error as StoreError;
use thiserror::Error;

/// Valkey server wiring failures.
#[derive(Debug, Error)]
pub enum Error {
  /// Engine-level validation failed.
  #[error(transparent)]
  Base(#[from] BaseError),
  /// RESP framing rejected a client frame.
  #[error(transparent)]
  Resp(#[from] RespError),
  /// The transport failed.
  #[error(transparent)]
  Io(#[from] IoError),
  /// The Valkey metadata store failed.
  #[error(transparent)]
  Store(#[from] StoreError),
  /// The Valkey search engine failed.
  #[error(transparent)]
  Search(#[from] SearchError),
  /// The control catalog coordination operation failed.
  #[error(transparent)]
  Catalog(#[from] anydb_catalog::Error),
  /// The shared control plane operation failed.
  #[error(transparent)]
  Admin(#[from] anydb_admin_core::Error),
  /// The listener received a login for another engine.
  #[error("valkey listener received a foreign engine login")]
  ForeignEngine,
  /// The transport is not served by the Valkey listener.
  #[error("valkey UDS transport is not wired yet")]
  Uds,
  /// Idle resumption is not wired.
  #[error("valkey idle resumption is not wired yet")]
  Resume,
  /// The RESP stream violated a protocol invariant.
  #[error("valkey protocol violation: {0}")]
  Protocol(&'static str),
  /// The supplied credential did not verify.
  #[error("valkey authentication failed")]
  Auth,
  /// The authenticated user lacks the requested privilege.
  #[error("valkey permission denied")]
  Permission,
}

/// Result alias for Valkey server operations.
pub type Result<T> = CoreResult<T, Error>;

impl From<KvError> for Error {
  /// Maps a storage client failure through the store error variant.
  fn from(err: KvError) -> Self {
    Self::Store(err.into())
  }
}

impl From<QueueError> for Error {
  /// Carries a queue boundary failure, including a lost cross-core wake.
  fn from(err: QueueError) -> Self {
    Self::Io(IoError::other(err))
  }
}

impl From<hio::IoError> for Error {
  /// Carries a cross-core wake failure through the transport error slot.
  fn from(err: hio::IoError) -> Self {
    Self::Io(err.into())
  }
}

impl From<Error> for BaseError {
  fn from(err: Error) -> Self {
    match err {
      Error::Base(err) => err,
      Error::Resp(err) => err.into(),
      Error::Io(err) => Self::Io(err),
      Error::Store(err) => match err {
        StoreError::Base(base) => base,
        StoreError::Kv(kv) => Self::from(kv),
        other => Self::Io(IoError::other(other.to_string())),
      },
      Error::Search(err) => match err {
        SearchError::Base(base) => base,
        SearchError::Kv(kv) => Self::from(kv),
        other => Self::Io(IoError::other(other.to_string())),
      },
      Error::Catalog(err) => Self::Io(IoError::other(err.to_string())),
      Error::Admin(err) => match err {
        anydb_admin_core::Error::Kv(kv) => Self::from(kv),
        other => Self::Io(IoError::other(other.to_string())),
      },
      Error::ForeignEngine => Self::Protocol("valkey listener received a foreign engine login"),
      Error::Uds => Self::Unsupported("valkey UDS transport is not wired yet"),
      Error::Resume => Self::Unsupported("valkey idle resumption is not wired yet"),
      Error::Protocol(msg) => Self::Protocol(msg),
      Error::Auth => Self::Auth,
      Error::Permission => Self::Permission,
    }
  }
}
