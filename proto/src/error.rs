use core::result::Result as CoreResult;

use anydb_base::Error as EngineError;
use thiserror::Error;

/// RESP framing, inline request and command slicing failures.
#[derive(Debug, Error)]
pub enum Error {
  /// The buffer ends before a complete frame is available.
  #[error("incomplete RESP frame")]
  Incomplete,
  /// The type byte is unknown to RESP2 or RESP3.
  #[error("invalid RESP type byte: {0:#04x}")]
  TypeByte(u8),
  /// A declared element count or byte length is invalid.
  #[error("invalid RESP length")]
  Length,
  /// An integer payload is not a valid decimal `i64`.
  #[error("invalid RESP integer")]
  Integer,
  /// A double payload is not a valid decimal `f64`.
  #[error("invalid RESP double")]
  Double,
  /// Nesting exceeded [`crate::MAX_DEPTH`].
  #[error("RESP frame nesting exceeds the limit")]
  Depth,
  /// A RESP3-only frame was encoded for a RESP2 peer.
  #[error("RESP3 frame is not representable in RESP2")]
  Resp2Only,
  /// The bytes are not a RESP command array of bulk or simple strings.
  #[error("invalid command request")]
  Command,
  /// A recognized command carries the wrong number of arguments.
  #[error("wrong number of command arguments")]
  Arity,
  /// An inline line has unbalanced quotes or no parsable token.
  #[error("invalid inline command")]
  Inline,
  /// An inline line exceeds [`crate::INLINE_MAX_BYTES`] before its terminator.
  #[error("inline command exceeds the length limit")]
  InlineTooLong,
  /// `HELLO` requested a protocol version outside `2..=3`.
  #[error("unsupported HELLO protocol version")]
  ProtoVersion,
  /// A single-line payload carries a CR or LF byte that would inject a frame.
  #[error("RESP line contains a CR or LF byte")]
  Newline,
  /// An engine error surfaced while converting a frame.
  #[error(transparent)]
  Engine(#[from] EngineError),
}

/// Result alias for RESP frame operations.
pub type Result<T> = CoreResult<T, Error>;

impl From<Error> for EngineError {
  fn from(err: Error) -> Self {
    match err {
      Error::Engine(err) => err,
      Error::Incomplete => Self::Protocol("incomplete RESP frame"),
      Error::TypeByte(_) => Self::Protocol("invalid RESP type byte"),
      Error::Length => Self::Protocol("invalid RESP length"),
      Error::Integer => Self::Protocol("invalid RESP integer"),
      Error::Double => Self::Protocol("invalid RESP double"),
      Error::Depth => Self::Protocol("RESP frame nesting exceeds the limit"),
      Error::Resp2Only => Self::Unsupported("RESP3 frame is not representable in RESP2"),
      Error::Command => Self::Protocol("invalid command request"),
      Error::Arity => Self::Protocol("wrong number of command arguments"),
      Error::Inline => Self::Protocol("invalid inline command"),
      Error::InlineTooLong => Self::Protocol("inline command exceeds the length limit"),
      Error::ProtoVersion => Self::Protocol("unsupported HELLO protocol version"),
      Error::Newline => Self::Protocol("RESP line contains a CR or LF byte"),
    }
  }
}
