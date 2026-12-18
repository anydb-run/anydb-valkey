//! Argument parsers and error mapping shared by the replication commands.

use core::str::from_utf8;
use std::io::Error as IoError;

use anydb_base::{Error as BaseError, TimeoutKind};
use anydb_valkey_proto::CmdArg;
use anydb_valkey_repl::Error as ReplError;

use crate::error::{Error, Result};

/// Upper bound of one upstream host name.
const MAX_REPLICA_HOST_BYTES: usize = 255;

/// Extracts the acknowledgement offset of one `REPLCONF ACK` command.
pub(crate) fn replica_ack_offset(arg_li: &[Vec<u8>]) -> Result<Option<u64>> {
  let Some(name) = arg_li.first() else {
    return Ok(None);
  };
  if !name.eq_ignore_ascii_case(b"REPLCONF") {
    return Ok(None);
  }
  let [_, option, offset] = arg_li else {
    return Ok(None);
  };
  if !option.eq_ignore_ascii_case(b"ACK") {
    return Ok(None);
  }
  let text =
    from_utf8(offset).map_err(|_| Error::Protocol("replica acknowledgement is not ASCII"))?;
  let value = text
    .parse::<u64>()
    .map_err(|_| Error::Protocol("replica acknowledgement is not a decimal offset"))?;
  Ok(Some(value))
}

/// Converts one buffered length into the RESP bulk length argument.
pub(crate) fn bytes_len(len: usize) -> Result<u64> {
  u64::try_from(len).map_err(|_| Error::Protocol("snapshot length overflows"))
}

/// Validates one upstream host argument.
pub(crate) fn replica_host(arg: &CmdArg<'_>) -> Option<String> {
  let raw = arg.as_bytes();
  if raw.is_empty() || raw.len() > MAX_REPLICA_HOST_BYTES {
    return None;
  }
  let host = from_utf8(raw).ok()?;
  if host
    .bytes()
    .any(|byte| byte.is_ascii_control() || byte == b' ')
  {
    return None;
  }
  Some(host.to_owned())
}

/// Parses one non-zero TCP port.
pub(crate) fn replica_port(arg: &CmdArg<'_>) -> Option<u16> {
  let text = from_utf8(arg.as_bytes()).ok()?;
  if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  match text.parse::<u16>() {
    Ok(port) if port != 0 => Some(port),
    _ => None,
  }
}

/// Maps one replication failure onto the server error type.
pub(crate) fn repl_error(err: ReplError) -> Error {
  match err {
    ReplError::Base(err) => Error::Base(err),
    ReplError::Resp(err) => Error::Resp(err),
    ReplError::Store(err) => Error::Store(err),
    ReplError::Queue(err) => Error::Io(IoError::other(err)),
    ReplError::Canceled => Error::Base(BaseError::Canceled),
    ReplError::Timeout => Error::Base(BaseError::Timeout(TimeoutKind::Statement)),
    _ => Error::Protocol("valkey replication failed"),
  }
}
