//! `FUNCTION RESTORE` payload decoding and restore mode.

use core::result::Result as CoreResult;

use anydb_base::{WireReader, cpu};
use anydb_valkey_lua::Error as LuaError;

/// Mode of one `FUNCTION RESTORE` invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FunctionRestoreMode {
  /// Drop every existing library before loading the payload.
  Flush,
  /// Load only libraries whose name is not registered yet.
  Append,
  /// Load every library, overwriting a matching name.
  Replace,
}

/// Decodes one `FUNCTION RESTORE` payload into library sources.
///
/// Each record is a big-endian `u32` width followed by that many source bytes,
/// matching the library bodies persisted in `SYS_VALKEY_FUNC`. An empty payload
/// is valid and means "no library".
pub(crate) fn decode_function_restore(raw: &[u8]) -> CoreResult<Vec<Vec<u8>>, LuaError> {
  let mut reader = WireReader::new(raw);
  let mut src_li = Vec::new();
  while !reader.is_empty() {
    cpu::checkpoint()?;
    let width = reader
      .u32()
      .map_err(|_| LuaError::Runtime("invalid FUNCTION RESTORE payload"))?;
    let len =
      usize::try_from(width).map_err(|_| LuaError::Runtime("invalid FUNCTION RESTORE payload"))?;
    let src = reader
      .take(len)
      .map_err(|_| LuaError::Runtime("invalid FUNCTION RESTORE payload"))?;
    src_li.push(src.to_vec());
  }
  Ok(src_li)
}
