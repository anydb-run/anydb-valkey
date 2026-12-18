//! Zero-allocation reply encoder shared by the wire and Lua command paths.
//!
//! A data command writes its reply through [`ReplySink`] instead of building an
//! intermediate frame tree. The wire variant encodes RESP2/RESP3 bytes straight
//! into the connection buffer, while the Lua variant collects the same sequence
//! into an owned [`ScriptReply`] that the script host converts into a
//! [`LuaValue`]. Both variants share one command implementation, so the hot
//! connection path never allocates a per-reply container.

use anydb_valkey_lua::ScriptReply;
use anydb_valkey_proto::{
  RespVersion, put_array_len, put_bulk, put_error, put_integer, put_map_len, put_null, put_simple,
};
use anydb_valkey_queue::Error as QueueError;
use anydb_valkey_store::Error as StoreError;
use hio_buf::LocalBufMut;

use crate::{command_acl::sanitize_reply_text, error::Result};

/// Encoder target of one command reply.
pub(crate) enum ReplySink<'a> {
  /// Direct RESP2/RESP3 write into the connection buffer.
  Wire {
    /// Reply buffer of the connection.
    out: &'a mut LocalBufMut,
    /// Negotiated RESP dialect.
    version: RespVersion,
  },
  /// Owned reply tree collected for a Lua `redis.call`.
  Lua(LuaBuilder),
}

impl<'a> ReplySink<'a> {
  /// Builds a sink that writes into one connection buffer.
  #[inline]
  pub(crate) fn wire(out: &'a mut LocalBufMut, version: RespVersion) -> Self {
    Self::Wire { out, version }
  }

  /// Builds a sink that collects an owned reply tree.
  #[inline]
  pub(crate) fn lua(version: RespVersion) -> Self {
    Self::Lua(LuaBuilder {
      version,
      stack: Vec::new(),
      root: None,
    })
  }

  /// Negotiated RESP dialect of this reply.
  #[inline]
  pub(crate) fn version(&self) -> RespVersion {
    match self {
      Self::Wire { version, .. } => *version,
      Self::Lua(builder) => builder.version,
    }
  }

  /// Whether this sink targets a Lua script reply instead of the wire buffer.
  #[inline]
  pub(crate) fn is_lua(&self) -> bool {
    matches!(self, Self::Lua(_))
  }

  /// Writes one status line.
  pub(crate) fn status(&mut self, raw: &[u8]) -> Result<()> {
    match self {
      Self::Wire { out, .. } => Ok(put_simple(out, raw)?),
      Self::Lua(builder) => {
        builder.push(ScriptReply::Simple(raw.to_vec()));
        Ok(())
      }
    }
  }

  /// Writes one complete error body without the leading `-`.
  pub(crate) fn error_body(&mut self, body: &[u8]) -> Result<()> {
    match self {
      Self::Wire { out, .. } => Ok(put_error(out, body)?),
      Self::Lua(builder) => {
        builder.push(ScriptReply::Error(body.to_vec()));
        Ok(())
      }
    }
  }

  /// Writes one signed integer.
  pub(crate) fn integer(&mut self, value: i64) -> Result<()> {
    match self {
      Self::Wire { out, .. } => Ok(put_integer(out, value)?),
      Self::Lua(builder) => {
        builder.push(ScriptReply::Integer(value));
        Ok(())
      }
    }
  }

  /// Writes one bulk string, or the dialect's null reply for `None`.
  pub(crate) fn bulk(&mut self, raw: Option<&[u8]>) -> Result<()> {
    match self {
      Self::Wire { out, version } => match raw {
        Some(raw) => Ok(put_bulk(out, Some(raw))?),
        None => Ok(put_null(out, *version)?),
      },
      Self::Lua(builder) => {
        builder.push(match raw {
          Some(raw) => ScriptReply::Bulk(raw.to_vec()),
          None => ScriptReply::NullBulk,
        });
        Ok(())
      }
    }
  }

  /// Writes the dialect's null reply.
  pub(crate) fn null(&mut self) -> Result<()> {
    match self {
      Self::Wire { out, version } => Ok(put_null(out, *version)?),
      Self::Lua(builder) => {
        builder.push(match builder.version {
          RespVersion::Resp2 => ScriptReply::NullBulk,
          RespVersion::Resp3 => ScriptReply::Null,
        });
        Ok(())
      }
    }
  }

  /// Opens one array of `len` items.
  pub(crate) fn array_len(&mut self, len: usize) -> Result<()> {
    match self {
      Self::Wire { out, .. } => Ok(put_array_len(out, Some(len))?),
      Self::Lua(builder) => {
        builder.stack.push(LuaLevel::Array(Vec::with_capacity(len)));
        Ok(())
      }
    }
  }

  /// Opens one key/value map of `len` pairs.
  pub(crate) fn map_len(&mut self, len: usize) -> Result<()> {
    match self {
      Self::Wire { out, version } => Ok(put_map_len(out, *version, Some(len))?),
      Self::Lua(builder) => {
        builder
          .stack
          .push(LuaLevel::Map(Vec::with_capacity(len.saturating_mul(2))));
        Ok(())
      }
    }
  }

  /// Closes the container opened by [`Self::array_len`] or [`Self::map_len`].
  pub(crate) fn end(&mut self) -> Result<()> {
    if let Self::Lua(builder) = self {
      builder.close_level();
    }
    Ok(())
  }

  /// Writes one array of bulk strings.
  pub(crate) fn bulk_li(&mut self, item_li: Vec<Vec<u8>>) -> Result<()> {
    self.array_len(item_li.len())?;
    for item in item_li {
      self.bulk(Some(&item))?;
    }
    self.end()
  }

  /// Returns a rollback marker taken before a command starts writing.
  #[inline]
  pub(crate) fn mark(&self) -> usize {
    match self {
      Self::Wire { out, .. } => out.len(),
      Self::Lua(_) => 0,
    }
  }

  /// Discards every byte or item written after `mark`.
  pub(crate) fn rollback(&mut self, mark: usize) {
    match self {
      Self::Wire { out, .. } => out.truncate(mark),
      Self::Lua(builder) => {
        builder.stack.clear();
        builder.root = None;
      }
    }
  }

  /// Takes the collected reply tree of a Lua sink.
  ///
  /// A wire sink has no tree; it returns a null reply so the caller never
  /// observes a partial value.
  pub(crate) fn into_reply(self) -> ScriptReply {
    match self {
      Self::Wire { .. } => ScriptReply::Null,
      Self::Lua(builder) => builder.root.unwrap_or(ScriptReply::Null),
    }
  }
}

/// One open container of a Lua reply tree.
enum LuaLevel {
  /// Array items in wire order.
  Array(Vec<ScriptReply>),
  /// Flat map items in key/value order.
  Map(Vec<ScriptReply>),
}

/// Collector behind the Lua variant of [`ReplySink`].
pub(crate) struct LuaBuilder {
  /// Negotiated RESP dialect.
  version: RespVersion,
  /// Open containers, innermost last.
  stack: Vec<LuaLevel>,
  /// Completed root reply.
  root: Option<ScriptReply>,
}

impl LuaBuilder {
  /// Appends one scalar or nested reply to the innermost open container.
  fn push(&mut self, reply: ScriptReply) {
    match self.stack.last_mut() {
      Some(LuaLevel::Array(item_li)) | Some(LuaLevel::Map(item_li)) => item_li.push(reply),
      None => self.root = Some(reply),
    }
  }

  /// Closes the innermost container and attaches it to its parent.
  fn close_level(&mut self) {
    let Some(level) = self.stack.pop() else {
      return;
    };
    let reply = match level {
      LuaLevel::Array(item_li) => ScriptReply::Array(item_li),
      LuaLevel::Map(item_li) => {
        let mut pair_li = Vec::with_capacity(item_li.len() / 2);
        let mut item_iter = item_li.into_iter();
        while let (Some(key), Some(value)) = (item_iter.next(), item_iter.next()) {
          pair_li.push((key, value));
        }
        ScriptReply::Map(pair_li)
      }
    };
    match self.stack.last_mut() {
      Some(LuaLevel::Array(item_li)) | Some(LuaLevel::Map(item_li)) => item_li.push(reply),
      None => self.root = Some(reply),
    }
  }
}

/// Builds the error body of one command arity mismatch.
pub(crate) fn arity_err_body(name: &[u8]) -> Vec<u8> {
  let clean = sanitize_reply_text(name);
  let mut body = Vec::with_capacity(clean.len() + 40);
  body.extend_from_slice(b"ERR wrong number of arguments for '");
  body.extend_from_slice(&clean);
  body.extend_from_slice(b"' command");
  body
}

/// Builds the error body of one storage layer failure.
pub(crate) fn store_err_body(err: StoreError) -> Vec<u8> {
  match err {
    StoreError::WrongType => {
      b"WRONGTYPE Operation against a key holding the wrong kind of value".to_vec()
    }
    StoreError::BadInteger => b"ERR value is not an integer or out of range".to_vec(),
    StoreError::BadFloat => b"ERR value is not a valid float".to_vec(),
    StoreError::NoSuchKey => b"ERR no such key".to_vec(),
    StoreError::SameObject => b"ERR source and destination objects are the same".to_vec(),
    StoreError::Overflow => b"ERR increment or decrement would overflow".to_vec(),
    StoreError::AppliedOverflow => b"ERR applied increment would overflow".to_vec(),
    StoreError::AppliedInfinity => b"ERR applied increment would be Infinity".to_vec(),
    StoreError::Infinity => b"ERR value cannot be Infinity".to_vec(),
    StoreError::InvalidExpire => b"ERR invalid expire time".to_vec(),
    StoreError::BadOption => b"ERR syntax error".to_vec(),
    other => format!("ERR {other}").into_bytes(),
  }
}

/// Builds the error body of one queue engine failure.
pub(crate) fn queue_err_body(err: QueueError) -> Vec<u8> {
  match err {
    QueueError::WrongType => {
      b"WRONGTYPE Operation against a key holding the wrong kind of value".to_vec()
    }
    QueueError::BadOption => b"ERR syntax error".to_vec(),
    QueueError::BadIndex => b"ERR index out of range".to_vec(),
    QueueError::BadCount => b"ERR value is not an integer or out of range".to_vec(),
    QueueError::InvalidId => b"ERR Invalid stream ID specified as stream command argument".to_vec(),
    QueueError::NoStream => b"ERR no such key".to_vec(),
    QueueError::NoGroup => b"NOGROUP No such consumer group or consumer specified".to_vec(),
    QueueError::BusyGroup => b"BUSYGROUP Consumer Group name already exists".to_vec(),
    QueueError::Store(err) => store_err_body(err),
    other => format!("ERR {other}").into_bytes(),
  }
}
