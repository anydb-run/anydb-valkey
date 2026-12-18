//! Official Valkey error catalogue and RESP2/RESP3 reply writers.
//!
//! The writers mirror the `addReply*` family of Valkey: a RESP3-only shape is
//! downgraded when the session negotiated RESP2, unlike the strict
//! [`crate::encode`] path that rejects such a frame. Error bodies match the
//! shared replies created in `server.c` byte for byte.

use hio_buf::LocalBufMut;

use crate::{
  error::{Error, Result},
  frame::{
    CRLF, MAX_DEPTH, RespFrame, RespMap, RespVersion, put_double_text, put_i64, put_len,
    reject_crlf, validate_verbatim,
  },
};

/// Fixed error bodies shared by the Valkey command implementations.
///
/// [`Self::body`] returns the wire text without the leading `-` and the
/// trailing CRLF, so `-<body>\r\n` is the complete reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrReply {
  /// Generic `-ERR`.
  Err,
  /// `-ERR no such key`.
  NoKey,
  /// `-ERR syntax error`.
  Syntax,
  /// `-ERR source and destination objects are the same`.
  SameObject,
  /// `-ERR index out of range`.
  OutOfRange,
  /// `-WRONGTYPE Operation against a key holding the wrong kind of value`.
  WrongType,
  /// `-NOSCRIPT No matching script.`.
  NoScript,
  /// `-MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'.`.
  MasterDown,
  /// `-READONLY You can't write against a read only replica.`.
  ReadOnly,
  /// `-NOAUTH Authentication required.`.
  NoAuth,
  /// `-OOM command not allowed when used memory > 'maxmemory'.`.
  Oom,
  /// `-EXECABORT Transaction discarded because of previous errors.`.
  ExecAbort,
  /// `-NOREPLICAS Not enough good replicas to write.`.
  NoReplica,
  /// `-BUSYKEY Target key name already exists.`.
  BusyKey,
  /// `-NOPROTO unsupported protocol version`.
  NoProto,
  /// `-CROSSSLOT Keys in request don't hash to the same slot`.
  CrossSlot,
  /// `-TRYAGAIN Multiple keys request during rehashing of slot`.
  TryAgain,
  /// `-NOMASTERLINK Can't SYNC while not connected with my master`.
  NoMasterLink,
}

impl ErrReply {
  /// Error text without the leading `-` and the trailing CRLF.
  #[must_use]
  pub const fn body(self) -> &'static [u8] {
    match self {
      Self::Err => b"ERR",
      Self::NoKey => b"ERR no such key",
      Self::Syntax => b"ERR syntax error",
      Self::SameObject => b"ERR source and destination objects are the same",
      Self::OutOfRange => b"ERR index out of range",
      Self::WrongType => b"WRONGTYPE Operation against a key holding the wrong kind of value",
      Self::NoScript => b"NOSCRIPT No matching script.",
      Self::MasterDown => {
        b"MASTERDOWN Link with MASTER is down and replica-serve-stale-data is set to 'no'."
      }
      Self::ReadOnly => b"READONLY You can't write against a read only replica.",
      Self::NoAuth => b"NOAUTH Authentication required.",
      Self::Oom => b"OOM command not allowed when used memory > 'maxmemory'.",
      Self::ExecAbort => b"EXECABORT Transaction discarded because of previous errors.",
      Self::NoReplica => b"NOREPLICAS Not enough good replicas to write.",
      Self::BusyKey => b"BUSYKEY Target key name already exists.",
      Self::NoProto => b"NOPROTO unsupported protocol version",
      Self::CrossSlot => b"CROSSSLOT Keys in request don't hash to the same slot",
      Self::TryAgain => b"TRYAGAIN Multiple keys request during rehashing of slot",
      Self::NoMasterLink => b"NOMASTERLINK Can't SYNC while not connected with my master",
    }
  }
}

/// Writes one fixed error reply.
pub fn put_err_reply(out: &mut LocalBufMut, reply: ErrReply) -> Result<()> {
  out.put_u8(b'-');
  out.put_slice(reply.body());
  out.put_slice(CRLF);
  Ok(())
}

/// Writes `-<code> <msg>\r\n`; the space is omitted when `msg` is empty.
pub fn put_err_code(out: &mut LocalBufMut, code: &[u8], msg: &[u8]) -> Result<()> {
  reject_crlf(code)?;
  reject_crlf(msg)?;
  out.put_u8(b'-');
  out.put_slice(code);
  if !msg.is_empty() {
    out.put_u8(b' ');
    out.put_slice(msg);
  }
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a generic `-ERR <msg>\r\n`.
pub fn put_err_msg(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"ERR", msg)
}

/// Writes `-WRONGTYPE Operation against a key holding the wrong kind of value`.
pub fn put_wrongtype(out: &mut LocalBufMut) -> Result<()> {
  put_err_reply(out, ErrReply::WrongType)
}

/// Writes `-NOAUTH Authentication required.`.
pub fn put_noauth(out: &mut LocalBufMut) -> Result<()> {
  put_err_reply(out, ErrReply::NoAuth)
}

/// Writes `-NOPERM <msg>`.
pub fn put_noperm(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"NOPERM", msg)
}

/// Writes `-BUSYKEY Target key name already exists.`.
pub fn put_busykey(out: &mut LocalBufMut) -> Result<()> {
  put_err_reply(out, ErrReply::BusyKey)
}

/// Writes `-NOPROTO unsupported protocol version`.
pub fn put_noproto(out: &mut LocalBufMut) -> Result<()> {
  put_err_reply(out, ErrReply::NoProto)
}

/// Writes `-BUSY <msg>`.
pub fn put_busy(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"BUSY", msg)
}

/// Writes `-BUSYGROUP <msg>`.
pub fn put_busygroup(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"BUSYGROUP", msg)
}

/// Writes `-MISCONF <msg>`.
pub fn put_misconf(out: &mut LocalBufMut, msg: &[u8]) -> Result<()> {
  put_err_code(out, b"MISCONF", msg)
}

/// Writes `-LOADING <name> is loading the dataset in memory`.
pub fn put_loading(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  reject_crlf(name)?;
  out.put_slice(b"-LOADING ");
  out.put_slice(name);
  out.put_slice(b" is loading the dataset in memory");
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a simple string frame.
pub fn put_simple(out: &mut LocalBufMut, raw: &[u8]) -> Result<()> {
  reject_crlf(raw)?;
  out.put_u8(b'+');
  out.put_slice(raw);
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a simple error frame whose body is already complete.
pub fn put_error(out: &mut LocalBufMut, raw: &[u8]) -> Result<()> {
  reject_crlf(raw)?;
  out.put_u8(b'-');
  out.put_slice(raw);
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a signed integer frame.
pub fn put_integer(out: &mut LocalBufMut, value: i64) -> Result<()> {
  out.put_u8(b':');
  put_i64(value, out);
  out.put_slice(CRLF);
  Ok(())
}

/// Writes a bulk string, or a null bulk string for `None`.
pub fn put_bulk(out: &mut LocalBufMut, value: Option<&[u8]>) -> Result<()> {
  match value {
    Some(raw) => {
      out.put_u8(b'$');
      put_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    None => out.put_slice(b"$-1\r\n"),
  }
  Ok(())
}

/// Writes the dialect's null: `_\r\n` under RESP3, `$-1\r\n` under RESP2.
pub fn put_null(out: &mut LocalBufMut, version: RespVersion) -> Result<()> {
  match version {
    RespVersion::Resp3 => out.put_slice(b"_\r\n"),
    RespVersion::Resp2 => out.put_slice(b"$-1\r\n"),
  }
  Ok(())
}

/// Writes a boolean, downgrading to `:1` / `:0` under RESP2.
pub fn put_bool(out: &mut LocalBufMut, version: RespVersion, value: bool) -> Result<()> {
  match version {
    RespVersion::Resp3 => out.put_slice(if value { b"#t\r\n" } else { b"#f\r\n" }),
    RespVersion::Resp2 => put_integer(out, if value { 1 } else { 0 })?,
  }
  Ok(())
}

/// Writes a double, downgrading to a bulk string under RESP2.
pub fn put_double(out: &mut LocalBufMut, version: RespVersion, value: f64) -> Result<()> {
  match version {
    RespVersion::Resp3 => {
      out.put_u8(b',');
      put_double_text(value, out);
      out.put_slice(CRLF);
      Ok(())
    }
    RespVersion::Resp2 => {
      let mut raw = LocalBufMut::new();
      put_double_text(value, &mut raw);
      put_bulk(out, Some(raw.as_slice()))
    }
  }
}

/// Writes a big number, downgrading to a bulk string under RESP2.
pub fn put_bignum(out: &mut LocalBufMut, version: RespVersion, raw: &[u8]) -> Result<()> {
  reject_crlf(raw)?;
  match version {
    RespVersion::Resp3 => {
      out.put_u8(b'(');
      out.put_slice(raw);
      out.put_slice(CRLF);
      Ok(())
    }
    RespVersion::Resp2 => put_bulk(out, Some(raw)),
  }
}

/// Writes a verbatim string, downgrading to a bulk string under RESP2.
///
/// The RESP2 fallback drops the `fmt:` prefix, matching Valkey's
/// `addReplyVerbatim`.
pub fn put_verbatim(out: &mut LocalBufMut, version: RespVersion, raw: &[u8]) -> Result<()> {
  validate_verbatim(raw)?;
  match version {
    RespVersion::Resp3 => {
      out.put_u8(b'=');
      put_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
      Ok(())
    }
    // RESP2 has no verbatim type: Valkey's `addReplyVerbatim` drops the
    // three-byte format tag and its colon, keeping only the body.
    RespVersion::Resp2 => {
      let body = raw.get(4..).ok_or(Error::Length)?;
      put_bulk(out, Some(body))
    }
  }
}

/// Writes a blob error, downgrading to a simple error under RESP2.
///
/// The RESP2 fallback turns CR and LF into spaces because a simple error is
/// a single line.
pub fn put_blob_error(out: &mut LocalBufMut, version: RespVersion, raw: &[u8]) -> Result<()> {
  match version {
    RespVersion::Resp3 => {
      out.put_u8(b'!');
      put_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
      Ok(())
    }
    // RESP2 errors are single-line, so CR and LF become spaces instead of
    // terminating the error early and injecting another frame.
    RespVersion::Resp2 => {
      out.put_u8(b'-');
      for &byte in raw {
        out.put_u8(if byte == b'\r' || byte == b'\n' {
          b' '
        } else {
          byte
        });
      }
      out.put_slice(CRLF);
      Ok(())
    }
  }
}

/// Writes an array header, or a null array for `None`.
pub fn put_array_len(out: &mut LocalBufMut, len: Option<usize>) -> Result<()> {
  match len {
    Some(cnt) => {
      out.put_u8(b'*');
      put_len(cnt, out)?;
      out.put_slice(CRLF);
    }
    None => out.put_slice(b"*-1\r\n"),
  }
  Ok(())
}

/// Writes a map header, downgrading to a flat array under RESP2.
pub fn put_map_len(out: &mut LocalBufMut, version: RespVersion, len: Option<usize>) -> Result<()> {
  match (version, len) {
    (RespVersion::Resp3, Some(cnt)) => {
      out.put_u8(b'%');
      put_len(cnt, out)?;
      out.put_slice(CRLF);
    }
    (RespVersion::Resp3, None) => out.put_slice(b"%-1\r\n"),
    (RespVersion::Resp2, Some(cnt)) => {
      let item_cnt = cnt.checked_mul(2).ok_or(Error::Length)?;
      out.put_u8(b'*');
      put_len(item_cnt, out)?;
      out.put_slice(CRLF);
    }
    (RespVersion::Resp2, None) => out.put_slice(b"*-1\r\n"),
  }
  Ok(())
}

/// Writes a set header, downgrading to an array under RESP2.
pub fn put_set_len(out: &mut LocalBufMut, version: RespVersion, len: Option<usize>) -> Result<()> {
  match (version, len) {
    (RespVersion::Resp3, Some(cnt)) => {
      out.put_u8(b'~');
      put_len(cnt, out)?;
      out.put_slice(CRLF);
    }
    (RespVersion::Resp3, None) => out.put_slice(b"~-1\r\n"),
    (RespVersion::Resp2, Some(cnt)) => {
      out.put_u8(b'*');
      put_len(cnt, out)?;
      out.put_slice(CRLF);
    }
    (RespVersion::Resp2, None) => out.put_slice(b"*-1\r\n"),
  }
  Ok(())
}

/// Writes a push header, downgrading to an array under RESP2.
pub fn put_push_len(out: &mut LocalBufMut, version: RespVersion, len: usize) -> Result<()> {
  out.put_u8(match version {
    RespVersion::Resp3 => b'>',
    RespVersion::Resp2 => b'*',
  });
  put_len(len, out)?;
  out.put_slice(CRLF);
  Ok(())
}

/// Writes an attribute header; RESP2 has no attributes and emits nothing.
pub fn put_attribute_len(out: &mut LocalBufMut, version: RespVersion, len: usize) -> Result<()> {
  if version == RespVersion::Resp3 {
    out.put_u8(b'|');
    put_len(len, out)?;
    out.put_slice(CRLF);
  }
  Ok(())
}

/// Writes `+OK\r\n`.
pub fn put_ok(out: &mut LocalBufMut) -> Result<()> {
  put_simple(out, b"OK")
}

/// Writes `+PONG\r\n`.
pub fn put_pong(out: &mut LocalBufMut) -> Result<()> {
  put_simple(out, b"PONG")
}

/// Writes `+QUEUED\r\n`.
pub fn put_queued(out: &mut LocalBufMut) -> Result<()> {
  put_simple(out, b"QUEUED")
}

/// Writes one decoded/script reply frame, downgrading RESP3 variants under RESP2.
///
/// Nesting is capped at [`MAX_DEPTH`] like the decoder, so a hostile or
/// accidental deep frame returns [`Error::Depth`] instead of overflowing the
/// stack. Any error rolls the buffer back to the length it had on entry, so a
/// failed write never leaves a half-written frame in front of the caller's
/// earlier bytes.
pub fn put_reply_frame(
  out: &mut LocalBufMut,
  frame: &RespFrame<'_>,
  version: RespVersion,
) -> Result<()> {
  let start = out.len();
  if let Err(err) = put_reply_frame_depth(out, frame, version, 0) {
    out.truncate(start);
    return Err(err);
  }
  Ok(())
}

fn put_reply_frame_depth(
  out: &mut LocalBufMut,
  frame: &RespFrame<'_>,
  version: RespVersion,
  depth: usize,
) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Depth);
  }
  match frame {
    RespFrame::Simple(raw) => put_simple(out, raw),
    RespFrame::Error(raw) => put_error(out, raw),
    RespFrame::Integer(val) => put_integer(out, *val),
    RespFrame::Bulk(raw) => put_bulk(out, *raw),
    RespFrame::Null => put_null(out, version),
    RespFrame::Bool(val) => put_bool(out, version, *val),
    RespFrame::Double(val) => put_double(out, version, *val),
    RespFrame::BigNumber(raw) => put_bignum(out, version, raw),
    RespFrame::Verbatim(raw) => put_verbatim(out, version, raw),
    RespFrame::BlobError(raw) => put_blob_error(out, version, raw),
    RespFrame::Array(None) => put_array_len(out, None),
    RespFrame::Array(Some(item_li)) => put_frame_seq(out, item_li, version, depth),
    RespFrame::Set(None) => put_set_len(out, version, None),
    RespFrame::Set(Some(item_li)) => {
      put_set_len(out, version, Some(item_li.len()))?;
      put_frame_item_li(out, item_li, version, depth)
    }
    RespFrame::Map(None) => put_map_len(out, version, None),
    RespFrame::Map(Some(pair_li)) => {
      put_map_len(out, version, Some(pair_li.len()))?;
      put_frame_pair_li(out, pair_li, version, depth)
    }
    RespFrame::Push(item_li) => {
      put_push_len(out, version, item_li.len())?;
      put_frame_item_li(out, item_li, version, depth)
    }
    RespFrame::Attribute(pair_li) => {
      put_attribute_len(out, version, pair_li.len())?;
      if version == RespVersion::Resp3 {
        put_frame_pair_li(out, pair_li, version, depth)?;
      }
      Ok(())
    }
  }
}

fn put_frame_seq(
  out: &mut LocalBufMut,
  item_li: &[RespFrame<'_>],
  version: RespVersion,
  depth: usize,
) -> Result<()> {
  put_array_len(out, Some(item_li.len()))?;
  put_frame_item_li(out, item_li, version, depth)
}

fn put_frame_item_li(
  out: &mut LocalBufMut,
  item_li: &[RespFrame<'_>],
  version: RespVersion,
  depth: usize,
) -> Result<()> {
  for item in item_li {
    put_reply_frame_depth(out, item, version, depth + 1)?;
  }
  Ok(())
}

fn put_frame_pair_li(
  out: &mut LocalBufMut,
  pair_li: &RespMap<'_>,
  version: RespVersion,
  depth: usize,
) -> Result<()> {
  for (key, value) in pair_li {
    put_reply_frame_depth(out, key, version, depth + 1)?;
    put_reply_frame_depth(out, value, version, depth + 1)?;
  }
  Ok(())
}
