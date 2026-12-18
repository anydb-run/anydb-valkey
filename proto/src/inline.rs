//! Inline command parsing and the mixed RESP/inline request decoder.
//!
//! A Valkey client request is either a RESP multibulk array whose first byte is
//! `*` or an inline line terminated by `\r\n` or `\n`. [`RequestDecoder`] picks
//! the form per request, so a pipelined batch may freely mix both.
//!
//! [`parse_inline`] mirrors Valkey's `sdssplitargs`: single and double quotes,
//! `\xNN` hexadecimal escapes and the `\n \r \t \b \a` shorthands inside double
//! quotes, and `\'` inside single quotes. A token without any quote is returned
//! as a borrow into the input line; only tokens that need unescaping allocate.

use hio_buf::LocalBuf;

use crate::{
  INLINE_MAX_BYTES,
  error::{Error, Result},
  frame::{RespDecoder, RespFrame},
};

/// One command argument, borrowed from the request buffer or unescaped inline.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CmdArg<'a> {
  /// Zero-copy slice of the request buffer.
  Borrowed(&'a [u8]),
  /// Unescaped inline token that no longer maps to one contiguous slice.
  Owned(Vec<u8>),
}

impl CmdArg<'_> {
  /// Argument bytes regardless of storage.
  #[inline]
  #[must_use]
  pub fn as_bytes(&self) -> &[u8] {
    match self {
      Self::Borrowed(raw) => raw,
      Self::Owned(raw) => raw,
    }
  }
}

/// One decoded inbound request.
#[derive(Debug, Clone, PartialEq)]
pub enum Request<'a> {
  /// A complete RESP2 or RESP3 frame.
  Frame(RespFrame<'a>),
  /// An inline command line split, with arguments in wire order.
  Inline(Vec<CmdArg<'a>>),
}

/// Splits one inline command line into arguments.
///
/// The line may include its trailing `\r\n` or `\n`; at most one terminator is
/// stripped. Blank-only lines yield an empty argument list. Every other byte,
/// including NUL, is payload, so binary arguments survive the split. Unbalanced
/// quotes fail with [`Error::Inline`] and a line longer than
/// [`INLINE_MAX_BYTES`] fails with [`Error::InlineTooLong`].
pub fn parse_inline(line: &[u8]) -> Result<Vec<CmdArg<'_>>> {
  let line = strip_terminator(line);
  if line.len() > INLINE_MAX_BYTES {
    return Err(Error::InlineTooLong);
  }
  let mut arg_li = Vec::new();
  let mut idx = 0;
  while idx < line.len() {
    while idx < line.len() && is_blank(line[idx]) {
      idx += 1;
    }
    if idx >= line.len() {
      break;
    }
    let (arg, next) = parse_token(line, idx)?;
    arg_li.push(arg);
    idx = next;
  }
  Ok(arg_li)
}

/// Parses one token starting at `start`, returning it and the next byte index.
fn parse_token(line: &[u8], start: usize) -> Result<(CmdArg<'_>, usize)> {
  let mut idx = start;
  let mut lit_end = start;
  let mut owned: Option<Vec<u8>> = None;
  let mut in_double = false;
  let mut in_single = false;
  loop {
    if idx >= line.len() {
      if in_double || in_single {
        return Err(Error::Inline);
      }
      break;
    }
    let byte = line[idx];
    if in_double {
      if byte == b'\\'
        && idx + 3 < line.len()
        && line[idx + 1] == b'x'
        && is_hex(line[idx + 2])
        && is_hex(line[idx + 3])
      {
        let decoded = hex_val(line[idx + 2]) * 16 + hex_val(line[idx + 3]);
        push_byte(&mut owned, line, start, lit_end, decoded);
        idx += 4;
      } else if byte == b'\\' && idx + 1 < line.len() {
        push_byte(&mut owned, line, start, lit_end, unescape(line[idx + 1]));
        idx += 2;
      } else if byte == b'"' {
        materialize(&mut owned, line, start, lit_end);
        in_double = false;
        idx += 1;
      } else {
        push_byte(&mut owned, line, start, lit_end, byte);
        idx += 1;
      }
    } else if in_single {
      if byte == b'\\' && idx + 1 < line.len() && line[idx + 1] == b'\'' {
        push_byte(&mut owned, line, start, lit_end, b'\'');
        idx += 2;
      } else if byte == b'\'' {
        materialize(&mut owned, line, start, lit_end);
        in_single = false;
        idx += 1;
      } else {
        push_byte(&mut owned, line, start, lit_end, byte);
        idx += 1;
      }
    } else {
      match byte {
        _ if is_blank(byte) => {
          idx += 1;
          break;
        }
        b'"' => {
          materialize(&mut owned, line, start, lit_end);
          in_double = true;
          idx += 1;
        }
        b'\'' => {
          materialize(&mut owned, line, start, lit_end);
          in_single = true;
          idx += 1;
        }
        _ => {
          push_literal(&mut owned, &mut lit_end, idx, byte);
          idx += 1;
        }
      }
    }
  }
  let arg = match owned {
    Some(raw) => CmdArg::Owned(raw),
    None => CmdArg::Borrowed(&line[start..lit_end]),
  };
  Ok((arg, idx))
}

/// Appends one literal byte, keeping the borrowed prefix contiguous.
fn push_literal(owned: &mut Option<Vec<u8>>, lit_end: &mut usize, idx: usize, byte: u8) {
  match owned {
    Some(raw) => raw.push(byte),
    None => *lit_end = idx + 1,
  }
}

/// Appends one decoded byte, copying the borrowed prefix on first use.
fn push_byte(owned: &mut Option<Vec<u8>>, line: &[u8], start: usize, lit_end: usize, byte: u8) {
  match owned {
    Some(raw) => raw.push(byte),
    None => {
      let mut raw = line[start..lit_end].to_vec();
      raw.push(byte);
      *owned = Some(raw);
    }
  }
}

/// Switches a token to owned storage without appending anything.
fn materialize(owned: &mut Option<Vec<u8>>, line: &[u8], start: usize, lit_end: usize) {
  if owned.is_none() {
    *owned = Some(line[start..lit_end].to_vec());
  }
}

/// Strips at most one inline line terminator.
fn strip_terminator(line: &[u8]) -> &[u8] {
  if let Some(stripped) = line.strip_suffix(b"\r\n") {
    stripped
  } else {
    line.strip_suffix(b"\n").unwrap_or(line)
  }
}

/// Whitespace skipped between inline arguments, matching C `isspace`.
const fn is_blank(byte: u8) -> bool {
  matches!(byte, b' ' | b'\t' | b'\n' | b'\x0b' | b'\x0c' | b'\r')
}

const fn is_hex(byte: u8) -> bool {
  byte.is_ascii_hexdigit()
}

fn hex_val(byte: u8) -> u8 {
  match byte {
    b'0'..=b'9' => byte - b'0',
    _ => byte.to_ascii_lowercase() - b'a' + 10,
  }
}

const fn unescape(byte: u8) -> u8 {
  match byte {
    b'n' => b'\n',
    b'r' => b'\r',
    b't' => b'\t',
    b'b' => 8,
    b'a' => 7,
    other => other,
  }
}

/// Decodes a pipelined stream of RESP arrays and inline command lines.
///
/// A partial request leaves [`Self::position`] unchanged and returns
/// [`Error::Incomplete`], so the session can append bytes and retry. Blank
/// inline lines are skipped.
#[derive(Debug, Clone)]
pub struct RequestDecoder<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> RequestDecoder<'a> {
  /// Wraps the currently received bytes.
  #[inline]
  #[must_use]
  pub const fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  /// Wraps a frozen `hio_buf` receive buffer without copying it.
  #[inline]
  #[must_use]
  pub fn from_buf(buf: &'a LocalBuf) -> Self {
    Self::new(buf.as_slice())
  }

  /// Bytes consumed by every request decoded so far.
  #[inline]
  #[must_use]
  pub const fn position(&self) -> usize {
    self.pos
  }

  /// Whether the whole buffer has been consumed.
  #[inline]
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.pos >= self.raw.len()
  }

  /// Decodes the next request, or `None` at the buffer end.
  ///
  /// A partial request returns [`Error::Incomplete`] and leaves the position
  /// at the request start, even when blank inline lines preceded it, so the
  /// caller can append bytes and retry from the same offset.
  pub fn next_request(&mut self) -> Result<Option<Request<'a>>> {
    let start = self.pos;
    match self.decode_request() {
      Err(Error::Incomplete) => {
        self.pos = start;
        Err(Error::Incomplete)
      }
      other => other,
    }
  }

  fn decode_request(&mut self) -> Result<Option<Request<'a>>> {
    loop {
      let Some(rest) = self.raw.get(self.pos..) else {
        return Ok(None);
      };
      let Some(&first) = rest.first() else {
        return Ok(None);
      };
      if first == b'*' {
        let mut decoder = RespDecoder::new(rest);
        let Some(frame) = decoder.next_frame()? else {
          return Ok(None);
        };
        self.pos += decoder.position();
        return Ok(Some(Request::Frame(frame)));
      }
      let Some(nl) = rest.iter().position(|&byte| byte == b'\n') else {
        // A trailing CR may be the first half of the line terminator, so it
        // does not count against the payload limit yet.
        let pending = rest.len() - usize::from(rest.last() == Some(&b'\r'));
        if pending > INLINE_MAX_BYTES {
          return Err(Error::InlineTooLong);
        }
        return Err(Error::Incomplete);
      };
      // Include the terminator so `parse_inline` strips a full CRLF instead
      // of leaving the CR to inflate the measured payload length.
      let arg_li = parse_inline(&rest[..=nl])?;
      self.pos += nl + 1;
      if arg_li.is_empty() {
        continue;
      }
      return Ok(Some(Request::Inline(arg_li)));
    }
  }
}
