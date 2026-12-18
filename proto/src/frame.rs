//! RESP2/RESP3 frame model, streaming decoder and buffer encoder.
//!
//! The decoder borrows simple, bulk and aggregate payloads from the receive
//! buffer; only aggregate frames allocate their element list. The encoder
//! writes straight into an `hio_buf` buffer so a session never builds an
//! intermediate `String` for the wire body.

use core::str;

use hio_buf::{LocalBuf, LocalBufMut};
use zmij::Buffer as ZmijBuffer;

use crate::error::{Error, Result};

/// Maximum nesting depth accepted by the decoder and encoder.
pub const MAX_DEPTH: usize = 32;

/// Maximum element count one aggregate frame may declare.
///
/// A peer can claim any count before its payload arrives, so the decoder
/// rejects counts above this ceiling with [`Error::Length`] instead of
/// preallocating from the claim.
pub const MAX_AGGREGATE_LEN: usize = 1024 * 1024;

/// Maximum payload length of one bulk, verbatim or blob error string.
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;

/// Element slots preallocated before an aggregate payload actually arrives.
///
/// The decoder grows the vector as elements decode, so a truncated frame never
/// pins memory proportional to a hostile declared count.
const PREALLOC_CAP: usize = 64;

/// Line terminator of every RESP frame.
pub const CRLF: &[u8; 2] = b"\r\n";

/// Wire dialect negotiated by `HELLO`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RespVersion {
  /// RESP2, the default dialect every client understands.
  #[default]
  Resp2,
  /// RESP3 with maps, sets, booleans, doubles and push frames.
  Resp3,
}

impl RespVersion {
  /// Numeric `HELLO` protocol version.
  #[inline]
  #[must_use]
  pub const fn hello_ver(self) -> u32 {
    match self {
      Self::Resp2 => 2,
      Self::Resp3 => 3,
    }
  }

  /// Resolves a `HELLO` protocol version, rejecting anything outside `2..=3`.
  #[inline]
  #[must_use]
  pub const fn from_hello_ver(raw: u32) -> Option<Self> {
    match raw {
      2 => Some(Self::Resp2),
      3 => Some(Self::Resp3),
      _ => None,
    }
  }
}

/// Ordered elements of one RESP array, set or push frame.
pub type RespArray<'a> = Vec<RespFrame<'a>>;

/// One key/value entry of a RESP3 map.
pub type RespMapEntry<'a> = (RespFrame<'a>, RespFrame<'a>);

/// Ordered entries of one RESP3 map or attribute frame.
pub type RespMap<'a> = Vec<RespMapEntry<'a>>;

/// One decoded RESP2/RESP3 frame.
#[derive(Debug, Clone, PartialEq)]
pub enum RespFrame<'a> {
  /// `+` simple string.
  Simple(&'a [u8]),
  /// `-` simple error.
  Error(&'a [u8]),
  /// `:` signed integer.
  Integer(i64),
  /// `$` bulk string, or a null bulk string.
  Bulk(Option<&'a [u8]>),
  /// `*` array, or a null array.
  Array(Option<RespArray<'a>>),
  /// `%` RESP3 map, or a null map.
  Map(Option<RespMap<'a>>),
  /// `~` RESP3 set, or a null set.
  Set(Option<RespArray<'a>>),
  /// `#` RESP3 boolean.
  Bool(bool),
  /// `,` RESP3 double.
  Double(f64),
  /// `_` RESP3 null.
  Null,
  /// `(` RESP3 big number encoded as decimal text.
  BigNumber(&'a [u8]),
  /// `=` RESP3 verbatim string including its 3-byte format tag and colon.
  Verbatim(&'a [u8]),
  /// `!` RESP3 blob error.
  BlobError(&'a [u8]),
  /// `|` RESP3 attribute map that annotates the following frame.
  Attribute(RespMap<'a>),
  /// `>` RESP3 out-of-band push frame.
  Push(RespArray<'a>),
}

impl<'a> RespFrame<'a> {
  /// Number of elements a caller must expect inside this aggregate.
  #[inline]
  #[must_use]
  pub fn element_cnt(&self) -> usize {
    match self {
      Self::Array(Some(item_li)) | Self::Set(Some(item_li)) | Self::Push(item_li) => item_li.len(),
      Self::Map(Some(pair_li)) | Self::Attribute(pair_li) => pair_li.len().saturating_mul(2),
      Self::Array(None)
      | Self::Set(None)
      | Self::Map(None)
      | Self::Simple(_)
      | Self::Error(_)
      | Self::Integer(_)
      | Self::Bulk(_)
      | Self::Bool(_)
      | Self::Double(_)
      | Self::Null
      | Self::BigNumber(_)
      | Self::Verbatim(_)
      | Self::BlobError(_) => 0,
    }
  }
}

/// Encodes one frame into a fresh byte vector.
pub fn encode_vec(frame: &RespFrame<'_>, version: RespVersion) -> Result<Vec<u8>> {
  let mut out = LocalBufMut::new();
  encode(frame, version, &mut out)?;
  Ok(out.as_slice().to_vec())
}

/// Encodes one frame into `out` using the negotiated dialect.
///
/// Encoding is strict: a RESP3-only frame for a RESP2 peer fails with
/// [`Error::Resp2Only`] instead of silently degrading. Use the crate's
/// `put_*` reply writers when a response must downgrade for RESP2.
pub fn encode(frame: &RespFrame<'_>, version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
  encode_depth(frame, version, out, 0)
}

fn encode_depth(
  frame: &RespFrame<'_>,
  version: RespVersion,
  out: &mut LocalBufMut,
  depth: usize,
) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Depth);
  }
  match frame {
    RespFrame::Simple(raw) => {
      reject_crlf(raw)?;
      out.put_u8(b'+');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Error(raw) => {
      reject_crlf(raw)?;
      out.put_u8(b'-');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Integer(raw) => {
      out.put_u8(b':');
      put_i64(*raw, out);
      out.put_slice(CRLF);
    }
    RespFrame::Bulk(raw) => put_bulk(*raw, out)?,
    RespFrame::Array(raw) => match raw {
      Some(item_li) => {
        out.put_u8(b'*');
        put_len(item_li.len(), out)?;
        out.put_slice(CRLF);
        for item in item_li {
          encode_depth(item, version, out, depth + 1)?;
        }
      }
      None => out.put_slice(b"*-1\r\n"),
    },
    RespFrame::Map(raw) => {
      require_resp3(version)?;
      match raw {
        Some(pair_li) => put_pair_list(b'%', pair_li, version, out, depth)?,
        None => out.put_slice(b"%-1\r\n"),
      }
    }
    RespFrame::Set(raw) => {
      require_resp3(version)?;
      match raw {
        Some(item_li) => {
          out.put_u8(b'~');
          put_len(item_li.len(), out)?;
          out.put_slice(CRLF);
          for item in item_li {
            encode_depth(item, version, out, depth + 1)?;
          }
        }
        None => out.put_slice(b"~-1\r\n"),
      }
    }
    RespFrame::Bool(raw) => {
      require_resp3(version)?;
      out.put_slice(if *raw { b"#t\r\n" } else { b"#f\r\n" });
    }
    RespFrame::Double(raw) => {
      require_resp3(version)?;
      out.put_u8(b',');
      put_double_text(*raw, out);
      out.put_slice(CRLF);
    }
    RespFrame::Null => {
      if version == RespVersion::Resp3 {
        out.put_slice(b"_\r\n");
      } else {
        out.put_slice(b"$-1\r\n");
      }
    }
    RespFrame::BigNumber(raw) => {
      require_resp3(version)?;
      reject_crlf(raw)?;
      out.put_u8(b'(');
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Verbatim(raw) => {
      require_resp3(version)?;
      validate_verbatim(raw)?;
      out.put_u8(b'=');
      put_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::BlobError(raw) => {
      require_resp3(version)?;
      out.put_u8(b'!');
      put_len(raw.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(raw);
      out.put_slice(CRLF);
    }
    RespFrame::Attribute(pair_li) => {
      require_resp3(version)?;
      put_pair_list(b'|', pair_li, version, out, depth)?;
    }
    RespFrame::Push(item_li) => {
      require_resp3(version)?;
      out.put_u8(b'>');
      put_len(item_li.len(), out)?;
      out.put_slice(CRLF);
      for item in item_li {
        encode_depth(item, version, out, depth + 1)?;
      }
    }
  }
  Ok(())
}

fn put_bulk(raw: Option<&[u8]>, out: &mut LocalBufMut) -> Result<()> {
  match raw {
    Some(bytes) => {
      out.put_u8(b'$');
      put_len(bytes.len(), out)?;
      out.put_slice(CRLF);
      out.put_slice(bytes);
      out.put_slice(CRLF);
    }
    None => out.put_slice(b"$-1\r\n"),
  }
  Ok(())
}

fn put_pair_list(
  tag: u8,
  pair_li: &RespMap<'_>,
  version: RespVersion,
  out: &mut LocalBufMut,
  depth: usize,
) -> Result<()> {
  out.put_u8(tag);
  put_len(pair_li.len(), out)?;
  out.put_slice(CRLF);
  for (key, value) in pair_li {
    encode_depth(key, version, out, depth + 1)?;
    encode_depth(value, version, out, depth + 1)?;
  }
  Ok(())
}

/// Validates the RESP3 verbatim framing: a 3-byte format tag plus colon.
pub(crate) fn validate_verbatim(raw: &[u8]) -> Result<()> {
  if raw.len() < 4 || raw[3] != b':' {
    return Err(Error::Length);
  }
  Ok(())
}

/// Rejects CR or LF inside a payload that is not length-prefixed.
///
/// Simple strings, simple errors and big numbers end at the first CRLF, so a
/// payload carrying either byte would let a caller inject an extra frame.
pub(crate) fn reject_crlf(raw: &[u8]) -> Result<()> {
  if raw.iter().any(|&byte| byte == b'\r' || byte == b'\n') {
    Err(Error::Newline)
  } else {
    Ok(())
  }
}

#[inline]
fn require_resp3(version: RespVersion) -> Result<()> {
  if version == RespVersion::Resp3 {
    Ok(())
  } else {
    Err(Error::Resp2Only)
  }
}

pub(crate) fn put_len(len: usize, out: &mut LocalBufMut) -> Result<()> {
  let raw = i64::try_from(len).map_err(|_| Error::Length)?;
  put_i64(raw, out);
  Ok(())
}

/// Writes a signed decimal integer without an intermediate allocation.
pub(crate) fn put_i64(raw: i64, out: &mut LocalBufMut) {
  let mut buf = [0_u8; 20];
  let mut idx = buf.len();
  let mut rest = raw.unsigned_abs();
  loop {
    idx -= 1;
    buf[idx] = b'0' + (rest % 10) as u8;
    rest /= 10;
    if rest == 0 {
      break;
    }
  }
  if raw < 0 {
    idx -= 1;
    buf[idx] = b'-';
  }
  out.put_slice(&buf[idx..]);
}

/// Writes the textual form shared by RESP2 bulk doubles and RESP3 doubles.
pub(crate) fn put_double_text(raw: f64, out: &mut LocalBufMut) {
  if raw.is_nan() {
    out.put_slice(b"nan");
  } else if raw.is_infinite() {
    if raw.is_sign_negative() {
      out.put_slice(b"-inf");
    } else {
      out.put_slice(b"inf");
    }
  } else {
    let mut buf = ZmijBuffer::new();
    out.put_slice(buf.format_finite(raw).as_bytes());
  }
}

/// Streaming decoder over one receive buffer.
///
/// A caller keeps the decoder across reads: [`Self::next_frame`] returns
/// `Err(Error::Incomplete)` while the buffer only holds a partial frame and
/// keeps [`Self::position`] at the frame start, so the receive loop can read
/// more bytes and resume at the same position.
#[derive(Debug, Clone)]
pub struct RespDecoder<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> RespDecoder<'a> {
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

  /// Bytes consumed by every frame decoded so far.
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

  /// Decodes the next complete frame, or `None` at the buffer end.
  pub fn next_frame(&mut self) -> Result<Option<RespFrame<'a>>> {
    if self.is_empty() {
      return Ok(None);
    }
    let start = self.pos;
    match self.parse(0) {
      Ok(frame) => Ok(Some(frame)),
      Err(Error::Incomplete) => {
        self.pos = start;
        Err(Error::Incomplete)
      }
      Err(err) => Err(err),
    }
  }

  fn parse(&mut self, depth: usize) -> Result<RespFrame<'a>> {
    if depth > MAX_DEPTH {
      return Err(Error::Depth);
    }
    let tag = self.next_byte()?;
    match tag {
      b'+' => Ok(RespFrame::Simple(self.read_line()?)),
      b'-' => Ok(RespFrame::Error(self.read_line()?)),
      b':' => Ok(RespFrame::Integer(parse_i64(self.read_line()?)?)),
      b'$' => self.parse_bulk().map(RespFrame::Bulk),
      b'*' => self.parse_array(depth).map(RespFrame::Array),
      b'%' => self.parse_map(depth).map(RespFrame::Map),
      b'~' => self.parse_array(depth).map(RespFrame::Set),
      b'#' => self.parse_bool(),
      b',' => self.parse_double(),
      b'_' => {
        self.expect_crlf()?;
        Ok(RespFrame::Null)
      }
      b'(' => Ok(RespFrame::BigNumber(self.read_line()?)),
      b'=' => self.parse_verbatim().map(RespFrame::Verbatim),
      b'!' => self.parse_blob().map(RespFrame::BlobError),
      b'|' => self.parse_attribute(depth).map(RespFrame::Attribute),
      b'>' => self.parse_push(depth).map(RespFrame::Push),
      other => Err(Error::TypeByte(other)),
    }
  }

  fn next_byte(&mut self) -> Result<u8> {
    let byte = self.raw.get(self.pos).copied().ok_or(Error::Incomplete)?;
    self.pos += 1;
    Ok(byte)
  }

  fn read_line(&mut self) -> Result<&'a [u8]> {
    let rest = self.raw.get(self.pos..).ok_or(Error::Incomplete)?;
    let end = rest
      .windows(CRLF.len())
      .position(|win| win == CRLF)
      .ok_or(Error::Incomplete)?;
    let line = &rest[..end];
    self.pos += end + CRLF.len();
    Ok(line)
  }

  fn read_bytes(&mut self, len: usize) -> Result<&'a [u8]> {
    let end = self.pos.checked_add(len).ok_or(Error::Length)?;
    let raw = self.raw.get(self.pos..end).ok_or(Error::Incomplete)?;
    self.pos = end;
    Ok(raw)
  }

  fn expect_crlf(&mut self) -> Result<()> {
    if self
      .raw
      .get(self.pos..)
      .is_some_and(|rest| rest.starts_with(CRLF))
    {
      self.pos += CRLF.len();
      Ok(())
    } else if self.raw.len() < self.pos + CRLF.len() {
      Err(Error::Incomplete)
    } else {
      Err(Error::Length)
    }
  }

  /// Reads one declared length.
  ///
  /// `-1` is the only null marker; any smaller value is a protocol error. A
  /// non-negative length above `limit` is rejected before allocation so a
  /// hostile peer cannot request an unbounded aggregate or bulk payload.
  fn parse_len(&mut self, limit: usize) -> Result<Option<usize>> {
    let raw = parse_i64(self.read_line()?)?;
    match raw {
      -1 => Ok(None),
      raw if raw < -1 => Err(Error::Length),
      raw => {
        let cap = i64::try_from(limit).unwrap_or(i64::MAX);
        if raw > cap {
          return Err(Error::Length);
        }
        usize::try_from(raw).map(Some).map_err(|_| Error::Length)
      }
    }
  }

  fn parse_bulk(&mut self) -> Result<Option<&'a [u8]>> {
    let Some(len) = self.parse_len(MAX_BULK_LEN)? else {
      return Ok(None);
    };
    let raw = self.read_bytes(len)?;
    self.expect_crlf()?;
    Ok(Some(raw))
  }

  fn parse_array(&mut self, depth: usize) -> Result<Option<RespArray<'a>>> {
    let Some(cnt) = self.parse_len(MAX_AGGREGATE_LEN)? else {
      return Ok(None);
    };
    let mut item_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
    for _ in 0..cnt {
      item_li.push(self.parse(depth + 1)?);
    }
    Ok(Some(item_li))
  }

  fn parse_map(&mut self, depth: usize) -> Result<Option<RespMap<'a>>> {
    self.parse_pair_list(depth)
  }

  fn parse_attribute(&mut self, depth: usize) -> Result<RespMap<'a>> {
    self.parse_pair_list(depth)?.ok_or(Error::Length)
  }

  fn parse_pair_list(&mut self, depth: usize) -> Result<Option<RespMap<'a>>> {
    let Some(cnt) = self.parse_len(MAX_AGGREGATE_LEN)? else {
      return Ok(None);
    };
    let mut pair_li = Vec::with_capacity(cnt.min(PREALLOC_CAP));
    for _ in 0..cnt {
      pair_li.push((self.parse(depth + 1)?, self.parse(depth + 1)?));
    }
    Ok(Some(pair_li))
  }

  fn parse_push(&mut self, depth: usize) -> Result<RespArray<'a>> {
    self.parse_array(depth)?.ok_or(Error::Length)
  }

  fn parse_bool(&mut self) -> Result<RespFrame<'a>> {
    let raw = self.next_byte()?;
    self.expect_crlf()?;
    match raw {
      b't' => Ok(RespFrame::Bool(true)),
      b'f' => Ok(RespFrame::Bool(false)),
      other => Err(Error::TypeByte(other)),
    }
  }

  fn parse_double(&mut self) -> Result<RespFrame<'a>> {
    let raw = self.read_line()?;
    match raw {
      b"nan" => Ok(RespFrame::Double(f64::NAN)),
      b"inf" => Ok(RespFrame::Double(f64::INFINITY)),
      b"-inf" => Ok(RespFrame::Double(f64::NEG_INFINITY)),
      _ => {
        let text = str::from_utf8(raw).map_err(|_| Error::Double)?;
        let value = text.parse::<f64>().map_err(|_| Error::Double)?;
        // Alternative spellings such as `infinity`, `INF` or `NaN` parse to a
        // non-finite value; the wire only allows the exact spellings above.
        if !value.is_finite() {
          return Err(Error::Double);
        }
        Ok(RespFrame::Double(value))
      }
    }
  }

  fn parse_verbatim(&mut self) -> Result<&'a [u8]> {
    let Some(len) = self.parse_len(MAX_BULK_LEN)? else {
      return Err(Error::Length);
    };
    let raw = self.read_bytes(len)?;
    self.expect_crlf()?;
    validate_verbatim(raw)?;
    Ok(raw)
  }

  fn parse_blob(&mut self) -> Result<&'a [u8]> {
    let Some(len) = self.parse_len(MAX_BULK_LEN)? else {
      return Err(Error::Length);
    };
    let raw = self.read_bytes(len)?;
    self.expect_crlf()?;
    Ok(raw)
  }
}

/// Parses a strict decimal `i64`; RESP does not allow a leading plus sign.
fn parse_i64(raw: &[u8]) -> Result<i64> {
  let (negative, digits) = match raw.split_first() {
    Some((b'-', rest)) => (true, rest),
    Some((b'+', _)) => return Err(Error::Integer),
    _ => (false, raw),
  };
  if digits.is_empty() {
    return Err(Error::Integer);
  }
  let mut value = 0_u64;
  for &byte in digits {
    if !byte.is_ascii_digit() {
      return Err(Error::Integer);
    }
    value = value
      .checked_mul(10)
      .and_then(|acc| acc.checked_add(u64::from(byte - b'0')))
      .ok_or(Error::Integer)?;
  }
  if negative {
    if value == i64::MAX as u64 + 1 {
      Ok(i64::MIN)
    } else {
      let magnitude = i64::try_from(value).map_err(|_| Error::Integer)?;
      Ok(-magnitude)
    }
  } else {
    i64::try_from(value).map_err(|_| Error::Integer)
  }
}
