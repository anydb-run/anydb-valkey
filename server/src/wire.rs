//! Physical Valkey transport and buffered RESP request framing.
//!
//! The wire keeps at most [`MAX_PACKET_LEN`] bytes of one command and rejects
//! any frame that grows past it before allocating the reply. Inline lines are
//! bounded by [`MAX_INLINE_LINE`] inside the RESP decoder, so an unauthenticated
//! peer can never make the server preallocate a hostile payload.

use core::{fmt as core_fmt, mem::take, net::IpAddr, str::from_utf8};
use std::{io::Error as StdIoError, net::SocketAddr};

use anydb_engine_spi::IdleTls;
use anydb_net::IoStream;
use anydb_valkey_proto::{CmdArgLi, Error as RespError, INLINE_MAX_BYTES, Request, RequestDecoder};
use hio::{
  IoError as HioError,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  net::AsyncReadable,
  tcp::TcpStream,
  tls::TlsStream,
};
use hio_buf::LocalBufMut;

use crate::error::{Error, Result};

/// Bytes of one socket read used to refill the command buffer.
const READ_CHUNK_BYTE: usize = 8 * 1024;
/// Buffered prefix that triggers an in-place compaction.
const COMPACT_THRESHOLD_BYTE: usize = 64 * 1024;
/// Maximum bytes of one command frame accepted from a peer.
pub const MAX_PACKET_LEN: usize = 64 * 1024 * 1024;
/// Maximum inline command length accepted from a peer.
pub const MAX_INLINE_LINE: usize = INLINE_MAX_BYTES;

const _: () = assert!(MAX_PACKET_LEN > MAX_INLINE_LINE);

/// Converts one driver failure into the crate error.
fn io_error(err: HioError) -> Error {
  Error::Io(StdIoError::from(err))
}

/// Detaches one transport into its raw TCP handle and parked TLS state.
///
/// A local socket cannot be dehydrated into the idle pool, so it is rejected.
pub fn detach_idle(io: IoStream) -> Result<(TcpStream, IdleTls)> {
  if io.has_buffered_read() {
    // Userspace TLS can hold plaintext the driver already decrypted, so parking
    // the socket would strand that byte and hang the resumed connection.
    return Err(Error::Protocol("tls read buffer is not drained"));
  }
  match io {
    IoStream::Tcp(io) => Ok((io, IdleTls::Plain)),
    IoStream::Tls(tls) => {
      // Record protection stays in userspace for the whole connection, so the
      // detached state is the machine the resumed session restores.
      let (io, state) = tls.into_parts();
      Ok((io, IdleTls::UserTls(Box::new(state))))
    }
    IoStream::Uds(_) => Err(Error::Uds),
  }
}

/// Rebuilds one transport from its parked TCP handle and TLS state.
#[must_use]
pub fn stream_from_idle(io: TcpStream, tls: IdleTls) -> IoStream {
  match tls {
    // Kernel TLS offload is no longer requested by the transport layer, so a
    // parked transport only carries plaintext or a userspace machine.
    IdleTls::Plain | IdleTls::Ktls => IoStream::Tcp(io),
    IdleTls::UserTls(state) => IoStream::Tls(TlsStream::from_parts(io, *state)),
  }
}

/// Buffered RESP request reader over one Valkey transport.
pub struct ValkeyWire {
  io: IoStream,
  peer: Option<SocketAddr>,
  buf: Vec<u8>,
  /// Read scratch reused across refills, so a steady stream allocates nothing.
  read_buf: Vec<u8>,
  pos: usize,
  tx_byte: u64,
}

impl ValkeyWire {
  /// Wraps one transport without any buffered prefix.
  #[must_use]
  pub fn new(io: IoStream, peer: Option<SocketAddr>) -> Self {
    Self {
      io,
      peer,
      buf: Vec::new(),
      read_buf: Vec::with_capacity(READ_CHUNK_BYTE),
      pos: 0,
      tx_byte: 0,
    }
  }

  /// Wraps one transport with bytes already drained from an inline attempt.
  #[must_use]
  pub fn with_prefix(io: IoStream, peer: Option<SocketAddr>, prefix: &[u8]) -> Self {
    let mut wire = Self::new(io, peer);
    wire.buf.extend_from_slice(prefix);
    wire
  }

  /// Peer address of this connection.
  #[inline]
  #[must_use]
  pub const fn peer(&self) -> Option<SocketAddr> {
    self.peer
  }

  /// Whether the transport negotiated TLS.
  #[inline]
  #[must_use]
  pub fn is_tls(&self) -> bool {
    self.io.is_tls()
  }

  /// Bytes of a partially received command still buffered.
  #[inline]
  #[must_use]
  pub fn buffered_byte(&self) -> usize {
    self.buf.len().saturating_sub(self.pos)
  }

  /// Whether no byte of a command is buffered, including userspace TLS plaintext.
  #[inline]
  #[must_use]
  pub fn is_clean_idle(&self) -> bool {
    self.buffered_byte() == 0 && !self.io.has_buffered_read()
  }

  /// Waits until [`Self::read_command`] could make progress, consuming nothing.
  ///
  /// A pushed frame or an idle timeout cancels this future instead of a read,
  /// so no byte already received by the transport can be dropped with the
  /// cancelled task. Once it resolves, the caller runs the read to completion
  /// outside any `select`.
  ///
  /// # Errors
  ///
  /// Returns the transport failure reported by the readiness wait.
  pub async fn wait_readable(&self) -> Result<()> {
    if self.buffered_byte() > 0 || self.io.has_buffered_read() {
      return Ok(());
    }
    self.io.readable().await.map_err(io_error)
  }

  /// Detaches the transport for idle parking.
  pub fn into_idle(self) -> Result<(TcpStream, IdleTls)> {
    detach_idle(self.io)
  }

  /// Reads one complete command into a reused argument buffer.
  ///
  /// Returns `false` at a clean end of stream. The connection-owned buffer is
  /// refilled in place, so a steady stream allocates no per-command vectors.
  ///
  /// # Errors
  ///
  /// Returns a transport failure, a malformed frame or a command larger than
  /// [`MAX_PACKET_LEN`].
  pub async fn read_command_into(&mut self, out: &mut Vec<Vec<u8>>) -> Result<bool> {
    loop {
      if self.take_command_into(out)? {
        return Ok(true);
      }
      if self.buffered_byte() > MAX_PACKET_LEN {
        return Err(Error::Protocol("command frame exceeds the limit"));
      }
      let mut scratch = take(&mut self.read_buf);
      scratch.clear();
      // A cancelled read (select timeout or pub/sub wake) drops the owned
      // scratch, so the next call receives an empty vector. Reserving the read
      // chunk keeps `io.read` from seeing a zero-capacity buffer, which would
      // report zero bytes and be mistaken for a clean end of stream.
      if scratch.capacity() < READ_CHUNK_BYTE {
        scratch.reserve(READ_CHUNK_BYTE);
      }
      let (res, chunk) = self.io.read(scratch).await;
      let cnt = res.map_err(io_error)?;
      self.buf.extend_from_slice(&chunk[..cnt]);
      self.read_buf = chunk;
      if cnt == 0 {
        return Ok(false);
      }
      if self.buffered_byte() > MAX_PACKET_LEN {
        return Err(Error::Protocol("command frame exceeds the limit"));
      }
    }
  }

  /// Reads one complete command as owned argument bytes.
  ///
  /// Returns `None` at a clean end of stream. The replica transport keeps the
  /// allocating form because its frames carry REPLCONF payloads.
  ///
  /// # Errors
  ///
  /// Returns a transport failure, a malformed frame or a command larger than
  /// [`MAX_PACKET_LEN`].
  pub async fn read_command(&mut self) -> Result<Option<Vec<Vec<u8>>>> {
    let mut out = Vec::new();
    if self.read_command_into(&mut out).await? {
      Ok(Some(out))
    } else {
      Ok(None)
    }
  }

  /// Takes one complete buffered command into a reused argument buffer.
  ///
  /// Returns `false` when the buffer holds no complete frame, so the active
  /// loop can flush the replies of every frame it executed in one write.
  ///
  /// # Errors
  ///
  /// Returns a malformed frame error.
  pub fn take_buffered_command_into(&mut self, out: &mut Vec<Vec<u8>>) -> Result<bool> {
    self.take_command_into(out)
  }

  /// Writes one encoded reply and clears the transmit buffer.
  ///
  /// # Errors
  ///
  /// Returns the transport failure.
  pub async fn write_reply(&mut self, out: &mut LocalBufMut) -> Result<()> {
    if out.is_empty() {
      return Ok(());
    }
    // Hand the encoded buffer to the driver and take it back after the write,
    // so a reply costs no second heap copy and the connection keeps the same
    // allocation for its next reply.
    let raw = take(out);
    self.tx_byte = self
      .tx_byte
      .saturating_add(u64::try_from(raw.len()).unwrap_or(u64::MAX));
    let (res, mut raw) = self.io.write_all(raw).await;
    raw.clear();
    *out = raw;
    res.map_err(io_error)?;
    self.io.flush().await.map_err(io_error)
  }

  /// Writes one already encoded replication chunk and flushes it.
  ///
  /// # Errors
  ///
  /// Returns the transport failure.
  pub async fn write_raw(&mut self, raw: Vec<u8>) -> Result<()> {
    if raw.is_empty() {
      return Ok(());
    }
    let len = u64::try_from(raw.len())
      .map_err(|_| Error::Protocol("reply length overflows the byte counter"))?;
    self.tx_byte = self.tx_byte.saturating_add(len);
    let (res, _) = self.io.write_all(raw).await;
    res.map_err(io_error)?;
    self.io.flush().await.map_err(io_error)
  }

  /// Takes the number of wire bytes written since the previous call.
  #[inline]
  pub fn take_tx_byte(&mut self) -> u64 {
    take(&mut self.tx_byte)
  }

  /// Takes one complete request out of the buffer into a reused buffer.
  fn take_command_into(&mut self, out: &mut Vec<Vec<u8>>) -> Result<bool> {
    if self.pos >= self.buf.len() {
      self.reset_buf();
      return Ok(false);
    }
    let mut decoder = RequestDecoder::new(&self.buf[self.pos..]);
    let request = match decoder.next_request() {
      Ok(Some(request)) => request,
      Ok(None) => {
        // Consumed blank inline lines still advance the buffer, otherwise a
        // peer could pin them until the packet bound triggers.
        let consumed = decoder.position();
        self.advance(consumed);
        return Ok(false);
      }
      // The frame continues past the buffered prefix; the caller reads the
      // remaining TCP chunks and retries from the same offset.
      Err(RespError::Incomplete) => return Ok(false),
      Err(err) => return Err(err.into()),
    };
    let consumed = decoder.position();
    copy_request_into(request, out)?;
    self.advance(consumed);
    Ok(true)
  }

  /// Advances the read cursor and compacts the consumed prefix.
  fn advance(&mut self, consumed: usize) {
    self.pos += consumed;
    if self.pos >= self.buf.len() {
      self.reset_buf();
    } else if self.pos >= COMPACT_THRESHOLD_BYTE {
      self.buf.drain(..self.pos);
      self.pos = 0;
    }
  }

  /// Drops every fully consumed byte.
  fn reset_buf(&mut self) {
    self.buf.clear();
    self.pos = 0;
  }
}

/// Copies one decoded request into a reused argument buffer.
///
/// Every argument slot keeps its allocation across commands, so a steady
/// pipeline refills the same vectors instead of handing out fresh ones.
fn copy_request_into(request: Request<'_>, out: &mut Vec<Vec<u8>>) -> Result<()> {
  match request {
    Request::Frame(frame) => {
      let arg_li = CmdArgLi::from_frame(&frame)?;
      fill_reused(arg_li.arg_li().iter().map(|arg| arg.as_bytes()), out);
    }
    Request::Inline(arg_li) => fill_reused(arg_li.iter().map(|arg| arg.as_bytes()), out),
  }
  Ok(())
}

/// Refills `out` with the decoded arguments, reusing every existing slot.
fn fill_reused<'a>(raw_li: impl Iterator<Item = &'a [u8]>, out: &mut Vec<Vec<u8>>) {
  out.clear();
  let mut filled = 0;
  for raw in raw_li {
    match out.get_mut(filled) {
      Some(slot) => {
        slot.clear();
        slot.extend_from_slice(raw);
      }
      None => out.push(raw.to_vec()),
    }
    filled += 1;
  }
  out.truncate(filled);
}

/// Canonical IP text formatted into a fixed stack buffer.
pub(crate) struct StackIpText {
  buf: [u8; 46],
  len: usize,
}

impl StackIpText {
  /// Formats one address without touching the heap.
  pub(crate) fn of(addr: IpAddr) -> Self {
    use core::fmt::Write as _;
    let mut slot = Self {
      buf: [0; 46],
      len: 0,
    };
    let _ = write!(slot, "{addr}");
    slot
  }

  /// Formatted text.
  #[inline]
  pub(crate) fn as_str(&self) -> &str {
    // `write!` only ever appends valid UTF-8, so the prefix is text.
    from_utf8(&self.buf[..self.len]).unwrap_or_default()
  }
}

impl core_fmt::Write for StackIpText {
  fn write_str(&mut self, raw: &str) -> core_fmt::Result {
    let end = self.len.saturating_add(raw.len());
    if end > self.buf.len() {
      return Err(core_fmt::Error);
    }
    self.buf[self.len..end].copy_from_slice(raw.as_bytes());
    self.len = end;
    Ok(())
  }
}
