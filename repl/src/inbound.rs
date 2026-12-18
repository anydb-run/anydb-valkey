//! Pure-Rust inbound `REPLICAOF` state machine.
//!
//! [`ReplicaClient`] turns bytes received from an upstream Valkey primary into
//! [`ReplicaAction`] values: handshake commands to write back, decoded snapshot
//! entries, tagged incremental write commands and periodic `REPLCONF ACK`
//! frames. It never owns a socket, so the transport loop stays with the caller
//! and the whole negotiation replays deterministically in tests.

use core::str::from_utf8;

use anydb_base::cpu;
use anydb_engine_spi::CdcOrigin;
use anydb_valkey_proto::{Error as ProtoError, RespDecoder, RespFrame, RespVersion, encode_vec};
use itoa::Buffer;

use crate::{
  error::{Error, Result},
  rdb::{RdbDecoder, RdbEntry, SnapshotEntry},
  replid::is_repl_id,
  source::{REPL_ID_LEN, ReplPos, source_tag},
};

/// Largest status line or payload header accepted before its terminator.
pub const MAX_REPLICA_LINE_BYTES: usize = 4096;
/// Largest unparsed byte buffer held by one replica link.
pub const MAX_REPLICA_BUFFER_BYTES: usize = 128 * 1024 * 1024;
/// Largest single propagated write command accepted.
pub const MAX_REPLICA_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Width of the diskless replication end marker.
pub const EOF_MARKER_LEN: usize = REPL_ID_LEN;
/// Default byte gap between two `REPLCONF ACK` frames.
pub const DEFAULT_ACK_INTERVAL_BYTES: u64 = 1024;

/// Command names used by the replica handshake.
const CMD_PING: &[u8] = b"PING";
const CMD_AUTH: &[u8] = b"AUTH";
const CMD_REPLCONF: &[u8] = b"REPLCONF";
const CMD_PSYNC: &[u8] = b"PSYNC";
const TOKEN_LISTENING_PORT: &[u8] = b"listening-port";
const TOKEN_CAPA: &[u8] = b"capa";
const TOKEN_EOF: &[u8] = b"eof";
const TOKEN_PSYNC2: &[u8] = b"psync2";
const TOKEN_GETACK: &[u8] = b"GETACK";
const TOKEN_ACK: &[u8] = b"ACK";
const FULL_RESYNC: &[u8] = b"FULLRESYNC ";
const CONTINUE: &[u8] = b"CONTINUE";

/// Credential presented to the upstream primary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaAuth {
  /// ACL user name, or `None` for the single-argument `AUTH` form.
  pub user: Option<String>,
  /// Cleartext password sent over the replication link.
  pub password: String,
}

/// Static configuration of one replica link.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaCfg {
  /// Upstream host name or numeric address.
  pub host: String,
  /// Upstream client port.
  pub port: u16,
  /// Port this replica announces through `REPLCONF listening-port`.
  pub listening_port: u16,
  /// Optional upstream credential.
  pub auth: Option<ReplicaAuth>,
  /// Durable `(replid, offset)` checkpoint to resume from.
  pub checkpoint: Option<ReplPos>,
  /// Byte gap between two `REPLCONF ACK` frames.
  pub ack_interval_bytes: u64,
}

impl ReplicaCfg {
  /// Builds a full-resync configuration of one upstream.
  #[must_use]
  pub fn new(host: impl Into<String>, port: u16, listening_port: u16) -> Self {
    Self {
      host: host.into(),
      port,
      listening_port,
      auth: None,
      checkpoint: None,
      ack_interval_bytes: DEFAULT_ACK_INTERVAL_BYTES,
    }
  }

  /// Attaches an upstream credential.
  #[must_use]
  pub fn with_auth(mut self, auth: ReplicaAuth) -> Self {
    self.auth = Some(auth);
    self
  }

  /// Resumes from one durable checkpoint.
  #[must_use]
  pub fn with_checkpoint(mut self, checkpoint: ReplPos) -> Self {
    self.checkpoint = Some(checkpoint);
    self
  }
}

/// Lifecycle position of one replica link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplicaState {
  /// Built but not started.
  Disconnected,
  /// `PING` sent, waiting for `+PONG`.
  Ping,
  /// `AUTH` sent, waiting for `+OK`.
  Auth,
  /// `REPLCONF listening-port` sent.
  ListeningPort,
  /// `REPLCONF capa eof` sent.
  CapaEof,
  /// `REPLCONF capa psync2` sent.
  CapaPsync2,
  /// `PSYNC` sent, waiting for `+FULLRESYNC` or `+CONTINUE`.
  Psync,
  /// Streaming and applying the full-resync snapshot.
  Snapshot,
  /// Applying the incremental command stream.
  Stream,
  /// Stopped by the caller.
  Stopped,
}

/// One incremental write command tagged with the inbound anti-loop origin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplicaWrite {
  /// Command arguments in wire order.
  pub arg_li: Vec<Vec<u8>>,
  /// Anti-loop origin the applier must write onto the resulting mutations.
  pub origin: CdcOrigin,
}

/// One step produced by [`ReplicaClient::feed`].
#[derive(Debug, Clone, PartialEq)]
pub enum ReplicaAction {
  /// Bytes the caller must write to the primary socket.
  Send(Vec<u8>),
  /// One decoded snapshot key.
  Snapshot(SnapshotEntry),
  /// One incremental write command.
  Write(ReplicaWrite),
  /// The primary accepted a full resync at this position.
  FullResync(ReplPos),
  /// The primary resumed the stream, optionally rotating the identifier.
  Continue(Option<[u8; REPL_ID_LEN]>),
  /// The full-resync snapshot finished; incremental commands follow.
  Streaming,
}

/// Snapshot payload form announced by the primary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Payload {
  /// No payload header decoded yet.
  None,
  /// Fixed-length bulk payload with this many bytes outstanding.
  Fixed(u64),
  /// Diskless payload terminated by a 40-byte marker.
  Diskless([u8; EOF_MARKER_LEN]),
}

/// Incremental replica link state machine.
#[derive(Debug)]
pub struct ReplicaClient {
  cfg: ReplicaCfg,
  state: ReplicaState,
  input: Vec<u8>,
  decoder: RdbDecoder,
  payload: Payload,
  diskless_buf: Vec<u8>,
  repl_id: [u8; REPL_ID_LEN],
  offset: u64,
  last_ack_offset: u64,
}

impl ReplicaClient {
  /// Builds a link for one upstream, validating its configuration.
  ///
  /// # Errors
  ///
  /// Rejects an empty host, a zero port and a non-hexadecimal checkpoint id.
  pub fn new(cfg: ReplicaCfg) -> Result<Self> {
    validate_cfg(&cfg)?;
    // Before the first `+FULLRESYNC` the link reports the all-zero identifier
    // Valkey renders in `INFO replication`. ASCII `0` bytes keep that field
    // printable, unlike NUL padding, which clients truncate or reject.
    let (repl_id, offset) = match cfg.checkpoint {
      Some(pos) => (pos.repl_id, pos.offset),
      None => ([b'0'; REPL_ID_LEN], 0),
    };
    Ok(Self {
      cfg,
      state: ReplicaState::Disconnected,
      input: Vec::with_capacity(4096),
      decoder: RdbDecoder::new(),
      payload: Payload::None,
      diskless_buf: Vec::new(),
      repl_id,
      offset,
      last_ack_offset: 0,
    })
  }

  /// Current lifecycle position.
  #[inline]
  #[must_use]
  pub const fn state(&self) -> ReplicaState {
    self.state
  }

  /// Current replication identifier.
  #[inline]
  #[must_use]
  pub const fn repl_id(&self) -> &[u8; REPL_ID_LEN] {
    &self.repl_id
  }

  /// Offset of the next byte expected from the primary.
  #[inline]
  #[must_use]
  pub const fn offset(&self) -> u64 {
    self.offset
  }

  /// Anti-loop origin stamped onto every applied write.
  #[inline]
  #[must_use]
  pub fn origin(&self) -> CdcOrigin {
    CdcOrigin::Replica(source_tag())
  }

  /// Starts the handshake and returns the `PING` bytes to send.
  ///
  /// # Errors
  ///
  /// Rejects a second start or a start after [`Self::stop`].
  pub fn start(&mut self) -> Result<Vec<u8>> {
    if self.state != ReplicaState::Disconnected {
      return Err(Error::Link("replica link already started"));
    }
    self.state = ReplicaState::Ping;
    command(&[CMD_PING])
  }

  /// Stops the link and discards every pending byte.
  pub fn stop(&mut self) {
    self.state = ReplicaState::Stopped;
    self.input.clear();
    self.diskless_buf.clear();
    self.payload = Payload::None;
  }

  /// Consumes bytes received from the primary and yields the resulting steps.
  ///
  /// # Errors
  ///
  /// Rejects a link that was not started, an oversized line or frame, a
  /// malformed RESP frame, a rejected handshake and a corrupt snapshot.
  pub fn feed(&mut self, bytes: &[u8]) -> Result<Vec<ReplicaAction>> {
    if matches!(
      self.state,
      ReplicaState::Disconnected | ReplicaState::Stopped
    ) {
      return Err(Error::Link("replica link is not running"));
    }
    if self.input.len().saturating_add(bytes.len()) > MAX_REPLICA_BUFFER_BYTES {
      return Err(Error::Corrupt);
    }
    self.input.extend_from_slice(bytes);
    let mut action_li = Vec::new();
    loop {
      cpu::checkpoint()?;
      match self.state {
        ReplicaState::Psync => {
          // A primary may keep the link warm with bare newlines while the
          // replica waits for the resync reply; they are not a status line.
          skip_heartbeat(&mut self.input);
          let Some(line) = take_line(&mut self.input)? else {
            break;
          };
          self.handle_status(&line, &mut action_li)?;
        }
        ReplicaState::Ping
        | ReplicaState::Auth
        | ReplicaState::ListeningPort
        | ReplicaState::CapaEof
        | ReplicaState::CapaPsync2 => {
          let Some(line) = take_line(&mut self.input)? else {
            break;
          };
          self.handle_status(&line, &mut action_li)?;
        }
        ReplicaState::Snapshot => {
          // Only the payload header may be preceded by keepalive newlines; a
          // newline inside a fixed or diskless payload is body data.
          if matches!(self.payload, Payload::None) {
            skip_heartbeat(&mut self.input);
          }
          if !self.pump_snapshot(&mut action_li)? {
            break;
          }
        }
        ReplicaState::Stream => {
          if !self.pump_stream(&mut action_li)? {
            break;
          }
        }
        ReplicaState::Disconnected | ReplicaState::Stopped => break,
      }
    }
    Ok(action_li)
  }

  /// Advances the handshake after one status line.
  fn handle_status(&mut self, line: &[u8], action_li: &mut Vec<ReplicaAction>) -> Result<()> {
    let Some(status) = line.strip_prefix(b"+") else {
      return Err(Error::Link("upstream primary rejected the handshake"));
    };
    match self.state {
      ReplicaState::Ping => {
        if status != b"PONG" {
          return Err(Error::Link("upstream primary did not answer PING"));
        }
        if self.cfg.auth.is_some() {
          self.state = ReplicaState::Auth;
          action_li.push(ReplicaAction::Send(self.auth_command()?));
        } else {
          self.state = ReplicaState::ListeningPort;
          action_li.push(ReplicaAction::Send(self.listening_port_command()?));
        }
      }
      ReplicaState::Auth => {
        if status != b"OK" {
          return Err(Error::Link("upstream primary rejected AUTH"));
        }
        self.state = ReplicaState::ListeningPort;
        action_li.push(ReplicaAction::Send(self.listening_port_command()?));
      }
      ReplicaState::ListeningPort => {
        if status != b"OK" {
          return Err(Error::Link("upstream primary rejected listening-port"));
        }
        self.state = ReplicaState::CapaEof;
        action_li.push(ReplicaAction::Send(
          self.replconf_command(TOKEN_CAPA, TOKEN_EOF)?,
        ));
      }
      ReplicaState::CapaEof => {
        if status != b"OK" {
          return Err(Error::Link("upstream primary rejected capa eof"));
        }
        self.state = ReplicaState::CapaPsync2;
        action_li.push(ReplicaAction::Send(
          self.replconf_command(TOKEN_CAPA, TOKEN_PSYNC2)?,
        ));
      }
      ReplicaState::CapaPsync2 => {
        if status != b"OK" {
          return Err(Error::Link("upstream primary rejected capa psync2"));
        }
        self.state = ReplicaState::Psync;
        action_li.push(ReplicaAction::Send(self.psync_command()?));
      }
      ReplicaState::Psync => self.handle_resync(status, action_li)?,
      _ => return Err(Error::Link("unexpected replication status line")),
    }
    Ok(())
  }

  /// Parses `+FULLRESYNC <id> <offset>` or `+CONTINUE [<id>]`.
  fn handle_resync(&mut self, status: &[u8], action_li: &mut Vec<ReplicaAction>) -> Result<()> {
    if let Some(rest) = status.strip_prefix(FULL_RESYNC) {
      let (repl_id, offset) = parse_full_resync(rest)?;
      self.repl_id = repl_id;
      self.offset = offset;
      self.last_ack_offset = offset;
      self.payload = Payload::None;
      action_li.push(ReplicaAction::FullResync(ReplPos::new(repl_id, offset)));
      self.state = ReplicaState::Snapshot;
      return Ok(());
    }
    let next_id = if status == CONTINUE {
      None
    } else if let Some(raw) = status.strip_prefix(b"CONTINUE ") {
      let repl_id: [u8; REPL_ID_LEN] = raw.try_into().map_err(|_| Error::Corrupt)?;
      if !is_repl_id(&repl_id) {
        return Err(Error::Corrupt);
      }
      self.repl_id = repl_id;
      Some(repl_id)
    } else {
      return Err(Error::Link("upstream primary rejected PSYNC"));
    };
    self.last_ack_offset = self.offset;
    action_li.push(ReplicaAction::Continue(next_id));
    self.state = ReplicaState::Stream;
    Ok(())
  }

  /// Advances the snapshot payload by one bounded step.
  fn pump_snapshot(&mut self, action_li: &mut Vec<ReplicaAction>) -> Result<bool> {
    match self.payload {
      Payload::None => {
        let Some(line) = take_line(&mut self.input)? else {
          return Ok(false);
        };
        self.begin_payload(&line)?;
        Ok(true)
      }
      Payload::Fixed(remaining) => {
        // A `$0` header closes the payload immediately. Waiting for a byte
        // that never arrives would stall a truncated snapshot, so the trailer
        // is validated now and a missing `EOF` record surfaces as corruption.
        if remaining == 0 {
          self.finish_snapshot(action_li)?;
          return Ok(true);
        }
        if self.input.is_empty() {
          return Ok(false);
        }
        let take = usize::try_from(remaining)
          .unwrap_or(usize::MAX)
          .min(self.input.len());
        let chunk: Vec<u8> = self.input.drain(..take).collect();
        self.feed_rdb(&chunk, action_li)?;
        let left = remaining - take as u64;
        if left == 0 {
          self.finish_snapshot(action_li)?;
        } else {
          self.payload = Payload::Fixed(left);
        }
        Ok(true)
      }
      Payload::Diskless(marker) => {
        if self.input.is_empty() {
          return Ok(false);
        }
        self.diskless_buf.append(&mut self.input);
        if self.diskless_buf.len() > MAX_REPLICA_BUFFER_BYTES {
          return Err(Error::Corrupt);
        }
        if let Some(end) = find_marker(&self.diskless_buf, &marker) {
          let body: Vec<u8> = self.diskless_buf[..end].to_vec();
          // The primary may pipeline the first incremental commands right
          // after the marker, so they go back to the stream parser.
          let trailing: Vec<u8> = self.diskless_buf[end + EOF_MARKER_LEN..].to_vec();
          self.diskless_buf.clear();
          self.feed_rdb(&body, action_li)?;
          self.finish_snapshot(action_li)?;
          self.input = trailing;
        } else {
          let keep = EOF_MARKER_LEN - 1;
          if self.diskless_buf.len() > keep {
            let split = self.diskless_buf.len() - keep;
            let chunk: Vec<u8> = self.diskless_buf.drain(..split).collect();
            self.feed_rdb(&chunk, action_li)?;
          }
        }
        Ok(true)
      }
    }
  }

  /// Reads the `$<len>` or `$EOF:<marker>` payload header.
  fn begin_payload(&mut self, line: &[u8]) -> Result<()> {
    let Some(head) = line.strip_prefix(b"$") else {
      return Err(Error::Corrupt);
    };
    if let Some(marker) = head.strip_prefix(b"EOF:") {
      let marker: [u8; EOF_MARKER_LEN] = marker.try_into().map_err(|_| Error::Corrupt)?;
      if !is_repl_id(&marker) {
        return Err(Error::Corrupt);
      }
      self.payload = Payload::Diskless(marker);
      self.diskless_buf.clear();
      return Ok(());
    }
    let len = parse_decimal(head)?;
    self.payload = Payload::Fixed(len);
    Ok(())
  }

  /// Feeds one snapshot chunk into the RDB decoder and collects its records.
  fn feed_rdb(&mut self, chunk: &[u8], action_li: &mut Vec<ReplicaAction>) -> Result<()> {
    self.decoder.feed(chunk);
    while let Some(entry) = self.decoder.next_entry()? {
      cpu::checkpoint()?;
      match entry {
        RdbEntry::Entry(entry) => action_li.push(ReplicaAction::Snapshot(entry)),
        // RDB 81 may interleave replicated writes with the snapshot; they are
        // applied with the inbound anti-loop origin like any streamed write.
        RdbEntry::Update(arg_li) => action_li.push(ReplicaAction::Write(ReplicaWrite {
          arg_li,
          origin: self.origin(),
        })),
      }
    }
    Ok(())
  }

  /// Validates the snapshot trailer and opens the incremental stream.
  fn finish_snapshot(&mut self, action_li: &mut Vec<ReplicaAction>) -> Result<()> {
    self.decoder.finish()?;
    if self.decoder.buffered_byte() != 0 {
      return Err(Error::Corrupt);
    }
    self.payload = Payload::None;
    self.last_ack_offset = self.offset;
    self.state = ReplicaState::Stream;
    action_li.push(ReplicaAction::Streaming);
    Ok(())
  }

  /// Advances the incremental stream by every complete command frame.
  ///
  /// A local cursor consumes the parsed prefix and the buffer is drained once,
  /// so a long burst never shifts the remaining bytes per command.
  fn pump_stream(&mut self, action_li: &mut Vec<ReplicaAction>) -> Result<bool> {
    let mut progressed = false;
    let mut pos = 0_usize;
    while pos < self.input.len() {
      cpu::checkpoint()?;
      // A primary keeps the link warm with bare newline heartbeats. They are
      // out-of-band bytes and never advance the replication offset; an in-line
      // RESP `PING` below does, because it is a real command frame.
      if self.input[pos] == b'\n' {
        pos += 1;
        progressed = true;
        continue;
      }
      let (arg_li, used) = {
        let mut decoder = RespDecoder::new(&self.input[pos..]);
        let frame = match decoder.next_frame() {
          Ok(Some(frame)) => frame,
          Ok(None) | Err(ProtoError::Incomplete) => break,
          Err(_) => return Err(Error::Corrupt),
        };
        let used = decoder.position();
        (command_arg_li(&frame)?, used)
      };
      if used == 0 || used > MAX_REPLICA_FRAME_BYTES {
        return Err(Error::Corrupt);
      }
      pos = pos.checked_add(used).ok_or(Error::Corrupt)?;
      self.offset = self
        .offset
        .checked_add(used as u64)
        .ok_or(Error::OffsetOverflow)?;
      progressed = true;
      if is_getack(&arg_li) {
        action_li.push(ReplicaAction::Send(ack_command(self.offset)?));
        self.last_ack_offset = self.offset;
        continue;
      }
      if is_control_command(&arg_li) {
        continue;
      }
      action_li.push(ReplicaAction::Write(ReplicaWrite {
        arg_li,
        origin: self.origin(),
      }));
    }
    self.input.drain(..pos);
    if self.offset.saturating_sub(self.last_ack_offset) >= self.cfg.ack_interval_bytes {
      action_li.push(ReplicaAction::Send(ack_command(self.offset)?));
      self.last_ack_offset = self.offset;
    }
    Ok(progressed)
  }

  /// Builds the `AUTH` command of this link.
  fn auth_command(&self) -> Result<Vec<u8>> {
    let Some(auth) = &self.cfg.auth else {
      return Err(Error::Link("AUTH requested without a credential"));
    };
    match &auth.user {
      Some(user) => command(&[CMD_AUTH, user.as_bytes(), auth.password.as_bytes()]),
      None => command(&[CMD_AUTH, auth.password.as_bytes()]),
    }
  }

  /// Builds one `REPLCONF <option> <value>` command.
  fn replconf_command(&self, option: &[u8], value: &[u8]) -> Result<Vec<u8>> {
    command(&[CMD_REPLCONF, option, value])
  }

  /// Builds the `REPLCONF listening-port <port>` command.
  fn listening_port_command(&self) -> Result<Vec<u8>> {
    let mut text = Buffer::new();
    self.replconf_command(
      TOKEN_LISTENING_PORT,
      text.format(self.cfg.listening_port).as_bytes(),
    )
  }

  /// Builds `PSYNC <replid|?> <offset|-1>`.
  ///
  /// A replica announces the one-based position of the next byte it expects,
  /// so the durable last-applied offset is incremented before it is sent.
  fn psync_command(&self) -> Result<Vec<u8>> {
    match self.cfg.checkpoint {
      Some(pos) => {
        let next = pos.offset.checked_add(1).ok_or(Error::OffsetOverflow)?;
        let mut offset_text = Buffer::new();
        command(&[CMD_PSYNC, &pos.repl_id, offset_text.format(next).as_bytes()])
      }
      None => command(&[CMD_PSYNC, b"?", b"-1"]),
    }
  }
}

/// Validates one replica configuration.
fn validate_cfg(cfg: &ReplicaCfg) -> Result<()> {
  if cfg.host.is_empty() || cfg.host.bytes().any(|byte| byte.is_ascii_control()) {
    return Err(Error::Link(
      "replica host is empty or carries a control byte",
    ));
  }
  if cfg.port == 0 || cfg.listening_port == 0 {
    return Err(Error::Link("replica port is out of range"));
  }
  if let Some(pos) = cfg.checkpoint
    && !is_repl_id(&pos.repl_id)
  {
    return Err(Error::ReplId);
  }
  if cfg.ack_interval_bytes == 0 {
    return Err(Error::Link("replica acknowledgement interval is zero"));
  }
  Ok(())
}

/// Encodes one command as a RESP2 bulk array.
fn command(arg_li: &[&[u8]]) -> Result<Vec<u8>> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  Ok(encode_vec(
    &RespFrame::Array(Some(element_li)),
    RespVersion::Resp2,
  )?)
}

/// Encodes `REPLCONF ACK <offset>`.
fn ack_command(offset: u64) -> Result<Vec<u8>> {
  let mut text = Buffer::new();
  command(&[CMD_REPLCONF, TOKEN_ACK, text.format(offset).as_bytes()])
}

/// Whether one propagated command asks the replica to acknowledge its offset.
fn is_getack(arg_li: &[Vec<u8>]) -> bool {
  arg_li
    .first()
    .is_some_and(|name| name.eq_ignore_ascii_case(CMD_REPLCONF))
    && arg_li
      .get(1)
      .is_some_and(|option| option.eq_ignore_ascii_case(TOKEN_GETACK))
}

/// Whether one propagated command is a link control that is never applied.
fn is_control_command(arg_li: &[Vec<u8>]) -> bool {
  arg_li.first().is_some_and(|name| {
    name.eq_ignore_ascii_case(CMD_PING) || name.eq_ignore_ascii_case(CMD_REPLCONF)
  })
}

/// Splits one propagated command frame into owned arguments.
fn command_arg_li(frame: &RespFrame<'_>) -> Result<Vec<Vec<u8>>> {
  let RespFrame::Array(Some(item_li)) = frame else {
    return Err(Error::Corrupt);
  };
  if item_li.is_empty() {
    return Err(Error::Corrupt);
  }
  let mut arg_li = Vec::with_capacity(item_li.len());
  for item in item_li {
    match item {
      RespFrame::Bulk(Some(raw)) | RespFrame::Simple(raw) => arg_li.push(raw.to_vec()),
      _ => return Err(Error::Corrupt),
    }
  }
  Ok(arg_li)
}

/// Drops the bare newline keepalives at the front of the buffer.
fn skip_heartbeat(input: &mut Vec<u8>) {
  let cnt = input.iter().take_while(|byte| **byte == b'\n').count();
  if cnt > 0 {
    input.drain(..cnt);
  }
}

/// Removes and returns one CRLF-terminated line.
fn take_line(input: &mut Vec<u8>) -> Result<Option<Vec<u8>>> {
  let Some(pos) = input.windows(2).position(|pair| pair == b"\r\n") else {
    if input.len() > MAX_REPLICA_LINE_BYTES {
      return Err(Error::Corrupt);
    }
    return Ok(None);
  };
  if pos > MAX_REPLICA_LINE_BYTES {
    return Err(Error::Corrupt);
  }
  let line = input[..pos].to_vec();
  input.drain(..pos + 2);
  Ok(Some(line))
}

/// Parses `+FULLRESYNC <id> <offset>`.
fn parse_full_resync(rest: &[u8]) -> Result<([u8; REPL_ID_LEN], u64)> {
  let mut part_li = rest.split(|byte| *byte == b' ');
  let repl_id = part_li.next().ok_or(Error::Corrupt)?;
  let offset = part_li.next().ok_or(Error::Corrupt)?;
  if part_li.next().is_some() {
    return Err(Error::Corrupt);
  }
  let repl_id: [u8; REPL_ID_LEN] = repl_id.try_into().map_err(|_| Error::Corrupt)?;
  if !is_repl_id(&repl_id) {
    return Err(Error::Corrupt);
  }
  Ok((repl_id, parse_decimal(offset)?))
}

/// Parses one strict decimal `u64`.
fn parse_decimal(raw: &[u8]) -> Result<u64> {
  if raw.is_empty() || !raw.iter().all(u8::is_ascii_digit) {
    return Err(Error::Corrupt);
  }
  from_utf8(raw)
    .map_err(|_| Error::Corrupt)?
    .parse::<u64>()
    .map_err(|_| Error::Corrupt)
}

/// Finds the first occurrence of `marker`.
fn find_marker(raw: &[u8], marker: &[u8]) -> Option<usize> {
  if raw.len() < marker.len() {
    return None;
  }
  raw
    .windows(marker.len())
    .position(|window| window == marker)
}
