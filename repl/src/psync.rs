//! Outbound `PSYNC2` coordinator for Valkey 9 replicas.

use core::str;

use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use itoa::Buffer;

use crate::{
  backlog::ReplBacklog,
  error::{Error, Result},
  projection::{DECIMAL_TEXT_MAX, decimal},
  replid::{ReplIdentity, is_repl_id},
};

/// Largest replication argument accepted before any allocation.
pub const MAX_REPL_ARG_BYTES: usize = 1024;
/// Largest replica address accepted by `REPLCONF ip-address`.
pub const MAX_REPLICA_ADDRESS_BYTES: usize = 255;

/// Org and database served by one outbound replication stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplScope {
  /// Org owning the stream.
  pub org_id: OrgId,
  /// Database exported by the stream.
  pub db_id: DatabaseId,
}

impl ReplScope {
  /// Builds one scope.
  #[inline]
  #[must_use]
  pub const fn new(org_id: OrgId, db_id: DatabaseId) -> Self {
    Self { org_id, db_id }
  }
}

/// Static configuration of one outbound stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplCfg {
  /// Org and database exported by the primary.
  pub scope: ReplScope,
  /// Hard byte bound of the replication backlog.
  pub max_backlog_bytes: usize,
  /// RESP dialect used for replies.
  pub version: RespVersion,
}

impl ReplCfg {
  /// Builds the default RESP2 configuration of one scope.
  #[inline]
  #[must_use]
  pub const fn new(scope: ReplScope, max_backlog_bytes: usize) -> Self {
    Self {
      scope,
      max_backlog_bytes,
      version: RespVersion::Resp2,
    }
  }
}

/// Per-connection replication state negotiated by `REPLCONF`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReplSession {
  /// Scope this transport authenticated for.
  pub scope: ReplScope,
  /// Port announced by the replica, when any.
  pub listening_port: Option<u16>,
  /// Whether the replica negotiated the EOF-streamed RDB capability.
  pub eof_cap: bool,
  /// Whether the replica negotiated `PSYNC2`.
  pub psync2_cap: bool,
  /// Last offset acknowledged by the replica.
  pub ack_offset: u64,
  /// Replica version encoded as `major << 16 | minor << 8 | patch`.
  ///
  /// Zero means the replica never announced `REPLCONF version`.
  pub replica_version: u32,
  /// Whether the replica asked for the snapshot without the command stream.
  pub rdb_only: bool,
  /// Whether this transport is the RDB channel of a dual-channel resync.
  pub rdb_channel: bool,
}

impl ReplSession {
  /// Builds a session bound to one scope.
  #[inline]
  #[must_use]
  pub const fn new(scope: ReplScope) -> Self {
    Self {
      scope,
      listening_port: None,
      eof_cap: false,
      psync2_cap: false,
      ack_offset: 0,
      replica_version: 0,
      rdb_only: false,
      rdb_channel: false,
    }
  }
}

/// One attached replica as reported by `ROLE`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Replica {
  /// Monotonic attachment identifier.
  pub id: u64,
  /// Advertised address.
  pub ip: String,
  /// Advertised listening port.
  pub port: u16,
  /// Last acknowledged byte offset.
  pub ack_offset: u64,
}

/// Result of one `PSYNC` or `SYNC` negotiation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResyncPlan {
  /// `+FULLRESYNC` or `+CONTINUE` reply bytes.
  pub reply: Vec<u8>,
  /// Whether the backlog tail resumes the replica.
  pub partial: bool,
  /// Backlog bytes following the reply; empty for a full resync.
  pub stream: Vec<u8>,
  /// Primary offset at negotiation time.
  pub offset: u64,
}

/// Reply produced by [`OutboundRepl::handle`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReplReply {
  /// No reply is sent, as with `REPLCONF ACK`.
  None,
  /// Complete reply bytes.
  Bytes(Vec<u8>),
  /// `WAIT` must park until `want` replicas acknowledge `offset`.
  Wait(WaitPlan),
  /// `WAITAOF` must park until the local AOF and replicas reach `offset`.
  WaitAof(WaitAofPlan),
  /// Resync negotiation followed by an RDB snapshot or a backlog tail.
  Resync(ResyncPlan),
}

/// Parameters of one `WAIT <numreplicas> <timeout>` invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitPlan {
  /// Replicas that must acknowledge the current offset.
  pub want: usize,
  /// Caller timeout in milliseconds; zero blocks until an abort.
  pub timeout_ms: u64,
  /// Offset the current command stream reached.
  pub offset: u64,
}

/// Parameters of one `WAITAOF <numlocal> <numreplicas> <timeout>` invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WaitAofPlan {
  /// Local AOF copies that must be fsynced, zero or one.
  pub local: u64,
  /// Replicas that must acknowledge the current offset.
  pub want: usize,
  /// Caller timeout in milliseconds; zero blocks until an abort.
  pub timeout_ms: u64,
  /// Offset the current command stream reached.
  pub offset: u64,
}

/// Outbound replication state of one Valkey primary.
#[derive(Debug)]
pub struct OutboundRepl {
  cfg: ReplCfg,
  identity: ReplIdentity,
  backlog: ReplBacklog,
  replica_li: Vec<Replica>,
  next_replica_id: u64,
  aof_fsync: bool,
}

impl OutboundRepl {
  /// Starts a primary with a fresh random identity.
  ///
  /// # Errors
  ///
  /// Rejects an invalid backlog bound or an entropy-source failure.
  pub fn new(cfg: ReplCfg) -> Result<Self> {
    Self::with_identity(cfg, ReplIdentity::generate()?)
  }

  /// Starts a primary from a restored identity.
  ///
  /// # Errors
  ///
  /// Rejects an invalid backlog bound.
  pub fn with_identity(cfg: ReplCfg, identity: ReplIdentity) -> Result<Self> {
    let mut backlog = ReplBacklog::new(cfg.max_backlog_bytes)?;
    backlog.seek(identity.offset());
    Ok(Self {
      cfg,
      identity,
      backlog,
      replica_li: Vec::new(),
      next_replica_id: 0,
      aof_fsync: false,
    })
  }

  /// Current replication identity.
  #[inline]
  #[must_use]
  pub const fn identity(&self) -> &ReplIdentity {
    &self.identity
  }

  /// Retained backlog.
  #[inline]
  #[must_use]
  pub const fn backlog(&self) -> &ReplBacklog {
    &self.backlog
  }

  /// Attached replica list.
  #[inline]
  #[must_use]
  pub fn replica_li(&self) -> &[Replica] {
    &self.replica_li
  }

  /// Records that the local AOF is fsynced, which `WAITAOF` reports.
  #[inline]
  pub const fn set_aof_fsync(&mut self, enabled: bool) {
    self.aof_fsync = enabled;
  }

  /// Appends emitted write-frame bytes to the stream.
  ///
  /// # Errors
  ///
  /// Rejects an offset overflow.
  pub fn append(&mut self, bytes: &[u8]) -> Result<()> {
    self.identity.advance(bytes.len())?;
    self.backlog.push(bytes)
  }

  /// Rotates the identity after a restart and keeps the previous history slot.
  ///
  /// # Errors
  ///
  /// Forwards an entropy-source failure.
  pub fn rotate(&mut self) -> Result<()> {
    self.identity.rotate()
  }

  /// Registers one replica and returns its attachment identifier.
  pub fn attach_replica(&mut self, ip: &str, port: u16) -> u64 {
    self.next_replica_id = self.next_replica_id.saturating_add(1);
    let id = self.next_replica_id;
    self.replica_li.push(Replica {
      id,
      ip: ip.to_owned(),
      port,
      ack_offset: 0,
    });
    id
  }

  /// Removes one replica after its transport closes.
  pub fn detach_replica(&mut self, id: u64) -> bool {
    let Some(index) = self.replica_li.iter().position(|replica| replica.id == id) else {
      return false;
    };
    self.replica_li.remove(index);
    true
  }

  /// Advances the acknowledgement offset of one attached replica.
  pub fn ack_replica(&mut self, id: u64, offset: u64) -> bool {
    let Some(replica) = self.replica_li.iter_mut().find(|replica| replica.id == id) else {
      return false;
    };
    replica.ack_offset = replica.ack_offset.max(offset);
    true
  }

  /// Dispatches one replication command.
  ///
  /// # Errors
  ///
  /// Rejects a malformed command, an oversized or control-bearing argument,
  /// and a request from another org or database.
  pub fn handle(&mut self, session: &mut ReplSession, arg_li: &[&[u8]]) -> Result<ReplReply> {
    let Some((command, rest)) = arg_li.split_first() else {
      return Err(Error::Protocol("empty replication command"));
    };
    for arg in arg_li {
      validate_arg(arg)?;
    }
    if command.eq_ignore_ascii_case(b"REPLCONF") {
      self.replconf(session, rest)
    } else if command.eq_ignore_ascii_case(b"PSYNC") {
      self.psync(session, rest)
    } else if command.eq_ignore_ascii_case(b"SYNC") {
      self.sync(session, rest)
    } else if command.eq_ignore_ascii_case(b"WAIT") {
      self.wait(session, rest)
    } else if command.eq_ignore_ascii_case(b"WAITAOF") {
      self.wait_aof(session, rest)
    } else if command.eq_ignore_ascii_case(b"ROLE") {
      self.role(session, rest)
    } else {
      Err(Error::Protocol("unsupported replication command"))
    }
  }

  /// Handles `REPLCONF` option pairs.
  ///
  /// The option set mirrors the upstream primary: every option a stock Valkey
  /// 9 replica sends during its handshake is accepted, an unknown capability is
  /// ignored exactly like upstream, and `ACK`/`GETACK` never produce a reply.
  /// Options that would require a feature this primary does not implement (an
  /// RDB filter, cluster node identity or dual-channel association) fail
  /// explicitly instead of pretending to honour them.
  fn replconf(&mut self, session: &mut ReplSession, rest: &[&[u8]]) -> Result<ReplReply> {
    self.check_scope(session)?;
    if rest.is_empty() || !rest.len().is_multiple_of(2) {
      return Err(Error::Protocol("REPLCONF expects option/value pairs"));
    }
    for pair in rest.as_chunks::<2>().0 {
      let (name, value) = (pair[0], pair[1]);
      if name.eq_ignore_ascii_case(b"listening-port") {
        session.listening_port = Some(parse_port(value)?);
      } else if name.eq_ignore_ascii_case(b"ip-address") {
        validate_ip(value)?;
      } else if name.eq_ignore_ascii_case(b"capa") {
        if value.eq_ignore_ascii_case(b"eof") {
          session.eof_cap = true;
        } else if value.eq_ignore_ascii_case(b"psync2") {
          session.psync2_cap = true;
        } else {
          // Upstream ignores a capability it does not understand, so a replica
          // that advertises compression, in-band replication or dual-channel
          // still negotiates a plain snapshot and stream with this primary.
          validate_known_capa(value)?;
        }
      } else if name.eq_ignore_ascii_case(b"ack") {
        session.ack_offset = parse_u64(value)?;
        // An optional `FACK <offset>` pair follows the acknowledgement in the
        // same command. This primary keeps no local AOF, so the fsynced offset
        // is validated and dropped; the command never produces a reply.
        return Ok(ReplReply::None);
      } else if name.eq_ignore_ascii_case(b"fack") {
        parse_i64(value)?;
      } else if name.eq_ignore_ascii_case(b"getack") {
        // `GETACK` asks a replica to acknowledge; a primary has no upstream.
        return Ok(ReplReply::None);
      } else if name.eq_ignore_ascii_case(b"version") {
        session.replica_version = parse_version(value)?;
      } else if name.eq_ignore_ascii_case(b"rdb-only") {
        session.rdb_only = parse_flag(value)?;
      } else if name.eq_ignore_ascii_case(b"rdb-channel") {
        session.rdb_channel = parse_flag(value)?;
      } else if name.eq_ignore_ascii_case(b"rdb-filter-only") {
        return Err(Error::Protocol("rdb-filter-only is not supported"));
      } else if name.eq_ignore_ascii_case(b"set-rdb-client-id") {
        return Err(Error::Protocol("dual-channel replication is not supported"));
      } else if name.eq_ignore_ascii_case(b"set-cluster-node-id") {
        return Err(Error::Protocol("cluster replication is not supported"));
      } else {
        return Err(Error::Protocol("unsupported REPLCONF option"));
      }
    }
    let reply = encode_vec(&RespFrame::Simple(b"OK"), self.cfg.version)?;
    Ok(ReplReply::Bytes(reply))
  }

  /// Handles `PSYNC <replid> <offset>`.
  ///
  /// A replica announces the one-based position of the next byte it expects,
  /// so `-1` and the `?` identifier force a full resync.
  fn psync(&self, session: &ReplSession, rest: &[&[u8]]) -> Result<ReplReply> {
    self.check_scope(session)?;
    if rest.len() != 2 {
      return Err(Error::Protocol("PSYNC expects a replication id and offset"));
    }
    let repl_id = rest[0];
    let offset = parse_psync_offset(rest[1])?;
    if repl_id != b"?" && !is_repl_id(repl_id) {
      return Err(Error::Protocol(
        "replication id is not 40 hexadecimal bytes",
      ));
    }
    let plan = match offset {
      Some(offset) if repl_id != b"?" => match self.partial_stream(repl_id, offset) {
        Some(stream) => self.partial_plan(stream)?,
        None => self.full_plan()?,
      },
      _ => self.full_plan()?,
    };
    Ok(ReplReply::Resync(plan))
  }

  /// Handles legacy `SYNC`.
  fn sync(&self, session: &ReplSession, rest: &[&[u8]]) -> Result<ReplReply> {
    self.check_scope(session)?;
    if !rest.is_empty() {
      return Err(Error::Protocol("SYNC takes no argument"));
    }
    // Legacy SYNC has no status line: the RDB payload follows immediately.
    Ok(ReplReply::Resync(ResyncPlan {
      reply: Vec::new(),
      partial: false,
      stream: Vec::new(),
      offset: self.identity.offset(),
    }))
  }

  /// Handles `WAIT <numreplicas> <timeout>`.
  fn wait(&self, session: &ReplSession, rest: &[&[u8]]) -> Result<ReplReply> {
    self.check_scope(session)?;
    if rest.len() != 2 {
      return Err(Error::Protocol("WAIT expects a replica count and timeout"));
    }
    let want = usize::try_from(parse_u64(rest[0])?)
      .map_err(|_| Error::Protocol("WAIT replica count is out of range"))?;
    let timeout_ms = parse_u64(rest[1])?;
    Ok(ReplReply::Wait(WaitPlan {
      want,
      timeout_ms,
      offset: self.identity.offset(),
    }))
  }

  /// Handles `WAITAOF <numlocal> <numreplicas> <timeout>`.
  fn wait_aof(&self, session: &ReplSession, rest: &[&[u8]]) -> Result<ReplReply> {
    self.check_scope(session)?;
    if rest.len() != 3 {
      return Err(Error::Protocol(
        "WAITAOF expects local, replica and timeout counts",
      ));
    }
    let local = parse_u64(rest[0])?;
    let want = usize::try_from(parse_u64(rest[1])?)
      .map_err(|_| Error::Protocol("WAITAOF replica count is out of range"))?;
    let timeout_ms = parse_u64(rest[2])?;
    Ok(ReplReply::WaitAof(WaitAofPlan {
      local,
      want,
      timeout_ms,
      offset: self.identity.offset(),
    }))
  }

  /// Replicas that acknowledged at least `offset`.
  #[must_use]
  pub fn count_acked_at(&self, offset: u64) -> usize {
    self.count_acked(offset)
  }

  /// Whether the local AOF is configured as fsynced for `WAITAOF`.
  #[must_use]
  pub const fn aof_fsync_enabled(&self) -> bool {
    self.aof_fsync
  }

  /// Handles `ROLE`.
  fn role(&self, session: &ReplSession, rest: &[&[u8]]) -> Result<ReplReply> {
    self.check_scope(session)?;
    if !rest.is_empty() {
      return Err(Error::Protocol("ROLE takes no argument"));
    }
    // Every numeric field is formatted into one stack buffer and appended to a
    // single text arena, so a ROLE reply never allocates one `Vec` per replica
    // number. The spans index the stable arena while the frames borrow it.
    let mut text_arena = Vec::with_capacity(self.replica_li.len() * 2 * DECIMAL_TEXT_MAX);
    let mut span_li = Vec::with_capacity(self.replica_li.len() * 2);
    let mut decimal_buf = [0_u8; DECIMAL_TEXT_MAX];
    for replica in &self.replica_li {
      for value in [u64::from(replica.port), replica.ack_offset] {
        let start = text_arena.len();
        let text = decimal(value, &mut decimal_buf);
        text_arena.extend_from_slice(text);
        span_li.push((start, text_arena.len()));
      }
    }
    let mut replica_frame_li = Vec::with_capacity(self.replica_li.len());
    for (index, replica) in self.replica_li.iter().enumerate() {
      let (port_start, port_end) = span_li[index * 2];
      let (ack_start, ack_end) = span_li[index * 2 + 1];
      replica_frame_li.push(RespFrame::Array(Some(vec![
        RespFrame::Bulk(Some(replica.ip.as_bytes())),
        RespFrame::Bulk(Some(&text_arena[port_start..port_end])),
        RespFrame::Bulk(Some(&text_arena[ack_start..ack_end])),
      ])));
    }
    let offset = i64::try_from(self.identity.offset()).unwrap_or(i64::MAX);
    let frame = RespFrame::Array(Some(vec![
      RespFrame::Bulk(Some(b"master")),
      RespFrame::Integer(offset),
      RespFrame::Array(Some(replica_frame_li)),
    ]));
    Ok(ReplReply::Bytes(encode_vec(&frame, self.cfg.version)?))
  }

  /// Rejects a session authenticated for another org or database.
  fn check_scope(&self, session: &ReplSession) -> Result<()> {
    if session.scope == self.cfg.scope {
      Ok(())
    } else {
      Err(Error::Scope)
    }
  }

  /// Returns the backlog tail for a valid partial resync.
  ///
  /// `request_offset` is the one-based next-byte position sent by the replica;
  /// the backlog itself indexes bytes from zero, so the lookup subtracts one.
  fn partial_stream(&self, repl_id: &[u8], request_offset: u64) -> Option<Vec<u8>> {
    let current = repl_id == self.identity.repl_id();
    let legacy = self.identity.second_repl_offset() != 0
      && repl_id == self.identity.repl_id2()
      && request_offset <= self.identity.second_repl_offset();
    if !current && !legacy {
      return None;
    }
    let offset = request_offset.checked_sub(1)?;
    self.backlog.slice_from(offset)
  }

  /// Builds a `+FULLRESYNC` plan.
  fn full_plan(&self) -> Result<ResyncPlan> {
    let mut line = Vec::with_capacity(64);
    line.extend_from_slice(b"FULLRESYNC ");
    line.extend_from_slice(self.identity.repl_id());
    line.push(b' ');
    let mut offset_text = Buffer::new();
    line.extend_from_slice(offset_text.format(self.identity.offset()).as_bytes());
    let reply = encode_vec(&RespFrame::Simple(&line), self.cfg.version)?;
    Ok(ResyncPlan {
      reply,
      partial: false,
      stream: Vec::new(),
      offset: self.identity.offset(),
    })
  }

  /// Builds a `+CONTINUE` plan carrying the backlog tail.
  fn partial_plan(&self, stream: Vec<u8>) -> Result<ResyncPlan> {
    let mut line = Vec::with_capacity(48);
    line.extend_from_slice(b"CONTINUE ");
    line.extend_from_slice(self.identity.repl_id());
    let reply = encode_vec(&RespFrame::Simple(&line), self.cfg.version)?;
    Ok(ResyncPlan {
      reply,
      partial: true,
      stream,
      offset: self.identity.offset(),
    })
  }

  /// Counts replicas that acknowledged at least `offset`.
  fn count_acked(&self, offset: u64) -> usize {
    self
      .replica_li
      .iter()
      .filter(|replica| replica.ack_offset >= offset)
      .count()
  }
}

/// Rejects an oversized or control-bearing replication argument.
fn validate_arg(arg: &[u8]) -> Result<()> {
  if arg.len() > MAX_REPL_ARG_BYTES {
    return Err(Error::Protocol("replication argument is too large"));
  }
  if arg.iter().any(|byte| *byte < 0x20 || *byte == 0x7F) {
    return Err(Error::Protocol("control byte in replication argument"));
  }
  Ok(())
}

/// Parses one `PSYNC` offset, mapping the `-1` full-resync sentinel to `None`.
fn parse_psync_offset(raw: &[u8]) -> Result<Option<u64>> {
  if raw == b"-1" {
    return Ok(None);
  }
  Ok(Some(parse_u64(raw)?))
}

/// Parses one unsigned decimal argument.
fn parse_u64(raw: &[u8]) -> Result<u64> {
  anydb_base::parse_u64(raw).ok_or(Error::Protocol("argument is not an unsigned decimal"))
}

/// Parses one signed decimal argument, as `REPLCONF FACK` carries.
fn parse_i64(raw: &[u8]) -> Result<i64> {
  let text = str::from_utf8(raw).map_err(|_| Error::Protocol("argument is not ASCII"))?;
  text
    .parse::<i64>()
    .map_err(|_| Error::Protocol("argument is not a signed decimal"))
}

/// Validates one `REPLCONF ip-address` value against the upstream bound.
fn validate_ip(raw: &[u8]) -> Result<()> {
  if raw.len() > MAX_REPLICA_ADDRESS_BYTES {
    return Err(Error::Protocol("replica address is too long"));
  }
  Ok(())
}

/// Accepts a capability this primary knows but does not implement.
///
/// Upstream ignores such a value instead of rejecting the handshake, so the
/// replica still falls back to the plain snapshot and command stream.
fn validate_known_capa(raw: &[u8]) -> Result<()> {
  let ignored_capa_li: [&[u8]; 5] = [
    b"dual-channel".as_slice(),
    b"skip-rdb-checksum".as_slice(),
    b"inband-repl".as_slice(),
    b"lz4".as_slice(),
    b"zstd".as_slice(),
  ];
  if ignored_capa_li
    .iter()
    .any(|capa| raw.eq_ignore_ascii_case(capa))
  {
    Ok(())
  } else {
    Err(Error::Protocol("unsupported replication capability"))
  }
}

/// Parses one `major.minor.patch` replica version into a packed integer.
fn parse_version(raw: &[u8]) -> Result<u32> {
  let mut value = 0_u32;
  let mut part = 0_u32;
  let mut dot_cnt = 0_u32;
  for byte in raw {
    if byte.is_ascii_digit() {
      part = part * 10 + u32::from(byte - b'0');
      if part > 255 {
        return Err(Error::Protocol("replica version component is out of range"));
      }
    } else if *byte == b'.' {
      dot_cnt += 1;
      if dot_cnt > 2 {
        return Err(Error::Protocol("replica version has too many components"));
      }
      value = (value << 8) | part;
      part = 0;
    } else {
      return Err(Error::Protocol("replica version is not numeric"));
    }
  }
  if dot_cnt != 2 {
    return Err(Error::Protocol("replica version needs three components"));
  }
  Ok((value << 8) | part)
}

/// Parses one `0` or `1` flag argument.
fn parse_flag(raw: &[u8]) -> Result<bool> {
  match raw {
    b"0" => Ok(false),
    b"1" => Ok(true),
    _ => Err(Error::Protocol("flag is not 0 or 1")),
  }
}

/// Parses one non-zero TCP port.
fn parse_port(raw: &[u8]) -> Result<u16> {
  let port = parse_u64(raw)?;
  if port == 0 || port > u64::from(u16::MAX) {
    return Err(Error::Protocol("replication port is out of range"));
  }
  Ok(port as u16)
}
