//! `MONITOR` command stream.
//!
//! One worker core keeps the monitoring sessions of its own listeners. Every
//! command that core serves is formatted like the upstream monitor line and
//! appended to the outbox of each monitoring session; the owner connection
//! drains its own outbox, so a monitor never blocks the command that produced
//! the line. The registry is per-core and an entry disappears with its
//! session, so no cross-node state exists.

use core::{cell::RefCell, fmt};
use std::rc::Rc;

use anydb_admin_proto::DB_CREATE;
use anydb_base::OrgId;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{CmdArg, CmdFlags, command_spec, command_spec_sub, put_ok, put_simple};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::Notify;
use itoa::Buffer;

use crate::{
  cmd_table::{RouteFlag, RouteKind, resolve},
  command::SessionControl,
  error::{Error, Result},
  pubsub::{ByteOutbox, DropStat, OutboxStat},
  server::ValkeyServer,
  session::ValkeySession,
};

/// Largest number of lines buffered for one monitoring client.
pub const MONITOR_PENDING_MAX_LINE: usize = 1024;
/// Default encoded-byte budget of one monitoring outbox.
const MONITOR_PENDING_MAX_BYTE: usize = 8 * 1024 * 1024;
/// Fixed RESP simple-string framing around one monitor line: `+`, line, CRLF.
const MONITOR_LINE_FRAME_BYTE: usize = 3;

/// Out-of-band stream state of one monitoring session.
pub(crate) struct MonitorState {
  /// Buffered monitor lines not yet written to the socket.
  outbox: Rc<RefCell<ByteOutbox<Vec<u8>>>>,
  /// Wake signal shared with the parked active loop of this session.
  wake: Rc<Notify>,
  /// Per-core registry owning this subscription.
  hub: Rc<RefCell<MonitorHub>>,
  /// Wire client identifier used as the registry key.
  client_id: u64,
  /// Org of the authenticated identity that owns this subscription.
  org_id: OrgId,
}

impl MonitorState {
  /// Registers one monitoring session with the per-core hub.
  fn register(hub: Rc<RefCell<MonitorHub>>, client_id: u64, org_id: OrgId) -> Self {
    let max_byte = hub.borrow().outbox_max_byte;
    let outbox = Rc::new(RefCell::new(ByteOutbox::new(
      max_byte,
      Some(MONITOR_PENDING_MAX_LINE),
    )));
    let wake = Rc::new(Notify::new());
    hub.borrow_mut().subscribe(MonitorSub {
      client_id,
      org_id,
      outbox: Rc::clone(&outbox),
      wake: Rc::clone(&wake),
    });
    Self {
      outbox,
      wake,
      hub,
      client_id,
      org_id,
    }
  }

  /// Wake signal used by the active loop to flush pending lines.
  #[inline]
  pub(crate) fn wake(&self) -> &Notify {
    &self.wake
  }

  /// Rebinds the subscription to the org of a re-authenticated identity.
  pub(crate) fn set_org(&mut self, org_id: OrgId) {
    if self.org_id == org_id {
      return;
    }
    self.org_id = org_id;
    if let Ok(mut hub) = self.hub.try_borrow_mut() {
      hub.set_org(self.client_id, org_id);
    }
  }

  /// Appends every buffered line to `out` as a simple string reply.
  ///
  /// # Errors
  ///
  /// Returns a reply-encoding failure.
  pub(crate) fn drain(&self, out: &mut LocalBufMut) -> Result<()> {
    self
      .outbox
      .borrow_mut()
      .drain_into(out, |line, out| put_simple(out, line).map_err(Error::from))
  }
}

impl Drop for MonitorState {
  fn drop(&mut self) {
    if let Ok(mut hub) = self.hub.try_borrow_mut() {
      hub.unsubscribe(self.client_id);
    }
  }
}

/// One registered monitoring session of this core.
struct MonitorSub {
  /// Wire client identifier.
  client_id: u64,
  /// Org whose commands this subscription may observe.
  org_id: OrgId,
  /// Buffered lines shared with the session.
  outbox: Rc<RefCell<ByteOutbox<Vec<u8>>>>,
  /// Wake signal shared with the session.
  wake: Rc<Notify>,
}

/// Per-core registry of monitoring sessions.
pub(crate) struct MonitorHub {
  sub_li: Vec<MonitorSub>,
  /// Encoded-byte budget applied to every monitoring outbox of this hub.
  outbox_max_byte: usize,
  /// Lifetime drop counters of every monitoring outbox of this hub.
  drop_stat: DropStat,
}

impl Default for MonitorHub {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl MonitorHub {
  /// Builds an empty registry.
  pub(crate) fn new() -> Self {
    Self {
      sub_li: Vec::new(),
      outbox_max_byte: MONITOR_PENDING_MAX_BYTE,
      drop_stat: DropStat::default(),
    }
  }

  /// Registers one monitoring session.
  fn subscribe(&mut self, sub: MonitorSub) {
    if self
      .sub_li
      .iter()
      .any(|held| held.client_id == sub.client_id)
    {
      return;
    }
    self.sub_li.push(sub);
  }

  /// Removes one monitoring session.
  fn unsubscribe(&mut self, client_id: u64) {
    self.sub_li.retain(|sub| sub.client_id != client_id);
  }

  /// Rebinds one subscription to another org.
  fn set_org(&mut self, client_id: u64, org_id: OrgId) {
    if let Some(sub) = self
      .sub_li
      .iter_mut()
      .find(|sub| sub.client_id == client_id)
    {
      sub.org_id = org_id;
    }
  }

  /// Whether no session is monitoring this core.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.sub_li.is_empty()
  }

  /// Delivers one formatted line to every monitoring session of `org_id`.
  fn broadcast(&mut self, org_id: OrgId, line: &[u8]) {
    let byte = line.len().saturating_add(MONITOR_LINE_FRAME_BYTE);
    let mut drop_stat = DropStat::default();
    for sub in self.sub_li.iter().filter(|sub| sub.org_id == org_id) {
      let admitted = {
        let mut outbox = sub.outbox.borrow_mut();
        if outbox.accepts(byte) {
          let (admitted, drop) = outbox.push(line.to_vec(), byte);
          drop_stat.merge(drop);
          admitted
        } else {
          drop_stat.merge(outbox.reject(byte));
          false
        }
      };
      if admitted {
        sub.wake.notify_one();
      }
    }
    self.drop_stat.merge(drop_stat);
  }

  /// Whether any monitoring session of `org_id` can ever accept `byte`.
  fn any_accepts(&self, org_id: OrgId, byte: usize) -> bool {
    self
      .sub_li
      .iter()
      .filter(|sub| sub.org_id == org_id)
      .any(|sub| sub.outbox.borrow().accepts(byte))
  }

  /// Counts one rejected line for every monitoring session of `org_id`.
  ///
  /// The caller uses this when no session can ever fit the line, so the line
  /// is never formatted and the rejection is still observable.
  fn reject_all(&mut self, org_id: OrgId, byte: usize) {
    let mut drop_stat = DropStat::default();
    for sub in self.sub_li.iter().filter(|sub| sub.org_id == org_id) {
      drop_stat.merge(sub.outbox.borrow().reject(byte));
    }
    self.drop_stat.merge(drop_stat);
  }

  /// Updates the encoded-byte budget of every monitoring outbox of this hub.
  fn set_outbox_max_byte(&mut self, max_byte: usize) {
    self.outbox_max_byte = max_byte;
    let mut drop_stat = DropStat::default();
    for sub in &mut self.sub_li {
      let mut outbox = sub.outbox.borrow_mut();
      if outbox.max_byte() != max_byte {
        drop_stat.merge(outbox.set_limit(max_byte, Some(MONITOR_PENDING_MAX_LINE)));
      }
    }
    self.drop_stat.merge(drop_stat);
  }

  /// Aggregated occupancy of active outboxes plus lifetime drop counters.
  fn outbox_stat(&self) -> OutboxStat {
    let mut stat = OutboxStat::from_drop(self.drop_stat);
    for sub in &self.sub_li {
      let pending = sub.outbox.borrow().stat();
      stat.pending_cnt = stat.pending_cnt.saturating_add(pending.pending_cnt);
      stat.pending_byte = stat.pending_byte.saturating_add(pending.pending_byte);
    }
    stat
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves `MONITOR`.
  pub(crate) fn cmd_monitor(
    &self,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if session.monitor.is_none() {
      session.monitor = Some(MonitorState::register(
        Rc::clone(&self.monitor),
        session.client_id,
        session.data_scope(),
      ));
    }
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Pushes one command of this core to every monitoring session.
  pub(crate) fn monitor_feed(&self, session: &ValkeySession, arg_li: &[CmdArg<'_>]) {
    let mut hub = self.monitor.borrow_mut();
    if hub.is_empty() {
      return;
    }
    let Some(name) = arg_li.first().map(CmdArg::as_bytes) else {
      return;
    };
    if skip_monitor(name, arg_li) {
      return;
    }
    let now_us = anydb_base::now_us().max(0).unsigned_abs();
    let line_len = monitor_line_byte(session, arg_li, now_us);
    let frame_byte = line_len.saturating_add(MONITOR_LINE_FRAME_BYTE);
    let org_id = session.data_scope();
    if !hub.any_accepts(org_id, frame_byte) {
      hub.reject_all(org_id, frame_byte);
      return;
    }
    let mut line = Vec::with_capacity(line_len);
    push_monitor_line(&mut line, session, arg_li, now_us);
    debug_assert_eq!(line.len(), line_len, "monitor line width mismatch");
    hub.broadcast(org_id, &line);
  }

  /// Resolves when the session or its core receives a monitor line.
  pub(crate) async fn await_monitor(&self, session: &ValkeySession) {
    if let Some(monitor) = &session.monitor {
      monitor.wake().notified().await;
    }
  }

  /// Sets the encoded-byte budget of every monitoring outbox of this core.
  pub fn set_monitor_outbox_max_byte(&self, max_byte: usize) {
    self.monitor.borrow_mut().set_outbox_max_byte(max_byte);
  }

  /// Buffered encoded monitor line bytes across active monitoring sessions.
  ///
  /// A monitoring session that disconnected no longer contributes pending
  /// bytes, while its cumulative drop counters remain visible below for the
  /// lifetime of this server core.
  #[must_use]
  pub fn monitor_pending_byte(&self) -> usize {
    self.monitor.borrow().outbox_stat().pending_byte
  }

  /// Buffered monitor line count across monitoring sessions.
  #[must_use]
  pub fn monitor_pending_cnt(&self) -> usize {
    self.monitor.borrow().outbox_stat().pending_cnt
  }

  /// Lifetime total dropped monitor line count across monitoring sessions.
  #[must_use]
  pub fn monitor_dropped_cnt(&self) -> usize {
    self.monitor.borrow().outbox_stat().dropped_cnt
  }

  /// Lifetime total dropped encoded monitor line bytes across sessions.
  #[must_use]
  pub fn monitor_dropped_byte(&self) -> usize {
    self.monitor.borrow().outbox_stat().dropped_byte
  }

  /// Lifetime number of monitor overflow operations across sessions.
  #[must_use]
  pub fn monitor_overflow_cnt(&self) -> usize {
    self.monitor.borrow().outbox_stat().overflow_cnt
  }

  /// Renders one monitor line and reports its encoded width.
  #[cfg(test)]
  #[must_use]
  fn monitor_line_probe(
    &self,
    session: &ValkeySession,
    arg_li: &[CmdArg<'_>],
    now_us: u64,
  ) -> (usize, Vec<u8>) {
    let width = monitor_line_byte(session, arg_li, now_us);
    let mut line = Vec::with_capacity(width);
    push_monitor_line(&mut line, session, arg_li, now_us);
    (width, line)
  }
}

/// Whether one command is hidden from the monitor stream.
fn skip_monitor(name: &[u8], arg_li: &[CmdArg<'_>]) -> bool {
  if name.eq_ignore_ascii_case(DB_CREATE.as_bytes())
    || resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::LOG_IN))
  {
    return true;
  }
  if command_spec(name).is_some_and(|spec| spec.command_flag.contains(CmdFlags::CMD_SKIP_MONITOR)) {
    return true;
  }
  let sub = arg_li.get(1).map(CmdArg::as_bytes);
  if let Some(spec) = sub.and_then(|sub| command_spec_sub(name, sub))
    && spec.command_flag.contains(CmdFlags::CMD_SKIP_MONITOR)
  {
    return true;
  }
  // Credential-bearing rewrites would expose a plaintext password or a new
  // verifier to every monitor of the org, so the whole line is suppressed.
  let sub_is = |want: &[u8]| sub.is_some_and(|sub| sub.eq_ignore_ascii_case(want));
  match resolve(name).map(|route| route.kind) {
    Some(RouteKind::Core) if name.eq_ignore_ascii_case(b"ACL") => {
      return sub_is(b"SETUSER") || sub_is(b"DELUSER");
    }
    Some(RouteKind::Core) if name.eq_ignore_ascii_case(b"CONFIG") => {
      return sub_is(b"SET")
        && arg_li
          .iter()
          .skip(2)
          .any(|arg| is_credential_key(arg.as_bytes()));
    }
    _ => {}
  }
  false
}

/// Whether one `CONFIG SET` key carries an authentication secret.
fn is_credential_key(raw: &[u8]) -> bool {
  [
    b"requirepass".as_slice(),
    b"masterauth",
    b"aclfile",
    b"tls-key-file-pass",
  ]
  .iter()
  .any(|name| raw.eq_ignore_ascii_case(name))
}

/// Byte sink of the monitor formatter, either retaining or counting output.
trait Sink: fmt::Write {
  /// Appends raw bytes.
  fn put(&mut self, bytes: &[u8]);
}

/// Retaining sink writing into a borrowed line buffer.
struct LineSink<'a>(&'a mut Vec<u8>);

impl fmt::Write for LineSink<'_> {
  fn write_str(&mut self, s: &str) -> fmt::Result {
    self.0.extend_from_slice(s.as_bytes());
    Ok(())
  }
}

impl Sink for LineSink<'_> {
  fn put(&mut self, bytes: &[u8]) {
    self.0.extend_from_slice(bytes);
  }
}

/// Counting sink deriving an encoded width without allocating.
struct CountSink(usize);

impl fmt::Write for CountSink {
  fn write_str(&mut self, s: &str) -> fmt::Result {
    self.0 = self.0.saturating_add(s.len());
    Ok(())
  }
}

impl Sink for CountSink {
  fn put(&mut self, bytes: &[u8]) {
    self.0 = self.0.saturating_add(bytes.len());
  }
}

/// Emits the timestamp, database and peer prefix of one monitor line.
fn push_monitor_prefix(sink: &mut impl Sink, session: &ValkeySession, now_us: u64) {
  let mut sec_buf = Buffer::new();
  sink.put(sec_buf.format(now_us / 1_000_000).as_bytes());
  sink.put(b".");
  let mut usec_buf = Buffer::new();
  let usec = usec_buf.format(now_us % 1_000_000).as_bytes();
  let pad_cnt = 6_usize.saturating_sub(usec.len());
  sink.put(&[b'0'; 6][..pad_cnt]);
  sink.put(usec);
  sink.put(b" [");
  let mut db_buf = Buffer::new();
  sink.put(db_buf.format(session.db_id.get()).as_bytes());
  sink.put(b" ");
  match session.peer {
    Some(peer) => {
      if write!(sink, "{peer}").is_err() {
        sink.put(b"unknown");
      }
    }
    None => sink.put(b"unknown"),
  }
  sink.put(b"]");
}

/// Emits one monitored argument quoted like the upstream formatter.
fn push_quoted_arg(sink: &mut impl Sink, raw: &[u8]) {
  sink.put(b"\"");
  for &byte in raw {
    push_quoted_byte(sink, byte);
  }
  sink.put(b"\"");
}

/// Emits one escaped argument byte from the single quoting rule.
fn push_quoted_byte(sink: &mut impl Sink, byte: u8) {
  match byte {
    b'\\' => sink.put(b"\\\\"),
    b'"' => sink.put(b"\\\""),
    b'\n' => sink.put(b"\\n"),
    b'\r' => sink.put(b"\\r"),
    b'\t' => sink.put(b"\\t"),
    0x07 => sink.put(b"\\a"),
    0x08 => sink.put(b"\\b"),
    0x20..=0x7e => sink.put(&[byte]),
    _ => {
      sink.put(&[b'\\', b'x', hex_digit(byte >> 4), hex_digit(byte & 0x0f)]);
    }
  }
}

/// Emits one monitor line from the executor's cached wall clock.
fn write_monitor_line(
  sink: &mut impl Sink,
  session: &ValkeySession,
  arg_li: &[CmdArg<'_>],
  now_us: u64,
) {
  push_monitor_prefix(sink, session, now_us);
  for arg in arg_li {
    sink.put(b" ");
    push_quoted_arg(sink, arg.as_bytes());
  }
}

/// Exact encoded width of the timestamp, database and peer prefix.
fn monitor_prefix_byte(session: &ValkeySession, now_us: u64) -> usize {
  let mut sink = CountSink(0);
  push_monitor_prefix(&mut sink, session, now_us);
  sink.0
}

/// Exact quoted width of one monitored argument, including its quotes.
fn quoted_arg_byte(raw: &[u8]) -> usize {
  let mut sink = CountSink(0);
  push_quoted_arg(&mut sink, raw);
  sink.0
}

/// Exact encoded width of one monitor line without the RESP frame.
fn monitor_line_byte(session: &ValkeySession, arg_li: &[CmdArg<'_>], now_us: u64) -> usize {
  arg_li
    .iter()
    .fold(monitor_prefix_byte(session, now_us), |acc, arg| {
      acc
        .saturating_add(1)
        .saturating_add(quoted_arg_byte(arg.as_bytes()))
    })
}

/// Writes one monitor line from the executor's cached wall clock.
fn push_monitor_line(
  line: &mut Vec<u8>,
  session: &ValkeySession,
  arg_li: &[CmdArg<'_>],
  now_us: u64,
) {
  let mut sink = LineSink(line);
  write_monitor_line(&mut sink, session, arg_li, now_us);
}

/// Lowercase hexadecimal digit of one nibble.
fn hex_digit(nibble: u8) -> u8 {
  match nibble {
    0..=9 => b'0' + nibble,
    _ => b'a' + (nibble - 10),
  }
}

#[cfg(test)]
mod tests {
  use core::slice;
  use std::{net::SocketAddr, rc::Rc};

  use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId, RoleScope, TimeoutCeiling, Tso};
  use anydb_kv_mock::{MockCluster, MockTiKvClient};
  use anydb_org::{
    EnabledEngineSet, EngineAllocation, OrgMeta, OrgRole, OrgSnapshot, TiKvOrgStore,
  };
  use anydb_valkey_proto::{CmdArg, RespVersion};
  use anydb_valkey_queue::NoopWake;
  use anydb_valkey_store::ValkeyKeyspace;
  use hio::{MockRuntime, sync::AbortSource};
  use hio_buf::LocalBufMut;
  use hipstr::LocalHipStr;

  use crate::{ProductionGcPd, ValkeyAuth, ValkeyServer, ValkeySession};

  fn test_server() -> ValkeyServer<MockTiKvClient, NoopWake, ProductionGcPd> {
    let cluster = MockCluster::new();
    cluster.add_keyspace("valkey");
    let codec = cluster.codec("valkey").expect("valkey codec");
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let org_store = TiKvOrgStore::new(MockTiKvClient::new(cluster, codec));
    let auth = ValkeyAuth::with_tikv_node(128, org_store, 1, 0)
      .expect("auth")
      .with_default_org("default".to_owned());
    let org_id = OrgId::new(1);
    let mut enabled = EnabledEngineSet::NONE;
    enabled.insert(EngineKind::Valkey);
    auth
      .install_snapshot(OrgSnapshot {
        meta: OrgMeta {
          org_id,
          name: LocalHipStr::from("default".to_owned()),
          timeout_ceiling: TimeoutCeiling::default(),
          max_conn: 0,
          require_tls: false,
          suspended: false,
          enabled_engine_set: enabled,
        },
        commit_ts: Tso::ZERO,
        allocation_li: vec![EngineAllocation::new(org_id, EngineKind::Valkey, 1, 0)],
        role_li: vec![OrgRole {
          user_id: None,
          org_id,
          engine: EngineKind::Valkey,
          role_id: RoleId::new(1),
          pg_oid: 10,
          name: LocalHipStr::from("default".to_owned()),
          scope: RoleScope::OrgAdmin,
          allowed_db_id: None,
          can_create_db: false,
          can_create_role: false,
          can_replicate: false,
          credential: AuthCredential::None,
          bypass_rls: false,
          can_login: true,
          timeout_ceiling: TimeoutCeiling::default(),
          conn_limit: -1,
          valid_until_us: None,
        }],
        acl_li: Vec::new(),
        binding_li: Vec::new(),
        user_li: Vec::new(),
        grant_li: Vec::new(),
      })
      .expect("snapshot");
    ValkeyServer::new(Rc::new(auth), client, keyspace)
  }

  fn session(id: u64) -> ValkeySession {
    ValkeySession::new(RespVersion::Resp2, id, [1; 16], 0)
  }

  fn run_owned(
    server: &ValkeyServer<MockTiKvClient, NoopWake, ProductionGcPd>,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
  ) -> Vec<u8> {
    let source = AbortSource::new();
    let mut out = LocalBufMut::new();
    MockRuntime::new()
      .expect("runtime")
      .block_on(server.execute(session, arg_li, &mut out, &source.token()))
      .expect("execute");
    out.as_slice().to_vec()
  }

  fn run(
    server: &ValkeyServer<MockTiKvClient, NoopWake, ProductionGcPd>,
    session: &mut ValkeySession,
    arg_li: &[&str],
  ) -> Vec<u8> {
    let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
    run_owned(server, session, &owned)
  }

  #[test]
  fn quoted_width_matches_rendered_line_for_every_byte() {
    let server = test_server();
    let session = session(9);
    let now_us = 1_700_000_000_123_456;
    let (prefix_width, prefix) = server.monitor_line_probe(&session, &[], now_us);
    assert_eq!(prefix_width, prefix.len());
    for byte in 0..=u8::MAX {
      let arg_li = [CmdArg::Borrowed(slice::from_ref(&byte))];
      let (width, line) = server.monitor_line_probe(&session, &arg_li, now_us);
      assert_eq!(
        width,
        line.len(),
        "line width mismatch for byte {byte:#04x}"
      );
      assert!(line.starts_with(&prefix));
      assert_eq!(line.get(prefix.len()), Some(&b' '));
      assert_eq!(line.get(prefix.len() + 1), Some(&b'"'));
      assert_eq!(line.last(), Some(&b'"'));
      let escaped = match byte {
        b'\\' | b'"' | b'\n' | b'\r' | b'\t' | 0x07 | 0x08 => 2,
        0x20..=0x7e => 1,
        _ => 4,
      };
      assert_eq!(
        width.saturating_sub(prefix_width).saturating_sub(1),
        2 + escaped,
        "quoted width mismatch for byte {byte:#04x}"
      );
    }
    for (raw, want) in [
      (b"plain".as_slice(), 7_usize),
      (b"\"", 4_usize),
      (b"\n".as_slice(), 4_usize),
      (b"\x01".as_slice(), 6_usize),
    ] {
      let arg_li = [CmdArg::Borrowed(raw)];
      let (width, line) = server.monitor_line_probe(&session, &arg_li, now_us);
      assert_eq!(width, line.len());
      assert_eq!(width.saturating_sub(prefix_width).saturating_sub(1), want);
    }
  }

  #[test]
  fn monitor_width_matches_rendered_line_with_peer_and_control_byte() {
    let server = test_server();
    let mut session = ValkeySession::new(RespVersion::Resp2, 9, [3; 16], 0);
    let case_li = [
      None,
      Some(SocketAddr::from(([127, 0, 0, 1], 6379))),
      Some(SocketAddr::from(([0; 16], 65535))),
    ];
    let raw = vec![0x01, b'\n', b'"', b'\\', 0xff];
    let arg_li = [
      CmdArg::Borrowed(b"SET"),
      CmdArg::Borrowed(b"key"),
      CmdArg::Borrowed(&raw),
    ];
    for peer in case_li {
      session.peer = peer;
      for now_us in [0_u64, 1, 42, 999_999, 1_700_000_000_123_456] {
        let (line_width, line) = server.monitor_line_probe(&session, &arg_li, now_us);
        assert_eq!(
          line_width,
          line.len(),
          "line width mismatch for peer {peer:?} at {now_us}"
        );
        let (prefix_width, prefix) = server.monitor_line_probe(&session, &[], now_us);
        assert_eq!(
          prefix_width,
          prefix.len(),
          "prefix width mismatch for peer {peer:?} at {now_us}"
        );
        assert!(line.starts_with(&prefix));
        assert_eq!(line.get(prefix.len()), Some(&b' '));
      }
    }
  }

  #[test]
  fn control_byte_width_is_four() {
    let server = test_server();
    let session = session(9);
    let now_us = 1_700_000_000_123_456;
    let (prefix_width, _) = server.monitor_line_probe(&session, &[], now_us);
    let raw = vec![0x01_u8; 64];
    let arg_li = [CmdArg::Borrowed(&raw)];
    let (width, line) = server.monitor_line_probe(&session, &arg_li, now_us);
    assert_eq!(width, line.len());
    assert_eq!(
      width.saturating_sub(prefix_width).saturating_sub(1),
      2 + 64 * 4
    );
  }

  #[test]
  fn monitor_preflight_rejects_exact_escaped_frame_width() {
    let server = test_server();
    let mut watcher = session(71);
    let mut writer = session(72);
    assert_eq!(run(&server, &mut watcher, &["MONITOR"]), b"+OK\r\n");
    let payload = vec![0x01_u8; 300];
    let owned = vec![b"ECHO".to_vec(), payload.clone()];
    let arg_li = [CmdArg::Borrowed(b"ECHO"), CmdArg::Borrowed(&payload)];
    let now_us = anydb_base::now_us().max(0).unsigned_abs();
    let (line_width, rendered) = server.monitor_line_probe(&writer, &arg_li, now_us);
    assert_eq!(rendered.len(), line_width);
    let frame = line_width.saturating_add(3);
    server.set_monitor_outbox_max_byte(frame.saturating_sub(1));
    let out = run_owned(&server, &mut writer, &owned);
    assert_eq!(out.len(), payload.len() + b"$300\r\n\r\n".len());
    assert_eq!(server.monitor_pending_cnt(), 0);
    assert_eq!(server.monitor_pending_byte(), 0);
    assert_eq!(server.monitor_dropped_cnt(), 1);
    assert_eq!(server.monitor_dropped_byte(), frame);
    assert_eq!(server.monitor_overflow_cnt(), 1);
    server.set_monitor_outbox_max_byte(frame);
    let echo_out = run_owned(&server, &mut writer, &owned);
    assert_eq!(echo_out.len(), payload.len() + b"$300\r\n\r\n".len());
    assert_eq!(server.monitor_pending_cnt(), 1);
    assert_eq!(server.monitor_pending_byte(), frame);
    assert_eq!(server.monitor_dropped_cnt(), 1);
    server.set_monitor_outbox_max_byte(frame.saturating_add(1024));
    let out = run(&server, &mut watcher, &["PING"]);
    let body = String::from_utf8_lossy(&out);
    assert!(
      body.contains("\\x01"),
      "monitor output missing escaped payload: {body:?}"
    );
  }
}
