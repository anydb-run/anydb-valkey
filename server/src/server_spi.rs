//! Driver hook, protocol state machine, idle inline fast path, and cancel wiring.

use core::{
  cell::RefCell, mem::take, num::NonZeroU32, result::Result as CoreResult, time::Duration,
};
use std::{collections::VecDeque, rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, OrgId, Tso, cpu::CpuMeter, now_ms};
use anydb_engine_spi::{
  ConnLease, EngineAuthSpi, HandshakeOutcome, InlineOutcome, ProtocolServerSpi, RawConn,
  ResumedConn, RunOutcome, SessionIdentity,
};
use anydb_kv::{GcPd, KvClient, TiKvClient};
use anydb_net::{CoreCfg, CoreHook};
use anydb_usage::UsageSender;
use anydb_valkey_proto::{CmdArgLi, Request, RequestDecoder, put_err_msg, put_pong};
use hio::{
  Either, select,
  sync::{AbortSource, AbortToken},
  time::timeout,
  r#trait::RemoteWake,
};
use hio_buf::LocalBufMut;
use ihash::HashMap;

use crate::{
  auth::{AdminPlane, ValkeyAuthPlane},
  command::{CommandIo, SessionControl},
  error::Error,
  idle::{ValkeyConn, ValkeyIdle},
  server::{CANCEL_SECRET_BYTE, CancelMap, ValkeyServer},
  session::ValkeySession,
  session_registry::await_either_abort,
  squash::{
    BatchExecReq, BatchOutcome, CoreReadBatcher, CoreWriteBatcher, MultiCommandSquasher,
    PipelineBatchExecutor, PipelineWriteExecutor, WriteBatchExecReq,
  },
  wire::{MAX_INLINE_LINE, ValkeyWire, stream_from_idle},
};

/// Identity, logical database and clock window a command started under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct UsageScope {
  /// Owning org, zero before login.
  pub(crate) org_id: u64,
  /// Logical database.
  pub(crate) db_id: u64,
  /// Authenticated role.
  pub(crate) role_id: u64,
  pub(crate) user_id: u64,
  /// Window start of the captured ledger.
  pub(crate) window_start_ms: u64,
  /// Sub-microsecond CPU remainder of the captured ledger.
  pub(crate) cpu_remainder_ns: u16,
}

/// Resource deltas of one finished external command.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct CommandUsage {
  /// Wire request and reply bytes.
  pub(crate) net_byte: u64,
  /// Logical read operations.
  pub(crate) read_op: u64,
  /// Logical write operations.
  pub(crate) write_op: u64,
  /// Measured thread CPU nanoseconds.
  pub(crate) cpu_ns: u64,
}

/// Converts a length to a saturating byte counter.
pub(crate) fn byte_cnt(value: usize) -> u64 {
  let Ok(raw) = u64::try_from(value) else {
    return u64::MAX;
  };
  raw
}

/// Wire request bytes of one decoded argument list.
pub(crate) fn request_byte(arg_li: &[Vec<u8>]) -> u64 {
  arg_li
    .iter()
    .fold(0_u64, |acc, arg| acc.saturating_add(byte_cnt(arg.len())))
}

/// Driver hook that releases the connection slot of a parked socket.
pub struct ValkeyHook<B: KvClient + 'static = TiKvClient> {
  /// Shared per-core login resolver.
  pub(crate) auth: Rc<ValkeyAuthPlane<B>>,
  /// Reserved connection slot of every live driver identifier.
  pub(crate) guard: Rc<RefCell<HashMap<u64, ConnLease>>>,
  /// Cancel secret of every live driver identifier.
  pub(crate) cancel: Rc<RefCell<CancelMap>>,
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static>
  CoreHook<ValkeyServer<B, W, P>> for ValkeyHook<B>
{
  fn conn_started(&self, id: u64, conn: &mut ValkeyConn) {
    conn.id = id;
    conn.session.driver_id = id;
    self.cancel.borrow_mut().insert(id, conn.session.token);
    if let Some(lease) = conn.lease.take() {
      self.guard.borrow_mut().insert(id, lease);
    }
  }

  async fn conn_closed(&self, id: u64) {
    self.cancel.borrow_mut().remove(&id);
    let lease = self.guard.borrow_mut().remove(&id);
    if let Some(lease) = lease {
      let _ = self.auth.release_conn_lease(lease).await;
    }
  }
}

/// Read or write batch run dispatched through [`ValkeyServer::exec_fused_batch`].
enum FusedBatch<'a> {
  Read(&'a mut CoreReadBatcher),
  Write(&'a mut CoreWriteBatcher),
}

impl FusedBatch<'_> {
  #[inline]
  fn frame_li(&self) -> &[Vec<Vec<u8>>] {
    match self {
      Self::Read(batcher) => &batcher.frame_li,
      Self::Write(batcher) => &batcher.frame_li,
    }
  }

  #[inline]
  const fn is_write(&self) -> bool {
    matches!(self, Self::Write(_))
  }
}

/// Mutable inputs of one fused batch execution.
struct FusedBatchCtx<'a> {
  /// Session charged with the batch usage.
  session: &'a mut ValkeySession,
  /// Absorbed frame run and allowed-prefix screening state.
  batch: FusedBatch<'a>,
  /// Reply buffer receiving the encoded answers.
  out: &'a mut LocalBufMut,
  /// Reply buffer length before the batch wrote anything.
  out_mark: usize,
  /// Usage scope captured at the batch start.
  scope: UsageScope,
  /// Monotonic batch start shared by the statement budget.
  started: Instant,
  /// Connection or listener abort token.
  abort: &'a AbortToken,
  /// Per-connection kill token.
  kill_tok: &'a AbortToken,
  /// Request budget shared by batch decode, execution and reply encoding.
  meter: &'a mut CpuMeter,
}

mod fused;
mod spi;

fn secret_match(raw: &[u8], expected: &[u8; CANCEL_SECRET_BYTE]) -> bool {
  raw.len() == expected.len()
    && raw
      .iter()
      .zip(expected)
      .fold(0_u8, |acc, (a, b)| acc | (a ^ b))
      == 0
}

/// Whether one pending frame may enter the fused read batch.
pub(crate) fn batch_gate_open(
  session: &ValkeySession,
  arg_buf: &[Vec<u8>],
  squash: &MultiCommandSquasher,
  admin_plane: AdminPlane,
) -> bool {
  admin_plane == AdminPlane::Business
    && CoreReadBatcher::claims(session, arg_buf)
    && squash.has_room()
}

/// Whether one pending frame may enter the fused plain-`SET` write batch.
pub(crate) fn write_gate_open(
  session: &ValkeySession,
  is_replica: bool,
  arg_buf: &[Vec<u8>],
  squash: &MultiCommandSquasher,
  admin_plane: AdminPlane,
) -> bool {
  admin_plane == AdminPlane::Business
    && CoreWriteBatcher::claims(session, is_replica, arg_buf)
    && squash.has_room()
}

/// Settles the CPU and wire cost of an interrupted batch on its start scope.
pub(crate) fn settle_aborted_batch(
  session: &mut ValkeySession,
  scope: UsageScope,
  frame_li: &[Vec<Vec<u8>>],
  reply_byte: u64,
  cpu_ns: u64,
) {
  let mut request_total = 0_u64;
  for frame in frame_li {
    request_total = request_total.saturating_add(request_byte(frame));
  }
  session.charge_command(
    scope,
    CommandUsage {
      net_byte: request_total.saturating_add(reply_byte),
      cpu_ns,
      ..CommandUsage::default()
    },
  );
}

/// Resolution outcome of one request CPU budget lookup.
pub(crate) enum CpuBudget {
  /// Resolved group limit, or `None` without a configured policy.
  Limit(Option<NonZeroU32>),
  /// The connection abort or kill token won the race.
  Canceled,
  /// The group policy cache could not answer.
  Unavailable,
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Resolves the current request's group CPU limit without metering the wait.
  pub(crate) async fn resolve_request_budget(
    &self,
    session: &ValkeySession,
    abort: &AbortToken,
    kill_tok: &AbortToken,
  ) -> CpuBudget {
    let Some(login) = &session.identity else {
      return CpuBudget::Limit(None);
    };
    let resolve = self
      .cpu_policy
      .resolve(login.org_id, login.role_id, login.user_id);
    match select(await_either_abort(abort, kill_tok), resolve).await {
      Either::Left(()) => CpuBudget::Canceled,
      Either::Right(Ok(limit)) => CpuBudget::Limit(limit),
      Either::Right(Err(_)) => CpuBudget::Unavailable,
    }
  }
}

/// Elapsed microseconds of one command with a saturating ceiling.
fn elapsed_us(started: Instant) -> u64 {
  let Ok(raw) = u64::try_from(started.elapsed().as_micros()) else {
    return u64::MAX;
  };
  raw
}

/// Network tunables a Valkey core listener starts with.
#[must_use]
pub fn core_cfg() -> CoreCfg {
  CoreCfg::default()
}

#[cfg(test)]
#[path = "../tests/support/counting.rs"]
mod counting;

#[cfg(test)]
mod tests {
  use core::{
    cell::Cell,
    future::{Future, pending, ready},
    num::NonZeroU32,
  };
  use std::{rc::Rc, time::Instant};

  use anydb_base::{
    AuthCredential, DatabaseId, EngineKind, OrgId, Result as BaseResult, RoleId, RoleScope,
    TimeoutCeiling, Tso,
    cpu::{CpuClock, CpuMeter},
  };
  use anydb_engine_spi::SessionIdentity;
  use anydb_kv_mock::{MockCluster, MockTiKvClient};
  use anydb_org::{
    EnabledEngineSet, EngineAllocation, OrgMeta, OrgRole, OrgSnapshot, TiKvOrgStore,
  };
  use anydb_usage::channel;
  use anydb_valkey_proto::RespVersion;
  use anydb_valkey_queue::NoopWake;
  use anydb_valkey_store::{STRING_CHUNK_BYTES, ValkeyKeyspace};
  use hio::{MockRuntime, sync::AbortSource, time::try_set_wall_clock_us};
  use hio_buf::LocalBufMut;
  use hipstr::LocalHipStr;

  use super::{
    counting::{CountingClient, Metric},
    write_gate_open,
  };
  use crate::{
    AclPolicy, AdminPlane, ProductionGcPd, ValkeyAuth, ValkeyBackend, ValkeyServer, ValkeySession,
    command::CommandIo, error::Error, squash::MultiCommandSquasher,
  };

  fn block_on<F: Future>(fut: F) -> F::Output {
    MockRuntime::new().expect("runtime").block_on(fut)
  }

  thread_local! {
    static STEP_NOW: Cell<u64> = const { Cell::new(0) };
    static STEP_NS: Cell<u64> = const { Cell::new(0) };
  }

  struct StepClock;
  impl CpuClock for StepClock {
    fn thread_ns() -> BaseResult<u64> {
      STEP_NOW.with(|now| {
        let next = now.get().saturating_add(STEP_NS.with(Cell::get));
        now.set(next);
        Ok(next)
      })
    }
  }

  fn step_meter(limit_ms: u32, step_ns: u64) -> CpuMeter {
    STEP_NOW.with(|now| now.set(0));
    STEP_NS.with(|step| step.set(step_ns));
    CpuMeter::with_clock::<StepClock>(NonZeroU32::new(limit_ms))
  }

  fn counting_server(metric: Rc<Metric>) -> ValkeyServer<CountingClient, NoopWake, ProductionGcPd> {
    counting_server_with_plane(metric, AdminPlane::Business)
  }

  fn counting_server_with_plane(
    metric: Rc<Metric>,
    plane: AdminPlane,
  ) -> ValkeyServer<CountingClient, NoopWake, ProductionGcPd> {
    let cluster = MockCluster::new();
    cluster.add_keyspace("valkey");
    let codec = cluster.codec("valkey").expect("valkey codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let client = CountingClient::new(MockTiKvClient::new(cluster, codec), metric);
    let org_store = TiKvOrgStore::new(client.clone());
    let backend = Rc::new(ValkeyBackend::new(client, keyspace, STRING_CHUNK_BYTES));
    let auth = ValkeyAuth::with_tikv_node(128, org_store, 1, 0)
      .expect("auth")
      .with_default_org("acme".to_owned())
      .with_admin_plane(plane);
    let org_id = OrgId::new(7);
    let mut enabled = EnabledEngineSet::NONE;
    enabled.insert(EngineKind::Valkey);
    auth
      .install_snapshot(OrgSnapshot {
        meta: OrgMeta {
          org_id,
          name: LocalHipStr::from("acme".to_owned()),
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
          role_id: RoleId::new(11),
          pg_oid: 10,
          name: LocalHipStr::from("alice".to_owned()),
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
    ValkeyServer::with_backend(Rc::new(auth), backend)
  }

  fn allowed_policy() -> AclPolicy {
    let mut policy = AclPolicy::default();
    for clause in [&b"reset"[..], b"+@all", b"alldbs", b"~ok:*"] {
      policy.apply_clause(clause).expect("acl clause");
    }
    policy
  }

  fn test_session() -> ValkeySession {
    let mut session = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
    session.identity = Some(SessionIdentity {
      engine: EngineKind::Valkey,
      org_id: OrgId::new(7),
      org_name: LocalHipStr::from("acme".to_owned()),
      db_id: DatabaseId::new(0),
      db_name: LocalHipStr::from("0".to_owned()),
      role_id: RoleId::new(11),
      user_id: None,
      role_name: LocalHipStr::from("alice".to_owned()),
      scope: RoleScope::OrgAdmin,
      is_superuser: false,
      can_replicate: false,
      require_tls: false,
      org_ceiling: TimeoutCeiling::default(),
      db_ceiling: TimeoutCeiling::default(),
      role_ceiling: TimeoutCeiling::default(),
    });
    session.usage.org_id = 7;
    session.usage.db_id = 0;
    session.usage.role_id = 11;
    session.policy = allowed_policy();
    session
  }

  fn get_frame(key: &str) -> Vec<Vec<u8>> {
    vec![b"GET".to_vec(), key.as_bytes().to_vec()]
  }

  fn frame_byte(frame: &[Vec<u8>]) -> u64 {
    frame.iter().fold(0_u64, |acc, arg| {
      let raw = u64::try_from(arg.len()).expect("argument bytes");
      acc.saturating_add(raw)
    })
  }

  fn frame_total(frame_li: &[Vec<Vec<u8>>]) -> u64 {
    frame_li
      .iter()
      .fold(0_u64, |acc, frame| acc.saturating_add(frame_byte(frame)))
  }

  fn run(
    server: &ValkeyServer<CountingClient, NoopWake, ProductionGcPd>,
    session: &mut ValkeySession,
    arg_li: &[&str],
  ) -> Vec<u8> {
    let source = AbortSource::new();
    let mut out = LocalBufMut::new();
    let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
    block_on(server.execute(session, &owned, &mut out, &source.token())).expect("execute");
    out.as_slice().to_vec()
  }

  #[test]
  fn admin_planes_disable_fused_batches() {
    let set_frame = vec![b"SET".to_vec(), b"ok:1".to_vec(), b"v".to_vec()];
    let plane = AdminPlane::Management;
    let server = counting_server_with_plane(Rc::new(Metric::default()), plane);
    let session = test_session();
    let arg_buf = get_frame("ok:1");
    assert!(
      !server.batch_gate_probe(&session, &arg_buf),
      "non-business admin plane must not enter fused reads"
    );
    let squash = MultiCommandSquasher::new(Instant::now());
    assert!(
      !write_gate_open(&session, false, &set_frame, &squash, plane),
      "non-business admin plane must not enter fused writes"
    );
  }

  #[test]
  fn session_usage_sink_keeps_fused_read_batch_enabled() {
    let metric = Rc::new(Metric::default());
    let server = counting_server(metric);
    let mut session = test_session();
    let arg_buf = get_frame("ok:1");
    assert!(
      server.batch_gate_probe(&session, &arg_buf),
      "a plain session must admit the fused read batch"
    );
    let (sink, collector) = channel(4);
    session.usage_sink = Some(sink);
    assert!(
      server.batch_gate_probe(&session, &arg_buf),
      "a session-only usage sink must keep the fused read batch enabled"
    );
    server
      .cpu_policy()
      .set_default(NonZeroU32::new(100).unwrap());
    assert!(
      server.batch_gate_probe(&session, &arg_buf),
      "a group CPU limit must keep the fused read batch enabled"
    );
    drop(collector);
  }

  #[test]
  fn aborted_batch_with_usage_and_group_limit_settles_on_start_scope() {
    let metric = Rc::new(Metric::default());
    let server = counting_server(Rc::clone(&metric));
    server
      .cpu_policy()
      .set_default(NonZeroU32::new(100).unwrap());
    let (sink, mut collector) = channel(16);
    let mut session = test_session();
    session.usage_sink = Some(sink);
    session.usage.window_start_ms = 5150;
    let frame_li = vec![get_frame("ok:1"), get_frame("ok:2")];
    let mut out = LocalBufMut::new();
    let source = AbortSource::new();
    source.abort();
    let outcome = block_on(async {
      try_set_wall_clock_us(5_151_000).expect("clock");
      server
        .batch_probe(&mut session, frame_li.clone(), &mut out, &source.token())
        .await
    });
    assert!(outcome.is_none(), "abort must interrupt batch_probe");
    session.flush_usage();
    let mut slice_li = Vec::new();
    collector.drain_limit_with(16, |slice| slice_li.push(slice));
    assert_eq!(slice_li.len(), 1);
    assert_eq!(slice_li[0].window_start_ms, 5150);
    assert_eq!(slice_li[0].read_op_cnt, 0);
    assert_eq!(slice_li[0].net_byte_cnt, frame_total(&frame_li));
  }

  #[test]
  fn batch_usage_charge_only_allowed_prefix() {
    let metric = Rc::new(Metric::default());
    let server = counting_server(Rc::clone(&metric));
    let mut seed_session = test_session();
    for (key, value) in [("ok:1", "v1"), ("ok:2", "v2")] {
      assert_eq!(
        run(&server, &mut seed_session, &["SET", key, value]),
        b"+OK\r\n"
      );
    }
    metric.reset();
    let mut session = test_session();
    let frame_li = vec![get_frame("ok:1"), get_frame("ok:2"), get_frame("secret")];
    let mut out = LocalBufMut::new();
    let source = AbortSource::new();
    let (answered, denied, read_op) =
      block_on(server.batch_probe(&mut session, frame_li.clone(), &mut out, &source.token()))
        .expect("completed batch");
    assert_eq!(answered, 2, "only the allowed prefix reads");
    assert_eq!(denied, 1, "the denied frame answers NOPERM");
    assert_eq!(read_op, 2, "the denied frame is not a read op");
    assert_eq!(
      metric.get_call.get(),
      1,
      "the server batch branch must use one fused mget"
    );
    assert_eq!(
      metric.max_batch.get(),
      2,
      "the fused mget must carry the allowed prefix"
    );
    let slice = session.take_usage_slice(0).expect("batch usage slice");
    let reply_byte = u64::try_from(out.as_slice().len()).expect("reply bytes");
    assert_eq!(slice.read_op_cnt, 2);
    assert_eq!(slice.write_op_cnt, 0);
    assert_eq!(
      slice.net_byte_cnt,
      frame_total(&frame_li).saturating_add(reply_byte)
    );
    assert_eq!(slice.org_id, 7);
  }

  #[test]
  fn batch_leading_denial_has_zero_read_op() {
    let metric = Rc::new(Metric::default());
    let server = counting_server(Rc::clone(&metric));
    let mut seed_session = test_session();
    assert_eq!(
      run(&server, &mut seed_session, &["SET", "ok:1", "v1"]),
      b"+OK\r\n"
    );
    metric.reset();
    let mut session = test_session();
    let frame_li = vec![get_frame("secret")];
    let mut out = LocalBufMut::new();
    let source = AbortSource::new();
    let (answered, denied, read_op) =
      block_on(server.batch_probe(&mut session, frame_li.clone(), &mut out, &source.token()))
        .expect("completed batch");
    assert_eq!(answered, 0);
    assert_eq!(denied, 1);
    assert_eq!(read_op, 0);
    assert_eq!(
      metric.get_call.get(),
      0,
      "a leading denial must not touch storage"
    );
    assert!(out.as_slice().starts_with(b"-NOPERM"));
    let slice = session.take_usage_slice(0).expect("denial usage slice");
    let reply_byte = u64::try_from(out.as_slice().len()).expect("reply bytes");
    assert_eq!(slice.read_op_cnt, 0);
    assert_eq!(
      slice.net_byte_cnt,
      frame_total(&frame_li).saturating_add(reply_byte)
    );
  }

  #[test]
  fn aborted_batch_settle_on_start_scope() {
    let metric = Rc::new(Metric::default());
    let server = counting_server(Rc::clone(&metric));
    let mut session = test_session();
    session.usage.window_start_ms = 4242;
    let frame_li = vec![get_frame("ok:1"), get_frame("ok:2")];
    let mut out = LocalBufMut::new();
    let source = AbortSource::new();
    source.abort();
    let outcome = block_on(async {
      try_set_wall_clock_us(4_243_000).expect("clock");
      server
        .batch_probe(&mut session, frame_li.clone(), &mut out, &source.token())
        .await
    });
    assert!(
      outcome.is_none(),
      "an aborted batch must report interruption"
    );
    assert_eq!(
      session.usage.window_start_ms, 4242,
      "the aborted batch must settle on its start window"
    );
    let slice = session.take_usage_slice(4242).expect("aborted usage slice");
    let reply_byte = u64::try_from(out.as_slice().len()).expect("reply bytes");
    assert_eq!(slice.read_op_cnt, 0);
    assert_eq!(slice.write_op_cnt, 0);
    assert_eq!(
      slice.net_byte_cnt,
      frame_total(&frame_li).saturating_add(reply_byte)
    );
    assert_eq!(slice.org_id, 7);
    assert_eq!(
      metric.get_call.get(),
      0,
      "the abort must stop before storage is read"
    );
  }

  #[test]
  fn metered_command_pipeline_isolates_each_request_budget() {
    let metric = Rc::new(Metric::default());
    let server = counting_server(metric);
    let mut session = test_session();
    let source = AbortSource::new();
    let ping = vec![b"PING".to_vec()];
    let mut out_a = LocalBufMut::new();
    let mut out_b = LocalBufMut::new();
    let mut first = step_meter(1, 100_000);
    let mut second = step_meter(1, 100_000);
    block_on(server.execute_until_metered(
      &mut session,
      CommandIo {
        arg_li: &ping,
        out: &mut out_a,
        abort: &source.token(),
      },
      pending::<()>(),
      &mut first,
    ))
    .expect("first request");
    assert_eq!(out_a.as_slice(), b"+PONG\r\n");
    let used_first = first.used_ns();
    assert!(used_first > 0 && used_first < 1_000_000);
    assert!(first.check().is_ok());
    block_on(server.execute_until_metered(
      &mut session,
      CommandIo {
        arg_li: &ping,
        out: &mut out_b,
        abort: &source.token(),
      },
      pending::<()>(),
      &mut second,
    ))
    .expect("second request");
    assert_eq!(out_b.as_slice(), b"+PONG\r\n");
    assert!(second.used_ns() > 0 && second.used_ns() < 1_000_000);
    assert!(
      second.check().is_ok(),
      "the second pipelined request gets its own budget"
    );
  }

  #[test]
  fn metered_command_overrun_replaces_reply_and_settles_cpu() {
    let metric = Rc::new(Metric::default());
    let server = counting_server(metric);
    let mut session = test_session();
    let source = AbortSource::new();
    let ping = vec![b"PING".to_vec()];
    let mut out = LocalBufMut::new();
    let mut meter = step_meter(1, 1_200_000);
    block_on(server.execute_until_metered(
      &mut session,
      CommandIo {
        arg_li: &ping,
        out: &mut out,
        abort: &source.token(),
      },
      pending::<()>(),
      &mut meter,
    ))
    .expect("overrun stays a command reply");
    assert!(
      String::from_utf8_lossy(out.as_slice()).contains("CPU time limit exceeded"),
      "overrun reply must report the CPU limit"
    );
    let used = meter.used_ns();
    assert!(used >= 1_200_000, "overrun must bill every polled step");
    let slice = session.take_usage_slice(0).expect("overrun usage slice");
    assert_eq!(
      slice.cpu_ns, used,
      "overrun CPU still settles on the ledger"
    );
  }

  #[test]
  fn metered_command_cancellation_settles_polled_cpu() {
    let metric = Rc::new(Metric::default());
    let server = counting_server(metric);
    let mut session = test_session();
    let source = AbortSource::new();
    let ping = vec![b"PING".to_vec()];
    let mut out = LocalBufMut::new();
    let mut meter = step_meter(1, 100_000);
    let result = block_on(server.execute_until_metered(
      &mut session,
      CommandIo {
        arg_li: &ping,
        out: &mut out,
        abort: &source.token(),
      },
      ready(()),
      &mut meter,
    ));
    assert!(matches!(
      result,
      Err(Error::Base(anydb_base::Error::Canceled))
    ));
    assert!(out.is_empty());
    let used = meter.used_ns();
    assert_eq!(used, 100_000);
    let slice = session.take_usage_slice(0).expect("cancel usage slice");
    assert_eq!(slice.cpu_ns, used);
  }
}
