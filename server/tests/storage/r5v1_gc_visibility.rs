//! `r5v1` two-node visibility, slow PSYNC barrier renewal, GC lease failover,
//! and renewal-failure tests for `ValkeyServer`.

use core::cell::Cell;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_base::{EngineKind, OrgId, Tso};
use anydb_cdc::{CdcChange, CdcPipeline, PipelineCfg};
use anydb_kv::{
  GcBarrier, GcPd, GcSafePointAdvance, GcState, KeyspaceCodec, KvError, KvResult,
  TxnSafePointAdvance,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{NoopWake, SessionControl, ValkeyBackend, ValkeyServer, ValkeySession};
use anydb_valkey_store::{
  GC_GRACE_MS, PhysDb, STRING_CHUNK_BYTES, ValkeyKeyspace, chunk_key, decode_meta, meta_key,
};
use hio::{
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
  yield_now,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  cluster::{attach, data_client, new_cluster},
  command::encode_str,
  peer::recv_frame,
  snapshot::{ORG_ID, cluster_auth_nopass},
};

const CORE_ID: u32 = 0;

#[derive(Clone)]
struct FaultyBarrierPd {
  inner: MockCluster,
  fail_renew: Rc<Cell<bool>>,
  renew_cnt: Rc<Cell<u32>>,
}

impl GcPd for FaultyBarrierPd {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    self.inner.get_gc_state(keyspace_id).await
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    self.inner.advance_txn_safe_point(keyspace_id, target).await
  }

  async fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<GcSafePointAdvance> {
    GcPd::advance_gc_safe_point(&self.inner, keyspace_id, target).await
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    let count = self.renew_cnt.get().saturating_add(1);
    self.renew_cnt.set(count);
    if count > 1 && self.fail_renew.get() {
      return Err(KvError::RegionError("injected barrier renew failure"));
    }
    self
      .inner
      .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
      .await
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    self.inner.delete_gc_barrier(keyspace_id, barrier_id).await
  }
}

fn node_server(
  cluster: &MockCluster,
  node_id: u64,
) -> (
  ValkeyServer<MockTiKvClient, NoopWake, MockCluster>,
  KeyspaceCodec,
) {
  let codec = cluster.codec("valkey").expect("valkey codec");
  let server = attach(
    cluster,
    cluster_auth_nopass(cluster, node_id as u32, CORE_ID),
    "valkey",
  )
  .with_node_id(node_id);
  (server, codec)
}

fn node_server_with_pd<P: GcPd + Clone + 'static>(
  cluster: &MockCluster,
  node_id: u64,
  pd: P,
) -> (ValkeyServer<MockTiKvClient, NoopWake, P>, KeyspaceCodec) {
  let codec = cluster.codec("valkey").expect("valkey codec");
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    data_client(cluster, "valkey"),
    ValkeyKeyspace::new(codec.id(), "valkey"),
    STRING_CHUNK_BYTES,
    pd,
  ));
  let server = ValkeyServer::with_backend(
    cluster_auth_nopass(cluster, node_id as u32, CORE_ID),
    backend,
  )
  .with_node_id(node_id);
  (server, codec)
}

async fn exec_cmd<P: GcPd + Clone + 'static>(
  server: &ValkeyServer<MockTiKvClient, NoopWake, P>,
  session: &mut ValkeySession,
  arg_li: &[&[u8]],
) -> Vec<u8> {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|a| a.to_vec()).collect();
  let abort = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, &owned, &mut out, &abort.token())
    .await
    .expect("execute");
  assert_eq!(control, SessionControl::Continue);
  out.as_slice().to_vec()
}

async fn login_admin<P: GcPd + Clone + 'static>(
  server: &ValkeyServer<MockTiKvClient, NoopWake, P>,
  client_id: u64,
) -> ValkeySession {
  let mut s = ValkeySession::new(RespVersion::Resp2, client_id, [9; 16], 0);
  let reply = exec_cmd(server, &mut s, &[b"AUTH", b"default@acme", b""]).await;
  assert_eq!(reply, b"+OK\r\n");
  s
}

fn large_payload(byte: u8) -> Vec<u8> {
  vec![byte; STRING_CHUNK_BYTES * 2 + 19]
}

fn meta_version(cluster: &MockCluster, codec: &KeyspaceCodec, key: &[u8]) -> u64 {
  let ks = ValkeyKeyspace::new(codec.id(), "valkey");
  let packed = ks.pack(&meta_key(OrgId::new(ORG_ID), PhysDb::identity(0), key));
  let raw = cluster
    .get_value(&packed, cluster.tso_one())
    .expect("meta exists");
  decode_meta(&raw).expect("valid meta").version
}

fn has_chunk(cluster: &MockCluster, codec: &KeyspaceCodec, version: u64) -> bool {
  let ks = ValkeyKeyspace::new(codec.id(), "valkey");
  let packed = ks.pack(&chunk_key(
    OrgId::new(ORG_ID),
    PhysDb::identity(0),
    version,
    0,
  ));
  cluster.get_value(&packed, cluster.tso_one()).is_some()
}

#[hio::test]
async fn two_node_long_read_blocks_drain_and_sync_flush_until_released() {
  let cluster = new_cluster();
  let (node_a, codec) = node_server(&cluster, 1);
  let (node_b, _) = node_server(&cluster, 2);
  let ks_id = codec.id().get();

  let mut sess_b = login_admin(&node_b, 10).await;
  let big_old = large_payload(b'1');
  let big_new = large_payload(b'2');
  let big_adj = large_payload(b'3');
  assert_eq!(
    exec_cmd(&node_b, &mut sess_b, &[b"SET", b"target", &big_old]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    exec_cmd(&node_b, &mut sess_b, &[b"SET", b"adjacent", &big_adj]).await,
    b"+OK\r\n"
  );
  let old_ver = meta_version(&cluster, &codec, b"target");
  let adj_ver = meta_version(&cluster, &codec, b"adjacent");

  // Node A starts a long snapshot read at `read_ts` BEFORE Node B overwrites `target`.
  let read_ts = cluster.tso_one();
  let barrier_a = node_a
    .pin_read_barrier(501, read_ts)
    .await
    .expect("pin read barrier on node A");

  assert_eq!(
    exec_cmd(&node_b, &mut sess_b, &[b"SET", b"target", &big_new]).await,
    b"+OK\r\n"
  );
  let new_ver = meta_version(&cluster, &codec, b"target");
  assert_ne!(new_ver, old_ver);

  // Move wall clock past the commit grace window; Node A's barrier must keep
  // safe point below `read_ts`, so neither drain nor FLUSHDB SYNC can destroy.
  cluster.advance_physical_ms(GC_GRACE_MS + 200);
  let report_blocked = node_b.drain_all_gc_report(16).await;
  assert!(report_blocked.lease_held);
  assert_eq!(report_blocked.task_cnt, 0);
  assert!(report_blocked.deferred_cnt >= 1);
  assert!(report_blocked.safe_point.gc_safe_point <= read_ts);
  assert!(cluster.destroy_li().is_empty());
  assert!(has_chunk(&cluster, &codec, old_ver));

  // Verify `FLUSHDB SYNC` on db 1 also refuses physical destroy while barrier holds.
  assert_eq!(
    exec_cmd(&node_b, &mut sess_b, &[b"SELECT", b"1"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    exec_cmd(
      &node_b,
      &mut sess_b,
      &[b"SET", b"db1k", &large_payload(b'4')]
    )
    .await,
    b"+OK\r\n"
  );
  assert_eq!(
    exec_cmd(&node_b, &mut sess_b, &[b"FLUSHDB", b"SYNC"]).await,
    b"+OK\r\n"
  );
  assert!(
    cluster.destroy_li().is_empty(),
    "FLUSHDB SYNC must not physically destroy while Node A holds old read barrier"
  );

  // Check PD still shows Node A's read barrier.
  let state = cluster.get_gc_state(ks_id).await.expect("gc state");
  assert_eq!(state.barrier_floor(), read_ts);

  // Release Node A's long read and advance past grace window -> both queued
  // tasks reclaim cleanly while adjacent / new versions on db 0 remain intact.
  node_a
    .release_read_barrier(barrier_a)
    .await
    .expect("release node A read barrier");
  cluster.advance_physical_ms(GC_GRACE_MS + 200);

  let report_clear = node_b.drain_all_gc_report(16).await;
  assert!(report_clear.lease_held);
  assert_eq!(report_clear.failed_cnt, 0);
  assert!(report_clear.task_cnt >= 2);
  assert!(!cluster.destroy_li().is_empty());
  assert!(!has_chunk(&cluster, &codec, old_ver));
  assert!(
    has_chunk(&cluster, &codec, new_ver),
    "new target version must remain"
  );
  assert!(
    has_chunk(&cluster, &codec, adj_ver),
    "adjacent key version must remain"
  );
}

#[hio::test]
async fn gc_lease_failover_switches_owner_and_fences_stale_epoch() {
  let cluster = new_cluster();
  let (node_a, codec) = node_server(&cluster, 1);
  let node_a = node_a.with_gc_lease_ttl_ms(200);
  let (node_b, _) = node_server(&cluster, 2);
  let node_b = node_b.with_gc_lease_ttl_ms(200);

  let mut sess_a = login_admin(&node_a, 11).await;
  let big1 = large_payload(b'a');
  let big2 = large_payload(b'b');
  let big_adj = large_payload(b'c');
  assert_eq!(
    exec_cmd(&node_a, &mut sess_a, &[b"SET", b"victim", &big1]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    exec_cmd(&node_a, &mut sess_a, &[b"SET", b"keep", &big_adj]).await,
    b"+OK\r\n"
  );
  let old_ver = meta_version(&cluster, &codec, b"victim");
  let adj_ver = meta_version(&cluster, &codec, b"keep");

  // Node A acquires SYS_GC_LEASE while old barrier blocks destroy.
  let read_ts = cluster.tso_one();
  let barrier = node_b
    .pin_read_barrier(601, read_ts)
    .await
    .expect("pin barrier");
  assert_eq!(
    exec_cmd(&node_a, &mut sess_a, &[b"SET", b"victim", &big2]).await,
    b"+OK\r\n"
  );
  let new_ver = meta_version(&cluster, &codec, b"victim");

  cluster.advance_physical_ms(GC_GRACE_MS + 100);
  let rep_a = node_a.drain_all_gc_report(16).await;
  assert!(rep_a.lease_held);
  assert_eq!(rep_a.lease_epoch, 1);
  assert_eq!(rep_a.task_cnt, 0);
  assert!(cluster.destroy_li().is_empty());

  // While Node A's lease is still live, Node B cannot acquire SYS_GC_LEASE.
  let rep_b_standby = node_b.drain_all_gc_report(16).await;
  assert!(!rep_b_standby.lease_held);
  assert_eq!(rep_b_standby.task_cnt, 0);

  // Lease expires (200ms TTL) and read barrier releases -> Node B fails over,
  // acquires a higher epoch, resolves locks, and safely reclaims `old_ver`.
  node_b
    .release_read_barrier(barrier)
    .await
    .expect("release barrier");
  cluster.advance_physical_ms(GC_GRACE_MS + 350);

  let rep_b_failover = node_b.drain_all_gc_report(16).await;
  assert!(rep_b_failover.lease_held);
  assert!(
    rep_b_failover.lease_epoch > rep_a.lease_epoch,
    "failover must bump lease epoch"
  );
  assert!(rep_b_failover.lock_proof.is_some());
  assert_eq!(rep_b_failover.failed_cnt, 0);
  assert_eq!(rep_b_failover.task_cnt, 1);
  assert!(cluster.destroy_li().is_empty());
  assert!(!has_chunk(&cluster, &codec, old_ver));
  assert!(has_chunk(&cluster, &codec, new_ver));
  assert!(has_chunk(&cluster, &codec, adj_ver));

  // Node A returns and attempts another drain while Node B owns the newer epoch:
  // Node A sees it lost the lease cleanly and performs 0 destroys.
  let rep_a_stale = node_a.drain_all_gc_report(16).await;
  assert!(!rep_a_stale.lease_held);
  assert_eq!(rep_a_stale.task_cnt, 0);
  assert!(cluster.destroy_li().is_empty());
}

#[hio::test]
async fn gc_lease_renewal_failure_aborts_gc_without_premature_destroy() {
  let cluster = new_cluster();
  let (node_a, codec) = node_server(&cluster, 1);
  let node_a = node_a.with_gc_lease_ttl_ms(200);
  let (node_b, _) = node_server(&cluster, 2);
  let node_b = node_b.with_gc_lease_ttl_ms(60_000);

  let mut sess_a = login_admin(&node_a, 12).await;
  assert_eq!(
    exec_cmd(&node_a, &mut sess_a, &[b"SET", b"v1", &large_payload(b'p')]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    exec_cmd(
      &node_a,
      &mut sess_a,
      &[b"SET", b"keep2", &large_payload(b'q')]
    )
    .await,
    b"+OK\r\n"
  );
  let old_ver = meta_version(&cluster, &codec, b"v1");
  let adj_ver = meta_version(&cluster, &codec, b"keep2");

  // Pin an older reader on Node B.
  let read_ts = cluster.tso_one();
  let barrier = node_b
    .pin_read_barrier(701, read_ts)
    .await
    .expect("pin old reader");

  assert_eq!(
    exec_cmd(&node_a, &mut sess_a, &[b"SET", b"v1", &large_payload(b'r')]).await,
    b"+OK\r\n"
  );
  let new_ver = meta_version(&cluster, &codec, b"v1");

  // Node A acquires SYS_GC_LEASE initially, then fails lock resolution while
  // coordinator runs (simulating lock-scan interruption / mid-round loss).
  cluster.advance_physical_ms(GC_GRACE_MS + 100);
  cluster.inject_scan_lock_error(KvError::RegionError("injected scan_lock failure"));
  let rep_fail = node_a.drain_all_gc_report(16).await;
  assert!(
    rep_fail.failed_cnt >= 1,
    "coordination error must be counted and drop cached lease"
  );
  assert_eq!(rep_fail.task_cnt, 0);
  assert!(cluster.destroy_li().is_empty());

  // Meanwhile Node A's TTL expires and Node B takes over the lease, OR Node A
  // retries renewal while Node B holds epoch 2 -> 0 destroys while old reader lives.
  cluster.advance_physical_ms(300);
  let lease_b = node_b.ensure_gc_lease().await.expect("b acquires lease");
  assert!(lease_b.is_some());

  let rep_a_renew_fail = node_a.drain_all_gc_report(16).await;
  assert!(!rep_a_renew_fail.lease_held);
  assert_eq!(rep_a_renew_fail.task_cnt, 0);
  assert!(cluster.destroy_li().is_empty());
  assert!(has_chunk(&cluster, &codec, old_ver));

  // Even Node B cannot destroy while the old read barrier is active.
  let rep_b_held = node_b.drain_all_gc_report(16).await;
  assert!(rep_b_held.lease_held);
  assert_eq!(rep_b_held.task_cnt, 0);
  assert!(cluster.destroy_li().is_empty());

  // Release old read -> Node B cleanly reclaims `old_ver` while keeping `new_ver` & `adj_ver`.
  node_b
    .release_read_barrier(barrier)
    .await
    .expect("release old reader");
  cluster.advance_physical_ms(GC_GRACE_MS + 100);

  let rep_b_done = node_b.drain_all_gc_report(16).await;
  assert_eq!(rep_b_done.failed_cnt, 0);
  assert_eq!(rep_b_done.task_cnt, 1);
  assert!(cluster.destroy_li().is_empty());
  assert!(!has_chunk(&cluster, &codec, old_ver));
  assert!(has_chunk(&cluster, &codec, new_ver));
  assert!(has_chunk(&cluster, &codec, adj_ver));
}

type TapFn = Box<dyn Fn(&[CdcChange], u64) -> anydb_base::Result<usize>>;

async fn tcp_send(io: &mut TcpStream, raw: &[u8]) -> io::Result<()> {
  io.write_all(raw.to_vec())
    .await
    .0
    .map_err(io::Error::from)?;
  io.flush().await.map_err(io::Error::from)
}

async fn read_more(io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<()> {
  let (res, chunk) = io.read(vec![0_u8; 8192]).await;
  let cnt = res.map_err(io::Error::from)?;
  if cnt == 0 {
    return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
  }
  buf.extend_from_slice(&chunk[..cnt]);
  Ok(())
}

async fn read_line(io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    if let Some(pos) = buf.windows(2).position(|pair| pair == b"\r\n") {
      let line = buf[..pos].to_vec();
      buf.drain(..pos + 2);
      return Ok(line);
    }
    read_more(io, buf).await?;
  }
}

async fn consume_eof_snapshot(rep_io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<u64> {
  let fullsync = read_line(rep_io, buf).await?;
  let line = String::from_utf8(fullsync).map_err(io::Error::other)?;
  let start = line
    .split_whitespace()
    .nth(2)
    .ok_or_else(|| io::Error::other("missing FULLRESYNC offset"))?
    .parse::<u64>()
    .map_err(io::Error::other)?;
  let eof_line = read_line(rep_io, buf).await?;
  let marker = eof_line
    .strip_prefix(b"$EOF:")
    .ok_or_else(|| io::Error::other("missing $EOF header"))?
    .to_vec();
  loop {
    if let Some(pos) = buf
      .windows(marker.len())
      .position(|win| win == marker.as_slice())
    {
      buf.drain(..pos + marker.len());
      return Ok(start);
    }
    read_more(rep_io, buf).await?;
  }
}

async fn pump_cdc(pipeline: &mut CdcPipeline<MockCluster>, tap: &TapFn) {
  loop {
    let batch = pipeline.poll().await.expect("poll");
    let done = batch.is_empty();
    tap(&batch.change_li, batch.resolved_ts.get()).expect("tap");
    if done {
      break;
    }
  }
}

async fn connect_and_send_psync(addr: SocketAddr) -> TcpStream {
  let mut rep_io = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("connect replica");
  let mut rep_buf = Vec::new();
  tcp_send(
    &mut rep_io,
    &encode_str(&["REPLCONF", "listening-port", "6380"]),
  )
  .await
  .expect("replconf port");
  assert_eq!(
    recv_frame(&mut rep_io, &mut rep_buf).await.expect("ok"),
    b"+OK\r\n"
  );
  tcp_send(&mut rep_io, &encode_str(&["REPLCONF", "capa", "eof"]))
    .await
    .expect("replconf capa");
  assert_eq!(
    recv_frame(&mut rep_io, &mut rep_buf).await.expect("ok"),
    b"+OK\r\n"
  );
  tcp_send(&mut rep_io, &encode_str(&["PSYNC", "?", "-1"]))
    .await
    .expect("psync");
  rep_io
}

#[hio::test]
async fn slow_psync_barrier_pins_before_resolve_renews_and_aborts_on_renew_fail() {
  let cluster = new_cluster();
  let fail_renew = Rc::new(Cell::new(false));
  let renew_cnt = Rc::new(Cell::new(0_u32));
  let pd_a = FaultyBarrierPd {
    inner: cluster.clone(),
    fail_renew: Rc::clone(&fail_renew),
    renew_cnt: Rc::clone(&renew_cnt),
  };
  let (node_a, codec) = node_server_with_pd(&cluster, 77, pd_a);
  // Keep TTL (4s) > GC_GRACE_MS + 200 (3.2s) with renew_interval = 800ms < RESOLVE_WAIT (1s).
  let node_a = node_a.with_gc_barrier_ttl_s(4);
  let (node_b, _) = node_server(&cluster, 2);
  let ks_id = codec.id().get();

  let tap: TapFn = Box::new(node_a.outbound_tap());
  let mut pipeline = CdcPipeline::new(
    cluster.clone(),
    codec.clone(),
    PipelineCfg::new(EngineKind::Valkey, Tso::ZERO),
  );
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .expect("bind");
  let addr = listener.tcp_addr().expect("addr");
  let stop = Shutdown::new();
  let hook = node_a.hook();
  let core = CoreServer::build(listener, node_a, hook, CoreCfg::default(), stop.clone())
    .expect("core server");
  spawn_local(async move {
    let _ = core.run().await;
  });

  // Seed data over TCP on Node A before attaching replica.
  let mut client_io = TcpStream::connect(current_net_core(), addr)
    .await
    .expect("connect client");
  let mut client_buf = Vec::new();
  let big_snap = String::from_utf8(large_payload(b's')).expect("ascii");
  let big_adj = String::from_utf8(large_payload(b't')).expect("ascii");
  let big_over = String::from_utf8(large_payload(b'u')).expect("ascii");
  tcp_send(&mut client_io, &encode_str(&["SET", "snap_k", &big_snap]))
    .await
    .expect("set snap_k");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("ok"),
    b"+OK\r\n"
  );
  tcp_send(&mut client_io, &encode_str(&["SET", "adj_k", &big_adj]))
    .await
    .expect("set adj_k");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("ok"),
    b"+OK\r\n"
  );
  let snap_ver = meta_version(&cluster, &codec, b"snap_k");
  let adj_ver = meta_version(&cluster, &codec, b"adj_k");
  pump_cdc(&mut pipeline, &tap).await;

  // Replica 1 starts PSYNC: barrier must be pinned BEFORE CDC resolves, with
  // node_nonce == 77, blocking Node B's GC even before snapshot starts sending.
  let mut rep1 = connect_and_send_psync(addr).await;
  let mut pinned = false;
  let prefix = format!("anydb_ks{ks_id}_valkey_node_77_slot_");
  for _ in 0..40 {
    sleep(Duration::from_millis(5)).await;
    let st = cluster.get_gc_state(ks_id).await.expect("gc state");
    if st
      .barrier_li
      .iter()
      .any(|b| b.barrier_id.starts_with(&prefix))
    {
      pinned = true;
      break;
    }
  }
  assert!(
    pinned,
    "snapshot barrier must carry node_id=77 before CDC wait completes"
  );

  // Overwrite snap_k after snapshot ts and try Node B GC while PSYNC awaits resolve.
  tcp_send(&mut client_io, &encode_str(&["SET", "snap_k", &big_over]))
    .await
    .expect("overwrite snap_k");
  assert_eq!(
    recv_frame(&mut client_io, &mut client_buf)
      .await
      .expect("ok"),
    b"+OK\r\n"
  );
  let over_ver = meta_version(&cluster, &codec, b"snap_k");
  cluster.advance_physical_ms(GC_GRACE_MS + 200);
  let rep_blocked = node_b.drain_all_gc_report(16).await;
  assert_eq!(rep_blocked.task_cnt, 0);
  assert!(cluster.destroy_li().is_empty());
  assert!(has_chunk(&cluster, &codec, snap_ver));

  // Sleep 850ms (> renew_interval 800ms) so post-wait maybe_renew executes on Pump CDC.
  sleep(Duration::from_millis(850)).await;
  pump_cdc(&mut pipeline, &tap).await;
  let mut rep1_buf = Vec::new();
  let _ = timeout(
    Duration::from_secs(5),
    consume_eof_snapshot(&mut rep1, &mut rep1_buf),
  )
  .await
  .expect("replica 1 snapshot timeout")
  .expect("replica 1 completes snapshot");
  assert!(
    renew_cnt.get() >= 2,
    "periodic barrier renewal must refresh PD barrier during slow PSYNC"
  );
  drop(rep1);
  for _ in 0..4 {
    yield_now().await;
  }

  // After replica 1 releases, Node B reclaims old `snap_ver` while keeping
  // adjacent `adj_ver` and new `over_ver`.
  cluster.advance_physical_ms(GC_GRACE_MS + 200);
  let rep_ok = node_b.drain_all_gc_report(16).await;
  assert_eq!(rep_ok.task_cnt, 1);
  assert!(!has_chunk(&cluster, &codec, snap_ver));
  assert!(has_chunk(&cluster, &codec, over_ver));
  assert!(has_chunk(&cluster, &codec, adj_ver));

  // Replica 2 triggers slow PSYNC when barrier renewal fails: server must abort
  // the stream cleanly instead of streaming after failing to renew.
  renew_cnt.set(0);
  fail_renew.set(true);
  let mut rep2 = connect_and_send_psync(addr).await;
  for _ in 0..4 {
    yield_now().await;
  }
  sleep(Duration::from_millis(850)).await;
  tcp_send(&mut client_io, &encode_str(&["SET", "poke", "1"]))
    .await
    .expect("poke write");
  let _ = recv_frame(&mut client_io, &mut client_buf).await;
  pump_cdc(&mut pipeline, &tap).await;

  let mut rep2_buf = Vec::new();
  let aborted = timeout(
    Duration::from_secs(5),
    consume_eof_snapshot(&mut rep2, &mut rep2_buf),
  )
  .await
  .expect("replica 2 abort timeout");
  assert!(
    aborted.is_err(),
    "snapshot stream must abort when barrier renewal fails"
  );

  stop.trigger();
}
