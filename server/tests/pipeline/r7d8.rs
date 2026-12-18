//! Regression and acceptance tests for `r7d8`.

use core::cell::Cell;
use std::{
  io,
  net::{Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_base::{
  AuthCredential, EngineKind, KeyspaceId, OrgId, RoleId, RoleScope, TimeoutCeiling, Tso,
  tso_physical_ms,
};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_kv::{
  GetReq, KeyspaceCodec, KvClient, KvResult, MutOp,
  rpc::{CommitReq, CommitResp, KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, ValueLi};
use anydb_net::{CoreCfg, CoreServer, ListenerCfg, NetListener, Shutdown};
use anydb_org::{EnabledEngineSet, EngineAllocation, OrgMeta, OrgRole, OrgSnapshot, TiKvOrgStore};
use anydb_valkey_proto::{Error as RespError, RespDecoder, RespFrame, RespVersion};
use anydb_valkey_search::{RowScope, SEARCH_META_VERSION, ValkeySearchKey};
use anydb_valkey_server::{NoopWake, ValkeyAuth, ValkeyBackend, ValkeyServer, ValkeySession};
use anydb_valkey_store::{
  PUBSUB_RETENTION_MS, PhysDb, STRING_CHUNK_BYTES, ValkeyKeyspace, pubsub_key,
};
use hio::{buf::AsyncReadRent, current_net_core, spawn_local, tcp::TcpStream};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use hipstr::LocalHipStr;

use crate::support::{
  batch::{Metric, counting_server, counting_server_with_cluster, read_reply, spawn_server},
  block_on,
  cluster::{attach, new_cluster, org_store},
  command::{encode_str, text},
  peer::send,
  proxy::{KvClientHook, ProxyKvClient},
  snapshot::{MockServer, ORG, auth_default_nopass, mock_server, seeded_auth},
};

#[derive(Default)]
struct TraceState {
  schema_gen_reads: Cell<u64>,
  shared_lock_writes: Cell<u64>,
  prewrite_calls: Cell<u64>,
  commit_calls: Cell<u64>,
  non_one_pc_writes: Cell<u64>,
}

#[derive(Clone)]
struct SchemaTraceHook {
  schema_gen_physical: Vec<u8>,
  state: Rc<TraceState>,
}

type SchemaTraceClient = ProxyKvClient<SchemaTraceHook>;

impl KvClientHook for SchemaTraceHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self
      .state
      .prewrite_calls
      .set(self.state.prewrite_calls.get().saturating_add(1));
    if !req.try_one_pc {
      self
        .state
        .non_one_pc_writes
        .set(self.state.non_one_pc_writes.get().saturating_add(1));
    }
    let shared_locks = req
      .mutation_li
      .iter()
      .filter(|entry| entry.op == MutOp::SharedLock)
      .count() as u64;
    if shared_locks > 0 {
      self.state.shared_lock_writes.set(
        self
          .state
          .shared_lock_writes
          .get()
          .saturating_add(shared_locks),
      );
    }
    inner.prewrite(req).await
  }

  async fn on_commit(&self, inner: &MockTiKvClient, req: CommitReq) -> KvResult<CommitResp> {
    self
      .state
      .commit_calls
      .set(self.state.commit_calls.get().saturating_add(1));
    inner.commit(req).await
  }

  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    let hits = req
      .key_li
      .iter()
      .filter(|key| **key == self.schema_gen_physical)
      .count() as u64;
    if hits > 0 {
      self
        .state
        .schema_gen_reads
        .set(self.state.schema_gen_reads.get().saturating_add(hits));
    }
    inner.get(req).await
  }
}

fn new_schema_trace_client(
  inner: MockTiKvClient,
  schema_gen_physical: Vec<u8>,
  state: Rc<TraceState>,
) -> SchemaTraceClient {
  ProxyKvClient::new(
    inner,
    SchemaTraceHook {
      schema_gen_physical,
      state,
    },
  )
}

async fn exec_str<B: KvClient + 'static>(
  server: &ValkeyServer<B, NoopWake, MockCluster>,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> Vec<u8> {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  out.as_slice().to_vec()
}

async fn read_resp_frame(io: &mut TcpStream, buf: &mut Vec<u8>) -> io::Result<Vec<u8>> {
  loop {
    let (decoded, pos) = {
      let mut decoder = RespDecoder::new(buf);
      let decoded = decoder.next_frame();
      (decoded, decoder.position())
    };
    match decoded {
      Ok(Some(_)) => {
        let raw = buf[..pos].to_vec();
        buf.drain(..pos);
        return Ok(raw);
      }
      Ok(None) | Err(RespError::Incomplete) => {}
      Err(err) => return Err(io::Error::new(io::ErrorKind::InvalidData, err.to_string())),
    }
    let (res, chunk) = io.read(vec![0_u8; 8192]).await;
    let cnt = res?;
    if cnt == 0 {
      return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
    }
    buf.extend_from_slice(&chunk[..cnt]);
  }
}

fn spawn_local_mock(server: MockServer) -> io::Result<(SocketAddr, Shutdown)> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )
  .map_err(io::Error::other)?;
  let addr = listener.tcp_addr().map_err(io::Error::other)?;
  let stop = Shutdown::new();
  let hook = server.hook();
  let core = CoreServer::build(listener, server, hook, CoreCfg::default(), stop.clone())
    .map_err(io::Error::other)?;
  spawn_local(async move {
    let _ = core.run().await;
  });
  Ok((addr, stop))
}

#[test]
fn pure_pubsub_org_is_discovered_and_reclaimed_with_early_stop() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let pure_org = OrgId::new(88);
  let old_ms = tso_physical_ms(cluster.tso_one());
  cluster.advance_physical_ms(PUBSUB_RETENTION_MS + 5_000);
  let fresh_ms = old_ms.saturating_add(PUBSUB_RETENTION_MS + 10_000);

  let mut write_li = Vec::new();
  let mut expired_keys = Vec::new();
  for seq in 0..3_u64 {
    let ts_seq = Tso::compose(old_ms, seq).expect("old ts").get();
    let logical = pubsub_key(pure_org, false, b"chan", ts_seq);
    let packed = keyspace.pack(&logical);
    expired_keys.push(packed.clone());
    write_li.push((packed, Some(b"old".to_vec())));
  }
  let mut fresh_keys = Vec::new();
  for seq in 0..500_u64 {
    let ts_seq = Tso::compose(fresh_ms, seq).expect("fresh ts").get();
    let logical = pubsub_key(pure_org, false, b"chan", ts_seq);
    let packed = keyspace.pack(&logical);
    fresh_keys.push(packed.clone());
    write_li.push((packed, Some(b"fresh".to_vec())));
  }
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, commit_ts, commit_ts, 0);

  let metric = Rc::new(Metric::default());
  let server = counting_server_with_cluster(cluster.clone(), Rc::clone(&metric));
  let scan_before = cluster.scan_call_cnt();
  let (failed, next_ready_in) = block_on(server.drain_all_gc_ready(16));
  let scan_delta = cluster.scan_call_cnt() - scan_before;
  assert_eq!(failed, 0);
  assert_eq!(next_ready_in, None);
  assert!(
    scan_delta <= 12,
    "expected bounded early-stop pubsub scans across 500 fresh rows, saw {scan_delta}"
  );

  let check_ts = cluster.tso_one();
  for key in &expired_keys {
    assert!(cluster.get_value(key, check_ts).is_none());
  }
  for key in &fresh_keys {
    assert!(cluster.get_value(key, check_ts).is_some());
  }
  let _ = Duration::ZERO;
}

#[test]
fn zero_index_db_set_hset_del_stays_one_pc_without_schema_gen_read() {
  let cluster = MockCluster::new();
  let raw_id = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF)).expect("ks");
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
  let codec = KeyspaceCodec::new(keyspace_id, "valkey");
  let org_id = OrgId::new(708);

  let search_keyspace = ValkeySearchKey::new(
    keyspace.clone(),
    RowScope::new(org_id, PhysDb::identity(0), SEARCH_META_VERSION),
  );
  let schema_gen_physical = search_keyspace.schema_gen_key();
  let state = Rc::new(TraceState::default());
  let client = new_schema_trace_client(
    MockTiKvClient::new(cluster.clone(), codec),
    schema_gen_physical,
    Rc::clone(&state),
  );

  let auth = ValkeyAuth::with_tikv_node(8, TiKvOrgStore::new(client.clone()), 1, 0)
    .expect("auth plane")
    .with_default_org(ORG.to_owned());
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  auth
    .install_snapshot(OrgSnapshot {
      meta: OrgMeta {
        org_id,
        name: LocalHipStr::from(ORG.to_owned()),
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
        name: LocalHipStr::from("default"),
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

  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace,
    STRING_CHUNK_BYTES,
    cluster,
  ));
  let server = ValkeyServer::with_backend(Rc::new(auth), backend);
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  assert_eq!(
    block_on(exec_str(
      &server,
      &mut session,
      &["AUTH", "default@acme", ""]
    )),
    b"+OK\r\n"
  );

  // First hash write warms the cached zero-index state for DB 0.
  assert_eq!(
    block_on(exec_str(
      &server,
      &mut session,
      &["HSET", "warm_h", "f", "0"]
    )),
    b":1\r\n"
  );
  assert_eq!(
    state.schema_gen_reads.get(),
    1,
    "cold hash write must observe schema_gen_key once"
  );

  state.schema_gen_reads.set(0);
  state.shared_lock_writes.set(0);
  state.prewrite_calls.set(0);
  state.commit_calls.set(0);
  state.non_one_pc_writes.set(0);

  assert_eq!(
    block_on(exec_str(&server, &mut session, &["SET", "k1", "v1"])),
    b"+OK\r\n"
  );
  assert_eq!(
    block_on(exec_str(&server, &mut session, &["HSET", "h1", "f1", "v1"])),
    b":1\r\n"
  );
  assert_eq!(
    block_on(exec_str(&server, &mut session, &["DEL", "k1"])),
    b":1\r\n"
  );
  assert_eq!(
    block_on(exec_str(&server, &mut session, &["DEL", "h1"])),
    b":1\r\n"
  );

  assert_eq!(
    state.schema_gen_reads.get(),
    0,
    "zero-index DB must not read schema_gen_key after learning empty state"
  );
  assert_eq!(
    state.shared_lock_writes.get(),
    0,
    "zero-index DB must not emit MutOp::SharedLock"
  );
  assert_eq!(state.prewrite_calls.get(), 4);
  assert_eq!(state.commit_calls.get(), 0);
  assert_eq!(state.non_one_pc_writes.get(), 0);
}

#[hio::test]
async fn sixty_four_pipelined_missing_gets_issue_one_get_rpc() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  {
    let mut io = TcpStream::connect(current_net_core(), handle.addr)
      .await
      .expect("connect");
    let mut buf = Vec::new();
    send(&mut io, &encode_str(&["AUTH", "alice@acme", "secret"]))
      .await
      .expect("auth");
    assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");

    // Warm database directory metadata before measuring the 64-key pipeline miss.
    send(&mut io, &encode_str(&["SET", "warm", "1"]))
      .await
      .expect("warm set");
    assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");

    metric.reset();
    let mut pipeline = Vec::new();
    let key_li: Vec<String> = (0..64).map(|idx| format!("miss:{idx}")).collect();
    for key in &key_li {
      pipeline.extend_from_slice(&encode_str(&["GET", key]));
    }
    send(&mut io, &pipeline).await.expect("pipeline");

    for _ in 0..64 {
      let raw = read_reply(&mut io, &mut buf).await;
      assert_eq!(raw, b"$-1\r\n");
    }
    assert_eq!(metric.get_call.get(), 1);
    assert_eq!(metric.max_batch.get(), 64);
  }
  handle.stop.trigger();
}

#[hio::test]
async fn pipeline_monitor_skips_aborted_writes_on_conflict() {
  let cluster = new_cluster();
  let auth = seeded_auth(8, org_store(&cluster, "valkey"), "acme", None, 1, 0);
  let server = attach(&cluster, Rc::new(auth), "valkey");
  let (addr, stop) = spawn_local_mock(server).expect("mock server");
  {
    let mut watcher = TcpStream::connect(current_net_core(), addr)
      .await
      .expect("watcher connect");
    let mut watcher_buf = Vec::new();
    send(&mut watcher, &encode_str(&["MONITOR"]))
      .await
      .expect("monitor");
    assert_eq!(
      read_resp_frame(&mut watcher, &mut watcher_buf)
        .await
        .expect("monitor ok"),
      b"+OK\r\n"
    );

    let mut writer = TcpStream::connect(current_net_core(), addr)
      .await
      .expect("writer connect");
    let mut writer_buf = Vec::new();

    cluster.inject_prewrite_conflict();
    let mut pipeline = encode_str(&["SET", "mon:k1", "v1"]);
    pipeline.extend_from_slice(&encode_str(&["SET", "mon:k2", "v2"]));
    pipeline.extend_from_slice(&encode_str(&["SET", "mon:k3", "v3"]));
    send(&mut writer, &pipeline).await.expect("pipeline");

    let mut ok_cnt = 0usize;
    for idx in 0..3 {
      let reply = read_resp_frame(&mut writer, &mut writer_buf)
        .await
        .expect("reply");
      if reply == b"+OK\r\n" {
        ok_cnt = ok_cnt.saturating_add(1);
      } else {
        assert!(idx < 2 || !reply.starts_with(b"+OK"));
      }
    }

    send(&mut writer, &encode_str(&["SET", "mon:done", "1"]))
      .await
      .expect("done");
    assert_eq!(
      read_resp_frame(&mut writer, &mut writer_buf)
        .await
        .expect("done ok"),
      b"+OK\r\n"
    );

    let mut lines = Vec::new();
    loop {
      let line = text(
        &read_resp_frame(&mut watcher, &mut watcher_buf)
          .await
          .expect("monitor line"),
      );
      if line.contains("mon:done") {
        break;
      }
      lines.push(line);
    }
    let mon_k_cnt = lines.iter().filter(|line| line.contains("mon:k")).count();
    assert_eq!(
      mon_k_cnt, ok_cnt,
      "MONITOR emitted rolled-back or duplicate entries: {lines:?}"
    );
  }
  stop.trigger();
}

async fn exec_cmd_bytes<B: KvClient + 'static>(
  server: &ValkeyServer<B, NoopWake, MockCluster>,
  session: &mut ValkeySession,
  arg_li: &[&[u8]],
) -> Vec<u8> {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.to_vec()).collect();
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  out.as_slice().to_vec()
}

#[hio::test]
async fn cross_instance_and_cdc_ft_create_after_zero_index_warmup() {
  let cluster = new_cluster();
  let server_a = attach(&cluster, Rc::new(auth_default_nopass()), "valkey");
  let server_b = attach(&cluster, Rc::new(auth_default_nopass()), "valkey");
  let mut sess_a = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  let mut sess_b = ValkeySession::new(RespVersion::Resp2, 2, [8; 16], 0);
  assert_eq!(
    exec_str(&server_a, &mut sess_a, &["AUTH", "default@acme", ""]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    exec_str(&server_b, &mut sess_b, &["AUTH", "default@acme", ""]).await,
    b"+OK\r\n"
  );

  // Node A warms its zero-index cache.
  assert_eq!(
    exec_str(&server_a, &mut sess_a, &["HSET", "warm", "f", "0"]).await,
    b":1\r\n"
  );

  // Node B creates an index after Node A already cached empty.
  assert_eq!(
    exec_str(
      &server_b,
      &mut sess_b,
      &[
        "FT.CREATE",
        "idx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "doc:",
        "SCHEMA",
        "title",
        "TEXT",
      ],
    )
    .await,
    b"+OK\r\n"
  );

  // Node A writes a matching Hash and must observe the new index without manual clear.
  assert_eq!(
    exec_str(
      &server_a,
      &mut sess_a,
      &["HSET", "doc:1", "title", "crossnode"]
    )
    .await,
    b":1\r\n"
  );
  let search_out =
    text(&exec_str(&server_a, &mut sess_a, &["FT.SEARCH", "idx", "crossnode"]).await);
  assert!(
    search_out.starts_with("*3\r\n:1\r\n"),
    "Node A missed cross-instance index after zero-index warm-up: {search_out:?}"
  );

  // Verify CDC delivery of `schema_gen_key` invalidates cached search engines even
  // when triggered explicitly via `ValkeyCdcHandle::apply_cdc_change`.
  let cdc = server_a.cdc_handle();
  let codec = cluster.codec("valkey").expect("valkey codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let schema_key = ValkeySearchKey::new(
    keyspace,
    RowScope::new(OrgId::new(1), PhysDb::identity(0), SEARCH_META_VERSION),
  )
  .schema_gen_key();
  let change = CdcChange {
    op: ChangeOp::Put,
    key: schema_key,
    value: Some(1_u64.to_be_bytes().to_vec()),
    old_value: None,
    start_ts: Tso::new(10),
    commit_ts: Tso::new(11),
    origin: CdcOrigin::Local,
  };
  assert_eq!(cdc.apply_cdc_change(&change).expect("cdc apply"), 1);
}

#[hio::test]
async fn restore_replace_and_lazy_expired_overwrite_drop_stale_hash_fields_from_search() {
  let cluster = new_cluster();
  let server = attach(&cluster, Rc::new(auth_default_nopass()), "valkey");
  let mut sess = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  assert_eq!(
    exec_str(&server, &mut sess, &["AUTH", "default@acme", ""]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    exec_str(
      &server,
      &mut sess,
      &[
        "FT.CREATE",
        "idx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "rh:",
        "SCHEMA",
        "title",
        "TEXT",
        "extra",
        "TEXT",
      ],
    )
    .await,
    b"+OK\r\n"
  );

  // Seed external Hash `rh:1` (> 64 KiB inline limit) with `title=alpha` and `extra=beta`.
  let pad = "p".repeat(5_000);
  let mut h1_args: Vec<&str> = vec!["HSET", "rh:1", "title", "alpha", "extra", "beta"];
  let pad_names: Vec<String> = (0..16).map(|i| format!("pad{i:02}")).collect();
  for name in &pad_names {
    h1_args.push(name);
    h1_args.push(&pad);
  }
  assert!(
    exec_str(&server, &mut sess, &h1_args)
      .await
      .starts_with(b":")
  );
  assert!(
    text(&exec_str(&server, &mut sess, &["FT.SEARCH", "idx", "@title:alpha"]).await)
      .starts_with("*3\r\n:1\r\n")
  );

  // Seed external Hash `tmp:rh2` (outside `rh:` prefix) with `extra=gamma` and NO `title`, dump it, then RESTORE REPLACE onto `rh:1`.
  let mut h2_args: Vec<&str> = vec!["HSET", "tmp:rh2", "extra", "gamma"];
  for name in &pad_names {
    h2_args.push(name);
    h2_args.push(&pad);
  }
  assert!(
    exec_str(&server, &mut sess, &h2_args)
      .await
      .starts_with(b":")
  );
  let dump_raw = exec_str(&server, &mut sess, &["DUMP", "tmp:rh2"]).await;
  let dump_bytes = match RespDecoder::new(&dump_raw)
    .next_frame()
    .expect("frame")
    .expect("dump")
  {
    RespFrame::Bulk(Some(bytes)) => bytes.to_vec(),
    other => panic!("unexpected DUMP reply: {other:?}"),
  };
  let restore_out = exec_cmd_bytes(
    &server,
    &mut sess,
    &[b"RESTORE", b"rh:1", b"0", &dump_bytes, b"REPLACE"],
  )
  .await;
  assert_eq!(restore_out, b"+OK\r\n");

  let stale_alpha =
    text(&exec_str(&server, &mut sess, &["FT.SEARCH", "idx", "@title:alpha"]).await);
  assert_eq!(
    stale_alpha, "*1\r\n:0\r\n",
    "RESTORE REPLACE left stale indexed field: {stale_alpha:?}"
  );
  let live_gamma = text(&exec_str(&server, &mut sess, &["FT.SEARCH", "idx", "@extra:gamma"]).await);
  assert!(live_gamma.starts_with("*3\r\n:1\r\n"), "{live_gamma:?}");

  // Also test lazy-expired overwrite on external Hash `rh:1`: expire, advance time, overwrite without `gamma`.
  assert_eq!(
    exec_str(&server, &mut sess, &["PEXPIRE", "rh:1", "10"]).await,
    b":1\r\n"
  );
  cluster.advance_physical_ms(50);
  let mut fresh_args: Vec<&str> = vec!["HSET", "rh:1", "extra", "freshval"];
  for name in &pad_names {
    fresh_args.push(name);
    fresh_args.push(&pad);
  }
  assert!(
    exec_str(&server, &mut sess, &fresh_args)
      .await
      .starts_with(b":")
  );
  assert_eq!(
    text(&exec_str(&server, &mut sess, &["FT.SEARCH", "idx", "@extra:gamma"]).await),
    "*1\r\n:0\r\n",
    "lazy-expired external hash overwrite left stale indexed field"
  );
  assert!(
    text(&exec_str(&server, &mut sess, &["FT.SEARCH", "idx", "@extra:freshval"]).await)
      .starts_with("*3\r\n:1\r\n")
  );
}

#[hio::test]
async fn non_search_single_command_overwrite_flushes_vector_expire_hook() {
  let server = mock_server();
  let mut sess = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  assert_eq!(
    exec_str(&server, &mut sess, &["AUTH", "default@acme", ""]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    exec_str(
      &server,
      &mut sess,
      &[
        "FT.CREATE",
        "vidx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "vh:",
        "SCHEMA",
        "vec",
        "VECTOR",
        "HNSW",
        "6",
        "TYPE",
        "FLOAT32",
        "DIM",
        "2",
        "DISTANCE_METRIC",
        "L2",
      ],
    )
    .await,
    b"+OK\r\n"
  );

  let mut blob = Vec::with_capacity(8);
  for val in [1.0_f32, 2.0] {
    blob.extend_from_slice(&val.to_le_bytes());
  }
  assert_eq!(
    exec_cmd_bytes(&server, &mut sess, &[b"HSET", b"vh:1", b"vec", &blob]).await,
    b":1\r\n"
  );
  let hit = exec_cmd_bytes(
    &server,
    &mut sess,
    &[
      b"FT.SEARCH",
      b"vidx",
      b"*=>[KNN 1 @vec $blob AS score]",
      b"PARAMS",
      b"2",
      b"blob",
      &blob,
    ],
  )
  .await;
  assert!(
    text(&hit).starts_with("*3\r\n:1\r\n"),
    "expected initial KNN hit: {}",
    text(&hit)
  );

  // Overwrite with single non-Search command (`SET`, which uses `NoHook` + `expire_hook`).
  assert_eq!(
    exec_str(&server, &mut sess, &["SET", "vh:1", "plain_string"]).await,
    b"+OK\r\n"
  );
  let after = exec_cmd_bytes(
    &server,
    &mut sess,
    &[
      b"FT.SEARCH",
      b"vidx",
      b"*=>[KNN 1 @vec $blob AS score]",
      b"PARAMS",
      b"2",
      b"blob",
      &blob,
    ],
  )
  .await;
  assert_eq!(
    text(&after),
    "*1\r\n:0\r\n",
    "non-Search overwrite dropped post-commit vector expire_hook flush: {}",
    text(&after)
  );
}

#[hio::test]
async fn multi_exec_zadd_plus_zremrangebyrank_rewrite_uses_txn_view() {
  let server = mock_server();
  let mut sess = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  assert_eq!(
    exec_str(&server, &mut sess, &["AUTH", "default@acme", ""]).await,
    b"+OK\r\n"
  );

  let mut args: Vec<String> = vec!["ZADD".into(), "z:trim".into()];
  for i in 0..2_048 {
    args.push(i.to_string());
    args.push(format!("m{i:04}"));
  }
  let arg_refs: Vec<&str> = args.iter().map(String::as_str).collect();
  assert_eq!(exec_str(&server, &mut sess, &arg_refs).await, b":2048\r\n");

  assert_eq!(exec_str(&server, &mut sess, &["MULTI"]).await, b"+OK\r\n");
  assert_eq!(
    exec_str(&server, &mut sess, &["ZADD", "z:trim", "99999", "new_top"]).await,
    b"+QUEUED\r\n"
  );
  // Drops 1,025 items (>= 1,024 and >= half of 2,049), triggering `zset_trim_rewrite`
  // inside the open MULTI txn that also staged `new_top`.
  assert_eq!(
    exec_str(
      &server,
      &mut sess,
      &["ZREMRANGEBYRANK", "z:trim", "0", "1024"],
    )
    .await,
    b"+QUEUED\r\n"
  );
  let exec_out = text(&exec_str(&server, &mut sess, &["EXEC"]).await);
  assert_eq!(
    exec_out, "*2\r\n:1\r\n:1025\r\n",
    "EXEC failed: {exec_out:?}"
  );
  assert_eq!(
    exec_str(&server, &mut sess, &["ZCARD", "z:trim"]).await,
    b":1024\r\n"
  );
  assert_eq!(
    exec_str(&server, &mut sess, &["ZSCORE", "z:trim", "new_top"]).await,
    b"$5\r\n99999\r\n"
  );
}

#[test]
fn mset_over_indexed_hash_keys_reads_schema_gen_once() {
  let cluster = MockCluster::new();
  let raw_id = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw_id.min(0x00FF_FFFF)).expect("ks");
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
  let codec = KeyspaceCodec::new(keyspace_id, "valkey");
  let org_id = OrgId::new(708);

  let search_keyspace = ValkeySearchKey::new(
    keyspace.clone(),
    RowScope::new(org_id, PhysDb::identity(0), SEARCH_META_VERSION),
  );
  let schema_gen_logical = search_keyspace.schema_gen_key();
  let state = Rc::new(TraceState::default());
  let client = new_schema_trace_client(
    MockTiKvClient::new(cluster.clone(), codec),
    schema_gen_logical,
    Rc::clone(&state),
  );

  let auth = ValkeyAuth::with_tikv_node(8, TiKvOrgStore::new(client.clone()), 1, 0)
    .expect("auth plane")
    .with_default_org(ORG.to_owned());
  let mut enabled = EnabledEngineSet::NONE;
  enabled.insert(EngineKind::Valkey);
  auth
    .install_snapshot(OrgSnapshot {
      meta: OrgMeta {
        org_id,
        name: LocalHipStr::from(ORG.to_owned()),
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
        name: LocalHipStr::from("default"),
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

  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace,
    STRING_CHUNK_BYTES,
    cluster,
  ));
  let server = ValkeyServer::with_backend(Rc::new(auth), backend);
  let mut sess = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  assert_eq!(
    block_on(exec_str(&server, &mut sess, &["AUTH", "default@acme", ""])),
    b"+OK\r\n"
  );
  assert_eq!(
    block_on(exec_str(
      &server,
      &mut sess,
      &[
        "FT.CREATE",
        "midx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "mh:",
        "SCHEMA",
        "title",
        "TEXT",
      ],
    )),
    b"+OK\r\n"
  );
  for i in 0..4 {
    let key = format!("mh:{i}");
    assert_eq!(
      block_on(exec_str(
        &server,
        &mut sess,
        &["HSET", &key, "title", "doc"]
      )),
      b":1\r\n"
    );
  }

  state.schema_gen_reads.set(0);
  assert_eq!(
    block_on(exec_str(
      &server,
      &mut sess,
      &[
        "MSET", "mh:0", "v0", "mh:1", "v1", "mh:2", "v2", "mh:3", "v3",
      ],
    )),
    b"+OK\r\n"
  );
  assert_eq!(
    state.schema_gen_reads.get(),
    1,
    "MSET over 4 indexed Hash keys must read schema_gen_key exactly once"
  );
  assert_eq!(
    block_on(exec_str(&server, &mut sess, &["FT.SEARCH", "midx", "*"])),
    b"*1\r\n:0\r\n"
  );
}
