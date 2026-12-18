//! Runtime error and commit-time CPU budget semantics of `MULTI`/`EXEC`.

use core::{cell::Cell, num::NonZeroU32};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TSO_LOGICAL_BIT};
use anydb_kv::{KvClient, KvResult};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  NoopWake, SessionControl, ValkeyAuth, ValkeyBackend, ValkeyOrgStore, ValkeyServer, ValkeySession,
};
use anydb_valkey_store::{Error as StoreError, GC_GRACE_MS, STRING_CHUNK_BYTES, ValkeyKeyspace};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  cluster,
  command::{run_ok, run_str, session_write_ts, text},
  proxy::{KvClientHook, ProxyKvClient},
  snapshot::{MockServer, ORG, ORG_ID, auth_default_nopass, nopass_snapshot},
};

type LeaseClient = ProxyKvClient<LeaseHook>;
type LeaseServer = ValkeyServer<LeaseClient, NoopWake, MockCluster>;

fn lease_tso() -> u64 {
  GC_GRACE_MS << TSO_LOGICAL_BIT
}

#[derive(Default)]
struct LeaseState {
  call_cnt: Cell<u64>,
  stale_from: Cell<u64>,
  stale_to: Cell<u64>,
  armed: Cell<bool>,
}

impl LeaseState {
  fn arm_stale_range(&self, from: u64, to: u64) {
    self.call_cnt.set(0);
    self.stale_from.set(from);
    self.stale_to.set(to);
    self.armed.set(true);
  }

  fn disarm(&self) {
    self.armed.set(false);
  }
}

#[derive(Clone)]
struct LeaseHook {
  state: Rc<LeaseState>,
}

impl KvClientHook for LeaseHook {
  async fn on_tso(&self, inner: &MockTiKvClient) -> KvResult<u64> {
    let ts = inner.tso().await?;
    if !self.state.armed.get() {
      return Ok(ts);
    }
    let call = self.state.call_cnt.get().saturating_add(1);
    self.state.call_cnt.set(call);
    if call >= self.state.stale_from.get() && call <= self.state.stale_to.get() {
      return Ok(ts.saturating_sub(lease_tso() * 2));
    }
    Ok(ts)
  }
}

fn new_lease_client(inner: MockTiKvClient, state: Rc<LeaseState>) -> LeaseClient {
  ProxyKvClient::new(inner, LeaseHook { state })
}

fn lease_server() -> (LeaseServer, Rc<LeaseState>, MockCluster) {
  let cluster = cluster::new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let state = Rc::new(LeaseState::default());
  let client = new_lease_client(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    Rc::clone(&state),
  );
  let auth_client = new_lease_client(
    MockTiKvClient::new(cluster.clone(), codec),
    Rc::new(LeaseState::default()),
  );
  let auth = ValkeyAuth::with_tikv_node(8, ValkeyOrgStore::new(auth_client), 1, 0)
    .expect("auth plane")
    .with_default_org(ORG);
  auth.install_snapshot(nopass_snapshot()).expect("snapshot");
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace,
    STRING_CHUNK_BYTES,
    cluster.clone(),
  ));
  let server = ValkeyServer::with_backend(Rc::new(auth), backend);
  (server, state, cluster)
}

async fn run_lease(
  server: &LeaseServer,
  session: &mut ValkeySession,
  arg_li: &[&[u8]],
) -> anydb_valkey_server::Result<(Vec<u8>, SessionControl)> {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.to_vec()).collect();
  let control = server
    .execute(session, &owned, &mut out, &source.token())
    .await?;
  Ok((out.as_slice().to_vec(), control))
}

async fn lease_login(server: &LeaseServer) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  let (reply, _) = run_lease(server, &mut session, &[b"AUTH", b"default@acme", b""])
    .await
    .expect("auth");
  assert_eq!(reply, b"+OK\r\n");
  session
}

fn shared_server(cluster: &MockCluster) -> MockServer {
  cluster::attach(cluster, Rc::new(auth_default_nopass()), "valkey")
}

async fn login_session(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [9; 16], 0);
  assert_eq!(
    run_str(server, &mut session, &["AUTH", "default@acme", ""])
      .await
      .0,
    b"+OK\r\n"
  );
  session
}

#[hio::test]
async fn multi_exec_runtime_argument_errors_match_valkey() {
  let cluster = cluster::new_cluster();
  let server = shared_server(&cluster);
  let mut session = login_session(&server, 1).await;

  // A command that passes the queue-time arity gate but fails runtime
  // argument parsing keeps its error element and lets the batch commit.
  run_ok(&server, &mut session, &["MULTI"]).await;
  assert_eq!(
    run_str(&server, &mut session, &["SET", "arg:a", "1"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["INCRBY", "arg:k", "not_int"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["SET", "arg:b", "2"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["EXEC"]).await.0,
    b"*3\r\n+OK\r\n-ERR value is not an integer or out of range\r\n+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["GET", "arg:a"]).await.0,
    b"$1\r\n1\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["GET", "arg:b"]).await.0,
    b"$1\r\n2\r\n"
  );

  // A core command whose argument parsing fails is queued too: Valkey only
  // marks the transaction dirty for queue-time validation failures such as an
  // unknown command or a declared arity mismatch.
  run_ok(&server, &mut session, &["MULTI"]).await;
  assert_eq!(
    run_str(&server, &mut session, &["SELECT", "not_int"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["SET", "arg:c", "3"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["EXEC"]).await.0,
    b"*2\r\n-ERR value is not an integer or out of range\r\n+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["GET", "arg:c"]).await.0,
    b"$1\r\n3\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["PING"]).await.0,
    b"+PONG\r\n"
  );

  // Queue-time validation failures still abort the whole transaction.
  run_ok(&server, &mut session, &["MULTI"]).await;
  run_ok(&server, &mut session, &["NOSUCHCOMMAND"]).await;
  assert_eq!(
    run_str(&server, &mut session, &["EXEC"]).await.0,
    b"-EXECABORT Transaction discarded because of previous errors.\r\n"
  );

  run_ok(&server, &mut session, &["MULTI"]).await;
  run_ok(&server, &mut session, &["GET"]).await;
  assert_eq!(
    run_str(&server, &mut session, &["EXEC"]).await.0,
    b"-EXECABORT Transaction discarded because of previous errors.\r\n"
  );
}

#[hio::test]
async fn multi_exec_storage_wrongtype_aborts_whole_batch() {
  let cluster = cluster::new_cluster();
  let server = shared_server(&cluster);
  let mut session = login_session(&server, 2).await;
  run_ok(&server, &mut session, &["HSET", "hash:k", "f", "v"]).await;

  run_ok(&server, &mut session, &["MULTI"]).await;
  assert_eq!(
    run_str(&server, &mut session, &["SET", "rollback:a", "1"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["INCR", "hash:k"]).await.0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["SET", "rollback:b", "2"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  // A write command that takes the shared transaction and fails with a
  // storage error drops it, so the batch rolls back atomically.
  assert_eq!(
    run_str(&server, &mut session, &["EXEC"]).await.0,
    b"-EXECABORT Transaction discarded because of previous errors.\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["EXISTS", "rollback:a"])
      .await
      .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["EXISTS", "rollback:b"])
      .await
      .0,
    b":0\r\n"
  );
  assert_eq!(
    run_str(&server, &mut session, &["PING"]).await.0,
    b"+PONG\r\n"
  );
}

#[hio::test]
async fn multi_exec_commit_cpu_limit_rolls_back_and_keeps_connection() {
  let cluster = cluster::new_cluster();
  let server = shared_server(&cluster);
  let mut session = login_session(&server, 3).await;
  let mut hit_commit = false;
  for limit_ms in [1_u32, 2, 4] {
    for watch_cnt in [1_usize, 2, 4, 8, 16, 32, 64, 128, 256, 512, 768] {
      let prefix = format!("cpu:{limit_ms}:{watch_cnt}");
      let watch_key_li: Vec<String> = (0..watch_cnt)
        .map(|idx| format!("{prefix}:w{idx}"))
        .collect();
      let mut watch_arg_li: Vec<&str> = Vec::with_capacity(watch_cnt + 1);
      watch_arg_li.push("WATCH");
      watch_arg_li.extend(watch_key_li.iter().map(String::as_str));
      assert_eq!(
        run_str(&server, &mut session, &watch_arg_li).await.0,
        b"+OK\r\n"
      );
      assert_eq!(
        run_str(&server, &mut session, &["MULTI"]).await.0,
        b"+OK\r\n"
      );
      let data_key = format!("{prefix}:data");
      assert_eq!(
        run_str(&server, &mut session, &["SET", &data_key, "v"])
          .await
          .0,
        b"+QUEUED\r\n"
      );
      server
        .cpu_policy()
        .set_default(NonZeroU32::new(limit_ms).unwrap());
      let (reply, control) = run_str(&server, &mut session, &["EXEC"]).await;
      server
        .cpu_policy()
        .set_default(NonZeroU32::new(1_000).unwrap());
      assert_eq!(control, SessionControl::Continue);
      let reply_text = text(&reply);
      if reply == b"-ERR CPU time limit exceeded\r\n" {
        // The commit boundary rejected the batch after every queued command
        // had already succeeded during replay.
        hit_commit = true;
        assert_eq!(
          run_str(&server, &mut session, &["GET", &data_key]).await.0,
          b"$-1\r\n",
          "commit-time CPU limit must leave zero partial writes: {reply_text}"
        );
        assert_eq!(
          run_str(&server, &mut session, &["PING"]).await.0,
          b"+PONG\r\n"
        );
        assert_eq!(
          run_str(&server, &mut session, &["EXEC"]).await.0,
          b"-ERR EXEC without MULTI\r\n"
        );
        break;
      }
      if reply_text.contains("CPU time limit exceeded") {
        // The replay or an individual command exhausted the budget first.
        assert_eq!(
          run_str(&server, &mut session, &["GET", &data_key]).await.0,
          b"$-1\r\n",
          "CPU-limited replay must leave zero partial writes: {reply_text}"
        );
        assert_eq!(
          run_str(&server, &mut session, &["PING"]).await.0,
          b"+PONG\r\n"
        );
        continue;
      }
      assert_eq!(reply, b"*1\r\n+OK\r\n", "{reply_text}");
      assert_eq!(
        run_str(&server, &mut session, &["GET", &data_key]).await.0,
        b"$1\r\nv\r\n"
      );
      // Leave the database clean before the next calibration attempt.
      run_ok(&server, &mut session, &["DEL", &data_key]).await;
    }
    if hit_commit {
      break;
    }
  }
  assert!(hit_commit, "failed to reach the commit-time CPU checkpoint");
}

#[hio::test]
async fn multi_exec_committed_lease_expiry_reports_once() {
  let (server, state, cluster) = lease_server();
  let mut session = lease_login(&server).await;
  let set = run_lease(&server, &mut session, &[b"SET", b"counter", b"1"])
    .await
    .expect("set");
  assert_eq!(set.0, b"+OK\r\n");
  let multi = run_lease(&server, &mut session, &[b"MULTI"])
    .await
    .expect("multi");
  assert_eq!(multi.0, b"+OK\r\n");
  let queued = run_lease(&server, &mut session, &[b"INCR", b"counter"])
    .await
    .expect("queue incr");
  assert_eq!(queued.0, b"+QUEUED\r\n");

  // Calibrate the TSO call position of the commit timestamp.
  state.arm_stale_range(1_000, 1_000);
  let calibration = run_lease(&server, &mut session, &[b"EXEC"])
    .await
    .expect("calibration exec");
  state.disarm();
  assert_eq!(calibration.0, b"*1\r\n:2\r\n");
  let tso_calls = state.call_cnt.get();
  assert!(tso_calls > 0);

  let multi = run_lease(&server, &mut session, &[b"MULTI"])
    .await
    .expect("multi");
  assert_eq!(multi.0, b"+OK\r\n");
  let queued = run_lease(&server, &mut session, &[b"INCR", b"counter"])
    .await
    .expect("queue incr");
  assert_eq!(queued.0, b"+QUEUED\r\n");
  let prewrites_before = cluster.prewrite_call_cnt();
  state.arm_stale_range(tso_calls, tso_calls);
  let result = run_lease(&server, &mut session, &[b"EXEC"]).await;
  state.disarm();
  let err = result.expect_err("committed lease expiry must surface as an error");
  assert!(
    matches!(
      err,
      anydb_valkey_server::Error::Store(StoreError::CommittedLeaseExpired)
    ),
    "unexpected error: {err:?}"
  );
  assert_eq!(
    cluster.prewrite_call_cnt(),
    prewrites_before + 1,
    "a committed EXEC must not be replayed after the lease error"
  );
  let get = run_lease(&server, &mut session, &[b"GET", b"counter"])
    .await
    .expect("get counter");
  assert_eq!(get.0, b"$1\r\n3\r\n");
  assert!(
    session_write_ts(&session, OrgId::new(ORG_ID), DatabaseId::new(0)) > 0,
    "committed lease expiry must still record the write timestamp"
  );
  let ping = run_lease(&server, &mut session, &[b"PING"])
    .await
    .expect("ping");
  assert_eq!(ping.0, b"+PONG\r\n");
}
