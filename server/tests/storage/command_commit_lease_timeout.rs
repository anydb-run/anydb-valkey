//! Committed writes past the database-map lease never replay or reclaim.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TSO_LOGICAL_BIT};
use anydb_kv::{KvClient, KvResult};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  NoopWake, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyOrgStore, ValkeyServer, ValkeySession,
};
use anydb_valkey_store::{GC_GRACE_MS, STRING_CHUNK_BYTES, ValkeyKeyspace};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  cluster::new_cluster,
  proxy::{KvClientHook, ProxyKvClient},
  snapshot::{ORG, ORG_ID, nopass_snapshot},
};

/// Server, stale-lease arming state, cluster and keyspace of one test.
type LeaseFixture = (
  ValkeyServer<LeaseClient, NoopWake, MockCluster>,
  Rc<LeaseState>,
  MockCluster,
  ValkeyKeyspace,
);

/// Lease window in complete TSO units.
fn lease_tso() -> u64 {
  GC_GRACE_MS << TSO_LOGICAL_BIT
}

/// Shared arming state of the stale-lease client wrapper.
#[derive(Default)]
struct LeaseState {
  armed: Cell<bool>,
  call_cnt: Cell<u64>,
  stale_from: Cell<u64>,
  stale_to: Cell<u64>,
}

impl LeaseState {
  /// Makes every TSO call from `stale_from` on return a past stamp.
  fn arm_stale_from(&self, stale_from: u64) {
    self.call_cnt.set(0);
    self.stale_from.set(stale_from);
    self.stale_to.set(u64::MAX);
    self.armed.set(true);
  }

  /// Makes only the TSO calls in `stale_from..=stale_to` return a past stamp.
  fn arm_stale_range(&self, stale_from: u64, stale_to: u64) {
    self.call_cnt.set(0);
    self.stale_from.set(stale_from);
    self.stale_to.set(stale_to);
    self.armed.set(true);
  }

  /// Restores normal timestamps.
  fn disarm(&self) {
    self.armed.set(false);
  }
}

/// Mock client that can report stale TSO stamps when armed.
#[derive(Clone)]
struct LeaseHook {
  state: Rc<LeaseState>,
}

type LeaseClient = ProxyKvClient<LeaseHook>;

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

fn text(raw: &[u8]) -> String {
  String::from_utf8_lossy(raw).into_owned()
}

async fn run_cmd<B: KvClient + 'static>(
  server: &ValkeyServer<B, NoopWake, MockCluster>,
  session: &mut ValkeySession,
  arg_li: &[&[u8]],
) -> Vec<u8> {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.to_vec()).collect();
  server
    .execute(session, &owned, &mut out, &source.token())
    .await
    .expect("execute");
  out.as_slice().to_vec()
}

fn auth_plane(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
) -> Rc<ValkeyAuthPlane<LeaseClient>> {
  let client = new_lease_client(
    MockTiKvClient::new(cluster.clone(), keyspace.codec().clone()),
    Rc::new(LeaseState::default()),
  );
  let auth = ValkeyAuth::with_tikv_node(8, ValkeyOrgStore::new(client), 1, 0).expect("auth plane");
  let auth = auth.with_default_org(ORG);
  auth.install_snapshot(nopass_snapshot()).expect("snapshot");
  Rc::new(auth)
}

async fn login<B: KvClient + 'static>(
  server: &ValkeyServer<B, NoopWake, MockCluster>,
) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  let out = run_cmd(server, &mut session, &[b"AUTH", b"default@acme", b""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

fn lease_server() -> LeaseFixture {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let state = Rc::new(LeaseState::default());
  let client = new_lease_client(
    MockTiKvClient::new(cluster.clone(), codec),
    Rc::clone(&state),
  );
  let auth = auth_plane(&cluster, &keyspace);
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace.clone(),
    STRING_CHUNK_BYTES,
    cluster.clone(),
  ));
  let server = ValkeyServer::with_backend(auth, backend);
  (server, state, cluster, keyspace)
}

fn big_value() -> Vec<u8> {
  vec![b'z'; STRING_CHUNK_BYTES + 8]
}

fn bulk_reply(value: &[u8]) -> Vec<u8> {
  let mut out = format!("${}\r\n", value.len()).into_bytes();
  out.extend_from_slice(value);
  out.extend_from_slice(b"\r\n");
  out
}

fn assert_bulk(got: Vec<u8>, value: &[u8], message: &str) {
  let want = bulk_reply(value);
  assert_eq!(
    got.len(),
    want.len(),
    "{message}: reply length drift (got {} bytes)",
    got.len()
  );
  let diff = got
    .iter()
    .zip(&want)
    .position(|(left, right)| left != right);
  assert_eq!(diff, None, "{message}: reply differs at byte {diff:?}");
}

#[hio::test]
async fn lease_expired_incr_is_committed_once() {
  let (server, state, _cluster, _keyspace) = lease_server();
  let mut session = login(&server).await;
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SET", b"counter", b"0"]).await,
    b"+OK\r\n"
  );
  state.arm_stale_from(2);
  let out = run_cmd(&server, &mut session, &[b"INCR", b"counter"]).await;
  state.disarm();
  assert!(
    text(&out).contains("committed after the database lease expired"),
    "INCR must report the committed lease error, got {}",
    text(&out)
  );
  let info_out = run_cmd(&server, &mut session, &[b"INFO", b"stats"]).await;
  let info = text(&info_out);
  assert!(
    info.contains("valkey_commit_warn_total:1"),
    "the lease warning must reach the production metric: {info}"
  );
  assert!(
    info.contains("valkey_commit_warn_last_index:\r\n"),
    "an indexless lease warning must keep the last index name empty: {info}"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"GET", b"counter"]).await,
    b"$1\r\n1\r\n",
    "the committed INCR must not be replayed"
  );
  assert!(
    server
      .drain_store_gc(OrgId::new(ORG_ID), DatabaseId::new(0), 16)
      .await,
    "plain drain must succeed"
  );
}

#[hio::test]
async fn lease_expired_append_is_committed_once() {
  let (server, state, _cluster, _keyspace) = lease_server();
  let mut session = login(&server).await;
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SET", b"app", b"a"]).await,
    b"+OK\r\n"
  );
  state.arm_stale_from(2);
  let out = run_cmd(&server, &mut session, &[b"APPEND", b"app", b"bc"]).await;
  state.disarm();
  assert!(
    text(&out).contains("committed after the database lease expired"),
    "APPEND must report the committed lease error, got {}",
    text(&out)
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"GET", b"app"]).await,
    b"$3\r\nabc\r\n",
    "the committed APPEND must not be replayed"
  );
}

#[hio::test]
async fn lease_expired_lua_call_is_committed_once() {
  let (server, state, _cluster, _keyspace) = lease_server();
  let mut session = login(&server).await;
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SET", b"counter", b"0"]).await,
    b"+OK\r\n"
  );
  let script = b"return redis.call('INCR', KEYS[1])";
  // Load the script before arming so the only timestamped write is the guarded
  // increment issued from redis.call.
  let loaded = run_cmd(&server, &mut session, &[b"SCRIPT", b"LOAD", script]).await;
  let loaded_text = text(&loaded);
  let sha = loaded_text
    .strip_prefix("$40\r\n")
    .and_then(|rest| rest.strip_suffix("\r\n"))
    .expect("script load digest")
    .to_owned();
  state.arm_stale_from(2);
  let out = run_cmd(
    &server,
    &mut session,
    &[b"EVALSHA", sha.as_bytes(), b"1", b"counter"],
  )
  .await;
  state.disarm();
  assert!(
    text(&out).contains("committed after the database lease expired"),
    "Lua redis.call must report the committed lease error, got {}",
    text(&out)
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"GET", b"counter"]).await,
    b"$1\r\n1\r\n",
    "the committed Lua increment must not be replayed"
  );
}

#[hio::test]
async fn lease_expired_copy_precommit_reports_unpublished_error() {
  let (server, state, _cluster, _keyspace) = lease_server();
  let mut session = login(&server).await;
  let big = big_value();
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SET", b"src", &big]).await,
    b"+OK\r\n"
  );
  state.arm_stale_range(3, 3);
  let out = run_cmd(&server, &mut session, &[b"COPY", b"src", b"dst"]).await;
  state.disarm();
  assert!(
    text(&out).contains("precommit page lease expired before publication"),
    "COPY must report the unpublished precommit error, got {} calls={}",
    text(&out),
    state.call_cnt.get()
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"GET", b"dst"]).await,
    b"$-1\r\n",
    "the unpublished destination must stay invisible"
  );
}

#[hio::test]
async fn lease_expired_copy_does_not_reclaim_the_committed_version() {
  let (server, state, cluster, _keyspace) = lease_server();
  let mut session = login(&server).await;
  let big = big_value();
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SET", b"src", &big]).await,
    b"+OK\r\n"
  );
  state.arm_stale_range(5, 5);
  let out = run_cmd(&server, &mut session, &[b"COPY", b"src", b"dst"]).await;
  state.disarm();
  assert!(
    text(&out).contains("committed after the database lease expired"),
    "COPY must report the committed lease error, got {} calls={}",
    text(&out),
    state.call_cnt.get()
  );
  assert_bulk(
    run_cmd(&server, &mut session, &[b"GET", b"dst"]).await,
    &big,
    "the committed destination must be readable after the lease error",
  );
  cluster.advance_physical_ms(GC_GRACE_MS * 2);
  assert!(
    server
      .drain_store_gc(OrgId::new(ORG_ID), DatabaseId::new(0), 16)
      .await,
    "the GC drain must run after the lease error"
  );
  assert_bulk(
    run_cmd(&server, &mut session, &[b"GET", b"dst"]).await,
    &big,
    "the committed destination version must not be reclaimed",
  );
}

#[hio::test]
async fn lease_expired_move_does_not_reclaim_the_committed_version() {
  let (server, state, cluster, _keyspace) = lease_server();
  let mut session = login(&server).await;
  let big = big_value();
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SET", b"src", &big]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SELECT", b"3"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SET", b"warm", b"1"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SELECT", b"0"]).await,
    b"+OK\r\n"
  );
  state.arm_stale_range(5, 5);
  let out = run_cmd(&server, &mut session, &[b"MOVE", b"src", b"3"]).await;
  state.disarm();
  assert!(
    text(&out).contains("committed after the database lease expired"),
    "MOVE must report the committed lease error, got {} calls={}",
    text(&out),
    state.call_cnt.get()
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"GET", b"src"]).await,
    b"$-1\r\n",
    "the committed move must remove the source row"
  );
  assert_eq!(
    run_cmd(&server, &mut session, &[b"SELECT", b"3"]).await,
    b"+OK\r\n"
  );
  assert_bulk(
    run_cmd(&server, &mut session, &[b"GETRANGE", b"src", b"0", b"-1"]).await,
    &big,
    "the committed destination must be readable after the lease error",
  );
  cluster.advance_physical_ms(GC_GRACE_MS * 2);
  assert!(
    server
      .drain_store_gc(OrgId::new(ORG_ID), DatabaseId::new(3), 16)
      .await,
    "the destination GC drain must run after the lease error"
  );
  assert_bulk(
    run_cmd(&server, &mut session, &[b"GETRANGE", b"src", b"0", b"-1"]).await,
    &big,
    "the committed destination version must not be reclaimed",
  );
}
