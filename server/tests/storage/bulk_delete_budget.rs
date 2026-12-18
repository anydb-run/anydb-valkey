//! Batch-delete read and commit budgets for `DEL`/`UNLINK` and `XDEL`/`XACK`.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{AuthCredential, DatabaseId, KeyspaceId, OrgId};
use anydb_kv::{
  GetReq, KeyspaceCodec, KvClient, KvError, KvResult, ScanReq,
  rpc::{CommitReq, CommitResp, KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_org::TiKvOrgStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  NoopWake, SessionControl, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyServer, ValkeySession,
};
use anydb_valkey_store::{
  PhysDb, STRING_CHUNK_BYTES, ValkeyKeyspace, ValkeyMeta, ValkeyType, decode_meta, encode_meta,
  meta_key,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  proxy::{KvClientHook, ProxyKvClient},
  snapshot::{DEFAULT_USER, ORG, ORG_ID, snapshot},
};

const ENTRY_VALUE_BYTE: usize = 5;
const STRING_VALUE_BYTE: usize = 5;

/// Shared operation counters of the counting client.
#[derive(Default)]
struct Metric {
  get_call: Cell<u64>,
  max_get_batch: Cell<u64>,
  scan_call: Cell<u64>,
  scan_rows: Cell<usize>,
  prewrite_call: Cell<u64>,
  stamp_call: Cell<u64>,
  commit_call: Cell<u64>,
  fail_prewrite: Cell<bool>,
}

impl Metric {
  fn reset(&self) {
    self.get_call.set(0);
    self.max_get_batch.set(0);
    self.scan_call.set(0);
    self.scan_rows.set(0);
    self.prewrite_call.set(0);
    self.stamp_call.set(0);
    self.commit_call.set(0);
    self.fail_prewrite.set(false);
  }

  fn txn_call(&self) -> u64 {
    self.prewrite_call.get()
  }
}

/// Key-value client that forwards every call and records batch reads and commits.
#[derive(Clone)]
struct CountingHook {
  metric: Rc<Metric>,
}

type CountingClient = ProxyKvClient<CountingHook>;

impl CountingHook {
  fn record_get(&self, key_cnt: usize) {
    self
      .metric
      .get_call
      .set(self.metric.get_call.get().saturating_add(1));
    let key_cnt = u64::try_from(key_cnt).unwrap_or(u64::MAX);
    if key_cnt > self.metric.max_get_batch.get() {
      self.metric.max_get_batch.set(key_cnt);
    }
  }
}

impl KvClientHook for CountingHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    if anydb_valkey_store::parse_gc_commit_stamp_key(&req.primary).is_some() {
      self.metric.stamp_call.set(self.metric.stamp_call.get() + 1);
    }
    self
      .metric
      .prewrite_call
      .set(self.metric.prewrite_call.get().saturating_add(1));
    if self.metric.fail_prewrite.replace(false) {
      return Err(KvError::Coprocessor("injected"));
    }
    inner.prewrite(req).await
  }

  async fn on_commit(&self, inner: &MockTiKvClient, req: CommitReq) -> KvResult<CommitResp> {
    self
      .metric
      .commit_call
      .set(self.metric.commit_call.get().saturating_add(1));
    inner.commit(req).await
  }

  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    self.record_get(req.key_li.len());
    inner.get(req).await
  }

  async fn on_scan(&self, inner: &MockTiKvClient, req: ScanReq) -> KvResult<PairLi> {
    self
      .metric
      .scan_call
      .set(self.metric.scan_call.get().saturating_add(1));
    let rows = inner.scan(req).await?;
    self
      .metric
      .scan_rows
      .set(self.metric.scan_rows.get() + rows.len());
    Ok(rows)
  }
}

fn new_counting_client(inner: MockTiKvClient, metric: Rc<Metric>) -> CountingClient {
  ProxyKvClient::new(inner, CountingHook { metric })
}

type TestServer = ValkeyServer<CountingClient, NoopWake, MockCluster>;

struct Fixture {
  server: TestServer,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
  metric: Rc<Metric>,
  org_id: OrgId,
  db_id: DatabaseId,
}

fn auth_default_nopass() -> ValkeyAuthPlane<CountingClient> {
  let control = MockCluster::new();
  let raw = control.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let control_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).unwrap_or_default();
  let auth = ValkeyAuth::with_tikv_node(
    8,
    TiKvOrgStore::new(new_counting_client(
      MockTiKvClient::new(control, KeyspaceCodec::new(control_id, "valkey")),
      Rc::new(Metric::default()),
    )),
    1,
    0,
  )
  .expect("auth plane")
  .with_default_org(ORG);
  let mut snap = snapshot(&[]);
  if let Some(role) = snap
    .role_li
    .iter_mut()
    .find(|role| role.name.as_str() == DEFAULT_USER)
  {
    role.credential = AuthCredential::None;
  }
  auth.install_snapshot(snap).expect("valid ACL snapshot");
  auth
}

fn setup() -> Fixture {
  let cluster = MockCluster::new();
  let keyspace_id = KeyspaceId::new(1).expect("keyspace id");
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
  let metric = Rc::new(Metric::default());
  let client = new_counting_client(
    MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey")),
    Rc::clone(&metric),
  );
  let backend = Rc::new(ValkeyBackend::new_with_pd(
    client,
    keyspace.clone(),
    STRING_CHUNK_BYTES,
    cluster.clone(),
  ));
  let server = ValkeyServer::with_backend(Rc::new(auth_default_nopass()), backend);
  Fixture {
    server,
    cluster,
    keyspace,
    metric,
    org_id: OrgId::new(ORG_ID),
    db_id: DatabaseId::new(0),
  }
}

async fn run_cmd(
  server: &TestServer,
  session: &mut ValkeySession,
  arg_li: &[Vec<u8>],
) -> (Vec<u8>, SessionControl) {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = server
    .execute(session, arg_li, &mut out, &source.token())
    .await
    .expect("execute");
  (out.as_slice().to_vec(), control)
}

async fn run(
  server: &TestServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (Vec<u8>, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  run_cmd(server, session, &owned).await
}

async fn default_session(server: &TestServer) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [7; 16], 0);
  let (out, _) = run(server, &mut session, &["AUTH", "default@acme", ""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

fn meta_physical(f: &Fixture, key: &[u8]) -> Vec<u8> {
  let phys = f.db_id.get();
  f.keyspace
    .pack(&meta_key(f.org_id, PhysDb::identity(phys), key))
}

fn string_meta(raw_len: usize, version: u64, expire_at_ms: u64) -> ValkeyMeta {
  ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms,
    encoding: 0,
    len_mode: 0,
    exact_len: i64::try_from(raw_len).expect("length"),
    ext_header: vec![b'v'; raw_len],
  }
}

fn seed_string(f: &Fixture, key: &str, raw_len: usize, version: u64, expire_at_ms: u64) -> Vec<u8> {
  let physical = meta_physical(f, key.as_bytes());
  let raw = encode_meta(&string_meta(raw_len, version, expire_at_ms)).expect("encode meta");
  let ts = f.cluster.tso_one();
  f.cluster
    .commit_write(vec![(physical.clone(), Some(raw))], ts, ts, 0);
  physical
}

fn expire_meta(f: &Fixture, key: &str) {
  let physical = meta_physical(f, key.as_bytes());
  let ts = f.cluster.tso_one();
  let raw = f.cluster.get_value(&physical, ts).expect("meta row");
  let mut meta = decode_meta(&raw).expect("decode meta");
  meta.expire_at_ms = 1;
  let raw = encode_meta(&meta).expect("encode meta");
  f.cluster
    .commit_write(vec![(physical, Some(raw))], ts, ts, 0);
}

fn seed_strings(f: &Fixture, prefix: &str, cnt: usize, raw_len: usize, version_base: u64) {
  let mut write_li = Vec::with_capacity(cnt);
  for idx in 0..cnt {
    let key = format!("{prefix}{idx}");
    let version = version_base.saturating_add(u64::try_from(idx).unwrap_or(u64::MAX));
    let raw = encode_meta(&string_meta(raw_len, version, 0)).expect("encode meta");
    write_li.push((meta_physical(f, key.as_bytes()), Some(raw)));
  }
  let ts = f.cluster.tso_one();
  f.cluster.commit_write(write_li, ts, ts, 0);
}

async fn seed_stream(f: &Fixture, key: &str, entry_cnt: u64) {
  // Populate the real segment index and keep setup usage off the measured session.
  let mut session = default_session(&f.server).await;
  let value = "v".repeat(ENTRY_VALUE_BYTE);
  for idx in 1..=entry_cnt {
    let id = format!("{idx}-0");
    let (out, _) = run(&f.server, &mut session, &["XADD", key, &id, "f", &value]).await;
    assert_eq!(out, format!("${}\r\n{id}\r\n", id.len()).as_bytes());
  }
}

/// Returns the net exact storage byte change recorded by one command.
fn take_net_byte(session: &mut ValkeySession) -> i128 {
  session
    .take_storage_transition_li()
    .iter()
    .map(|transition| {
      let before = transition
        .before
        .map_or(0, |object| i128::from(object.byte));
      let after = transition.after.map_or(0, |object| i128::from(object.byte));
      after - before
    })
    .sum()
}

#[hio::test]
async fn del_reads_metadata_in_one_batch_and_commits_once() {
  let f = setup();
  let mut session = default_session(&f.server).await;
  seed_string(&f, "warmup", STRING_VALUE_BYTE, 0, 0);
  let (out, _) = run(&f.server, &mut session, &["DEL", "warmup"]).await;
  assert_eq!(out, b":1\r\n");

  seed_string(&f, "small", STRING_VALUE_BYTE, 1, 0);
  f.metric.reset();
  let (out, _) = run(&f.server, &mut session, &["DEL", "small"]).await;
  assert_eq!(out, b":1\r\n");
  let small_get = f.metric.get_call.get();
  let small_txn = f.metric.txn_call();
  assert!(small_get <= 4, "small DEL reads {small_get} batches");
  assert_eq!(small_txn, 1, "small DEL must commit once");

  seed_strings(&f, "big:", 10_000, STRING_VALUE_BYTE, 10);
  f.metric.reset();
  let _ = session.take_storage_transition_li();
  let mut arg_li = vec![b"DEL".to_vec()];
  for idx in 0..10_000 {
    arg_li.push(format!("big:{idx}").into_bytes());
  }
  let (out, _) = run_cmd(&f.server, &mut session, &arg_li).await;
  assert_eq!(out, b":10000\r\n");
  let transition_li = session.take_storage_transition_li();
  assert_eq!(
    transition_li.len(),
    10_000,
    "every deleted key must report one removal transition"
  );
  assert!(
    transition_li
      .iter()
      .all(|transition| transition.before.is_some() && transition.after.is_none()),
    "a deleted key must report its old owner and no new owner"
  );
  assert!(
    f.metric.get_call.get() <= 4,
    "DEL read round trips must not grow with the key count, got {} (small {small_get})",
    f.metric.get_call.get()
  );
  assert_eq!(f.metric.txn_call(), 1, "DEL must commit one transaction");
  assert!(f.metric.commit_call.get() <= 1);
  assert!(
    f.metric.max_get_batch.get() >= 10_000,
    "one batch must cover all deleted keys, got {}",
    f.metric.max_get_batch.get()
  );
  assert_eq!(f.metric.scan_call.get(), 0);
}

#[hio::test]
async fn del_preserves_mixed_key_semantics() {
  let f = setup();
  let mut session = default_session(&f.server).await;
  let (out, _) = run(&f.server, &mut session, &["SET", "s1", "hello"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&f.server, &mut session, &["SET", "s2", "world"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&f.server, &mut session, &["HSET", "h", "f", "v"]).await;
  assert_eq!(out, b":1\r\n");
  let dead_physical = seed_string(&f, "dead", STRING_VALUE_BYTE, 20, 1);

  let _ = session.take_storage_transition_li();
  let (out, _) = run(
    &f.server,
    &mut session,
    &["DEL", "s1", "s1", "s2", "h", "missing", "dead", "s1"],
  )
  .await;
  assert_eq!(out, b":3\r\n");
  assert!(
    take_net_byte(&mut session) < 0,
    "mixed deletion must remove exact storage bytes"
  );
  assert!(
    f.cluster
      .get_value(&dead_physical, f.cluster.tso_one())
      .is_none()
  );
  let (out, _) = run(&f.server, &mut session, &["EXISTS", "s1", "s2", "h"]).await;
  assert_eq!(out, b":0\r\n");
}

#[hio::test]
async fn failed_batch_delete_rolls_back_without_accounting() {
  let f = setup();
  let mut session = default_session(&f.server).await;
  let (out, _) = run(&f.server, &mut session, &["SET", "keep", "abc"]).await;
  assert_eq!(out, b"+OK\r\n");
  seed_stream(&f, "s", 2).await;

  let _ = session.take_storage_transition_li();
  f.metric.reset();
  f.metric.fail_prewrite.set(true);
  let (out, _) = run(&f.server, &mut session, &["DEL", "keep"]).await;
  assert!(
    out.starts_with(b"-ERR"),
    "DEL must surface commit failure: {out:?}"
  );
  assert!(
    session.take_storage_transition_li().is_empty(),
    "failed DEL must not report transitions"
  );
  let (out, _) = run(&f.server, &mut session, &["EXISTS", "keep"]).await;
  assert_eq!(out, b":1\r\n");

  f.metric.reset();
  f.metric.fail_prewrite.set(true);
  let (out, _) = run(&f.server, &mut session, &["XDEL", "s", "1-0"]).await;
  assert!(
    out.starts_with(b"-ERR"),
    "XDEL must surface commit failure: {out:?}"
  );
  assert!(
    session.take_storage_transition_li().is_empty(),
    "failed XDEL must not report transitions"
  );
  let (out, _) = run(&f.server, &mut session, &["XLEN", "s"]).await;
  assert_eq!(out, b":2\r\n");
}

#[hio::test]
async fn xdel_reads_entries_in_one_batch_and_commits_once() {
  let f = setup();
  let mut session = default_session(&f.server).await;
  let (out, _) = run(&f.server, &mut session, &["XDEL", "warmup", "1-0"]).await;
  assert_eq!(out, b":0\r\n");

  seed_stream(&f, "small", 1).await;
  f.metric.reset();
  let (out, _) = run(&f.server, &mut session, &["XDEL", "small", "1-0"]).await;
  assert_eq!(out, b":1\r\n");
  let small_get = f.metric.get_call.get();
  assert!(small_get <= 4, "small XDEL reads {small_get} batches");
  assert_eq!(f.metric.stamp_call.get(), 1);
  assert_eq!(f.metric.txn_call(), 2, "one deletion and one GC stamp");

  seed_stream(&f, "big", 10_000).await;
  f.metric.reset();
  let _ = session.take_storage_transition_li();
  let mut arg_li = vec![b"XDEL".to_vec(), b"big".to_vec()];
  for idx in 1..=10_000_u64 {
    arg_li.push(format!("{idx}-0").into_bytes());
  }
  let (out, _) = run_cmd(&f.server, &mut session, &arg_li).await;
  assert_eq!(out, b":10000\r\n");
  assert!(
    take_net_byte(&mut session) < 0,
    "XDEL must remove exact stream row bytes"
  );
  assert!(
    f.metric.get_call.get() <= 4,
    "XDEL read round trips must not grow with the id count, got {} (small {small_get})",
    f.metric.get_call.get()
  );
  assert_eq!(f.metric.stamp_call.get(), 1);
  assert_eq!(f.metric.txn_call(), 2, "one deletion and one GC stamp");
  assert!(f.metric.commit_call.get() <= 1);
  assert!(
    f.metric.max_get_batch.get() >= 10_000,
    "one batch must cover all deleted entries, got {}",
    f.metric.max_get_batch.get()
  );
  // One descriptor page covers all ten segments. Entries are batch reads.
  assert_eq!(f.metric.scan_call.get(), 1);
  assert_eq!(f.metric.scan_rows.get(), 10);
}

#[hio::test]
async fn xdel_preserves_duplicate_missing_and_partial_semantics() {
  let f = setup();
  let mut session = default_session(&f.server).await;
  seed_stream(&f, "s", 3).await;
  let _ = session.take_storage_transition_li();
  let (out, _) = run(
    &f.server,
    &mut session,
    &["XDEL", "s", "1-0", "1-0", "9-0", "2-0"],
  )
  .await;
  assert_eq!(out, b":2\r\n");
  assert!(
    take_net_byte(&mut session) < 0,
    "partial XDEL must remove exact stream row bytes"
  );
  let (out, _) = run(&f.server, &mut session, &["XLEN", "s"]).await;
  assert_eq!(out, b":1\r\n");
}

#[hio::test]
async fn expired_indexed_hash_and_json_del_clears_search_index() {
  let f = setup();
  let mut session = default_session(&f.server).await;
  let (out, _) = run(
    &f.server,
    &mut session,
    &[
      "FT.CREATE",
      "hidx",
      "ON",
      "HASH",
      "PREFIX",
      "1",
      "h:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(
    &f.server,
    &mut session,
    &[
      "FT.CREATE",
      "jidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "j:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(
    &f.server,
    &mut session,
    &["HSET", "h:1", "title", "expiredhash"],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(
    &f.server,
    &mut session,
    &["JSON.SET", "j:1", "$", r#"{"title":"expiredjson"}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(
    &f.server,
    &mut session,
    &["FT.SEARCH", "hidx", "expiredhash"],
  )
  .await;
  assert!(out.starts_with(b"*3\r\n:1\r\n"));
  let (out, _) = run(
    &f.server,
    &mut session,
    &["FT.SEARCH", "jidx", "expiredjson"],
  )
  .await;
  assert!(out.starts_with(b"*3\r\n:1\r\n"));
  expire_meta(&f, "h:1");
  expire_meta(&f, "j:1");
  let (out, _) = run(&f.server, &mut session, &["DEL", "h:1", "j:1"]).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run(
    &f.server,
    &mut session,
    &["FT.SEARCH", "hidx", "expiredhash"],
  )
  .await;
  assert_eq!(out, b"*1\r\n:0\r\n");
  let (out, _) = run(
    &f.server,
    &mut session,
    &["FT.SEARCH", "jidx", "expiredjson"],
  )
  .await;
  assert_eq!(out, b"*1\r\n:0\r\n");
}

#[hio::test]
async fn unlink_clears_indexed_key_and_reclaims_bytes() {
  let f = setup();
  let mut session = default_session(&f.server).await;
  let (out, _) = run(
    &f.server,
    &mut session,
    &[
      "FT.CREATE",
      "uidx",
      "ON",
      "HASH",
      "PREFIX",
      "1",
      "u:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(
    &f.server,
    &mut session,
    &["HSET", "u:h", "title", "unlinked"],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&f.server, &mut session, &["SET", "u:s", "value"]).await;
  assert_eq!(out, b"+OK\r\n");
  let _ = session.take_storage_transition_li();
  let (out, _) = run(
    &f.server,
    &mut session,
    &["UNLINK", "u:h", "u:s", "u:s", "missing"],
  )
  .await;
  assert_eq!(out, b":2\r\n");
  assert!(
    take_net_byte(&mut session) < 0,
    "UNLINK must remove exact stored bytes"
  );
  let (out, _) = run(&f.server, &mut session, &["FT.SEARCH", "uidx", "unlinked"]).await;
  assert_eq!(out, b"*1\r\n:0\r\n");
}
