use core::{cell::RefCell, future::Future, ops::Deref};
use std::{rc::Rc, sync::LazyLock, time::Instant};

use anydb_base::{AdaptiveWindow, DatabaseId, OrgId, TimeoutBudget};
use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq, TiKvTxn, TxnCfg,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_search::{
  EPOCH_SHARD_CNT, IndexSchema, SchemaEpoch, SearchEngine, SearchEngineScope, SearchReply,
  VectorAlgo,
};
use anydb_valkey_store::{DbMapEntry, PhysDb, ValkeyKeyspace};
use hio::{MockRuntime, chan::InlineWaitGroup};

pub const JSON_TITLE: &[&str] = &[
  "jit", "ON", "JSON", "PREFIX", "1", "doc:", "SCHEMA", "$.title", "AS", "title", "TEXT",
];
pub const HASH_TITLE: &[&str] = &["idx", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"];

pub fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new()
    .expect("deterministic runtime")
    .block_on(fut)
}

pub fn key_li(reply: &SearchReply) -> Vec<String> {
  reply
    .hit_li
    .iter()
    .map(|hit| String::from_utf8_lossy(&hit.key).into_owned())
    .collect()
}

pub fn vector_schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema
    .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::Cosine)
    .unwrap();
  schema
}

pub fn blob(value_li: &[f32]) -> Vec<u8> {
  value_li
    .iter()
    .flat_map(|value| value.to_le_bytes())
    .collect()
}

pub fn begin(fixture: &Fixture) -> TiKvTxn<MockTiKvClient> {
  block_on(TiKvTxn::begin(
    fixture.client(),
    TxnCfg::optimistic(),
    TimeoutBudget::empty(),
  ))
  .unwrap()
}

pub fn org() -> OrgId {
  OrgId::new(1)
}

pub fn db() -> DatabaseId {
  DatabaseId::new(0)
}

pub fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

/// Process-wide schema epoch shards shared by every test engine.
static TEST_EPOCH_SHARD_LI: LazyLock<[InlineWaitGroup; EPOCH_SHARD_CNT]> = LazyLock::new(|| {
  let shard_li = [const { InlineWaitGroup::new() }; EPOCH_SHARD_CNT];
  for shard in &shard_li {
    shard.add(1);
  }
  shard_li
});

/// Cross-core schema epoch provider used by the search test engines.
#[derive(Clone, Copy, Default)]
pub struct TestSchemaEpoch;

impl SchemaEpoch for TestSchemaEpoch {
  #[inline]
  fn current(&self, shard: usize) -> u64 {
    u64::try_from(TEST_EPOCH_SHARD_LI[shard].cnt()).unwrap_or(u64::MAX)
  }

  #[inline]
  fn bump(&self, shard: usize) {
    TEST_EPOCH_SHARD_LI[shard].add(1);
  }
}

fn identity_entry(phys_db: PhysDb) -> DbMapEntry {
  DbMapEntry {
    phys: phys_db,
    db_epoch: 0,
  }
}

pub struct Fixture {
  pub cluster: MockCluster,
  pub keyspace: ValkeyKeyspace,
}

impl Fixture {
  pub fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  pub fn engine(&self) -> SearchEngine<MockTiKvClient> {
    self.engine_in(self.cluster.clone())
  }

  pub fn client(&self) -> MockTiKvClient {
    MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone())
  }

  pub fn engine_in(&self, cluster: MockCluster) -> SearchEngine<MockTiKvClient> {
    let codec = self.keyspace.codec().clone();
    let client = MockTiKvClient::new(cluster, codec);
    SearchEngine::with_scope(
      client,
      self.keyspace.clone(),
      SearchEngineScope::new(
        org(),
        db().get(),
        identity_entry(phys()),
        1,
        TestSchemaEpoch,
      ),
    )
  }

  pub fn engine_at(
    &self,
    org_id: OrgId,
    logical_db_id: u64,
    phys_db: PhysDb,
    version: u64,
  ) -> SearchEngine<MockTiKvClient> {
    SearchEngine::with_scope(
      self.client(),
      self.keyspace.clone(),
      SearchEngineScope::new(
        org_id,
        logical_db_id,
        identity_entry(phys_db),
        version,
        TestSchemaEpoch,
      ),
    )
  }

  pub fn physical(&self, logical: &[u8]) -> Vec<u8> {
    self.keyspace.pack(logical)
  }

  pub fn key_li(&self) -> Vec<Vec<u8>> {
    self.cluster.key_li()
  }
}

#[derive(Default)]
pub struct ReadStat {
  pub hnsw_get_call_cnt: usize,
  pub hnsw_get_key_cnt: usize,
  pub hnsw_scan_call_cnt: usize,
  pub total_get_key_cnt: usize,
  pub get_key_li: Vec<Vec<u8>>,
}

/// Hook trait for [`ProxyKvClient`].
pub trait KvClientHook: Clone + 'static {
  fn on_tso(&self, inner: &MockTiKvClient) -> impl Future<Output = KvResult<u64>> {
    inner.tso()
  }

  fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> impl Future<Output = KvResult<ValueLi>> {
    inner.get(req)
  }

  fn on_scan(
    &self,
    inner: &MockTiKvClient,
    req: ScanReq,
  ) -> impl Future<Output = KvResult<PairLi>> {
    inner.scan(req)
  }

  fn on_prewrite(
    &self,
    inner: &MockTiKvClient,
    req: PrewriteReq,
  ) -> impl Future<Output = KvResult<PrewriteResp>> {
    inner.prewrite(req)
  }
}

/// Shared mock KV client wrapper delegating unmodified methods to [`MockTiKvClient`].
#[derive(Clone)]
pub struct ProxyKvClient<H: KvClientHook> {
  inner: MockTiKvClient,
  hook: H,
}

impl<H: KvClientHook> ProxyKvClient<H> {
  #[must_use]
  pub fn new(inner: MockTiKvClient, hook: H) -> Self {
    Self { inner, hook }
  }
}

impl<H: KvClientHook> Deref for ProxyKvClient<H> {
  type Target = H;

  fn deref(&self) -> &Self::Target {
    &self.hook
  }
}

impl<H: KvClientHook> KvIdentity for ProxyKvClient<H> {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl<H: KvClientHook> KvTxnRpc for ProxyKvClient<H> {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.hook.on_prewrite(&self.inner, req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    self.inner.buffer_get(req).await
  }
}

impl<H: KvClientHook> KvClient for ProxyKvClient<H> {
  async fn tso(&self) -> KvResult<u64> {
    self.hook.on_tso(&self.inner).await
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    self.hook.on_get(&self.inner, req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    self.hook.on_scan(&self.inner, req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region).await
  }

  async fn warm_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> KvResult<()> {
    self.inner.warm_suffix(lower, upper, max_region).await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

#[derive(Clone, Default)]
pub struct CountingHook {
  stat: Rc<RefCell<ReadStat>>,
}

pub type CountingClient = ProxyKvClient<CountingHook>;

impl KvClientHook for CountingHook {
  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    {
      let mut stat = self.stat.borrow_mut();
      stat.total_get_key_cnt += req.key_li.len();
      stat.get_key_li.extend(req.key_li.iter().cloned());
      if req.request_source.as_deref() == Some("internal_hnsw") {
        stat.hnsw_get_call_cnt += 1;
        stat.hnsw_get_key_cnt += req.key_li.len();
      }
    }
    inner.get(req).await
  }

  async fn on_scan(&self, inner: &MockTiKvClient, req: ScanReq) -> KvResult<PairLi> {
    if req.request_source.as_str() == "internal_hnsw" {
      self.stat.borrow_mut().hnsw_scan_call_cnt += 1;
    }
    inner.scan(req).await
  }
}

impl CountingClient {
  pub fn reset(&self) {
    *self.stat.borrow_mut() = ReadStat::default();
  }

  pub fn snapshot(&self) -> (usize, usize, usize, usize) {
    let stat = self.stat.borrow();
    (
      stat.hnsw_get_call_cnt,
      stat.hnsw_get_key_cnt,
      stat.hnsw_scan_call_cnt,
      stat.total_get_key_cnt,
    )
  }

  pub fn get_key_cnt_with_prefix(&self, prefix: &[u8]) -> usize {
    self
      .stat
      .borrow()
      .get_key_li
      .iter()
      .filter(|key| key.starts_with(prefix))
      .count()
  }
}

pub fn counting_engine(fixture: &Fixture) -> (CountingClient, SearchEngine<CountingClient>) {
  let client = CountingClient::new(fixture.client(), CountingHook::default());
  let engine = SearchEngine::with_scope(
    client.clone(),
    fixture.keyspace.clone(),
    SearchEngineScope::new(
      org(),
      db().get(),
      identity_entry(phys()),
      1,
      TestSchemaEpoch,
    ),
  );
  (client, engine)
}
