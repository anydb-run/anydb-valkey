//! Shared deterministic clock, mock storage and physical row inspection.
use core::{cell::Cell, future::Future, pin::Pin};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::{KvClient, TiKvTxn};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, CounterDelta, KeyValue, PhysDb, Result, SubTag, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, ZAddCfg, ZItem, chunk_key, counter_slot_key, decode_meta, encode_meta,
  hash_field_key, meta_key, sub_key, version_end,
};
use hio::MockRuntime;

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

pub(super) struct Fixture {
  pub(super) store: ValkeyStore<MockTiKvClient>,
  pub(super) cluster: MockCluster,
  pub(super) keyspace: ValkeyKeyspace,
}

pub(super) fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    // Let spawned phase-two commits settle before the runtime is dropped.
    hio::yield_now().await;
    out
  })
}

pub(super) fn org() -> OrgId {
  OrgId::new(1)
}

pub(super) fn db() -> DatabaseId {
  DatabaseId::new(2)
}

pub(super) fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

pub(super) fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

/// Attach future of the no-op cleanup hook.
type EmptyAttach<'a> = Pin<Box<dyn Future<Output = Result<Vec<Box<str>>>> + 'a>>;
/// Post-commit future of the no-op cleanup hook.
type EmptyAfter<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

/// Attaches the explicit no-op cleanup hook of plain store fixtures.
fn empty_attach<'a, B: KvClient + 'static>(
  _txn: &'a mut TiKvTxn<B>,
  _key_li: &'a [&'a [u8]],
) -> EmptyAttach<'a> {
  Box::pin(async { Ok(Vec::new()) })
}

/// Empty post-commit flush of plain store fixtures.
fn empty_after<'a>(_name_li: &'a [Box<str>]) -> EmptyAfter<'a> {
  Box::pin(async { Ok(()) })
}

pub(super) fn install_noop_expire_hook<B: KvClient + 'static>(store: &ValkeyStore<B>) {
  store.install_expire_hook(empty_attach, empty_after);
}

pub(super) fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms);
  install_noop_expire_hook(&store);
  Fixture {
    store,
    cluster,
    keyspace,
  }
}

pub(super) fn set_now(ms: u64) {
  NOW_MS.with(|cell| cell.set(ms));
}

pub(super) fn store() -> ValkeyStore<MockTiKvClient> {
  fixture().store
}

impl Fixture {
  pub(super) fn factory_store(&self, db_id: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    let client = MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone());
    let store = ValkeyStore::new(client, self.keyspace.clone(), org(), db_id)
      .unwrap()
      .with_clock(now_ms);
    install_noop_expire_hook(&store);
    store
  }

  pub(super) fn version(&self, key: &[u8]) -> u64 {
    self.meta(key).unwrap().version
  }

  pub(super) fn meta(&self, key: &[u8]) -> Option<ValkeyMeta> {
    meta_of(&self.cluster, &self.keyspace, key)
  }

  pub(super) fn shard(&self, version: u64, slot: u8) -> i64 {
    let physical = self
      .keyspace
      .pack(&counter_slot_key(org(), phys(), version, slot));
    self
      .cluster
      .get_value(&physical, self.cluster.tso_one())
      .map(|raw| CounterDelta::decode(&raw).unwrap())
      .unwrap_or(0)
  }

  pub(super) fn shard_sum(&self, version: u64) -> i64 {
    (0..COUNTER_SHARD_CNT)
      .map(|slot| self.shard(version, slot))
      .sum()
  }

  pub(super) fn hash_row(&self, version: u64, field: &[u8]) -> Option<Vec<u8>> {
    let physical = self
      .keyspace
      .pack(&hash_field_key(org(), phys(), version, field));
    self.cluster.get_value(&physical, self.cluster.tso_one())
  }

  pub(super) fn promote_sharded(&self, key: &[u8]) {
    let mut meta = self.meta(key).unwrap();
    meta.len_mode = 1;
    meta.exact_len = -1;
    let physical = self.keyspace.pack(&meta_key(org(), phys(), key));
    let start_ts = self.cluster.tso_one();
    let commit_ts = self.cluster.tso_one();
    self.cluster.commit_write(
      vec![(physical, Some(encode_meta(&meta).unwrap()))],
      start_ts,
      commit_ts,
      0,
    );
  }

  pub(super) fn tag_pair_li(&self, version: u64, tag: SubTag) -> Vec<KeyValue> {
    let begin = sub_key(org(), phys(), version, tag, b"");
    let end = version_end(org(), phys(), version);
    let physical_begin = self.keyspace.pack(&begin);
    let physical_end = self.keyspace.pack(&end);
    self
      .cluster
      .scan_range(
        &physical_begin,
        &physical_end,
        self.cluster.tso_one(),
        1_000_000,
      )
      .into_iter()
      .map(|(key, value)| (self.keyspace.strip(&key).unwrap().to_vec(), value))
      .filter(|(key, _)| key.starts_with(&begin))
      .collect()
  }
}

pub(super) fn meta_of(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  key: &[u8],
) -> Option<ValkeyMeta> {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  cluster
    .get_value(&physical, cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

pub(super) fn chunk_value(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  version: u64,
  idx: u32,
) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&chunk_key(org(), phys(), version, idx));
  cluster.get_value(&physical, cluster.tso_one())
}

pub(super) fn pair(field: &[u8], value: &[u8]) -> KeyValue {
  (field.to_vec(), value.to_vec())
}

pub(super) fn field_pair_li(prefix: &str, cnt: usize) -> Vec<KeyValue> {
  (0..cnt)
    .map(|idx| pair(format!("{prefix}{idx:02}").into_bytes().as_slice(), b"v"))
    .collect()
}

pub(super) fn item(score: f64, member: &[u8]) -> ZItem {
  ZItem::new(score, member.to_vec())
}

pub(super) fn seed(store: &ValkeyStore<MockTiKvClient>, key: &[u8], item_li: &[ZItem]) {
  block_on(store.zadd(key, item_li, ZAddCfg::default())).unwrap();
}
