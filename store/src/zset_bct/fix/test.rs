//! Test probes and fixtures for staged node rekey and creation conflicts.

use core::{future::Future, pin::Pin};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::KvClient;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

use super::{
  super::{model::ZBctMetric, zset_bct_fence_matches},
  ZBctFixer,
};
use crate::{
  Error, KeyValue, PhysDb, Result, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ZAddCfg, ZItem,
  decode_meta, encode_meta, meta_key,
  store::View,
  sub_key, version_end,
  zset::{
    ZSET_BCT_SHARD_CNT_USIZE, zset_bct_entry_key, zset_bct_level_cnt, zset_bct_order_key,
    zset_sortable_encode,
  },
  zset_meta_empty,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Direct probe of a node rekey onto a staged zero tombstone.
  async fn zset_bct_probe_rekey(
    &self,
    key: &[u8],
    version: u64,
    level: u8,
    old_start: &[u8],
    new_start: &[u8],
  ) -> Result<(bool, i64, u8)> {
    let txn = self.begin_standalone_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let (mut meta_li, _expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Err(Error::CorruptZSet);
    };
    if !zset_bct_fence_matches(&meta, version) {
      self.finish_txn(txn, mutation_li).await?;
      return Err(Error::CorruptZSet);
    }
    let top = zset_bct_level_cnt(&meta)?;
    let outcome = {
      let mut fixer = ZBctFixer::new(self, version, top, &mut mutation_li);
      fixer.ensure_loaded(&view, level, old_start).await?;
      fixer.ensure_loaded(&view, level, new_start).await?;
      let zero = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
      fixer.set_loaded_cell(level, new_start, zero)?;
      fixer.rekey_node(level, old_start, new_start)?;
      fixer.finish()
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(outcome)
  }

  /// Direct probe of a duplicate node creation over a live snapshot node.
  async fn zset_bct_probe_create_conflict(
    &self,
    key: &[u8],
    version: u64,
    level: u8,
    start: &[u8],
    preload: bool,
  ) -> Result<()> {
    let txn = self.begin_standalone_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let (mut meta_li, _expired_li) = self.load_meta_view(&view, &[key.to_vec()]).await?;
    let Some(meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Err(Error::CorruptZSet);
    };
    if !zset_bct_fence_matches(&meta, version) {
      self.finish_txn(txn, mutation_li).await?;
      return Err(Error::CorruptZSet);
    }
    let top = zset_bct_level_cnt(&meta)?;
    let outcome = {
      let mut fixer = ZBctFixer::new(self, version, top, &mut mutation_li);
      if preload {
        fixer.ensure_loaded(&view, level, start).await?;
      }
      let zero = [ZBctMetric::default(); ZSET_BCT_SHARD_CNT_USIZE];
      fixer.create_node(&view, level, start, zero).await
    };
    self.finish_txn(txn, mutation_li).await?;
    outcome
  }
}

type BctRow = (Vec<u8>, Vec<u8>);
type EmptyAttach<'a> = Pin<Box<dyn Future<Output = Result<Vec<Box<str>>>> + 'a>>;
type EmptyAfter<'a> = Pin<Box<dyn Future<Output = Result<()>> + 'a>>;

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn org() -> OrgId {
  OrgId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn empty_attach<'a, B: KvClient + 'static>(
  _txn: &'a mut anydb_kv::TiKvTxn<B>,
  _key_li: &'a [&'a [u8]],
) -> EmptyAttach<'a> {
  Box::pin(async { Ok(Vec::new()) })
}

fn empty_after<'a>(_name_li: &'a [Box<str>]) -> EmptyAfter<'a> {
  Box::pin(async { Ok(()) })
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  store.install_expire_hook(empty_attach, empty_after);
  Fixture {
    store,
    cluster,
    keyspace,
  }
}

impl Fixture {
  fn meta(&self, key: &[u8]) -> Option<ValkeyMeta> {
    let raw = self
      .cluster
      .get_value(&self.keyspace.pack(&meta_key(org(), phys(), key)), u64::MAX)?;
    Some(decode_meta(&raw).unwrap())
  }

  fn version(&self, key: &[u8]) -> u64 {
    self.meta(key).unwrap().version
  }

  fn tag_pair_li(&self, version: u64, tag: SubTag) -> Vec<KeyValue> {
    let logical_begin = sub_key(org(), phys(), version, tag, &[]);
    let begin = self.keyspace.pack(&logical_begin);
    let end = self.keyspace.pack(&version_end(org(), phys(), version));
    let tag_pos = logical_begin.len().saturating_sub(1);
    self
      .cluster
      .scan_range(&begin, &end, u64::MAX, 4096)
      .into_iter()
      .filter_map(|(key, value)| {
        let logical = self.keyspace.strip(&key).ok()?.to_vec();
        (logical.get(tag_pos) == Some(&tag.tag())).then_some((logical, value))
      })
      .collect()
  }
}

fn encode_cell(count: u64, byte_cnt: u64) -> [u8; 16] {
  let mut raw = [0_u8; 16];
  raw[..8].copy_from_slice(&byte_cnt.to_be_bytes());
  raw[8..].copy_from_slice(&count.to_be_bytes());
  raw
}

fn seed_node(f: &Fixture, version: u64, level: u8, start: &[u8], shard: u8, cell: (u64, u64)) {
  let mut txn = block_on(f.store.begin_txn()).unwrap();
  let key = zset_bct_entry_key(org(), phys(), version, level, start, shard);
  txn.put(&key, &encode_cell(cell.0, cell.1)).unwrap();
  block_on(txn.commit()).unwrap();
}

fn set_bct_enabled(f: &Fixture, version: u64, enabled: bool) {
  let mut meta = f.meta(b"z").unwrap();
  assert_eq!(meta.version, version);
  meta.set_bct_enabled(enabled);
  meta.ext_header = zset_meta_empty();
  let mut txn = block_on(f.store.begin_txn()).unwrap();
  txn
    .put(&meta_key(org(), phys(), b"z"), &encode_meta(&meta).unwrap())
    .unwrap();
  block_on(txn.commit()).unwrap();
}

fn bct_row_li(f: &Fixture, version: u64, level: u8, start: &[u8]) -> Vec<BctRow> {
  let key_li: Vec<Vec<u8>> = (0..16_u8)
    .map(|shard| zset_bct_entry_key(org(), phys(), version, level, start, shard))
    .collect();
  f.tag_pair_li(version, SubTag::Bct)
    .into_iter()
    .filter(|(key, _)| key_li.contains(key))
    .collect()
}

#[test]
fn rekey_tombstone_retires_stale_row_and_counts_leaf_row_delta() {
  let f = fixture();
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(1.0, b"seed".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let version = f.version(b"z");
  set_bct_enabled(&f, version, true);
  let sortable = zset_sortable_encode(2.0);
  let old_start = zset_bct_order_key(sortable, b"old");
  let new_start = zset_bct_order_key(sortable, b"new");
  seed_node(&f, version, 0, &old_start, 0, (5, 50));
  seed_node(&f, version, 0, &new_start, 1, (7, 70));
  let outcome = block_on(
    f.store
      .zset_bct_probe_rekey(b"z", version, 0, &old_start, &new_start),
  )
  .unwrap();
  assert!(outcome.0, "rekey must stage a row change");
  assert_eq!(
    outcome.1, -1,
    "leaf row count includes the retired stale row"
  );
  assert_eq!(outcome.2, 1);
  assert!(bct_row_li(&f, version, 0, &old_start).is_empty());
  let row_li = bct_row_li(&f, version, 0, &new_start);
  assert_eq!(row_li.len(), 1);
  let expect_key = zset_bct_entry_key(org(), phys(), version, 0, &new_start, 0);
  assert_eq!(row_li[0].0, expect_key);
  assert_eq!(row_li[0].1, encode_cell(5, 50));

  let level_one_old = zset_bct_order_key(sortable, b"old1");
  let level_one_new = zset_bct_order_key(sortable, b"new1");
  seed_node(&f, version, 1, &level_one_old, 0, (5, 50));
  seed_node(&f, version, 1, &level_one_new, 1, (7, 70));
  let outcome =
    block_on(
      f.store
        .zset_bct_probe_rekey(b"z", version, 1, &level_one_old, &level_one_new),
    )
    .unwrap();
  assert!(outcome.0);
  assert_eq!(
    outcome.1, 0,
    "directory level must not change the leaf count"
  );
  let row_li = bct_row_li(&f, version, 1, &level_one_new);
  assert_eq!(row_li.len(), 1);
  assert_eq!(
    row_li[0].0,
    zset_bct_entry_key(org(), phys(), version, 1, &level_one_new, 0)
  );
  assert_eq!(row_li[0].1, encode_cell(5, 50));
}

#[test]
fn duplicate_create_over_live_node_reports_corruption() {
  let f = fixture();
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(1.0, b"seed".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let version = f.version(b"z");
  set_bct_enabled(&f, version, true);
  let sortable = zset_sortable_encode(3.0);
  let start = zset_bct_order_key(sortable, b"live");
  seed_node(&f, version, 1, &start, 0, (3, 30));
  for preload in [true, false] {
    let err = block_on(
      f.store
        .zset_bct_probe_create_conflict(b"z", version, 1, &start, preload),
    )
    .unwrap_err();
    assert!(matches!(err, Error::CorruptZSet));
    let row_li = bct_row_li(&f, version, 1, &start);
    assert_eq!(row_li.len(), 1);
    assert_eq!(row_li[0].1, encode_cell(3, 30));
  }
}

#[test]
fn probe_rejects_stale_version_and_disabled_tree() {
  let f = fixture();
  block_on(f.store.zadd(
    b"z",
    &[ZItem::new(1.0, b"seed".to_vec())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let version = f.version(b"z");
  set_bct_enabled(&f, version, true);
  let sortable = zset_sortable_encode(4.0);
  let old_start = zset_bct_order_key(sortable, b"old");
  let new_start = zset_bct_order_key(sortable, b"new");
  seed_node(&f, version, 0, &old_start, 0, (5, 50));

  let err = block_on(
    f.store
      .zset_bct_probe_rekey(b"z", version + 1, 0, &old_start, &new_start),
  )
  .unwrap_err();
  assert!(matches!(err, Error::CorruptZSet));
  assert_eq!(bct_row_li(&f, version, 0, &old_start).len(), 1);
  assert!(bct_row_li(&f, version, 0, &new_start).is_empty());

  let err = block_on(
    f.store
      .zset_bct_probe_create_conflict(b"z", version, 0, &old_start, false),
  )
  .unwrap_err();
  assert!(matches!(err, Error::CorruptZSet));

  set_bct_enabled(&f, version, false);
  let err = block_on(
    f.store
      .zset_bct_probe_rekey(b"z", version, 0, &old_start, &new_start),
  )
  .unwrap_err();
  assert!(matches!(err, Error::CorruptZSet));
  assert_eq!(bct_row_li(&f, version, 0, &old_start).len(), 1);
  assert!(bct_row_li(&f, version, 0, &new_start).is_empty());
}
