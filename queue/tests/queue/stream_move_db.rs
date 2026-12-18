//! Cross-database move and copy of streams with independent group versions.

use anydb_base::DatabaseId;
use anydb_kv::TiKvTxn;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, Error, GroupReadId, GroupStart, IdBound, PendingRangeCfg, QueueCfg, StreamId, TrimBy,
  TrimCfg, ValkeyQueue, XAddCfg, XReadGroupCfg, decode_stream_segment_version,
};
use anydb_valkey_store::{
  Error as StoreError, MoveCfg, NoHook, PhysDb, SubTag, TxnHook, ValkeyKeyspace, ValkeyMeta,
  ValkeyStore, consumer_meta_version, db_end, db_prefix, group_meta_version_li, parse_version_key,
  sub_key, version_end, version_start,
};

use super::support::{block_on, now_ms, org, v};

fn phys(db: DatabaseId) -> PhysDb {
  PhysDb::identity(db.get())
}

struct Fixture {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

impl Fixture {
  fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  fn client(&self) -> MockTiKvClient {
    MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone())
  }

  fn queue(&self, db: DatabaseId) -> ValkeyQueue<MockTiKvClient> {
    ValkeyQueue::new(
      self.client(),
      self.keyspace.clone(),
      org(),
      db,
      QueueCfg::default(),
    )
    .expect("queue")
    .with_clock(now_ms)
  }

  fn store(&self, db: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), org(), db)
      .expect("store")
      .with_clock(now_ms)
  }

  fn meta(&self, store: &ValkeyStore<MockTiKvClient>, key: &[u8]) -> ValkeyMeta {
    let view = block_on(store.snapshot_view()).expect("snapshot");
    block_on(store.fetch_meta_view(&view, &[key.to_vec()]))
      .expect("fetch")
      .pop()
      .flatten()
      .expect("meta")
  }

  fn drain(&self, store: &ValkeyStore<MockTiKvClient>) {
    loop {
      let drain = block_on(store.drain_gc(usize::MAX)).expect("drain");
      if drain.task_cnt == 0 {
        break;
      }
    }
  }
}

fn add(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], idx: u64) {
  block_on(queue.xadd(
    key,
    AddId::Explicit(StreamId::new(idx, 0)),
    &[v("f"), v("v")],
    &XAddCfg::default(),
  ))
  .expect("xadd");
}

/// Reads every current entry into one consumer group so they become pending.
fn read_all(
  queue: &ValkeyQueue<MockTiKvClient>,
  key: &[u8],
  group: &str,
  consumer: &str,
) -> Vec<StreamId> {
  block_on(queue.xreadgroup(
    group.as_bytes(),
    consumer.as_bytes(),
    &[key.to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg {
      count: Some(100),
      block: None,
      noack: false,
    },
  ))
  .expect("xreadgroup")
  .expect("entries")
  .into_iter()
  .next()
  .expect("stream")
  .entry_li
  .into_iter()
  .map(|entry| entry.id)
  .collect()
}

/// Collects every independent version referenced by one stream version.
fn group_version_li(
  store: &ValkeyStore<MockTiKvClient>,
  db: DatabaseId,
  stream_version: u64,
) -> Vec<u64> {
  let view = block_on(store.snapshot_view()).expect("snapshot");
  let phys = phys(db);
  let begin = sub_key(org(), phys, stream_version, SubTag::Group, b"");
  let mut end = begin.clone();
  end.pop();
  end.push(SubTag::Group.tag() + 1);
  let pair_li = block_on(store.view_scan_phys(&view, phys, &begin, &end, 1_024)).expect("scan");
  let mut out = Vec::new();
  for (key, raw) in pair_li {
    let parsed = parse_version_key(&key).expect("version key");
    if parsed.payload.first() == Some(&b'M') {
      let (group_version, consumer_version_li) = group_meta_version_li(&raw).expect("group meta");
      out.push(group_version);
      out.extend(consumer_version_li);
    } else if parsed.payload.first() == Some(&b'C') {
      out.push(consumer_meta_version(&raw).expect("consumer meta"));
    } else if parsed.payload.first() == Some(&b'S') {
      out.push(decode_stream_segment_version(&raw).expect("segment version"));
    }
  }
  out.sort_unstable();
  out.dedup();
  out
}

fn range_empty(store: &ValkeyStore<MockTiKvClient>, db: DatabaseId, version: u64) -> bool {
  let view = block_on(store.snapshot_view()).expect("snapshot");
  let phys = phys(db);
  let begin = version_start(org(), phys, version);
  let end = version_end(org(), phys, version);
  block_on(store.view_scan_phys(&view, phys, &begin, &end, 1_024))
    .expect("scan")
    .is_empty()
}

/// Rejects the metadata commit of a move, after the row pages were copied.
struct RejectHook;

impl TxnHook<MockTiKvClient> for RejectHook {
  type Error = StoreError;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, StoreError> {
    Err(StoreError::BadOption)
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), StoreError> {
    Ok(())
  }
}

#[test]
fn move_stream_relocates_group_and_consumer_versions() {
  let fx = Fixture::new();
  let src_db = DatabaseId::new(0);
  let dst_db = DatabaseId::new(5);
  let src = fx.queue(src_db);
  add(&src, b"s", 1);
  add(&src, b"s", 2);
  add(&src, b"s", 3);
  assert!(
    block_on(src.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap()
  );
  let id_li = read_all(&src, b"s", "g", "c1");
  assert_eq!(id_li.len(), 3);
  let pending = block_on(src.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 3);

  let src_store = fx.store(src_db);
  let meta = fx.meta(&src_store, b"s");
  let old_sub_li = group_version_li(&src_store, src_db, meta.version);
  assert!(!old_sub_li.is_empty());

  assert!(block_on(src_store.move_to_db(b"s", dst_db, b"s2", false)).unwrap());

  let dst = fx.queue(dst_db);
  assert_eq!(block_on(dst.xlen(b"s2")).unwrap(), 3);
  let moved = block_on(dst.xpending(b"s2", b"g")).unwrap();
  assert_eq!(moved.cnt, 3);
  assert_eq!(block_on(dst.xack(b"s2", b"g", &id_li)).unwrap(), 3);
  assert_eq!(block_on(dst.xpending(b"s2", b"g")).unwrap().cnt, 0);
  // A moved group keeps delivering new entries after the relocation.
  add(&dst, b"s2", 4);
  let new_id_li = read_all(&dst, b"s2", "g", "c2");
  assert_eq!(new_id_li, vec![StreamId::new(4, 0)]);

  // The source version and every independent sub-version is reclaimed.
  fx.drain(&src_store);
  assert!(range_empty(&src_store, src_db, meta.version));
  for version in old_sub_li {
    assert!(range_empty(&src_store, src_db, version));
  }
}

#[test]
fn copy_stream_keeps_source_groups_and_relocates_target_versions() {
  let fx = Fixture::new();
  let src_db = DatabaseId::new(0);
  let dst_db = DatabaseId::new(9);
  let src = fx.queue(src_db);
  add(&src, b"s", 1);
  add(&src, b"s", 2);
  assert!(
    block_on(src.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap()
  );
  let id_li = read_all(&src, b"s", "g", "c1");
  assert_eq!(block_on(src.xpending(b"s", b"g")).unwrap().cnt, 2);

  let src_store = fx.store(src_db);
  assert!(block_on(src_store.copy_to_db(b"s", dst_db, b"s2", false)).unwrap());

  let dst_store = fx.store(dst_db);
  let dst_meta = fx.meta(&dst_store, b"s2");
  let moved_sub_li = group_version_li(&dst_store, dst_db, dst_meta.version);
  assert!(!moved_sub_li.is_empty());
  let dst = fx.queue(dst_db);
  assert_eq!(block_on(dst.xpending(b"s2", b"g")).unwrap().cnt, 2);
  assert_eq!(block_on(dst.xack(b"s2", b"g", &id_li)).unwrap(), 2);
  // The source keeps its own pending list and stays fully readable.
  assert_eq!(block_on(src.xpending(b"s", b"g")).unwrap().cnt, 2);
  assert_eq!(block_on(src.xlen(b"s")).unwrap(), 2);
}

#[test]
fn replacing_a_target_stream_reclaims_its_old_group_versions() {
  let fx = Fixture::new();
  let src_db = DatabaseId::new(0);
  let dst_db = DatabaseId::new(11);
  let src = fx.queue(src_db);
  add(&src, b"s", 1);
  add(&src, b"s", 2);
  assert!(
    block_on(src.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap()
  );
  read_all(&src, b"s", "g", "c1");

  let dst = fx.queue(dst_db);
  add(&dst, b"s2", 10);
  assert!(
    block_on(dst.xgroup_create(b"s2", b"old", GroupStart::Id(StreamId::ZERO), false, None))
      .unwrap()
  );
  read_all(&dst, b"s2", "old", "oldc");

  let dst_store = fx.store(dst_db);
  let old_meta = fx.meta(&dst_store, b"s2");
  let old_sub_li = group_version_li(&dst_store, dst_db, old_meta.version);
  assert!(!old_sub_li.is_empty());

  let src_store = fx.store(src_db);
  assert!(block_on(src_store.move_to_db(b"s", dst_db, b"s2", true)).unwrap());

  let dst = fx.queue(dst_db);
  let group_li = block_on(dst.xinfo_groups(b"s2")).unwrap();
  assert_eq!(group_li.len(), 1);
  assert_eq!(group_li[0].name, b"g".to_vec());
  assert!(matches!(
    block_on(dst.xpending(b"s2", b"old")),
    Err(Error::NoGroup)
  ));
  assert_eq!(block_on(dst.xpending(b"s2", b"g")).unwrap().cnt, 2);

  fx.drain(&dst_store);
  assert!(range_empty(&dst_store, dst_db, old_meta.version));
  for version in old_sub_li {
    assert!(range_empty(&dst_store, dst_db, version));
  }
  // The relocated rows are untouched by the reclaim of the replaced target.
  assert_eq!(block_on(dst.xpending(b"s2", b"g")).unwrap().cnt, 2);
}

#[test]
fn failed_stream_move_reclaims_the_relocated_group_version() {
  let fx = Fixture::new();
  let src_db = DatabaseId::new(0);
  let dst_db = DatabaseId::new(17);
  let src = fx.queue(src_db);
  add(&src, b"s", 1);
  add(&src, b"s", 2);
  assert!(
    block_on(src.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap()
  );
  let id_li = read_all(&src, b"s", "g", "c1");
  assert_eq!(id_li.len(), 2);

  let src_store = fx.store(src_db);
  let src_meta = fx.meta(&src_store, b"s");
  let relocated_cnt = group_version_li(&src_store, src_db, src_meta.version)
    .into_iter()
    .filter(|version| *version != 0)
    .count();

  let res: Result<bool, StoreError> = block_on(src_store.move_to_db_with_hook(
    b"s",
    dst_db,
    b"s2",
    MoveCfg {
      replace: false,
      src_hook: &NoHook,
      dst_hook: &RejectHook,
    },
  ));
  assert!(matches!(res, Err(StoreError::BadOption)));

  // The copied page rows exist before the drain proves the reclaim covers the
  // main version and every relocated group and consumer version.
  let dst_store = fx.store(dst_db);
  let view = block_on(dst_store.snapshot_view()).unwrap();
  let begin = db_prefix(org(), phys(dst_db));
  let end = db_end(org(), phys(dst_db));
  let before =
    block_on(dst_store.view_scan_phys(&view, phys(dst_db), &begin, &end, 4_096)).unwrap();
  assert!(!before.is_empty());

  let drain = block_on(dst_store.drain_gc(usize::MAX)).unwrap();
  assert_eq!(drain.task_cnt, relocated_cnt + 1);
  let view = block_on(dst_store.snapshot_view()).unwrap();
  let after = block_on(dst_store.view_scan_phys(&view, phys(dst_db), &begin, &end, 4_096)).unwrap();
  assert!(after.is_empty());
  // The aborted move leaves the source stream fully readable.
  assert_eq!(block_on(src.xlen(b"s")).unwrap(), 2);
  assert_eq!(block_on(src.xpending(b"s", b"g")).unwrap().cnt, 2);
}

/// Keeps the unused import of the pending-range configuration meaningful.
#[test]
fn pending_range_still_reads_the_relocated_index() {
  let fx = Fixture::new();
  let src_db = DatabaseId::new(0);
  let dst_db = DatabaseId::new(13);
  let src = fx.queue(src_db);
  add(&src, b"s", 1);
  assert!(
    block_on(src.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap()
  );
  read_all(&src, b"s", "g", "c1");
  let src_store = fx.store(src_db);
  assert!(block_on(src_store.move_to_db(b"s", dst_db, b"s2", false)).unwrap());
  let dst = fx.queue(dst_db);
  let cfg = PendingRangeCfg {
    idle_ms: None,
    start: IdBound::Minus,
    end: IdBound::Plus,
    count: 10,
    consumer: None,
  };
  let row_li = block_on(dst.xpending_range(b"s2", b"g", &cfg)).unwrap();
  assert_eq!(row_li.len(), 1);
  assert_eq!(row_li[0].consumer, b"c1".to_vec());
}

#[test]
fn move_stream_relocates_trimmed_segments_and_reclaims_old_versions() {
  let fx = Fixture::new();
  let src_db = DatabaseId::new(0);
  let dst_db = DatabaseId::new(19);
  let src = fx.queue(src_db);
  for idx in 1..=2_300_u64 {
    add(&src, b"s", idx);
  }
  let removed = block_on(src.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(500),
      approx: false,
      limit: None,
    },
  ))
  .unwrap();
  assert_eq!(removed, 1_800);
  assert!(
    block_on(src.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap()
  );
  let pending_id_li = read_all(&src, b"s", "g", "c1");
  assert_eq!(pending_id_li.len(), 100);

  let src_store = fx.store(src_db);
  fx.drain(&src_store);
  let src_meta = fx.meta(&src_store, b"s");
  let old_sub_li = group_version_li(&src_store, src_db, src_meta.version);
  assert!(old_sub_li.len() >= 2);

  assert!(block_on(src_store.move_to_db(b"s", dst_db, b"s2", false)).unwrap());

  let dst = fx.queue(dst_db);
  assert_eq!(block_on(dst.xlen(b"s2")).unwrap(), 500);
  let entry_li = block_on(dst.xrange(b"s2", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_li.first().map(|entry| entry.id),
    Some(StreamId::new(1_801, 0))
  );
  assert_eq!(
    entry_li.last().map(|entry| entry.id),
    Some(StreamId::new(2_300, 0))
  );
  assert_eq!(block_on(dst.xpending(b"s2", b"g")).unwrap().cnt, 100);

  fx.drain(&src_store);
  assert!(range_empty(&src_store, src_db, src_meta.version));
  for version in old_sub_li {
    assert!(range_empty(&src_store, src_db, version));
  }
}

#[test]
fn copy_stream_relocates_trimmed_segments_without_touching_source() {
  let fx = Fixture::new();
  let src_db = DatabaseId::new(0);
  let dst_db = DatabaseId::new(23);
  let src = fx.queue(src_db);
  for idx in 1..=2_200_u64 {
    add(&src, b"s", idx);
  }
  let removed = block_on(src.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MinId(StreamId::new(1_500, 0)),
      approx: false,
      limit: None,
    },
  ))
  .unwrap();
  assert_eq!(removed, 1_499);
  assert!(
    block_on(src.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap()
  );
  read_all(&src, b"s", "g", "c1");

  let src_store = fx.store(src_db);
  fx.drain(&src_store);
  assert!(block_on(src_store.copy_to_db(b"s", dst_db, b"s2", false)).unwrap());

  let dst = fx.queue(dst_db);
  assert_eq!(block_on(dst.xlen(b"s2")).unwrap(), 701);
  let entry_li = block_on(dst.xrange(b"s2", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_li.first().map(|entry| entry.id),
    Some(StreamId::new(1_500, 0))
  );
  assert_eq!(
    entry_li.last().map(|entry| entry.id),
    Some(StreamId::new(2_200, 0))
  );
  // The source keeps its own segments, pending list and entry rows.
  assert_eq!(block_on(src.xlen(b"s")).unwrap(), 701);
  assert_eq!(block_on(src.xpending(b"s", b"g")).unwrap().cnt, 100);
}
