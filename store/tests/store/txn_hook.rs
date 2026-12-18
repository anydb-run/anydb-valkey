//! Single-transaction hook contract of the data commands.

use core::cell::Cell;
use std::cell::RefCell;

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::TiKvTxn;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, Expire, GcDrain, GcTask, KeyValue, MoveCfg, NoHook, PhysDb, STRING_CHUNK_BYTES, SetCfg,
  TxnHook, ValkeyKeyspace, ValkeyStore, decode_meta, gc_queue_end, gc_queue_prefix, meta_key,
};

use super::fixture::block_on;

thread_local! {
  static COPY_NOW: Cell<u64> = const { Cell::new(1_000_000) };
}

fn copy_now() -> u64 {
  COPY_NOW.with(Cell::get)
}

fn store() -> ValkeyStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  ValkeyStore::new(client, keyspace, OrgId::new(1), DatabaseId::new(2)).unwrap()
}

/// Hook that rejects every transaction before its commit.
struct FailHook;

/// Hook whose transaction commits and whose post-commit flush then fails.
struct FlushFailHook;

impl TxnHook<MockTiKvClient> for FlushFailHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    Ok(vec![Box::from("vec")])
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Err(Error::BadOption)
  }
}

impl TxnHook<MockTiKvClient> for FailHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    Err(Error::BadOption)
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

/// Hook that records the two phases of one data transaction.
#[derive(Default)]
struct CountingHook {
  attach_cnt: Cell<usize>,
  commit_cnt: Cell<usize>,
}

impl TxnHook<MockTiKvClient> for CountingHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self.attach_cnt.set(self.attach_cnt.get() + key_li.len());
    Ok(vec![Box::from("vec")])
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> Result<(), Error> {
    self.commit_cnt.set(self.commit_cnt.get() + name_li.len());
    Ok(())
  }
}

/// Hook that records every key reported by `attach`.
#[derive(Default)]
struct KeyRecordHook {
  key_li: RefCell<Vec<Vec<u8>>>,
}

impl TxnHook<MockTiKvClient> for KeyRecordHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self
      .key_li
      .borrow_mut()
      .extend(key_li.iter().map(|key| key.to_vec()));
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

/// Hook that owns one index name and rejects a name from another database.
struct NameHook {
  name: &'static str,
  key_li: RefCell<Vec<Vec<u8>>>,
  name_li: RefCell<Vec<Box<str>>>,
}

impl NameHook {
  fn new(name: &'static str) -> Self {
    Self {
      name,
      key_li: RefCell::new(Vec::new()),
      name_li: RefCell::new(Vec::new()),
    }
  }
}

impl TxnHook<MockTiKvClient> for NameHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self
      .key_li
      .borrow_mut()
      .extend(key_li.iter().map(|key| key.to_vec()));
    Ok(vec![Box::from(self.name)])
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> Result<(), Error> {
    if name_li.iter().any(|name| name.as_ref() != self.name) {
      return Err(Error::BadOption);
    }
    self.name_li.borrow_mut().extend(name_li.iter().cloned());
    Ok(())
  }
}

fn store_in(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  db_id: DatabaseId,
) -> ValkeyStore<MockTiKvClient> {
  let client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  ValkeyStore::new(client, keyspace.clone(), OrgId::new(1), db_id)
    .unwrap()
    .with_clock(copy_now)
}

fn raw_value(cluster: &MockCluster, keyspace: &ValkeyKeyspace, logical: &[u8]) -> Option<Vec<u8>> {
  cluster.get_value(&keyspace.pack(logical), cluster.tso_one())
}

fn copy_store() -> ValkeyStore<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  store_in(&cluster, &keyspace, DatabaseId::new(2))
}

#[test]
fn copy_early_exit_reports_only_the_containers_it_dropped() {
  let store = copy_store();
  block_on(store.set(b"dst", b"keep", SetCfg::default())).unwrap();
  // The source is written before the clock advances past its deadline.
  COPY_NOW.with(|now| now.set(1_000));
  block_on(store.set(
    b"src",
    b"gone",
    SetCfg {
      expire: Some(Expire::Px(10)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  COPY_NOW.with(|now| now.set(2_000));

  let hook = KeyRecordHook::default();
  let res: Result<bool, Error> = block_on(store.copy_with_hook(b"src", b"dst", false, &hook));
  assert!(!res.unwrap());
  assert_eq!(
    hook.key_li.borrow().as_slice(),
    &[b"src".to_vec()],
    "the hook must clean the expired source instead of the untouched target"
  );

  // An absent source stages no mutation, so the live target never reaches the
  // hook at all.
  let absent_hook = KeyRecordHook::default();
  let res: Result<bool, Error> =
    block_on(store.copy_with_hook(b"absent", b"dst", false, &absent_hook));
  assert!(!res.unwrap());
  assert!(absent_hook.key_li.borrow().is_empty());
}

#[test]
fn hook_failure_rolls_back_the_container_write() {
  let store = store();
  let pair_li: Vec<KeyValue> = vec![(b"title".to_vec(), b"never".to_vec())];
  let res: Result<u64, Error> = block_on(store.hset_with_hook(b"doc:1", &pair_li, &FailHook));
  assert!(matches!(res, Err(Error::BadOption)));
  assert_eq!(
    block_on(store.hget(b"doc:1", b"title")).unwrap(),
    None,
    "a rejected hook must keep the staged container rows invisible"
  );
}

#[test]
fn hook_runs_once_inside_the_data_transaction() {
  let store = store();
  let hook = CountingHook::default();
  let pair_li: Vec<KeyValue> = vec![(b"title".to_vec(), b"kept".to_vec())];
  let res: Result<u64, Error> = block_on(store.hset_with_hook(b"doc:1", &pair_li, &hook));
  assert_eq!(res.unwrap(), 1);
  assert_eq!(hook.attach_cnt.get(), 1);
  assert_eq!(hook.commit_cnt.get(), 1);
  assert_eq!(
    block_on(store.hget(b"doc:1", b"title")).unwrap(),
    Some(b"kept".to_vec())
  );
}

#[test]
fn hook_failure_aborts_a_delete_before_it_commits() {
  let store = store();
  block_on(store.set(b"doc:1", b"value", Default::default())).unwrap();
  let res: Result<u64, Error> = block_on(store.del_with_hook(&[b"doc:1".to_vec()], &FailHook));
  assert!(matches!(res, Err(Error::BadOption)));
  assert_eq!(
    block_on(store.get(b"doc:1")).unwrap(),
    Some(b"value".to_vec()),
    "a rejected hook must keep the container alive"
  );
}

#[test]
fn copy_after_commit_failure_keeps_the_committed_version() {
  let store = copy_store();
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"src", &big, SetCfg::default())).unwrap();

  let res: Result<bool, Error> =
    block_on(store.copy_with_hook(b"src", b"dst", false, &FlushFailHook));
  assert!(
    res.unwrap(),
    "a post-commit flush failure is not a copy failure"
  );
  assert_eq!(store.commit_warn_cnt(), 2);
  assert_eq!(store.commit_warn_name_li(), vec![Box::from("vec")]);
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    Some(big.clone()),
    "a post-commit hook failure must not hide the committed copy"
  );
  assert_eq!(
    block_on(store.drain_gc(8)).unwrap(),
    GcDrain::default(),
    "a committed destination version must never reach the GC queue"
  );
  assert_eq!(block_on(store.get(b"dst")).unwrap(), Some(big));
}

#[test]
fn rename_after_commit_failure_keeps_the_committed_rename() {
  let store = store();
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"src", &big, SetCfg::default())).unwrap();

  let res: Result<(), Error> = block_on(store.rename_with_hook(b"src", b"dst", &FlushFailHook));
  assert!(
    res.is_ok(),
    "a post-commit flush failure is not a rename failure, got {res:?}"
  );
  assert_eq!(store.commit_warn_cnt(), 2);
  assert_eq!(store.commit_warn_name_li(), vec![Box::from("vec")]);
  assert_eq!(
    block_on(store.get(b"src")).unwrap(),
    None,
    "the committed rename must remove the source metadata"
  );
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    Some(big.clone()),
    "a post-commit hook failure must not hide the committed rename"
  );
  assert_eq!(
    block_on(store.drain_gc(8)).unwrap(),
    GcDrain::default(),
    "the rename keeps the source version for the target and queues no GC"
  );
  assert_eq!(block_on(store.get(b"dst")).unwrap(), Some(big));
}

#[test]
fn copy_to_db_after_commit_failure_keeps_the_committed_version() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let src = store_in(&cluster, &keyspace, DatabaseId::new(2));
  let dst_db = DatabaseId::new(3);
  let dst = store_in(&cluster, &keyspace, dst_db);
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(src.set(b"src", &big, SetCfg::default())).unwrap();

  let res: Result<bool, Error> =
    block_on(src.copy_to_db_with_hook(b"src", dst_db, b"dst", false, &FlushFailHook));
  assert!(
    res.unwrap(),
    "a post-commit flush failure is not a copy failure"
  );
  assert_eq!(src.commit_warn_cnt(), 2);
  assert_eq!(src.commit_warn_name_li(), vec![Box::from("vec")]);
  assert_eq!(
    block_on(dst.get(b"dst")).unwrap(),
    Some(big.clone()),
    "a post-commit hook failure must not hide the committed copy"
  );
  assert_eq!(
    block_on(dst.drain_gc(8)).unwrap(),
    GcDrain::default(),
    "a committed destination version must never reach the GC queue"
  );
  assert_eq!(block_on(dst.get(b"dst")).unwrap(), Some(big));
}

#[test]
fn move_hook_routes_each_flush_list_to_its_own_database() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let src = store_in(&cluster, &keyspace, DatabaseId::new(0));
  let src_hook = NameHook::new("src_idx");
  let dst_hook = NameHook::new("dst_idx");
  block_on(src.set(b"alpha", b"value", SetCfg::default())).unwrap();

  let res: Result<bool, Error> = block_on(src.move_to_db_with_hook(
    b"alpha",
    DatabaseId::new(3),
    b"beta",
    MoveCfg {
      replace: false,
      src_hook: &src_hook,
      dst_hook: &dst_hook,
    },
  ));
  assert!(res.unwrap());
  // Each side only sees the key it owns.
  assert_eq!(src_hook.key_li.borrow().as_slice(), &[b"alpha".to_vec()]);
  assert_eq!(dst_hook.key_li.borrow().as_slice(), &[b"beta".to_vec()]);
  // Each side only receives the flush names of its own indexes; the old
  // combined list made one side look up an index it never created.
  assert_eq!(
    src_hook.name_li.borrow().as_slice(),
    &[Box::from("src_idx")]
  );
  assert_eq!(
    dst_hook.name_li.borrow().as_slice(),
    &[Box::from("dst_idx")]
  );
}

/// Creates an external container under `key` that expired at the fixture clock.
fn seed_expired_external(store: &ValkeyStore<MockTiKvClient>, key: &[u8]) {
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  COPY_NOW.with(|now| now.set(1_000));
  block_on(store.set(
    key,
    &big,
    SetCfg {
      expire: Some(Expire::Px(10)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  COPY_NOW.with(|now| now.set(2_000));
}

#[test]
fn move_cleans_an_expired_destination_through_the_dst_hook() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let src = store_in(&cluster, &keyspace, DatabaseId::new(2));
  let dst = store_in(&cluster, &keyspace, DatabaseId::new(3));
  seed_expired_external(&dst, b"d");
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(src.set(b"s", &big, SetCfg::default())).unwrap();

  let src_hook = KeyRecordHook::default();
  let dst_hook = KeyRecordHook::default();
  let res: Result<bool, Error> = block_on(src.move_to_db_with_hook(
    b"s",
    DatabaseId::new(3),
    b"d",
    MoveCfg {
      replace: false,
      src_hook: &src_hook,
      dst_hook: &dst_hook,
    },
  ));
  assert!(res.unwrap());
  assert_eq!(src_hook.key_li.borrow().as_slice(), &[b"s".to_vec()]);
  // The expired destination was dropped before the publication, so the
  // destination hook has to remove it in the same transaction.
  assert_eq!(dst_hook.key_li.borrow().as_slice(), &[b"d".to_vec()]);
}

#[test]
fn move_same_name_routes_both_hooks() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let src = store_in(&cluster, &keyspace, DatabaseId::new(2));
  let dst = store_in(&cluster, &keyspace, DatabaseId::new(3));
  seed_expired_external(&dst, b"k");
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(src.set(b"k", &big, SetCfg::default())).unwrap();

  let src_hook = KeyRecordHook::default();
  let dst_hook = KeyRecordHook::default();
  let res: Result<bool, Error> = block_on(src.move_to_db_with_hook(
    b"k",
    DatabaseId::new(3),
    b"k",
    MoveCfg {
      replace: false,
      src_hook: &src_hook,
      dst_hook: &dst_hook,
    },
  ));
  assert!(res.unwrap());
  assert_eq!(src_hook.key_li.borrow().as_slice(), &[b"k".to_vec()]);
  assert_eq!(dst_hook.key_li.borrow().as_slice(), &[b"k".to_vec()]);
}

#[test]
fn move_same_name_early_exit_keeps_the_source() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let src = store_in(&cluster, &keyspace, DatabaseId::new(2));
  let dst = store_in(&cluster, &keyspace, DatabaseId::new(3));
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(src.set(b"k", &big, SetCfg::default())).unwrap();
  block_on(dst.set(b"k", b"live", SetCfg::default())).unwrap();

  let res: Result<bool, Error> = block_on(src.move_to_db_with_hook(
    b"k",
    DatabaseId::new(3),
    b"k",
    MoveCfg {
      replace: false,
      src_hook: &NoHook,
      dst_hook: &NoHook,
    },
  ));
  assert!(!res.unwrap());
  assert_eq!(block_on(src.get(b"k")).unwrap(), Some(big));
  assert_eq!(block_on(dst.get(b"k")).unwrap(), Some(b"live".to_vec()));
}

#[test]
fn copy_inline_source_reclaims_an_expired_external_destination() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store = store_in(&cluster, &keyspace, DatabaseId::new(2));
  let org = OrgId::new(1);
  let db_id = DatabaseId::new(2);

  COPY_NOW.with(|now| now.set(1_000));
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(
    b"dst",
    &big,
    SetCfg {
      expire: Some(Expire::Px(10)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  let old = decode_meta(
    &raw_value(
      &cluster,
      &keyspace,
      &meta_key(org, PhysDb::identity(db_id.get()), b"dst"),
    )
    .unwrap(),
  )
  .unwrap();
  assert!(old.owns_external_rows());

  // Advancing past the deadline leaves only the external rows of the old
  // destination reachable, and those rows need a GC task of their own.
  COPY_NOW.with(|now| now.set(2_000));
  block_on(store.set(b"src", b"inline", SetCfg::default())).unwrap();

  let res: Result<bool, Error> = block_on(store.copy_with_hook(b"src", b"dst", false, &NoHook));
  assert!(res.unwrap());
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    Some(b"inline".to_vec())
  );

  // The task is found by its version inside the time-ordered queue, whose key
  // carries the enqueue stamp the copy recorded.
  let dst_phys = PhysDb::identity(db_id.get());
  let queue_prefix = keyspace.pack(&gc_queue_prefix(org, dst_phys));
  let queue_end = keyspace.pack(&gc_queue_end(org, dst_phys));
  let queued = |ts: u64| {
    cluster
      .scan_range(&queue_prefix, &queue_end, ts, 64)
      .iter()
      .any(|(_, value)| GcTask::decode(value).is_ok_and(|task| task.version.get() == old.version))
  };
  assert!(
    queued(cluster.tso_one()),
    "the expired external destination version must be queued for GC"
  );
  assert_eq!(block_on(store.drain_gc(8)).unwrap().task_cnt, 1);
  assert!(!queued(cluster.tso_one()));
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    Some(b"inline".to_vec())
  );
}
