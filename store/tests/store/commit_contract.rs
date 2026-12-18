//! Commit contract: database-map lease rejection and post-commit flush failures.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{DatabaseId, TSO_LOGICAL_BIT};
use anydb_kv::{KvClient, KvResult, TiKvTxn};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, Expire, GC_GRACE_MS, GcDrain, KeyValue, MoveCfg, PhysDb, STRING_CHUNK_BYTES, SetCfg,
  TxnHook, ValkeyKeyspace, ValkeyStore, gc_queue_end, gc_queue_prefix, meta_key,
};

use super::fixture::{block_on, db, install_noop_expire_hook, org};
use crate::support::{KvClientHook, ProxyKvClient};

/// Client that pushes every timestamp after the transaction start two lease
/// windows into the past while the commit lands at the real cluster timestamp.
pub(super) type StaleLeaseClient = ProxyKvClient<LeaseHook>;

#[derive(Clone)]
pub(super) struct LeaseHook {
  arm: Rc<LeaseArm>,
}

/// Arming state of the stale-lease client.
pub(super) struct LeaseArm {
  armed: Cell<bool>,
  call_cnt: Cell<u64>,
  stale_from: Cell<u64>,
}

impl LeaseArm {
  pub(super) fn new(armed: bool) -> Self {
    Self {
      armed: Cell::new(armed),
      call_cnt: Cell::new(0),
      stale_from: Cell::new(2),
    }
  }

  pub(super) fn arm_stale_from(&self, stale_from: u64) {
    self.call_cnt.set(0);
    self.stale_from.set(stale_from);
    self.armed.set(true);
  }

  pub(super) fn disarm(&self) {
    self.armed.set(false);
  }
}

impl StaleLeaseClient {
  pub(super) fn new_stale(inner: MockTiKvClient) -> Self {
    ProxyKvClient::new(
      inner,
      LeaseHook {
        arm: Rc::new(LeaseArm::new(true)),
      },
    )
  }

  pub(super) fn armed(inner: MockTiKvClient, arm: Rc<LeaseArm>) -> Self {
    ProxyKvClient::new(inner, LeaseHook { arm })
  }

  fn lease_tso() -> u64 {
    GC_GRACE_MS << TSO_LOGICAL_BIT
  }
}

impl KvClientHook for LeaseHook {
  async fn on_tso(&self, inner: &MockTiKvClient) -> KvResult<u64> {
    let ts = inner.tso().await?;
    if !self.arm.armed.get() {
      return Ok(ts);
    }
    let call = self.arm.call_cnt.get().saturating_add(1);
    self.arm.call_cnt.set(call);
    if call >= self.arm.stale_from.get() {
      return Ok(ts.saturating_sub(StaleLeaseClient::lease_tso() * 2));
    }
    Ok(ts)
  }
}

/// Hook whose first `fail_cnt` post-commit flushes fail.
struct FlakyFlushHook {
  fail_cnt: usize,
  call_cnt: Cell<usize>,
}

impl FlakyFlushHook {
  fn new(fail_cnt: usize) -> Self {
    Self {
      fail_cnt,
      call_cnt: Cell::new(0),
    }
  }
}

impl<B: KvClient> TxnHook<B> for FlakyFlushHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<B>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    Ok(vec![Box::from("vec")])
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    let call = self.call_cnt.get().saturating_add(1);
    self.call_cnt.set(call);
    if call <= self.fail_cnt {
      return Err(Error::BadOption);
    }
    Ok(())
  }
}

/// Hook that reports a pending index list without any flush name of its own.
struct PendingFailHook;

impl<B: KvClient> TxnHook<B> for PendingFailHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<B>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Err(Error::IndexPending {
      message: Box::from("pending flush"),
      name_li: vec![Box::from("pending_vec")],
    })
  }

  fn pending_name_li(&self, err: &Error) -> Vec<Box<str>> {
    match err {
      Error::IndexPending { name_li, .. } => name_li.clone(),
      _ => Vec::new(),
    }
  }
}

fn plain_store() -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  (store, cluster, keyspace)
}

/// Whether the GC queue of one physical database holds no task.
fn gc_queue_empty(cluster: &MockCluster, keyspace: &ValkeyKeyspace, phys: PhysDb) -> bool {
  let begin = keyspace.pack(&gc_queue_prefix(org(), phys));
  let end = keyspace.pack(&gc_queue_end(org(), phys));
  cluster
    .scan_range(&begin, &end, cluster.tso_one(), 64)
    .is_empty()
}

#[test]
fn commit_outside_the_db_map_lease_window_is_rejected() {
  let (store, cluster, keyspace) = plain_store();
  let inner = MockTiKvClient::new(cluster, keyspace.codec().clone());
  let stale = ValkeyStore::new(StaleLeaseClient::new_stale(inner), keyspace, org(), db()).unwrap();

  let err = block_on(stale.set(b"leased", b"value", SetCfg::default())).unwrap_err();
  assert!(
    matches!(err, Error::CommittedLeaseExpired),
    "a commit past the lease window must report the committed state, got {err:?}"
  );
  assert_eq!(
    block_on(store.get(b"leased")).unwrap(),
    Some(b"value".to_vec()),
    "the rejected acknowledgement still landed before the lease check"
  );
  assert!(
    !matches!(err, Error::DbEpochMismatch),
    "a committed write must not reuse the pre-commit fence error"
  );
}

#[test]
fn copy_commit_past_lease_keeps_the_committed_version() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let arm = Rc::new(LeaseArm::new(false));
  let client =
    StaleLeaseClient::armed(MockTiKvClient::new(cluster.clone(), codec), Rc::clone(&arm));
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"src", &big, SetCfg::default())).unwrap();
  arm.arm_stale_from(5);
  let res: Result<bool, Error> =
    block_on(store.copy_with_hook(b"src", b"dst", false, &anydb_valkey_store::NoHook));
  arm.disarm();
  assert!(
    matches!(res, Err(Error::CommittedLeaseExpired)),
    "a copy commit past the lease must report committed, got {res:?}"
  );
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    Some(big),
    "the committed destination version must stay readable"
  );
  assert!(
    gc_queue_empty(&cluster, &keyspace, PhysDb::identity(db().get())),
    "a committed destination version must never be queued for reclaim"
  );
}

#[test]
fn move_commit_past_lease_keeps_the_committed_version() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let arm = Rc::new(LeaseArm::new(false));
  let client =
    StaleLeaseClient::armed(MockTiKvClient::new(cluster.clone(), codec), Rc::clone(&arm));
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  let dst_db = DatabaseId::new(3);
  let dst = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), keyspace.codec().clone()),
    keyspace.clone(),
    org(),
    dst_db,
  )
  .unwrap();
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"src", &big, SetCfg::default())).unwrap();
  arm.arm_stale_from(5);
  let res: Result<bool, Error> = block_on(store.move_to_db_with_hook(
    b"src",
    dst_db,
    b"dst",
    MoveCfg {
      replace: false,
      src_hook: &anydb_valkey_store::NoHook,
      dst_hook: &anydb_valkey_store::NoHook,
    },
  ));
  arm.disarm();
  assert!(
    matches!(res, Err(Error::CommittedLeaseExpired)),
    "a move commit past the lease must report committed, got {res:?}"
  );
  assert_eq!(
    block_on(store.get(b"src")).unwrap(),
    None,
    "the committed move must have removed the source row"
  );
  assert_eq!(
    block_on(dst.get(b"dst")).unwrap(),
    Some(big),
    "the committed destination version must stay readable"
  );
  assert!(
    gc_queue_empty(&cluster, &keyspace, PhysDb::identity(dst_db.get())),
    "a committed destination version must never be queued for reclaim"
  );
}

#[test]
fn copy_precommit_lease_expiry_reports_unpublished_error() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let arm = Rc::new(LeaseArm::new(false));
  let client =
    StaleLeaseClient::armed(MockTiKvClient::new(cluster.clone(), codec), Rc::clone(&arm));
  let store = ValkeyStore::new(client, keyspace, org(), db()).unwrap();
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"src", &big, SetCfg::default())).unwrap();
  // The third timestamp is the pre-commit page fence, before publication.
  arm.arm_stale_from(3);
  let res: Result<bool, Error> =
    block_on(store.copy_with_hook(b"src", b"dst", false, &anydb_valkey_store::NoHook));
  arm.disarm();
  assert!(
    matches!(res, Err(Error::PrecommitLeaseExpired)),
    "a stale precommit page must report an unpublished error, got {res:?}"
  );
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    None,
    "the unpublished destination must stay invisible"
  );
}

#[test]
fn deferred_expiry_ignores_post_commit_lease_expiry() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let arm = Rc::new(LeaseArm::new(false));
  let client =
    StaleLeaseClient::armed(MockTiKvClient::new(cluster.clone(), codec), Rc::clone(&arm));
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  install_noop_expire_hook(&store);
  block_on(store.set(
    b"gone",
    b"value",
    SetCfg {
      expire: Some(Expire::Px(1)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  cluster.advance_physical_ms(10);
  assert_eq!(block_on(store.get(b"gone")).unwrap(), None);
  // The second timestamp is the lazy-expiry commit fence.
  arm.arm_stale_from(2);
  let drain = block_on(store.drain_gc(8)).unwrap();
  arm.disarm();
  assert_eq!(drain, GcDrain::default());
  assert_eq!(
    store.commit_warn_cnt(),
    1,
    "a post-commit lease expiry must warn instead of failing the cleanup"
  );
  let physical = keyspace.pack(&meta_key(org(), PhysDb::identity(db().get()), b"gone"));
  assert!(
    cluster.get_value(&physical, cluster.tso_one()).is_none(),
    "the committed cleanup must remove the expired metadata"
  );
}

#[test]
fn after_commit_failure_keeps_the_commit_and_records_a_warning() {
  let (store, _cluster, _keyspace) = plain_store();
  let hook = FlakyFlushHook::new(2);
  let pair_li: Vec<KeyValue> = vec![(b"title".to_vec(), b"kept".to_vec())];
  let res: Result<u64, Error> = block_on(store.hset_with_hook(b"doc:1", &pair_li, &hook));
  assert_eq!(
    res.unwrap(),
    1,
    "a post-commit flush failure is not a write failure"
  );
  assert_eq!(hook.call_cnt.get(), 2, "one compensating retry must run");
  assert_eq!(store.commit_warn_cnt(), 2);
  assert_eq!(store.commit_warn_name_li(), vec![Box::from("vec")]);
  assert_eq!(
    block_on(store.hget(b"doc:1", b"title")).unwrap(),
    Some(b"kept".to_vec())
  );

  // A later successful flush is still served normally after the warning.
  let res: Result<u64, Error> = block_on(store.hset_with_hook(b"doc:2", &pair_li, &hook));
  assert_eq!(res.unwrap(), 1);
  assert_eq!(hook.call_cnt.get(), 3);
  assert_eq!(store.commit_warn_cnt(), 2);
  assert_eq!(
    block_on(store.hget(b"doc:2", b"title")).unwrap(),
    Some(b"kept".to_vec())
  );
}

#[test]
fn after_commit_warning_reports_pending_index_names() {
  let (store, _cluster, _keyspace) = plain_store();
  let pair_li: Vec<KeyValue> = vec![(b"title".to_vec(), b"kept".to_vec())];
  let res: Result<u64, Error> =
    block_on(store.hset_with_hook(b"doc:1", &pair_li, &PendingFailHook));
  assert_eq!(res.unwrap(), 1);
  assert_eq!(store.commit_warn_cnt(), 2);
  assert_eq!(
    store.commit_warn_name_li(),
    vec![Box::from("pending_vec")],
    "the warning must carry the pending compensation indexes"
  );
}

#[test]
fn after_commit_failure_recovers_on_the_compensating_retry() {
  let (store, _cluster, _keyspace) = plain_store();
  let hook = FlakyFlushHook::new(1);
  let pair_li: Vec<KeyValue> = vec![(b"title".to_vec(), b"kept".to_vec())];
  let res: Result<u64, Error> = block_on(store.hset_with_hook(b"doc:1", &pair_li, &hook));
  assert_eq!(res.unwrap(), 1);
  assert_eq!(hook.call_cnt.get(), 2);
  assert_eq!(store.commit_warn_cnt(), 1);
  assert_eq!(
    block_on(store.hget(b"doc:1", b"title")).unwrap(),
    Some(b"kept".to_vec())
  );
}

#[test]
fn gc_finalise_warning_keeps_the_last_index_names() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = super::support::no_gc_finalise_client(MockTiKvClient::new(cluster, codec));
  let store = ValkeyStore::new(client, keyspace, org(), db()).unwrap();
  let seen = Rc::new(RefCell::new(Vec::new()));
  let sink_seen = Rc::clone(&seen);
  store.install_commit_warn_sink(move |kind, name_li| {
    sink_seen
      .borrow_mut()
      .push((kind.to_owned(), name_li.to_vec()));
  });
  let hook = FlakyFlushHook::new(2);
  let pair_li: Vec<KeyValue> = vec![(b"title".to_vec(), b"kept".to_vec())];
  let res: Result<u64, Error> = block_on(store.hset_with_hook(b"doc:1", &pair_li, &hook));
  assert_eq!(res.unwrap(), 1);
  assert_eq!(store.commit_warn_cnt(), 2);
  assert_eq!(store.commit_warn_name_li(), vec![Box::from("vec")]);

  // A nameless GC finalise warning must not erase the index names of the
  // previous post-commit flush warning.
  let big = vec![b'z'; STRING_CHUNK_BYTES + 8];
  block_on(store.set(b"src", &big, SetCfg::default())).unwrap();
  block_on(store.set(b"src", b"small", SetCfg::default())).unwrap();
  assert_eq!(store.commit_warn_cnt(), 3);
  assert_eq!(store.commit_warn_name_li(), vec![Box::from("vec")]);

  let seen = seen.borrow();
  assert_eq!(seen.len(), 3);
  assert_eq!(seen[0].0, "after_commit");
  assert_eq!(seen[0].1, vec![Box::from("vec")]);
  assert_eq!(seen[2].0, "gc_finalise");
  assert!(
    seen[2].1.is_empty(),
    "a GC finalise warning carries no index names"
  );
}

#[test]
fn lazy_expiry_without_a_hook_reports_an_error() {
  let (store, cluster, keyspace) = plain_store();
  block_on(store.set(
    b"gone",
    b"value",
    SetCfg {
      expire: Some(Expire::Px(1)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  cluster.advance_physical_ms(10);
  assert_eq!(block_on(store.get(b"gone")).unwrap(), None);
  let err = block_on(store.drain_gc(8)).unwrap_err();
  assert!(
    matches!(err, Error::Index(_)),
    "lazy expiry must not silently drop index cleanup, got {err:?}"
  );
  // The failed drain must keep the deferred entry for the next attempt.
  install_noop_expire_hook(&store);
  assert_eq!(block_on(store.drain_gc(8)).unwrap(), GcDrain::default());
  let physical = keyspace.pack(&meta_key(org(), PhysDb::identity(db().get()), b"gone"));
  assert!(
    cluster.get_value(&physical, cluster.tso_one()).is_none(),
    "the retained deferred entry must clean the metadata after the hook is installed"
  );
}
