//! Sixth-review regressions of list rewrite publish resolution and recovery.

use core::{
  future::pending,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, rc::Rc};

use anydb_base::TSO_LOGICAL_BIT;
use anydb_kv::{
  KvError, KvResult,
  rpc::{
    CheckTxnStatusReq, CheckTxnStatusResp, CommitReq, CommitResp, KvTxnRpc, PrewriteReq,
    PrewriteResp,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  Error, LIST_REWRITE_MARKER_LEASE_LEN, ListRewriteMarker, QueueCfg, ValkeyQueue,
  decode_list_rewrite_marker, decode_list_rewrite_marker_lease, encode_list_rewrite_marker_lease,
};
use anydb_valkey_store::{
  Error as StoreError, GC_GRACE_MS, LIST_ENC_AUTOID, SYS_VALKEY_DB_DIR, SYS_VALKEY_DB_DIR_END,
  SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore, db_prefix, decode_meta, meta_key, parse_gc_key,
  parse_meta_key, parse_version_key,
};

use super::support::{
  KvClientHook, ProxyKvClient, assert_full_tso_task_li, assert_grace_and_read_barrier_denied,
  block_on, db, gc_task_li, item, now_ms, org, phys,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PublishFault {
  LeaseExpire,
  UnknownCommitted,
  UnknownUncommitted,
  CancelAfterCommit,
}

#[derive(Default)]
struct FaultState {
  fault: Option<PublishFault>,
  target: Vec<u8>,
  publish_start_ts: Option<u64>,
  probe_fail: bool,
  stalled: bool,
}

#[derive(Clone)]
struct FaultHook {
  state: Rc<RefCell<FaultState>>,
}

type FaultClient = ProxyKvClient<FaultHook>;

struct FaultFixture {
  queue: ValkeyQueue<FaultClient>,
  store: ValkeyStore<FaultClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
  state: Rc<RefCell<FaultState>>,
}

fn is_publish_meta(key: &[u8], target: &[u8]) -> bool {
  parse_meta_key(key).is_some_and(|meta| meta.key == target)
}

impl KvClientHook for FaultHook {
  async fn on_prewrite(
    &self,
    inner: &MockTiKvClient,
    mut req: PrewriteReq,
  ) -> KvResult<PrewriteResp> {
    let publish = {
      let state = self.state.borrow();
      req
        .mutation_li
        .iter()
        .any(|entry| is_publish_meta(&entry.key, &state.target))
    };
    if publish {
      let fault = self.state.borrow_mut().fault.take();
      match fault {
        Some(PublishFault::LeaseExpire) => {
          let mut resp = inner.prewrite(req).await?;
          let lease_ts = (GC_GRACE_MS * 2) << TSO_LOGICAL_BIT;
          resp.one_pc_commit_ts = resp.one_pc_commit_ts.saturating_sub(lease_ts);
          resp.min_commit_ts = resp.min_commit_ts.saturating_sub(lease_ts);
          return Ok(resp);
        }
        Some(PublishFault::UnknownUncommitted) => {
          self.state.borrow_mut().probe_fail = true;
          return Err(KvError::RegionError(
            "injected publish prewrite uncertainty",
          ));
        }
        Some(PublishFault::UnknownCommitted) => {
          self.state.borrow_mut().publish_start_ts = Some(req.start_ts);
          req.try_one_pc = false;
        }
        Some(PublishFault::CancelAfterCommit) => {
          let resp = inner.prewrite(req).await?;
          if resp.one_pc_commit_ts != 0 {
            self.state.borrow_mut().stalled = true;
            pending::<()>().await;
          }
          return Ok(resp);
        }
        None => {}
      }
    }
    inner.prewrite(req).await
  }

  async fn on_commit(&self, inner: &MockTiKvClient, req: CommitReq) -> KvResult<CommitResp> {
    let publish_commit = {
      let state = self.state.borrow();
      state.publish_start_ts == Some(req.start_ts)
    };
    if publish_commit {
      inner.commit(req).await?;
      self.state.borrow_mut().probe_fail = true;
      return Err(KvError::RegionError("injected publish commit reply loss"));
    }
    inner.commit(req).await
  }

  async fn on_check_txn_status(
    &self,
    inner: &MockTiKvClient,
    req: CheckTxnStatusReq,
  ) -> KvResult<CheckTxnStatusResp> {
    if self.state.borrow().probe_fail {
      return Err(KvError::RegionError("injected status probe failure"));
    }
    inner.check_txn_status(req).await
  }
}

fn cfg_auto() -> QueueCfg {
  QueueCfg {
    chunk_item_max: 4,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  }
}

fn fault_fixture() -> FaultFixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let state = Rc::new(RefCell::new(FaultState::default()));
  let client = ProxyKvClient::new(
    MockTiKvClient::new(cluster.clone(), codec),
    FaultHook {
      state: Rc::clone(&state),
    },
  );
  let queue = ValkeyQueue::new(client.clone(), keyspace.clone(), org(), db(), cfg_auto())
    .unwrap()
    .with_clock(now_ms);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms);
  FaultFixture {
    queue,
    store,
    cluster,
    keyspace,
    state,
  }
}

fn fault_fixture_timed() -> FaultFixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let state = Rc::new(RefCell::new(FaultState::default()));
  let client = ProxyKvClient::new(
    MockTiKvClient::new(cluster.clone(), codec),
    FaultHook {
      state: Rc::clone(&state),
    },
  );
  let queue = ValkeyQueue::new(client.clone(), keyspace.clone(), org(), db(), cfg_auto()).unwrap();
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  FaultFixture {
    queue,
    store,
    cluster,
    keyspace,
    state,
  }
}

fn meta_of(fixture: &FaultFixture, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = fixture.keyspace.pack(&meta_key(org(), phys(), key));
  fixture
    .cluster
    .get_value(&physical, fixture.cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn drain_all(store: &ValkeyStore<FaultClient>) {
  for _ in 0..12 {
    let drain = block_on(store.drain_gc(64)).unwrap();
    if drain.task_cnt == 0 {
      break;
    }
  }
}

fn fill_autoid(fixture: &FaultFixture, key: &[u8], item_li: &[Vec<u8>]) {
  let mid = item_li.len() / 2;
  block_on(fixture.queue.rpush(key, &item_li[..mid])).unwrap();
  block_on(fixture.queue.rpush(key, &item_li[mid..])).unwrap();
  let meta = meta_of(fixture, key).unwrap();
  assert_eq!(meta.encoding_tag(), LIST_ENC_AUTOID);
  drain_all(&fixture.store);
}

fn marker_cnt(fixture: &FaultFixture) -> usize {
  let mut cnt = 0_usize;
  for physical in fixture.cluster.key_li() {
    let Ok(logical) = fixture.keyspace.strip(&physical) else {
      continue;
    };
    let Some(parsed) = parse_version_key(logical) else {
      continue;
    };
    if parsed.org_id == org()
      && parsed.phys_db == phys()
      && parsed.sub_tag == SubTag::ListRewrite
      && fixture
        .cluster
        .get_value(&physical, fixture.cluster.tso_one())
        .is_some()
    {
      cnt += 1;
    }
  }
  cnt
}

fn index_cnt(fixture: &FaultFixture) -> usize {
  let mut cnt = 0_usize;
  for physical in fixture.cluster.key_li() {
    let Ok(logical) = fixture.keyspace.strip(&physical) else {
      continue;
    };
    if logical
      .strip_prefix(db_prefix(org(), phys()).as_slice())
      .and_then(|rest| rest.strip_prefix(&[SubTag::LIST_REWRITE_INDEX_TAG]))
      .is_some_and(|rest| rest.len() >= 8)
      && fixture
        .cluster
        .get_value(&physical, fixture.cluster.tso_one())
        .is_some()
    {
      cnt += 1;
    }
  }
  cnt
}

fn global_cnt(fixture: &FaultFixture) -> usize {
  let (begin, end) = (SYS_VALKEY_DB_DIR.to_vec(), SYS_VALKEY_DB_DIR_END.to_vec());
  let mut cnt = 0_usize;
  for physical in fixture.cluster.key_li() {
    let Ok(logical) = fixture.keyspace.strip(&physical) else {
      continue;
    };
    if logical.len() >= begin.len() + 34
      && logical.starts_with(&begin)
      && logical < end.as_slice()
      && logical.get(begin.len() + 25) == Some(&SubTag::LIST_REWRITE_INDEX_TAG)
      && fixture
        .cluster
        .get_value(&physical, fixture.cluster.tso_one())
        .is_some()
    {
      cnt += 1;
    }
  }
  cnt
}

fn gc_version_li(fixture: &FaultFixture) -> Vec<u64> {
  let mut out = Vec::new();
  for physical in fixture.cluster.key_li() {
    let Ok(logical) = fixture.keyspace.strip(&physical) else {
      continue;
    };
    let Some((org_id, phys_db, version)) = parse_gc_key(logical) else {
      continue;
    };
    if org_id == org() && phys_db == phys() {
      out.push(version);
    }
  }
  out
}

fn arm(fixture: &FaultFixture, fault: PublishFault, key: &[u8]) {
  let mut state = fixture.state.borrow_mut();
  state.fault = Some(fault);
  state.target = key.to_vec();
  state.publish_start_ts = None;
  state.probe_fail = false;
  state.stalled = false;
}

fn setup_rewrite(key: &[u8]) -> (FaultFixture, Vec<Vec<u8>>, ValkeyMeta) {
  let fixture = fault_fixture();
  let mut full: Vec<Vec<u8>> = (0..200).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 200]);
  fill_autoid(&fixture, key, &full);
  let old_meta = meta_of(&fixture, key).unwrap();
  (fixture, full, old_meta)
}

fn expected_kept() -> Vec<Vec<u8>> {
  (0..200).map(item).collect()
}

#[test]
fn rewrite_marker_requires_the_lease_encoding() {
  let marker = ListRewriteMarker::new(2, 3, 4);
  let raw = encode_list_rewrite_marker_lease(marker, 123);
  assert_eq!(raw.len(), LIST_REWRITE_MARKER_LEASE_LEN);
  assert_eq!(decode_list_rewrite_marker(&raw).unwrap(), marker);
  assert_eq!(decode_list_rewrite_marker_lease(&raw).unwrap(), 123);
  let legacy = vec![0_u8; 24];
  assert!(matches!(
    decode_list_rewrite_marker(&legacy),
    Err(Error::CorruptList)
  ));
  assert!(matches!(
    decode_list_rewrite_marker_lease(&legacy),
    Err(Error::CorruptList)
  ));
}

#[test]
fn publish_lease_expiry_preserves_the_committed_new_version() {
  let (fixture, _full, old_meta) = setup_rewrite(b"lease");
  arm(&fixture, PublishFault::LeaseExpire, b"lease");
  let err = block_on(fixture.queue.lrem(b"lease", 0, b"hit")).unwrap_err();
  assert!(matches!(
    err,
    Error::Store(StoreError::CommittedLeaseExpired)
  ));
  let next = meta_of(&fixture, b"lease").unwrap();
  assert_ne!(next.version, old_meta.version);
  assert_eq!(
    block_on(fixture.queue.lrange(b"lease", 0, -1)).unwrap(),
    expected_kept()
  );
  assert_eq!(marker_cnt(&fixture), 0);
  assert_eq!(index_cnt(&fixture), 0);
  assert_eq!(global_cnt(&fixture), 0);
  assert!(!gc_version_li(&fixture).contains(&next.version));
  drain_all(&fixture.store);
  assert_eq!(
    block_on(fixture.queue.lrange(b"lease", 0, -1)).unwrap(),
    expected_kept()
  );
  assert_eq!(meta_of(&fixture, b"lease").unwrap(), next);
}

#[test]
fn unknown_committed_publish_keeps_live_version_even_after_recovery() {
  let (fixture, _full, old_meta) = setup_rewrite(b"unknown");
  arm(&fixture, PublishFault::UnknownCommitted, b"unknown");
  let err = block_on(fixture.queue.lrem(b"unknown", 0, b"hit")).unwrap_err();
  assert!(matches!(err, Error::Kv(_)));
  let next = meta_of(&fixture, b"unknown").unwrap();
  assert_ne!(next.version, old_meta.version);
  assert_eq!(marker_cnt(&fixture), 0);
  assert_eq!(index_cnt(&fixture), 0);
  assert_eq!(global_cnt(&fixture), 0);
  assert!(!gc_version_li(&fixture).contains(&next.version));
  assert_eq!(
    block_on(fixture.queue.recover_orphan_list_version()).unwrap(),
    0
  );
  drain_all(&fixture.store);
  assert_eq!(meta_of(&fixture, b"unknown").unwrap(), next);
  assert_eq!(
    block_on(fixture.queue.lrange(b"unknown", 0, -1)).unwrap(),
    expected_kept()
  );
}

#[test]
fn unknown_uncommitted_publish_reclaims_only_the_unpublished_version() {
  let (fixture, full, old_meta) = setup_rewrite(b"unpub");
  arm(&fixture, PublishFault::UnknownUncommitted, b"unpub");
  let err = block_on(fixture.queue.lrem(b"unpub", 0, b"hit")).unwrap_err();
  assert!(matches!(err, Error::Kv(_)));
  assert_eq!(meta_of(&fixture, b"unpub").unwrap(), old_meta);
  assert_eq!(
    block_on(fixture.queue.lrange(b"unpub", 0, -1)).unwrap(),
    full
  );
  assert_eq!(marker_cnt(&fixture), 0);
  assert_eq!(index_cnt(&fixture), 0);
  assert_eq!(global_cnt(&fixture), 0);
  drain_all(&fixture.store);
  assert_eq!(meta_of(&fixture, b"unpub").unwrap(), old_meta);
  assert_eq!(
    block_on(fixture.queue.lrange(b"unpub", 0, -1)).unwrap(),
    full
  );
}

#[test]
fn cancelled_future_after_publish_recovers_without_reclaiming_live_version() {
  let (fixture, _full, old_meta) = setup_rewrite(b"cancel");
  arm(&fixture, PublishFault::CancelAfterCommit, b"cancel");
  let mut fut = Box::pin(fixture.queue.lrem(b"cancel", 0, b"hit"));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  assert!(fixture.state.borrow().stalled);
  let next = meta_of(&fixture, b"cancel").unwrap();
  assert_ne!(next.version, old_meta.version);
  drop(fut);
  assert_eq!(
    block_on(fixture.queue.recover_orphan_list_version()).unwrap(),
    0
  );
  assert_eq!(marker_cnt(&fixture), 0);
  assert_eq!(index_cnt(&fixture), 0);
  assert_eq!(global_cnt(&fixture), 0);
  assert!(!gc_version_li(&fixture).contains(&next.version));
  drain_all(&fixture.store);
  assert_eq!(meta_of(&fixture, b"cancel").unwrap(), next);
  assert_eq!(
    block_on(fixture.queue.lrange(b"cancel", 0, -1)).unwrap(),
    expected_kept()
  );
}

#[test]
fn orphan_cleanup_enqueues_full_tso_and_barrier_denies() {
  let fixture = fault_fixture_timed();
  let mut full: Vec<Vec<u8>> = (0..220).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 200]);
  block_on(fixture.queue.rpush(b"clean", &full)).unwrap();
  let old_meta = meta_of(&fixture, b"clean").unwrap();
  arm(&fixture, PublishFault::UnknownUncommitted, b"clean");
  let err = block_on(fixture.queue.lrem(b"clean", 0, b"hit")).unwrap_err();
  assert!(matches!(err, Error::Kv(_)));
  assert_eq!(marker_cnt(&fixture), 0);
  assert_eq!(index_cnt(&fixture), 0);
  assert_eq!(global_cnt(&fixture), 0);

  let task_li = gc_task_li(&fixture.cluster, &fixture.keyspace);
  assert_full_tso_task_li(&fixture.cluster, &task_li);
  assert!(
    task_li
      .iter()
      .any(|task| task.version.get() != old_meta.version),
    "orphan cleanup must queue the unpublished rewrite version"
  );
  let codec = fixture.cluster.codec("anydb").unwrap();
  let store = ValkeyStore::new(
    MockTiKvClient::new(fixture.cluster.clone(), codec),
    fixture.keyspace.clone(),
    org(),
    db(),
  )
  .unwrap();
  assert_grace_and_read_barrier_denied(&store, &fixture.cluster);
  assert_eq!(meta_of(&fixture, b"clean").unwrap(), old_meta);
  assert_eq!(
    block_on(fixture.queue.lrange(b"clean", 0, -1)).unwrap(),
    full
  );
}
