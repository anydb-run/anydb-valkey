//! Rewrite marker lifecycle, cancellation recovery and sustained failure tests.

use core::{
  future::pending,
  task::{Context, Poll, Waker},
};
use std::{cell::RefCell, rc::Rc};

use anydb_kv::{
  KvError, KvResult,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, LIST_REWRITE_LEASE_MS, QueueCfg, ValkeyQueue};
use anydb_valkey_store::{
  SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore, decode_meta, meta_key, parse_meta_key,
  parse_version_key,
};

use super::support::{KvClientHook, ProxyKvClient, block_on, db, item, now_ms, org, phys, set_now};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
  Data,
  Publish,
}

#[derive(Default)]
struct FaultState {
  fail_phase: Option<Phase>,
  fail_skip: u64,
  stall_phase: Option<Phase>,
  stall_skip: u64,
  stalled: bool,
  stall_after_commit: bool,
  commit_ready: bool,
  target: Vec<u8>,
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

fn phase_match(key: &[u8], phase: Phase, target: &[u8]) -> bool {
  match phase {
    Phase::Data => parse_version_key(key).is_some_and(|row| row.sub_tag == SubTag::Data),
    Phase::Publish => parse_meta_key(key).is_some_and(|meta| meta.key == target),
  }
}

impl KvClientHook for FaultHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    enum Action {
      Pass,
      Fail,
      Stall,
    }
    let marker_txn = req.mutation_li.iter().any(|entry| {
      parse_version_key(&entry.key).is_some_and(|row| row.sub_tag == SubTag::ListRewrite)
    });
    let action = {
      let mut state = self.state.borrow_mut();
      let target = state.target.clone();
      let fail = match state.fail_phase {
        Some(phase) => req
          .mutation_li
          .iter()
          .any(|entry| phase_match(&entry.key, phase, &target)),
        None => false,
      };
      if fail {
        if state.fail_skip == 0 {
          state.fail_phase = None;
          Action::Fail
        } else {
          state.fail_skip -= 1;
          Action::Pass
        }
      } else {
        let stall = match state.stall_phase {
          Some(phase) => req
            .mutation_li
            .iter()
            .any(|entry| phase_match(&entry.key, phase, &target)),
          None => false,
        };
        if stall {
          if state.stall_skip == 0 {
            state.stall_phase = None;
            state.stalled = true;
            Action::Stall
          } else {
            state.stall_skip -= 1;
            Action::Pass
          }
        } else {
          Action::Pass
        }
      }
    };
    match action {
      Action::Fail => Err(KvError::Conflict),
      Action::Stall => pending::<KvResult<PrewriteResp>>().await,
      Action::Pass => {
        let resp = inner.prewrite(req).await?;
        let stall = {
          let mut state = self.state.borrow_mut();
          let stall = marker_txn && state.stall_after_commit && resp.one_pc_commit_ts > 0;
          if stall {
            state.stall_after_commit = false;
            state.commit_ready = false;
            state.stalled = true;
          }
          stall
        };
        if stall {
          pending::<()>().await;
        }
        Ok(resp)
      }
    }
  }
}

type TagCnt = (usize, usize, usize);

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

fn meta_of_version(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  key: &[u8],
) -> Option<ValkeyMeta> {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  cluster
    .get_value(&physical, cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn part_cnt(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  keep_version: u64,
) -> (TagCnt, usize) {
  let mut data = 0_usize;
  let mut index = 0_usize;
  let mut counter = 0_usize;
  let mut marker = 0_usize;
  let ts = cluster.tso_one();
  for physical in cluster.key_li() {
    let logical = keyspace.strip(&physical).unwrap();
    let Some(parsed) = parse_version_key(logical) else {
      continue;
    };
    if parsed.org_id != org() || parsed.phys_db != phys() || parsed.version == keep_version {
      continue;
    }
    if cluster.get_value(&physical, ts).is_none() {
      continue;
    }
    match parsed.sub_tag {
      SubTag::Data => data += 1,
      SubTag::Index | SubTag::ListDir => index += 1,
      SubTag::Counter => counter += 1,
      SubTag::ListRewrite => {
        marker += 1;
      }
      _ => {}
    }
  }
  ((data, index, counter), marker)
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
  let meta = meta_of_version(&fixture.cluster, &fixture.keyspace, key).unwrap();
  assert_eq!(meta.encoding_tag(), anydb_valkey_store::LIST_ENC_AUTOID);
  drain_all(&fixture.store);
}

fn arm_stall(state: &Rc<RefCell<FaultState>>, phase: Phase, skip: u64, target: &[u8]) {
  let mut state = state.borrow_mut();
  state.stall_phase = Some(phase);
  state.stall_skip = skip;
  state.target = target.to_vec();
}

fn arm_fail(state: &Rc<RefCell<FaultState>>, phase: Phase, skip: u64, target: &[u8]) {
  let mut state = state.borrow_mut();
  state.fail_phase = Some(phase);
  state.fail_skip = skip;
  state.target = target.to_vec();
}

#[test]
fn cancelled_rewrite_guard_flushes_marker_before_gc() {
  let fixture = fault_fixture();
  let mut full: Vec<Vec<u8>> = (0..200).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 200]);
  fill_autoid(&fixture, b"ca", &full);
  let old_meta = meta_of_version(&fixture.cluster, &fixture.keyspace, b"ca").unwrap();
  arm_stall(&fixture.state, Phase::Data, 1, b"ca");
  let mut fut = Box::pin(fixture.queue.lrem(b"ca", 0, b"hit"));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  assert!(fixture.state.borrow().stalled);
  drop(fut);
  let (_, marker) = part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version);
  assert!(marker >= 1, "marker must persist before cleanup");
  block_on(fixture.queue.recover_orphan_list_version()).unwrap();
  let (_, marker) = part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version);
  assert_eq!(marker, 0, "guard cleanup must delete the marker row");
  drain_all(&fixture.store);
  assert_eq!(
    part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version),
    ((0, 0, 0), 0)
  );
  assert_eq!(
    meta_of_version(&fixture.cluster, &fixture.keyspace, b"ca").unwrap(),
    old_meta
  );
  assert_eq!(block_on(fixture.queue.lrange(b"ca", 0, -1)).unwrap(), full);
}

#[test]
fn restart_scan_reclaims_persisted_orphan_rewrite() {
  let fixture = fault_fixture();
  let mut full: Vec<Vec<u8>> = (0..200).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 200]);
  fill_autoid(&fixture, b"cb", &full);
  let old_meta = meta_of_version(&fixture.cluster, &fixture.keyspace, b"cb").unwrap();
  arm_stall(&fixture.state, Phase::Data, 1, b"cb");
  let mut fut = Box::pin(fixture.queue.lrem(b"cb", 0, b"hit"));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  assert!(fixture.state.borrow().stalled);
  drop(fut);
  let cluster = fixture.cluster.clone();
  let keyspace = fixture.keyspace.clone();
  let (_, marker) = part_cnt(&cluster, &keyspace, old_meta.version);
  assert!(
    marker >= 1,
    "cancelled rewrite must leave a persisted marker"
  );
  drop(fixture);
  let codec = cluster.codec("anydb").unwrap();
  set_now(now_ms() + LIST_REWRITE_LEASE_MS + 1);
  let restarted = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    org(),
    db(),
    cfg_auto(),
  )
  .unwrap()
  .with_clock(now_ms);
  let cleaned = block_on(restarted.recover_orphan_list_version()).unwrap();
  assert_eq!(cleaned, 1);
  let store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
  )
  .unwrap()
  .with_clock(now_ms);
  for _ in 0..12 {
    let drain = block_on(store.drain_gc(64)).unwrap();
    if drain.task_cnt == 0 {
      break;
    }
  }
  assert_eq!(
    part_cnt(&cluster, &keyspace, old_meta.version),
    ((0, 0, 0), 0)
  );
  assert_eq!(block_on(restarted.lrange(b"cb", 0, -1)).unwrap(), full);
}

#[test]
fn repeated_publish_failure_does_not_leak_marker_or_row() {
  let fixture = fault_fixture();
  let mut full: Vec<Vec<u8>> = (0..200).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 200]);
  fill_autoid(&fixture, b"sf", &full);
  let old_meta = meta_of_version(&fixture.cluster, &fixture.keyspace, b"sf").unwrap();
  for _ in 0..6 {
    arm_fail(&fixture.state, Phase::Publish, 0, b"sf");
    let err = block_on(fixture.queue.lrem(b"sf", 0, b"hit")).unwrap_err();
    assert!(matches!(err, Error::Kv(KvError::Conflict)));
    let (_, marker) = part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version);
    assert_eq!(marker, 0, "failed publish must remove its rewrite marker");
    drain_all(&fixture.store);
    assert_eq!(
      part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version),
      ((0, 0, 0), 0)
    );
    assert_eq!(
      meta_of_version(&fixture.cluster, &fixture.keyspace, b"sf").unwrap(),
      old_meta
    );
    assert_eq!(block_on(fixture.queue.lrange(b"sf", 0, -1)).unwrap(), full);
  }
}

#[test]
fn active_rewrite_marker_lease_survives_background_gc() {
  let fixture = fault_fixture();
  let mut full: Vec<Vec<u8>> = (0..200).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 200]);
  fill_autoid(&fixture, b"lease", &full);
  let old_meta = meta_of_version(&fixture.cluster, &fixture.keyspace, b"lease").unwrap();
  arm_stall(&fixture.state, Phase::Data, 1, b"lease");
  let mut fut = Box::pin(fixture.queue.lrem(b"lease", 0, b"hit"));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  assert!(fixture.state.borrow().stalled);
  block_on(fixture.store.drain_gc(64)).unwrap();
  let (_, marker) = part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version);
  assert!(
    marker >= 1,
    "an active rewrite marker with a fresh lease must not be reclaimed"
  );
  drop(fut);
  block_on(fixture.queue.recover_orphan_list_version()).unwrap();
  let (_, marker) = part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version);
  assert_eq!(marker, 0);
  drain_all(&fixture.store);
  assert_eq!(
    part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version),
    ((0, 0, 0), 0)
  );
  assert_eq!(
    block_on(fixture.queue.lrange(b"lease", 0, -1)).unwrap(),
    full
  );
}

#[test]
fn expired_orphan_rewrite_is_reclaimed_by_store_gc_without_traffic() {
  let fixture = fault_fixture();
  let mut full: Vec<Vec<u8>> = (0..200).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 200]);
  fill_autoid(&fixture, b"quiet", &full);
  let old_meta = meta_of_version(&fixture.cluster, &fixture.keyspace, b"quiet").unwrap();
  arm_stall(&fixture.state, Phase::Data, 1, b"quiet");
  let mut fut = Box::pin(fixture.queue.lrem(b"quiet", 0, b"hit"));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(matches!(fut.as_mut().poll(&mut cx), Poll::Pending));
  assert!(fixture.state.borrow().stalled);
  drop(fut);
  let cluster = fixture.cluster.clone();
  let keyspace = fixture.keyspace.clone();
  let (_, marker) = part_cnt(&cluster, &keyspace, old_meta.version);
  assert!(marker >= 1, "cancelled rewrite must persist its marker");
  drop(fixture);
  set_now(now_ms() + LIST_REWRITE_LEASE_MS + 1);
  let codec = cluster.codec("anydb").unwrap();
  let queue = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    org(),
    db(),
    cfg_auto(),
  )
  .unwrap()
  .with_clock(now_ms);
  assert!(block_on(queue.recover_orphan_list_version()).unwrap() >= 1);
  let store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
  )
  .unwrap()
  .with_clock(now_ms);
  for _ in 0..12 {
    let drain = block_on(store.drain_gc(64)).unwrap();
    if drain.task_cnt == 0 {
      break;
    }
  }
  assert_eq!(
    part_cnt(&cluster, &keyspace, old_meta.version),
    ((0, 0, 0), 0)
  );
  assert_eq!(
    meta_of_version(&cluster, &keyspace, b"quiet").unwrap(),
    old_meta
  );
}

#[test]
fn cancelled_allocation_commit_keeps_the_marker_guard_armed() {
  let fixture = fault_fixture();
  let mut full: Vec<Vec<u8>> = (0..200).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 200]);
  fill_autoid(&fixture, b"alloc", &full);
  let old_meta = meta_of_version(&fixture.cluster, &fixture.keyspace, b"alloc").unwrap();
  fixture.state.borrow_mut().stalled = false;
  fixture.state.borrow_mut().stall_after_commit = true;
  let mut fut = Box::pin(fixture.queue.lrem(b"alloc", 0, b"hit"));
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..64 {
    if fixture.state.borrow().stalled {
      break;
    }
    if let Poll::Ready(res) = fut.as_mut().poll(&mut cx) {
      panic!("unexpected ready: {res:?}");
    }
  }
  assert!(
    fixture.state.borrow().stalled,
    "allocation commit must have landed before cancellation"
  );
  let (_, marker) = part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version);
  assert!(marker >= 1, "committed allocation marker must persist");
  drop(fut);
  block_on(fixture.queue.recover_orphan_list_version()).unwrap();
  let (_, marker) = part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version);
  assert_eq!(
    marker, 0,
    "cancellation right after the allocation commit must still clean the marker"
  );
  drain_all(&fixture.store);
  assert_eq!(
    part_cnt(&fixture.cluster, &fixture.keyspace, old_meta.version),
    ((0, 0, 0), 0)
  );
  assert_eq!(
    meta_of_version(&fixture.cluster, &fixture.keyspace, b"alloc").unwrap(),
    old_meta
  );
  assert_eq!(
    block_on(fixture.queue.lrange(b"alloc", 0, -1)).unwrap(),
    full
  );
}
