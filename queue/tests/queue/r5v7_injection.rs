//! Injection and concurrency regressions for list rewrites.

use std::{cell::RefCell, rc::Rc};

use anydb_kv::{
  GetReq, KvClient, KvError, KvResult,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, QueueCfg, ValkeyQueue};
use anydb_valkey_store::{
  SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore, decode_meta, meta_key, parse_meta_key,
  parse_version_key,
};

use super::support::{
  KvClientHook, ProxyKvClient, block_on, db, item, join2, now_ms, org, phys, setup_with,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FaultPhase {
  Data,
  Counter,
  Publish,
}

enum HookAction {
  Push(Vec<Vec<u8>>),
  Pop(u64),
  Insert {
    before: bool,
    pivot: Vec<u8>,
    value: Vec<u8>,
  },
  Rem {
    count: i64,
    element: Vec<u8>,
  },
}

struct TsoHook {
  remaining: u64,
  key: Vec<u8>,
  action: HookAction,
  queue: Rc<ValkeyQueue<MockTiKvClient>>,
}

#[derive(Default)]
struct FaultState {
  phase: Option<FaultPhase>,
  skip: u64,
  target: Vec<u8>,
  hook: Option<TsoHook>,
  hook_fired: bool,
  hook_err: Option<String>,
  dir_write_cnt: usize,
  dir_get_cnt: usize,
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

fn reset_trace(state: &Rc<RefCell<FaultState>>) {
  let mut state = state.borrow_mut();
  state.dir_write_cnt = 0;
  state.dir_get_cnt = 0;
}

fn arm(state: &Rc<RefCell<FaultState>>, phase: FaultPhase, skip: u64, target: &[u8]) {
  let mut state = state.borrow_mut();
  state.phase = Some(phase);
  state.skip = skip;
  state.target = target.to_vec();
}

fn phase_match(key: &[u8], phase: FaultPhase, target: &[u8]) -> bool {
  match phase {
    FaultPhase::Data => parse_version_key(key).is_some_and(|row| row.sub_tag == SubTag::Data),
    FaultPhase::Counter => parse_version_key(key).is_some_and(|row| row.sub_tag == SubTag::Counter),
    FaultPhase::Publish => parse_meta_key(key).is_some_and(|meta| meta.key == target),
  }
}

impl KvClientHook for FaultHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    {
      let mut state = self.state.borrow_mut();
      for entry in req.mutation_li.iter() {
        if parse_version_key(&entry.key).is_some_and(|row| row.sub_tag == SubTag::ListDir) {
          state.dir_write_cnt = state.dir_write_cnt.saturating_add(1);
        }
      }
    }
    let fail = {
      let mut state = self.state.borrow_mut();
      let matched = match state.phase {
        Some(phase) => {
          let target = state.target.as_slice();
          req
            .mutation_li
            .iter()
            .any(|entry| phase_match(&entry.key, phase, target))
        }
        None => false,
      };
      if !matched {
        false
      } else if state.skip == 0 {
        state.phase = None;
        true
      } else {
        state.skip -= 1;
        false
      }
    };
    if fail {
      return Err(KvError::Conflict);
    }
    inner.prewrite(req).await
  }

  async fn on_tso(&self, inner: &MockTiKvClient) -> KvResult<u64> {
    let ready = {
      let mut state = self.state.borrow_mut();
      match state.hook.as_mut() {
        Some(hook) if hook.remaining == 0 => true,
        Some(hook) => {
          hook.remaining -= 1;
          false
        }
        None => false,
      }
    };
    if ready {
      let hook = {
        let mut state = self.state.borrow_mut();
        state.hook_fired = true;
        state.hook.take()
      };
      if let Some(hook) = hook {
        let out: Result<(), String> = match hook.action {
          HookAction::Push(item_li) => hook
            .queue
            .lpush(&hook.key, &item_li)
            .await
            .map(|_| ())
            .map_err(|err| err.to_string()),
          HookAction::Pop(count) => hook
            .queue
            .lpop(&hook.key, count)
            .await
            .map(|_| ())
            .map_err(|err| err.to_string()),
          HookAction::Insert {
            before,
            pivot,
            value,
          } => hook
            .queue
            .linsert(&hook.key, before, &pivot, &value)
            .await
            .map(|_| ())
            .map_err(|err| err.to_string()),
          HookAction::Rem { count, element } => hook
            .queue
            .lrem(&hook.key, count, &element)
            .await
            .map(|_| ())
            .map_err(|err| err.to_string()),
        };
        if let Err(err) = out {
          self.state.borrow_mut().hook_err = Some(err);
        }
      }
    }
    inner.tso().await
  }

  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    {
      let mut state = self.state.borrow_mut();
      for key in &req.key_li {
        if parse_version_key(key).is_some_and(|row| row.sub_tag == SubTag::ListDir) {
          state.dir_get_cnt = state.dir_get_cnt.saturating_add(1);
        }
      }
    }
    inner.get(req).await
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

fn fault_fixture(cfg: QueueCfg) -> FaultFixture {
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
  let queue = ValkeyQueue::new(client.clone(), keyspace.clone(), org(), db(), cfg)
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

fn meta_of(fixture: &FaultFixture, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = fixture.keyspace.pack(&meta_key(org(), phys(), key));
  fixture
    .cluster
    .get_value(&physical, fixture.cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

type TagCnt = (usize, usize, usize);

fn tag_cnt_except(fixture: &FaultFixture, keep_version: u64) -> TagCnt {
  let mut data = 0_usize;
  let mut index = 0_usize;
  let mut counter = 0_usize;
  let ts = fixture.cluster.tso_one();
  for physical in fixture.cluster.key_li() {
    let logical = fixture.keyspace.strip(&physical).unwrap();
    let Some(parsed) = parse_version_key(logical) else {
      continue;
    };
    if parsed.org_id != org() || parsed.phys_db != phys() || parsed.version == keep_version {
      continue;
    }
    if fixture.cluster.get_value(&physical, ts).is_none() {
      continue;
    }
    match parsed.sub_tag {
      SubTag::Data => data += 1,
      SubTag::Index | SubTag::ListDir => index += 1,
      SubTag::Counter => counter += 1,
      _ => {}
    }
  }
  (data, index, counter)
}

fn marker_cnt_except(fixture: &FaultFixture, keep_version: u64) -> usize {
  let mut marker = 0_usize;
  for physical in fixture.cluster.key_li() {
    let logical = fixture.keyspace.strip(&physical).unwrap();
    let Some(parsed) = parse_version_key(logical) else {
      continue;
    };
    if parsed.org_id != org() || parsed.phys_db != phys() || parsed.version == keep_version {
      continue;
    }
    if parsed.sub_tag == SubTag::ListRewrite
      && fixture
        .cluster
        .get_value(&physical, fixture.cluster.tso_one())
        .is_some()
    {
      marker += 1;
    }
  }
  marker
}

fn drain_all(fixture: &FaultFixture) {
  for _ in 0..8 {
    let drain = block_on(fixture.store.drain_gc(64)).unwrap();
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
  assert_eq!(meta.encoding_tag(), anydb_valkey_store::LIST_ENC_AUTOID);
  drain_all(fixture);
}

fn assert_phase_cleanup(
  fixture: &FaultFixture,
  key: &[u8],
  expect_cnt: TagCnt,
  old_version: u64,
  full: &[Vec<u8>],
) {
  assert_eq!(meta_of(fixture, key).unwrap().version, old_version);
  assert_eq!(block_on(fixture.queue.lrange(key, 0, -1)).unwrap(), full);
  assert_eq!(tag_cnt_except(fixture, old_version), expect_cnt);
  assert_eq!(
    marker_cnt_except(fixture, old_version),
    0,
    "failed rewrite must delete its marker row"
  );
  assert!(
    fixture.state.borrow().phase.is_none(),
    "fault must be consumed"
  );
  drain_all(fixture);
  assert_eq!(tag_cnt_except(fixture, old_version), (0, 0, 0));
  assert_eq!(marker_cnt_except(fixture, old_version), 0);
}

fn check_trim_phase(phase: FaultPhase, expect_cnt: TagCnt) {
  let fixture = fault_fixture(cfg_auto());
  let item_li: Vec<Vec<u8>> = (0..900).map(item).collect();
  fill_autoid(&fixture, b"ta", &item_li);
  let old_meta = meta_of(&fixture, b"ta").unwrap();
  let skip = match phase {
    FaultPhase::Data | FaultPhase::Counter => 1,
    FaultPhase::Publish => 0,
  };
  arm(&fixture.state, phase, skip, b"ta");
  let err = block_on(fixture.queue.ltrim(b"ta", 0, 199)).unwrap_err();
  assert!(matches!(err, Error::Kv(KvError::Conflict)));
  assert_phase_cleanup(&fixture, b"ta", expect_cnt, old_meta.version, &item_li);
  block_on(fixture.queue.ltrim(b"ta", 0, 199)).unwrap();
  assert_eq!(
    block_on(fixture.queue.lrange(b"ta", 0, -1)).unwrap(),
    item_li[..200].to_vec()
  );
  assert_eq!(block_on(fixture.queue.llen(b"ta")).unwrap(), 200);
}

fn check_lrem_phase(phase: FaultPhase, expect_cnt: TagCnt) {
  let fixture = fault_fixture(cfg_auto());
  let mut full: Vec<Vec<u8>> = (0..200).map(item).collect();
  full.extend(vec![b"hit".to_vec(); 700]);
  fill_autoid(&fixture, b"la", &full);
  let old_meta = meta_of(&fixture, b"la").unwrap();
  let skip = match phase {
    FaultPhase::Data | FaultPhase::Counter => 1,
    FaultPhase::Publish => 0,
  };
  arm(&fixture.state, phase, skip, b"la");
  let err = block_on(fixture.queue.lrem(b"la", 0, b"hit")).unwrap_err();
  assert!(matches!(err, Error::Kv(KvError::Conflict)));
  assert_phase_cleanup(&fixture, b"la", expect_cnt, old_meta.version, &full);
  assert_eq!(block_on(fixture.queue.lrem(b"la", 0, b"hit")).unwrap(), 700);
  assert_eq!(
    block_on(fixture.queue.lrange(b"la", 0, -1)).unwrap(),
    full[..200].to_vec()
  );
}

#[test]
fn autoid_ltrim_rewrite_cleanup_covers_chunk_counter_and_publish_failure() {
  check_trim_phase(FaultPhase::Data, (32, 32, 0));
  check_trim_phase(FaultPhase::Counter, (50, 50, 32));
  check_trim_phase(FaultPhase::Publish, (50, 50, 50));
}

#[test]
fn autoid_lrem_rewrite_cleanup_covers_chunk_counter_and_publish_failure() {
  check_lrem_phase(FaultPhase::Data, (32, 32, 0));
  check_lrem_phase(FaultPhase::Counter, (50, 50, 32));
  check_lrem_phase(FaultPhase::Publish, (50, 50, 50));
}

#[test]
fn large_trim_rewrite_is_visible_to_concurrent_reader_and_writer() {
  let (queue, _cluster, _keyspace) = setup_with(QueueCfg {
    chunk_item_max: 4,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..600).map(item).collect();
  block_on(queue.rpush(b"tr", &item_li)).unwrap();

  let (trim_out, read_out) = join2(queue.ltrim(b"tr", 0, 39), queue.lrange(b"tr", 0, -1));
  trim_out.unwrap();
  let observed = read_out.unwrap();
  assert!(
    observed == item_li || observed == item_li[..40].to_vec(),
    "concurrent reader saw a partial version"
  );
  assert_eq!(
    block_on(queue.lrange(b"tr", 0, -1)).unwrap(),
    item_li[..40].to_vec()
  );

  let (trim_out, push_out) = join2(
    queue.ltrim(b"tr", 0, 19),
    queue.rpush(b"tr", &[b"tail".to_vec()]),
  );
  let mut tail_li = item_li[..20].to_vec();
  tail_li.push(b"tail".to_vec());
  let mut full_tail = item_li[..40].to_vec();
  full_tail.push(b"tail".to_vec());
  let mut allowed = [
    item_li[..20].to_vec(),
    item_li[..40].to_vec(),
    tail_li,
    full_tail,
  ];
  allowed.sort();
  let trim_err = trim_out.is_err();
  let push_err = push_out.is_err();
  if trim_err {
    assert!(matches!(
      trim_out.unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  }
  if push_err {
    assert!(matches!(
      push_out.unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  }
  let final_li = block_on(queue.lrange(b"tr", 0, -1)).unwrap();
  assert!(
    allowed.contains(&final_li),
    "concurrent trim/push left a non-linearizable list"
  );
  assert_eq!(
    block_on(queue.llen(b"tr")).unwrap(),
    u64::try_from(final_li.len()).unwrap()
  );
}

fn concurrent_trim_fixture(action: HookAction) -> (FaultFixture, Vec<Vec<u8>>) {
  let fixture = fault_fixture(cfg_auto());
  let item_li: Vec<Vec<u8>> = (0..900).map(item).collect();
  fill_autoid(&fixture, b"ta", &item_li);
  let codec = fixture.cluster.codec("anydb").unwrap();
  let hook_queue = Rc::new(
    ValkeyQueue::new(
      MockTiKvClient::new(fixture.cluster.clone(), codec),
      fixture.keyspace.clone(),
      org(),
      db(),
      cfg_auto(),
    )
    .unwrap()
    .with_clock(now_ms),
  );
  fixture.state.borrow_mut().hook = Some(TsoHook {
    remaining: 1,
    key: b"ta".to_vec(),
    action,
    queue: hook_queue,
  });
  (fixture, item_li)
}

struct TrimRun {
  old: Vec<Vec<u8>>,
  observed: Vec<Vec<u8>>,
}

fn run_concurrent_trim(action: HookAction) -> TrimRun {
  let (fixture, old) = concurrent_trim_fixture(action);
  block_on(fixture.queue.ltrim(b"ta", 0, 199)).unwrap();
  assert!(
    fixture.state.borrow().hook_fired,
    "concurrent mutation hook did not fire"
  );
  assert!(
    fixture.state.borrow().hook_err.is_none(),
    "injected concurrent mutation failed"
  );
  let observed = block_on(fixture.queue.lrange(b"ta", 0, -1)).unwrap();
  assert_eq!(
    block_on(fixture.queue.llen(b"ta")).unwrap(),
    u64::try_from(observed.len()).unwrap()
  );
  TrimRun { old, observed }
}

fn assert_serial(observed: &[Vec<u8>], allowed: &[Vec<Vec<u8>>]) {
  assert!(
    allowed
      .iter()
      .any(|candidate| candidate.as_slice() == observed),
    "concurrent trim produced a non-serial result"
  );
}

#[test]
fn autoid_trim_rewrite_concurrent_lpush_uses_snapshot_length() {
  let TrimRun { old, observed } = run_concurrent_trim(HookAction::Push(vec![b"new".to_vec()]));
  let mut pushed_then_trim = vec![b"new".to_vec()];
  pushed_then_trim.extend_from_slice(&old[..199]);
  let mut trim_then_push = vec![b"new".to_vec()];
  trim_then_push.extend_from_slice(&old[..200]);
  assert_serial(&observed, &[pushed_then_trim, trim_then_push]);
}

#[test]
fn autoid_trim_rewrite_concurrent_lpop_recomputes_short_snapshot() {
  let TrimRun { old, observed } = run_concurrent_trim(HookAction::Pop(850));
  let popped_then_trim = old[850..].to_vec();
  let trim_then_pop: Vec<Vec<u8>> = Vec::new();
  assert_serial(&observed, &[popped_then_trim, trim_then_pop]);
}

#[test]
fn autoid_trim_rewrite_concurrent_linsert_recomputes_range() {
  let TrimRun { old, observed } = run_concurrent_trim(HookAction::Insert {
    before: true,
    pivot: item(50),
    value: b"ins".to_vec(),
  });
  let mut insert_then_trim = old[..50].to_vec();
  insert_then_trim.push(b"ins".to_vec());
  insert_then_trim.extend_from_slice(&old[50..199]);
  let mut trim_then_insert = old[..50].to_vec();
  trim_then_insert.push(b"ins".to_vec());
  trim_then_insert.extend_from_slice(&old[50..200]);
  assert_serial(&observed, &[insert_then_trim, trim_then_insert]);
}

#[test]
fn autoid_trim_rewrite_concurrent_lrem_recomputes_range() {
  let TrimRun { old, observed } = run_concurrent_trim(HookAction::Rem {
    count: 1,
    element: item(10),
  });
  let mut rem_then_trim = old[..10].to_vec();
  rem_then_trim.extend_from_slice(&old[11..201]);
  let mut trim_then_rem = old[..10].to_vec();
  trim_then_rem.extend_from_slice(&old[11..200]);
  assert_serial(&observed, &[rem_then_trim, trim_then_rem]);
}

#[test]
fn lset_same_chunk_count_skips_directory_rewrite() {
  let fixture = fault_fixture(QueueCfg {
    chunk_item_max: 4,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..24).map(item).collect();
  block_on(fixture.queue.rpush(b"lc", &item_li)).unwrap();
  reset_trace(&fixture.state);
  assert!(block_on(fixture.queue.lset(b"lc", 5, b"new")).unwrap());
  assert_eq!(
    fixture.state.borrow().dir_write_cnt,
    0,
    "LSET keeping the chunk count must not rewrite a directory row"
  );
  assert_eq!(
    block_on(fixture.queue.lindex(b"lc", 5)).unwrap(),
    Some(b"new".to_vec())
  );
}

#[test]
fn linsert_hit_reads_the_touched_directory_row_once() {
  let fixture = fault_fixture(QueueCfg {
    chunk_item_max: 4,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..24).map(item).collect();
  block_on(fixture.queue.rpush(b"li", &item_li)).unwrap();
  reset_trace(&fixture.state);
  assert_eq!(
    block_on(fixture.queue.linsert(b"li", true, &item(5), b"ins")).unwrap(),
    25
  );
  assert_eq!(
    fixture.state.borrow().dir_get_cnt,
    1,
    "LINSERT must read the touched directory count only once"
  );
}

#[test]
fn boundary_trim_pages_the_directory_without_loading_it_all() {
  let fixture = fault_fixture(QueueCfg {
    chunk_item_max: 1,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let item_li: Vec<Vec<u8>> = (0..6_000).map(item).collect();
  block_on(fixture.queue.rpush(b"lt", &item_li)).unwrap();
  let before = fixture.cluster.scan_call_cnt();
  block_on(fixture.queue.ltrim(b"lt", 0, 5_989)).unwrap();
  let scan_cnt = fixture.cluster.scan_call_cnt().saturating_sub(before);
  assert!(
    scan_cnt <= 2,
    "boundary LTRIM loaded the whole directory, scans={scan_cnt}"
  );
  let kept = block_on(fixture.queue.lrange(b"lt", 0, -1)).unwrap();
  assert_eq!(kept.len(), 5_990);
  assert_eq!(kept.first(), Some(&item(0)));
  assert_eq!(kept.last(), Some(&item(5_989)));
}
