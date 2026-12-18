//! Consumer-indexed `XPENDING` range isolation, scale, bound and race tests.

use core::cell::RefCell;
use std::{collections::BTreeSet, rc::Rc};

use anydb_kv::{
  GetReq, KvClient, KvError, KvResult, ScanReq,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, PairLi, ValueLi};
use anydb_valkey_queue::{
  AddId, Error, GroupReadId, GroupStart, IdBound, PendingRangeCfg, QueueCfg, StreamId, ValkeyQueue,
  XAddCfg, XReadGroupCfg,
};
use anydb_valkey_store::ValkeyKeyspace;
use ihash::HashMap;

use super::support::{KvClientHook, ProxyKvClient, block_on, db, now_ms, org, set_now};

fn id(ms: u64) -> StreamId {
  StreamId::new(ms, 0)
}

fn id_suffix(stream_id: StreamId) -> [u8; 16] {
  let mut out = [0_u8; 16];
  out[..8].copy_from_slice(&stream_id.ms.to_be_bytes());
  out[8..].copy_from_slice(&stream_id.seq.to_be_bytes());
  out
}

#[derive(Clone)]
struct ScanTrace {
  begin: Vec<u8>,
  end: Vec<u8>,
  limit: u32,
  row_cnt: usize,
  region_cnt: usize,
}

#[derive(Default)]
struct TraceState {
  scan_li: Vec<ScanTrace>,
  get_batch_li: Vec<usize>,
  get_byte_li: Vec<usize>,
  write_cnt: usize,
  region_id_set: BTreeSet<u64>,
  scan_region_id_set: BTreeSet<u64>,
  fail_batch_get: bool,
  capture_raw: bool,
  captured_pel: HashMap<[u8; 16], Vec<u8>>,
  override_armed: bool,
  pel_override: HashMap<[u8; 16], Option<Vec<u8>>>,
}

#[derive(Clone)]
struct TracingHook {
  cluster: MockCluster,
  state: Rc<RefCell<TraceState>>,
}

type TracingClient = ProxyKvClient<TracingHook>;

impl TracingClient {
  fn new_tracing(inner: MockTiKvClient, cluster: MockCluster) -> Self {
    ProxyKvClient::new(
      inner,
      TracingHook {
        cluster,
        state: Rc::new(RefCell::new(TraceState::default())),
      },
    )
  }

  fn reset_trace(&self) {
    let mut state = self.state.borrow_mut();
    state.scan_li.clear();
    state.get_batch_li.clear();
    state.get_byte_li.clear();
    state.write_cnt = 0;
    state.region_id_set.clear();
    state.scan_region_id_set.clear();
  }

  fn arm_batch_fail(&self) {
    self.state.borrow_mut().fail_batch_get = true;
  }

  fn enable_capture(&self, enabled: bool) {
    self.state.borrow_mut().capture_raw = enabled;
  }

  fn captured_raw(&self, stream_id: StreamId) -> Option<Vec<u8>> {
    self
      .state
      .borrow()
      .captured_pel
      .get(&id_suffix(stream_id))
      .cloned()
  }

  fn set_pel_override(&self, stream_id: StreamId, val: Option<Vec<u8>>) {
    let mut state = self.state.borrow_mut();
    state.override_armed = true;
    state.pel_override.insert(id_suffix(stream_id), val);
  }

  fn clear_pel_override(&self) {
    let mut state = self.state.borrow_mut();
    state.override_armed = false;
    state.pel_override.clear();
  }

  fn snapshot(&self) -> TraceSnapshot {
    let state = self.state.borrow();
    TraceSnapshot {
      scan_li: state.scan_li.clone(),
      get_batch_li: state.get_batch_li.clone(),
      get_byte_li: state.get_byte_li.clone(),
      write_cnt: state.write_cnt,
      region_cnt: state.region_id_set.len(),
      scan_region_cnt: state.scan_region_id_set.len(),
    }
  }
}

impl TracingHook {
  fn record_key_region_li(&self, inner: &MockTiKvClient, key_li: &[Vec<u8>]) {
    let mut state = self.state.borrow_mut();
    for key in key_li {
      let packed = inner.keyspace().pack_key(key);
      let mut end = packed.clone();
      end.push(0);
      for route in self.cluster.route(&packed, &end) {
        state.region_id_set.insert(route.region_id);
      }
    }
  }
}

impl KvClientHook for TracingHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    {
      let mut state = self.state.borrow_mut();
      state.write_cnt = state.write_cnt.saturating_add(req.mutation_li.len());
    }
    inner.prewrite(req).await
  }

  async fn on_get(&self, inner: &MockTiKvClient, req: GetReq) -> KvResult<ValueLi> {
    if req.key_li.len() >= 2 && self.state.borrow().fail_batch_get {
      self.state.borrow_mut().fail_batch_get = false;
      return Err(KvError::Coprocessor("injected batch read failure"));
    }
    self.record_key_region_li(inner, &req.key_li);
    let key_cnt = req.key_li.len();
    let req_key_li = req.key_li.clone();
    let req_byte: usize = req_key_li.iter().map(Vec::len).sum();
    let mut val_li = inner.get(req).await?;
    let mut state = self.state.borrow_mut();
    if state.capture_raw {
      for (key, val) in req_key_li.iter().zip(val_li.iter()) {
        if let Some(raw) = val
          && key.len() >= 16
          && let Ok(suffix) = <[u8; 16]>::try_from(&key[key.len() - 16..])
        {
          state.captured_pel.insert(suffix, raw.clone());
        }
      }
    }
    if state.override_armed && !state.scan_li.is_empty() {
      for (key, val) in req_key_li.iter().zip(val_li.iter_mut()) {
        if key.len() >= 16
          && let Ok(suffix) = <[u8; 16]>::try_from(&key[key.len() - 16..])
          && let Some(overridden) = state.pel_override.get(&suffix)
        {
          *val = overridden.clone();
        }
      }
    }
    let val_byte: usize = val_li.iter().flatten().map(Vec::len).sum();
    state.get_batch_li.push(key_cnt);
    state.get_byte_li.push(req_byte.saturating_add(val_byte));
    Ok(val_li)
  }

  async fn on_scan(&self, inner: &MockTiKvClient, req: ScanReq) -> KvResult<PairLi> {
    let packed = inner.keyspace().pack_range(&req.begin, &req.end);
    let route_li = self.cluster.route(&packed.start, &packed.end);
    let begin = req.begin.clone();
    let end = req.end.clone();
    let limit = req.limit;
    let pair_li = inner.scan(req).await?;
    let mut state = self.state.borrow_mut();
    for route in &route_li {
      state.region_id_set.insert(route.region_id);
      state.scan_region_id_set.insert(route.region_id);
    }
    state.scan_li.push(ScanTrace {
      begin,
      end,
      limit,
      row_cnt: pair_li.len(),
      region_cnt: route_li.len(),
    });
    Ok(pair_li)
  }
}

struct TraceSnapshot {
  scan_li: Vec<ScanTrace>,
  get_batch_li: Vec<usize>,
  get_byte_li: Vec<usize>,
  write_cnt: usize,
  region_cnt: usize,
  scan_region_cnt: usize,
}

impl TraceSnapshot {
  fn scan_row_total(&self) -> usize {
    self.scan_li.iter().map(|scan| scan.row_cnt).sum()
  }
}

struct Fixture {
  queue: ValkeyQueue<TracingClient>,
  client: TracingClient,
  cluster: MockCluster,
}

fn setup() -> Fixture {
  set_now(1_700_000_000_000);
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client =
    TracingClient::new_tracing(MockTiKvClient::new(cluster.clone(), codec), cluster.clone());
  let queue = ValkeyQueue::new(client.clone(), keyspace, org(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms);
  Fixture {
    queue,
    client,
    cluster,
  }
}

fn add(queue: &ValkeyQueue<TracingClient>, key: &[u8], stream_id: StreamId) {
  block_on(queue.xadd(
    key,
    AddId::Explicit(stream_id),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
}

fn create_group(queue: &ValkeyQueue<TracingClient>, key: &[u8], group: &[u8]) {
  block_on(queue.xgroup_create(key, group, GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
}

fn read_new(
  queue: &ValkeyQueue<TracingClient>,
  key: &[u8],
  group: &[u8],
  consumer: &[u8],
  count: usize,
) -> Vec<StreamId> {
  block_on(queue.xreadgroup(
    group,
    consumer,
    &[key.to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg {
      count: Some(count),
      ..XReadGroupCfg::default()
    },
  ))
  .unwrap()
  .map(|read_li| {
    read_li
      .into_iter()
      .flat_map(|read| read.entry_li)
      .map(|entry| entry.id)
      .collect()
  })
  .unwrap_or_default()
}

fn pending_range(
  queue: &ValkeyQueue<TracingClient>,
  key: &[u8],
  group: &[u8],
  cfg: &PendingRangeCfg,
) -> Vec<StreamId> {
  block_on(queue.xpending_range(key, group, cfg))
    .unwrap()
    .into_iter()
    .map(|entry| entry.id)
    .collect()
}

fn b_range(queue: &ValkeyQueue<TracingClient>, start: IdBound, end: IdBound) -> Vec<StreamId> {
  pending_bound(queue, start, end, 10, Some(b"b"))
}

fn pending_bound(
  queue: &ValkeyQueue<TracingClient>,
  start: IdBound,
  end: IdBound,
  count: usize,
  consumer: Option<&[u8]>,
) -> Vec<StreamId> {
  pending_range(
    queue,
    b"s",
    b"g",
    &PendingRangeCfg {
      idle_ms: None,
      start,
      end,
      count,
      consumer: consumer.map(<[u8]>::to_vec),
    },
  )
}

#[test]
fn controlled_scale_consumer_filter_avoids_other_consumers_and_writes() {
  let Fixture {
    queue,
    client,
    cluster,
  } = setup();
  let other_total = 2_500_u64;
  for idx in 1..=other_total {
    add(&queue, b"s", id(idx));
  }
  create_group(&queue, b"s", b"g");

  // Seed 1,500 deleted-consumer tombstones before 1,000 `a` rows so the
  // unfiltered group path spans multiple pages across regions and cleans up.
  let stale_total = 1_500_u64;
  let mut read_stale = 0_u64;
  while read_stale < stale_total {
    let want = usize::try_from((stale_total - read_stale).min(1_000)).unwrap();
    let got = read_new(&queue, b"s", b"g", b"stale", want).len() as u64;
    if got == 0 {
      break;
    }
    read_stale += got;
  }
  assert_eq!(read_stale, stale_total);
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"stale")).unwrap(),
    stale_total
  );

  let mut read_a = 0_u64;
  let a_target = other_total - stale_total;
  while read_a < a_target {
    let got = read_new(&queue, b"s", b"g", b"a", 1_000).len() as u64;
    if got == 0 {
      break;
    }
    read_a += got;
  }
  assert_eq!(read_a, a_target);

  // Fix one live record for `b` at the tail after `a`'s records.
  let b_id = id(other_total + 1);
  add(&queue, b"s", b_id);
  assert_eq!(read_new(&queue, b"s", b"g", b"b", 10), vec![b_id]);

  // Split regions across stored keys so the group-wide PEL spans multiple regions.
  let stored_key_li = cluster.key_li();
  for idx in (400..stored_key_li.len()).step_by(400) {
    cluster.split_region(&stored_key_li[idx]);
  }

  // Baseline 1: filtered query for `a` records `a`'s index key range.
  client.reset_trace();
  let a_first = pending_bound(&queue, IdBound::Minus, IdBound::Plus, 1, Some(b"a"));
  assert_eq!(a_first, vec![id(stale_total + 1)]);
  let a_trace = client.snapshot();
  assert_eq!(a_trace.scan_li.len(), 1);
  assert_eq!(a_trace.write_cnt, 0);

  // Filtered query for `b` with no IDLE and 1 candidate:
  // 1 consumer lookup + 1 index page (1 row) + 1 group batch read, 0 writes.
  client.reset_trace();
  let b_only = pending_bound(&queue, IdBound::Minus, IdBound::Plus, 1, Some(b"b"));
  assert_eq!(b_only, vec![b_id]);
  let b_trace = client.snapshot();
  assert_eq!(b_trace.scan_li.len(), 1);
  assert_eq!(b_trace.scan_row_total(), 1);
  assert_eq!(b_trace.scan_li[0].limit, 1);
  assert_eq!(b_trace.scan_li[0].region_cnt, 1);
  assert_eq!(b_trace.get_batch_li, vec![1, 1, 1, 1]);
  assert_eq!(b_trace.write_cnt, 0);
  assert_eq!(b_trace.scan_region_cnt, 1);
  // `b`'s consumer index key range is strictly disjoint from `a`'s index range.
  assert!(
    b_trace.scan_li[0].end <= a_trace.scan_li[0].begin
      || b_trace.scan_li[0].begin >= a_trace.scan_li[0].end
  );

  // Missing consumer returns empty without any scan or write.
  client.reset_trace();
  let missing = pending_bound(&queue, IdBound::Minus, IdBound::Plus, 10, Some(b"missing"));
  assert!(missing.is_empty());
  let missing_trace = client.snapshot();
  assert_eq!(missing_trace.scan_li.len(), 0);
  assert_eq!(missing_trace.scan_row_total(), 0);
  assert_eq!(missing_trace.get_batch_li, vec![1, 1, 1]);
  assert_eq!(missing_trace.write_cnt, 0);

  // Unfiltered group query still scans multiple pages across regions and cleans tombstones.
  client.reset_trace();
  let unfiltered = pending_bound(&queue, IdBound::Minus, IdBound::Plus, 1, None);
  assert_eq!(unfiltered, vec![id(stale_total + 1)]);
  let group_trace = client.snapshot();
  assert_eq!(group_trace.scan_li.len(), 2);
  assert_eq!(group_trace.scan_row_total(), 2_048);
  assert!(group_trace.write_cnt > usize::try_from(stale_total).unwrap());
  assert!(group_trace.scan_li[0].region_cnt > b_trace.scan_li[0].region_cnt);
  assert!(group_trace.scan_region_cnt > b_trace.scan_region_cnt);
  assert!(group_trace.region_cnt > b_trace.region_cnt);

  // Querying `b` after IDLE filtering still only scans `b`'s index without touching `a`.
  set_now(now_ms().saturating_add(5_000));
  let b_fresh = id(other_total + 2);
  add(&queue, b"s", b_fresh);
  assert_eq!(read_new(&queue, b"s", b"g", b"b", 10), vec![b_fresh]);
  client.reset_trace();
  let b_idle = pending_range(
    &queue,
    b"s",
    b"g",
    &PendingRangeCfg {
      idle_ms: Some(4_000),
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 10,
      consumer: Some(b"b".to_vec()),
    },
  );
  assert_eq!(b_idle, vec![b_id]);
  let idle_trace = client.snapshot();
  assert_eq!(idle_trace.scan_li.len(), 1);
  assert_eq!(idle_trace.scan_row_total(), 2);
  assert_eq!(idle_trace.get_batch_li, vec![1, 1, 1, 2]);
  assert_eq!(idle_trace.write_cnt, 0);
}

#[test]
fn large_group_and_consumer_names_split_batch_reads_by_byte_budget() {
  let Fixture { queue, client, .. } = setup();
  let big_group = vec![b'g'; 16_384];
  let big_consumer = vec![b'c'; 16_384];
  let total = 80_u64;
  for idx in 1..=total {
    add(&queue, b"s", id(idx));
  }
  create_group(&queue, b"s", &big_group);
  let delivered = read_new(&queue, b"s", &big_group, &big_consumer, total as usize);
  assert_eq!(delivered.len(), total as usize);

  client.reset_trace();
  let out = pending_range(
    &queue,
    b"s",
    &big_group,
    &PendingRangeCfg {
      idle_ms: None,
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 100,
      consumer: Some(big_consumer),
    },
  );
  assert_eq!(out, (1..=total).map(id).collect::<Vec<_>>());
  let trace = client.snapshot();
  // 80 rows with ~32 KiB combined key+value exceed the 1 MiB batch cap, so the
  // group-row lookup splits into bounded multi-row batches instead of 1-by-1.
  let pel_batch_li = &trace.get_batch_li[3..];
  assert!(pel_batch_li.len() >= 2);
  assert!(pel_batch_li.iter().all(|cnt| *cnt >= 16));
  let pel_byte_li = &trace.get_byte_li[3..];
  assert!(pel_byte_li.iter().all(|byte| *byte <= (1 << 20)));
  assert_eq!(trace.write_cnt, 0);
}

#[test]
fn open_closed_bounds_and_max_stream_id() {
  let Fixture { queue, client, .. } = setup();
  let id_li = [id(1), id(2), id(3), id(4), StreamId::MAX];
  for stream_id in id_li {
    add(&queue, b"s", stream_id);
  }
  create_group(&queue, b"s", b"g");
  assert_eq!(read_new(&queue, b"s", b"g", b"b", 10), id_li);

  assert_eq!(
    b_range(&queue, IdBound::Included(id(1)), IdBound::Included(id(3))),
    vec![id(1), id(2), id(3)]
  );
  assert_eq!(
    b_range(
      &queue,
      IdBound::Included(StreamId::ZERO),
      IdBound::Included(id(2))
    ),
    vec![id(1), id(2)]
  );
  assert_eq!(
    b_range(&queue, IdBound::Excluded(id(1)), IdBound::Excluded(id(4))),
    vec![id(2), id(3)]
  );
  assert_eq!(
    b_range(&queue, IdBound::Included(StreamId::MAX), IdBound::Plus),
    vec![StreamId::MAX]
  );
  assert_eq!(
    b_range(&queue, IdBound::Minus, IdBound::Included(StreamId::MAX)),
    id_li
  );
  assert_eq!(
    b_range(&queue, IdBound::Minus, IdBound::Excluded(StreamId::MAX)),
    vec![id(1), id(2), id(3), id(4)]
  );
  assert_eq!(
    b_range(
      &queue,
      IdBound::Included(StreamId::MAX),
      IdBound::Included(StreamId::MAX)
    ),
    vec![StreamId::MAX]
  );

  // Inverted and open-closed singleton empty bounds issue zero index scans.
  client.reset_trace();
  for (start, end) in [
    (IdBound::Excluded(id(2)), IdBound::Included(id(2))),
    (IdBound::Included(id(2)), IdBound::Excluded(id(2))),
    (IdBound::Included(id(3)), IdBound::Included(id(1))),
    (IdBound::Excluded(StreamId::MAX), IdBound::Plus),
    (IdBound::Plus, IdBound::Minus),
  ] {
    assert!(b_range(&queue, start, end).is_empty());
  }
  assert_eq!(client.snapshot().scan_li.len(), 0);
}

#[test]
fn concurrent_xclaim_and_xack_mismatch_skips_and_continues_paging() {
  let Fixture { queue, client, .. } = setup();
  for idx in 1..=7_u64 {
    add(&queue, b"s", id(idx));
  }
  create_group(&queue, b"s", b"g");

  // Capture a valid `PendingMeta` payload owned by `a` and an older version
  // payload owned by a deleted `b` instance, then recreate `b` with `3..=7`.
  assert_eq!(read_new(&queue, b"s", b"g", b"a", 1), vec![id(1)]);
  assert_eq!(read_new(&queue, b"s", b"g", b"b", 1), vec![id(2)]);
  client.enable_capture(true);
  let _ = pending_bound(&queue, IdBound::Minus, IdBound::Plus, 10, Some(b"a"));
  let _ = pending_bound(&queue, IdBound::Minus, IdBound::Plus, 10, Some(b"b"));
  client.enable_capture(false);
  let raw_a = client.captured_raw(id(1)).unwrap();
  let raw_b_stale = client.captured_raw(id(2)).unwrap();

  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"b")).unwrap(),
    1
  );
  assert_eq!(
    read_new(&queue, b"s", b"g", b"b", 10),
    vec![id(3), id(4), id(5), id(6), id(7)]
  );

  // Simulate: `3` removed by concurrent XACK, `4` claimed by `a`, `5` carries
  // a stale consumer version, while `6` and `7` remain owned by current `b`.
  client.set_pel_override(id(3), None);
  client.set_pel_override(id(4), Some(raw_a));
  client.set_pel_override(id(5), Some(raw_b_stale));

  client.reset_trace();
  let got = pending_bound(&queue, IdBound::Minus, IdBound::Plus, 2, Some(b"b"));
  assert_eq!(got, vec![id(6), id(7)]);
  let trace = client.snapshot();
  // Page 1 read `count = 2` candidates (`3, 4`), skipped both, and continued
  // scanning page 2 (`5, 6, 7`), skipping `5` and filling `count = 2`.
  assert_eq!(trace.scan_li.len(), 2);
  assert_eq!(trace.write_cnt, 0);

  // Exhausting the interval when every candidate mismatches returns empty cleanly.
  client.set_pel_override(id(6), None);
  client.set_pel_override(id(7), None);
  assert!(pending_bound(&queue, IdBound::Minus, IdBound::Plus, 10, Some(b"b")).is_empty());
  client.clear_pel_override();
}

#[test]
fn recreated_consumer_same_name_and_batch_read_retry() {
  let Fixture { queue, client, .. } = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", id(idx));
  }
  create_group(&queue, b"s", b"g");
  assert_eq!(read_new(&queue, b"s", b"g", b"c1", 2), vec![id(1), id(2)]);
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"c1")).unwrap(),
    2
  );
  assert!(block_on(queue.xgroup_createconsumer(b"s", b"g", b"c1")).unwrap());

  // Rebuilt consumer must not resurrect old rows and needs zero scans when empty.
  client.reset_trace();
  assert!(pending_bound(&queue, IdBound::Minus, IdBound::Plus, 10, Some(b"c1")).is_empty());
  assert_eq!(client.snapshot().scan_li.len(), 0);

  assert_eq!(
    read_new(&queue, b"s", b"g", b"c1", 10),
    vec![id(3), id(4), id(5)]
  );

  // Inject a batch-read failure on the group PEL lookup, then retry cleanly.
  client.arm_batch_fail();
  let failed = block_on(queue.xpending_range(
    b"s",
    b"g",
    &PendingRangeCfg {
      idle_ms: None,
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 10,
      consumer: Some(b"c1".to_vec()),
    },
  ));
  assert!(matches!(failed, Err(Error::Kv(_))));

  let retried = pending_bound(&queue, IdBound::Minus, IdBound::Plus, 10, Some(b"c1"));
  assert_eq!(retried, vec![id(3), id(4), id(5)]);
}
