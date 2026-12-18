//! Segmented precise stream trimming and bounded foreground transactions.

#[path = "queue/proxy.rs"]
mod proxy;

use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{future::poll_fn, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv::{
  KvError, KvResult,
  rpc::{KvTxnRpc, PrewriteReq, PrewriteResp},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, Error, GroupReadId, GroupStart, IdBound, QueueCfg, StreamId, TrimBy, TrimCfg, ValkeyQueue,
  XAddCfg, XReadGroupCfg,
};
use anydb_valkey_store::ValkeyKeyspace;
use proxy::{KvClientHook, ProxyKvClient};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

fn join2<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
  let mut a = pin!(a);
  let mut b = pin!(b);
  let mut cx = Context::from_waker(Waker::noop());
  let mut a_out = None;
  let mut b_out = None;
  loop {
    if a_out.is_none()
      && let Poll::Ready(value) = a.as_mut().poll(&mut cx)
    {
      a_out = Some(value);
    }
    if b_out.is_none()
      && let Poll::Ready(value) = b.as_mut().poll(&mut cx)
    {
      b_out = Some(value);
    }
    match (a_out, b_out) {
      (Some(a_value), Some(b_value)) => return (a_value, b_value),
      (a_value, b_value) => {
        a_out = a_value;
        b_out = b_value;
      }
    }
  }
}

fn org() -> OrgId {
  OrgId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn id(idx: u64) -> StreamId {
  StreamId::new(idx, 0)
}

#[derive(Default)]
struct TraceState {
  max_prewrite: usize,
  prewrite_cnt: usize,
  pause_prewrite: bool,
}

#[derive(Clone, Default)]
struct TraceHook {
  state: Rc<RefCell<TraceState>>,
}

type TraceClient = ProxyKvClient<TraceHook>;

impl TraceClient {
  fn new_trace(inner: MockTiKvClient) -> Self {
    ProxyKvClient::new(inner, TraceHook::default())
  }

  fn reset(&self) {
    let mut state = self.state.borrow_mut();
    state.max_prewrite = 0;
    state.prewrite_cnt = 0;
  }

  fn max_prewrite(&self) -> usize {
    self.state.borrow().max_prewrite
  }

  fn prewrite_cnt(&self) -> usize {
    self.state.borrow().prewrite_cnt
  }

  fn pause_next_prewrite(&self) {
    self.state.borrow_mut().pause_prewrite = true;
  }
}

impl KvClientHook for TraceHook {
  async fn on_prewrite(&self, inner: &MockTiKvClient, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let paused = {
      let mut state = self.state.borrow_mut();
      state.prewrite_cnt = state.prewrite_cnt.saturating_add(1);
      state.max_prewrite = state.max_prewrite.max(req.mutation_li.len());
      let paused = state.pause_prewrite;
      state.pause_prewrite = false;
      paused
    };
    if paused {
      let mut yielded = false;
      poll_fn(|cx| {
        if yielded {
          Poll::Ready(())
        } else {
          yielded = true;
          cx.waker().wake_by_ref();
          Poll::Pending
        }
      })
      .await;
    }
    inner.prewrite(req).await
  }
}

fn setup() -> (ValkeyQueue<TraceClient>, TraceClient, MockCluster) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = TraceClient::new_trace(MockTiKvClient::new(cluster.clone(), codec));
  let queue = ValkeyQueue::new(client.clone(), keyspace, org(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms);
  (queue, client, cluster)
}

fn add(queue: &ValkeyQueue<TraceClient>, idx: u64) {
  add_at(queue, b"s", idx);
}

fn add_at(queue: &ValkeyQueue<TraceClient>, key: &[u8], idx: u64) {
  block_on(queue.xadd(
    key,
    AddId::Explicit(id(idx)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
}

fn seed(queue: &ValkeyQueue<TraceClient>, cnt: u64) {
  for idx in 1..=cnt {
    add(queue, idx);
  }
}

fn xtrim(queue: &ValkeyQueue<TraceClient>, cfg: TrimCfg) -> u64 {
  block_on(queue.xtrim(b"s", &cfg)).unwrap()
}

fn range_id_li(queue: &ValkeyQueue<TraceClient>, key: &[u8]) -> Vec<StreamId> {
  block_on(queue.xrange(key, IdBound::Minus, IdBound::Plus, None))
    .unwrap()
    .into_iter()
    .map(|entry| entry.id)
    .collect()
}

#[test]
fn exact_xtrim_retires_segments_with_bounded_transaction() {
  let (queue, client, _cluster) = setup();
  seed(&queue, 3_000);
  client.reset();
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(10),
      approx: false,
      limit: None,
    },
  ))
  .unwrap();
  assert_eq!(removed, 2_990);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 10);
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_li.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    (2_991..=3_000).map(id).collect::<Vec<_>>()
  );
  assert!(client.prewrite_cnt() > 1);
  assert!(
    client.max_prewrite() <= 512,
    "transaction grew linearly: {}",
    client.max_prewrite()
  );
}

#[test]
fn exact_minid_xtrim_across_segments_and_restart() {
  let (queue, _client, cluster) = setup();
  seed(&queue, 2_500);
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MinId(id(2_000)),
      approx: false,
      limit: None,
    },
  ))
  .unwrap();
  assert_eq!(removed, 1_999);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 501);
  let first = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, Some(1)))
    .unwrap()
    .remove(0);
  assert_eq!(first.id, id(2_000));

  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let restarted = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace,
    org(),
    db(),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(now_ms);
  assert_eq!(block_on(restarted.xlen(b"s")).unwrap(), 501);
  let all = block_on(restarted.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(all.len(), 501);
  assert_eq!(all.first().map(|entry| entry.id), Some(id(2_000)));
  assert_eq!(all.last().map(|entry| entry.id), Some(id(2_500)));
}

#[test]
fn exact_xtrim_zero_clears_all_entries_and_reopens() {
  let (queue, _client, _cluster) = setup();
  seed(&queue, 2_300);
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    },
  ))
  .unwrap();
  assert_eq!(removed, 2_300);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
  assert!(
    block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None))
      .unwrap()
      .is_empty()
  );
  add(&queue, 2_301);
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.len, 1);
  assert_eq!(info.first.map(|entry| entry.id), Some(id(2_301)));
}

#[test]
fn approximate_xtrim_respects_limit_and_work_budget() {
  let (queue, client, _cluster) = setup();
  seed(&queue, 3_000);
  client.reset();
  let removed = xtrim(
    &queue,
    TrimCfg {
      by: TrimBy::MaxLen(1_000),
      approx: true,
      limit: Some(500),
    },
  );
  assert_eq!(removed, 500);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2_500);
  let id_li = range_id_li(&queue, b"s");
  assert_eq!(id_li.first().copied(), Some(id(501)));
  assert_eq!(id_li.last().copied(), Some(id(3_000)));
  assert!(
    client.max_prewrite() <= 512,
    "approximate limit grew the transaction: {}",
    client.max_prewrite()
  );

  client.reset();
  let removed = xtrim(
    &queue,
    TrimCfg {
      by: TrimBy::MinId(id(1_500)),
      approx: true,
      limit: None,
    },
  );
  assert_eq!(removed, 999);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1_501);
  let id_li = range_id_li(&queue, b"s");
  assert_eq!(id_li.first().copied(), Some(id(1_500)));
  assert_eq!(id_li.last().copied(), Some(id(3_000)));
  assert!(
    client.max_prewrite() <= 512,
    "approximate minid grew the transaction: {}",
    client.max_prewrite()
  );
}

#[test]
fn xadd_inline_trim_across_segments_stays_bounded() {
  let (queue, client, _cluster) = setup();
  seed(&queue, 2_500);
  client.reset();
  let cfg = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(5),
      approx: false,
      limit: None,
    }),
  };
  let added = block_on(queue.xadd(
    b"s",
    AddId::Explicit(id(2_501)),
    &[b"f".to_vec(), b"v".to_vec()],
    &cfg,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(added, id(2_501));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 5);
  assert_eq!(
    range_id_li(&queue, b"s"),
    (2_497..=2_501).map(id).collect::<Vec<_>>()
  );
  assert!(client.prewrite_cnt() > 1);
  assert!(
    client.max_prewrite() <= 512,
    "xadd exact trim grew the transaction: {}",
    client.max_prewrite()
  );
}

#[test]
fn xadd_inline_trim_edge_cases_cross_segments() {
  let (queue, _client, _cluster) = setup();
  seed(&queue, 2_100);
  let maxlen_zero = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    }),
  };
  let added = block_on(queue.xadd(
    b"s",
    AddId::Explicit(id(2_101)),
    &[b"f".to_vec(), b"v".to_vec()],
    &maxlen_zero,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(added, id(2_101));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
  assert!(range_id_li(&queue, b"s").is_empty());
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.last_id, id(2_101));
  assert_eq!(info.max_deleted_id, id(2_101));

  for idx in 3_001..=5_100_u64 {
    add_at(&queue, b"t", idx);
  }
  let limited = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MinId(id(999_999)),
      approx: true,
      limit: Some(100),
    }),
  };
  block_on(queue.xadd(
    b"t",
    AddId::Explicit(id(5_101)),
    &[b"f".to_vec(), b"v".to_vec()],
    &limited,
  ))
  .unwrap();
  assert_eq!(block_on(queue.xlen(b"t")).unwrap(), 2_001);
  let id_li = range_id_li(&queue, b"t");
  assert_eq!(id_li.first().copied(), Some(id(3_101)));
  assert_eq!(id_li.last().copied(), Some(id(5_101)));

  let enough = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MinId(id(999_999)),
      approx: true,
      limit: Some(5_000),
    }),
  };
  block_on(queue.xadd(
    b"t",
    AddId::Explicit(id(5_102)),
    &[b"f".to_vec(), b"v".to_vec()],
    &enough,
  ))
  .unwrap();
  assert_eq!(block_on(queue.xlen(b"t")).unwrap(), 0);
  assert!(range_id_li(&queue, b"t").is_empty());
  let info = block_on(queue.xinfo_stream(b"t")).unwrap();
  assert_eq!(info.last_id, id(5_102));
  assert_eq!(info.max_deleted_id, id(5_102));
}

#[test]
fn trim_keeps_pending_rows_after_removing_entries() {
  let (queue, _client, _cluster) = setup();
  seed(&queue, 1_200);
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  let read = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &[b"s".to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg {
      count: Some(1_200),
      block: None,
      noack: false,
    },
  ))
  .unwrap()
  .unwrap();
  assert_eq!(read[0].entry_li.len(), 1_200);
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 1_200);
  assert_eq!(pending.min_id, Some(id(1)));
  assert_eq!(pending.max_id, Some(id(1_200)));

  let removed = xtrim(
    &queue,
    TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    },
  );
  assert_eq!(removed, 1_200);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 1_200);
  assert_eq!(pending.min_id, Some(id(1)));
  assert_eq!(pending.max_id, Some(id(1_200)));
  assert_eq!(
    block_on(queue.xack(b"s", b"g", &[id(1), id(1_200)])).unwrap(),
    2
  );
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 1_198);
}

#[test]
fn xdel_across_segments_and_tail_reuse_keep_order() {
  let (queue, _client, _cluster) = setup();
  seed(&queue, 2_500);
  let removed = block_on(queue.xdel(
    b"s",
    &[id(1), id(1_024), id(1_025), id(2_048), id(2_049), id(2_500)],
  ))
  .unwrap();
  assert_eq!(removed, 6);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2_494);
  let id_li = range_id_li(&queue, b"s");
  assert_eq!(id_li.first().copied(), Some(id(2)));
  assert_eq!(id_li.last().copied(), Some(id(2_499)));
  assert_eq!(id_li.len(), 2_494);

  add(&queue, 2_501);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2_495);
  let id_li = range_id_li(&queue, b"s");
  assert_eq!(id_li.first().copied(), Some(id(2)));
  assert_eq!(id_li.last().copied(), Some(id(2_501)));
  assert_eq!(id_li.len(), 2_495);
}

#[test]
fn segmented_ranges_cross_pages_and_reverse_order() {
  let (queue, _client, _cluster) = setup();
  seed(&queue, 2_500);
  let head = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, Some(1_100))).unwrap();
  assert_eq!(head.len(), 1_100);
  assert_eq!(head.first().map(|entry| entry.id), Some(id(1)));
  assert_eq!(head.last().map(|entry| entry.id), Some(id(1_100)));
  let tail = block_on(queue.xrevrange(b"s", IdBound::Plus, IdBound::Minus, Some(5))).unwrap();
  assert_eq!(
    tail.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    (2_496..=2_500).rev().map(id).collect::<Vec<_>>()
  );
  let forward = block_on(queue.xrange(
    b"s",
    IdBound::Included(id(1_020)),
    IdBound::Excluded(id(1_030)),
    None,
  ))
  .unwrap();
  assert_eq!(
    forward.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    (1_020..1_030).map(id).collect::<Vec<_>>()
  );
  let reverse = block_on(queue.xrevrange(
    b"s",
    IdBound::Included(id(1_030)),
    IdBound::Included(id(1_020)),
    None,
  ))
  .unwrap();
  assert_eq!(
    reverse.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    (1_020..=1_030).rev().map(id).collect::<Vec<_>>()
  );
}

fn trim_maxlen_zero_peak(entry_cnt: u64) -> (usize, usize) {
  let (queue, client, _cluster) = setup();
  seed(&queue, entry_cnt);
  client.reset();
  let removed = xtrim(
    &queue,
    TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    },
  );
  assert_eq!(removed, entry_cnt);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
  (client.max_prewrite(), client.prewrite_cnt())
}

#[test]
fn exact_trim_transaction_size_is_scale_independent() {
  let (small_peak, small_cnt) = trim_maxlen_zero_peak(33_000);
  let (large_peak, large_cnt) = trim_maxlen_zero_peak(66_000);
  assert!(large_cnt > small_cnt, "large trim did not take more passes");
  assert!(small_peak <= 512 && large_peak <= 512);
  assert_eq!(
    large_peak, small_peak,
    "foreground transaction grew with entry count: {small_peak} vs {large_peak}"
  );
}

#[test]
fn concurrent_xadd_and_xtrim_conflict_then_retry() {
  let (queue, client, _cluster) = setup();
  seed(&queue, 2_000);
  client.pause_next_prewrite();
  let cfg = XAddCfg::default();
  let (add_out, trim_out) = join2(
    queue.xadd(
      b"s",
      AddId::Explicit(id(2_001)),
      &[b"f".to_vec(), b"v".to_vec()],
      &cfg,
    ),
    queue.xtrim(
      b"s",
      &TrimCfg {
        by: TrimBy::MaxLen(1_500),
        approx: false,
        limit: None,
      },
    ),
  );
  assert!(matches!(add_out, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(trim_out.unwrap(), 500);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1_500);
  let retried = block_on(queue.xadd(
    b"s",
    AddId::Explicit(id(2_001)),
    &[b"f".to_vec(), b"v".to_vec()],
    &cfg,
  ))
  .unwrap();
  assert_eq!(retried, Some(id(2_001)));
  let id_li = range_id_li(&queue, b"s");
  assert_eq!(id_li.first().copied(), Some(id(501)));
  assert_eq!(id_li.last().copied(), Some(id(2_001)));
  assert_eq!(id_li.len(), 1_501);
}

#[test]
fn concurrent_xadd_and_xdel_conflict_then_retry() {
  let (queue, client, _cluster) = setup();
  seed(&queue, 1_500);
  client.pause_next_prewrite();
  let cfg = XAddCfg::default();
  let (add_out, del_out) = join2(
    queue.xadd(
      b"s",
      AddId::Explicit(id(1_501)),
      &[b"f".to_vec(), b"v".to_vec()],
      &cfg,
    ),
    queue.xdel(b"s", &[id(1), id(1_024)]),
  );
  assert!(matches!(add_out, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(del_out.unwrap(), 2);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1_498);
  let retried = block_on(queue.xadd(
    b"s",
    AddId::Explicit(id(1_501)),
    &[b"f".to_vec(), b"v".to_vec()],
    &cfg,
  ))
  .unwrap();
  assert_eq!(retried, Some(id(1_501)));
  let id_li = range_id_li(&queue, b"s");
  assert_eq!(id_li.first().copied(), Some(id(2)));
  assert_eq!(id_li.last().copied(), Some(id(1_501)));
  assert_eq!(id_li.len(), 1_499);
}
