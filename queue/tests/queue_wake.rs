use core::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
  time::Duration,
};

use anydb_base::{DatabaseId, KeyspaceId, OrgId, Tso};
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_frame::Frame;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, GroupReadId, GroupStart, KeyWakeInbox, KeyWakeMsg, QueueCfg, StreamId, ValkeyQueue,
  Waiter, XAddCfg, XReadGroupCfg, decode_chunk, decode_i64, encode_chunk, encode_i64,
  queue_seq_key,
};
use anydb_valkey_store::{
  DbMapEntry, PhysDb, SubTag, ValkeyKeyspace, key_hash8, meta_key, sub_key,
};
use hio::IoResult;

thread_local! {
  static REMOTE_WAKE_CNT: Cell<u32> = const { Cell::new(0) };
}

fn remote_wake() -> IoResult<()> {
  REMOTE_WAKE_CNT.with(|cnt| cnt.set(cnt.get().saturating_add(1)));
  Ok(())
}

fn watch_event(key: &[u8]) -> WatchEvent {
  WatchEvent {
    payload: WatchPayload::Key(key.to_vec()),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::BlockingList,
  }
}

#[test]
fn chunk_round_trips_multiple_rows() {
  let item_li = vec![b"a".to_vec(), Vec::new(), b"longer row".to_vec()];
  let raw = encode_chunk(&item_li).unwrap();
  assert_eq!(decode_chunk(&raw).unwrap(), item_li);
}

#[test]
fn corrupt_chunk_is_rejected() {
  assert!(decode_chunk(b"not-a-frame").is_err());
}

#[test]
fn oversized_declared_count_is_rejected_before_allocating() {
  let body = 1_000_u32.to_be_bytes();
  let raw = Frame::pack_adaptive(&body).unwrap();
  assert!(decode_chunk(&raw).is_err());
}

#[test]
fn signed_sequence_encoding_is_order_preserving() {
  let value_li = [i64::MIN, -1_000, -1, 0, 1, 1_000, i64::MAX];
  let mut prev = encode_i64(value_li[0]);
  for value in &value_li[1..] {
    let raw = encode_i64(*value);
    assert!(prev < raw);
    prev = raw;
  }
  for value in value_li {
    assert_eq!(decode_i64(&encode_i64(value)), Some(value));
  }
}

#[test]
fn waiter_notifies_exactly_once() {
  let mut waiter = Waiter::new();
  assert!(waiter.is_pending());
  assert!(waiter.notify());
  assert!(!waiter.notify());
  assert!(!waiter.is_pending());
}

#[test]
fn chunk_key_targets_valkey_keyspace() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(5).unwrap(), "valkey");
  let logical = sub_key(
    OrgId::new(1),
    PhysDb::identity(2),
    3,
    SubTag::Data,
    &encode_i64(-1),
  );
  let key = keyspace.pack(&logical);
  assert_eq!(key, keyspace.pack(&logical));
  let seq = queue_seq_key(OrgId::new(1), PhysDb::identity(2), 9);
  assert_eq!(seq.object_id(), 9);
  assert_eq!(seq.sub_id(), 0);
}

#[test]
fn remote_sleep_gate_wakes_a_parked_inbox() {
  REMOTE_WAKE_CNT.with(|cnt| cnt.set(0));
  let inbox = KeyWakeInbox::new().with_remote(remote_wake);
  assert!(inbox.prepare_sleep(|| false));
  inbox
    .handle()
    .wake(OrgId::new(1), PhysDb::identity(2), b"q", 1)
    .expect("remote wake");
  assert_eq!(REMOTE_WAKE_CNT.with(Cell::get), 1);
  inbox.finish_sleep();
  assert!(inbox.has_pending());
  assert!(!inbox.prepare_sleep(|| true));
}

#[test]
fn a_parked_pump_is_woken_by_the_next_push() {
  use core::{
    pin::pin,
    task::{Context, Poll, Waker},
  };

  let inbox = KeyWakeInbox::new().with_core_pump();
  assert!(inbox.has_pump_signal());
  // The pump parks in `recv_wake`; the first poll arms the inbox waker and
  // reports pending because nothing is queued yet.
  let mut cx = Context::from_waker(Waker::noop());
  let mut recv = pin!(inbox.recv_wake());
  assert!(matches!(recv.as_mut().poll(&mut cx), Poll::Pending));
  // A producer on another core only has the handle; the push both queues the
  // notification and wakes the parked pump in place.
  inbox
    .handle()
    .wake(OrgId::new(1), PhysDb::identity(2), b"q", 1)
    .expect("publish wake");
  // The rescheduled poll consumes the notification itself.
  let Poll::Ready(msg) = recv.as_mut().poll(&mut cx) else {
    panic!("the armed waker must reschedule the pump");
  };
  assert_eq!(msg.org_id, OrgId::new(1));
  assert_eq!(msg.phys_db, PhysDb::identity(2));
  assert_eq!(msg.key_hash, key_hash8(b"q"));
  assert_eq!(msg.wake_cnt, 1);
  // The core pump peeks by popping and immediately re-pushing, so the await
  // never consumes a wake that the synchronous dispatch still owes to the
  // other queues of the core.
  inbox.push_wake(msg);
  let msg_back = inbox.pop_wake().expect("re-queued notification");
  assert_eq!(msg_back, msg);
}

#[test]
fn a_completed_park_round_returns_the_leased_receiver() {
  use core::{
    pin::pin,
    task::{Context, Poll, Waker},
  };

  let inbox = KeyWakeInbox::new().with_core_pump();
  let mut cx = Context::from_waker(Waker::noop());
  let mut recv = pin!(inbox.recv_wake());
  assert!(matches!(recv.as_mut().poll(&mut cx), Poll::Pending));
  let handle = inbox.handle();
  handle
    .wake(OrgId::new(1), PhysDb::identity(2), b"q", 1)
    .expect("first wake");
  handle
    .wake(OrgId::new(1), PhysDb::identity(2), b"z", 2)
    .expect("second wake");
  assert!(matches!(recv.as_mut().poll(&mut cx), Poll::Ready(_)));
  // The park round leased the channel receiver and must hand it back on
  // completion, so the notification that arrived behind the first one stays
  // reachable for the synchronous drain the pump runs next.
  assert!(inbox.has_pending());
  assert!(inbox.pop_wake().is_some());
  assert!(!inbox.has_pending());
}

#[test]
fn watch_event_routes_only_blocking_list_keys() {
  let inbox = KeyWakeInbox::new();
  assert!(
    inbox
      .apply_watch_event(&watch_event(b"q"))
      .expect("local wake")
  );
  assert!(inbox.has_pending());
  let other = WatchEvent {
    kind: WatchKind::Generic,
    ..watch_event(b"q")
  };
  assert!(!inbox.apply_watch_event(&other).expect("ignored kind"));
  let stream = WatchEvent {
    kind: WatchKind::StreamRead,
    ..watch_event(b"s")
  };
  assert!(inbox.apply_watch_event(&stream).expect("stream wake"));
}

thread_local! {
  static WAKE_NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn wake_now_ms() -> u64 {
  WAKE_NOW_MS.with(Cell::get)
}

fn wake_setup() -> (ValkeyQueue<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(
    client,
    keyspace.clone(),
    OrgId::new(1),
    DatabaseId::new(2),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(wake_now_ms);
  (queue, cluster, keyspace)
}

fn wake_block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

/// Polls one future until the registry reports `want` blocked waiters.
fn poll_until_blocked<F: Future>(
  fut: &mut Pin<&mut F>,
  queue: &ValkeyQueue<MockTiKvClient>,
  want: usize,
) -> bool {
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..256 {
    if fut.as_mut().poll(&mut cx).is_ready() {
      return false;
    }
    if queue.blocked_cnt() >= want {
      return true;
    }
  }
  false
}

#[test]
fn empty_list_wake_reparks_without_ping_pong() {
  let (queue, ..) = wake_setup();
  let key_li = [b"q".to_vec()];
  let mut first = pin!(queue.blpop(&key_li, None));
  let mut second = pin!(queue.blpop(&key_li, None));
  let mut third = pin!(queue.blpop(&key_li, None));
  assert!(poll_until_blocked(&mut first, &queue, 1));
  assert!(poll_until_blocked(&mut second, &queue, 2));
  assert!(poll_until_blocked(&mut third, &queue, 3));

  // The push wakes only the oldest waiter, but a direct pop steals the item
  // before that waiter rechecks.
  wake_block_on(queue.rpush(b"q", &[b"stolen".to_vec()])).unwrap();
  assert_eq!(queue.blocked_cnt(), 2);
  assert_eq!(
    wake_block_on(queue.lpop(b"q", 1)).unwrap(),
    vec![b"stolen".to_vec()]
  );

  // The woken waiter consumes its empty wake and re-parks. Before the fix it
  // handed the wake to the second waiter, which handed it back forever.
  assert!(poll_until_blocked(&mut first, &queue, 3));
  let mut cx = Context::from_waker(Waker::noop());
  assert!(second.as_mut().poll(&mut cx).is_pending());
  assert!(third.as_mut().poll(&mut cx).is_pending());
  assert_eq!(queue.blocked_cnt(), 3);

  // A real push still reaches the oldest registered waiter.
  wake_block_on(queue.rpush(b"q", &[b"real".to_vec()])).unwrap();
  let pop = loop {
    if let Poll::Ready(value) = second.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(pop.item_li, vec![b"real".to_vec()]);
  // The two untouched waiters stay parked instead of consuming each other's
  // wake, so exactly two registrations remain.
  assert_eq!(queue.blocked_cnt(), 2);
}

#[test]
fn wake_all_blocked_covers_a_waiter_past_the_old_capacity_bound() {
  let (queue, ..) = wake_setup();
  let old_key_li = [b"old-key".to_vec()];
  let mut oldest = pin!(queue.blpop(&old_key_li, None));
  assert!(poll_until_blocked(&mut oldest, &queue, 1));

  // A bounded registry used to remember only the newest key hashes, so the
  // oldest waiter was silently forgotten once enough other keys parked. The
  // live registry must instead wake the oldest waiter regardless of how many
  // later registrations came and went.
  const FILLER_CNT: usize = 4_096;
  for seq in 0..FILLER_CNT {
    let key_li = [format!("filler:{seq}").into_bytes()];
    let mut filler = pin!(queue.blpop(&key_li, None));
    assert!(
      poll_until_blocked(&mut filler, &queue, 2),
      "the filler waiter must park"
    );
  }
  assert_eq!(queue.blocked_cnt(), 1);
  assert_eq!(
    queue.wake_all_blocked(),
    1,
    "the oldest live waiter must survive every later registration"
  );
}

#[test]
fn broadcast_empty_group_read_reparks_every_loser() {
  let (queue, ..) = wake_setup();
  wake_block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), true, None))
    .unwrap();
  let key_li = [b"s".to_vec()];
  let cfg = XReadGroupCfg {
    block: Some(Duration::ZERO),
    ..XReadGroupCfg::default()
  };
  let mut first = pin!(queue.xreadgroup(b"g", b"c1", &key_li, &[GroupReadId::New], &cfg));
  let mut second = pin!(queue.xreadgroup(b"g", b"c1", &key_li, &[GroupReadId::New], &cfg));
  let mut third = pin!(queue.xreadgroup(b"g", b"c1", &key_li, &[GroupReadId::New], &cfg));
  assert!(poll_until_blocked(&mut first, &queue, 1));
  assert!(poll_until_blocked(&mut second, &queue, 2));
  assert!(poll_until_blocked(&mut third, &queue, 3));

  // The append broadcasts to every blocked reader; only the first one gets the
  // single entry, so the other two read empty.
  wake_block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(1, 0)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
  let mut cx = Context::from_waker(Waker::noop());
  let out = loop {
    if let Poll::Ready(value) = first.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(out[0].entry_li.len(), 1);
  assert_eq!(out[0].entry_li[0].id, StreamId::new(1, 0));

  // Each loser consumes its own empty broadcast and re-parks quietly.
  assert!(poll_until_blocked(&mut second, &queue, 1));
  assert!(poll_until_blocked(&mut third, &queue, 2));
  assert_eq!(queue.blocked_cnt(), 2);

  // A later append still reaches both of them.
  wake_block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(2, 0)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
  let out = loop {
    if let Poll::Ready(value) = second.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(out[0].entry_li[0].id, StreamId::new(2, 0));
  // The remaining loser re-parks after reading empty and never hands the wake
  // onward.
  assert!(poll_until_blocked(&mut third, &queue, 1));
  assert_eq!(queue.blocked_cnt(), 1);
}

#[test]
fn dispatch_wake_rejects_mismatched_org_phys_db_and_epoch() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let queue = ValkeyQueue::new(
    MockTiKvClient::new(cluster, codec),
    keyspace,
    OrgId::new(1),
    DatabaseId::new(2),
    QueueCfg::default(),
  )
  .unwrap()
  .with_db_map(DbMapEntry {
    phys: PhysDb::rotation(77),
    db_epoch: 3,
  })
  .with_clock(wake_now_ms);
  let key_li = [b"shared".to_vec()];
  let mut waiter = pin!(queue.blpop(&key_li, None));
  assert!(poll_until_blocked(&mut waiter, &queue, 1));
  let hash = key_hash8(b"shared");

  // Wrong org must not wake.
  assert_eq!(
    queue.dispatch_wake(KeyWakeMsg::new(
      OrgId::new(2),
      PhysDb::rotation(77),
      hash,
      1
    )),
    0
  );
  // Wrong physical database generation (cross-DB or retired FLUSHDB) must not wake.
  assert_eq!(
    queue.dispatch_wake(KeyWakeMsg::new(OrgId::new(1), PhysDb::identity(2), hash, 1)),
    0
  );
  // Stale/mismatched map epoch must not wake.
  assert_eq!(
    queue.dispatch_wake(
      KeyWakeMsg::new(OrgId::new(1), PhysDb::rotation(77), hash, 1).with_db_epoch(2)
    ),
    0
  );
  assert_eq!(queue.blocked_cnt(), 1);

  // Exact scope wakes the waiter.
  assert_eq!(
    queue.dispatch_wake(
      KeyWakeMsg::new(OrgId::new(1), PhysDb::rotation(77), hash, 1).with_db_epoch(3)
    ),
    1
  );
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn cdc_change_preserves_org_and_phys_db_scope() {
  use anydb_cdc::CdcChange;

  let inbox = KeyWakeInbox::new();
  let change = CdcChange::put(
    meta_key(OrgId::new(9), PhysDb::rotation(42), b"q"),
    b"meta".to_vec(),
    Tso::ZERO,
    Tso::ZERO,
  );
  assert!(inbox.apply_cdc_change(&change).expect("cdc change"));
  let msg = inbox.pop_wake().expect("queued cdc wake");
  assert_eq!(msg.org_id, OrgId::new(9));
  assert_eq!(msg.phys_db, PhysDb::rotation(42));
  assert_eq!(msg.db_epoch, None);
  assert_eq!(msg.key_hash, key_hash8(b"q"));
  assert_eq!(msg.wake_cnt, u32::MAX);
}
