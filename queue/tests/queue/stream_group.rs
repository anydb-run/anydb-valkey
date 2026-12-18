use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, Error, GroupReadId, GroupStart, IdBound, PendingRangeCfg, QueueCfg, StreamId, ValkeyQueue,
  XAddCfg, XAutoClaimCfg, XClaimCfg, XReadGroupCfg,
};
use anydb_valkey_store::{ValkeyKeyspace, gc_queue_end, gc_queue_prefix, meta_key};

use super::support::{block_on, db, now_ms, optimistic_txn, org, phys, set_now, v};

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn setup_fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(client, keyspace.clone(), org(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms);
  Fixture {
    queue,
    cluster,
    keyspace,
  }
}

fn setup() -> ValkeyQueue<MockTiKvClient> {
  setup_fixture().queue
}

fn add(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], idx: u64) {
  block_on(queue.xadd(
    key,
    AddId::Explicit(StreamId::new(idx, 0)),
    &[v("f"), v("v")],
    &XAddCfg::default(),
  ))
  .unwrap();
}

fn entry_id_li(entry_li: &[anydb_valkey_queue::StreamEntry]) -> Vec<StreamId> {
  entry_li.iter().map(|entry| entry.id).collect()
}

fn read_new(
  queue: &ValkeyQueue<MockTiKvClient>,
  key: &[u8],
  group: &str,
  consumer: &str,
) -> Vec<anydb_valkey_queue::StreamEntry> {
  block_on(queue.xreadgroup(
    group.as_bytes(),
    consumer.as_bytes(),
    &[key.to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg::default(),
  ))
  .unwrap()
  .unwrap()
  .into_iter()
  .next()
  .unwrap()
  .entry_li
}

#[test]
fn group_lifecycle_and_info() {
  let queue = setup();
  assert!(matches!(
    block_on(queue.xgroup_create(b"missing", b"g", GroupStart::Last, false, None)),
    Err(Error::NoStream)
  ));
  assert!(block_on(queue.xgroup_create(b"s", b"g", GroupStart::Last, true, None)).unwrap());
  assert!(matches!(
    block_on(queue.xgroup_create(b"s", b"g", GroupStart::Last, true, None)),
    Err(Error::BusyGroup)
  ));
  assert_eq!(block_on(queue.xinfo_stream(b"s")).unwrap().group_cnt, 1);
  assert!(block_on(queue.xgroup_createconsumer(b"s", b"g", b"c1")).unwrap());
  assert!(!block_on(queue.xgroup_createconsumer(b"s", b"g", b"c1")).unwrap());
  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li.len(), 1);
  assert_eq!(consumer_li[0].name, b"c1".to_vec());
  assert_eq!(consumer_li[0].pending, 0);

  assert!(
    block_on(queue.xgroup_setid(b"s", b"g", GroupStart::Id(StreamId::ZERO), Some(2))).unwrap()
  );
  let group_li = block_on(queue.xinfo_groups(b"s")).unwrap();
  assert_eq!(group_li.len(), 1);
  assert_eq!(group_li[0].name, b"g".to_vec());
  assert_eq!(group_li[0].consumer_cnt, 1);
  assert_eq!(group_li[0].last_delivered_id, StreamId::ZERO);
  assert_eq!(group_li[0].entries_read, 2);
  assert_eq!(group_li[0].lag, 0);

  assert!(block_on(queue.xgroup_destroy(b"s", b"g")).unwrap());
  assert!(!block_on(queue.xgroup_destroy(b"s", b"g")).unwrap());
  assert_eq!(block_on(queue.xinfo_stream(b"s")).unwrap().group_cnt, 0);
  assert!(block_on(queue.xinfo_groups(b"s")).unwrap().is_empty());
  assert!(matches!(
    block_on(queue.xinfo_consumers(b"s", b"g")),
    Err(Error::NoGroup)
  ));
}

#[test]
fn xreadgroup_delivers_acknowledges_and_reads_history() {
  let queue = setup();
  for idx in 1..=3_u64 {
    add(&queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, Some(0)))
    .unwrap();
  let group_li = block_on(queue.xinfo_groups(b"s")).unwrap();
  assert_eq!(group_li[0].lag, 3);

  let first = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &[b"s".to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg {
      count: Some(2),
      ..XReadGroupCfg::default()
    },
  ))
  .unwrap()
  .unwrap();
  assert_eq!(
    entry_id_li(&first[0].entry_li),
    vec![StreamId::new(1, 0), StreamId::new(2, 0)]
  );
  let second = read_new(&queue, b"s", "g", "c1");
  assert_eq!(entry_id_li(&second), vec![StreamId::new(3, 0)]);
  assert!(
    block_on(queue.xreadgroup(
      b"g",
      b"c1",
      &[b"s".to_vec()],
      &[GroupReadId::New],
      &XReadGroupCfg::default(),
    ))
    .unwrap()
    .is_none()
  );
  let group_li = block_on(queue.xinfo_groups(b"s")).unwrap();
  assert_eq!(group_li[0].last_delivered_id, StreamId::new(3, 0));
  assert_eq!(group_li[0].entries_read, 3);
  assert_eq!(group_li[0].lag, 0);

  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 3);
  assert_eq!(pending.min_id, Some(StreamId::new(1, 0)));
  assert_eq!(pending.max_id, Some(StreamId::new(3, 0)));
  assert_eq!(pending.consumer_pending_li.len(), 1);
  assert_eq!(pending.consumer_pending_li[0].name, b"c1".to_vec());
  assert_eq!(pending.consumer_pending_li[0].cnt, 3);

  let history = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &[b"s".to_vec()],
    &[GroupReadId::History(StreamId::new(1, 0))],
    &XReadGroupCfg::default(),
  ))
  .unwrap()
  .unwrap();
  assert_eq!(
    entry_id_li(&history[0].entry_li),
    vec![StreamId::new(2, 0), StreamId::new(3, 0)]
  );

  assert_eq!(
    block_on(queue.xack(b"s", b"g", &[StreamId::new(2, 0), StreamId::new(9, 0)])).unwrap(),
    1
  );
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 2);
  assert_eq!(pending.consumer_pending_li[0].cnt, 2);
  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li[0].pending, 2);

  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"c1")).unwrap(),
    2
  );
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 0);
  assert!(
    block_on(queue.xinfo_consumers(b"s", b"g"))
      .unwrap()
      .is_empty()
  );

  assert!(matches!(
    block_on(queue.xreadgroup(
      b"missing",
      b"c1",
      &[b"missing".to_vec()],
      &[GroupReadId::New],
      &XReadGroupCfg::default(),
    )),
    Err(Error::NoGroup)
  ));
}

#[test]
fn redelivery_keeps_pending_counts_and_consumer_indexes_consistent() {
  let queue = setup();
  for idx in 1..=3_u64 {
    add(&queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(&queue, b"s", "g", "c1").len(), 3);
  block_on(queue.xgroup_setid(b"s", b"g", GroupStart::Id(StreamId::ZERO), None)).unwrap();
  assert_eq!(read_new(&queue, b"s", "g", "c1").len(), 3);
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 3);
  assert_eq!(pending.consumer_pending_li.len(), 1);
  assert_eq!(pending.consumer_pending_li[0].cnt, 3);

  block_on(queue.xgroup_setid(b"s", b"g", GroupStart::Id(StreamId::ZERO), None)).unwrap();
  assert_eq!(read_new(&queue, b"s", "g", "c2").len(), 3);
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 3);
  assert_eq!(pending.consumer_pending_li.len(), 1);
  assert_eq!(pending.consumer_pending_li[0].name, b"c2".to_vec());
  assert_eq!(pending.consumer_pending_li[0].cnt, 3);
}

#[test]
fn history_reports_deleted_entries_as_nil() {
  let queue = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(&queue, b"s", "g", "c1").len(), 5);
  block_on(queue.xdel(b"s", &[StreamId::new(1, 0), StreamId::new(2, 0)])).unwrap();
  let history = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &[b"s".to_vec()],
    &[GroupReadId::History(StreamId::ZERO)],
    &XReadGroupCfg {
      count: Some(2),
      ..XReadGroupCfg::default()
    },
  ))
  .unwrap()
  .unwrap();
  // A deleted pending identifier is reported with a nil field list and still
  // spends the caller count, exactly like Valkey.
  assert_eq!(
    history[0]
      .entry_li
      .iter()
      .map(|entry| (entry.id, entry.deleted))
      .collect::<Vec<_>>(),
    vec![(StreamId::new(1, 0), true), (StreamId::new(2, 0), true)]
  );
  assert!(
    history[0]
      .entry_li
      .iter()
      .all(|entry| entry.field_li.is_empty())
  );
  let next = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &[b"s".to_vec()],
    &[GroupReadId::History(StreamId::new(2, 0))],
    &XReadGroupCfg::default(),
  ))
  .unwrap()
  .unwrap();
  assert_eq!(
    next[0]
      .entry_li
      .iter()
      .map(|entry| (entry.id, entry.deleted))
      .collect::<Vec<_>>(),
    vec![
      (StreamId::new(3, 0), false),
      (StreamId::new(4, 0), false),
      (StreamId::new(5, 0), false)
    ]
  );
}

#[test]
fn noack_reads_advance_without_pending_rows() {
  let queue = setup();
  for idx in 1..=2_u64 {
    add(&queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  let entry_li = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &[b"s".to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg {
      noack: true,
      ..XReadGroupCfg::default()
    },
  ))
  .unwrap()
  .unwrap();
  assert_eq!(
    entry_id_li(&entry_li[0].entry_li),
    vec![StreamId::new(1, 0), StreamId::new(2, 0)]
  );
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 0);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2);
  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li[0].pending, 0);
  assert!(
    block_on(queue.xreadgroup(
      b"g",
      b"c1",
      &[b"s".to_vec()],
      &[GroupReadId::New],
      &XReadGroupCfg::default(),
    ))
    .unwrap()
    .is_none()
  );
}

#[test]
fn xclaim_transfers_ownership_and_counters() {
  let queue = setup();
  for idx in 1..=4_u64 {
    add(&queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  let delivered = read_new(&queue, b"s", "g", "c1");
  assert_eq!(delivered.len(), 4);

  let claimed = block_on(queue.xclaim(
    b"s",
    b"g",
    b"c2",
    &[StreamId::new(1, 0), StreamId::new(3, 0)],
    &XClaimCfg {
      min_idle_ms: 0,
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(
    claimed.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(1, 0), StreamId::new(3, 0)]
  );
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 4);
  assert_eq!(pending.consumer_pending_li.len(), 2);

  let range = block_on(queue.xpending_range(
    b"s",
    b"g",
    &PendingRangeCfg {
      idle_ms: None,
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 10,
      consumer: Some(b"c2".to_vec()),
    },
  ))
  .unwrap();
  assert_eq!(
    range.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(1, 0), StreamId::new(3, 0)]
  );
  assert_eq!(range[0].delivery_cnt, 2);

  let justid = block_on(queue.xclaim(
    b"s",
    b"g",
    b"c2",
    &[StreamId::new(1, 0)],
    &XClaimCfg {
      min_idle_ms: 0,
      justid: true,
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(justid.len(), 1);
  assert!(justid[0].entry.is_none());
  let range = block_on(queue.xpending_range(
    b"s",
    b"g",
    &PendingRangeCfg {
      idle_ms: None,
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 10,
      consumer: Some(b"c2".to_vec()),
    },
  ))
  .unwrap();
  assert_eq!(range[0].delivery_cnt, 2);

  let claimed = block_on(queue.xclaim(
    b"s",
    b"g",
    b"c2",
    &[StreamId::new(1, 0)],
    &XClaimCfg {
      min_idle_ms: 0,
      idle_ms: Some(10),
      retry_count: Some(7),
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(claimed.len(), 1);
  let range = block_on(queue.xpending_range(
    b"s",
    b"g",
    &PendingRangeCfg {
      idle_ms: Some(10),
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 10,
      consumer: Some(b"c2".to_vec()),
    },
  ))
  .unwrap();
  assert_eq!(range[0].id, StreamId::new(1, 0));
  assert_eq!(range[0].delivery_cnt, 7);

  let timed = block_on(queue.xclaim(
    b"s",
    b"g",
    b"c2",
    &[StreamId::new(1, 0)],
    &XClaimCfg {
      min_idle_ms: 0,
      time_ms: Some(now_ms().saturating_sub(100)),
      retry_count: Some(3),
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(timed.len(), 1);
  let range = block_on(queue.xpending_range(
    b"s",
    b"g",
    &PendingRangeCfg {
      idle_ms: Some(100),
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 10,
      consumer: Some(b"c2".to_vec()),
    },
  ))
  .unwrap();
  assert_eq!(range[0].id, StreamId::new(1, 0));
  assert_eq!(range[0].delivery_cnt, 3);

  assert!(
    block_on(queue.xclaim(
      b"s",
      b"g",
      b"c3",
      &[StreamId::new(5, 0)],
      &XClaimCfg {
        min_idle_ms: 0,
        force: true,
        ..XClaimCfg::default()
      },
    ))
    .unwrap()
    .is_empty()
  );
  add(&queue, b"s", 5);
  let forced = block_on(queue.xclaim(
    b"s",
    b"g",
    b"c3",
    &[StreamId::new(5, 0)],
    &XClaimCfg {
      min_idle_ms: 0,
      force: true,
      justid: true,
      last_id: Some(StreamId::new(9, 0)),
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(forced[0].id, StreamId::new(5, 0));
  assert!(forced[0].entry.is_none());
  let group_li = block_on(queue.xinfo_groups(b"s")).unwrap();
  assert_eq!(group_li[0].last_delivered_id, StreamId::new(9, 0));

  assert_eq!(
    block_on(queue.xdel(b"s", &[StreamId::new(4, 0)])).unwrap(),
    1
  );
  assert!(
    block_on(queue.xclaim(
      b"s",
      b"g",
      b"c1",
      &[StreamId::new(4, 0)],
      &XClaimCfg {
        min_idle_ms: 0,
        ..XClaimCfg::default()
      },
    ))
    .unwrap()
    .is_empty()
  );
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 4);
}

#[test]
fn xautoclaim_claims_idle_and_reports_deleted() {
  let queue = setup();
  for idx in 1..=4_u64 {
    add(&queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  read_new(&queue, b"s", "g", "c1");
  assert_eq!(
    block_on(queue.xdel(b"s", &[StreamId::new(2, 0)])).unwrap(),
    1
  );
  set_now(now_ms().saturating_add(1_000));

  let outcome = block_on(queue.xautoclaim(
    b"s",
    b"g",
    b"c2",
    StreamId::ZERO,
    &XAutoClaimCfg {
      count: 10,
      min_idle_ms: 500,
      justid: false,
    },
  ))
  .unwrap();
  assert_eq!(
    outcome
      .entry_li
      .iter()
      .map(|entry| entry.id)
      .collect::<Vec<_>>(),
    vec![
      StreamId::new(1, 0),
      StreamId::new(3, 0),
      StreamId::new(4, 0)
    ]
  );
  assert_eq!(outcome.deleted_id_li, vec![StreamId::new(2, 0)]);
  assert_eq!(outcome.next_start, StreamId::ZERO);
  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 3);
  assert_eq!(pending.consumer_pending_li.len(), 1);
  assert_eq!(pending.consumer_pending_li[0].name, b"c2".to_vec());

  set_now(now_ms().saturating_add(1_000));
  let justid = block_on(queue.xautoclaim(
    b"s",
    b"g",
    b"c3",
    StreamId::ZERO,
    &XAutoClaimCfg {
      count: 10,
      min_idle_ms: 500,
      justid: true,
    },
  ))
  .unwrap();
  assert_eq!(justid.entry_li.len(), 3);
  assert!(justid.entry_li.iter().all(|entry| entry.entry.is_none()));
  assert!(matches!(
    block_on(queue.xautoclaim(
      b"s",
      b"g",
      b"c3",
      StreamId::ZERO,
      &XAutoClaimCfg {
        count: 0,
        min_idle_ms: 0,
        justid: false,
      },
    )),
    Err(Error::BadOption)
  ));
}

#[test]
fn del_conflicts_with_in_flight_group_writes() {
  let fixture = setup_fixture();
  let queue = &fixture.queue;
  add(queue, b"s", 1);
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(queue, b"s", "g", "c1").len(), 1);
  add(queue, b"s", 2);
  let meta = meta_key(org(), phys(), b"s");

  // An in-flight DEL already locked the metadata row but has not committed.
  let mut del_txn = optimistic_txn(&fixture.cluster);
  del_txn.ensure_primary(&meta);
  block_on(del_txn.lock(&[meta], true)).unwrap();

  // XACK and XREADGROUP only write group and pending rows, so their shared
  // metadata lock is what turns the orphan row commit into a conflict.
  assert!(matches!(
    block_on(queue.xack(b"s", b"g", &[StreamId::new(1, 0)])),
    Err(Error::Kv(KvError::Conflict))
  ));
  assert!(matches!(
    block_on(queue.xreadgroup(
      b"g",
      b"c1",
      &[b"s".to_vec()],
      &[GroupReadId::New],
      &XReadGroupCfg::default(),
    )),
    Err(Error::Kv(KvError::Conflict))
  ));

  // Once the delete releases its lock, both commands commit normally.
  block_on(del_txn.rollback()).unwrap();
  assert_eq!(
    block_on(queue.xack(b"s", b"g", &[StreamId::new(1, 0)])).unwrap(),
    1
  );
  let delivered = read_new(queue, b"s", "g", "c1");
  assert_eq!(
    delivered.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(2, 0)]
  );
}

#[test]
fn group_destroy_is_o1_and_enqueues_gc_reclaim() {
  let fixture = setup_fixture();
  let queue = &fixture.queue;
  for idx in 1..=3_u64 {
    add(queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(queue, b"s", "g", "c1").len(), 3);
  let before = fixture.cluster.scan_call_cnt();
  assert!(block_on(queue.xgroup_destroy(b"s", b"g")).unwrap());
  // Destroying a group only deletes its metadata row and enqueues one version;
  // it never sweeps the pending list, so no scan is issued.
  assert_eq!(fixture.cluster.scan_call_cnt(), before);
  let begin = fixture.keyspace.pack(&gc_queue_prefix(org(), phys()));
  let end = fixture.keyspace.pack(&gc_queue_end(org(), phys()));
  let gc_li = fixture
    .cluster
    .scan_range(&begin, &end, fixture.cluster.tso_one(), 16);
  assert!(!gc_li.is_empty());
  assert!(block_on(queue.xgroup_create(b"s", b"g", GroupStart::Last, false, None)).unwrap());
  assert_eq!(block_on(queue.xinfo_groups(b"s")).unwrap().len(), 1);
}

#[test]
fn seen_tracks_attempts_and_active_tracks_deliveries() {
  let queue = setup();
  let start = now_ms();
  for idx in 1..=2_u64 {
    add(&queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(&queue, b"s", "g", "c1").len(), 2);
  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li.len(), 1);
  assert_eq!(consumer_li[0].idle_ms, 0);
  assert_eq!(consumer_li[0].inactive_ms, 0);

  set_now(start.saturating_add(1_000));
  assert!(
    block_on(queue.xreadgroup(
      b"g",
      b"c1",
      &[b"s".to_vec()],
      &[GroupReadId::New],
      &XReadGroupCfg::default(),
    ))
    .unwrap()
    .is_none()
  );
  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  // An empty attempt advances the seen time but not the successful one.
  assert_eq!(consumer_li[0].idle_ms, 0);
  assert_eq!(consumer_li[0].inactive_ms, 1_000);

  set_now(start.saturating_add(2_000));
  add(&queue, b"s", 3);
  assert_eq!(read_new(&queue, b"s", "g", "c1").len(), 1);
  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li.len(), 1);
  assert_eq!(consumer_li[0].idle_ms, 0);
  assert_eq!(consumer_li[0].inactive_ms, 0);
}

#[test]
fn xack_rejects_batches_over_the_item_limit() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let cfg = QueueCfg {
    max_item_cnt: 2,
    ..QueueCfg::default()
  };
  let queue = ValkeyQueue::new(
    MockTiKvClient::new(cluster, codec),
    keyspace,
    org(),
    db(),
    cfg,
  )
  .unwrap()
  .with_clock(now_ms);
  for idx in 1..=3_u64 {
    add(&queue, b"s", idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  assert_eq!(read_new(&queue, b"s", "g", "c1").len(), 2);
  assert_eq!(read_new(&queue, b"s", "g", "c1").len(), 1);
  let id_li = [1_u64, 2, 3].map(|idx| StreamId::new(idx, 0));
  assert!(matches!(
    block_on(queue.xack(b"s", b"g", &id_li)),
    Err(Error::BadCount)
  ));
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 3);
  assert_eq!(block_on(queue.xack(b"s", b"g", &id_li[..2])).unwrap(), 2);
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 1);
}
