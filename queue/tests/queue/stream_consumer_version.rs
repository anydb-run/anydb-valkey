use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, Error, GroupReadId, GroupStart, IdBound, PendingRangeCfg, QueueCfg, StreamId, ValkeyQueue,
  XAddCfg, XAutoClaimCfg, XClaimCfg, XReadGroupCfg,
};
use anydb_valkey_store::{ValkeyKeyspace, meta_key};

use super::support::{block_on, db, now_ms, optimistic_txn, org, phys, v};

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  cluster: MockCluster,
}

fn setup() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(client, keyspace.clone(), org(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms);
  Fixture { queue, cluster }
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

fn create_group(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8]) {
  block_on(queue.xgroup_create(key, b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
}

fn read_new(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], consumer: &str) -> Vec<StreamId> {
  block_on(queue.xreadgroup(
    b"g",
    consumer.as_bytes(),
    &[key.to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg::default(),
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

fn consumer_pending(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], consumer: &[u8]) -> u64 {
  block_on(queue.xinfo_consumers(key, b"g"))
    .unwrap()
    .into_iter()
    .find(|info| info.name == consumer)
    .map_or(0, |info| info.pending)
}

fn group_pending(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8]) -> u64 {
  block_on(queue.xinfo_groups(key)).unwrap()[0].pending
}

#[test]
fn recreated_consumer_never_resurrects_old_pending_rows() {
  let Fixture { queue, .. } = setup();
  for idx in 1..=3_u64 {
    add(&queue, b"s", idx);
  }
  create_group(&queue, b"s");
  assert_eq!(
    read_new(&queue, b"s", "c1"),
    vec![
      StreamId::new(1, 0),
      StreamId::new(2, 0),
      StreamId::new(3, 0)
    ]
  );
  assert_eq!(group_pending(&queue, b"s"), 3);

  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"c1")).unwrap(),
    3
  );
  assert_eq!(group_pending(&queue, b"s"), 0);
  assert!(
    block_on(queue.xinfo_consumers(b"s", b"g"))
      .unwrap()
      .is_empty()
  );
  // Rebuild the same consumer name with a fresh PEL index version.
  assert!(block_on(queue.xgroup_createconsumer(b"s", b"g", b"c1")).unwrap());

  // The summary must stay empty: the old group-wide rows are tombstones.
  let summary = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(summary.cnt, 0);
  assert!(summary.min_id.is_none());
  assert!(summary.max_id.is_none());
  assert!(summary.consumer_pending_li.is_empty());

  // Acknowledging an old identifier reports zero removed rows even though a
  // stale group-wide row still exists.
  assert_eq!(
    block_on(queue.xack(b"s", b"g", &[StreamId::new(1, 0)])).unwrap(),
    0
  );
  // Claiming an old identifier must neither transfer it nor create rows.
  assert!(
    block_on(queue.xclaim(
      b"s",
      b"g",
      b"c1",
      &[StreamId::new(2, 0)],
      &XClaimCfg {
        min_idle_ms: 0,
        ..XClaimCfg::default()
      },
    ))
    .unwrap()
    .is_empty()
  );
  let outcome = block_on(queue.xautoclaim(
    b"s",
    b"g",
    b"c1",
    StreamId::ZERO,
    &XAutoClaimCfg {
      count: 10,
      min_idle_ms: 0,
      justid: false,
    },
  ))
  .unwrap();
  assert!(outcome.entry_li.is_empty());
  assert!(outcome.deleted_id_li.is_empty());

  // A history read sees no pending entry of the rebuilt consumer.
  assert!(
    block_on(queue.xreadgroup(
      b"g",
      b"c1",
      &[b"s".to_vec()],
      &[GroupReadId::History(StreamId::ZERO)],
      &XReadGroupCfg::default(),
    ))
    .unwrap()
    .is_none()
  );
  assert_eq!(group_pending(&queue, b"s"), 0);
  assert_eq!(consumer_pending(&queue, b"s", b"c1"), 0);

  // The rebuilt consumer still works and its counters move exactly once.
  add(&queue, b"s", 4);
  assert_eq!(read_new(&queue, b"s", "c1"), vec![StreamId::new(4, 0)]);
  assert_eq!(group_pending(&queue, b"s"), 1);
  assert_eq!(consumer_pending(&queue, b"s", b"c1"), 1);
  let summary = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(summary.cnt, 1);
  assert_eq!(summary.min_id, Some(StreamId::new(4, 0)));
  assert_eq!(summary.max_id, Some(StreamId::new(4, 0)));
  assert_eq!(summary.consumer_pending_li.len(), 1);
  assert_eq!(summary.consumer_pending_li[0].name, b"c1".to_vec());
  assert_eq!(summary.consumer_pending_li[0].cnt, 1);
}

#[test]
fn claiming_to_a_deleted_consumer_before_recreate_keeps_it_deleted() {
  let Fixture { queue, .. } = setup();
  for idx in 1..=3_u64 {
    add(&queue, b"s", idx);
  }
  create_group(&queue, b"s");
  assert_eq!(read_new(&queue, b"s", "c1").len(), 3);
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"c1")).unwrap(),
    3
  );

  assert!(
    block_on(queue.xclaim(
      b"s",
      b"g",
      b"c1",
      &[StreamId::new(1, 0)],
      &XClaimCfg {
        min_idle_ms: 0,
        ..XClaimCfg::default()
      },
    ))
    .unwrap()
    .is_empty()
  );
  assert_eq!(
    block_on(queue.xack(b"s", b"g", &[StreamId::new(2, 0)])).unwrap(),
    0
  );
  let outcome = block_on(queue.xautoclaim(
    b"s",
    b"g",
    b"c1",
    StreamId::ZERO,
    &XAutoClaimCfg {
      count: 10,
      min_idle_ms: 0,
      justid: false,
    },
  ))
  .unwrap();
  assert!(outcome.entry_li.is_empty());
  assert!(outcome.deleted_id_li.is_empty());
  // A claim that transfers nothing must not recreate the consumer row.
  assert!(
    block_on(queue.xinfo_consumers(b"s", b"g"))
      .unwrap()
      .is_empty()
  );
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 0);
  assert_eq!(group_pending(&queue, b"s"), 0);
}

#[test]
fn force_claim_reclaims_a_deleted_consumer_tombstone() {
  let Fixture { queue, .. } = setup();
  add(&queue, b"s", 1);
  create_group(&queue, b"s");
  assert_eq!(read_new(&queue, b"s", "c1"), vec![StreamId::new(1, 0)]);
  assert_eq!(group_pending(&queue, b"s"), 1);
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"c1")).unwrap(),
    1
  );
  assert_eq!(group_pending(&queue, b"s"), 0);

  // The deleted consumer leaves a group-wide tombstone whose idle time can
  // never pass the filter, so only FORCE may reclaim it.
  let out = block_on(queue.xclaim(
    b"s",
    b"g",
    b"c2",
    &[StreamId::new(1, 0)],
    &XClaimCfg {
      min_idle_ms: u64::MAX,
      force: true,
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(
    out.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(1, 0)]
  );
  assert_eq!(consumer_pending(&queue, b"s", b"c2"), 1);
  assert_eq!(group_pending(&queue, b"s"), 1);
}

#[test]
fn force_claim_reclaims_a_recreated_consumer_tombstone() {
  let Fixture { queue, .. } = setup();
  add(&queue, b"s", 1);
  create_group(&queue, b"s");
  assert_eq!(read_new(&queue, b"s", "c1"), vec![StreamId::new(1, 0)]);
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"c1")).unwrap(),
    1
  );
  // The rebuilt consumer carries a fresh PEL index version, so the old row is
  // still a tombstone despite the matching consumer name.
  assert!(block_on(queue.xgroup_createconsumer(b"s", b"g", b"c1")).unwrap());

  let out = block_on(queue.xclaim(
    b"s",
    b"g",
    b"c1",
    &[StreamId::new(1, 0)],
    &XClaimCfg {
      min_idle_ms: u64::MAX,
      force: true,
      ..XClaimCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(
    out.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(1, 0)]
  );
  assert_eq!(consumer_pending(&queue, b"s", b"c1"), 1);
  assert_eq!(group_pending(&queue, b"s"), 1);
}

#[test]
fn pending_tombstone_cleanup_conflicts_with_an_in_flight_del() {
  let fixture = setup();
  let queue = &fixture.queue;
  for idx in 1..=4_u64 {
    add(queue, b"s", idx);
  }
  create_group(queue, b"s");
  assert_eq!(read_new(queue, b"s", "c1").len(), 4);
  // Move the newest half to a second consumer so the group keeps a live PEL.
  assert_eq!(
    block_on(queue.xclaim(
      b"s",
      b"g",
      b"c2",
      &[StreamId::new(3, 0), StreamId::new(4, 0)],
      &XClaimCfg {
        min_idle_ms: 0,
        ..XClaimCfg::default()
      },
    ))
    .unwrap()
    .len(),
    2
  );
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", b"g", b"c1")).unwrap(),
    2
  );
  assert_eq!(group_pending(queue, b"s"), 2);
  // Recreate the same name with a fresh version: the two stale rows must still
  // be recognized as tombstones by the summary and by its cleanup mutation.
  assert!(block_on(queue.xgroup_createconsumer(b"s", b"g", b"c1")).unwrap());

  let meta = meta_key(org(), phys(), b"s");
  let mut del_txn = optimistic_txn(&fixture.cluster);
  del_txn.ensure_primary(&meta);
  block_on(del_txn.lock(&[meta], true)).unwrap();

  // Summary and unfiltered range still clean stale group rows, so their
  // shared metadata lock must turn the orphan cleanup into a conflict.
  assert!(matches!(
    block_on(queue.xpending(b"s", b"g")),
    Err(Error::Kv(KvError::Conflict))
  ));
  assert!(matches!(
    block_on(queue.xpending_range(
      b"s",
      b"g",
      &PendingRangeCfg {
        idle_ms: None,
        start: IdBound::Minus,
        end: IdBound::Plus,
        count: 10,
        consumer: None,
      },
    )),
    Err(Error::Kv(KvError::Conflict))
  ));

  // Filtering by a live consumer reads only its index and group rows at the
  // same snapshot without writing unrelated cleanup mutations.
  let filtered = block_on(queue.xpending_range(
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
    filtered.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(3, 0), StreamId::new(4, 0)]
  );

  block_on(del_txn.rollback()).unwrap();
  let summary = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(summary.cnt, 2);
  assert_eq!(summary.min_id, Some(StreamId::new(3, 0)));
  assert_eq!(summary.max_id, Some(StreamId::new(4, 0)));
  assert_eq!(summary.consumer_pending_li.len(), 1);
  assert_eq!(summary.consumer_pending_li[0].name, b"c2".to_vec());
  assert_eq!(summary.consumer_pending_li[0].cnt, 2);
  let unfiltered = block_on(queue.xpending_range(
    b"s",
    b"g",
    &PendingRangeCfg {
      idle_ms: None,
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 10,
      consumer: None,
    },
  ))
  .unwrap();
  assert_eq!(
    unfiltered.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(3, 0), StreamId::new(4, 0)]
  );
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
    vec![StreamId::new(3, 0), StreamId::new(4, 0)]
  );
}
