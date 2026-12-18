//! Long and binary stream group keys stay inside the TiKV key limit.

use anydb_base::DatabaseId;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, GroupReadId, GroupStart, IdBound, PendingRangeCfg, QueueCfg, StreamId, ValkeyQueue,
  XAddCfg, XClaimCfg, XReadGroupCfg,
};
use anydb_valkey_store::{ValkeyKeyspace, ValkeyStore};

use super::support::{block_on, now_ms, org};

/// Default TiKV key size limit asserted by these layout tests.
const TIKV_KEY_MAX: usize = 8_192;
/// Longest physical key observed across the move and restart fixtures.
///
/// The fixed value archives the current layout: a change that grows a physical
/// key must update this bound consciously instead of drifting toward the TiKV
/// limit unnoticed.
const MAX_PHYSICAL_KEY_LEN: usize = 58;
/// Names at least this long must never appear inside a physical key.
const LONG_NAME_MIN: usize = 128;

struct Fixture {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

/// One group, consumer and claimer name combination under test.
struct NameCase {
  group: Vec<u8>,
  consumer: Vec<u8>,
  claimer: Vec<u8>,
}

impl Fixture {
  fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  fn queue(&self, db: DatabaseId) -> ValkeyQueue<MockTiKvClient> {
    let codec = self.cluster.codec("anydb").expect("keyspace codec");
    let client = MockTiKvClient::new(self.cluster.clone(), codec);
    ValkeyQueue::new(
      client,
      self.keyspace.clone(),
      org(),
      db,
      QueueCfg::default(),
    )
    .expect("queue")
    .with_clock(now_ms)
  }

  fn store(&self, db: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    let codec = self.cluster.codec("anydb").expect("keyspace codec");
    let client = MockTiKvClient::new(self.cluster.clone(), codec);
    ValkeyStore::new(client, self.keyspace.clone(), org(), db)
      .expect("store")
      .with_clock(now_ms)
  }

  fn drain(&self, store: &ValkeyStore<MockTiKvClient>) {
    loop {
      let drain = block_on(store.drain_gc(usize::MAX)).expect("drain");
      if drain.task_cnt == 0 {
        break;
      }
    }
  }
}

fn add_entry_range(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], max_id: u64) {
  for idx in 1..=max_id {
    block_on(queue.xadd(
      key,
      AddId::Explicit(StreamId::new(idx, 0)),
      &[b"f".to_vec(), b"v".to_vec()],
      &XAddCfg::default(),
    ))
    .expect("xadd");
  }
}

fn read_new_id_li(
  queue: &ValkeyQueue<MockTiKvClient>,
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
      block: None,
      noack: false,
    },
  ))
  .expect("xreadgroup")
  .map(|read_li| {
    read_li
      .into_iter()
      .flat_map(|read| read.entry_li)
      .map(|entry| entry.id)
      .collect()
  })
  .unwrap_or_default()
}

fn consumer_pending_id_li(
  queue: &ValkeyQueue<MockTiKvClient>,
  key: &[u8],
  group: &[u8],
  consumer: &[u8],
) -> Vec<StreamId> {
  block_on(queue.xpending_range(
    key,
    group,
    &PendingRangeCfg {
      idle_ms: None,
      start: IdBound::Minus,
      end: IdBound::Plus,
      count: 16,
      consumer: Some(consumer.to_vec()),
    },
  ))
  .expect("xpending_range")
  .into_iter()
  .map(|entry| entry.id)
  .collect()
}

fn assert_key_li_valid(fixture: &Fixture, long_name_li: &[&[u8]]) -> usize {
  let key_li = fixture.cluster.key_li();
  assert!(!key_li.is_empty());
  let max_key = key_li.iter().map(Vec::len).max().unwrap_or(0);
  assert!(
    max_key <= MAX_PHYSICAL_KEY_LEN,
    "encoded physical key length {max_key} exceeded archived maximum {MAX_PHYSICAL_KEY_LEN}"
  );
  for key in &key_li {
    assert!(
      key.len() < TIKV_KEY_MAX,
      "encoded physical key length {} reached default TiKV limit",
      key.len()
    );
    for name in long_name_li {
      if name.len() >= LONG_NAME_MIN {
        assert!(
          !key.windows(name.len()).any(|window| window == *name),
          "long name leaked into a physical key of {} bytes",
          key.len()
        );
      }
    }
  }
  max_key
}

#[test]
fn long_and_binary_names_round_trip_through_move() {
  let mut long_binary = vec![0_u8, 0xff];
  long_binary.extend(vec![b'z'; 4_094]);
  let mut long_claimer = vec![0xff_u8, 0x00];
  long_claimer.extend(vec![b'w'; 4_094]);
  let case_li = [
    NameCase {
      group: b"g".to_vec(),
      consumer: b"c1".to_vec(),
      claimer: b"c2".to_vec(),
    },
    NameCase {
      group: vec![b'g'; 4_096],
      consumer: vec![b'c'; 4_096],
      claimer: vec![b'd'; 4_096],
    },
    NameCase {
      group: b"\x00\xffg\x00tail".to_vec(),
      consumer: b"\x00\xffc\x00tail".to_vec(),
      claimer: b"\xff\x00d\x00tail".to_vec(),
    },
    NameCase {
      group: long_binary.clone(),
      consumer: long_binary,
      claimer: long_claimer,
    },
  ];
  for (case_idx, case) in case_li.iter().enumerate() {
    let NameCase {
      group,
      consumer,
      claimer,
    } = case;
    let fixture = Fixture::new();
    let src_db = DatabaseId::new(0);
    let dst_db = DatabaseId::new(u64::try_from(case_idx + 5).expect("db id"));
    let src = fixture.queue(src_db);
    add_entry_range(&src, b"s", 3);
    assert!(
      block_on(src.xgroup_create(b"s", group, GroupStart::Id(StreamId::ZERO), false, None,))
        .expect("xgroup_create")
    );
    assert_eq!(read_new_id_li(&src, b"s", group, consumer, 3).len(), 3);
    let claimed = block_on(src.xclaim(
      b"s",
      group,
      claimer,
      &[StreamId::new(1, 0)],
      &XClaimCfg {
        min_idle_ms: 0,
        ..XClaimCfg::default()
      },
    ))
    .expect("xclaim");
    assert_eq!(claimed.len(), 1);
    assert_eq!(
      block_on(src.xack(b"s", group, &[StreamId::new(2, 0)])).expect("xack"),
      1
    );
    let group_li = block_on(src.xinfo_groups(b"s")).expect("xinfo_groups");
    assert_eq!(group_li.len(), 1);
    assert_eq!(group_li[0].name, *group);
    let mut consumer_name_li: Vec<Vec<u8>> = block_on(src.xinfo_consumers(b"s", group))
      .expect("xinfo_consumers")
      .into_iter()
      .map(|info| info.name)
      .collect();
    consumer_name_li.sort();
    let mut expect_name_li = vec![consumer.clone(), claimer.clone()];
    expect_name_li.sort();
    assert_eq!(consumer_name_li, expect_name_li);
    assert_eq!(
      consumer_pending_id_li(&src, b"s", group, consumer),
      vec![StreamId::new(3, 0)]
    );
    assert_eq!(
      consumer_pending_id_li(&src, b"s", group, claimer),
      vec![StreamId::new(1, 0)]
    );
    let summary = block_on(src.xpending(b"s", group)).expect("xpending");
    assert_eq!(summary.cnt, 2);
    assert_eq!(summary.consumer_pending_li.len(), 2);
    for item in &summary.consumer_pending_li {
      assert!(item.name == *consumer || item.name == *claimer);
      assert_eq!(item.cnt, 1);
    }
    let long_name_li: Vec<&[u8]> = vec![group.as_slice(), consumer.as_slice(), claimer.as_slice()];
    assert_key_li_valid(&fixture, &long_name_li);

    let src_store = fixture.store(src_db);
    assert!(block_on(src_store.move_to_db(b"s", dst_db, b"s2", false)).expect("move stream"));
    fixture.drain(&src_store);
    assert_eq!(
      assert_key_li_valid(&fixture, &long_name_li),
      MAX_PHYSICAL_KEY_LEN,
      "relocation must stay within the archived 58-byte maximum"
    );

    let dst = fixture.queue(dst_db);
    let moved_group_li = block_on(dst.xinfo_groups(b"s2")).expect("moved groups");
    assert_eq!(moved_group_li.len(), 1);
    assert_eq!(moved_group_li[0].name, *group);
    let mut moved_consumer_name_li: Vec<Vec<u8>> = block_on(dst.xinfo_consumers(b"s2", group))
      .expect("moved consumers")
      .into_iter()
      .map(|info| info.name)
      .collect();
    moved_consumer_name_li.sort();
    assert_eq!(moved_consumer_name_li, expect_name_li);
    let moved_summary = block_on(dst.xpending(b"s2", group)).expect("moved pending");
    assert_eq!(moved_summary.cnt, 2);
    assert_eq!(
      consumer_pending_id_li(&dst, b"s2", group, claimer),
      vec![StreamId::new(1, 0)]
    );
    assert_eq!(
      block_on(dst.xack(b"s2", group, &[StreamId::new(1, 0), StreamId::new(3, 0)]))
        .expect("moved xack"),
      2
    );
    assert_eq!(
      block_on(dst.xpending(b"s2", group))
        .expect("moved pending empty")
        .cnt,
      0
    );
    assert!(
      block_on(dst.xadd(
        b"s2",
        AddId::Explicit(StreamId::new(4, 0)),
        &[b"f".to_vec(), b"v".to_vec()],
        &XAddCfg::default(),
      ))
      .expect("dst xadd")
      .is_some()
    );
    assert_eq!(
      read_new_id_li(&dst, b"s2", group, consumer, 1),
      vec![StreamId::new(4, 0)]
    );
    assert_eq!(
      assert_key_li_valid(&fixture, &long_name_li),
      MAX_PHYSICAL_KEY_LEN
    );
  }
}

#[test]
fn empty_group_and_consumer_name_round_trip() {
  let case_li = [
    (Vec::new(), Vec::new()),
    (Vec::new(), b"c".to_vec()),
    (b"g".to_vec(), Vec::new()),
  ];
  for (group, consumer) in case_li {
    let fixture = Fixture::new();
    let src_db = DatabaseId::new(0);
    let queue = fixture.queue(src_db);
    add_entry_range(&queue, b"s", 2);
    assert!(
      block_on(queue.xgroup_create(b"s", &group, GroupStart::Id(StreamId::ZERO), false, None,))
        .expect("xgroup_create")
    );
    assert_eq!(read_new_id_li(&queue, b"s", &group, &consumer, 2).len(), 2);
    let group_li = block_on(queue.xinfo_groups(b"s")).expect("xinfo_groups");
    assert_eq!(group_li.len(), 1);
    assert_eq!(group_li[0].name, group);
    let consumer_li = block_on(queue.xinfo_consumers(b"s", &group)).expect("xinfo_consumers");
    assert_eq!(consumer_li.len(), 1);
    assert_eq!(consumer_li[0].name, consumer);
    assert_eq!(
      consumer_pending_id_li(&queue, b"s", &group, &consumer),
      vec![StreamId::new(1, 0), StreamId::new(2, 0)]
    );
    assert_eq!(
      block_on(queue.xack(b"s", &group, &[StreamId::new(1, 0)])).expect("xack"),
      1
    );
    assert_eq!(
      consumer_pending_id_li(&queue, b"s", &group, &consumer),
      vec![StreamId::new(2, 0)]
    );
    let long_name_li = [group.as_slice(), consumer.as_slice()];
    assert_key_li_valid(&fixture, &long_name_li);
  }
}

#[test]
fn long_name_copy_to_db_keeps_source_and_copy() {
  let fixture = Fixture::new();
  let src_db = DatabaseId::new(0);
  let dst_db = DatabaseId::new(6);
  let group = vec![b'g'; 4_096];
  let consumer = vec![b'c'; 4_096];
  let claimer = vec![b'd'; 4_096];
  let src = fixture.queue(src_db);
  add_entry_range(&src, b"s", 3);
  assert!(
    block_on(src.xgroup_create(b"s", &group, GroupStart::Id(StreamId::ZERO), false, None,))
      .expect("xgroup_create")
  );
  assert_eq!(read_new_id_li(&src, b"s", &group, &consumer, 3).len(), 3);
  let claimed = block_on(src.xclaim(
    b"s",
    &group,
    &claimer,
    &[StreamId::new(1, 0)],
    &XClaimCfg {
      min_idle_ms: 0,
      ..XClaimCfg::default()
    },
  ))
  .expect("xclaim");
  assert_eq!(claimed.len(), 1);
  assert_eq!(
    block_on(src.xack(b"s", &group, &[StreamId::new(2, 0)])).expect("src xack"),
    1
  );
  let src_store = fixture.store(src_db);
  assert!(block_on(src_store.copy_to_db(b"s", dst_db, b"s2", false)).expect("copy stream"));
  let dst = fixture.queue(dst_db);
  let group_li = block_on(dst.xinfo_groups(b"s2")).expect("dst groups");
  assert_eq!(group_li.len(), 1);
  assert_eq!(group_li[0].name, group);
  let mut consumer_name_li: Vec<Vec<u8>> = block_on(dst.xinfo_consumers(b"s2", &group))
    .expect("dst consumers")
    .into_iter()
    .map(|info| info.name)
    .collect();
  consumer_name_li.sort();
  let mut expect_name_li = vec![consumer.clone(), claimer.clone()];
  expect_name_li.sort();
  assert_eq!(consumer_name_li, expect_name_li);
  assert_eq!(
    consumer_pending_id_li(&dst, b"s2", &group, &consumer),
    vec![StreamId::new(3, 0)]
  );
  assert_eq!(
    consumer_pending_id_li(&dst, b"s2", &group, &claimer),
    vec![StreamId::new(1, 0)]
  );
  let src_summary = block_on(src.xpending(b"s", &group)).expect("src pending");
  assert_eq!(src_summary.cnt, 2);
  assert_eq!(
    block_on(dst.xack(b"s2", &group, &[StreamId::new(1, 0), StreamId::new(3, 0)]))
      .expect("dst xack"),
    2
  );
  assert_eq!(
    block_on(dst.xpending(b"s2", &group))
      .expect("dst pending empty")
      .cnt,
    0
  );
  let long_name_li: Vec<&[u8]> = vec![group.as_slice(), consumer.as_slice(), claimer.as_slice()];
  assert_key_li_valid(&fixture, &long_name_li);
}
