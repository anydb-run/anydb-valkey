//! Hash collision buckets page and isolate stream group and consumer names.

use std::collections::BTreeMap;

use anydb_base::{DatabaseId, xxh3_64};
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, Error, GroupReadId, GroupStart, IdBound, PendingRangeCfg, QueueCfg, StreamId, ValkeyQueue,
  XAddCfg, XAutoClaimCfg, XClaimCfg, XReadGroupCfg,
};
use anydb_valkey_store::{ValkeyKeyspace, ValkeyStore};

use super::support::{block_on, db, now_ms, org};

/// Distinct names created in one collision bucket.
const COLLIDE_CNT: usize = 8;

fn locator(name: &[u8]) -> u16 {
  let bytes = xxh3_64(name).to_be_bytes();
  u16::from_be_bytes([bytes[6], bytes[7]])
}

fn collide_li(want: usize) -> Vec<Vec<u8>> {
  let mut map: BTreeMap<u16, Vec<Vec<u8>>> = BTreeMap::new();
  let mut idx = 0_u64;
  loop {
    let name = format!("collide-{idx}").into_bytes();
    let bucket = map.entry(locator(&name)).or_default();
    bucket.push(name);
    if bucket.len() == want {
      return bucket.clone();
    }
    idx = idx.saturating_add(1);
  }
}

fn queue_for(cluster: &MockCluster, keyspace: &ValkeyKeyspace) -> ValkeyQueue<MockTiKvClient> {
  queue_at(cluster, keyspace, db())
}

fn queue_at(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  db_id: DatabaseId,
) -> ValkeyQueue<MockTiKvClient> {
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let client = MockTiKvClient::new(cluster.clone(), codec);
  ValkeyQueue::new(client, keyspace.clone(), org(), db_id, QueueCfg::default())
    .expect("queue")
    .with_clock(now_ms)
}

fn store_at(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  db_id: DatabaseId,
) -> ValkeyStore<MockTiKvClient> {
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let client = MockTiKvClient::new(cluster.clone(), codec);
  ValkeyStore::new(client, keyspace.clone(), org(), db_id)
    .expect("store")
    .with_clock(now_ms)
}

fn add(queue: &ValkeyQueue<MockTiKvClient>, id: u64) {
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(id, 0)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .expect("xadd");
}

fn group_name_li(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8]) -> Vec<Vec<u8>> {
  let mut out: Vec<Vec<u8>> = block_on(queue.xinfo_groups(key))
    .expect("xinfo_groups")
    .into_iter()
    .map(|info| info.name)
    .collect();
  out.sort();
  out
}

fn sorted_group_name_li(queue: &ValkeyQueue<MockTiKvClient>) -> Vec<Vec<u8>> {
  group_name_li(queue, b"s")
}

fn consumer_name_li(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], group: &[u8]) -> Vec<Vec<u8>> {
  let mut out: Vec<Vec<u8>> = block_on(queue.xinfo_consumers(key, group))
    .expect("xinfo_consumers")
    .into_iter()
    .map(|info| info.name)
    .collect();
  out.sort();
  out
}

fn sorted_consumer_name_li(queue: &ValkeyQueue<MockTiKvClient>, group: &[u8]) -> Vec<Vec<u8>> {
  consumer_name_li(queue, b"s", group)
}

fn consumer_pending_li(
  queue: &ValkeyQueue<MockTiKvClient>,
  key: &[u8],
  group: &[u8],
) -> Vec<(Vec<u8>, u64)> {
  let mut out: Vec<(Vec<u8>, u64)> = block_on(queue.xinfo_consumers(key, group))
    .expect("xinfo_consumers")
    .into_iter()
    .map(|info| (info.name, info.pending))
    .collect();
  out.sort();
  out
}

fn sorted_li(mut raw: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
  raw.sort();
  raw
}

fn read_new_id_li(
  queue: &ValkeyQueue<MockTiKvClient>,
  group: &[u8],
  consumer: &[u8],
  count: usize,
) -> Vec<StreamId> {
  block_on(queue.xreadgroup(
    group,
    consumer,
    &[b"s".to_vec()],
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

fn pending_id_li_at(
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
      count: 32,
      consumer: Some(consumer.to_vec()),
    },
  ))
  .expect("xpending_range")
  .into_iter()
  .map(|entry| entry.id)
  .collect()
}

fn pending_id_li(
  queue: &ValkeyQueue<MockTiKvClient>,
  group: &[u8],
  consumer: &[u8],
) -> Vec<StreamId> {
  pending_id_li_at(queue, b"s", group, consumer)
}

fn drain_all(cluster: &MockCluster, keyspace: &ValkeyKeyspace) {
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
  )
  .expect("store")
  .with_clock(now_ms);
  loop {
    let drain = block_on(store.drain_gc(usize::MAX)).expect("drain");
    if drain.task_cnt == 0 {
      break;
    }
  }
}

#[test]
fn collision_buckets_page_isolate_and_survive_retry_and_restart() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let queue = queue_for(&cluster, &keyspace);
  let name_li = collide_li(COLLIDE_CNT);
  let locator_li: Vec<u16> = name_li.iter().map(|name| locator(name)).collect();
  assert!(locator_li.iter().all(|value| *value == locator_li[0]));
  for id in 1..=8_u64 {
    add(&queue, id);
  }

  for name in name_li.iter().take(COLLIDE_CNT - 1) {
    assert!(
      block_on(queue.xgroup_create(b"s", name, GroupStart::Id(StreamId::ZERO), false, None,))
        .expect("xgroup_create")
    );
  }
  let target = &name_li[COLLIDE_CNT - 1];
  // Extending the eight-page collision bucket fails at prewrite and leaves no
  // half-created group row behind.
  cluster.inject_prewrite_error(KvError::Conflict);
  let failed =
    block_on(queue.xgroup_create(b"s", target, GroupStart::Id(StreamId::ZERO), false, None));
  assert!(matches!(failed, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(
    sorted_group_name_li(&queue),
    sorted_li(name_li[..COLLIDE_CNT - 1].to_vec())
  );
  assert!(matches!(
    block_on(queue.xpending(b"s", target)),
    Err(Error::NoGroup)
  ));
  assert!(
    block_on(queue.xgroup_create(b"s", target, GroupStart::Id(StreamId::ZERO), false, None,))
      .expect("retry xgroup_create")
  );
  assert_eq!(sorted_group_name_li(&queue), sorted_li(name_li.clone()));

  // The last group and its last consumer both live on the deepest collision
  // page, forcing the lookup scan to cross its first page window.
  for (idx, consumer) in name_li.iter().enumerate() {
    let expect_id = StreamId::new(u64::try_from(idx + 1).expect("id"), 0);
    assert_eq!(read_new_id_li(&queue, target, consumer, 1), vec![expect_id]);
  }
  assert_eq!(
    sorted_consumer_name_li(&queue, target),
    sorted_li(name_li.clone())
  );
  for (idx, consumer) in name_li.iter().enumerate() {
    let expect_id = StreamId::new(u64::try_from(idx + 1).expect("id"), 0);
    assert_eq!(pending_id_li(&queue, target, consumer), vec![expect_id]);
  }
  let summary = block_on(queue.xpending(b"s", target)).expect("xpending");
  assert_eq!(summary.cnt, 8);
  assert_eq!(summary.consumer_pending_li.len(), 8);
  for item in &summary.consumer_pending_li {
    assert!(name_li.contains(&item.name));
    assert_eq!(item.cnt, 1);
  }

  // Acknowledging one colliding consumer never clears another one.
  assert_eq!(
    block_on(queue.xack(b"s", target, &[StreamId::new(4, 0)])).expect("xack"),
    1
  );
  assert!(pending_id_li(&queue, target, &name_li[3]).is_empty());
  assert_eq!(
    pending_id_li(&queue, target, &name_li[2]),
    vec![StreamId::new(3, 0)]
  );
  assert_eq!(
    pending_id_li(&queue, target, &name_li[7]),
    vec![StreamId::new(8, 0)]
  );

  // Destroying the head group promotes a collision page without touching its
  // neighbours, and recreating the same name starts an isolated fresh group.
  assert!(block_on(queue.xgroup_destroy(b"s", &name_li[0])).expect("destroy head"));
  assert_eq!(
    sorted_group_name_li(&queue),
    sorted_li(name_li[1..].to_vec())
  );
  assert_eq!(
    pending_id_li(&queue, target, &name_li[7]),
    vec![StreamId::new(8, 0)]
  );
  assert!(
    block_on(queue.xgroup_create(
      b"s",
      &name_li[0],
      GroupStart::Id(StreamId::ZERO),
      false,
      None,
    ))
    .expect("recreate head")
  );
  assert_eq!(sorted_group_name_li(&queue), sorted_li(name_li.clone()));
  assert_eq!(
    block_on(queue.xpending(b"s", &name_li[0]))
      .expect("fresh group")
      .cnt,
    0
  );
  // Destroying a middle page leaves a hole that the next collision reuses.
  assert!(block_on(queue.xgroup_destroy(b"s", &name_li[2])).expect("destroy middle"));
  assert_eq!(
    sorted_group_name_li(&queue),
    sorted_li(
      name_li
        .iter()
        .enumerate()
        .filter(|(idx, _)| *idx != 2)
        .map(|(_, name)| name.clone())
        .collect()
    )
  );
  assert!(
    block_on(queue.xgroup_create(
      b"s",
      &name_li[2],
      GroupStart::Id(StreamId::ZERO),
      false,
      None,
    ))
    .expect("recreate middle")
  );
  assert_eq!(sorted_group_name_li(&queue), sorted_li(name_li.clone()));

  // Consumer collision bucket: delete its head, rebuild the same name fresh,
  // and verify old pending rows never revive.
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", target, &name_li[0])).expect("del head consumer"),
    1
  );
  assert_eq!(
    sorted_consumer_name_li(&queue, target),
    sorted_li(name_li[1..].to_vec())
  );
  assert_eq!(
    pending_id_li(&queue, target, &name_li[7]),
    vec![StreamId::new(8, 0)]
  );
  assert!(block_on(queue.xgroup_createconsumer(b"s", target, &name_li[0])).expect("recreate"));
  assert!(pending_id_li(&queue, target, &name_li[0]).is_empty());
  assert!(
    block_on(queue.xreadgroup(
      target,
      &name_li[0],
      &[b"s".to_vec()],
      &[GroupReadId::History(StreamId::ZERO)],
      &XReadGroupCfg::default(),
    ))
    .expect("history")
    .is_none()
  );
  add(&queue, 13);
  assert_eq!(
    read_new_id_li(&queue, target, &name_li[0], 1),
    vec![StreamId::new(13, 0)]
  );
  assert_eq!(
    pending_id_li(&queue, target, &name_li[0]),
    vec![StreamId::new(13, 0)]
  );
  assert_eq!(
    pending_id_li(&queue, target, &name_li[7]),
    vec![StreamId::new(8, 0)]
  );

  // Prewrite failure on head consumer removal rolls back both the promotion and
  // the delete, so the neighbour rows stay intact for the retry.
  cluster.inject_prewrite_error(KvError::Conflict);
  let failed_del = block_on(queue.xgroup_delconsumer(b"s", target, &name_li[1]));
  assert!(matches!(failed_del, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(
    pending_id_li(&queue, target, &name_li[0]),
    vec![StreamId::new(13, 0)]
  );
  assert_eq!(
    pending_id_li(&queue, target, &name_li[1]),
    vec![StreamId::new(2, 0)]
  );
  assert_eq!(
    pending_id_li(&queue, target, &name_li[7]),
    vec![StreamId::new(8, 0)]
  );
  assert_eq!(
    block_on(queue.xgroup_delconsumer(b"s", target, &name_li[1])).expect("retry del consumer"),
    1
  );
  assert!(pending_id_li(&queue, target, &name_li[1]).is_empty());
  assert_eq!(
    pending_id_li(&queue, target, &name_li[0]),
    vec![StreamId::new(13, 0)]
  );
  assert_eq!(
    pending_id_li(&queue, target, &name_li[7]),
    vec![StreamId::new(8, 0)]
  );

  // Reclaiming every destroyed group and consumer version and reopening the
  // engine from the same cluster preserves exact name and pending isolation.
  drain_all(&cluster, &keyspace);
  let restarted = queue_for(&cluster, &keyspace);
  assert_eq!(sorted_group_name_li(&restarted), sorted_li(name_li.clone()));
  let mut expect_consumer_li = name_li.clone();
  expect_consumer_li.retain(|name| *name != name_li[1]);
  assert_eq!(
    sorted_consumer_name_li(&restarted, target),
    sorted_li(expect_consumer_li)
  );
  assert_eq!(
    pending_id_li(&restarted, target, &name_li[0]),
    vec![StreamId::new(13, 0)]
  );
  assert_eq!(
    pending_id_li(&restarted, target, &name_li[7]),
    vec![StreamId::new(8, 0)]
  );
  assert_eq!(
    block_on(restarted.xack(b"s", target, &[StreamId::new(8, 0)])).expect("restart xack"),
    1
  );
  assert!(pending_id_li(&restarted, target, &name_li[7]).is_empty());
}

#[test]
fn collision_head_claim_transfer_keeps_extra_and_counts() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let queue = queue_for(&cluster, &keyspace);
  let name_li = collide_li(3);
  let head = &name_li[0];
  let claimer = &name_li[1];
  let auto_claimer = &name_li[2];
  for id in 1..=3_u64 {
    add(&queue, id);
  }
  assert!(
    block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None,))
      .expect("xgroup_create")
  );
  assert_eq!(read_new_id_li(&queue, b"g", head, 3).len(), 3);
  let claimed = block_on(queue.xclaim(
    b"s",
    b"g",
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
    pending_id_li(&queue, b"g", claimer),
    vec![StreamId::new(1, 0)]
  );
  assert_eq!(
    pending_id_li(&queue, b"g", head),
    vec![StreamId::new(2, 0), StreamId::new(3, 0)]
  );
  let summary = block_on(queue.xpending(b"s", b"g")).expect("xpending");
  assert_eq!(summary.cnt, 3);
  let mut expect_count_li = vec![(claimer.clone(), 1_u64), (head.clone(), 2_u64)];
  expect_count_li.sort();
  assert_eq!(consumer_pending_li(&queue, b"s", b"g"), expect_count_li);

  assert_eq!(
    block_on(queue.xack(b"s", b"g", &[StreamId::new(1, 0)])).expect("xack claimer"),
    1
  );
  assert!(pending_id_li(&queue, b"g", claimer).is_empty());
  let outcome = block_on(queue.xautoclaim(
    b"s",
    b"g",
    auto_claimer,
    StreamId::ZERO,
    &XAutoClaimCfg {
      count: 10,
      min_idle_ms: 0,
      justid: true,
    },
  ))
  .expect("xautoclaim");
  assert_eq!(outcome.entry_li.len(), 2);
  assert!(pending_id_li(&queue, b"g", head).is_empty());
  assert_eq!(
    pending_id_li(&queue, b"g", auto_claimer),
    vec![StreamId::new(2, 0), StreamId::new(3, 0)]
  );
  let mut expect_name_li = name_li.clone();
  expect_name_li.sort();
  assert_eq!(sorted_consumer_name_li(&queue, b"g"), expect_name_li);
  let mut expect_count_li = vec![
    (auto_claimer.clone(), 2_u64),
    (claimer.clone(), 0_u64),
    (head.clone(), 0_u64),
  ];
  expect_count_li.sort();
  assert_eq!(consumer_pending_li(&queue, b"s", b"g"), expect_count_li);
  let summary = block_on(queue.xpending(b"s", b"g")).expect("xpending auto");
  assert_eq!(summary.cnt, 2);
  assert_eq!(summary.consumer_pending_li.len(), 1);
  assert_eq!(summary.consumer_pending_li[0].name, *auto_claimer);
  assert_eq!(summary.consumer_pending_li[0].cnt, 2);
  assert_eq!(
    block_on(queue.xack(b"s", b"g", &[StreamId::new(2, 0)])).expect("xack auto"),
    1
  );
  assert_eq!(
    pending_id_li(&queue, b"g", auto_claimer),
    vec![StreamId::new(3, 0)]
  );
}

#[test]
fn collision_head_readgroup_steal_keeps_counts() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let queue = queue_for(&cluster, &keyspace);
  let name_li = collide_li(2);
  let head = &name_li[0];
  let new_consumer = &name_li[1];
  add(&queue, 1);
  assert!(
    block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None,))
      .expect("xgroup_create")
  );
  assert_eq!(
    read_new_id_li(&queue, b"g", head, 1),
    vec![StreamId::new(1, 0)]
  );
  assert!(
    block_on(queue.xgroup_setid(b"s", b"g", GroupStart::Id(StreamId::ZERO), None,))
      .expect("xgroup_setid")
  );
  assert_eq!(
    read_new_id_li(&queue, b"g", new_consumer, 1),
    vec![StreamId::new(1, 0)]
  );
  assert!(pending_id_li(&queue, b"g", head).is_empty());
  assert_eq!(
    pending_id_li(&queue, b"g", new_consumer),
    vec![StreamId::new(1, 0)]
  );
  let mut expect_name_li = name_li.clone();
  expect_name_li.sort();
  assert_eq!(sorted_consumer_name_li(&queue, b"g"), expect_name_li);
  let mut expect_count_li = vec![(head.clone(), 0_u64), (new_consumer.clone(), 1_u64)];
  expect_count_li.sort();
  assert_eq!(consumer_pending_li(&queue, b"s", b"g"), expect_count_li);
  let summary = block_on(queue.xpending(b"s", b"g")).expect("xpending");
  assert_eq!(summary.cnt, 1);
  assert_eq!(summary.consumer_pending_li.len(), 1);
  assert_eq!(summary.consumer_pending_li[0].name, *new_consumer);
  assert_eq!(
    block_on(queue.xack(b"s", b"g", &[StreamId::new(1, 0)])).expect("xack"),
    1
  );
  assert_eq!(
    block_on(queue.xpending(b"s", b"g"))
      .expect("xpending empty")
      .cnt,
    0
  );
}

#[test]
fn collision_bucket_survives_copy_and_move_relocation() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let src_db = db();
  let dst_db = DatabaseId::new(7);
  let third_db = DatabaseId::new(8);
  let src = queue_at(&cluster, &keyspace, src_db);
  let name_li = collide_li(4);
  let g_head = &name_li[0];
  let g_page = &name_li[1];
  let g_new = &name_li[2];
  let g_last = &name_li[3];
  let c_head = &name_li[0];
  let c_page = &name_li[1];
  let c_new = &name_li[2];
  let c_last = &name_li[3];
  add(&src, 1);
  add(&src, 2);
  for group in [g_head, g_page] {
    assert!(
      block_on(src.xgroup_create(b"s", group, GroupStart::Id(StreamId::ZERO), false, None,))
        .expect("xgroup_create")
    );
  }
  let mut read_group = g_page.clone();
  read_group.extend_from_slice(b"-read");
  assert!(
    block_on(src.xgroup_create(
      b"s",
      &read_group,
      GroupStart::Id(StreamId::ZERO),
      false,
      None,
    ))
    .expect("xgroup_create read")
  );
  assert_eq!(read_new_id_li(&src, &read_group, c_head, 2).len(), 2);
  let claimed = block_on(src.xclaim(
    b"s",
    &read_group,
    c_page,
    &[StreamId::new(1, 0)],
    &XClaimCfg {
      min_idle_ms: 0,
      ..XClaimCfg::default()
    },
  ))
  .expect("xclaim");
  assert_eq!(claimed.len(), 1);
  assert!(
    block_on(src.xgroup_setid(b"s", g_page, GroupStart::Id(StreamId::new(1, 0)), None,))
      .expect("xgroup_setid collision")
  );

  let src_store = store_at(&cluster, &keyspace, src_db);
  assert!(block_on(src_store.copy_to_db(b"s", dst_db, b"s2", false)).expect("copy stream"));
  let dst = queue_at(&cluster, &keyspace, dst_db);
  let mut expect_group_li = vec![g_head.clone(), g_page.clone(), read_group.clone()];
  expect_group_li.sort();
  assert_eq!(group_name_li(&dst, b"s2"), expect_group_li);
  let mut expect_consumer_li = vec![c_head.clone(), c_page.clone()];
  expect_consumer_li.sort();
  assert_eq!(
    consumer_name_li(&dst, b"s2", &read_group),
    expect_consumer_li
  );
  assert_eq!(
    pending_id_li_at(&dst, b"s2", &read_group, c_page),
    vec![StreamId::new(1, 0)]
  );
  assert_eq!(
    pending_id_li_at(&dst, b"s2", &read_group, c_head),
    vec![StreamId::new(2, 0)]
  );
  assert!(
    block_on(dst.xgroup_create(b"s2", g_new, GroupStart::Id(StreamId::ZERO), false, None,))
      .expect("copy new group")
  );
  assert!(
    block_on(dst.xgroup_createconsumer(b"s2", &read_group, c_new)).expect("copy new consumer")
  );
  let mut expect_group_li = vec![
    g_head.clone(),
    g_page.clone(),
    read_group.clone(),
    g_new.clone(),
  ];
  expect_group_li.sort();
  assert_eq!(group_name_li(&dst, b"s2"), expect_group_li);
  let mut expect_consumer_li = vec![c_head.clone(), c_page.clone(), c_new.clone()];
  expect_consumer_li.sort();
  assert_eq!(
    consumer_name_li(&dst, b"s2", &read_group),
    expect_consumer_li
  );
  let summary = block_on(dst.xpending(b"s2", &read_group)).expect("copy pending");
  assert_eq!(summary.cnt, 2);
  let src_summary = block_on(src.xpending(b"s", &read_group)).expect("source pending");
  assert_eq!(src_summary.cnt, 2);

  let dst_store = store_at(&cluster, &keyspace, dst_db);
  assert!(
    block_on(dst_store.move_to_db(b"s2", third_db, b"s3", false)).expect("move copied stream")
  );
  let moved = queue_at(&cluster, &keyspace, third_db);
  let mut expect_group_li = vec![
    g_head.clone(),
    g_page.clone(),
    read_group.clone(),
    g_new.clone(),
  ];
  expect_group_li.sort();
  assert_eq!(group_name_li(&moved, b"s3"), expect_group_li);
  let mut expect_consumer_li = vec![c_head.clone(), c_page.clone(), c_new.clone()];
  expect_consumer_li.sort();
  assert_eq!(
    consumer_name_li(&moved, b"s3", &read_group),
    expect_consumer_li
  );
  assert_eq!(
    pending_id_li_at(&moved, b"s3", &read_group, c_page),
    vec![StreamId::new(1, 0)]
  );
  assert_eq!(
    pending_id_li_at(&moved, b"s3", &read_group, c_head),
    vec![StreamId::new(2, 0)]
  );
  assert!(
    block_on(moved.xgroup_create(b"s3", g_last, GroupStart::Id(StreamId::ZERO), false, None,))
      .expect("moved new group")
  );
  assert!(
    block_on(moved.xgroup_createconsumer(b"s3", &read_group, c_last)).expect("moved new consumer")
  );
  let mut expect_group_li = vec![
    g_head.clone(),
    g_page.clone(),
    read_group.clone(),
    g_new.clone(),
    g_last.clone(),
  ];
  expect_group_li.sort();
  assert_eq!(group_name_li(&moved, b"s3"), expect_group_li);
  let mut expect_consumer_li = vec![
    c_head.clone(),
    c_page.clone(),
    c_new.clone(),
    c_last.clone(),
  ];
  expect_consumer_li.sort();
  assert_eq!(
    consumer_name_li(&moved, b"s3", &read_group),
    expect_consumer_li
  );
  let summary = block_on(moved.xpending(b"s3", &read_group)).expect("moved pending");
  assert_eq!(summary.cnt, 2);
}
