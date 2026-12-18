use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_queue::{
  AddId, CONSUMER_INACTIVE_NONE, GroupReadId, GroupStart, StreamId, ValkeyQueue, XAddCfg,
  XReadGroupCfg,
};

use super::support::{block_on, setup, v};

fn add(queue: &ValkeyQueue<MockTiKvClient>, idx: u64) {
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(idx, 0)),
    &[v("f"), v("v")],
    &XAddCfg::default(),
  ))
  .unwrap();
}

#[test]
fn duplicate_group_read_advances_one_shared_group_row() {
  let queue = setup().0;
  for idx in 1..=3_u64 {
    add(&queue, idx);
  }
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();

  let key_li = [b"s".to_vec(), b"s".to_vec()];
  let out = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &key_li,
    &[GroupReadId::New, GroupReadId::New],
    &XReadGroupCfg {
      count: Some(2),
      ..XReadGroupCfg::default()
    },
  ))
  .unwrap()
  .unwrap();
  // The two occurrences share one in-memory group row: the first uses the
  // initial last-delivered identifier, the second continues from the advanced
  // one instead of overwriting the first update with a stale snapshot.
  assert_eq!(out.len(), 2);
  assert_eq!(
    out[0]
      .entry_li
      .iter()
      .map(|entry| entry.id)
      .collect::<Vec<_>>(),
    vec![StreamId::new(1, 0), StreamId::new(2, 0)]
  );
  assert_eq!(
    out[1]
      .entry_li
      .iter()
      .map(|entry| entry.id)
      .collect::<Vec<_>>(),
    vec![StreamId::new(3, 0)]
  );

  let group_li = block_on(queue.xinfo_groups(b"s")).unwrap();
  assert_eq!(group_li.len(), 1);
  assert_eq!(group_li[0].consumer_cnt, 1);
  assert_eq!(group_li[0].pending, 3);
  assert_eq!(group_li[0].last_delivered_id, StreamId::new(3, 0));
  assert_eq!(group_li[0].entries_read, 3);
  assert_eq!(group_li[0].lag, 0);

  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li.len(), 1);
  assert_eq!(consumer_li[0].pending, 3);

  let pending = block_on(queue.xpending(b"s", b"g")).unwrap();
  assert_eq!(pending.cnt, 3);
  assert_eq!(pending.min_id, Some(StreamId::new(1, 0)));
  assert_eq!(pending.max_id, Some(StreamId::new(3, 0)));
  assert_eq!(pending.consumer_pending_li.len(), 1);
  assert_eq!(pending.consumer_pending_li[0].cnt, 3);

  // A repeated command finds the group already at the tail.
  assert!(
    block_on(queue.xreadgroup(
      b"g",
      b"c1",
      &key_li,
      &[GroupReadId::New, GroupReadId::New],
      &XReadGroupCfg::default(),
    ))
    .unwrap()
    .is_none()
  );
  assert_eq!(block_on(queue.xinfo_groups(b"s")).unwrap()[0].pending, 3);
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 3);
}

#[test]
fn duplicate_group_read_refreshes_the_consumer_timestamp() {
  let queue = setup().0;
  add(&queue, 1);
  block_on(queue.xgroup_create(b"s", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();

  // The first occurrence reads an empty history and the second delivers the
  // new entry, so the consumer row reused from the same group version must
  // record the delivery instead of keeping the never-active sentinel.
  let out = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &[b"s".to_vec(), b"s".to_vec()],
    &[GroupReadId::History(StreamId::ZERO), GroupReadId::New],
    &XReadGroupCfg::default(),
  ))
  .unwrap()
  .unwrap();
  assert_eq!(out.len(), 1);
  assert_eq!(
    out[0]
      .entry_li
      .iter()
      .map(|entry| entry.id)
      .collect::<Vec<_>>(),
    vec![StreamId::new(1, 0)]
  );

  let consumer_li = block_on(queue.xinfo_consumers(b"s", b"g")).unwrap();
  assert_eq!(consumer_li.len(), 1);
  assert_eq!(consumer_li[0].pending, 1);
  assert_ne!(consumer_li[0].inactive_ms, CONSUMER_INACTIVE_NONE);
  // The fixed clock reports the delivery at this very instant.
  assert_eq!(consumer_li[0].inactive_ms, 0);
}
