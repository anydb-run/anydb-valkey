//! Stream snapshot restore validation and lazy-expiry checks.

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, Error, GroupReadId, GroupStart, QueueCfg, StreamId, StreamRestore, StreamRestoreConsumer,
  StreamRestoreGroup, StreamRestorePending, ValkeyQueue, XAddCfg, XReadGroupCfg,
};
use anydb_valkey_store::{ValkeyKeyspace, ValkeyStore};

use super::support::{block_on, db, now_ms, org, set_now, v};

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn setup() -> Fixture {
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

fn store(fixture: &Fixture) -> ValkeyStore<MockTiKvClient> {
  let codec = fixture.cluster.codec("anydb").unwrap();
  let client = MockTiKvClient::new(fixture.cluster.clone(), codec);
  ValkeyStore::new(client, fixture.keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms)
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

#[test]
fn snapshot_restore_rejects_dangling_pel_without_mutating_key() {
  let fixture = setup();
  add(&fixture.queue, b"st", 1);
  let invalid = StreamRestore {
    entry_li: Vec::new(),
    length: 0,
    last_id: StreamId::ZERO,
    max_deleted_id: StreamId::ZERO,
    entries_added: 0,
    group_li: vec![StreamRestoreGroup {
      name: b"g".to_vec(),
      last_id: StreamId::ZERO,
      entries_read: 0,
      pending_li: Vec::new(),
      consumer_li: vec![StreamRestoreConsumer {
        name: b"c".to_vec(),
        seen_time_ms: 0,
        active_time_ms: 0,
        pel_id_li: vec![StreamId::new(1, 0)],
      }],
    }],
  };
  assert!(matches!(
    block_on(fixture.queue.stream_restore_snapshot(b"st", invalid)),
    Err(Error::CorruptStream)
  ));
  assert_eq!(block_on(fixture.queue.xlen(b"st")).unwrap(), 1);
}

#[test]
fn expired_stream_snapshot_clears_expired_container() {
  let fixture = setup();
  add(&fixture.queue, b"st", 1);
  let store = store(&fixture);
  assert!(block_on(store.expire(b"st", 1)).unwrap());
  set_now(now_ms().saturating_add(2_000));
  assert!(
    block_on(fixture.queue.stream_snapshot_key(b"st"))
      .unwrap()
      .is_none()
  );
  let view = block_on(store.snapshot_view()).unwrap();
  let meta_li = block_on(store.fetch_meta_view(&view, &[b"st".to_vec()])).unwrap();
  assert!(
    meta_li[0].is_none(),
    "expired stream metadata must be dropped by the snapshot read"
  );
}

#[test]
fn stream_snapshot_round_trips_with_group_and_pending() {
  let fixture = setup();
  let queue = &fixture.queue;
  add(queue, b"st", 1);
  add(queue, b"st", 2);
  block_on(queue.xgroup_create(b"st", b"g", GroupStart::Id(StreamId::ZERO), false, None)).unwrap();
  block_on(queue.xreadgroup(
    b"g",
    b"c",
    &[b"st".to_vec()],
    &[GroupReadId::New],
    &XReadGroupCfg::default(),
  ))
  .unwrap();
  let snap = block_on(queue.stream_snapshot_key(b"st")).unwrap().unwrap();
  let restore = StreamRestore {
    entry_li: snap.entry_li.clone(),
    length: snap.length,
    last_id: snap.last_id,
    max_deleted_id: snap.max_deleted_id,
    entries_added: snap.entries_added,
    group_li: snap
      .group_li
      .iter()
      .map(|group| StreamRestoreGroup {
        name: group.name.clone(),
        last_id: group.last_id,
        entries_read: u64::try_from(group.entries_read).unwrap_or_default(),
        pending_li: group
          .pending_li
          .iter()
          .map(|pending| StreamRestorePending {
            id: pending.id,
            delivery_time_ms: pending.delivery_time_ms,
            delivery_count: pending.delivery_count,
          })
          .collect(),
        consumer_li: group
          .consumer_li
          .iter()
          .map(|consumer| StreamRestoreConsumer {
            name: consumer.name.clone(),
            seen_time_ms: consumer.seen_time_ms,
            active_time_ms: consumer.active_time_ms,
            pel_id_li: consumer.pel_id_li.clone(),
          })
          .collect(),
      })
      .collect(),
  };
  block_on(queue.stream_restore_snapshot(b"dst", restore)).unwrap();
  let got = block_on(queue.stream_snapshot_key(b"dst"))
    .unwrap()
    .unwrap();
  assert_eq!(got, snap);
}
