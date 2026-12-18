//! Regression tests for `r7d7`: strict snapshot isolation at `snapshot_ts`,
//! `Hll`/`Json`/Stream PEL snapshot round-trip, and `begin_full_resync` cleanup.

use core::future::Future;
use std::rc::Rc;

use anydb_base::{DatabaseId, JsonbDoc, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, GroupReadId, GroupStart, IdBound, QueueCfg, StreamId as QueueStreamId, ValkeyQueue,
  XAddCfg, XReadGroupCfg,
};
use anydb_valkey_repl::{
  InboundSink, RdbVersion, RdbWriter, ReplPos, ReplicaAction, ReplicaApply, SnapshotEntry,
  StoreSnapshotCursor, ValkeyStoreApply, decode_snapshot,
};
use anydb_valkey_store::{
  FieldExpireCond, SetCfg, ValkeyKeyspace, ValkeyStore, ValkeyType, View, ZAddCfg, ZItem, ZRangeBy,
};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn open_pair(
  cluster: &MockCluster,
  org: OrgId,
  db: DatabaseId,
) -> (ValkeyStore<MockTiKvClient>, ValkeyQueue<MockTiKvClient>) {
  let codec = cluster.codec("anydb").expect("mock keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client.clone(), keyspace.clone(), org, db).expect("store");
  let queue = ValkeyQueue::new(client, keyspace, org, db, QueueCfg::default()).expect("queue");
  (store, queue)
}

fn encode_entry(entry: &SnapshotEntry) -> Vec<u8> {
  let mut writer = RdbWriter::new(RdbVersion::V80);
  writer.select_db(entry.db_id);
  writer.entry(entry).expect("encode entry");
  writer.finish();
  writer.take_chunk()
}

#[test]
fn snapshot_cursor_is_strictly_isolated_at_snapshot_ts_for_all_types() {
  let cluster = MockCluster::new();
  let org = OrgId::new(1);
  let db = DatabaseId::new(2);
  let (store, queue) = open_pair(&cluster, org, db);

  let (ts, hll_before_cnt, stream_id1, stream_id2, json_payload) = block_on(async {
    store
      .set(b"k:str", b"before", SetCfg::default())
      .await
      .expect("str");
    store
      .set(b"k:gone_later", b"alive_at_snap", SetCfg::default())
      .await
      .expect("gone_later");
    store
      .hset(
        b"k:hash",
        &[
          (b"f1".to_vec(), b"v1".to_vec()),
          (b"f2".to_vec(), b"v2".to_vec()),
        ],
      )
      .await
      .expect("hash");
    store
      .hpexpire(
        b"k:hash",
        &[b"f1".to_vec()],
        60_000,
        FieldExpireCond::Always,
      )
      .await
      .expect("hpexpire");
    store
      .sadd(b"k:set", &[b"s1".to_vec(), b"s2".to_vec()])
      .await
      .expect("set");
    store
      .zadd(
        b"k:zset",
        &[
          ZItem::new(1.5, b"z1".to_vec()),
          ZItem::new(2.5, b"z2".to_vec()),
        ],
        ZAddCfg::default(),
      )
      .await
      .expect("zset");
    queue
      .rpush(b"k:list", &[b"l1".to_vec(), b"l2".to_vec()])
      .await
      .expect("list");
    let id1 = queue
      .xadd(
        b"k:stream",
        AddId::Explicit(QueueStreamId::new(100, 0)),
        &[b"a".to_vec(), b"1".to_vec()],
        &XAddCfg::default(),
      )
      .await
      .expect("xadd 1")
      .expect("id1");
    let id2 = queue
      .xadd(
        b"k:stream",
        AddId::Explicit(QueueStreamId::new(200, 0)),
        &[b"b".to_vec(), b"2".to_vec()],
        &XAddCfg::default(),
      )
      .await
      .expect("xadd 2")
      .expect("id2");
    queue
      .xgroup_create(
        b"k:stream",
        b"grp",
        GroupStart::Id(QueueStreamId::ZERO),
        false,
        None,
      )
      .await
      .expect("xgroup create");
    let delivered = queue
      .xreadgroup(
        b"grp",
        b"c1",
        &[b"k:stream".to_vec()],
        &[GroupReadId::New],
        &XReadGroupCfg {
          count: Some(2),
          block: None,
          noack: false,
        },
      )
      .await
      .expect("xreadgroup")
      .expect("delivered");
    assert_eq!(delivered[0].entry_li.len(), 2);

    store
      .pfadd(b"k:hll", &[b"h1".to_vec(), b"h2".to_vec(), b"h3".to_vec()])
      .await
      .expect("pfadd");
    let hll_cnt = store.pfcount(&[b"k:hll".to_vec()]).await.expect("pfcount");

    let json_raw = JsonbDoc::from_json_str(r#"{"kind":"snapshot","n":7}"#)
      .expect("json")
      .as_bytes()
      .to_vec();
    store
      .set_json_raw(b"k:json", &json_raw, 0)
      .await
      .expect("set_json_raw");

    let ts = match store.snapshot_view().await.expect("snapshot_view") {
      View::Snapshot { ts, .. } => ts,
      View::Txn(_) => panic!("expected snapshot view"),
    };

    // Mutate every key AFTER `ts` was captured.
    store
      .set(b"k:str", b"after", SetCfg::default())
      .await
      .expect("str after");
    store.del(&[b"k:gone_later".to_vec()]).await.expect("del");
    store
      .set(b"k:after_only", b"leak", SetCfg::default())
      .await
      .expect("after_only");
    store
      .hset(b"k:hash", &[(b"f3".to_vec(), b"v3".to_vec())])
      .await
      .expect("hash after");
    store
      .hdel(b"k:hash", &[b"f2".to_vec()])
      .await
      .expect("hdel after");
    store
      .sadd(b"k:set", &[b"s3".to_vec()])
      .await
      .expect("set after");
    store
      .zadd(
        b"k:zset",
        &[ZItem::new(9.0, b"z3".to_vec())],
        ZAddCfg::default(),
      )
      .await
      .expect("zset after");
    queue
      .rpush(b"k:list", &[b"l3".to_vec()])
      .await
      .expect("list after");
    queue
      .xadd(
        b"k:stream",
        AddId::Explicit(QueueStreamId::new(300, 0)),
        &[b"c".to_vec(), b"3".to_vec()],
        &XAddCfg::default(),
      )
      .await
      .expect("xadd after");
    queue
      .xack(b"k:stream", b"grp", &[id1, id2])
      .await
      .expect("xack after");
    store
      .pfadd(b"k:hll", &[b"h4".to_vec(), b"h5".to_vec(), b"h6".to_vec()])
      .await
      .expect("pfadd after");
    let mutated_json = JsonbDoc::from_json_str(r#"{"kind":"mutated","n":99}"#)
      .expect("mutated json")
      .as_bytes()
      .to_vec();
    store
      .set_json_raw(b"k:json", &mutated_json, 0)
      .await
      .expect("json after");

    (ts, hll_cnt, id1, id2, json_raw)
  });

  // Drain snapshot at `ts` on primary and verify zero post-`ts` leaks.
  let mut cursor =
    StoreSnapshotCursor::open_at(Rc::new(store), Rc::new(queue), 1, ts).expect("cursor");
  let mut rdb_li = Vec::new();
  let mut exported_keys = Vec::new();
  while let Some(entry) = block_on(cursor.next_entry()).expect("next_entry") {
    exported_keys.push(entry.key.clone());
    rdb_li.push((entry.key.clone(), encode_entry(&entry)));
  }

  assert!(exported_keys.contains(&b"k:gone_later".to_vec()));
  assert!(!exported_keys.contains(&b"k:after_only".to_vec()));

  // Restore onto a replica that already holds stale local keys in the same DB.
  let replica_cluster = MockCluster::new();
  let (rep_store, rep_queue) = open_pair(&replica_cluster, org, db);
  block_on(async {
    rep_store
      .set(b"stale:str", b"old_val", SetCfg::default())
      .await
      .expect("stale str");
    rep_store
      .hset(b"stale:hash", &[(b"a".to_vec(), b"b".to_vec())])
      .await
      .expect("stale hash");
    rep_queue
      .rpush(b"stale:list", &[b"old_item".to_vec()])
      .await
      .expect("stale list");

    let mut applier =
      ValkeyStoreApply::new(rep_store, rep_queue, ReplPos::default()).expect("applier");

    applier
      .begin_full_resync(ReplPos::default())
      .await
      .expect("begin_full_resync");

    for (_key, rdb) in &rdb_li {
      let decoded = decode_snapshot(rdb).expect("decode RDB");
      for entry in decoded {
        applier
          .apply(ReplicaAction::Snapshot(entry))
          .await
          .expect("apply snapshot");
      }
    }

    // Old replica keys must be gone after full resync.
    assert_eq!(applier.store().type_of(b"stale:str").await.unwrap(), None);
    assert_eq!(applier.store().type_of(b"stale:hash").await.unwrap(), None);
    assert_eq!(applier.store().type_of(b"stale:list").await.unwrap(), None);
    assert_eq!(
      applier.store().type_of(b"k:after_only").await.unwrap(),
      None
    );

    // Every exported type reflects exact pre-`ts` state.
    assert_eq!(
      applier.store().get(b"k:str").await.unwrap(),
      Some(b"before".to_vec())
    );
    assert_eq!(
      applier.store().get(b"k:gone_later").await.unwrap(),
      Some(b"alive_at_snap".to_vec())
    );
    let mut hash_fields = applier.store().hgetall(b"k:hash").await.unwrap();
    hash_fields.sort();
    assert_eq!(
      hash_fields,
      vec![
        (b"f1".to_vec(), b"v1".to_vec()),
        (b"f2".to_vec(), b"v2".to_vec())
      ]
    );
    let mut set_members = applier.store().smembers(b"k:set").await.unwrap();
    set_members.sort();
    assert_eq!(set_members, vec![b"s1".to_vec(), b"s2".to_vec()]);
    let zitems = applier
      .store()
      .zrange(
        b"k:zset",
        &ZRangeBy::Index { start: 0, stop: -1 },
        Default::default(),
      )
      .await
      .unwrap();
    assert_eq!(
      zitems,
      vec![
        ZItem::new(1.5, b"z1".to_vec()),
        ZItem::new(2.5, b"z2".to_vec())
      ]
    );
    assert_eq!(
      applier.queue().lrange(b"k:list", 0, -1).await.unwrap(),
      vec![b"l1".to_vec(), b"l2".to_vec()]
    );

    // Stream entries AND PEL state match `ts` (before post-`ts` XADD & XACK).
    let stream_entries = applier
      .queue()
      .xrange(b"k:stream", IdBound::Minus, IdBound::Plus, None)
      .await
      .unwrap();
    assert_eq!(stream_entries.len(), 2);
    assert_eq!(stream_entries[0].id, stream_id1);
    assert_eq!(stream_entries[1].id, stream_id2);
    let pel_summary = applier.queue().xpending(b"k:stream", b"grp").await.unwrap();
    assert_eq!(pel_summary.cnt, 2);

    // HLL restored as HLL (not corrupted String) with exact pre-`ts` estimate.
    assert_eq!(
      applier.store().type_of(b"k:hll").await.unwrap(),
      Some(ValkeyType::Hll)
    );
    assert_eq!(
      applier.store().pfcount(&[b"k:hll".to_vec()]).await.unwrap(),
      hll_before_cnt
    );
    // JSON restored as Json with exact pre-`ts` raw payload.
    assert_eq!(
      applier.store().type_of(b"k:json").await.unwrap(),
      Some(ValkeyType::Json)
    );
    let meta = applier
      .store()
      .fetch_meta_view(
        &applier.store().snapshot_view().await.unwrap(),
        &[b"k:json".to_vec()],
      )
      .await
      .unwrap()
      .pop()
      .flatten()
      .expect("json meta");
    let view = applier.store().snapshot_view().await.unwrap();
    let got_json = applier
      .store()
      .json_doc_view(&view, &meta)
      .await
      .unwrap()
      .as_bytes()
      .to_vec();
    assert_eq!(got_json, json_payload);
  });
}
