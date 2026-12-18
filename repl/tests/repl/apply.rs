//! Store-backed inbound applier for snapshots and online write commands.

use anydb_base::{DatabaseId, OrgId};
use anydb_engine_spi::CdcOrigin;
use anydb_kv::{CdcPollReq, CdcSource};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{AddId, IdBound, QueueCfg, StreamId as QueueStreamId, ValkeyQueue};
use anydb_valkey_repl::{
  HashField, REPL_SOURCE_TAG, ReplPos, ReplicaAction, ReplicaApply, ReplicaWrite, SnapshotEntry,
  SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack, StreamRecord,
  ValkeyStoreApply, ZSetItem, source_tag,
};
use anydb_valkey_store::{ValkeyKeyspace, ValkeyStore, ValkeyType, ZItem};
use hio::MockRuntime;

fn org() -> OrgId {
  OrgId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn applier(cluster: &MockCluster) -> ValkeyStoreApply<MockTiKvClient> {
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store_client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let queue_client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(store_client, keyspace.clone(), org(), db()).unwrap();
  let queue = ValkeyQueue::new(queue_client, keyspace, org(), db(), QueueCfg::default()).unwrap();
  ValkeyStoreApply::new(store, queue, ReplPos::default()).unwrap()
}

fn write(arg_li: &[&[u8]], origin: CdcOrigin) -> ReplicaAction {
  ReplicaAction::Write(ReplicaWrite {
    arg_li: arg_li.iter().map(|arg| arg.to_vec()).collect(),
    origin,
  })
}

fn tagged(arg_li: &[&[u8]]) -> ReplicaAction {
  write(arg_li, CdcOrigin::Replica(source_tag()))
}

fn snapshot(key: &[u8], value: SnapshotValue, expire_at_ms: Option<u64>) -> ReplicaAction {
  ReplicaAction::Snapshot(SnapshotEntry {
    db_id: 2,
    key: key.to_vec(),
    expire_at_ms,
    value,
  })
}

async fn poll(cluster: &MockCluster, filter_loop: bool) -> anydb_kv::CdcPollResp {
  let codec = cluster.codec("anydb").unwrap();
  let (start, end) = codec.mce_bound();
  cluster
    .poll_commit(CdcPollReq {
      observed_start: start,
      observed_end: end,
      checkpoint_ts: 0,
      filter_loop,
      extra_op_old_value: false,
    })
    .await
    .expect("poll commit")
}

#[test]
fn online_commands_land_in_the_tagged_store() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(tagged(&[b"SET", b"k", b"v"]))
      .await
      .expect("tagged SET applies");
    assert_eq!(
      applier.store().get(b"k").await.expect("read key"),
      Some(b"v".to_vec())
    );

    let codec = cluster.codec("anydb").unwrap();
    let (start, end) = codec.mce_bound();
    let unfiltered = cluster
      .poll_commit(CdcPollReq {
        observed_start: start,
        observed_end: end,
        checkpoint_ts: 0,
        filter_loop: false,
        extra_op_old_value: false,
      })
      .await
      .expect("unfiltered poll");
    assert!(
      unfiltered
        .row_li
        .iter()
        .any(|row| row.txn_source == u64::from(REPL_SOURCE_TAG)),
      "an applied command must commit with the inbound txn_source"
    );
  });
}

#[test]
fn snapshot_entries_install_string_and_hash_values() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(ReplicaAction::Snapshot(SnapshotEntry {
        db_id: 2,
        key: b"snap".to_vec(),
        expire_at_ms: None,
        value: SnapshotValue::String(b"snapval".to_vec()),
      }))
      .await
      .expect("string snapshot installs");
    assert_eq!(
      applier.store().get(b"snap").await.expect("read string"),
      Some(b"snapval".to_vec())
    );

    applier
      .apply(ReplicaAction::Snapshot(SnapshotEntry {
        db_id: 2,
        key: b"hash".to_vec(),
        expire_at_ms: None,
        value: SnapshotValue::Hash(vec![HashField {
          field: b"f".to_vec(),
          value: b"hv".to_vec(),
          expire_at_ms: None,
        }]),
      }))
      .await
      .expect("hash snapshot installs");
    assert_eq!(
      applier
        .store()
        .hget(b"hash", b"f")
        .await
        .expect("read hash"),
      Some(b"hv".to_vec())
    );
  });
}

#[test]
fn list_and_stream_commands_use_the_queue() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(tagged(&[b"RPUSH", b"lst", b"a", b"b"]))
      .await
      .expect("RPUSH applies");
    assert_eq!(
      applier
        .queue()
        .lrange(b"lst", 0, -1)
        .await
        .expect("read list"),
      vec![b"a".to_vec(), b"b".to_vec()]
    );

    applier
      .apply(tagged(&[b"XADD", b"st", b"1-0", b"f", b"v"]))
      .await
      .expect("XADD applies");
    assert_eq!(applier.queue().xlen(b"st").await.expect("read stream"), 1);
  });
}

#[test]
fn untagged_commands_and_foreign_databases_are_rejected() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    assert!(
      applier
        .apply(write(&[b"SET", b"k", b"v"], CdcOrigin::Local))
        .await
        .is_err()
    );
    assert_eq!(applier.store().get(b"k").await.expect("read key"), None);
    assert!(applier.apply(tagged(&[b"SELECT", b"3"])).await.is_err());
    assert!(
      applier
        .apply(ReplicaAction::Snapshot(SnapshotEntry {
          db_id: 3,
          key: b"other".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"x".to_vec()),
        }))
        .await
        .is_err()
    );
  });
}

#[test]
fn queue_commands_carry_the_anti_loop_tag() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(tagged(&[b"RPUSH", b"lst", b"a"]))
      .await
      .expect("RPUSH applies");
    applier
      .apply(tagged(&[b"XADD", b"st", b"1-0", b"f", b"v"]))
      .await
      .expect("XADD applies");

    let filtered = poll(&cluster, true).await;
    assert!(
      filtered.row_li.is_empty(),
      "queue writes must not echo into an outbound feed"
    );
    let unfiltered = poll(&cluster, false).await;
    assert!(!unfiltered.row_li.is_empty());
    assert!(
      unfiltered
        .row_li
        .iter()
        .all(|row| row.txn_source == u64::from(REPL_SOURCE_TAG)),
      "every queue commit must carry the inbound txn_source"
    );
  });
}

#[test]
fn repeated_hash_snapshot_drops_stale_fields_and_ttl() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .store()
      .hset(b"h", &[(b"old".to_vec(), b"x".to_vec())])
      .await
      .expect("seed old hash");
    applier
      .store()
      .pexpire_at(b"h", 9_000_000)
      .await
      .expect("seed old deadline");
    assert!(applier.store().pttl(b"h").await.expect("read ttl") > 0);

    applier
      .apply(snapshot(
        b"h",
        SnapshotValue::Hash(vec![HashField {
          field: b"new".to_vec(),
          value: b"y".to_vec(),
          expire_at_ms: None,
        }]),
        None,
      ))
      .await
      .expect("hash snapshot installs");

    assert_eq!(applier.store().hget(b"h", b"old").await.expect("old"), None);
    assert_eq!(
      applier.store().hget(b"h", b"new").await.expect("new"),
      Some(b"y".to_vec())
    );
    assert_eq!(
      applier.store().pttl(b"h").await.expect("read ttl"),
      -1,
      "a snapshot without a deadline must not inherit the old TTL"
    );
  });
}

#[test]
fn snapshot_overwrites_a_key_of_another_type() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(tagged(&[b"SET", b"mixed", b"string"]))
      .await
      .expect("seed string");
    applier
      .apply(snapshot(
        b"mixed",
        SnapshotValue::Hash(vec![HashField {
          field: b"f".to_vec(),
          value: b"v".to_vec(),
          expire_at_ms: None,
        }]),
        None,
      ))
      .await
      .expect("hash snapshot replaces a string");
    assert_eq!(
      applier.store().type_of(b"mixed").await.expect("type"),
      Some(ValkeyType::Hash)
    );
    assert_eq!(
      applier.store().hget(b"mixed", b"f").await.expect("field"),
      Some(b"v".to_vec())
    );
  });
}

#[test]
fn empty_snapshots_remove_the_stale_container() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .store()
      .hset(b"h", &[(b"f".to_vec(), b"v".to_vec())])
      .await
      .expect("seed hash");
    applier
      .store()
      .sadd(b"s", &[b"m".to_vec()])
      .await
      .expect("seed set");
    applier
      .store()
      .zadd(b"z", &[ZItem::new(1.0, b"m".to_vec())], Default::default())
      .await
      .expect("seed zset");
    applier
      .queue()
      .rpush(b"l", &[b"a".to_vec()])
      .await
      .expect("seed list");
    applier
      .queue()
      .xadd(
        b"x",
        AddId::Explicit(QueueStreamId::new(1, 0)),
        &[b"f".to_vec(), b"v".to_vec()],
        &Default::default(),
      )
      .await
      .expect("seed stream");

    for (key, value) in [
      (b"h".as_slice(), SnapshotValue::Hash(Vec::new())),
      (b"s".as_slice(), SnapshotValue::Set(Vec::new())),
      (b"z".as_slice(), SnapshotValue::ZSet(Vec::new())),
      (b"l".as_slice(), SnapshotValue::List(Vec::new())),
      (
        b"x".as_slice(),
        SnapshotValue::Stream(Box::new(StreamRecord {
          listpack_li: Vec::new(),
          length: 0,
          last_id: StreamId::default(),
          first_id: StreamId::default(),
          max_deleted_id: StreamId::default(),
          entries_added: 0,
          group_li: Vec::new(),
        })),
      ),
    ] {
      applier
        .apply(snapshot(key, value, None))
        .await
        .expect("empty snapshot installs");
      assert_eq!(
        applier.store().type_of(key).await.expect("type"),
        None,
        "an empty snapshot must remove {}",
        String::from_utf8_lossy(key)
      );
    }
  });
}

#[test]
fn list_set_and_zset_snapshots_replace_stale_members() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .queue()
      .rpush(b"l", &[b"old".to_vec()])
      .await
      .expect("seed list");
    applier
      .store()
      .sadd(b"s", &[b"old".to_vec()])
      .await
      .expect("seed set");
    applier
      .store()
      .zadd(
        b"z",
        &[ZItem::new(1.0, b"old".to_vec())],
        Default::default(),
      )
      .await
      .expect("seed zset");

    applier
      .apply(snapshot(
        b"l",
        SnapshotValue::List(vec![b"new".to_vec()]),
        None,
      ))
      .await
      .expect("list snapshot");
    applier
      .apply(snapshot(
        b"s",
        SnapshotValue::Set(vec![b"new".to_vec()]),
        None,
      ))
      .await
      .expect("set snapshot");
    applier
      .apply(snapshot(
        b"z",
        SnapshotValue::ZSet(vec![ZSetItem {
          member: b"new".to_vec(),
          score: 2.0,
        }]),
        None,
      ))
      .await
      .expect("zset snapshot");

    assert_eq!(
      applier.queue().lrange(b"l", 0, -1).await.expect("list"),
      vec![b"new".to_vec()]
    );
    assert_eq!(
      applier.store().smembers(b"s").await.expect("set"),
      vec![b"new".to_vec()]
    );
    assert_eq!(applier.store().zcard(b"z").await.expect("zcard"), 1);
    assert_eq!(
      applier.store().zscore(b"z", b"new").await.expect("zscore"),
      Some(2.0)
    );
    assert_eq!(
      applier.store().zscore(b"z", b"old").await.expect("zscore"),
      None
    );
  });
}

#[test]
fn set_options_map_to_absolute_deadlines() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    for (key, expire_li) in [
      (b"ex".as_slice(), &[b"EX".as_slice(), b"60".as_slice()][..]),
      (
        b"px".as_slice(),
        &[b"PX".as_slice(), b"60000".as_slice()][..],
      ),
      (
        b"exat".as_slice(),
        &[b"EXAT".as_slice(), b"4000000000".as_slice()][..],
      ),
      (
        b"pxat".as_slice(),
        &[b"PXAT".as_slice(), b"4000000000000".as_slice()][..],
      ),
    ] {
      let mut arg_li = vec![b"SET".as_slice(), key, b"v".as_slice()];
      arg_li.extend_from_slice(expire_li);
      applier.apply(tagged(&arg_li)).await.expect("SET applies");
      assert_eq!(
        applier.store().get(key).await.expect("value"),
        Some(b"v".to_vec())
      );
      assert!(
        applier.store().pttl(key).await.expect("ttl") > 0,
        "{} must install a positive deadline",
        String::from_utf8_lossy(key)
      );
    }

    applier
      .apply(tagged(&[b"SET", b"keep", b"v1", b"EX", b"60"]))
      .await
      .expect("SET with EX");
    applier
      .apply(tagged(&[b"SET", b"keep", b"v2", b"KEEPTTL"]))
      .await
      .expect("SET with KEEPTTL");
    assert_eq!(
      applier.store().get(b"keep").await.expect("value"),
      Some(b"v2".to_vec())
    );
    assert!(applier.store().pttl(b"keep").await.expect("ttl") > 0);

    assert!(
      applier
        .apply(tagged(&[b"SET", b"bad", b"v", b"BOGUS"]))
        .await
        .is_err()
    );
    assert!(
      applier
        .apply(tagged(&[b"SET", b"bad", b"v", b"EX"]))
        .await
        .is_err()
    );
  });
}

#[test]
fn commands_reject_wrong_argument_counts() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    assert!(
      applier
        .apply(tagged(&[b"SELECT", b"2", b"9"]))
        .await
        .is_err()
    );
    assert!(applier.apply(tagged(&[b"SELECT"])).await.is_err());
    applier
      .apply(tagged(&[b"SELECT", b"2"]))
      .await
      .expect("exact SELECT applies");
    assert!(
      applier
        .apply(tagged(&[b"PERSIST", b"k", b"extra"]))
        .await
        .is_err()
    );
    assert!(applier.apply(tagged(&[b"PERSIST"])).await.is_err());
    assert!(
      applier
        .apply(tagged(&[b"JSON.SET", b"j", b"$", b"{}", b"NX"]))
        .await
        .is_err()
    );
    assert!(
      applier
        .apply(tagged(&[b"JSON.SET", b"j", b"$"]))
        .await
        .is_err()
    );
    applier
      .apply(tagged(&[b"JSON.SET", b"j", b"$", b"{\"a\":1}"]))
      .await
      .expect("exact JSON.SET applies");
  });
}

#[test]
fn stream_snapshot_installs_entries_and_groups() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .apply(snapshot(
        b"st",
        SnapshotValue::Stream(Box::new(stream_record())),
        None,
      ))
      .await
      .expect("stream snapshot installs");

    let entry_li = applier
      .queue()
      .xrange(b"st", IdBound::Minus, IdBound::Plus, None)
      .await
      .expect("XRANGE");
    assert_eq!(entry_li.len(), 2);
    assert_eq!(entry_li[0].id, QueueStreamId::new(1, 0));
    assert_eq!(entry_li[0].field_li, vec![b"f".to_vec(), b"a".to_vec()]);
    assert_eq!(entry_li[1].id, QueueStreamId::new(2, 0));
    assert_eq!(entry_li[1].field_li, vec![b"f".to_vec(), b"b".to_vec()]);

    let group_li = applier
      .queue()
      .xinfo_groups(b"st")
      .await
      .expect("XINFO GROUPS");
    assert_eq!(group_li.len(), 1);
    assert_eq!(group_li[0].name, b"g".to_vec());
    assert_eq!(group_li[0].last_delivered_id, QueueStreamId::new(2, 0));
    assert_eq!(group_li[0].entries_read, 2);
    assert_eq!(group_li[0].consumer_cnt, 1);
  });
}

#[test]
fn repeated_stream_snapshot_replaces_stale_entries() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    applier
      .queue()
      .xadd(
        b"st",
        AddId::Explicit(QueueStreamId::new(1, 0)),
        &[b"old".to_vec(), b"v".to_vec()],
        &Default::default(),
      )
      .await
      .expect("seed stream");
    applier
      .apply(snapshot(
        b"st",
        SnapshotValue::Stream(Box::new(stream_record())),
        None,
      ))
      .await
      .expect("stream snapshot installs");
    let entry_li = applier
      .queue()
      .xrange(b"st", IdBound::Minus, IdBound::Plus, None)
      .await
      .expect("XRANGE");
    assert_eq!(entry_li.len(), 2);
    assert!(
      entry_li
        .iter()
        .all(|entry| entry.field_li.first() == Some(&b"f".to_vec())),
      "the stale field must be gone after a repeated snapshot"
    );
  });
}

#[test]
fn stream_snapshot_restores_a_negative_sequence_delta() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    let primary = StreamId::new(10, 5);
    let entry_li = [
      (StreamId::new(10, 5), b"a".to_vec()),
      (StreamId::new(11, 0), b"b".to_vec()),
    ];
    let record = StreamRecord {
      listpack_li: vec![stream_listpack(primary, &entry_li)],
      length: 2,
      last_id: StreamId::new(11, 0),
      first_id: primary,
      max_deleted_id: StreamId::default(),
      entries_added: 2,
      group_li: Vec::new(),
    };
    applier
      .apply(snapshot(
        b"st",
        SnapshotValue::Stream(Box::new(record)),
        None,
      ))
      .await
      .expect("a negative seq delta must install");
    let entry_li = applier
      .queue()
      .xrange(b"st", IdBound::Minus, IdBound::Plus, None)
      .await
      .expect("XRANGE");
    assert_eq!(entry_li.len(), 2);
    assert_eq!(entry_li[0].id, QueueStreamId::new(10, 5));
    assert_eq!(entry_li[0].field_li, vec![b"f".to_vec(), b"a".to_vec()]);
    assert_eq!(entry_li[1].id, QueueStreamId::new(11, 0));
    assert_eq!(entry_li[1].field_li, vec![b"f".to_vec(), b"b".to_vec()]);
  });
}

fn stream_record() -> StreamRecord {
  let primary = StreamId::new(1, 0);
  let entry_li = [
    (StreamId::new(1, 0), b"a".to_vec()),
    (StreamId::new(2, 0), b"b".to_vec()),
  ];
  StreamRecord {
    listpack_li: vec![stream_listpack(primary, &entry_li)],
    length: 2,
    last_id: StreamId::new(2, 0),
    first_id: StreamId::new(1, 0),
    max_deleted_id: StreamId::default(),
    entries_added: 2,
    group_li: vec![StreamGroup {
      name: b"g".to_vec(),
      last_id: StreamId::new(2, 0),
      entries_read: 2,
      pending_li: Vec::new(),
      consumer_li: vec![StreamConsumer {
        name: b"c".to_vec(),
        seen_time_ms: 1,
        active_time_ms: 1,
        pel_id_li: Vec::new(),
      }],
    }],
  }
}

/// Builds one listpack holding a single shared field for every entry.
fn stream_listpack(primary: StreamId, entry_li: &[(StreamId, Vec<u8>)]) -> StreamListpack {
  let field = b"f";
  let mut body = Vec::new();
  lp_push(&mut body, &lp_int(entry_li.len() as i64)); // live count
  lp_push(&mut body, &lp_int(0)); // tombstone count
  lp_push(&mut body, &lp_int(1)); // primary field count
  lp_push(&mut body, &lp_str(field));
  lp_push(&mut body, &lp_int(0)); // primary terminator
  for (id, value) in entry_li {
    // Every entry shares the primary field, so only values are stored. The
    // identifier deltas are signed, so a lower sequence number is legal.
    lp_push(&mut body, &lp_int(2));
    lp_push(
      &mut body,
      &lp_int(i64::try_from(id.ms).unwrap() - i64::try_from(primary.ms).unwrap()),
    );
    lp_push(
      &mut body,
      &lp_int(i64::try_from(id.seq).unwrap() - i64::try_from(primary.seq).unwrap()),
    );
    lp_push(&mut body, &lp_str(value));
    lp_push(&mut body, &lp_int(4));
  }
  body.push(0xFF);
  let mut out = Vec::with_capacity(body.len() + 6);
  out.extend_from_slice(&u32::try_from(body.len() + 6).unwrap().to_le_bytes());
  out.extend_from_slice(&u16::MAX.to_le_bytes());
  out.extend_from_slice(&body);
  StreamListpack {
    id: primary.to_wire(),
    body: out,
  }
}

fn lp_int(value: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(9);
  out.push(0xF4);
  out.extend_from_slice(&value.to_le_bytes());
  out
}

fn lp_str(value: &[u8]) -> Vec<u8> {
  assert!(value.len() < 64);
  let mut out = Vec::with_capacity(value.len() + 1);
  out.push(0x80 | u8::try_from(value.len()).unwrap());
  out.extend_from_slice(value);
  out
}

fn lp_push(body: &mut Vec<u8>, element: &[u8]) {
  body.extend_from_slice(element);
  assert!(element.len() < 128);
  body.push(u8::try_from(element.len()).unwrap());
}

#[test]
fn resync_actions_advance_the_checkpoint() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut applier = applier(&cluster);
    let pos = ReplPos::new([b'a'; 40], 77);
    applier
      .apply(ReplicaAction::FullResync(pos))
      .await
      .expect("full resync");
    assert_eq!(applier.checkpoint(), pos);
    applier
      .apply(ReplicaAction::Continue(Some([b'b'; 40])))
      .await
      .expect("continue");
    assert_eq!(applier.checkpoint().repl_id, [b'b'; 40]);
    assert_eq!(applier.checkpoint().offset, 77);
    // The stream loop records the consumed byte count after every applied
    // batch, and a replayed older offset can never rewind the checkpoint.
    applier.advance(99);
    assert_eq!(applier.checkpoint().offset, 99);
    applier.advance(50);
    assert_eq!(applier.checkpoint().offset, 99);
  });
}
