//! Outbound plane alignment and the store snapshot cursor.

use core::future::Future;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, OrgId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp, MutationChange};
use anydb_kv::{CdcPollReq, CdcSource};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_queue::{AddId, QueueCfg, ValkeyQueue, XAddCfg};
use anydb_valkey_repl::{
  OutboundCfg, OutboundPlane, REPL_ID_LEN, RdbVersion, RdbWriter, ReplPos, ReplScope,
  ReplicaAction, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue, StoreSnapshotCursor,
  ValkeyCdcEncoder, ValkeyStoreApply, decode_snapshot, is_repl_id, source_tag,
};
use anydb_valkey_store::{
  PhysDb, SetCfg, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType, View, ZAddCfg, ZItem,
  encode_meta, meta_key,
};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn scope() -> ReplScope {
  ReplScope::new(OrgId::new(1), DatabaseId::new(2))
}

fn plane() -> OutboundPlane {
  let mut plane = OutboundPlane::new();
  plane
    .ensure(scope(), PhysDb::identity(2), RespVersion::Resp2)
    .expect("outbound stream");
  plane
}

fn string_meta(version: u64, value: &[u8]) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: value.len() as i64,
    ext_header: value.to_vec(),
  })
  .expect("metadata")
}

#[test]
fn plane_appends_projected_rows_and_tracks_the_snapshot_boundary() {
  let mut plane = plane();
  let key = meta_key(OrgId::new(1), PhysDb::identity(2), b"user:1");
  let value = string_meta(5, b"value");
  let change_li = [CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  }];
  assert_eq!(plane.append_batch(10, &change_li).expect("append"), 1);
  let (offset, repl_id) = plane.identity(scope()).expect("identity");
  assert!(offset > 0);
  assert!(is_repl_id(&repl_id));
  assert_eq!(repl_id.len(), REPL_ID_LEN);

  // Rows committed at or below the watermark belong to the snapshot, so a full
  // resync starts after them.
  assert_eq!(plane.snapshot_offset(scope(), 10), Some(offset));
  let bytes = plane.slice_from(scope(), 0).expect("backlog");
  let frame = RespDecoder::new(&bytes).next_frame().unwrap().unwrap();
  assert_eq!(
    frame,
    RespFrame::Array(Some(vec![
      RespFrame::Bulk(Some(b"SELECT")),
      RespFrame::Bulk(Some(b"2")),
    ]))
  );
}

#[test]
fn plane_skips_a_resync_row_of_another_database() {
  let mut plane = plane();
  let key = meta_key(OrgId::new(1), PhysDb::identity(3), b"user:1");
  let value = string_meta(5, b"value");
  let change_li = [CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  }];
  assert_eq!(plane.append_batch(10, &change_li).expect("append"), 0);
  assert_eq!(plane.identity(scope()).expect("identity").0, 0);
}

#[test]
fn plane_registers_replica_links_and_acknowledgements() {
  let mut plane = plane();
  assert!(plane.attach(scope(), 7, "127.0.0.1", 6380));
  assert!(plane.wake(scope(), 7).is_some());
  assert!(plane.ack_client(7, 42));
  let replica_li = plane.replica_li(scope());
  assert_eq!(replica_li.len(), 1);
  assert_eq!(replica_li[0].port, 6380);
  assert_eq!(replica_li[0].ack_offset, 42);
  assert!(plane.detach_client(7));
  assert!(plane.replica_li(scope()).is_empty());
}

#[test]
fn cdc_encoder_emits_nothing_for_a_foreign_scope() {
  let mut encoder = ValkeyCdcEncoder::new(OutboundCfg::new(
    OrgId::new(1),
    DatabaseId::new(2),
    PhysDb::identity(2),
    RespVersion::Resp2,
  ));
  let key = meta_key(OrgId::new(9), PhysDb::identity(2), b"user:1");
  let value = string_meta(5, b"value");
  let mutation_li = [anydb_engine_spi::LogicalMutation {
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  }];
  let batch = anydb_engine_spi::LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts: Tso::new(10),
    mutation_li: &mutation_li,
  };
  assert!(encoder.encode_batch(&batch).expect("encode").is_none());
}

struct Fixture {
  store: Rc<ValkeyStore<MockTiKvClient>>,
  queue: Rc<ValkeyQueue<MockTiKvClient>>,
  cluster: MockCluster,
}

fn fixture_with(cfg: QueueCfg) -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("mock keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(
    client.clone(),
    keyspace.clone(),
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .expect("mock store");
  let queue =
    ValkeyQueue::new(client, keyspace, OrgId::new(1), DatabaseId::new(2), cfg).expect("mock queue");
  Fixture {
    store: Rc::new(store),
    queue: Rc::new(queue),
    cluster,
  }
}

fn fixture() -> Fixture {
  fixture_with(QueueCfg::default())
}

fn seed(fixture: &Fixture) {
  let store = &fixture.store;
  block_on(async {
    store
      .set(b"str", b"hello", SetCfg::default())
      .await
      .expect("string");
    store
      .hset(b"hash", &[(b"f1".to_vec(), b"v1".to_vec())])
      .await
      .expect("hash");
    store.sadd(b"set", &[b"m1".to_vec()]).await.expect("set");
    store
      .zadd(
        b"zset",
        &[ZItem::new(1.0, b"one".to_vec())],
        ZAddCfg::default(),
      )
      .await
      .expect("zset");
    fixture
      .queue
      .rpush(b"list", &[b"a".to_vec(), b"b".to_vec()])
      .await
      .expect("list");
    fixture
      .queue
      .xadd(
        b"stream",
        AddId::Auto,
        &[b"f".to_vec(), b"v".to_vec()],
        &XAddCfg::default(),
      )
      .await
      .expect("stream");
  });
}

fn encode_entry(entry: &SnapshotEntry) -> Vec<u8> {
  let mut writer = RdbWriter::new(RdbVersion::V11);
  writer.select_db(entry.db_id);
  writer.entry(entry).expect("entry");
  writer.finish();
  writer.take_chunk()
}

#[test]
fn cursor_pages_every_container_and_round_trips_through_rdb() {
  let fixture = fixture();
  seed(&fixture);
  let ts = block_on(fixture.store.snapshot_view()).expect("snapshot");
  let ts = match ts {
    View::Snapshot { ts, .. } => ts,
    View::Txn(_) => panic!("standalone view expected"),
  };
  let mut cursor =
    StoreSnapshotCursor::open_at(Rc::clone(&fixture.store), Rc::clone(&fixture.queue), 1, ts)
      .expect("cursor");
  let mut key_li = Vec::new();
  let mut kind_li = Vec::new();
  while let Some(entry) = block_on(cursor.next_entry()).expect("entry") {
    key_li.push(entry.key.clone());
    kind_li.push(match &entry.value {
      SnapshotValue::String(_) => "string",
      SnapshotValue::Hash(_) => "hash",
      SnapshotValue::Set(_) => "set",
      SnapshotValue::ZSet(_) => "zset",
      SnapshotValue::List(_) => "list",
      SnapshotValue::Stream(_) => "stream",
    });
    let raw = encode_entry(&entry);
    let decoded = decode_snapshot(&raw).expect("snapshot decode");
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0].key, entry.key);
  }
  key_li.sort();
  assert_eq!(
    key_li,
    vec![
      b"hash".to_vec(),
      b"list".to_vec(),
      b"set".to_vec(),
      b"str".to_vec(),
      b"stream".to_vec(),
      b"zset".to_vec(),
    ]
  );
  kind_li.sort_unstable();
  assert_eq!(
    kind_li,
    vec!["hash", "list", "set", "stream", "string", "zset"]
  );
}

#[test]
fn failed_projection_batch_publishes_nothing_and_retry_does_not_duplicate() {
  let mut plane = plane();
  let good_key = meta_key(OrgId::new(1), PhysDb::identity(2), b"user:1");
  let good = CdcChange {
    op: ChangeOp::Put,
    key: good_key,
    value: Some(string_meta(5, b"value")),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  };
  let bad_key = meta_key(OrgId::new(1), PhysDb::identity(2), b"bad");
  let corrupt = CdcChange {
    op: ChangeOp::Put,
    key: bad_key,
    value: Some(vec![0xff]),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(11),
    origin: CdcOrigin::Local,
  };
  let failed = plane.append_batch(11, &[good.clone(), corrupt]);
  assert!(
    failed.is_err(),
    "a corrupt metadata row must fail the batch"
  );
  assert_eq!(
    plane.identity(scope()).expect("identity").0,
    0,
    "a failed batch must not advance the stream offset"
  );

  let fixed = CdcChange {
    op: ChangeOp::Put,
    key: meta_key(OrgId::new(1), PhysDb::identity(2), b"bad"),
    value: Some(string_meta(6, b"fixed")),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(11),
    origin: CdcOrigin::Local,
  };
  let retried = [good, fixed];
  assert_eq!(plane.append_batch(11, &retried).expect("retry"), 2);

  let mut clean = self::plane();
  assert_eq!(clean.append_batch(11, &retried).expect("clean append"), 2);
  assert_eq!(
    plane.slice_from(scope(), 0),
    clean.slice_from(scope(), 0),
    "retrying a failed batch must not duplicate the group that encoded before the failure"
  );
}

#[test]
fn failed_scope_keeps_sibling_progress_and_retry_skips_it() {
  let scope_a = ReplScope::new(OrgId::new(1), DatabaseId::new(2));
  let scope_b = ReplScope::new(OrgId::new(3), DatabaseId::new(4));
  let mut plane = OutboundPlane::new();
  plane
    .ensure(scope_a, PhysDb::identity(2), RespVersion::Resp2)
    .expect("scope a");
  plane
    .ensure(scope_b, PhysDb::identity(4), RespVersion::Resp2)
    .expect("scope b");

  let row_a = CdcChange {
    op: ChangeOp::Put,
    key: meta_key(OrgId::new(1), PhysDb::identity(2), b"a"),
    value: Some(string_meta(5, b"a")),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  };
  let bad_b = CdcChange {
    op: ChangeOp::Put,
    key: meta_key(OrgId::new(3), PhysDb::identity(4), b"b"),
    value: Some(vec![0xff]),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  };
  assert!(plane.append_batch(10, &[row_a.clone(), bad_b]).is_err());
  assert!(plane.identity(scope_a).expect("a").0 > 0);
  assert_eq!(plane.identity(scope_b).expect("b").0, 0);

  let fixed_b = CdcChange {
    op: ChangeOp::Put,
    key: meta_key(OrgId::new(3), PhysDb::identity(4), b"b"),
    value: Some(string_meta(6, b"b")),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(10),
    origin: CdcOrigin::Local,
  };
  let retried = [row_a.clone(), fixed_b.clone()];
  assert_eq!(plane.append_batch(10, &retried).expect("retry"), 1);
  assert!(plane.identity(scope_b).expect("b").0 > 0);

  // Scope A already published the only group, so the retry must leave its
  // backlog byte-for-byte identical to a stream that saw the batch once.
  let mut clean_a = OutboundPlane::new();
  clean_a
    .ensure(scope_a, PhysDb::identity(2), RespVersion::Resp2)
    .expect("clean a");
  clean_a.append_batch(10, &[row_a]).expect("clean a append");
  assert_eq!(plane.slice_from(scope_a, 0), clean_a.slice_from(scope_a, 0));

  let mut clean_b = OutboundPlane::new();
  clean_b
    .ensure(scope_b, PhysDb::identity(4), RespVersion::Resp2)
    .expect("clean b");
  clean_b
    .append_batch(10, &[fixed_b])
    .expect("clean b append");
  assert_eq!(plane.slice_from(scope_b, 0), clean_b.slice_from(scope_b, 0));
}

fn list_fixture() -> Fixture {
  fixture_with(QueueCfg {
    chunk_item_max: 4,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  })
}

fn applier(cluster: &MockCluster) -> ValkeyStoreApply<MockTiKvClient> {
  let codec = cluster.codec("anydb").expect("mock keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .expect("replica store");
  let queue = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace,
    OrgId::new(1),
    DatabaseId::new(2),
    QueueCfg::default(),
  )
  .expect("replica queue");
  ValkeyStoreApply::new(store, queue, ReplPos::default()).expect("applier")
}

async fn poll_change_li(cluster: &MockCluster, checkpoint: u64) -> Vec<CdcChange> {
  let codec = cluster.codec("anydb").expect("mock keyspace");
  let (start, end) = codec.mce_bound();
  let resp = cluster
    .poll_commit(CdcPollReq {
      observed_start: start,
      observed_end: end,
      checkpoint_ts: checkpoint,
      filter_loop: true,
      extra_op_old_value: true,
    })
    .await
    .expect("poll changes");
  resp
    .row_li
    .into_iter()
    .map(|row| {
      let put = row.op_type == 1;
      let old_value = (!row.old_value.is_empty()).then_some(row.old_value);
      CdcChange {
        op: if put { ChangeOp::Put } else { ChangeOp::Delete },
        key: codec
          .strip_key(&row.key)
          .expect("polled key belongs to the keyspace")
          .to_vec(),
        value: put.then_some(row.value),
        old_value,
        start_ts: Tso::new(row.start_ts),
        commit_ts: Tso::new(row.commit_ts),
        origin: CdcOrigin::Local,
      }
    })
    .collect()
}

fn decode_command_li(raw: &[u8]) -> Vec<Vec<Vec<u8>>> {
  let mut decoder = RespDecoder::new(raw);
  let mut out = Vec::new();
  while let Some(frame) = decoder.next_frame().expect("resp frame") {
    let RespFrame::Array(Some(elem_li)) = frame else {
      panic!("expected command array");
    };
    let mut arg_li = Vec::with_capacity(elem_li.len());
    for elem in elem_li {
      let RespFrame::Bulk(Some(arg)) = elem else {
        panic!("expected bulk argument");
      };
      arg_li.push(arg.to_vec());
    }
    out.push(arg_li);
  }
  out
}

async fn replay_command_li(
  applier: &mut ValkeyStoreApply<MockTiKvClient>,
  commands: Vec<Vec<Vec<u8>>>,
) {
  for command in commands {
    if command
      .first()
      .is_some_and(|arg| arg.eq_ignore_ascii_case(b"SELECT"))
    {
      continue;
    }
    applier
      .apply(ReplicaAction::Write(ReplicaWrite {
        arg_li: command,
        origin: CdcOrigin::Replica(source_tag()),
      }))
      .await
      .expect("replay command");
  }
}

#[test]
fn snapshot_baseline_projects_existing_list_edits_after_cold_start() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let primary = list_fixture();
    let chunk_init: Vec<Vec<u8>> = (0..40).map(|idx| format!("c{idx}").into_bytes()).collect();
    primary
      .queue
      .rpush(b"chunk", &chunk_init)
      .await
      .expect("chunk init");
    let auto_init: Vec<Vec<u8>> = (0..20).map(|idx| format!("a{idx}").into_bytes()).collect();
    let auto_rest: Vec<Vec<u8>> = (20..40).map(|idx| format!("a{idx}").into_bytes()).collect();
    primary
      .queue
      .rpush(b"auto", &auto_init)
      .await
      .expect("auto one");
    primary
      .queue
      .rpush(b"auto", &auto_rest)
      .await
      .expect("auto two");
    let checkpoint = primary.cluster.tso_one();

    let ts = primary.store.snapshot_view().await.expect("snapshot view");
    let ts = match ts {
      View::Snapshot { ts, .. } => ts,
      View::Txn(_) => panic!("standalone snapshot expected"),
    };
    let mut cursor =
      StoreSnapshotCursor::open_at(Rc::clone(&primary.store), Rc::clone(&primary.queue), 2, ts)
        .expect("cursor");
    let mut entry_li = Vec::new();
    while let Some(entry) = cursor.next_entry().await.expect("snapshot entry") {
      entry_li.push(entry);
    }
    assert_eq!(entry_li.len(), 2, "snapshot must contain both lists");

    let replica = list_fixture();
    let mut sink = applier(&replica.cluster);
    for entry in entry_li {
      sink
        .apply(ReplicaAction::Snapshot(entry))
        .await
        .expect("snapshot apply");
    }
    assert_eq!(
      sink
        .queue()
        .lrange(b"chunk", 0, -1)
        .await
        .expect("chunk snapshot"),
      chunk_init
    );
    assert_eq!(
      sink
        .queue()
        .lrange(b"auto", 0, -1)
        .await
        .expect("auto snapshot"),
      auto_init
        .iter()
        .chain(auto_rest.iter())
        .cloned()
        .collect::<Vec<_>>()
    );

    let mut plane = OutboundPlane::new();
    plane
      .ensure(scope(), PhysDb::identity(2), RespVersion::Resp2)
      .expect("stream");
    let offset = plane.identity(scope()).expect("identity").0;

    // TTL-only metadata update must keep the live state complete.
    primary
      .store
      .pexpire(b"chunk", 600_000)
      .await
      .expect("pexpire");
    primary
      .queue
      .rpush(b"chunk", &[b"cr1".to_vec(), b"cr2".to_vec()])
      .await
      .expect("chunk rpush");
    primary
      .queue
      .linsert(b"chunk", true, &chunk_init[5], b"cins")
      .await
      .expect("chunk linsert");
    primary
      .queue
      .lrem(b"chunk", 1, &chunk_init[10])
      .await
      .expect("chunk lrem");
    primary
      .queue
      .lset(b"chunk", 7, b"clset")
      .await
      .expect("chunk lset");
    primary
      .queue
      .ltrim(b"chunk", 2, -2)
      .await
      .expect("chunk ltrim");

    primary
      .queue
      .rpush(b"auto", &[b"ar1".to_vec()])
      .await
      .expect("auto rpush");
    primary
      .queue
      .linsert(b"auto", true, &auto_init[7], b"ains")
      .await
      .expect("auto linsert");
    primary
      .queue
      .lrem(b"auto", 1, &auto_init[12])
      .await
      .expect("auto lrem");
    primary
      .queue
      .lset(b"auto", 3, b"aset")
      .await
      .expect("auto lset");
    primary
      .queue
      .ltrim(b"auto", 1, -2)
      .await
      .expect("auto ltrim");

    let change_li = poll_change_li(&primary.cluster, checkpoint).await;
    assert!(!change_li.is_empty(), "mutations must reach CDC");
    let resolved = match change_li.iter().map(|change| change.commit_ts.get()).max() {
      Some(commit_ts) => commit_ts,
      None => checkpoint,
    };
    let applied = plane
      .append_batch(resolved, &change_li)
      .expect("cold list projection");
    assert!(applied > 0);
    let raw = plane.slice_from(scope(), offset).expect("backlog slice");
    replay_command_li(&mut sink, decode_command_li(&raw)).await;

    assert_eq!(
      sink
        .queue()
        .lrange(b"chunk", 0, -1)
        .await
        .expect("chunk replica"),
      primary
        .queue
        .lrange(b"chunk", 0, -1)
        .await
        .expect("chunk primary")
    );
    assert_eq!(
      sink
        .queue()
        .lrange(b"auto", 0, -1)
        .await
        .expect("auto replica"),
      primary
        .queue
        .lrange(b"auto", 0, -1)
        .await
        .expect("auto primary")
    );
    assert_eq!(
      primary
        .queue
        .lrange(b"chunk", 0, -1)
        .await
        .expect("chunk content"),
      {
        let mut expect = chunk_init.clone();
        expect.push(b"cr1".to_vec());
        expect.push(b"cr2".to_vec());
        let pos = expect
          .iter()
          .position(|value| value.as_slice() == chunk_init[5].as_slice())
          .expect("pivot");
        expect.insert(pos, b"cins".to_vec());
        expect.retain(|value| value.as_slice() != chunk_init[10].as_slice());
        expect[7] = b"clset".to_vec();
        expect[2..expect.len() - 1].to_vec()
      }
    );
  });
}
