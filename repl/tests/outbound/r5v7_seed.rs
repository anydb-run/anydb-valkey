//! Snapshot seed lifecycle and stale seed regressions of the r5v7 card.

use core::future::Future;
use std::rc::Rc;

use anydb_base::{DatabaseId, EngineKind, JsonbDoc, OrgId, Tso};
use anydb_engine_spi::{CdcOrigin, LogicalBatch};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::{QueueCfg, ValkeyQueue, encode_i64};
use anydb_valkey_repl::{
  Error, OutboundCfg, ReplicaAction, ReplicaApply, ReplicaWrite, StoreSnapshotCursor,
  ValkeyCdcEncoder, source_tag,
};
use anydb_valkey_store::{
  JSON_ENC_CHUNKED, JsonBlobStore, JsonLayout, LIST_ENC_CHUNKED, PhysDb, SubTag, ValkeyKeyspace,
  ValkeyMeta, ValkeyStore, ValkeyType, View, decode_meta, encode_meta, meta_key, sub_key,
};
use hio::MockRuntime;

use crate::support::{
  batch, body_meta, cmd, data_key, decode_command_li, delete, encoder, json_member_key,
  json_payload, list_chunk, meta_key_of, put, put_with_old, store_applier,
};

fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

struct Fixture {
  store: Rc<ValkeyStore<MockTiKvClient>>,
  queue: Rc<ValkeyQueue<MockTiKvClient>>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
  org_id: OrgId,
  db_id: DatabaseId,
}

fn fixture_with(org_id: OrgId, db_id: DatabaseId) -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("mock keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store =
    ValkeyStore::new(client.clone(), keyspace.clone(), org_id, db_id).expect("mock store");
  let queue = ValkeyQueue::new(
    client,
    keyspace.clone(),
    org_id,
    db_id,
    QueueCfg {
      chunk_item_max: 4,
      inline_max_bytes: 1,
      autoid_promote_append_cnt: u64::MAX,
      ..QueueCfg::default()
    },
  )
  .expect("mock queue");
  Fixture {
    store: Rc::new(store),
    queue: Rc::new(queue),
    cluster,
    keyspace,
    org_id,
    db_id,
  }
}

fn fixture() -> Fixture {
  fixture_with(OrgId::new(1), DatabaseId::new(2))
}

fn meta_of(fixture: &Fixture, key: &[u8]) -> (ValkeyMeta, Vec<u8>) {
  let phys = PhysDb::identity(fixture.db_id.get());
  let physical = fixture.keyspace.pack(&meta_key(fixture.org_id, phys, key));
  let raw = fixture
    .cluster
    .get_value(&physical, fixture.cluster.tso_one())
    .expect("metadata row");
  (decode_meta(&raw).expect("metadata"), raw)
}

fn snapshot_and_drain(fixture: &Fixture) -> StoreSnapshotCursor<MockTiKvClient> {
  let ts = match block_on(fixture.store.snapshot_view()).expect("snapshot view") {
    View::Snapshot { ts, .. } => ts,
    View::Txn(_) => panic!("standalone snapshot expected"),
  };
  let mut cursor =
    StoreSnapshotCursor::open_at(Rc::clone(&fixture.store), Rc::clone(&fixture.queue), 8, ts)
      .expect("cursor");
  block_on(async { while cursor.next_entry().await.expect("snapshot entry").is_some() {} });
  cursor
}

fn seed_list(fixture: &Fixture, key: &[u8], count: usize) {
  let item_li: Vec<Vec<u8>> = (0..count)
    .map(|idx| format!("s{idx}").into_bytes())
    .collect();
  block_on(fixture.queue.rpush(key, &item_li)).expect("list seed");
}

fn ttl_batch(fixture: &Fixture, key: &[u8], version: u64, count: usize) -> Vec<Vec<u8>> {
  let meta_raw = body_meta(
    ValkeyType::List,
    version,
    LIST_ENC_CHUNKED,
    i64::try_from(count).expect("length"),
    vec![0, 4, 2, 0],
  );
  let meta = meta_key(fixture.org_id, PhysDb::identity(fixture.db_id.get()), key);
  vec![meta, meta_raw]
}

fn expects_incomplete(encoder: &mut ValkeyCdcEncoder, fixture: &Fixture, key: &[u8], version: u64) {
  let pair = ttl_batch(fixture, key, version, 8);
  let meta = pair.first().expect("meta key").clone();
  let raw = pair.get(1).expect("meta value").clone();
  let mutation_li = [put_with_old(&meta, &raw, &raw)];
  let batch = batch(EngineKind::Valkey, &mutation_li);
  assert!(
    matches!(encoder.encode_batch(&batch), Err(Error::Protocol(_))),
    "released snapshot baseline must not register a live version"
  );
}

#[test]
fn snapshot_scope_releases_seed_after_cursor_drop() {
  let first = fixture();
  seed_list(&first, b"list", 8);
  let (meta, _) = meta_of(&first, b"list");
  let cursor = snapshot_and_drain(&first);
  drop(cursor);

  let second = fixture_with(OrgId::new(3), DatabaseId::new(4));
  seed_list(&second, b"list", 8);
  let (second_meta, _) = meta_of(&second, b"list");
  let second_cursor = snapshot_and_drain(&second);
  drop(second_cursor);

  let mut encoder = encoder();
  expects_incomplete(&mut encoder, &first, b"list", meta.version);
  let cfg = OutboundCfg::new(
    second.org_id,
    second.db_id,
    PhysDb::identity(second.db_id.get()),
    RespVersion::Resp2,
  );
  let mut second_encoder = ValkeyCdcEncoder::new(cfg);
  expects_incomplete(&mut second_encoder, &second, b"list", second_meta.version);
  assert_eq!(encoder.tracked_list_byte_cnt(), 0);
  assert_eq!(second_encoder.tracked_list_byte_cnt(), 0);
}

#[test]
fn stale_seed_gc_directory_delete_retires_instead_of_protocol_error() {
  let fixture = fixture();
  seed_list(&fixture, b"list", 40);
  let (meta, _) = meta_of(&fixture, b"list");
  let cursor = snapshot_and_drain(&fixture);
  let payload = encode_i64(0);
  let dir = sub_key(
    fixture.org_id,
    PhysDb::identity(fixture.db_id.get()),
    meta.version,
    SubTag::ListDir,
    &payload,
  );
  let data = data_key(meta.version, &payload);
  let mut encoder = encoder();
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[delete(&dir), delete(&data)]))
    .expect("stale GC batch");
  assert!(
    frame.is_none(),
    "retired seed version must not emit commands"
  );
  drop(cursor);
}

#[test]
fn stale_seed_is_skipped_when_the_key_is_recreated_in_the_batch() {
  let fixture = fixture();
  seed_list(&fixture, b"list", 40);
  let (meta, meta_raw) = meta_of(&fixture, b"list");
  let cursor = snapshot_and_drain(&fixture);
  let new_version = meta.version + 1;
  let new_meta = body_meta(
    ValkeyType::List,
    new_version,
    LIST_ENC_CHUNKED,
    2,
    vec![0, 4, 2, 0],
  );
  let key = meta_key(
    fixture.org_id,
    PhysDb::identity(fixture.db_id.get()),
    b"list",
  );
  let payload = encode_i64(0);
  let old_dir = sub_key(
    fixture.org_id,
    PhysDb::identity(fixture.db_id.get()),
    meta.version,
    SubTag::ListDir,
    &payload,
  );
  let new_dir = sub_key(
    fixture.org_id,
    PhysDb::identity(fixture.db_id.get()),
    new_version,
    SubTag::ListDir,
    &payload,
  );
  let new_data = data_key(new_version, &payload);
  let chunk = list_chunk(&[b"n1", b"n2"]);
  let mut encoder = encoder();
  let mutation_li = [
    delete(&old_dir),
    put_with_old(&key, &new_meta, &meta_raw),
    put(&new_dir, b"\0\0\0\x02"),
    put(&new_data, &chunk),
  ];
  let batch = batch(EngineKind::Valkey, &mutation_li);
  let frame = encoder.encode_batch(&batch).expect("recreate batch");
  assert!(frame.is_some(), "recreated list must project to the wire");
  drop(cursor);
}

#[test]
fn stale_seed_is_ignored_by_a_batch_that_changes_metadata_version() {
  let fixture = fixture();
  seed_list(&fixture, b"list", 40);
  let (meta, _) = meta_of(&fixture, b"list");
  let cursor = snapshot_and_drain(&fixture);
  let new_version = meta.version + 1;
  let new_meta = body_meta(
    ValkeyType::List,
    new_version,
    LIST_ENC_CHUNKED,
    2,
    vec![0, 4, 2, 0],
  );
  let key = meta_key(
    fixture.org_id,
    PhysDb::identity(fixture.db_id.get()),
    b"list",
  );
  let mut encoder = encoder();
  let meta_raw = encode_meta(&meta).expect("encode old meta");
  let payload = encode_i64(0);
  let new_dir = sub_key(
    fixture.org_id,
    PhysDb::identity(fixture.db_id.get()),
    new_version,
    SubTag::ListDir,
    &payload,
  );
  let new_data = data_key(new_version, &payload);
  let chunk = list_chunk(&[b"n1", b"n2"]);
  let mutation_li = [
    put_with_old(&key, &new_meta, &meta_raw),
    put(&new_dir, b"\0\0\0\x02"),
    put(&new_data, &chunk),
  ];
  let batch = batch(EngineKind::Valkey, &mutation_li);
  let frame = encoder.encode_batch(&batch).expect("version change batch");
  assert!(frame.is_some());
  drop(cursor);
}

fn current_snapshot_ts(fixture: &Fixture) -> u64 {
  match block_on(fixture.store.snapshot_view()).expect("snapshot view") {
    View::Snapshot { ts, .. } => ts,
    View::Txn(_) => panic!("standalone snapshot expected"),
  }
}

fn open_snapshot_cursor(
  fixture: &Fixture,
  page_cnt: u32,
  ts: u64,
) -> StoreSnapshotCursor<MockTiKvClient> {
  StoreSnapshotCursor::open_at(
    Rc::clone(&fixture.store),
    Rc::clone(&fixture.queue),
    page_cnt,
    ts,
  )
  .expect("cursor")
}

fn drain_cursor(cursor: &mut StoreSnapshotCursor<MockTiKvClient>) {
  block_on(async { while cursor.next_entry().await.expect("snapshot entry").is_some() {} });
}

fn batch_at<'a>(
  mutation_li: &'a [anydb_engine_spi::LogicalMutation<'a>],
  ts: u64,
) -> LogicalBatch<'a> {
  LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts: Tso::new(ts),
    mutation_li,
  }
}

#[test]
fn snapshot_seed_waits_for_the_processed_watermark() {
  let fixture = fixture();
  seed_list(&fixture, b"list", 40);
  let (meta, _) = meta_of(&fixture, b"list");
  let ts = current_snapshot_ts(&fixture);
  let mut cursor = open_snapshot_cursor(&fixture, 8, ts);
  drain_cursor(&mut cursor);

  let payload = encode_i64(9);
  let data = data_key(meta.version, &payload);
  let new_chunk = list_chunk(&[b"s36", b"s37", b"s38", b"s39", b"tail"]);
  let mutation_li = [put(&data, &new_chunk)];
  let mut encoder = encoder();
  let early = batch_at(&mutation_li, ts.saturating_sub(1));
  assert!(
    matches!(encoder.encode_batch(&early), Err(Error::Protocol(_))),
    "a seed above the processed watermark must not establish a baseline"
  );
  let ready = batch_at(&mutation_li, ts);
  let frame = encoder
    .encode_batch(&ready)
    .expect("watermarked batch")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"RPUSH", b"list", b"tail"]),]
  );
  drop(cursor);
}

#[test]
fn multiple_encoder_keep_independent_seed_baseline() {
  let fixture = fixture();
  seed_list(&fixture, b"list", 40);
  let (meta, _) = meta_of(&fixture, b"list");
  let ts = current_snapshot_ts(&fixture);
  let mut cursor = open_snapshot_cursor(&fixture, 8, ts);
  drain_cursor(&mut cursor);
  let payload = encode_i64(9);
  let data = data_key(meta.version, &payload);
  let old_chunk = list_chunk(&[b"s36", b"s37", b"s38", b"s39"]);
  let new_chunk = list_chunk(&[b"s36", b"s37", b"s38", b"s39", b"tail"]);
  let mutation_li = [put_with_old(&data, &new_chunk, &old_chunk)];
  let mut first = encoder();
  let mut second = encoder();
  let frame = first
    .encode_batch(&batch_at(&mutation_li, ts))
    .expect("first encoder")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"RPUSH", b"list", b"tail"]),]
  );
  let frame = second
    .encode_batch(&batch_at(&mutation_li, ts))
    .expect("second encoder")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"RPUSH", b"list", b"tail"]),]
  );
  assert_eq!(
    first.tracked_list_byte_cnt(),
    second.tracked_list_byte_cnt()
  );
  drop(cursor);
}

#[test]
fn newer_snapshot_seed_never_overwrites_realtime_list_state() {
  let fixture = fixture();
  seed_list(&fixture, b"list", 40);
  let (meta, _) = meta_of(&fixture, b"list");
  let ts = current_snapshot_ts(&fixture);
  let mut cursor = open_snapshot_cursor(&fixture, 8, ts);
  drain_cursor(&mut cursor);
  let payload = encode_i64(9);
  let data = data_key(meta.version, &payload);
  let chunk_one = list_chunk(&[b"s36", b"s37", b"s38", b"s39", b"tail1"]);
  let mut encoder = encoder();
  let frame = encoder
    .encode_batch(&batch_at(&[put(&data, &chunk_one)], ts))
    .expect("first edit")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"SELECT", b"2"]), cmd(&[b"RPUSH", b"list", b"tail1"]),]
  );
  let ts2 = current_snapshot_ts(&fixture);
  let mut newer = open_snapshot_cursor(&fixture, 8, ts2);
  drain_cursor(&mut newer);
  let chunk_two = list_chunk(&[b"s36", b"s37", b"s38", b"s39", b"tail1", b"tail2"]);
  let frame = encoder
    .encode_batch(&batch_at(&[put(&data, &chunk_two)], ts2))
    .expect("second edit")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"RPUSH", b"list", b"tail2"])],
    "a newer snapshot seed must not replace the realtime baseline"
  );
  drop(newer);
  drop(cursor);
}

#[test]
fn old_version_seed_is_skipped_by_a_new_version_publish_batch() {
  let fixture = fixture();
  seed_list(&fixture, b"list", 40);
  let (meta, meta_raw) = meta_of(&fixture, b"list");
  let ts = current_snapshot_ts(&fixture);
  let mut cursor = open_snapshot_cursor(&fixture, 8, ts);
  drain_cursor(&mut cursor);
  let new_version = meta.version + 1;
  let new_meta = body_meta(
    ValkeyType::List,
    new_version,
    LIST_ENC_CHUNKED,
    2,
    vec![0, 4, 2, 0],
  );
  let key = meta_key(
    fixture.org_id,
    PhysDb::identity(fixture.db_id.get()),
    b"list",
  );
  let payload = encode_i64(0);
  let new_dir = sub_key(
    fixture.org_id,
    PhysDb::identity(fixture.db_id.get()),
    new_version,
    SubTag::ListDir,
    &payload,
  );
  let new_data = data_key(new_version, &payload);
  let chunk = list_chunk(&[b"n1", b"n2"]);
  let mutation_li = [
    put_with_old(&key, &new_meta, &meta_raw),
    put(&new_dir, b"\0\0\0\x02"),
    put(&new_data, &chunk),
  ];
  let mut encoder = encoder();
  let frame = encoder
    .encode_batch(&batch_at(&mutation_li, ts))
    .expect("publish batch")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"list"]),
      cmd(&[b"RPUSH", b"list", b"n1", b"n2"]),
    ],
    "the stale old-version seed must not emit a second chunk push"
  );
  drop(cursor);
}

#[test]
fn oversized_snapshot_seed_keeps_a_complete_baseline() {
  let fixture = fixture();
  let mut state = 0x1234_5678_9ABC_DEF0_u64;
  let mut huge = Vec::with_capacity(9 * 1024 * 1024);
  while huge.len() < 9 * 1024 * 1024 {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    huge.push((state & 0xFF) as u8);
  }
  block_on(fixture.queue.rpush(b"huge", &[huge])).expect("huge list");
  let (meta, _) = meta_of(&fixture, b"huge");
  let ts = current_snapshot_ts(&fixture);
  let mut cursor = open_snapshot_cursor(&fixture, 8, ts);
  drain_cursor(&mut cursor);
  let payload = encode_i64(0);
  let data = data_key(meta.version, &payload);
  let replacement = list_chunk(&[b"y"]);
  let mutation_li = [put(&data, &replacement)];
  let mut encoder = encoder();
  let frame = encoder
    .encode_batch(&batch_at(&mutation_li, ts))
    .expect("oversized baseline must remain projectable")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"DEL", b"huge"]),
      cmd(&[b"RPUSH", b"huge", b"y"]),
    ]
  );
  drop(cursor);
}

#[test]
fn snapshot_seed_transfer_incrementally_across_cursor_page() {
  let fixture = fixture();
  seed_list(&fixture, b"a", 8);
  seed_list(&fixture, b"b", 8);
  let ts = current_snapshot_ts(&fixture);
  let mut cursor = open_snapshot_cursor(&fixture, 1, ts);
  let first = block_on(cursor.next_entry())
    .expect("first snapshot entry")
    .expect("first entry present");
  let first_key = first.key.clone();
  let (first_meta, _) = meta_of(&fixture, &first_key);
  let payload = encode_i64(1);
  let first_data = data_key(first_meta.version, &payload);
  let mut encoder = encoder();
  let frame = encoder
    .encode_batch(&batch_at(
      &[put(
        &first_data,
        &list_chunk(&[b"s4", b"s5", b"s6", b"s7", b"t1"]),
      )],
      ts,
    ))
    .expect("first edit")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"RPUSH", first_key.as_slice(), b"t1"]),
    ]
  );
  let second = block_on(cursor.next_entry())
    .expect("second snapshot entry")
    .expect("second entry present");
  let second_key = second.key.clone();
  let (second_meta, _) = meta_of(&fixture, &second_key);
  let second_data = data_key(second_meta.version, &payload);
  let frame = encoder
    .encode_batch(&batch_at(
      &[put(
        &second_data,
        &list_chunk(&[b"s4", b"s5", b"s6", b"s7", b"t2"]),
      )],
      ts,
    ))
    .expect("second edit")
    .expect("frame");
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"RPUSH", second_key.as_slice(), b"t2"])]
  );
  assert!(encoder.tracked_list_byte_cnt() >= 18);
  drop(cursor);
}

#[test]
fn json_snapshot_baseline_projects_first_in_place_member_edit() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let fixture = fixture();
    let pad = "p".repeat(70_000);
    let old_text = format!(r#"{{"a":1,"b":2,"pad":"{pad}"}}"#);
    let old_doc = JsonbDoc::from_json_str(&old_text).expect("old json");
    block_on(fixture.store.set_json_raw(b"doc", old_doc.as_bytes(), 0)).expect("seed json");
    let ts = match block_on(fixture.store.snapshot_view()).expect("snapshot view") {
      View::Snapshot { ts, .. } => ts,
      View::Txn(_) => panic!("standalone snapshot expected"),
    };
    let mut cursor =
      StoreSnapshotCursor::open_at(Rc::clone(&fixture.store), Rc::clone(&fixture.queue), 8, ts)
        .expect("snapshot cursor");
    let mut entry_cnt = 0_usize;
    while cursor.next_entry().await.expect("snapshot entry").is_some() {
      entry_cnt += 1;
    }
    assert_eq!(entry_cnt, 1, "snapshot must emit the JSON document");
    drop(cursor);

    let (old_meta, _) = meta_of(&fixture, b"doc");
    let new_text = format!(r#"{{"a":1,"b":3,"pad":"{pad}"}}"#);
    let new_doc = JsonbDoc::from_json_str(&new_text).expect("new json");
    let new_meta = encode_meta(&ValkeyMeta {
      kind: ValkeyType::Json,
      version: old_meta.version,
      expire_at_ms: old_meta.expire_at_ms,
      encoding: JSON_ENC_CHUNKED,
      len_mode: 0,
      exact_len: i64::try_from(new_doc.as_bytes().len()).expect("json len"),
      ext_header: JsonLayout::Object { member_cnt: 3 }.ext_header(),
    })
    .expect("new meta");
    let meta_row_key = meta_key_of(b"doc");
    let member_key = json_member_key(old_meta.version, "b");
    let member_value = json_payload("3");
    let mutation_li = [
      put(&meta_row_key, &new_meta),
      put(&member_key, &member_value),
    ];
    let logical = LogicalBatch {
      engine: EngineKind::Valkey,
      resolved_ts: Tso::new(ts.saturating_add(10)),
      mutation_li: &mutation_li,
    };
    let mut encoder = ValkeyCdcEncoder::new(OutboundCfg::new(
      fixture.org_id,
      fixture.db_id,
      PhysDb::identity(fixture.db_id.get()),
      RespVersion::Resp2,
    ));
    let frame = encoder
      .encode_batch(&logical)
      .expect("cold-start edit projects")
      .expect("JSON frame");
    let command_li = decode_command_li(&frame.bytes);
    let json_cmd = command_li
      .iter()
      .find(|command| command.first().is_some_and(|name| name == b"JSON.SET"))
      .expect("JSON.SET command");
    assert_eq!(json_cmd[1], b"doc");
    assert_eq!(json_cmd[2], b"$");
    assert_eq!(json_cmd[3], new_doc.to_json_string().as_bytes());

    let replica_cluster = MockCluster::new();
    let mut replica = store_applier(&replica_cluster);
    for command in &command_li {
      replica
        .apply(ReplicaAction::Write(ReplicaWrite {
          arg_li: command.clone(),
          origin: CdcOrigin::Replica(source_tag()),
        }))
        .await
        .expect("apply replica command");
    }
    let loaded = replica
      .store()
      .json_load(b"doc")
      .await
      .expect("replica load")
      .expect("replica document");
    assert_eq!(loaded.to_json_string(), new_doc.to_json_string());
  });
}
