//! Outbound CDC projection of segmented stream XADD, XDEL and range trim.

use anydb_base::{DatabaseId, EngineKind, OrgId, Tso};
use anydb_engine_spi::{CdcOrigin, LogicalBatch, LogicalMutation, MutationChange};
use anydb_kv::{CdcClient, CdcOp};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::{
  AddId, IdBound, QueueCfg, StreamId as QueueStreamId, TrimBy, TrimCfg, ValkeyQueue, XAddCfg,
};
use anydb_valkey_repl::{
  OutboundCfg, ReplPos, ReplicaAction, ReplicaApply, ReplicaWrite, ValkeyCdcEncoder,
  ValkeyStoreApply, source_tag,
};
use anydb_valkey_store::{
  PhysDb, STREAM_SEGMENT_TAG, SubTag, ValkeyKeyspace, ValkeyStore, ValkeyType, decode_meta,
  meta_key, parse_version_key, version_end, version_start,
};
use hio::MockRuntime;

use crate::support::decode_command_li;

fn org() -> OrgId {
  OrgId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

fn queue(cluster: &MockCluster, keyspace: &ValkeyKeyspace) -> ValkeyQueue<MockTiKvClient> {
  let client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  ValkeyQueue::new(client, keyspace.clone(), org(), db(), QueueCfg::default()).unwrap()
}

async fn add_one(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], idx: u64) {
  queue
    .xadd(
      key,
      AddId::Explicit(QueueStreamId::new(idx, 0)),
      &[b"f".to_vec(), b"v".to_vec()],
      &XAddCfg::default(),
    )
    .await
    .unwrap();
}

async fn seed_async(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], cnt: u64) {
  for idx in 1..=cnt {
    add_one(queue, key, idx).await;
  }
}

fn applier_from_cluster(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
) -> ValkeyStoreApply<MockTiKvClient> {
  let store_client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  let queue_client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  let store = ValkeyStore::new(store_client, keyspace.clone(), org(), db()).unwrap();
  let queue = ValkeyQueue::new(
    queue_client,
    keyspace.clone(),
    org(),
    db(),
    QueueCfg::default(),
  )
  .unwrap();
  ValkeyStoreApply::new(store, queue, ReplPos::default()).unwrap()
}

async fn apply_command(replica: &mut ValkeyStoreApply<MockTiKvClient>, command: Vec<Vec<u8>>) {
  let write = ReplicaWrite {
    arg_li: command,
    origin: CdcOrigin::Replica(source_tag()),
  };
  replica.apply(ReplicaAction::Write(write)).await.unwrap();
}

fn segment_descriptor_cnt(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> usize {
  let meta_physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw_meta = cluster
    .get_value(&meta_physical, cluster.tso_one())
    .unwrap();
  let meta = decode_meta(&raw_meta).unwrap();
  let begin = keyspace.pack(&version_start(org(), phys(), meta.version));
  let end = keyspace.pack(&version_end(org(), phys(), meta.version));
  let prefix_len = keyspace.pack(b"").len();
  cluster
    .scan_range(&begin, &end, cluster.tso_one(), 256)
    .into_iter()
    .filter(|(raw_key, _)| {
      let Some(key) = raw_key.get(prefix_len..) else {
        return false;
      };
      let Some(parsed) = parse_version_key(key) else {
        return false;
      };
      parsed.sub_tag == SubTag::Group && parsed.payload.first() == Some(&STREAM_SEGMENT_TAG)
    })
    .count()
}

async fn stream_trim_case() {
  let source_cluster = MockCluster::new();
  let codec = source_cluster.codec("anydb").unwrap();
  let source_keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let source_queue = queue(&source_cluster, &source_keyspace);
  let replica_cluster = MockCluster::new();
  let replica_codec = replica_cluster.codec("anydb").unwrap();
  let replica_keyspace = ValkeyKeyspace::new(replica_codec.id(), replica_codec.name());
  let mut replica = applier_from_cluster(&replica_cluster, &replica_keyspace);
  seed_async(&source_queue, b"s", 1_024).await;
  seed_async(replica.queue(), b"s", 1_024).await;

  let checkpoint = source_cluster.tso_one();
  let mut cdc = CdcClient::subscribe(
    source_cluster.clone(),
    codec.clone(),
    checkpoint,
    false,
    true,
  );
  let mut encoder =
    ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));

  for idx in 1_025..=2_048_u64 {
    add_one(&source_queue, b"s", idx).await;
  }
  source_queue
    .xdel(
      b"s",
      &[
        QueueStreamId::new(1, 0),
        QueueStreamId::new(1_024, 0),
        QueueStreamId::new(1_025, 0),
        QueueStreamId::new(1_800, 0),
        QueueStreamId::new(2_048, 0),
      ],
    )
    .await
    .unwrap();
  let removed = source_queue
    .xtrim(
      b"s",
      &TrimCfg {
        by: TrimBy::MinId(QueueStreamId::new(1_050, 0)),
        approx: false,
        limit: None,
      },
    )
    .await
    .unwrap();
  assert_eq!(removed, 1_046);

  let mut xtrim_cnt = 0_usize;
  let mut xdel_cnt = 0_usize;
  for _ in 0..64 {
    let batch = cdc.poll().await.unwrap();
    if batch.event_li.is_empty() {
      break;
    }
    let mutation_li: Vec<LogicalMutation<'_>> = batch
      .event_li
      .iter()
      .map(|event| LogicalMutation {
        key: &event.key,
        change: match event.op {
          CdcOp::Delete => MutationChange::Delete,
          CdcOp::Insert | CdcOp::Update => MutationChange::Put(&event.value),
        },
        old_value: event.old_value.as_deref(),
        start_ts: Tso::new(event.start_ts),
        commit_ts: Tso::new(event.commit_ts),
        origin: CdcOrigin::Local,
      })
      .collect();
    let logical_batch = LogicalBatch {
      engine: EngineKind::Valkey,
      resolved_ts: Tso::new(batch.resolved_ts),
      mutation_li: &mutation_li,
    };
    let Some(frame) = encoder.encode_batch(&logical_batch).unwrap() else {
      continue;
    };
    for command in decode_command_li(&frame.bytes) {
      let name = command.first().map(Vec::as_slice).unwrap_or(&[]);
      if name.eq_ignore_ascii_case(b"XTRIM") {
        xtrim_cnt = xtrim_cnt.saturating_add(1);
      }
      if name.eq_ignore_ascii_case(b"XDEL") {
        xdel_cnt = xdel_cnt.saturating_add(1);
      }
      apply_command(&mut replica, command).await;
    }
  }
  assert!(xtrim_cnt >= 1, "range trim never emitted XTRIM");
  assert!(xdel_cnt >= 5, "XDEL rows were not projected");
  assert!(xdel_cnt < 100, "range trim expanded into per-entry XDEL");

  let source_li = source_queue
    .xrange(b"s", IdBound::Minus, IdBound::Plus, None)
    .await
    .unwrap();
  let replica_li = replica
    .queue()
    .xrange(b"s", IdBound::Minus, IdBound::Plus, None)
    .await
    .unwrap();
  let source_id_li: Vec<QueueStreamId> = source_li.iter().map(|entry| entry.id).collect();
  let replica_id_li: Vec<QueueStreamId> = replica_li.iter().map(|entry| entry.id).collect();
  assert_eq!(source_li.len(), 997);
  assert_eq!(replica_id_li, source_id_li);
  assert_eq!(
    replica_li
      .iter()
      .map(|entry| entry.field_li.clone())
      .collect::<Vec<_>>(),
    source_li
      .iter()
      .map(|entry| entry.field_li.clone())
      .collect::<Vec<_>>()
  );
  assert_eq!(replica.queue().xlen(b"s").await.unwrap(), 997);
  let source_info = source_queue.xinfo_stream(b"s").await.unwrap();
  let replica_info = replica.queue().xinfo_stream(b"s").await.unwrap();
  assert_eq!(replica_info.len, source_info.len);
  assert_eq!(replica_info.last_id, source_info.last_id);
  assert_eq!(replica_info.max_deleted_id, source_info.max_deleted_id);
  assert_eq!(replica_info.entries_added, source_info.entries_added);
  assert_eq!(
    replica_info.first.map(|entry| entry.id),
    source_info.first.map(|entry| entry.id)
  );
  assert_eq!(
    replica_info.last.map(|entry| entry.id),
    source_info.last.map(|entry| entry.id)
  );
  assert_eq!(
    segment_descriptor_cnt(&source_cluster, &source_keyspace, b"s"),
    1
  );
  assert_eq!(
    segment_descriptor_cnt(&replica_cluster, &replica_keyspace, b"s"),
    1,
    "a retired segment descriptor must not remain on the replica"
  );
}

#[test]
fn stream_trim_projects_xdel_and_range_trim_to_the_replica() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(stream_trim_case());
}

async fn stream_xdel_retire_case() {
  let source_cluster = MockCluster::new();
  let codec = source_cluster.codec("anydb").unwrap();
  let source_keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let source_queue = queue(&source_cluster, &source_keyspace);
  let replica_cluster = MockCluster::new();
  let replica_codec = replica_cluster.codec("anydb").unwrap();
  let replica_keyspace = ValkeyKeyspace::new(replica_codec.id(), replica_codec.name());
  let mut replica = applier_from_cluster(&replica_cluster, &replica_keyspace);
  seed_async(&source_queue, b"s", 1_025).await;
  seed_async(replica.queue(), b"s", 1_025).await;

  let checkpoint = source_cluster.tso_one();
  let mut cdc = CdcClient::subscribe(
    source_cluster.clone(),
    codec.clone(),
    checkpoint,
    false,
    true,
  );
  let mut encoder =
    ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));
  let removed = source_queue
    .xdel(b"s", &[QueueStreamId::new(1_025, 0)])
    .await
    .unwrap();
  assert_eq!(removed, 1);
  let mut xdel_cnt = 0_usize;
  for _ in 0..16 {
    let batch = cdc.poll().await.unwrap();
    if batch.event_li.is_empty() {
      break;
    }
    let mutation_li: Vec<LogicalMutation<'_>> = batch
      .event_li
      .iter()
      .map(|event| LogicalMutation {
        key: &event.key,
        change: match event.op {
          CdcOp::Delete => MutationChange::Delete,
          CdcOp::Insert | CdcOp::Update => MutationChange::Put(&event.value),
        },
        old_value: event.old_value.as_deref(),
        start_ts: Tso::new(event.start_ts),
        commit_ts: Tso::new(event.commit_ts),
        origin: CdcOrigin::Local,
      })
      .collect();
    let logical_batch = LogicalBatch {
      engine: EngineKind::Valkey,
      resolved_ts: Tso::new(batch.resolved_ts),
      mutation_li: &mutation_li,
    };
    let Some(frame) = encoder.encode_batch(&logical_batch).unwrap() else {
      continue;
    };
    for command in decode_command_li(&frame.bytes) {
      let name = command.first().map(Vec::as_slice).unwrap_or(&[]);
      if name.eq_ignore_ascii_case(b"XDEL") {
        xdel_cnt = xdel_cnt.saturating_add(1);
      }
      apply_command(&mut replica, command).await;
    }
  }
  assert!(xdel_cnt >= 1, "emptying segment XDEL was not projected");
  let source_li = source_queue
    .xrange(b"s", IdBound::Minus, IdBound::Plus, None)
    .await
    .unwrap();
  let replica_li = replica
    .queue()
    .xrange(b"s", IdBound::Minus, IdBound::Plus, None)
    .await
    .unwrap();
  assert_eq!(source_li.len(), 1_024);
  assert_eq!(
    replica_li.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    source_li.iter().map(|entry| entry.id).collect::<Vec<_>>()
  );
}

#[test]
fn stream_xdel_that_retires_a_segment_projects_without_residue() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(stream_xdel_retire_case());
}

#[test]
fn descriptor_delete_before_entry_delete_still_projects_xdel() {
  use anydb_valkey_store::{SubTag, sub_key};

  use crate::support::{batch, body_meta, data_key, delete, encoder, meta_key_of, put};

  let main_version = 11_u64;
  let seg_version = 12_u64;
  let anchor = QueueStreamId::new(7, 0);
  let meta = meta_key_of(b"s");
  let meta_value = body_meta(ValkeyType::Stream, main_version, 1, 0, vec![0; 64]);
  let mut payload = Vec::with_capacity(17);
  payload.push(b'S');
  payload.extend_from_slice(&anchor.encode());
  let descriptor = sub_key(org(), phys(), main_version, SubTag::Group, &payload);
  let mut descriptor_value = Vec::with_capacity(32);
  descriptor_value.extend_from_slice(&seg_version.to_be_bytes());
  descriptor_value.extend_from_slice(&1_u64.to_be_bytes());
  descriptor_value.extend_from_slice(&anchor.ms.to_be_bytes());
  descriptor_value.extend_from_slice(&anchor.seq.to_be_bytes());
  let mut id_payload = Vec::with_capacity(16);
  id_payload.extend_from_slice(&anchor.ms.to_be_bytes());
  id_payload.extend_from_slice(&anchor.seq.to_be_bytes());
  let entry_key = data_key(seg_version, &id_payload);
  let descriptor_del = LogicalMutation {
    key: &descriptor,
    change: MutationChange::Delete,
    old_value: Some(&descriptor_value),
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  };
  let mutation_li = [put(&meta, &meta_value), descriptor_del, delete(&entry_key)];
  let mut enc = encoder();
  let frame = enc
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();
  let command_li = decode_command_li(&frame.bytes);
  assert!(
    command_li.iter().any(|command| {
      command
        .first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"XDEL"))
        && command.get(1).is_some_and(|key| key.as_slice() == b"s")
    }),
    "descriptor delete suppressed entry XDEL: {command_li:?}"
  );
}

#[test]
fn xtrim_commands_apply_exact_approximate_and_limit_boundaries() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let mut replica = applier_from_cluster(&cluster, &keyspace);
    for idx in 1..=10_u64 {
      add_one(replica.queue(), b"s", idx).await;
    }
    apply_command(
      &mut replica,
      vec![
        b"XTRIM".to_vec(),
        b"s".to_vec(),
        b"MAXLEN".to_vec(),
        b"=".to_vec(),
        b"4".to_vec(),
      ],
    )
    .await;
    assert_eq!(replica.queue().xlen(b"s").await.unwrap(), 4);
    apply_command(
      &mut replica,
      vec![
        b"XTRIM".to_vec(),
        b"s".to_vec(),
        b"MAXLEN".to_vec(),
        b"~".to_vec(),
        b"2".to_vec(),
        b"LIMIT".to_vec(),
        b"1".to_vec(),
      ],
    )
    .await;
    assert_eq!(replica.queue().xlen(b"s").await.unwrap(), 3);
    apply_command(
      &mut replica,
      vec![
        b"XTRIM".to_vec(),
        b"s".to_vec(),
        b"MINID".to_vec(),
        b"~".to_vec(),
        b"9-0".to_vec(),
        b"LIMIT".to_vec(),
        b"1".to_vec(),
      ],
    )
    .await;
    let id_li: Vec<QueueStreamId> = replica
      .queue()
      .xrange(b"s", IdBound::Minus, IdBound::Plus, None)
      .await
      .unwrap()
      .into_iter()
      .map(|entry| entry.id)
      .collect();
    assert_eq!(
      id_li,
      vec![QueueStreamId::new(9, 0), QueueStreamId::new(10, 0)]
    );
    for idx in 11..=20_u64 {
      add_one(replica.queue(), b"s", idx).await;
    }
    apply_command(
      &mut replica,
      vec![
        b"XTRIM".to_vec(),
        b"s".to_vec(),
        b"MAXLEN".to_vec(),
        b"~".to_vec(),
        b"0".to_vec(),
        b"LIMIT".to_vec(),
        b"0".to_vec(),
      ],
    )
    .await;
    assert_eq!(replica.queue().xlen(b"s").await.unwrap(), 0);
    let write = ReplicaWrite {
      arg_li: vec![
        b"XTRIM".to_vec(),
        b"s".to_vec(),
        b"MAXLEN".to_vec(),
        b"2".to_vec(),
        b"LIMIT".to_vec(),
        b"1".to_vec(),
      ],
      origin: CdcOrigin::Replica(source_tag()),
    };
    assert!(replica.apply(ReplicaAction::Write(write)).await.is_err());
  });
}
