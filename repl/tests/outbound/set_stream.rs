//! Outbound CDC projection of streamed Set algebra stores.

use anydb_base::{EngineKind, Tso};
use anydb_engine_spi::{CdcOrigin, LogicalBatch, LogicalMutation, MutationChange};
use anydb_kv::{CdcClient, CdcOp};
use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{
  OutboundCfg, ReplicaAction, ReplicaApply, ReplicaWrite, ValkeyCdcEncoder, source_tag,
};
use anydb_valkey_store::{ValkeyKeyspace, decode_meta, meta_key, parse_version_key};
use hio::MockRuntime;

use crate::support::{db, decode_command_li, org, phys, source_store, store_applier};

fn member_li(prefix: &str, cnt: usize, byte_len: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| {
      let mut member = format!("{prefix}{idx:05}").into_bytes();
      member.resize(byte_len, b'x');
      member
    })
    .collect()
}

fn sorted(mut member_li: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
  member_li.sort();
  member_li
}

async fn project_case(dst_eq_src: bool) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store = source_store(&cluster, &keyspace);
  let a_li = member_li("a", 1_200, 12);
  let b_li = member_li("b", 1_500, 12);
  store.sadd(b"a", &a_li).await.unwrap();
  store.sadd(b"b", &b_li).await.unwrap();
  if dst_eq_src {
    store.sadd(b"dst", &a_li).await.unwrap();
  } else {
    store.sadd(b"dst", &[b"stale".to_vec()]).await.unwrap();
  }
  let checkpoint = cluster.tso_one();
  let mut cdc = CdcClient::subscribe(
    cluster.clone(),
    keyspace.codec().clone(),
    checkpoint,
    false,
    true,
  );
  let key_li = if dst_eq_src {
    vec![b"dst".to_vec(), b"b".to_vec()]
  } else {
    vec![b"a".to_vec(), b"b".to_vec()]
  };
  let cnt = store.sunionstore(b"dst", &key_li).await.unwrap();
  assert_eq!(cnt, 2_700);

  let batch = cdc.poll().await.unwrap();
  assert!(!batch.event_li.is_empty());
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
  let mut encoder =
    ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));
  let frame = encoder.encode_batch(&logical_batch).unwrap().unwrap();
  let command_li = decode_command_li(&frame.bytes);
  let mut saw_del = false;
  let mut projected_member_li = Vec::new();
  for command in &command_li {
    let name: &[u8] = match command.first() {
      Some(value) => value.as_slice(),
      None => &[],
    };
    let key: &[u8] = match command.get(1) {
      Some(value) => value.as_slice(),
      None => &[],
    };
    if name.eq_ignore_ascii_case(b"SELECT") {
      continue;
    }
    assert_eq!(key, b"dst", "projected command touched another key");
    if name.eq_ignore_ascii_case(b"DEL") {
      assert_eq!(command.len(), 2);
      saw_del = true;
      projected_member_li.clear();
      continue;
    }
    assert!(name.eq_ignore_ascii_case(b"SADD"));
    assert_eq!(command.len(), 3);
    match command.get(2) {
      Some(member) => projected_member_li.push(member.clone()),
      None => panic!("SADD frame has no member"),
    }
  }
  assert!(saw_del, "replacing a live target must emit DEL first");
  let mut expected = a_li;
  expected.extend(b_li);
  let expected = sorted(expected);
  assert_eq!(sorted(projected_member_li.clone()), expected);

  let replica_cluster = MockCluster::new();
  let mut replica = store_applier(&replica_cluster);
  replica
    .store()
    .sadd(b"dst", &[b"stale".to_vec()])
    .await
    .unwrap();
  let del = ReplicaAction::Write(ReplicaWrite {
    arg_li: vec![b"DEL".to_vec(), b"dst".to_vec()],
    origin: CdcOrigin::Replica(source_tag()),
  });
  replica.apply(del).await.unwrap();
  let mut add_arg_li = vec![b"SADD".to_vec(), b"dst".to_vec()];
  add_arg_li.extend(projected_member_li);
  let add = ReplicaAction::Write(ReplicaWrite {
    arg_li: add_arg_li,
    origin: CdcOrigin::Replica(source_tag()),
  });
  replica.apply(add).await.unwrap();
  let got = sorted(replica.store().smembers(b"dst").await.unwrap());
  assert_eq!(got, expected);
  let replica_codec = replica_cluster.codec("anydb").unwrap();
  let replica_keyspace = ValkeyKeyspace::new(replica_codec.id(), replica_codec.name());
  let meta_physical = replica_keyspace.pack(&meta_key(org(), phys(), b"dst"));
  let meta_raw = replica_cluster
    .get_value(&meta_physical, replica_cluster.tso_one())
    .unwrap();
  let live_meta = decode_meta(&meta_raw).unwrap();
  let mut version_row_cnt = 0_usize;
  for physical in replica_cluster.key_li() {
    let logical = replica_keyspace.strip(&physical).unwrap();
    if let Some(version_key) = parse_version_key(logical) {
      assert_eq!(
        version_key.version, live_meta.version,
        "orphan sub-row from a stale set version"
      );
      version_row_cnt = version_row_cnt.saturating_add(1);
    }
  }
  assert!(version_row_cnt > 0, "replica set rows were not external");
}

#[test]
fn streamed_store_projection_replaces_existing_target() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(project_case(false));
}

#[test]
fn streamed_store_projection_supports_destination_as_source() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(project_case(true));
}
