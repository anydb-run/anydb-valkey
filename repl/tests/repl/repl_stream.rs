use core::future::Future;

use anydb_base::{DatabaseId, EngineKind, KeyspaceId, OrgId, TimeoutBudget, Tso};
use anydb_engine_spi::{
  CdcOrigin, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi, ReplSourceSpi, ReplicaTag,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::{RespDecoder, RespFrame, RespVersion};
use anydb_valkey_repl::{
  OutboundCfg, ReplPos, ValkeyReplSink, ValkeyReplSource, pipeline_cfg, replay_key, source_tag,
};
use anydb_valkey_store::{
  PhysDb, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType, encode_meta, meta_key,
  sub_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

fn block_on<F: Future>(fut: F) -> F::Output {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn applier() -> ValkeyReplSource<MockTiKvClient> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("mock keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  let store =
    ValkeyStore::new(client, keyspace, OrgId::new(1), DatabaseId::new(2)).expect("mock store");
  ValkeyReplSource::new(store, ReplPos::default())
}

fn batch<'a>(mutation_li: &'a [LogicalMutation<'a>]) -> LogicalBatch<'a> {
  LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts: Tso::new(9),
    mutation_li,
  }
}

#[test]
fn source_advances_checkpoint_from_resolved_ts() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut applier = applier();
  let result = block_on(applier.apply_batch(&batch(&[]), &abort)).unwrap();
  assert_eq!(result.offset, 9);
  assert_eq!(applier.checkpoint().offset, 9);
  assert_eq!(applier.txn_source_tag(), source_tag());
}

fn sink() -> ValkeyReplSink {
  ValkeyReplSink::new(OutboundCfg::new(
    OrgId::new(1),
    DatabaseId::new(2),
    PhysDb::identity(2),
    RespVersion::Resp2,
  ))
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
  .unwrap()
}

#[test]
fn sink_projects_metadata_rows_through_the_cdc_encoder() {
  let source = AbortSource::new();
  let abort = source.token();
  let key = meta_key(OrgId::new(1), PhysDb::identity(2), b"user:1");
  let value = string_meta(5, b"value");
  let mutation_li = [LogicalMutation {
    key: &key,
    change: MutationChange::Put(&value),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }];
  let mut sink = sink();
  let frame = block_on(sink.encode_batch(&batch(&mutation_li), TimeoutBudget::empty(), &abort))
    .unwrap()
    .unwrap();
  assert_eq!(frame.mutation_cnt, 2);
  let mut decoder = RespDecoder::new(&frame.bytes);
  let select = decoder.next_frame().unwrap().unwrap();
  assert_eq!(
    select,
    RespFrame::Array(Some(vec![
      RespFrame::Bulk(Some(b"SELECT")),
      RespFrame::Bulk(Some(b"2")),
    ]))
  );
  let del = decoder.next_frame().unwrap().unwrap();
  assert_eq!(
    del,
    RespFrame::Array(Some(vec![
      RespFrame::Bulk(Some(b"DEL")),
      RespFrame::Bulk(Some(b"user:1")),
    ]))
  );
  let set = decoder.next_frame().unwrap().unwrap();
  assert_eq!(
    set,
    RespFrame::Array(Some(vec![
      RespFrame::Bulk(Some(b"SET")),
      RespFrame::Bulk(Some(b"user:1")),
      RespFrame::Bulk(Some(b"value")),
    ]))
  );
  assert!(sink.offset() > 0);
}

#[test]
fn empty_batch_emits_no_frame() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut sink = sink();
  assert!(
    block_on(sink.encode_batch(&batch(&[]), TimeoutBudget::empty(), &abort,))
      .unwrap()
      .is_none()
  );
}

fn put<'a>(key: &'a [u8], value: &'a [u8]) -> LogicalMutation<'a> {
  LogicalMutation {
    key,
    change: MutationChange::Put(value),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Local,
  }
}

fn tagged_meta<'a>(key: &'a [u8], value: &'a [u8], tag: ReplicaTag) -> LogicalMutation<'a> {
  LogicalMutation {
    key,
    change: MutationChange::Put(value),
    old_value: None,
    start_ts: Tso::new(1),
    commit_ts: Tso::new(2),
    origin: CdcOrigin::Replica(tag),
  }
}

#[test]
fn source_rejects_an_untagged_local_batch() {
  let source = AbortSource::new();
  let key = meta_key(OrgId::new(1), PhysDb::identity(2), b"user:1");
  let value = string_meta(5, b"value");
  let mutation_li = [LogicalMutation {
    origin: CdcOrigin::Local,
    ..tagged_meta(&key, &value, source_tag())
  }];
  let mut applier = applier();
  assert!(
    block_on(applier.apply_batch(&batch(&mutation_li), &source.token())).is_err(),
    "an inbound batch without the replica tag must not be applied"
  );
}

#[test]
fn source_rejects_a_foreign_replica_tag_and_accepts_its_own() {
  let source = AbortSource::new();
  let key = meta_key(OrgId::new(1), PhysDb::identity(2), b"user:1");
  let value = string_meta(5, b"value");
  let foreign = ReplicaTag::new(source_tag().get() % 15 + 1).unwrap();
  let mutation_li = [tagged_meta(&key, &value, foreign)];
  let mut applier = applier();
  assert!(block_on(applier.apply_batch(&batch(&mutation_li), &source.token())).is_err());

  let mutation_li = [tagged_meta(&key, &value, source_tag())];
  let checkpoint = block_on(applier.apply_batch(&batch(&mutation_li), &source.token())).unwrap();
  assert_eq!(checkpoint.offset, 9);
}

#[test]
fn sink_drops_replica_origin_mutations() {
  let source = AbortSource::new();
  let abort = source.token();
  let local_key = meta_key(OrgId::new(1), PhysDb::identity(2), b"local:1");
  let local_value = string_meta(5, b"v");
  let replica_key = meta_key(OrgId::new(1), PhysDb::identity(2), b"replica:1");
  let replica_value = string_meta(6, b"v");
  let replica_row = LogicalMutation {
    origin: CdcOrigin::Replica(source_tag()),
    ..put(&replica_key, &replica_value)
  };
  let mutation_li = [put(&local_key, &local_value), replica_row];
  let mut sink = sink();
  let frame = block_on(sink.encode_batch(&batch(&mutation_li), TimeoutBudget::empty(), &abort))
    .unwrap()
    .unwrap();
  assert_eq!(frame.mutation_cnt, 2);
  let mut decoder = RespDecoder::new(&frame.bytes);
  decoder.next_frame().unwrap().unwrap();
  let decoded = decoder.next_frame().unwrap().unwrap();
  assert_eq!(
    decoded,
    RespFrame::Array(Some(vec![
      RespFrame::Bulk(Some(b"DEL")),
      RespFrame::Bulk(Some(b"local:1")),
    ]))
  );

  let mutation_li = [LogicalMutation {
    origin: CdcOrigin::Replica(source_tag()),
    ..put(&replica_key, &replica_value)
  }];
  assert!(
    block_on(sink.encode_batch(&batch(&mutation_li), TimeoutBudget::empty(), &abort))
      .unwrap()
      .is_none()
  );
}

#[test]
fn replay_keys_and_cdc_config_are_valkey_scoped() {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(6).unwrap(), "valkey");
  let pos = ReplPos::new([b'a'; 40], 12);
  let key = replay_key(&keyspace, OrgId::new(1), PhysDb::identity(2), pos);
  let mut payload = Vec::new();
  payload.extend_from_slice(&[b'a'; 40]);
  payload.extend_from_slice(&12_u64.to_be_bytes());
  let logical = sub_key(
    OrgId::new(1),
    PhysDb::identity(2),
    0,
    SubTag::Group,
    &payload,
  );
  assert_eq!(key, keyspace.pack(&logical));
  assert_eq!(pipeline_cfg(Tso::ZERO).engine(), Some(EngineKind::Valkey));
  assert!(ReplPos::parse(b"short", 0).is_err());
}
