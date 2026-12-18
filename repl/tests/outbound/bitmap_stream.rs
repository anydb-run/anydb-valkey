//! Outbound CDC replay of streamed bitmap results.

use anydb_base::{EngineKind, Tso};
use anydb_engine_spi::{CdcOrigin, LogicalBatch, LogicalMutation, MutationChange};
use anydb_kv::{CdcClient, CdcOp};
use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{
  OutboundCfg, ReplicaAction, ReplicaApply, ReplicaWrite, ValkeyCdcEncoder, source_tag,
};
use anydb_valkey_store::{
  BitOp, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, decode_meta, meta_key,
};
use hio::MockRuntime;

use crate::support::{db, decode_command_li, org, phys, source_store, store_applier};

/// Builds a sparse bitmap whose selected chunks hold `fill`.
fn bitmap_value(total_len: usize, chunk_fill_li: &[(usize, u8)]) -> Vec<u8> {
  let mut value = vec![0_u8; total_len];
  for &(chunk_idx, fill) in chunk_fill_li {
    let start = chunk_idx * STRING_CHUNK_BYTES;
    if start >= total_len {
      continue;
    }
    let end = (start + STRING_CHUNK_BYTES).min(total_len);
    value[start..end].fill(fill);
  }
  value
}

/// Runs one `BITOP`, projects its CDC batch through the real encoder and
/// replays every command through the real replica store applier.
async fn replay_case(total_len: usize, chunk_fill_li: &[(usize, u8)], dst_existing: bool) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store = source_store(&cluster, &keyspace);
  let source = bitmap_value(total_len, chunk_fill_li);
  store.set(b"a", &source, SetCfg::default()).await.unwrap();
  if dst_existing {
    store
      .set(b"dst", b"stale", SetCfg::default())
      .await
      .unwrap();
  }
  let checkpoint = cluster.tso_one();
  let mut cdc = CdcClient::subscribe(
    cluster.clone(),
    keyspace.codec().clone(),
    checkpoint,
    false,
    true,
  );
  let len = store
    .bit_op(BitOp::Or, b"dst", &[b"a".to_vec()])
    .await
    .unwrap();
  assert_eq!(len as usize, total_len);
  let expected = store.get(b"dst").await.unwrap().unwrap();
  assert_eq!(expected.len(), total_len);
  let meta_logical = meta_key(org(), phys(), b"dst");
  let meta_raw = cluster
    .get_value(&keyspace.pack(&meta_logical), cluster.tso_one())
    .unwrap();
  let live_meta = decode_meta(&meta_raw).unwrap();
  let exact_len = usize::try_from(live_meta.exact_len).unwrap();
  assert_eq!(exact_len, total_len);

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
  assert!(
    command_li.iter().any(|command| {
      command
        .first()
        .is_some_and(|name| name.eq_ignore_ascii_case(b"SETRANGE"))
    }),
    "projected stream carried no SETRANGE command"
  );

  let replica_cluster = MockCluster::new();
  let mut replica = store_applier(&replica_cluster);
  if dst_existing {
    replica
      .store()
      .set(b"dst", b"stale", SetCfg::default())
      .await
      .unwrap();
  }
  for command in command_li {
    replica
      .apply(ReplicaAction::Write(ReplicaWrite {
        arg_li: command,
        origin: CdcOrigin::Replica(source_tag()),
      }))
      .await
      .unwrap();
  }
  let replayed = replica.store().get(b"dst").await.unwrap();
  assert_eq!(replayed, Some(expected), "replayed bitmap bytes differ");
  assert_eq!(
    replayed.map_or(0, |value| value.len()),
    exact_len,
    "replayed bitmap length differs from exact_len"
  );
}

#[test]
fn streamed_bitmap_tail_zero_replay_matches_exact_len() {
  let runtime = MockRuntime::new().expect("mock runtime");
  let total_len = 6 * STRING_CHUNK_BYTES + 23;
  runtime.block_on(replay_case(total_len, &[(0, 0x0F), (1, 0xF0)], true));
}

#[test]
fn streamed_bitmap_all_zero_replay_creates_absent_key() {
  let runtime = MockRuntime::new().expect("mock runtime");
  let total_len = 5 * STRING_CHUNK_BYTES + 23;
  runtime.block_on(replay_case(total_len, &[], false));
}

#[test]
fn streamed_bitmap_all_zero_replay_replaces_existing_key() {
  let runtime = MockRuntime::new().expect("mock runtime");
  let total_len = 5 * STRING_CHUNK_BYTES + 23;
  runtime.block_on(replay_case(total_len, &[], true));
}

#[test]
fn streamed_bitmap_multi_flush_replay_matches_exact_len() {
  let runtime = MockRuntime::new().expect("mock runtime");
  let total_len = 20 * STRING_CHUNK_BYTES + 97;
  let chunk_fill_li: Vec<(usize, u8)> = (0..21_usize)
    .map(|idx| (idx, u8::try_from(idx).expect("chunk index fits u8") | 0x01))
    .collect();
  runtime.block_on(replay_case(total_len, &chunk_fill_li, true));
}
