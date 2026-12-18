//! Joint CDC pipeline and outbound projection of transactions larger than
//! `batch_max`.

use anydb_base::{EngineKind, JsonbDoc, Tso};
use anydb_cdc::{CdcChange, CdcPipeline, PipelineCfg};
use anydb_engine_spi::CdcOrigin;
use anydb_kv_mock::MockCluster;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::encode_i64;
use anydb_valkey_repl::{
  OutboundPlane, ReplScope, ReplicaAction, ReplicaApply, ReplicaWrite, source_tag,
};
use anydb_valkey_store::{
  BitOp, STRING_CHUNK_BYTES, SetCfg, SubTag, ValkeyKeyspace, ValkeyType, parse_version_key,
};
use hio::MockRuntime;

use crate::support::{
  body_meta, data_key, db, decode_command_li, external_meta, json_chunk_key, json_member_key,
  json_object_meta, json_payload, list_chunk, meta_key_of, org, phys, source_store, store_applier,
  string_meta,
};

fn new_plane() -> (OutboundPlane, ReplScope) {
  let scope = ReplScope::new(org(), db());
  let mut plane = OutboundPlane::new();
  plane
    .ensure(scope, phys(), RespVersion::Resp2)
    .expect("outbound stream");
  (plane, scope)
}

fn command_li_of(plane: &OutboundPlane, scope: ReplScope) -> Vec<Vec<Vec<u8>>> {
  decode_command_li(&plane.slice_from(scope, 0).expect("backlog"))
}

async fn assert_replayed(command_li: &[Vec<Vec<u8>>], key: &[u8], expected: &[u8]) {
  let replica_cluster = MockCluster::new();
  let mut replica = store_applier(&replica_cluster);
  for command in command_li {
    replica
      .apply(ReplicaAction::Write(ReplicaWrite {
        arg_li: command.clone(),
        origin: CdcOrigin::Replica(source_tag()),
      }))
      .await
      .expect("apply replica command");
  }
  let replayed = replica.store().get(key).await.expect("replica get");
  assert_eq!(
    replayed.as_deref(),
    Some(expected),
    "replayed value differs"
  );
}

fn cmd_cnt(command_li: &[Vec<Vec<u8>>], name: &[u8]) -> usize {
  command_li
    .iter()
    .filter(|command| {
      command
        .first()
        .is_some_and(|current| current.eq_ignore_ascii_case(name))
    })
    .count()
}

#[test]
fn pipeline_and_outbound_stream_chunked_string_transaction() {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let store = source_store(&cluster, &keyspace);
    let total_len = 7 * STRING_CHUNK_BYTES + 17;
    let value: Vec<u8> = (0..total_len)
      .map(|idx| u8::try_from(idx % 251).expect("byte"))
      .collect();
    let checkpoint = cluster.tso_one();
    store
      .set(b"blob", &value, SetCfg::default())
      .await
      .expect("set");
    hio::yield_now().await;
    let mut cfg = PipelineCfg::new(EngineKind::Valkey, Tso::new(checkpoint));
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(cluster.clone(), keyspace.codec().clone(), cfg);
    let (mut plane, scope) = new_plane();
    let mut slice_cnt = 0_usize;
    let mut chunk_change_cnt = 0_usize;
    let mut meta_slice = None;
    let mut chunk_slice = None;
    let mut commit_ts = None;
    loop {
      let batch = pipeline.poll().await.expect("poll");
      if batch.is_empty() {
        break;
      }
      let complete = batch.txn_complete();
      let resolved = batch.resolved_ts.get();
      let cts = match commit_ts {
        Some(value) => value,
        None => batch.change_li[0].commit_ts.get(),
      };
      commit_ts = Some(cts);
      let watermark_before = plane
        .resolved_ts(scope)
        .expect("registered outbound stream watermark");
      if !complete {
        assert!(resolved < cts);
        assert!(watermark_before.max(resolved) < cts);
        assert_eq!(plane.target_offset_for_ts(scope, cts), None);
      }
      for change in &batch.change_li {
        if change.key == meta_key_of(b"blob") {
          meta_slice = Some(slice_cnt);
        }
        if let Some(parsed) = parse_version_key(&change.key)
          && parsed.sub_tag == SubTag::Data
        {
          chunk_change_cnt += 1;
          chunk_slice = Some(slice_cnt);
        }
      }
      plane
        .append_batch_prog(resolved, &batch.change_li)
        .expect("project slice");
      if !complete {
        assert_eq!(
          plane.resolved_ts(scope),
          Some(watermark_before.max(resolved))
        );
        assert!(
          plane
            .resolved_ts(scope)
            .is_some_and(|current| current < cts)
        );
      }
      if complete {
        assert!(resolved >= cts);
        assert!(plane.target_offset_for_ts(scope, cts).is_some());
        assert_eq!(plane.resolved_ts(scope), Some(resolved));
      }
      slice_cnt += 1;
    }
    assert!(slice_cnt > 1, "transaction must span several slices");
    assert_ne!(meta_slice, chunk_slice);
    let command_li = command_li_of(&plane, scope);
    assert_eq!(cmd_cnt(&command_li, b"SETRANGE"), chunk_change_cnt);
    assert_replayed(&command_li, b"blob", &value).await;
  });
}

#[test]
fn pipeline_and_outbound_stream_bitmap_transaction() {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let store = source_store(&cluster, &keyspace);
    let source_len = 6 * STRING_CHUNK_BYTES + 23;
    let mut source = vec![0_u8; source_len];
    for chunk in 0..6_usize {
      let start = chunk * STRING_CHUNK_BYTES;
      let end = (start + STRING_CHUNK_BYTES).min(source_len);
      source[start..end].fill(u8::try_from(chunk + 1).expect("fill"));
    }
    store
      .set(b"src", &source, SetCfg::default())
      .await
      .expect("set");
    let checkpoint = cluster.tso_one();
    let mut cfg = PipelineCfg::new(EngineKind::Valkey, Tso::new(checkpoint));
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(cluster.clone(), keyspace.codec().clone(), cfg);
    let len = store
      .bit_op(BitOp::Or, b"dst", &[b"src".to_vec()])
      .await
      .expect("bitop");
    assert_eq!(len as usize, source_len);
    let expected = store.get(b"dst").await.expect("get").expect("value");
    let (mut plane, scope) = new_plane();
    let mut slice_cnt = 0_usize;
    let mut chunk_change_cnt = 0_usize;
    let mut meta_slice = None;
    let mut chunk_slice = None;
    loop {
      let batch = pipeline.poll().await.expect("poll");
      if batch.is_empty() {
        break;
      }
      for change in &batch.change_li {
        if change.key == meta_key_of(b"dst") {
          meta_slice = Some(slice_cnt);
        }
        if let Some(parsed) = parse_version_key(&change.key)
          && parsed.sub_tag == SubTag::Data
        {
          chunk_change_cnt += 1;
          chunk_slice = Some(slice_cnt);
        }
      }
      plane
        .append_batch_prog(batch.resolved_ts.get(), &batch.change_li)
        .expect("project slice");
      slice_cnt += 1;
    }
    assert!(slice_cnt > 1, "bitmap transaction must span several slices");
    assert_ne!(meta_slice, chunk_slice);
    let command_li = command_li_of(&plane, scope);
    let string_cmd_cnt = cmd_cnt(&command_li, b"SETRANGE") + cmd_cnt(&command_li, b"SET");
    assert_eq!(string_cmd_cnt, chunk_change_cnt);
    assert_replayed(&command_li, b"dst", &expected).await;
  });
}

fn chunked_string_slice_li(version: u64, commit_ts: u64) -> Vec<CdcChange> {
  let mut change_li = vec![CdcChange::put(
    meta_key_of(b"blob"),
    external_meta(ValkeyType::String, version),
    Tso::new(1),
    Tso::new(commit_ts),
  )];
  for idx in 0..7_u32 {
    let value = format!("v{idx}").into_bytes();
    change_li.push(CdcChange::put(
      json_chunk_key(version, idx),
      value,
      Tso::new(1),
      Tso::new(commit_ts),
    ));
  }
  change_li
}

fn expected_chunked_value(chunk_cnt: u32) -> Vec<u8> {
  let mut value = vec![0_u8; (chunk_cnt as usize - 1) * STRING_CHUNK_BYTES + 2];
  for idx in 0..chunk_cnt {
    let offset = idx as usize * STRING_CHUNK_BYTES;
    value[offset] = b'v';
    value[offset + 1] = b'0' + u8::try_from(idx).expect("chunk index");
  }
  value
}

#[test]
fn eight_change_transaction_slices_once_without_losing_or_duplicating_rows() {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let commit_ts = 40_u64;
    let change_li = chunked_string_slice_li(7, commit_ts);
    assert_eq!(change_li.len(), 8);
    let (mut plane, scope) = new_plane();
    let (mut clean, clean_scope) = new_plane();
    let slice_cnt = change_li.len() / 2;
    for slice_idx in 0..slice_cnt {
      let slice = &change_li[slice_idx * 2..slice_idx * 2 + 2];
      let final_slice = slice_idx + 1 == slice_cnt;
      let resolved = if final_slice { commit_ts } else { 0 };
      plane
        .append_batch_prog(resolved, slice)
        .expect("project slice");
      clean
        .append_batch_prog(resolved, slice)
        .expect("project clean slice");
      if !final_slice {
        assert_eq!(plane.resolved_ts(scope), Some(0));
        assert_eq!(plane.target_offset_for_ts(scope, commit_ts), None);
      }
      if slice_idx == 1 {
        // Simulate a reconnect from resume_ts 0 replaying the first two slices.
        let offset = plane.identity(scope).expect("identity").0;
        plane
          .append_batch_prog(0, &change_li[0..2])
          .expect("replay first slice");
        plane
          .append_batch_prog(0, &change_li[2..4])
          .expect("replay second slice");
        assert_eq!(plane.identity(scope).expect("identity").0, offset);
      }
    }
    assert_eq!(
      plane.slice_from(scope, 0),
      clean.slice_from(clean_scope, 0),
      "replayed prefix changed the projected stream"
    );
    assert_eq!(plane.resolved_ts(scope), Some(commit_ts));
    assert!(plane.target_offset_for_ts(scope, commit_ts).is_some());
    let command_li = command_li_of(&plane, scope);
    assert_eq!(cmd_cnt(&command_li, b"SETRANGE"), 7);
    assert_replayed(&command_li, b"blob", &expected_chunked_value(7)).await;
  });
}

#[test]
fn orphan_subrow_slice_waits_for_later_metadata_slice() {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let commit_ts = 50_u64;
    let version = 9;
    let meta = CdcChange::put(
      meta_key_of(b"blob"),
      external_meta(ValkeyType::String, version),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let chunk0 = CdcChange::put(
      json_chunk_key(version, 0),
      b"v0".to_vec(),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let chunk1 = CdcChange::put(
      json_chunk_key(version, 1),
      b"v1".to_vec(),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let (mut plane, scope) = new_plane();
    plane
      .append_batch_prog(0, &[chunk0])
      .expect("orphan slice is deferred");
    assert_eq!(plane.resolved_ts(scope), Some(0));
    plane
      .append_batch_prog(commit_ts, &[meta, chunk1])
      .expect("metadata slice resolves the pending row");
    assert_eq!(plane.resolved_ts(scope), Some(commit_ts));
    let command_li = command_li_of(&plane, scope);
    assert_replayed(&command_li, b"blob", &expected_chunked_value(2)).await;
  });
}

#[test]
fn failed_slice_rolls_back_and_resume_replay_does_not_duplicate() {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let commit_ts = 60_u64;
    let version = 11;
    let meta = CdcChange::put(
      meta_key_of(b"blob"),
      external_meta(ValkeyType::String, version),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let chunk_li: Vec<CdcChange> = (0..3_u32)
      .map(|idx| {
        CdcChange::put(
          json_chunk_key(version, idx),
          format!("v{idx}").into_bytes(),
          Tso::new(1),
          Tso::new(commit_ts),
        )
      })
      .collect();
    let slice1 = vec![meta, chunk_li[0].clone()];
    let blob_meta_key = meta_key_of(b"blob");
    let bad_key = (0..64_u8)
      .map(|idx| format!("bad{idx}"))
      .find(|name| meta_key_of(name.as_bytes()) > blob_meta_key)
      .expect("metadata key ordered after blob");
    let bad_meta = CdcChange::put(
      meta_key_of(bad_key.as_bytes()),
      body_meta(ValkeyType::String, 44, 9, 0, Vec::new()),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let bad_slice = vec![chunk_li[1].clone(), bad_meta];
    let good_meta = CdcChange::put(
      meta_key_of(bad_key.as_bytes()),
      string_meta(45, b"ok", 0),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let good_slice = vec![chunk_li[1].clone(), good_meta];
    let final_slice = vec![chunk_li[2].clone()];
    let (mut plane, scope) = new_plane();
    let (mut clean, clean_scope) = new_plane();
    plane.append_batch_prog(0, &slice1).expect("slice1");
    clean.append_batch_prog(0, &slice1).expect("clean slice1");
    let offset = plane.identity(scope).expect("identity").0;
    assert!(plane.append_batch_prog(0, &bad_slice).is_err());
    assert_eq!(plane.identity(scope).expect("identity").0, offset);
    assert_eq!(plane.resolved_ts(scope), Some(0));
    // A reconnect from resume_ts 0 replays slice1, then retries the failed slice.
    plane
      .append_batch_prog(0, &slice1)
      .expect("replayed slice1");
    plane
      .append_batch_prog(0, &good_slice)
      .expect("retried slice2");
    plane
      .append_batch_prog(commit_ts, &final_slice)
      .expect("final slice");
    clean
      .append_batch_prog(0, &good_slice)
      .expect("clean slice2");
    clean
      .append_batch_prog(commit_ts, &final_slice)
      .expect("clean final");
    assert_eq!(plane.slice_from(scope, 0), clean.slice_from(clean_scope, 0));
    assert_eq!(plane.resolved_ts(scope), Some(commit_ts));
    let command_li = command_li_of(&plane, scope);
    assert_replayed(&command_li, b"blob", &expected_chunked_value(3)).await;
  });
}

#[test]
fn chunked_json_metadata_and_chunks_may_span_slices() {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let commit_ts = 70_u64;
    let version = 21;
    let raw = json_payload("{\"a\":1,\"b\":2}");
    let meta = CdcChange::put(
      meta_key_of(b"doc"),
      json_object_meta(version, i64::try_from(raw.len()).expect("json len"), 2),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let member_a = CdcChange::put(
      json_member_key(version, "a"),
      json_payload("1"),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let member_b = CdcChange::put(
      json_member_key(version, "b"),
      json_payload("2"),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let (mut plane, scope) = new_plane();
    plane
      .append_batch_prog(0, &[meta, member_a])
      .expect("json metadata slice");
    plane
      .append_batch_prog(commit_ts, &[member_b])
      .expect("json member row slice");
    let command_li = command_li_of(&plane, scope);
    let expected = JsonbDoc::from_json_str("{\"a\":1,\"b\":2}")
      .expect("json")
      .to_json_string();
    let json_cmd = command_li
      .iter()
      .find(|command| command.first().is_some_and(|name| name == b"JSON.SET"))
      .expect("JSON.SET command");
    assert_eq!(json_cmd[1], b"doc");
    assert_eq!(json_cmd[3], expected.as_bytes());
  });
}

#[test]
fn new_list_metadata_and_chunks_may_span_slices() {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let commit_ts = 80_u64;
    let version = 22;
    let meta = CdcChange::put(
      meta_key_of(b"list"),
      external_meta(ValkeyType::List, version),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let row0 = CdcChange::put(
      data_key(version, &encode_i64(0)),
      list_chunk(&[b"a", b"b"]),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let row1 = CdcChange::put(
      data_key(version, &encode_i64(1)),
      list_chunk(&[b"c", b"d"]),
      Tso::new(1),
      Tso::new(commit_ts),
    );
    let (mut plane, scope) = new_plane();
    plane
      .append_batch_prog(0, &[meta])
      .expect("list metadata slice");
    plane
      .append_batch_prog(commit_ts, &[row0, row1])
      .expect("list chunk slice");
    let command_li = command_li_of(&plane, scope);
    let push_cmd = command_li
      .iter()
      .find(|command| command.first().is_some_and(|name| name == b"RPUSH"))
      .expect("RPUSH command");
    assert_eq!(push_cmd[1], b"list");
    assert_eq!(
      push_cmd[2..],
      [b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
    );
  });
}
