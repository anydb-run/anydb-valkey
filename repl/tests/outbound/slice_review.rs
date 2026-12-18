//! Regression coverage for big-transaction slice replay, bounded staging,
//! streaming list projection and ReplSinkSpi slice completeness.

use anydb_base::{EngineKind, JsonbDoc, TimeoutBudget, Tso};
use anydb_cdc::{CdcChange, CdcPipeline, PipelineCfg};
use anydb_engine_spi::{CdcOrigin, LogicalBatch, LogicalMutation};
use anydb_kv::{CdcPollReq, CdcPollResp, CdcSource, KvResult, TxnCfg};
use anydb_kv_mock::{MockCluster, begin_mock};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::encode_i64;
use anydb_valkey_repl::{
  OutboundCfg, OutboundPlane, ReplScope, ReplicaAction, ReplicaApply, ReplicaWrite,
  ValkeyCdcEncoder, ValkeyReplSink, source_tag,
};
use anydb_valkey_store::{
  STRING_CHUNK_BYTES, SetCfg, SubTag, ValkeyKeyspace, ValkeyType, parse_version_key,
};
use hio::MockRuntime;

use crate::support::{
  data_key, db, decode_command_li, external_meta, json_blob_key, json_blob_meta, json_chunk_key,
  json_member_key, json_object_meta, json_payload, list_chunk, meta_key_of, org, phys, put,
  source_store, store_applier,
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
  let cluster = MockCluster::new();
  let mut replica = store_applier(&cluster);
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
  assert_eq!(replayed.as_deref(), Some(expected));
}

fn slice_batch<'a>(resolved_ts: Tso, mutation_li: &'a [LogicalMutation<'a>]) -> LogicalBatch<'a> {
  LogicalBatch {
    engine: EngineKind::Valkey,
    resolved_ts,
    mutation_li,
  }
}

fn chunked_string_change(version: u64, commit_ts: u64) -> Vec<CdcChange> {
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
  let mut value = vec![0_u8; (chunk_cnt as usize - 1) * 65536 + 2];
  for idx in 0..chunk_cnt {
    let offset = idx as usize * 65536;
    value[offset] = b'v';
    value[offset + 1] = b'0' + u8::try_from(idx).expect("chunk index");
  }
  value
}

#[test]
fn replayed_slice_does_not_duplicate_or_truncate_following_slice() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let commit_ts = 40_u64;
    let change_li = chunked_string_change(7, commit_ts);
    let (mut plane, scope) = new_plane();
    let (mut clean, clean_scope) = new_plane();
    let slice_li: Vec<&[CdcChange]> = change_li.chunks(2).collect();
    assert_eq!(slice_li.len(), 4);
    for slice in slice_li.iter().take(2) {
      plane.append_batch_prog(0, slice).expect("initial slice");
      clean.append_batch_prog(0, slice).expect("clean slice");
    }
    let offset = plane.identity(scope).expect("identity").0;
    // A retried non-first slice must be recognized instead of re-projected.
    plane
      .append_batch_prog(0, slice_li[1])
      .expect("non-first replay");
    assert_eq!(plane.identity(scope).expect("identity").0, offset);
    // Replaying a prefix must not leave a stale replay cursor that swallows
    // the next new slice.
    plane
      .append_batch_prog(0, slice_li[0])
      .expect("prefix replay");
    assert_eq!(plane.identity(scope).expect("identity").0, offset);
    plane
      .append_batch_prog(0, slice_li[2])
      .expect("following slice");
    clean
      .append_batch_prog(0, slice_li[2])
      .expect("clean following slice");
    plane
      .append_batch_prog(commit_ts, slice_li[3])
      .expect("final slice");
    clean
      .append_batch_prog(commit_ts, slice_li[3])
      .expect("clean final slice");
    assert_eq!(plane.slice_from(scope, 0), clean.slice_from(clean_scope, 0));
    let command_li = command_li_of(&plane, scope);
    assert_replayed(&command_li, b"blob", &expected_chunked_value(7)).await;
  });
}

#[test]
fn orphan_json_chunk_folds_into_metadata_with_bounded_staging() {
  let mut encoder =
    ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));
  let version = 41_u64;
  let raw = json_payload("{\"a\":1,\"b\":2}");
  let meta_key = meta_key_of(b"doc");
  let meta = json_object_meta(version, i64::try_from(raw.len()).expect("json len"), 2);
  let chunk0_key = json_member_key(version, "a");
  let chunk1_key = json_member_key(version, "b");
  let value0 = json_payload("1");
  let value1 = json_payload("2");
  let first = [put(&chunk0_key, &value0), put(&chunk1_key, &value1)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &first))
      .expect("orphan slice")
      .is_none()
  );
  assert!(encoder.tracked_txn_byte_cnt() > 0);
  assert!(encoder.tracked_txn_byte_cnt() <= raw.len() + 1024);
  let last = [put(&meta_key, &meta)];
  let frame = encoder
    .encode_batch(&slice_batch(Tso::new(2), &last))
    .expect("metadata slice")
    .expect("JSON frame");
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
  let expected = JsonbDoc::from_json_str("{\"a\":1,\"b\":2}")
    .expect("json")
    .to_json_string();
  let command_li = decode_command_li(&frame.bytes);
  let json_cmd = command_li
    .iter()
    .find(|command| command.first().is_some_and(|name| name == b"JSON.SET"))
    .expect("JSON.SET command");
  assert_eq!(json_cmd[3], expected.as_bytes());
}

#[test]
fn pending_orphan_and_json_staging_reject_beyond_explicit_bound() {
  let mut encoder =
    ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));
  let version = 42_u64;
  let huge = vec![b'x'; ValkeyCdcEncoder::TXN_PENDING_BYTE_MAX + 1];
  let orphan_key = json_blob_key(version, 0);
  let orphan = [put(&orphan_key, &huge)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &orphan))
      .is_err()
  );
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);

  let meta = json_blob_meta(43, 16);
  let meta_key = meta_key_of(b"doc");
  let meta_row = [put(&meta_key, &meta)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &meta_row))
      .expect("metadata slice")
      .is_none()
  );
  let chunk_value = vec![b'y'; ValkeyCdcEncoder::TXN_JSON_BYTE_MAX + 1];
  let chunk_key = json_blob_key(43, 0);
  let chunk_row = [put(&chunk_key, &chunk_value)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &chunk_row))
      .is_err()
  );
  assert!(encoder.tracked_txn_byte_cnt() <= ValkeyCdcEncoder::TXN_JSON_BYTE_MAX);
}

#[test]
fn multi_slice_new_list_stream_delta_push_with_bounded_frame() {
  let mut encoder =
    ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));
  let version = 51_u64;
  let key = meta_key_of(b"big_list");
  let meta = external_meta(ValkeyType::List, version);
  let meta_row = [put(&key, &meta)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &meta_row))
      .expect("metadata slice")
      .is_none()
  );

  let mut expected_item = Vec::new();
  let mut content_byte_cnt = 0_usize;
  let mut all_frame = Vec::new();
  let chunk_cnt = 12_i64;
  let item_len = 96_usize;
  for chunk_idx in 0..chunk_cnt {
    let mut item_li = Vec::new();
    for item_idx in 0..4_usize {
      let label = format!("c{chunk_idx}-i{item_idx}");
      let mut item = label.into_bytes();
      item.resize(item_len, b'x');
      expected_item.push(item.clone());
      content_byte_cnt = content_byte_cnt.saturating_add(item.len());
      item_li.push(item);
    }
    let raw = list_chunk(&item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let row = data_key(version, &encode_i64(chunk_idx));
    let mutation = [put(&row, &raw)];
    let resolved = if chunk_idx + 1 == chunk_cnt {
      Tso::new(2)
    } else {
      Tso::new(1)
    };
    let frame = encoder
      .encode_batch(&slice_batch(resolved, &mutation))
      .expect("list slice")
      .expect("delta frame");
    assert!(frame.bytes.len() <= item_len * 4 + 1024);
    all_frame.extend_from_slice(&frame.bytes);
  }
  assert_eq!(encoder.tracked_list_byte_cnt(), content_byte_cnt);
  let command_li = decode_command_li(&all_frame);
  let pushed: Vec<Vec<u8>> = command_li
    .iter()
    .filter(|command| command.first().is_some_and(|name| name == b"RPUSH"))
    .flat_map(|command| command.iter().skip(2).cloned())
    .collect();
  assert_eq!(pushed, expected_item);
  assert_eq!(
    pushed.len(),
    usize::try_from(chunk_cnt).expect("chunk count") * 4
  );
}

#[test]
fn multi_slice_large_json_keeps_staging_and_frame_bounded() {
  let mut encoder =
    ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));
  let version = 52_u64;
  let mut text = String::from("[");
  for idx in 0..40_000_usize {
    if idx > 0 {
      text.push(',');
    }
    text.push_str(&idx.to_string());
  }
  text.push(']');
  let raw = json_payload(&text);
  let meta_key = meta_key_of(b"big_json");
  let meta = json_blob_meta(version, i64::try_from(raw.len()).expect("json len"));
  let meta_row = [put(&meta_key, &meta)];
  assert!(
    encoder
      .encode_batch(&slice_batch(Tso::new(1), &meta_row))
      .expect("json meta")
      .is_none()
  );
  let chunk_li: Vec<&[u8]> = raw.chunks(STRING_CHUNK_BYTES).collect();
  let chunk_cnt = chunk_li.len();
  let mut frame = None;
  for (chunk_idx, chunk) in chunk_li.into_iter().enumerate() {
    let row = json_blob_key(version, u32::try_from(chunk_idx).expect("chunk idx"));
    let mutation = [put(&row, chunk)];
    let resolved = if chunk_idx + 1 == chunk_cnt {
      Tso::new(2)
    } else {
      Tso::new(1)
    };
    frame = encoder
      .encode_batch(&slice_batch(resolved, &mutation))
      .expect("json slice");
    assert!(encoder.tracked_txn_byte_cnt() <= raw.len() + 4096);
  }
  assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
  let frame = frame.expect("final JSON frame");
  assert!(frame.bytes.len() <= raw.len() * 4 + 4096);
  let command_li = decode_command_li(&frame.bytes);
  assert!(
    command_li
      .iter()
      .any(|command| command.first().is_some_and(|name| name == b"JSON.SET")),
    "large JSON must project a JSON.SET"
  );
}

#[test]
fn repl_sink_spi_projects_mixed_container_across_slice() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let mut txn = begin_mock(
      cluster.clone(),
      keyspace.codec().clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await
    .expect("begin txn");
    let json_raw = json_payload("{\"a\":1}");
    let json_version = 61_u64;
    let list_version = 62_u64;
    let string_version = 63_u64;
    let entry_li = vec![
      (
        meta_key_of(b"doc"),
        json_object_meta(
          json_version,
          i64::try_from(json_raw.len()).expect("json len"),
          1,
        ),
      ),
      (json_member_key(json_version, "a"), json_payload("1")),
      (
        meta_key_of(b"list"),
        external_meta(ValkeyType::List, list_version),
      ),
      (
        data_key(list_version, &encode_i64(0)),
        list_chunk(&[b"a", b"b"]),
      ),
      (
        data_key(list_version, &encode_i64(1)),
        list_chunk(&[b"c", b"d"]),
      ),
      (
        meta_key_of(b"str"),
        external_meta(ValkeyType::String, string_version),
      ),
      (json_chunk_key(string_version, 0), b"xyz".to_vec()),
    ];
    for (key, value) in &entry_li {
      txn.put(key, value).expect("put row");
    }
    txn.commit().await.expect("commit");

    let mut cfg = PipelineCfg::new(EngineKind::Valkey, Tso::ZERO);
    cfg.batch_max = 2;
    let mut pipeline = CdcPipeline::new(cluster.clone(), keyspace.codec().clone(), cfg);
    let mut sink = ValkeyReplSink::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));
    let mut raw = Vec::new();
    loop {
      let Some((_, frame)) = pipeline
        .emit(&mut sink, TimeoutBudget::empty())
        .await
        .expect("emit slice")
      else {
        break;
      };
      if let Some(frame) = frame {
        raw.extend_from_slice(&frame.bytes);
      }
    }
    let command_li = decode_command_li(&raw);
    let expected_json = JsonbDoc::from_json_str("{\"a\":1}")
      .expect("json")
      .to_json_string();
    assert!(command_li.iter().any(|command| {
      command.first().is_some_and(|name| name == b"JSON.SET")
        && command
          .get(3)
          .is_some_and(|value| value == expected_json.as_bytes())
    }));
    let list_item: Vec<Vec<u8>> = command_li
      .iter()
      .filter(|command| command.first().is_some_and(|name| name == b"RPUSH"))
      .flat_map(|command| command.iter().skip(2).cloned())
      .collect();
    assert_eq!(
      list_item,
      vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec(), b"d".to_vec()]
    );
    assert!(command_li.iter().any(|command| {
      (command.first().is_some_and(|name| name == b"SETRANGE")
        || command.first().is_some_and(|name| name == b"SET"))
        && command.get(1).is_some_and(|key| key == b"str")
    }));
  });
}

struct ReverseKeySource {
  inner: MockCluster,
}

impl CdcSource for ReverseKeySource {
  async fn poll_commit(&self, req: CdcPollReq) -> KvResult<CdcPollResp> {
    let mut resp = self.inner.poll_commit(req).await?;
    resp.row_li.sort_unstable_by(|left, right| {
      (left.commit_ts, left.start_ts)
        .cmp(&(right.commit_ts, right.start_ts))
        .then_with(|| right.key.cmp(&left.key))
    });
    Ok(resp)
  }

  async fn read_at(&self, key: Vec<u8>, ts: u64) -> KvResult<Option<Vec<u8>>> {
    self.inner.read_at(key, ts).await
  }
}

#[test]
fn pipeline_reorders_late_metadata_before_slicing_without_staging() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let store = source_store(&cluster, &keyspace);
    let value: Vec<u8> = (0..(7 * 65536 + 17))
      .map(|idx| u8::try_from(idx % 251).expect("byte"))
      .collect();
    let checkpoint = cluster.tso_one();
    store
      .set(b"late", &value, SetCfg::default())
      .await
      .expect("set");
    hio::yield_now().await;
    let mut cfg = PipelineCfg::new(EngineKind::Valkey, Tso::new(checkpoint));
    cfg.batch_max = 2;
    let source = ReverseKeySource {
      inner: cluster.clone(),
    };
    let mut pipeline = CdcPipeline::new(source, keyspace.codec().clone(), cfg);
    let mut encoder =
      ValkeyCdcEncoder::new(OutboundCfg::new(org(), db(), phys(), RespVersion::Resp2));
    let mut raw_frame = Vec::new();
    let mut slice_idx = 0_usize;
    let mut meta_slice = None;
    let mut first_chunk_slice = None;
    loop {
      let batch = pipeline.poll().await.expect("poll");
      if batch.is_empty() {
        break;
      }
      assert!(
        batch
          .change_li
          .windows(2)
          .all(|pair| pair[0].key <= pair[1].key),
        "pipeline must reorder transaction rows by physical key"
      );
      for change in &batch.change_li {
        if change.key == meta_key_of(b"late") {
          meta_slice = Some(slice_idx);
        }
        if first_chunk_slice.is_none()
          && let Some(parsed) = parse_version_key(&change.key)
          && parsed.sub_tag == SubTag::Data
        {
          first_chunk_slice = Some(slice_idx);
        }
      }
      let logical_frame = batch
        .logical(|logical| encoder.encode_batch(&logical))
        .expect("logical batch");
      if let Some(frame) = logical_frame.expect("encode slice") {
        raw_frame.extend_from_slice(&frame.bytes);
      }
      assert_eq!(encoder.tracked_txn_byte_cnt(), 0);
      slice_idx += 1;
    }
    assert!(slice_idx > 2);
    let meta_slice = meta_slice.expect("metadata slice");
    let first_chunk_slice = first_chunk_slice.expect("chunk slice");
    assert!(
      meta_slice <= first_chunk_slice,
      "metadata must lead its sub-rows across slices"
    );
    let command_li = decode_command_li(&raw_frame);
    assert_replayed(&command_li, b"late", &value).await;
  });
}
