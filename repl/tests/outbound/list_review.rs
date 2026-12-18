//! Review regressions for the incremental list projection state machine.

use anydb_base::EngineKind;
use anydb_engine_spi::CdcOrigin;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue, encode_i64};
use anydb_valkey_repl::{
  Error, ReplPos, ReplicaAction, ReplicaApply, ReplicaWrite, ValkeyStoreApply, source_tag,
};
use anydb_valkey_store::{
  LIST_ENC_AUTOID, SubTag, ValkeyKeyspace, ValkeyStore, ValkeyType, sub_key,
};
use hio::MockRuntime;

use crate::support::{
  batch, body_meta, cmd, data_key, db, decode_command_li, delete, encoder, external_meta,
  list_chunk, list_dir_key, list_marker_key, marker_value, meta_key_of, org, phys, put,
  put_with_old,
};

type OwnedRow = (Vec<u8>, Vec<u8>);

fn ordered_row(version: u64, seq: i64) -> Vec<u8> {
  data_key(version, &encode_i64(seq))
}

fn counter_key(version: u64, slot: u8) -> Vec<u8> {
  sub_key(org(), phys(), version, SubTag::Counter, &[slot])
}

#[test]
fn autoid_rewrite_counter_batch_stays_isolated_until_publish() {
  let mut encoder = encoder();
  let key = meta_key_of(b"auto");
  let old_meta = body_meta(ValkeyType::List, 50, LIST_ENC_AUTOID, -1, vec![0]);
  let old_dir = list_dir_key(50);
  let old_row = ordered_row(50, 0);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&key, &old_meta),
        put(&old_dir, b"registered"),
        put(&old_row, &list_chunk(&[b"old1", b"old2"])),
      ],
    ))
    .unwrap()
    .unwrap();

  let new_meta = body_meta(ValkeyType::List, 51, LIST_ENC_AUTOID, -1, vec![0]);
  let new_dir = list_dir_key(51);
  let new_row = ordered_row(51, 0);
  let counter = counter_key(51, 0);
  let marker = list_marker_key(51, b"auto");
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&marker, &marker_value(2, 1, 1)),
        put(&new_dir, b"registered"),
        put(&new_row, &list_chunk(&[b"n1", b"n2"])),
      ],
    ))
    .unwrap();
  assert!(
    frame.is_none(),
    "unpublished chunks must not reach the wire"
  );
  let frame = encoder
    .encode_batch(&batch(EngineKind::Valkey, &[put(&counter, b"2")]))
    .unwrap();
  assert!(
    frame.is_none(),
    "pending counter rows must neither error nor project early"
  );

  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&key, &new_meta, &old_meta)],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"DEL", b"auto"]),
      cmd(&[b"RPUSH", b"auto", b"n1", b"n2"]),
    ]
  );

  let old_counter = counter_key(50, 0);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[delete(&old_dir), delete(&old_row), delete(&old_counter)],
    ))
    .unwrap();
  assert!(
    frame.is_none(),
    "GC rows of the retired version must not emit or stall"
  );
}

#[test]
fn unpublished_counter_row_without_directory_is_rejected() {
  let mut encoder = encoder();
  let row = ordered_row(60, 0);
  let counter = counter_key(60, 0);
  assert!(matches!(
    encoder.encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&row, &list_chunk(&[b"a"]))],
    )),
    Err(Error::Protocol(_))
  ));
  let mut fresh = super::support::encoder();
  assert!(matches!(
    fresh.encode_batch(&batch(EngineKind::Valkey, &[put(&counter, b"1")])),
    Err(Error::Protocol(_))
  ));
}

#[test]
fn pending_version_gc_batch_retires_without_error() {
  let mut encoder = encoder();
  let dir = list_dir_key(61);
  let row = ordered_row(61, 0);
  let counter = counter_key(61, 0);
  let marker = list_marker_key(61, b"pending");
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&marker, &marker_value(2, 1, 1)),
        put(&dir, b"registered"),
        put(&row, &list_chunk(&[b"x", b"y"])),
        put(&counter, b"2"),
      ],
    ))
    .unwrap();
  assert!(frame.is_none());
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        delete(&marker),
        delete(&dir),
        delete(&row),
        delete(&counter),
      ],
    ))
    .unwrap();
  assert!(frame.is_none(), "orphan GC must retire the pending version");
  let late_row = ordered_row(61, 1);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&late_row, &list_chunk(&[b"late"]))],
    ))
    .unwrap();
  assert!(
    frame.is_none(),
    "rows of a retired version must be ignored without emitting"
  );
}

#[test]
fn same_batch_metadata_and_chunk_emits_one_rebuild() {
  let mut encoder = encoder();
  let key = meta_key_of(b"same");
  let meta = external_meta(ValkeyType::List, 71);
  let row = ordered_row(71, 0);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &meta), put(&row, &list_chunk(&[b"a", b"b"]))],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![
      cmd(&[b"SELECT", b"2"]),
      cmd(&[b"RPUSH", b"same", b"a", b"b"]),
    ]
  );
}

#[test]
fn live_directory_and_chunk_batch_emits_one_incremental_push() {
  let mut encoder = encoder();
  let key = meta_key_of(b"dir");
  let meta = external_meta(ValkeyType::List, 81);
  let dir = list_dir_key(81);
  let row = ordered_row(81, 0);
  let base = list_chunk(&[b"a"]);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &meta), put(&dir, b"one"), put(&row, &base)],
    ))
    .unwrap()
    .unwrap();
  let grown = list_chunk(&[b"a", b"b"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put_with_old(&dir, b"two", b"one"),
        put_with_old(&row, &grown, &base),
      ],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"RPUSH", b"dir", b"b"])],
    "a live directory update must not duplicate or reset the list"
  );
}

#[test]
fn large_list_multi_batch_update_keep_incremental_and_rebuild_order() {
  let mut encoder = encoder();
  let key = meta_key_of(b"big");
  let dir = list_dir_key(91);
  let mut expected: Vec<Vec<u8>> = Vec::new();
  let mut initial: Vec<OwnedRow> = Vec::new();
  initial.push((key.clone(), external_meta(ValkeyType::List, 91)));
  initial.push((dir.clone(), b"build".to_vec()));
  for chunk_idx in 0..64_u64 {
    let first = format!("c{chunk_idx}-a").into_bytes();
    let second = format!("c{chunk_idx}-b").into_bytes();
    expected.push(first.clone());
    expected.push(second.clone());
    initial.push((
      ordered_row(91, i64::try_from(chunk_idx).unwrap()),
      list_chunk(&[first.as_slice(), second.as_slice()]),
    ));
  }
  let mutation_li: Vec<_> = initial.iter().map(|(key, value)| put(key, value)).collect();
  encoder
    .encode_batch(&batch(EngineKind::Valkey, &mutation_li))
    .unwrap()
    .unwrap();

  let tail_row = ordered_row(91, 63);
  let mut tail_item_li: Vec<Vec<u8>> = vec![b"c63-a".to_vec(), b"c63-b".to_vec()];
  for idx in 0..32_usize {
    let added = format!("tail-{idx}").into_bytes();
    expected.push(added.clone());
    let old_chunk = list_chunk(&tail_item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
    tail_item_li.push(added.clone());
    let new_chunk = list_chunk(&tail_item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let frame = encoder
      .encode_batch(&batch(
        EngineKind::Valkey,
        &[
          put(&dir, b"append"),
          put_with_old(&tail_row, &new_chunk, &old_chunk),
        ],
      ))
      .unwrap()
      .unwrap();
    assert_eq!(
      decode_command_li(&frame.bytes),
      vec![cmd(&[b"RPUSH", b"big", added.as_slice()])]
    );
  }

  let mid_row = ordered_row(91, 32);
  let old_mid = list_chunk(&[b"c32-a", b"c32-b"]);
  let new_mid = list_chunk(&[b"c32-a", b"c32-x", b"c32-b"]);
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put_with_old(&mid_row, &new_mid, &old_mid)],
    ))
    .unwrap()
    .unwrap();
  let command_li = decode_command_li(&frame.bytes);
  assert_eq!(command_li.first(), Some(&cmd(&[b"DEL", b"big"])));
  let rebuilt: Vec<Vec<u8>> = command_li
    .iter()
    .filter(|command| command.first().map(Vec::as_slice) == Some(b"RPUSH".as_slice()))
    .flat_map(|command| command.iter().skip(2).cloned())
    .collect();
  let mut expect_rebuild = expected.clone();
  expect_rebuild.insert(65, b"c32-x".to_vec());
  assert_eq!(rebuilt, expect_rebuild);
}

#[test]
fn large_list_live_directory_growth_has_no_rebuild() {
  let mut encoder = encoder();
  let key = meta_key_of(b"growth");
  let dir = list_dir_key(95);
  let meta = external_meta(ValkeyType::List, 95);
  let first_row = ordered_row(95, 0);
  let base = list_chunk(&[b"a"]);
  encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[put(&key, &meta), put(&dir, b"d0"), put(&first_row, &base)],
    ))
    .unwrap()
    .unwrap();
  let mut tail_item_li = vec![b"a".to_vec()];
  for idx in 0..48_usize {
    let added = format!("g{idx}").into_bytes();
    let old_chunk = list_chunk(&tail_item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
    tail_item_li.push(added.clone());
    let new_chunk = list_chunk(&tail_item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
    let frame = encoder
      .encode_batch(&batch(
        EngineKind::Valkey,
        &[put_with_old(&first_row, &new_chunk, &old_chunk)],
      ))
      .unwrap()
      .unwrap();
    assert_eq!(
      decode_command_li(&frame.bytes),
      vec![cmd(&[b"RPUSH", b"growth", added.as_slice()])]
    );
  }
  let old_chunk = list_chunk(&tail_item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
  tail_item_li.push(b"last".to_vec());
  let new_chunk = list_chunk(&tail_item_li.iter().map(Vec::as_slice).collect::<Vec<_>>());
  let frame = encoder
    .encode_batch(&batch(
      EngineKind::Valkey,
      &[
        put(&dir, b"late"),
        put_with_old(&first_row, &new_chunk, &old_chunk),
      ],
    ))
    .unwrap()
    .unwrap();
  assert_eq!(
    decode_command_li(&frame.bytes),
    vec![cmd(&[b"RPUSH", b"growth", b"last"])]
  );
  assert_eq!(tail_item_li.len(), 50);
}

async fn replay_frame(applier: &mut ValkeyStoreApply<MockTiKvClient>, raw: &[u8]) {
  for command in decode_command_li(raw) {
    if command
      .first()
      .is_some_and(|arg| arg.as_slice() == b"SELECT")
    {
      continue;
    }
    applier
      .apply(ReplicaAction::Write(ReplicaWrite {
        arg_li: command,
        origin: CdcOrigin::Replica(source_tag()),
      }))
      .await
      .unwrap();
  }
}

#[test]
fn autoid_rewrite_published_command_replay_in_order() {
  let runtime = MockRuntime::new().unwrap();
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").unwrap();
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    let store = ValkeyStore::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      keyspace.clone(),
      org(),
      db(),
    )
    .unwrap();
    let queue = ValkeyQueue::new(
      MockTiKvClient::new(cluster.clone(), codec),
      keyspace,
      org(),
      db(),
      QueueCfg::default(),
    )
    .unwrap();
    let mut applier = ValkeyStoreApply::new(store, queue, ReplPos::default()).unwrap();
    let mut encoder = encoder();
    let key = meta_key_of(b"auto");
    let old_meta = body_meta(ValkeyType::List, 50, LIST_ENC_AUTOID, -1, vec![0]);
    let old_dir = list_dir_key(50);
    let old_row = ordered_row(50, 0);
    let initial = encoder
      .encode_batch(&batch(
        EngineKind::Valkey,
        &[
          put(&key, &old_meta),
          put(&old_dir, b"registered"),
          put(&old_row, &list_chunk(&[b"old1", b"old2"])),
        ],
      ))
      .unwrap()
      .unwrap();
    replay_frame(&mut applier, &initial.bytes).await;
    assert_eq!(
      applier.queue().lrange(b"auto", 0, -1).await.unwrap(),
      vec![b"old1".to_vec(), b"old2".to_vec()]
    );

    let new_meta = body_meta(ValkeyType::List, 51, LIST_ENC_AUTOID, -1, vec![0]);
    let new_dir = list_dir_key(51);
    let new_row0 = ordered_row(51, 0);
    let new_row1 = ordered_row(51, 1);
    let counter = counter_key(51, 0);
    let marker = list_marker_key(51, b"auto");
    let pending = encoder
      .encode_batch(&batch(
        EngineKind::Valkey,
        &[
          put(&marker, &marker_value(3, 2, 1)),
          put(&new_dir, b"registered"),
          put(&new_row0, &list_chunk(&[b"n1", b"n2"])),
          put(&new_row1, &list_chunk(&[b"n3"])),
        ],
      ))
      .unwrap();
    assert!(pending.is_none());
    let counter_frame = encoder
      .encode_batch(&batch(EngineKind::Valkey, &[put(&counter, b"3")]))
      .unwrap();
    assert!(counter_frame.is_none());
    let publish = encoder
      .encode_batch(&batch(
        EngineKind::Valkey,
        &[put_with_old(&key, &new_meta, &old_meta)],
      ))
      .unwrap()
      .unwrap();
    replay_frame(&mut applier, &publish.bytes).await;
    assert_eq!(
      applier.queue().lrange(b"auto", 0, -1).await.unwrap(),
      vec![b"n1".to_vec(), b"n2".to_vec(), b"n3".to_vec()]
    );

    let old_tail = list_chunk(&[b"n3"]);
    let new_tail = list_chunk(&[b"n3", b"n4"]);
    let edit = encoder
      .encode_batch(&batch(
        EngineKind::Valkey,
        &[
          put(&new_dir, b"edited"),
          put_with_old(&new_row1, &new_tail, &old_tail),
        ],
      ))
      .unwrap()
      .unwrap();
    replay_frame(&mut applier, &edit.bytes).await;
    assert_eq!(
      applier.queue().lrange(b"auto", 0, -1).await.unwrap(),
      vec![
        b"n1".to_vec(),
        b"n2".to_vec(),
        b"n3".to_vec(),
        b"n4".to_vec(),
      ]
    );
  });
}
