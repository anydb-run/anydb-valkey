use anydb_base::tso_physical_ms;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, Error, GroupStart, IdBound, QueueCfg, StreamId, StreamReadId, TrimBy, TrimCfg,
  ValkeyQueue, XAddCfg, XReadCfg, decode_stream_segment_version,
};
use anydb_valkey_store::{
  GcTask, SubTag, ValkeyKeyspace, ValkeyMeta, ValkeyType, decode_meta, encode_meta, gc_queue_end,
  gc_queue_prefix, meta_key, parse_version_key, sub_key, version_end, version_start,
};

use super::support::{block_on, db, now_ms, org, phys, set_now, setup, v};

fn seed_meta(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8], meta: &ValkeyMeta) {
  let raw = encode_meta(meta).unwrap();
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, Some(raw))], ts, ts, 0);
}

fn physical(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  cluster.get_value(&physical, cluster.tso_one())
}

fn pair(field: &str, value: &str) -> Vec<Vec<u8>> {
  vec![v(field), v(value)]
}

fn add(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], id: AddId) -> StreamId {
  block_on(queue.xadd(key, id, &pair("f", "v"), &XAddCfg::default()))
    .unwrap()
    .unwrap()
}

fn entry_id_li(entry_li: &[anydb_valkey_queue::StreamEntry]) -> Vec<StreamId> {
  entry_li.iter().map(|entry| entry.id).collect()
}

#[test]
fn xadd_generates_monotonic_ids() {
  let (queue, ..) = setup();
  let first = add(&queue, b"s", AddId::Auto);
  assert_eq!(first, StreamId::new(now_ms(), 0));
  assert_eq!(add(&queue, b"s", AddId::Auto), StreamId::new(now_ms(), 1));
  assert_eq!(
    add(&queue, b"s", AddId::AutoSeq(now_ms())),
    StreamId::new(now_ms(), 2)
  );
  assert_eq!(
    add(&queue, b"s", AddId::AutoSeq(now_ms() + 5)),
    StreamId::new(now_ms() + 5, 0)
  );
  assert_eq!(
    add(
      &queue,
      b"s",
      AddId::Explicit(StreamId::new(now_ms() + 5, 9))
    ),
    StreamId::new(now_ms() + 5, 9)
  );
  assert!(matches!(
    block_on(queue.xadd(
      b"s",
      AddId::Explicit(StreamId::new(now_ms(), 0)),
      &pair("a", "b"),
      &XAddCfg::default()
    )),
    Err(Error::InvalidId)
  ));
  assert!(matches!(
    block_on(queue.xadd(
      b"s",
      AddId::Explicit(StreamId::ZERO),
      &pair("a", "b"),
      &XAddCfg::default()
    )),
    Err(Error::InvalidId)
  ));
  assert!(matches!(
    block_on(queue.xadd(
      b"s",
      AddId::AutoSeq(now_ms() - 1),
      &pair("a", "b"),
      &XAddCfg::default()
    )),
    Err(Error::InvalidId)
  ));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 5);
}

#[test]
fn xadd_requires_field_value_pairs_and_nomkstream() {
  let (queue, ..) = setup();
  let empty = XAddCfg {
    nomkstream: true,
    trim: None,
  };
  assert!(
    block_on(queue.xadd(b"missing", AddId::Auto, &pair("a", "b"), &empty))
      .unwrap()
      .is_none()
  );
  assert_eq!(block_on(queue.xlen(b"missing")).unwrap(), 0);
  assert!(matches!(
    block_on(queue.xadd(b"s", AddId::Auto, &[], &XAddCfg::default())),
    Err(Error::BadOption)
  ));
  assert!(matches!(
    block_on(queue.xadd(b"s", AddId::Auto, &[v("odd")], &XAddCfg::default())),
    Err(Error::BadOption)
  ));
}

#[test]
fn maxlen_and_minid_trimming_is_bounded() {
  let (queue, ..) = setup();
  for idx in 1..=10_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let maxlen = TrimCfg {
    by: TrimBy::MaxLen(4),
    approx: false,
    limit: None,
  };
  assert_eq!(block_on(queue.xtrim(b"s", &maxlen)).unwrap(), 6);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 4);
  let first = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, Some(1))).unwrap();
  assert_eq!(first[0].id, StreamId::new(7, 0));

  let minid = TrimCfg {
    by: TrimBy::MinId(StreamId::new(9, 0)),
    approx: false,
    limit: None,
  };
  assert_eq!(block_on(queue.xtrim(b"s", &minid)).unwrap(), 2);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2);
  for idx in 11..=13_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 5);

  let bounded = TrimCfg {
    by: TrimBy::MaxLen(0),
    approx: true,
    limit: Some(2),
  };
  assert_eq!(block_on(queue.xtrim(b"s", &bounded)).unwrap(), 2);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 3);
  assert!(matches!(
    block_on(queue.xtrim(
      b"s",
      &TrimCfg {
        by: TrimBy::MaxLen(0),
        approx: false,
        limit: Some(1),
      }
    )),
    Err(Error::BadOption)
  ));
}

#[test]
fn xadd_applies_trim_in_the_same_transaction() {
  let (queue, ..) = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let cfg = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(2),
      approx: false,
      limit: None,
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(6, 0)),
    &pair("k", "v"),
    &cfg,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(6, 0));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2);
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_id_li(&entry_li),
    vec![StreamId::new(5, 0), StreamId::new(6, 0)]
  );
}

#[test]
fn trim_drops_the_new_entry_when_its_own_id_is_rejected() {
  let (queue, ..) = setup();
  let minid = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MinId(StreamId::new(9_999, 0)),
      approx: false,
      limit: None,
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(1, 0)),
    &pair("f", "v"),
    &minid,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(1, 0));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.len, 0);
  assert_eq!(info.last_id, StreamId::new(1, 0));
  assert_eq!(info.entries_added, 1);
  assert_eq!(info.max_deleted_id, StreamId::new(1, 0));

  let maxlen_zero = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(2, 0)),
    &pair("f", "v"),
    &maxlen_zero,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(2, 0));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
}

#[test]
fn approximate_trim_limit_keeps_the_new_entry_when_budget_runs_out() {
  let (queue, ..) = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let maxlen = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: true,
      limit: Some(2),
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(6, 0)),
    &pair("f", "v"),
    &maxlen,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(6, 0));
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_id_li(&entry_li),
    vec![
      StreamId::new(3, 0),
      StreamId::new(4, 0),
      StreamId::new(5, 0),
      StreamId::new(6, 0)
    ]
  );

  let minid = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MinId(StreamId::new(9_999, 0)),
      approx: true,
      limit: Some(2),
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(7, 0)),
    &pair("f", "v"),
    &minid,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(7, 0));
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_id_li(&entry_li),
    vec![
      StreamId::new(5, 0),
      StreamId::new(6, 0),
      StreamId::new(7, 0)
    ]
  );
}

#[test]
fn exact_maxlen_zero_records_the_new_id_as_deleted() {
  let (queue, ..) = setup();
  let maxlen_zero = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(7, 0)),
    &pair("f", "v"),
    &maxlen_zero,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(7, 0));
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.len, 0);
  assert_eq!(info.last_id, StreamId::new(7, 0));
  assert_eq!(info.entries_added, 1);
  assert_eq!(info.max_deleted_id, StreamId::new(7, 0));
  assert!(
    block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None))
      .unwrap()
      .is_empty()
  );
}

#[test]
fn ranges_are_ordered_and_honor_exclusive_bounds() {
  let (queue, ..) = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let all = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_id_li(&all),
    (1..=5).map(|idx| StreamId::new(idx, 0)).collect::<Vec<_>>()
  );
  let inside = block_on(queue.xrange(
    b"s",
    IdBound::Included(StreamId::new(2, 0)),
    IdBound::Included(StreamId::new(4, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&inside),
    vec![
      StreamId::new(2, 0),
      StreamId::new(3, 0),
      StreamId::new(4, 0)
    ]
  );
  let after = block_on(queue.xrange(
    b"s",
    IdBound::Excluded(StreamId::new(2, 0)),
    IdBound::Plus,
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&after),
    vec![
      StreamId::new(3, 0),
      StreamId::new(4, 0),
      StreamId::new(5, 0)
    ]
  );
  let before = block_on(queue.xrange(
    b"s",
    IdBound::Minus,
    IdBound::Excluded(StreamId::new(4, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&before),
    vec![
      StreamId::new(1, 0),
      StreamId::new(2, 0),
      StreamId::new(3, 0)
    ]
  );
  let count = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, Some(2))).unwrap();
  assert_eq!(
    entry_id_li(&count),
    vec![StreamId::new(1, 0), StreamId::new(2, 0)]
  );
  let reverse = block_on(queue.xrevrange(b"s", IdBound::Plus, IdBound::Minus, None)).unwrap();
  assert_eq!(
    entry_id_li(&reverse),
    (1..=5)
      .rev()
      .map(|idx| StreamId::new(idx, 0))
      .collect::<Vec<_>>()
  );
  let window = block_on(queue.xrevrange(
    b"s",
    IdBound::Excluded(StreamId::new(5, 0)),
    IdBound::Included(StreamId::new(3, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&window),
    vec![StreamId::new(4, 0), StreamId::new(3, 0)]
  );
}

#[test]
fn xdel_xsetid_and_xinfo_track_boundaries() {
  let (queue, ..) = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  assert_eq!(
    block_on(queue.xdel(
      b"s",
      &[
        StreamId::new(2, 0),
        StreamId::new(4, 0),
        StreamId::new(9, 0),
        StreamId::new(2, 0),
      ]
    ))
    .unwrap(),
    2
  );
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 3);
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.len, 3);
  assert_eq!(info.first.unwrap().id, StreamId::new(1, 0));
  assert_eq!(info.last.unwrap().id, StreamId::new(5, 0));
  assert_eq!(info.last_id, StreamId::new(5, 0));
  assert_eq!(info.entries_added, 5);
  assert_eq!(info.max_deleted_id, StreamId::new(4, 0));
  assert_eq!(info.group_cnt, 0);

  block_on(queue.xsetid(
    b"s",
    StreamId::new(10, 0),
    Some(100),
    Some(StreamId::new(6, 0)),
  ))
  .unwrap();
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.last_id, StreamId::new(10, 0));
  assert_eq!(info.entries_added, 100);
  assert_eq!(info.max_deleted_id, StreamId::new(6, 0));
  assert!(matches!(
    block_on(queue.xsetid(b"s", StreamId::new(0, 5), None, None)),
    Err(Error::InvalidId)
  ));
  assert!(matches!(
    block_on(queue.xsetid(b"missing", StreamId::new(1, 0), None, None)),
    Err(Error::NoStream)
  ));
  assert!(matches!(
    block_on(queue.xinfo_stream(b"missing")),
    Err(Error::NoStream)
  ));
}

#[test]
fn xdel_chunks_batches_over_the_item_limit() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let cfg = QueueCfg {
    max_item_cnt: 4,
    ..QueueCfg::default()
  };
  let queue = ValkeyQueue::new(
    MockTiKvClient::new(cluster, codec),
    keyspace,
    org(),
    db(),
    cfg,
  )
  .unwrap()
  .with_clock(now_ms);
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  // Duplicates collapse before the budget check, so six arguments addressing
  // three unique identifiers fit a limit of four.
  assert_eq!(
    block_on(queue.xdel(
      b"s",
      &[
        StreamId::new(1, 0),
        StreamId::new(1, 0),
        StreamId::new(2, 0),
        StreamId::new(2, 0),
        StreamId::new(3, 0),
        StreamId::new(3, 0),
      ]
    ))
    .unwrap(),
    3
  );
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2);

  for idx in 6..=9_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  // Six unique ids exceed the four-id budget, so the delete spans two chunks
  // but still commits in one transaction.
  let over_li: Vec<StreamId> = [4_u64, 4, 5, 5, 6, 7, 8, 9]
    .into_iter()
    .map(|idx| StreamId::new(idx, 0))
    .collect();
  assert_eq!(block_on(queue.xdel(b"s", &over_li)).unwrap(), 6);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
}

#[test]
fn xdel_chunk_failure_rolls_back_earlier_chunks() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let cfg = QueueCfg {
    max_item_cnt: 2,
    ..QueueCfg::default()
  };
  let queue = ValkeyQueue::new(
    MockTiKvClient::new(cluster.clone(), codec),
    keyspace.clone(),
    org(),
    db(),
    cfg,
  )
  .unwrap()
  .with_clock(now_ms);
  for idx in 1..=4_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let raw_meta = physical(&cluster, &keyspace, b"s").unwrap();
  let meta = decode_meta(&raw_meta).unwrap();
  // Corrupt one row in the second chunk so the first chunk is staged and then
  // the transaction fails before committing.
  let segment_version = stream_segment_version(&cluster, &keyspace, meta.version);
  let mut id_wire = [0_u8; 16];
  id_wire[..8].copy_from_slice(&4_u64.to_be_bytes());
  id_wire[8..].copy_from_slice(&0_u64.to_be_bytes());
  let entry_key = sub_key(org(), phys(), segment_version, SubTag::Data, &id_wire);
  let physical_key = keyspace.pack(&entry_key);
  let ts = cluster.tso_one();
  cluster.commit_write(vec![(physical_key, Some(b"bad".to_vec()))], ts, ts, 0);
  let id_li: Vec<StreamId> = (1..=4_u64).map(|idx| StreamId::new(idx, 0)).collect();
  assert!(block_on(queue.xdel(b"s", &id_li)).is_err());
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 4);
  let kept = block_on(queue.xrange(
    b"s",
    IdBound::Included(StreamId::new(1, 0)),
    IdBound::Included(StreamId::new(2, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&kept),
    vec![StreamId::new(1, 0), StreamId::new(2, 0)]
  );
}

fn stream_segment_version(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  main_version: u64,
) -> u64 {
  let begin = keyspace.pack(&version_start(org(), phys(), main_version));
  let end = keyspace.pack(&version_end(org(), phys(), main_version));
  let prefix_len = keyspace.pack(b"").len();
  for (raw_key, raw) in cluster.scan_range(&begin, &end, cluster.tso_one(), 256) {
    let key = match raw_key.get(prefix_len..) {
      Some(key) => key,
      None => raw_key.as_slice(),
    };
    let Some(parsed) = parse_version_key(key) else {
      continue;
    };
    if parsed.sub_tag == SubTag::Group && parsed.payload.first() == Some(&b'S') {
      return decode_stream_segment_version(&raw).expect("segment version");
    }
  }
  panic!("stream segment descriptor not found");
}

#[test]
fn xread_multi_key_count_and_tail() {
  let (queue, ..) = setup();
  for idx in 1..=3_u64 {
    add(&queue, b"s1", AddId::Explicit(StreamId::new(idx, 0)));
    add(&queue, b"s2", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let reads = block_on(queue.xread(
    &[b"s1".to_vec(), b"s2".to_vec()],
    &[
      StreamReadId::Id(StreamId::ZERO),
      StreamReadId::Id(StreamId::new(1, 0)),
    ],
    &XReadCfg {
      count: Some(2),
      block: None,
    },
  ))
  .unwrap()
  .unwrap();
  assert_eq!(reads.len(), 2);
  assert_eq!(
    entry_id_li(&reads[0].entry_li),
    vec![StreamId::new(1, 0), StreamId::new(2, 0)]
  );
  assert_eq!(
    entry_id_li(&reads[1].entry_li),
    vec![StreamId::new(2, 0), StreamId::new(3, 0)]
  );
  assert!(
    block_on(queue.xread(
      &[b"s1".to_vec()],
      &[StreamReadId::Id(StreamId::new(3, 0))],
      &XReadCfg {
        count: None,
        block: None,
      },
    ))
    .unwrap()
    .is_none()
  );
}

#[test]
fn wrong_type_and_ttl_are_enforced() {
  let (queue, cluster, keyspace) = setup();
  seed_meta(
    &cluster,
    &keyspace,
    b"hash",
    &ValkeyMeta::new(ValkeyType::Hash, cluster.tso_one()),
  );
  assert!(matches!(
    block_on(queue.xadd(b"hash", AddId::Auto, &pair("a", "b"), &XAddCfg::default())),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xlen(b"hash")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xrange(b"hash", IdBound::Minus, IdBound::Plus, None)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xdel(b"hash", &[StreamId::new(1, 0)])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xinfo_groups(b"hash")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xgroup_create(b"hash", b"g", GroupStart::Last, true, None)),
    Err(Error::WrongType)
  ));
  // Seed a real stream row with a valid extension and expire it, so the lazy
  // expiry path exercises the same row layout a live stream owns.
  add(&queue, b"stale", AddId::Auto);
  let stale_key = keyspace.pack(&meta_key(org(), phys(), b"stale"));
  let raw = cluster.get_value(&stale_key, cluster.tso_one()).unwrap();
  let mut expired = decode_meta(&raw).unwrap();
  expired.expire_at_ms = now_ms().saturating_sub(1);
  seed_meta(&cluster, &keyspace, b"stale", &expired);
  assert_eq!(
    block_on(queue.xdel(b"stale", &[StreamId::new(1, 0)])).unwrap(),
    0
  );
  assert_eq!(block_on(queue.xlen(b"stale")).unwrap(), 0);
  assert!(physical(&cluster, &keyspace, b"stale").is_none());
  set_now(now_ms().saturating_add(10));
}

#[test]
fn del_enqueues_one_version_gc_task() {
  let (queue, cluster, keyspace) = setup();
  add(&queue, b"s", AddId::Auto);
  let meta_key_physical = keyspace.pack(&meta_key(org(), phys(), b"s"));
  let raw = cluster
    .get_value(&meta_key_physical, cluster.tso_one())
    .unwrap();
  let meta = decode_meta(&raw).unwrap();
  assert_eq!(block_on(queue.del(&[b"s".to_vec()])).unwrap(), 1);
  assert!(
    cluster
      .get_value(&meta_key_physical, cluster.tso_one())
      .is_none()
  );
  // The queue key is time-ordered, so the task is found by scanning the
  // org/database queue and matched by its discarded version.
  let queue_prefix = keyspace.pack(&gc_queue_prefix(org(), phys()));
  let queue_end = keyspace.pack(&gc_queue_end(org(), phys()));
  let task_li: Vec<GcTask> = cluster
    .scan_range(&queue_prefix, &queue_end, cluster.tso_one(), 8)
    .into_iter()
    .map(|(_, value)| GcTask::decode(&value).unwrap())
    .collect();
  assert_eq!(task_li.len(), 2);
  let task = task_li
    .iter()
    .find(|task| task.version.get() == meta.version)
    .expect("stream main version task");
  // The ordered key must agree with the complete task carried by the value.
  assert_eq!(
    task.key().unwrap(),
    GcTask::new(org(), phys(), meta.version, task.enqueued_ts.get())
      .key()
      .unwrap()
  );
  assert_eq!(task.org_id.get(), org().get());
  assert_eq!(task.db_id.get(), db().get());
  assert_eq!(task.version.get(), meta.version);
  assert!(
    task_li
      .iter()
      .any(|task| task.version.get() != meta.version)
  );
  // The enqueue stamp is the complete commit TSO, not its truncated
  // millisecond part.
  let now = cluster.tso_one();
  assert!(task.enqueued_ts.get() <= now);
  assert!(task.enqueued_ts.get() > tso_physical_ms(now));
}
