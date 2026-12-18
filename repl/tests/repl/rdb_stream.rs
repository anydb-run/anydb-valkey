use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{QueueCfg, ValkeyQueue};
use anydb_valkey_repl::{
  Crc64, Error, HashField, RDB_OPCODE_EOF, RDB_TYPE_HASH_2, RdbCfg, RdbStreamer, RdbVersion,
  RdbWriter, ReplPos, ReplicaAction, ReplicaApply, SnapshotBuf, SnapshotCursor, SnapshotEntry,
  SnapshotValue, StreamConsumer, StreamGroup, StreamId, StreamListpack, StreamPending,
  StreamRecord, ValkeyStoreApply, ZSetItem, crc64, encode_snapshot,
};
use anydb_valkey_store::{ValkeyKeyspace, ValkeyStore};
use hio::MockRuntime;
use hio_sync::AbortSource;

type HashBody = Vec<(Vec<u8>, Vec<u8>, Option<u64>)>;
type AuxPair = (Vec<u8>, Vec<u8>);
type EntryRow = (u64, Option<u64>, Vec<u8>, u8, Body);
type StreamRow<'a> = (i64, i64, i64, &'a [u8]);

#[derive(Debug, PartialEq)]
enum Body {
  String(Vec<u8>),
  List(Vec<Vec<u8>>),
  Set(Vec<Vec<u8>>),
  Hash(HashBody),
  ZSet(Vec<(Vec<u8>, f64)>),
  Stream {
    length: u64,
    group_cnt: u64,
    consumer_cnt: u64,
  },
}

struct Parsed {
  header: Vec<u8>,
  aux_li: Vec<AuxPair>,
  db_li: Vec<(u64, u64, u64)>,
  entry_li: Vec<EntryRow>,
  checksum: u64,
  computed: u64,
}

struct Reader<'a> {
  raw: &'a [u8],
  pos: usize,
}

impl<'a> Reader<'a> {
  fn new(raw: &'a [u8]) -> Self {
    Self { raw, pos: 0 }
  }

  fn u8(&mut self) -> u8 {
    let byte = self.raw[self.pos];
    self.pos += 1;
    byte
  }

  fn take(&mut self, len: usize) -> &'a [u8] {
    let end = self.pos + len;
    let slice = &self.raw[self.pos..end];
    self.pos = end;
    slice
  }

  fn u32(&mut self) -> u32 {
    let bytes: [u8; 4] = self.take(4).try_into().unwrap();
    u32::from_be_bytes(bytes)
  }

  fn u64(&mut self) -> u64 {
    let bytes: [u8; 8] = self.take(8).try_into().unwrap();
    u64::from_be_bytes(bytes)
  }

  fn le_u64(&mut self) -> u64 {
    let bytes: [u8; 8] = self.take(8).try_into().unwrap();
    u64::from_le_bytes(bytes)
  }

  fn len(&mut self) -> u64 {
    let first = self.u8();
    match first >> 6 {
      0 => u64::from(first & 0x3F),
      1 => (u64::from(first & 0x3F) << 8) | u64::from(self.u8()),
      2 => match first {
        0x80 => u64::from(self.u32()),
        0x81 => self.u64(),
        _ => panic!("unexpected length marker"),
      },
      _ => panic!("special string encoding is never written"),
    }
  }

  fn string(&mut self) -> Vec<u8> {
    let len = usize::try_from(self.len()).unwrap();
    self.take(len).to_vec()
  }

  fn id(&mut self) -> (u64, u64) {
    (self.len(), self.len())
  }
}

fn parse(raw: &[u8]) -> Parsed {
  let mut reader = Reader::new(raw);
  let header = reader.take(9).to_vec();
  let mut aux_li = Vec::new();
  let mut db_li = Vec::new();
  let mut entry_li = Vec::new();
  let mut db_id = 0_u64;
  let mut expire = None;
  loop {
    let opcode = reader.u8();
    if opcode == RDB_OPCODE_EOF {
      let body_end = reader.pos;
      let checksum = reader.le_u64();
      let computed = crc64(&raw[..body_end]);
      assert_eq!(reader.pos, raw.len());
      return Parsed {
        header,
        aux_li,
        db_li,
        entry_li,
        checksum,
        computed,
      };
    }
    match opcode {
      0xFA => aux_li.push((reader.string(), reader.string())),
      0xFB => {
        let db_size = reader.len();
        let expires_size = reader.len();
        db_li.push((db_id, db_size, expires_size));
      }
      0xFE => db_id = reader.len(),
      0xFC => expire = Some(reader.le_u64()),
      value_type => {
        let key = reader.string();
        let body = parse_body(&mut reader, value_type);
        entry_li.push((db_id, expire.take(), key, value_type, body));
      }
    }
  }
}

fn parse_body(reader: &mut Reader<'_>, value_type: u8) -> Body {
  match value_type {
    0 => Body::String(reader.string()),
    1 => {
      let cnt = reader.len();
      Body::List((0..cnt).map(|_| reader.string()).collect())
    }
    2 => {
      let cnt = reader.len();
      Body::Set((0..cnt).map(|_| reader.string()).collect())
    }
    4 => {
      let cnt = reader.len();
      Body::Hash(
        (0..cnt)
          .map(|_| (reader.string(), reader.string(), None))
          .collect(),
      )
    }
    5 => {
      let cnt = reader.len();
      Body::ZSet(
        (0..cnt)
          .map(|_| {
            (
              reader.string(),
              f64::from_le_bytes(reader.take(8).try_into().unwrap()),
            )
          })
          .collect(),
      )
    }
    19 | 21 => parse_stream(reader, value_type == 21),
    22 => {
      let cnt = reader.len();
      Body::Hash(
        (0..cnt)
          .map(|_| {
            let field = reader.string();
            let value = reader.string();
            let expire = reader.le_u64();
            // Valkey 9 writes -1 (u64::MAX) for a persistent field deadline.
            (field, value, (expire != u64::MAX).then_some(expire))
          })
          .collect(),
      )
    }
    other => panic!("unexpected RDB type {other}"),
  }
}

fn parse_stream(reader: &mut Reader<'_>, has_active_time: bool) -> Body {
  let listpack_cnt = reader.len();
  for _ in 0..listpack_cnt {
    let _id = reader.string();
    let _body = reader.string();
  }
  let length = reader.len();
  let _last_id = reader.id();
  let _first_id = reader.id();
  let _max_deleted_id = reader.id();
  let _entries_added = reader.len();
  let group_cnt = reader.len();
  let mut consumer_cnt = 0_u64;
  for _ in 0..group_cnt {
    let _name = reader.string();
    let _group_id = reader.id();
    let _entries_read = reader.len();
    let pending_cnt = reader.len();
    for _ in 0..pending_cnt {
      let _id = reader.take(16);
      let _delivery_time = reader.le_u64();
      let _delivery_count = reader.len();
    }
    let consumer_row_cnt = reader.len();
    consumer_cnt += consumer_row_cnt;
    for _ in 0..consumer_row_cnt {
      let _name = reader.string();
      let _seen_time = reader.le_u64();
      if has_active_time {
        let _active_time = reader.le_u64();
      }
      let pel_cnt = reader.len();
      for _ in 0..pel_cnt {
        let _id = reader.take(16);
      }
    }
  }
  Body::Stream {
    length,
    group_cnt,
    consumer_cnt,
  }
}

fn stream_record() -> StreamRecord {
  StreamRecord {
    listpack_li: vec![StreamListpack {
      id: StreamId::new(1, 0).to_wire(),
      body: b"listpack".to_vec(),
    }],
    length: 1,
    last_id: StreamId::new(1, 0),
    first_id: StreamId::new(1, 0),
    max_deleted_id: StreamId::new(0, 0),
    entries_added: 1,
    group_li: vec![StreamGroup {
      name: b"group".to_vec(),
      last_id: StreamId::new(1, 0),
      entries_read: 1,
      pending_li: vec![StreamPending {
        id: StreamId::new(1, 0),
        delivery_time_ms: 1_700_000_000_000,
        delivery_count: 2,
      }],
      consumer_li: vec![StreamConsumer {
        name: b"consumer".to_vec(),
        seen_time_ms: 1_700_000_000_000,
        active_time_ms: 1_700_000_000_001,
        pel_id_li: vec![StreamId::new(1, 0)],
      }],
    }],
  }
}

fn plain_entry_li() -> Vec<SnapshotEntry> {
  vec![
    SnapshotEntry {
      db_id: 0,
      key: b"str".to_vec(),
      expire_at_ms: Some(1_700_000_000_000),
      value: SnapshotValue::String(b"hello".to_vec()),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"hash".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Hash(vec![HashField {
        field: b"f1".to_vec(),
        value: b"v1".to_vec(),
        expire_at_ms: None,
      }]),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"set".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Set(vec![b"a".to_vec(), b"b".to_vec()]),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"zset".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::ZSet(vec![ZSetItem {
        member: b"m".to_vec(),
        score: 1.5,
      }]),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"list".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::List(vec![b"x".to_vec(), b"y".to_vec()]),
    },
    SnapshotEntry {
      db_id: 0,
      key: b"stream".to_vec(),
      expire_at_ms: None,
      value: SnapshotValue::Stream(Box::new(stream_record())),
    },
  ]
}

#[test]
fn crc64_matches_the_canonical_check_value() {
  assert_eq!(crc64(b"123456789"), 0xE9C6_D914_C4B8_D9CA);
  let mut state = Crc64::new();
  state.update(b"1234");
  state.update(b"56789");
  assert_eq!(state.digest(), crc64(b"123456789"));
}

#[test]
fn rdb_v11_frames_all_container_types_with_crc64() {
  let mut entry_li = plain_entry_li();
  entry_li[1].value = SnapshotValue::Hash(vec![
    HashField {
      field: b"f1".to_vec(),
      value: b"v1".to_vec(),
      expire_at_ms: None,
    },
    HashField {
      field: b"f2".to_vec(),
      value: b"v2".to_vec(),
      expire_at_ms: None,
    },
  ]);
  let raw = encode_snapshot(&entry_li, RdbVersion::V11, 6, 1).unwrap();
  let parsed = parse(&raw);
  assert_eq!(parsed.header, b"REDIS0011");
  assert_eq!(parsed.checksum, parsed.computed);
  assert_eq!(
    parsed.aux_li[0],
    (b"valkey-ver".to_vec(), b"9.0.0".to_vec())
  );
  assert_eq!(parsed.db_li, vec![(0, 6, 1)]);
  assert_eq!(parsed.entry_li.len(), 6);
  assert_eq!(
    parsed.entry_li[0].1,
    Some(1_700_000_000_000),
    "expiry opcode must prefix the string"
  );
  assert_eq!(parsed.entry_li[0].3, 0);
  assert_eq!(parsed.entry_li[0].4, Body::String(b"hello".to_vec()));
  assert_eq!(
    parsed.entry_li[1].3, 4,
    "the Redis-compatible dialect keeps the classic hash type"
  );
  assert_eq!(
    parsed.entry_li[1].4,
    Body::Hash(vec![
      (b"f1".to_vec(), b"v1".to_vec(), None),
      (b"f2".to_vec(), b"v2".to_vec(), None),
    ])
  );
  assert_eq!(
    parsed.entry_li[2].4,
    Body::Set(vec![b"a".to_vec(), b"b".to_vec()])
  );
  assert_eq!(parsed.entry_li[3].4, Body::ZSet(vec![(b"m".to_vec(), 1.5)]));
  assert_eq!(
    parsed.entry_li[4].4,
    Body::List(vec![b"x".to_vec(), b"y".to_vec()])
  );
  assert_eq!(parsed.entry_li[5].3, 21);
  assert_eq!(
    parsed.entry_li[5].4,
    Body::Stream {
      length: 1,
      group_cnt: 1,
      consumer_cnt: 1,
    }
  );
}

#[test]
fn valkey_81_marks_persistent_hash_fields_with_the_expiry_none_sentinel() {
  let entry_li = vec![SnapshotEntry {
    db_id: 0,
    key: b"hash".to_vec(),
    expire_at_ms: None,
    value: SnapshotValue::Hash(vec![
      HashField {
        field: b"f1".to_vec(),
        value: b"v1".to_vec(),
        expire_at_ms: None,
      },
      HashField {
        field: b"f2".to_vec(),
        value: b"v2".to_vec(),
        expire_at_ms: Some(1_700_000_000_123),
      },
    ]),
  }];
  let raw = encode_snapshot(&entry_li, RdbVersion::V81, 1, 0).unwrap();
  let parsed = parse(&raw);
  assert_eq!(parsed.header, b"VALKEY081");
  assert_eq!(parsed.entry_li[0].3, RDB_TYPE_HASH_2);
  assert_eq!(
    parsed.entry_li[0].4,
    Body::Hash(vec![
      (b"f1".to_vec(), b"v1".to_vec(), None),
      (b"f2".to_vec(), b"v2".to_vec(), Some(1_700_000_000_123)),
    ])
  );
  assert!(
    raw
      .windows(8)
      .any(|window| window == u64::MAX.to_le_bytes()),
    "a persistent field must be encoded as -1, not epoch zero"
  );
}

#[test]
fn valkey_80_writes_the_valkey_magic_and_hash2() {
  let entry_li = vec![SnapshotEntry {
    db_id: 0,
    key: b"hash".to_vec(),
    expire_at_ms: None,
    value: SnapshotValue::Hash(vec![HashField {
      field: b"f".to_vec(),
      value: b"v".to_vec(),
      expire_at_ms: Some(1_700_000_000_123),
    }]),
  }];
  let raw = encode_snapshot(&entry_li, RdbVersion::V80, 1, 0).unwrap();
  let parsed = parse(&raw);
  assert_eq!(parsed.header, b"VALKEY080");
  assert_eq!(parsed.checksum, parsed.computed);
  assert_eq!(parsed.entry_li[0].3, RDB_TYPE_HASH_2);
}

#[test]
fn redis_11_rejects_hash_field_deadlines() {
  let entry = SnapshotEntry {
    db_id: 0,
    key: b"hash".to_vec(),
    expire_at_ms: None,
    value: SnapshotValue::Hash(vec![HashField {
      field: b"f".to_vec(),
      value: b"v".to_vec(),
      expire_at_ms: Some(1),
    }]),
  };
  assert!(matches!(
    encode_snapshot(&[entry], RdbVersion::V11, 1, 0),
    Err(Error::Rdb(_))
  ));
}

#[test]
fn rdb_v10_uses_the_v10_stream_layout() {
  let raw = encode_snapshot(&plain_entry_li(), RdbVersion::V10, 6, 1).unwrap();
  let parsed = parse(&raw);
  assert_eq!(parsed.header, b"REDIS0010");
  assert_eq!(parsed.checksum, parsed.computed);
  assert_eq!(
    parsed.entry_li[1].3, 4,
    "plain hashes keep the classic type"
  );
  assert_eq!(parsed.entry_li[5].3, 19);
  assert_eq!(
    parsed.entry_li[5].4,
    Body::Stream {
      length: 1,
      group_cnt: 1,
      consumer_cnt: 1,
    }
  );
}

#[test]
fn rdb_v10_rejects_hash_field_deadlines() {
  let entry = SnapshotEntry {
    db_id: 0,
    key: b"hash".to_vec(),
    expire_at_ms: None,
    value: SnapshotValue::Hash(vec![HashField {
      field: b"f".to_vec(),
      value: b"v".to_vec(),
      expire_at_ms: Some(1),
    }]),
  };
  assert!(matches!(
    encode_snapshot(&[entry], RdbVersion::V10, 1, 0),
    Err(Error::Rdb(_))
  ));
}

#[test]
fn a_rejected_hash_entry_leaves_no_dangling_expiry() {
  let mut writer = RdbWriter::new(RdbVersion::V10);
  let before = writer.len();
  let entry = SnapshotEntry {
    db_id: 0,
    key: b"hash".to_vec(),
    expire_at_ms: Some(1),
    value: SnapshotValue::Hash(vec![HashField {
      field: b"f".to_vec(),
      value: b"v".to_vec(),
      expire_at_ms: Some(1),
    }]),
  };
  assert!(matches!(writer.entry(&entry), Err(Error::Rdb(_))));
  assert_eq!(
    writer.len(),
    before,
    "a rejected entry must not write its expiry opcode"
  );
}

#[test]
fn streamer_emits_bounded_chunks_equal_to_the_oneshot_frame() {
  let entry_li: Vec<SnapshotEntry> = (0..200_u64)
    .map(|index| SnapshotEntry {
      db_id: 0,
      key: format!("key:{index}").into_bytes(),
      expire_at_ms: None,
      value: SnapshotValue::String(format!("value:{index}").into_bytes()),
    })
    .collect();
  let expected = encode_snapshot(&entry_li, RdbVersion::V11, 200, 0).unwrap();
  let cursor = SnapshotBuf::new(entry_li);
  let cfg = RdbCfg::new(RdbVersion::V11, 64).with_hint(200, 0);
  let source = AbortSource::new();
  let mut streamer = RdbStreamer::new(cursor, cfg, source.token());
  let mut chunk_li = Vec::new();
  while let Some(chunk) = streamer.next_chunk().unwrap() {
    chunk_li.push(chunk);
  }
  assert!(chunk_li.len() > 1, "the snapshot must be split into chunks");
  let mut joined = Vec::new();
  for chunk in &chunk_li {
    assert!(
      chunk.len() <= 64 + 64,
      "a chunk may only exceed the bound by one record"
    );
    joined.extend_from_slice(chunk);
  }
  assert_eq!(joined, expected);
  assert!(streamer.is_done());
  assert!(streamer.next_chunk().unwrap().is_none());
}

#[test]
fn streamer_stops_on_cancel_and_abort() {
  let entry_li: Vec<SnapshotEntry> = (0..64_u64)
    .map(|index| SnapshotEntry {
      db_id: 0,
      key: format!("key:{index}").into_bytes(),
      expire_at_ms: None,
      value: SnapshotValue::String(b"value".to_vec()),
    })
    .collect();
  let source = AbortSource::new();
  let mut streamer = RdbStreamer::new(
    SnapshotBuf::new(entry_li.clone()),
    RdbCfg::new(RdbVersion::V11, 32),
    source.token(),
  );
  assert!(streamer.next_chunk().unwrap().is_some());
  streamer.cancel();
  assert!(streamer.next_chunk().unwrap().is_none());

  let source = AbortSource::new();
  source.abort();
  let mut aborted = RdbStreamer::new(
    SnapshotBuf::new(entry_li),
    RdbCfg::new(RdbVersion::V11, 32),
    source.token(),
  );
  assert!(matches!(aborted.next_chunk(), Err(Error::Canceled)));
}

#[test]
fn snapshot_list_reports_hints_and_watermark() {
  let cursor = SnapshotBuf::new(plain_entry_li()).with_ts(Tso::new(9));
  assert_eq!(cursor.db_size(), 6);
  assert_eq!(cursor.expires_size(), 1);
  assert_eq!(cursor.snapshot_ts(), Tso::new(9));
}

#[test]
fn hash_field_deadline_above_the_signed_range_is_rejected() {
  let entry = SnapshotEntry {
    db_id: 0,
    key: b"hash".to_vec(),
    expire_at_ms: None,
    value: SnapshotValue::Hash(vec![HashField {
      field: b"f".to_vec(),
      value: b"v".to_vec(),
      expire_at_ms: Some(i64::MAX as u64 + 1),
    }]),
  };
  assert!(matches!(
    encode_snapshot(&[entry], RdbVersion::V81, 1, 0),
    Err(Error::Rdb(_))
  ));
}

#[test]
fn valkey_version_aux_tracks_the_snapshot_dialect() {
  for (version, expected) in [(RdbVersion::V80, b"9.0.0"), (RdbVersion::V81, b"9.2.0")] {
    let raw = encode_snapshot(&[], version, 0, 0).unwrap();
    let parsed = parse(&raw);
    assert_eq!(
      parsed.aux_li[0],
      (b"valkey-ver".to_vec(), expected.to_vec())
    );
  }
}

fn applier(cluster: &MockCluster) -> ValkeyStoreApply<MockTiKvClient> {
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store_client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let queue_client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(
    store_client,
    keyspace.clone(),
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .unwrap();
  let queue = ValkeyQueue::new(
    queue_client,
    keyspace,
    OrgId::new(1),
    DatabaseId::new(2),
    QueueCfg::default(),
  )
  .unwrap();
  ValkeyStoreApply::new(store, queue, ReplPos::default()).unwrap()
}

/// Builds one stream listpack with an explicit header and shared-field rows.
fn stream_listpack(
  primary: StreamId,
  live: i64,
  deleted: i64,
  row_li: &[StreamRow<'_>],
) -> StreamListpack {
  let mut body = Vec::new();
  lp_push(&mut body, &lp_int(live));
  lp_push(&mut body, &lp_int(deleted));
  lp_push(&mut body, &lp_int(1));
  lp_push(&mut body, &lp_str(b"f"));
  lp_push(&mut body, &lp_int(0));
  for (flags, ms_delta, seq_delta, value) in row_li {
    lp_push(&mut body, &lp_int(*flags));
    lp_push(&mut body, &lp_int(*ms_delta));
    lp_push(&mut body, &lp_int(*seq_delta));
    lp_push(&mut body, &lp_str(value));
    lp_push(&mut body, &lp_int(4));
  }
  body.push(0xFF);
  let mut out = Vec::with_capacity(body.len() + 6);
  out.extend_from_slice(&u32::try_from(body.len() + 6).unwrap().to_le_bytes());
  out.extend_from_slice(&u16::MAX.to_le_bytes());
  out.extend_from_slice(&body);
  StreamListpack {
    id: primary.to_wire(),
    body: out,
  }
}

fn lp_int(value: i64) -> Vec<u8> {
  let mut out = Vec::with_capacity(9);
  out.push(0xF4);
  out.extend_from_slice(&value.to_le_bytes());
  out
}

fn lp_str(value: &[u8]) -> Vec<u8> {
  assert!(value.len() < 64);
  let mut out = Vec::with_capacity(value.len() + 1);
  out.push(0x80 | u8::try_from(value.len()).unwrap());
  out.extend_from_slice(value);
  out
}

fn lp_push(body: &mut Vec<u8>, element: &[u8]) {
  body.extend_from_slice(element);
  assert!(element.len() < 128);
  body.push(u8::try_from(element.len()).unwrap());
}

#[test]
fn malformed_stream_listpack_frames_are_rejected() {
  let row = (2_i64, 0_i64, 0_i64, b"a".as_slice());
  let unknown_flag = (4_i64, 0_i64, 0_i64, b"a".as_slice());
  let ms_underflow = (2_i64, -11_i64, 0_i64, b"a".as_slice());
  let seq_underflow = (2_i64, 0_i64, -6_i64, b"a".as_slice());
  for (live, deleted, row_li) in [
    (-1, 0, vec![row]),
    (1, -1, vec![row]),
    (1, 0, vec![unknown_flag]),
    (2, 0, vec![row]),
    (1, 1, vec![row]),
    (1, 0, vec![ms_underflow]),
    (1, 0, vec![seq_underflow]),
  ] {
    let runtime = MockRuntime::new().expect("mock runtime");
    runtime.block_on(async {
      let cluster = MockCluster::new();
      let mut applier = applier(&cluster);
      let value = SnapshotValue::Stream(Box::new(StreamRecord {
        listpack_li: vec![stream_listpack(
          StreamId::new(10, 5),
          live,
          deleted,
          &row_li,
        )],
        length: 1,
        last_id: StreamId::new(10, 5),
        first_id: StreamId::new(10, 5),
        max_deleted_id: StreamId::default(),
        entries_added: 1,
        group_li: Vec::new(),
      }));
      assert!(
        matches!(
          applier
            .apply(ReplicaAction::Snapshot(SnapshotEntry {
              db_id: 2,
              key: b"st".to_vec(),
              expire_at_ms: None,
              value,
            }))
            .await,
          Err(Error::Corrupt)
        ),
        "live={live} deleted={deleted} must be rejected"
      );
    });
  }
}
