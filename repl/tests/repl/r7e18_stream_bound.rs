//! Stream restore length bounds and stream snapshot round-trip checks.

use anydb_valkey_queue::{
  StreamEntry as QueueStreamEntry, StreamId as QueueStreamId, StreamSnapshot,
};
use anydb_valkey_repl::{
  DumpError, Error, RdbVersion, SnapshotEntry, SnapshotValue, StreamId, StreamRecord,
  decode_dump_value, decode_snapshot, encode_dump_value, encode_snapshot, stream_record_of,
  stream_restore_of,
};

fn huge_stream_record() -> StreamRecord {
  StreamRecord {
    listpack_li: Vec::new(),
    length: u64::MAX,
    last_id: StreamId::new(0, 0),
    first_id: StreamId::new(0, 0),
    max_deleted_id: StreamId::new(0, 0),
    entries_added: 0,
    group_li: Vec::new(),
  }
}

#[test]
fn stream_restore_rejects_huge_length_without_allocating() {
  let record = huge_stream_record();
  assert!(matches!(stream_restore_of(&record), Err(Error::Corrupt)));
}

#[test]
fn dump_stream_rejects_huge_length() {
  let payload = encode_dump_value(&SnapshotValue::Stream(Box::new(huge_stream_record()))).unwrap();
  assert_eq!(decode_dump_value(&payload), Err(DumpError::Format));
}

#[test]
fn rdb_stream_rejects_huge_length() {
  let entry = SnapshotEntry {
    db_id: 0,
    key: b"st".to_vec(),
    expire_at_ms: None,
    value: SnapshotValue::Stream(Box::new(huge_stream_record())),
  };
  let raw = encode_snapshot(&[entry], RdbVersion::V11, 1, 0).unwrap();
  assert!(matches!(decode_snapshot(&raw), Err(Error::Corrupt)));
}

#[test]
fn stream_snapshot_round_trips_through_rdb() {
  let snap = StreamSnapshot {
    entry_li: vec![
      QueueStreamEntry {
        id: QueueStreamId::new(1, 0),
        field_li: vec![b"f".to_vec(), b"a".to_vec()],
        deleted: false,
      },
      QueueStreamEntry {
        id: QueueStreamId::new(2, 0),
        field_li: vec![b"f".to_vec(), b"b".to_vec()],
        deleted: false,
      },
    ],
    length: 2,
    first_id: QueueStreamId::new(1, 0),
    last_id: QueueStreamId::new(2, 0),
    max_deleted_id: QueueStreamId::ZERO,
    entries_added: 2,
    group_li: Vec::new(),
  };
  let record = stream_record_of(&snap).unwrap();
  let payload = encode_dump_value(&SnapshotValue::Stream(Box::new(record))).unwrap();
  let SnapshotValue::Stream(decoded) = decode_dump_value(&payload).unwrap() else {
    panic!("dump must decode back to a stream");
  };
  let restored = stream_restore_of(&decoded).unwrap();
  assert_eq!(restored.length, snap.length);
  assert_eq!(restored.last_id, snap.last_id);
  assert_eq!(restored.max_deleted_id, snap.max_deleted_id);
  assert_eq!(restored.entries_added, snap.entries_added);
  assert_eq!(restored.entry_li, snap.entry_li);
}
