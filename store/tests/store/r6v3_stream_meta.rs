//! Versioned stream group and consumer metadata record decoding.

use anydb_valkey_store::{Error, consumer_meta_version, group_meta_version_li};

/// Version byte of one named metadata record.
const RECORD_VERSION: u8 = 1;

fn push_u64(out: &mut Vec<u8>, value: u64) {
  out.extend_from_slice(&value.to_be_bytes());
}

fn group_body(version: u64, consumer_version_li: &[u64]) -> Vec<u8> {
  let mut body = Vec::new();
  push_u64(&mut body, version);
  push_u64(&mut body, 10);
  push_u64(&mut body, 20);
  push_u64(&mut body, 0);
  push_u64(&mut body, 3);
  push_u64(&mut body, 1);
  let cnt = u32::try_from(consumer_version_li.len()).expect("consumer count");
  body.extend_from_slice(&cnt.to_be_bytes());
  for version in consumer_version_li {
    push_u64(&mut body, *version);
  }
  body
}

fn consumer_body(version: u64) -> Vec<u8> {
  let mut body = Vec::new();
  push_u64(&mut body, version);
  push_u64(&mut body, 30);
  push_u64(&mut body, 40);
  push_u64(&mut body, 2);
  body
}

fn named_record(name: &[u8], body: &[u8]) -> Vec<u8> {
  let len = u32::try_from(name.len()).expect("name length");
  let mut out = Vec::with_capacity(5 + name.len() + body.len());
  out.push(RECORD_VERSION);
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(name);
  out.extend_from_slice(body);
  out
}

fn legacy_record(extra: u32, name: &[u8], body: &[u8]) -> Vec<u8> {
  let len = u32::try_from(name.len()).expect("name length");
  let mut out = Vec::with_capacity(8 + name.len() + body.len());
  out.extend_from_slice(&extra.to_be_bytes());
  out.extend_from_slice(&len.to_be_bytes());
  out.extend_from_slice(name);
  out.extend_from_slice(body);
  out
}

#[test]
fn versioned_named_record_decodes_group_and_consumer() {
  let group = named_record(b"g", &group_body(7, &[11, 12]));
  assert_eq!(
    group_meta_version_li(&group).expect("group meta"),
    (7, vec![11, 12])
  );
  let empty_group = named_record(b"", &group_body(8, &[]));
  assert_eq!(
    group_meta_version_li(&empty_group).expect("empty group meta"),
    (8, Vec::new())
  );
  let consumer = named_record(b"\x00\xffc", &consumer_body(9));
  assert_eq!(consumer_meta_version(&consumer).expect("consumer meta"), 9);
  let empty_consumer = named_record(b"", &consumer_body(10));
  assert_eq!(
    consumer_meta_version(&empty_consumer).expect("empty consumer meta"),
    10
  );
}

#[test]
fn corrupt_and_legacy_named_record_rejected() {
  let legacy_group = legacy_record(0, b"g", &group_body(7, &[11]));
  assert!(matches!(
    group_meta_version_li(&legacy_group),
    Err(Error::CorruptMeta)
  ));
  let legacy_extra = legacy_record(5, b"g", &group_body(7, &[11]));
  assert!(matches!(
    group_meta_version_li(&legacy_extra),
    Err(Error::CorruptMeta)
  ));
  let legacy_consumer = legacy_record(0, b"c", &consumer_body(9));
  assert!(matches!(
    consumer_meta_version(&legacy_consumer),
    Err(Error::CorruptMeta)
  ));

  assert!(matches!(
    consumer_meta_version(&[]),
    Err(Error::CorruptMeta)
  ));
  assert!(matches!(
    consumer_meta_version(&[RECORD_VERSION, 0, 0]),
    Err(Error::CorruptMeta)
  ));
  let mut wrong_version = named_record(b"g", &group_body(7, &[]));
  wrong_version[0] = 2;
  assert!(matches!(
    group_meta_version_li(&wrong_version),
    Err(Error::CorruptMeta)
  ));
  let mut overrun = named_record(b"g", &consumer_body(9));
  overrun[1..5].copy_from_slice(&u32::MAX.to_be_bytes());
  assert!(matches!(
    consumer_meta_version(&overrun),
    Err(Error::CorruptMeta)
  ));
  let mut trailing_consumer = named_record(b"c", &consumer_body(9));
  trailing_consumer.push(0);
  assert!(matches!(
    consumer_meta_version(&trailing_consumer),
    Err(Error::CorruptMeta)
  ));
  let mut trailing_group = named_record(b"g", &group_body(7, &[11]));
  trailing_group.push(0);
  assert!(matches!(
    group_meta_version_li(&trailing_group),
    Err(Error::CorruptMeta)
  ));
  let mut bad_count_body = group_body(7, &[11]);
  let cnt_off = 48;
  bad_count_body[cnt_off..cnt_off + 4].copy_from_slice(&2_u32.to_be_bytes());
  let bad_count = named_record(b"g", &bad_count_body);
  assert!(matches!(
    group_meta_version_li(&bad_count),
    Err(Error::CorruptMeta)
  ));
}
