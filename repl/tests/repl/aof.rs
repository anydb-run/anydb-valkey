//! AOF export/replay round trip, cancellation and malformed payload rejection.

use core::result::Result as CoreResult;
use std::time::{Duration, Instant};

use anydb_base::TimeoutBudget;
use anydb_valkey_proto::{RespFrame, RespVersion, encode_vec};
use anydb_valkey_repl::{
  AofEntry, AofReader, AofStreamEntry, AofStreamField, AofValue, AofWriter, Error, HashField,
  StreamId, ZSetItem,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

fn sample_li() -> Vec<AofEntry> {
  vec![
    AofEntry::Delete {
      db_id: 0,
      key: b"gone".to_vec(),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"str".to_vec(),
      expire_at_ms: Some(1_700_000_000_000),
      value: AofValue::String(b"hello".to_vec()),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"hash".to_vec(),
      expire_at_ms: None,
      value: AofValue::Hash(vec![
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
    },
    AofEntry::Put {
      db_id: 0,
      key: b"list".to_vec(),
      expire_at_ms: None,
      value: AofValue::List(vec![b"a".to_vec(), b"b".to_vec()]),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"set".to_vec(),
      expire_at_ms: None,
      value: AofValue::Set(vec![b"x".to_vec(), b"y".to_vec()]),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"zset".to_vec(),
      expire_at_ms: None,
      value: AofValue::ZSet(vec![
        ZSetItem {
          member: b"m1".to_vec(),
          score: 1.5,
        },
        ZSetItem {
          member: b"m2".to_vec(),
          score: -2.0,
        },
      ]),
    },
    AofEntry::Put {
      db_id: 0,
      key: b"stream".to_vec(),
      expire_at_ms: Some(1_700_000_000_500),
      value: AofValue::Stream(vec![
        AofStreamEntry {
          id: StreamId::new(1, 0),
          field_li: vec![AofStreamField {
            field: b"f".to_vec(),
            value: b"v".to_vec(),
          }],
        },
        AofStreamEntry {
          id: StreamId::new(2, 0),
          field_li: vec![AofStreamField {
            field: b"f".to_vec(),
            value: b"w".to_vec(),
          }],
        },
      ]),
    },
    AofEntry::Put {
      db_id: 3,
      key: b"other".to_vec(),
      expire_at_ms: None,
      value: AofValue::String(b"db3".to_vec()),
    },
  ]
}

fn read_all(raw: &[u8]) -> CoreResult<(Vec<AofEntry>, u64), Error> {
  let source = AbortSource::new();
  let mut reader = AofReader::new(raw);
  let mut entry_li = Vec::new();
  while let Some(entry) = reader.next_entry(TimeoutBudget::empty(), &source.token())? {
    entry_li.push(entry);
  }
  Ok((entry_li, reader.db_id()))
}

#[test]
fn aof_round_trips_every_command_family_across_databases() {
  let entry_li = sample_li();
  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  for entry in &entry_li {
    writer
      .write(entry, TimeoutBudget::empty(), &source.token())
      .unwrap();
  }
  let raw = writer.take();
  assert!(raw.windows(6).any(|window| window == b"SELECT"));
  assert!(raw.windows(10).any(|window| window == b"HPEXPIREAT"));
  assert!(raw.windows(4).any(|window| window == b"XADD"));
  assert!(writer.is_empty());
  let (decoded, db_id) = read_all(&raw).unwrap();
  assert_eq!(decoded, entry_li);
  assert_eq!(db_id, 3);
  assert_eq!(decoded[0].db_id(), 0);
  assert_eq!(decoded[0].key(), b"gone");
}

#[test]
fn writer_emits_select_only_once_per_database_run() {
  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  let entry_li = sample_li();
  writer
    .write(&entry_li[1], TimeoutBudget::empty(), &source.token())
    .unwrap();
  writer
    .write(&entry_li[2], TimeoutBudget::empty(), &source.token())
    .unwrap();
  assert_eq!(
    writer
      .take()
      .windows(6)
      .filter(|window| *window == b"SELECT")
      .count(),
    1
  );
}

#[test]
fn cancellation_and_timeout_stop_both_sides() {
  let entry_li = sample_li();
  let source = AbortSource::new();
  source.abort();
  let mut writer = AofWriter::new();
  assert!(matches!(
    writer.write(&entry_li[0], TimeoutBudget::empty(), &source.token()),
    Err(Error::Canceled)
  ));
  let mut reader = AofReader::new(b"");
  assert!(matches!(
    reader.next_entry(TimeoutBudget::empty(), &source.token()),
    Err(Error::Canceled)
  ));

  let source = AbortSource::new();
  let past = Instant::now() - Duration::from_secs(1);
  let expired = TimeoutBudget::new(Some(past), None, None);
  assert!(matches!(
    writer.write(&entry_li[0], expired, &source.token()),
    Err(Error::Timeout)
  ));
  assert!(matches!(
    reader.next_entry(expired, &source.token()),
    Err(Error::Timeout)
  ));
}

#[test]
fn truncated_and_unknown_payload_is_rejected() {
  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  for entry in sample_li() {
    writer
      .write(&entry, TimeoutBudget::empty(), &source.token())
      .unwrap();
  }
  let raw = writer.take();
  let mut reader = AofReader::new(&raw[..raw.len() - 3]);
  let mut outcome = Ok(());
  loop {
    match reader.next_entry(TimeoutBudget::empty(), &source.token()) {
      Ok(Some(_)) => {}
      Ok(None) => break,
      Err(err) => {
        outcome = Err(err);
        break;
      }
    }
  }
  assert!(matches!(outcome, Err(Error::Corrupt)));
}

#[test]
fn malformed_commands_fail_with_corrupt() {
  let source = AbortSource::new();
  let budget = TimeoutBudget::empty();
  let abort = source.token();
  let cases: &[&[&[u8]]] = &[
    &[b"NOPE"],
    &[b"HPEXPIREAT", b"k", b"1", b"FIELDS", b"1", b"f"],
    &[b"HPEXPIREAT", b"k", b"1", b"FIELDS", b"2", b"f"],
    &[b"ZADD", b"k", b"1.0"],
    &[b"ZADD", b"k", b"nan", b"m"],
    &[b"XADD", b"k", b"broken", b"f", b"v"],
    &[b"PEXPIREAT", b"other", b"1"],
    &[b"SET", b"k"],
  ];
  for arg_li in cases {
    let raw = command(arg_li);
    let mut reader = AofReader::new(&raw);
    assert!(
      matches!(reader.next_entry(budget, &abort), Err(Error::Corrupt)),
      "case {arg_li:?} must be rejected"
    );
  }
  let mut reader = AofReader::new(b"+OK\r\n");
  assert!(matches!(
    reader.next_entry(budget, &abort),
    Err(Error::Corrupt)
  ));
}

#[test]
fn nan_sorted_set_score_is_rejected_by_the_writer() {
  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  let entry = AofEntry::Put {
    db_id: 0,
    key: b"zset".to_vec(),
    expire_at_ms: None,
    value: AofValue::ZSet(vec![ZSetItem {
      member: b"m".to_vec(),
      score: f64::NAN,
    }]),
  };
  assert!(matches!(
    writer.write(&entry, TimeoutBudget::empty(), &source.token()),
    Err(Error::Aof("NaN sorted-set score"))
  ));
}

type DedupCase = (Vec<&'static [u8]>, AofEntry);

fn to_arg_li(arg_li: &[&'static [u8]]) -> Vec<&'static [u8]> {
  arg_li.to_vec()
}

#[test]
fn single_command_and_cross_command_duplicates_collapse() {
  let source = AbortSource::new();
  let budget = TimeoutBudget::empty();
  let abort = source.token();
  let cases: Vec<DedupCase> = vec![
    (
      to_arg_li(&[b"HSET", b"k", b"f", b"1", b"f", b"2"]),
      AofEntry::Put {
        db_id: 0,
        key: b"k".to_vec(),
        expire_at_ms: None,
        value: AofValue::Hash(vec![HashField {
          field: b"f".to_vec(),
          value: b"2".to_vec(),
          expire_at_ms: None,
        }]),
      },
    ),
    (
      to_arg_li(&[b"HSET", b"k", b"a", b"1", b"a", b"2", b"b", b"3"]),
      AofEntry::Put {
        db_id: 0,
        key: b"k".to_vec(),
        expire_at_ms: None,
        value: AofValue::Hash(vec![
          HashField {
            field: b"a".to_vec(),
            value: b"2".to_vec(),
            expire_at_ms: None,
          },
          HashField {
            field: b"b".to_vec(),
            value: b"3".to_vec(),
            expire_at_ms: None,
          },
        ]),
      },
    ),
    (
      to_arg_li(&[b"SADD", b"k", b"a", b"a", b"b"]),
      AofEntry::Put {
        db_id: 0,
        key: b"k".to_vec(),
        expire_at_ms: None,
        value: AofValue::Set(vec![b"a".to_vec(), b"b".to_vec()]),
      },
    ),
    (
      to_arg_li(&[b"ZADD", b"k", b"1", b"m", b"2", b"m", b"3", b"n"]),
      AofEntry::Put {
        db_id: 0,
        key: b"k".to_vec(),
        expire_at_ms: None,
        value: AofValue::ZSet(vec![
          ZSetItem {
            member: b"m".to_vec(),
            score: 2.0,
          },
          ZSetItem {
            member: b"n".to_vec(),
            score: 3.0,
          },
        ]),
      },
    ),
  ];
  for (arg_li, expected) in cases {
    let raw = command(&arg_li);
    let mut reader = AofReader::new(&raw);
    assert_eq!(reader.next_entry(budget, &abort).unwrap(), Some(expected));
  }

  let mut raw = command(&[b"HSET", b"k", b"a", b"1"]);
  raw.extend_from_slice(&command(&[b"HSET", b"k", b"a", b"2", b"b", b"3"]));
  let mut reader = AofReader::new(&raw);
  let entry = reader.next_entry(budget, &abort).unwrap().unwrap();
  assert_eq!(
    entry,
    AofEntry::Put {
      db_id: 0,
      key: b"k".to_vec(),
      expire_at_ms: None,
      value: AofValue::Hash(vec![
        HashField {
          field: b"a".to_vec(),
          value: b"2".to_vec(),
          expire_at_ms: None,
        },
        HashField {
          field: b"b".to_vec(),
          value: b"3".to_vec(),
          expire_at_ms: None,
        },
      ]),
    }
  );
}

#[test]
fn empty_or_invalid_record_never_emits_select() {
  let source = AbortSource::new();
  let budget = TimeoutBudget::empty();
  let abort = source.token();
  let mut writer = AofWriter::new();
  let empty = AofEntry::Put {
    db_id: 5,
    key: b"list".to_vec(),
    expire_at_ms: Some(1),
    value: AofValue::List(Vec::new()),
  };
  writer.write(&empty, budget, &abort).unwrap();
  assert!(writer.is_empty(), "an empty container emits no command");

  let invalid = AofEntry::Put {
    db_id: 6,
    key: b"zset".to_vec(),
    expire_at_ms: None,
    value: AofValue::ZSet(vec![ZSetItem {
      member: b"m".to_vec(),
      score: f64::NAN,
    }]),
  };
  assert!(matches!(
    writer.write(&invalid, budget, &abort),
    Err(Error::Aof("NaN sorted-set score"))
  ));
  assert!(
    writer.is_empty(),
    "a rejected record must not emit SELECT or pollute the buffer"
  );

  let valid = AofEntry::Delete {
    db_id: 0,
    key: b"gone".to_vec(),
  };
  writer.write(&valid, budget, &abort).unwrap();
  let (decoded, db_id) = read_all(&writer.take()).unwrap();
  assert_eq!(db_id, 0, "the rejected databases must not leak into SELECT");
  assert_eq!(decoded, vec![valid]);
}

fn command(arg_li: &[&[u8]]) -> Vec<u8> {
  let element_li = arg_li
    .iter()
    .map(|arg| RespFrame::Bulk(Some(*arg)))
    .collect();
  encode_vec(&RespFrame::Array(Some(element_li)), RespVersion::Resp2).unwrap()
}

#[test]
fn cpu_limit_interrupts_aof_replay() {
  use core::cell::Cell;
  use std::num::NonZeroU32;

  use anydb_base::{
    Error as BaseError,
    cpu::{CpuClock, CpuMeter},
  };

  struct StepClock;

  thread_local! {
    static TICK: Cell<u64> = const { Cell::new(0) };
  }

  impl CpuClock for StepClock {
    fn thread_ns() -> anydb_base::Result<u64> {
      TICK.with(|tick| {
        let next = tick.get().saturating_add(1_000_000);
        tick.set(next);
        Ok(next)
      })
    }
  }

  let source = AbortSource::new();
  let mut writer = AofWriter::new();
  for idx in 0..32_u32 {
    writer
      .write(
        &AofEntry::Delete {
          db_id: 0,
          key: format!("k{idx}").into_bytes(),
        },
        TimeoutBudget::empty(),
        &source.token(),
      )
      .unwrap();
  }
  let raw = writer.take();
  let runtime = MockRuntime::new().expect("mock runtime");
  let mut meter = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(1));
  let err = runtime
    .block_on(meter.track(async {
      let mut reader = AofReader::new(&raw);
      loop {
        match reader.next_entry(TimeoutBudget::empty(), &source.token())? {
          Some(_) => {}
          None => return Ok::<(), Error>(()),
        }
      }
    }))
    .unwrap()
    .unwrap_err();
  assert!(matches!(err, Error::Base(BaseError::CpuLimit)), "{err:?}");
  assert!(meter.used_ns() >= 1_000_000);
}
