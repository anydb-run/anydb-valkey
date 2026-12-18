use anydb_valkey_repl::{Error, ReplBacklog};

#[test]
fn backlog_keeps_the_hard_byte_bound_and_advances_eviction() {
  let mut backlog = ReplBacklog::new(8).unwrap();
  assert!(backlog.is_empty());
  backlog.push(b"abcdefgh").unwrap();
  assert_eq!(backlog.len(), 8);
  assert_eq!(backlog.earliest_offset(), 0);
  assert_eq!(backlog.end_offset(), 8);
  backlog.push(b"ijkl").unwrap();
  assert_eq!(backlog.len(), 8);
  assert_eq!(backlog.earliest_offset(), 4);
  assert_eq!(backlog.slice_from(4), Some(b"efghijkl".to_vec()));
  assert_eq!(backlog.slice_from(12), Some(Vec::new()));
  assert_eq!(backlog.slice_from(3), None);
  assert_eq!(backlog.slice_from(13), None);
}

#[test]
fn a_chunk_larger_than_the_bound_keeps_only_its_tail() {
  let mut backlog = ReplBacklog::new(4).unwrap();
  backlog.push(b"0123456789ab").unwrap();
  assert_eq!(backlog.len(), 4);
  assert_eq!(backlog.earliest_offset(), 8);
  assert_eq!(backlog.end_offset(), 12);
  assert_eq!(backlog.slice_from(8), Some(b"89ab".to_vec()));
  assert_eq!(backlog.slice_from(7), None);
}

#[test]
fn ring_wraps_without_losing_order() {
  let mut backlog = ReplBacklog::new(5).unwrap();
  backlog.push(b"abc").unwrap();
  backlog.push(b"de").unwrap();
  backlog.push(b"fg").unwrap();
  assert_eq!(backlog.len(), 5);
  assert_eq!(backlog.earliest_offset(), 2);
  assert_eq!(backlog.slice_from(2), Some(b"cdefg".to_vec()));
  assert_eq!(backlog.slice_from(4), Some(b"efg".to_vec()));
}

#[test]
fn seek_and_clear_reset_history_without_moving_the_appended_offset() {
  let mut backlog = ReplBacklog::new(8).unwrap();
  backlog.push(b"abc").unwrap();
  backlog.clear();
  assert!(backlog.is_empty());
  assert_eq!(backlog.earliest_offset(), 3);
  assert_eq!(backlog.slice_from(3), Some(Vec::new()));
  backlog.seek(100);
  assert!(backlog.is_empty());
  assert_eq!(backlog.earliest_offset(), 100);
  assert_eq!(backlog.slice_from(100), Some(Vec::new()));
  assert_eq!(backlog.slice_from(99), None);
}

#[test]
fn zero_bound_and_offset_overflow_are_rejected() {
  assert!(matches!(ReplBacklog::new(0), Err(Error::Backlog)));
  let mut backlog = ReplBacklog::new(8).unwrap();
  backlog.seek(u64::MAX);
  assert!(matches!(backlog.push(b"x"), Err(Error::OffsetOverflow)));
}
