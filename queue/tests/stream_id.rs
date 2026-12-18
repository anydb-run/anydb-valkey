use anydb_valkey_queue::{AddId, IdBound, StreamId, StreamReadId};

#[test]
fn bare_milliseconds_parse_as_zero_sequence() {
  // The whole-number cases flow through the shared `anydb_base` parser that
  // the stream module reuses, so an empty or non-numeric identifier errors.
  assert_eq!(StreamId::parse(b"0").unwrap(), StreamId::ZERO);
  assert_eq!(StreamId::parse(b"42").unwrap(), StreamId::new(42, 0));
  assert_eq!(StreamId::parse(b"42-7").unwrap(), StreamId::new(42, 7));
  assert!(StreamId::parse(b"").is_err());
  assert!(StreamId::parse(b"4x").is_err());
}

#[test]
fn shorthand_flows_through_every_id_wrapper() {
  assert_eq!(
    AddId::parse(b"5").unwrap(),
    AddId::Explicit(StreamId::new(5, 0))
  );
  assert_eq!(
    StreamReadId::parse(b"9").unwrap(),
    StreamReadId::Id(StreamId::new(9, 0))
  );
  assert_eq!(
    IdBound::parse(b"(7").unwrap(),
    IdBound::Excluded(StreamId::new(7, 0))
  );
  assert_eq!(IdBound::parse(b"-").unwrap(), IdBound::Minus);
  assert_eq!(IdBound::parse(b"+").unwrap(), IdBound::Plus);
}
