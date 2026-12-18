//! Identifier, bound and group-start parsing helpers.

use anydb_valkey_queue::{AddId, Error, GroupStart, IdBound, StreamId, StreamReadId};

#[test]
fn identifier_parsing_helpers() {
  assert_eq!(StreamId::parse(b"12-34").unwrap(), StreamId::new(12, 34));
  assert_eq!(StreamId::parse(b"12").unwrap(), StreamId::new(12, 0));
  assert!(matches!(StreamId::parse(b"12-"), Err(Error::InvalidId)));
  assert!(matches!(StreamId::parse(b"-34"), Err(Error::InvalidId)));
  assert_eq!(AddId::parse(b"*").unwrap(), AddId::Auto);
  assert_eq!(AddId::parse(b"12-*").unwrap(), AddId::AutoSeq(12));
  assert_eq!(
    AddId::parse(b"12-34").unwrap(),
    AddId::Explicit(StreamId::new(12, 34))
  );
  assert_eq!(IdBound::parse(b"-").unwrap(), IdBound::Minus);
  assert_eq!(IdBound::parse(b"+").unwrap(), IdBound::Plus);
  assert_eq!(
    IdBound::parse(b"(12-34").unwrap(),
    IdBound::Excluded(StreamId::new(12, 34))
  );
  assert_eq!(
    IdBound::parse(b"12-34").unwrap(),
    IdBound::Included(StreamId::new(12, 34))
  );
  assert_eq!(GroupStart::parse(b"$").unwrap(), GroupStart::Last);
  assert_eq!(
    GroupStart::parse(b"1-2").unwrap(),
    GroupStart::Id(StreamId::new(1, 2))
  );
  assert_eq!(StreamReadId::parse(b"$").unwrap(), StreamReadId::Last);
  assert_eq!(
    StreamReadId::parse(b"1-2").unwrap(),
    StreamReadId::Id(StreamId::new(1, 2))
  );
}
