//! Aggregate, bulk and verbatim caps plus fragmented-buffer behavior.

use anydb_valkey_proto::{
  Error, MAX_AGGREGATE_LEN, MAX_BULK_LEN, MAX_DEPTH, RespDecoder, RespFrame,
};

fn next(raw: &[u8]) -> Result<Option<RespFrame<'_>>, Error> {
  RespDecoder::new(raw).next_frame()
}

#[test]
fn truncated_aggregate_reports_incomplete() {
  for raw in [
    b"*100\r\n".as_slice(),
    b"%100\r\n".as_slice(),
    b"~100\r\n".as_slice(),
    b">100\r\n".as_slice(),
  ] {
    let mut decoder = RespDecoder::new(raw);
    assert!(
      matches!(decoder.next_frame(), Err(Error::Incomplete)),
      "{raw:?}"
    );
    assert_eq!(decoder.position(), 0);
  }
}

#[test]
fn partially_filled_aggregate_waits_for_the_rest() {
  let raw = b"*3\r\n$3\r\nGET\r\n";
  let mut decoder = RespDecoder::new(raw);
  assert!(matches!(decoder.next_frame(), Err(Error::Incomplete)));
  assert_eq!(decoder.position(), 0);

  let complete = b"*3\r\n$3\r\nGET\r\n$1\r\nk\r\n$1\r\nv\r\n";
  let frame = next(complete).unwrap().unwrap();
  assert_eq!(
    frame,
    RespFrame::Array(Some(vec![
      RespFrame::Bulk(Some(b"GET")),
      RespFrame::Bulk(Some(b"k")),
      RespFrame::Bulk(Some(b"v")),
    ]))
  );
}

#[test]
fn aggregate_ceiling_is_rejected_before_allocation() {
  for header in [b"*", b"%", b"~", b">"] {
    let mut raw = header.to_vec();
    raw.extend_from_slice((MAX_AGGREGATE_LEN + 1).to_string().as_bytes());
    raw.extend_from_slice(b"\r\n");
    assert!(
      matches!(next(&raw), Err(Error::Length)),
      "{}",
      String::from_utf8_lossy(&raw)
    );
  }
}

#[test]
fn null_length_is_only_minus_one() {
  assert_eq!(next(b"$-1\r\n").unwrap().unwrap(), RespFrame::Bulk(None));
  assert_eq!(next(b"*-1\r\n").unwrap().unwrap(), RespFrame::Array(None));
  assert_eq!(next(b"%-1\r\n").unwrap().unwrap(), RespFrame::Map(None));
  assert!(matches!(next(b"$-2\r\n"), Err(Error::Length)));
  assert!(matches!(next(b"*-2\r\n"), Err(Error::Length)));
  assert!(matches!(next(b"%-2\r\n"), Err(Error::Length)));
}

#[test]
fn bulk_ceiling_is_rejected_before_allocation() {
  let raw = format!("${}\r\n", MAX_BULK_LEN + 1);
  assert!(matches!(next(raw.as_bytes()), Err(Error::Length)));
  let raw = format!("${}\r\n", MAX_BULK_LEN);
  assert!(matches!(next(raw.as_bytes()), Err(Error::Incomplete)));
}

#[test]
fn verbatim_requires_a_format_tag_and_colon() {
  assert!(matches!(next(b"=2\r\nab\r\n"), Err(Error::Length)));
  assert!(matches!(next(b"=4\r\nabcd\r\n"), Err(Error::Length)));
  assert!(matches!(next(b"=-1\r\n"), Err(Error::Length)));
  assert_eq!(
    next(b"=8\r\ntxt:body\r\n").unwrap().unwrap(),
    RespFrame::Verbatim(b"txt:body")
  );
  assert_eq!(
    next(b"=4\r\ntxt:\r\n").unwrap().unwrap(),
    RespFrame::Verbatim(b"txt:")
  );
}

#[test]
fn blob_error_is_length_prefixed_text() {
  assert_eq!(
    next(b"!11\r\nERR unknown\r\n").unwrap().unwrap(),
    RespFrame::BlobError(b"ERR unknown")
  );
  assert!(matches!(next(b"!-1\r\n"), Err(Error::Length)));
}

#[test]
fn nesting_beyond_the_limit_is_rejected() {
  let mut raw = Vec::new();
  for _ in 0..=MAX_DEPTH {
    raw.extend_from_slice(b"*1\r\n");
  }
  raw.extend_from_slice(b":1\r\n");
  assert!(matches!(next(&raw), Err(Error::Depth)));
}

#[test]
fn integer_is_strict_decimal() {
  assert_eq!(next(b":-42\r\n").unwrap().unwrap(), RespFrame::Integer(-42));
  assert_eq!(
    next(b":9223372036854775807\r\n").unwrap().unwrap(),
    RespFrame::Integer(i64::MAX)
  );
  assert_eq!(
    next(b":-9223372036854775808\r\n").unwrap().unwrap(),
    RespFrame::Integer(i64::MIN)
  );
  assert!(matches!(next(b":+5\r\n"), Err(Error::Integer)));
  assert!(matches!(next(b":\r\n"), Err(Error::Integer)));
  assert!(matches!(next(b":12x\r\n"), Err(Error::Integer)));
  assert!(matches!(
    next(b":9223372036854775808\r\n"),
    Err(Error::Integer)
  ));
}
