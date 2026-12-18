//! Encoding and decoding of every RESP2 and RESP3 frame shape.

use anydb_valkey_proto::{Error, RespDecoder, RespFrame, RespVersion, encode_vec};

fn round_trip(frame: &RespFrame<'_>, version: RespVersion) {
  let raw = encode_vec(frame, version).unwrap();
  let decoded = RespDecoder::new(&raw).next_frame().unwrap().unwrap();
  assert_eq!(&decoded, frame, "{}", String::from_utf8_lossy(&raw));
}

#[test]
fn resp2_scalars_round_trip() {
  for frame in [
    RespFrame::Simple(b"OK"),
    RespFrame::Error(b"ERR bad"),
    RespFrame::Integer(0),
    RespFrame::Integer(-1),
    RespFrame::Integer(i64::MAX),
    RespFrame::Bulk(Some(b"value")),
    RespFrame::Bulk(Some(b"")),
    RespFrame::Bulk(None),
  ] {
    round_trip(&frame, RespVersion::Resp2);
  }
}

#[test]
fn resp2_aggregates_round_trip() {
  let array = RespFrame::Array(Some(vec![
    RespFrame::Bulk(Some(b"a")),
    RespFrame::Integer(2),
    RespFrame::Array(Some(vec![RespFrame::Simple(b"nested")])),
  ]));
  round_trip(&array, RespVersion::Resp2);
  round_trip(&RespFrame::Array(Some(Vec::new())), RespVersion::Resp2);
  round_trip(&RespFrame::Array(None), RespVersion::Resp2);
}

#[test]
fn resp3_scalars_round_trip() {
  for frame in [
    RespFrame::Bool(true),
    RespFrame::Bool(false),
    RespFrame::Double(1.5),
    RespFrame::Double(-0.25),
    RespFrame::BigNumber(b"12345678901234567890"),
    RespFrame::Verbatim(b"txt:hello"),
    RespFrame::Verbatim(b"mkd:# title"),
    RespFrame::BlobError(b"ERR blob"),
    RespFrame::Null,
  ] {
    round_trip(&frame, RespVersion::Resp3);
  }
}

#[test]
fn resp3_double_specials_decode_back_to_specials() {
  let raw = encode_vec(&RespFrame::Double(f64::INFINITY), RespVersion::Resp3).unwrap();
  assert_eq!(raw, b",inf\r\n");
  let decoded = RespDecoder::new(&raw).next_frame().unwrap().unwrap();
  assert!(matches!(decoded, RespFrame::Double(value) if value.is_infinite() && value > 0.0));

  let raw = encode_vec(&RespFrame::Double(f64::NEG_INFINITY), RespVersion::Resp3).unwrap();
  assert_eq!(raw, b",-inf\r\n");
  let decoded = RespDecoder::new(&raw).next_frame().unwrap().unwrap();
  assert!(matches!(decoded, RespFrame::Double(value) if value.is_infinite() && value < 0.0));

  let raw = encode_vec(&RespFrame::Double(f64::NAN), RespVersion::Resp3).unwrap();
  assert_eq!(raw, b",nan\r\n");
  let decoded = RespDecoder::new(&raw).next_frame().unwrap().unwrap();
  assert!(matches!(decoded, RespFrame::Double(value) if value.is_nan()));
}

#[test]
fn resp3_double_rejects_alternative_spellings_and_non_finite_values() {
  for wire in [
    b",infinity\r\n".as_slice(),
    b",NaN\r\n",
    b",-nan\r\n",
    b",INF\r\n",
    b",Infinity\r\n",
  ] {
    assert!(
      matches!(RespDecoder::new(wire).next_frame(), Err(Error::Double)),
      "{}",
      String::from_utf8_lossy(wire)
    );
  }
}

#[test]
fn single_line_frames_reject_crlf_injection() {
  let frame_li = [
    RespFrame::Simple(b"OK\r\n+INJECTED"),
    RespFrame::Error(b"ERR\r\n-INJECTED"),
    RespFrame::BigNumber(b"1\r\n+INJECTED"),
  ];
  for frame in frame_li {
    assert!(
      matches!(encode_vec(&frame, RespVersion::Resp3), Err(Error::Newline)),
      "{frame:?}"
    );
  }
}

#[test]
fn resp3_aggregates_round_trip() {
  let map = RespFrame::Map(Some(vec![
    (
      RespFrame::Simple(b"server"),
      RespFrame::Bulk(Some(b"valkey")),
    ),
    (RespFrame::Simple(b"proto"), RespFrame::Integer(3)),
  ]));
  round_trip(&map, RespVersion::Resp3);
  round_trip(&RespFrame::Map(Some(Vec::new())), RespVersion::Resp3);
  round_trip(&RespFrame::Map(None), RespVersion::Resp3);

  let set = RespFrame::Set(Some(vec![
    RespFrame::Bulk(Some(b"a")),
    RespFrame::Bulk(Some(b"b")),
  ]));
  round_trip(&set, RespVersion::Resp3);
  round_trip(&RespFrame::Set(Some(Vec::new())), RespVersion::Resp3);
  round_trip(&RespFrame::Set(None), RespVersion::Resp3);

  let push = RespFrame::Push(vec![
    RespFrame::Bulk(Some(b"message")),
    RespFrame::Bulk(Some(b"chan")),
    RespFrame::Bulk(Some(b"payload")),
  ]);
  round_trip(&push, RespVersion::Resp3);

  let attribute = RespFrame::Attribute(vec![
    (RespFrame::Bulk(Some(b"ttl")), RespFrame::Integer(60)),
    (RespFrame::Bulk(Some(b"key")), RespFrame::Simple(b"k")),
  ]);
  round_trip(&attribute, RespVersion::Resp3);
  round_trip(&RespFrame::Attribute(Vec::new()), RespVersion::Resp3);
}

#[test]
fn bulk_payload_accepts_binary_content() {
  let payload = b"a\r\nb\0c*3\r\n";
  round_trip(&RespFrame::Bulk(Some(payload)), RespVersion::Resp2);
  round_trip(&RespFrame::Bulk(Some(payload)), RespVersion::Resp3);
}

#[test]
fn resp3_only_frame_rejects_resp2_encoding() {
  let frame_li = [
    RespFrame::Map(Some(Vec::new())),
    RespFrame::Map(None),
    RespFrame::Set(Some(Vec::new())),
    RespFrame::Set(None),
    RespFrame::Bool(true),
    RespFrame::Double(1.0),
    RespFrame::BigNumber(b"1"),
    RespFrame::Verbatim(b"txt:x"),
    RespFrame::BlobError(b"ERR"),
    RespFrame::Attribute(Vec::new()),
    RespFrame::Push(Vec::new()),
  ];
  for frame in frame_li {
    assert!(
      matches!(
        encode_vec(&frame, RespVersion::Resp2),
        Err(Error::Resp2Only)
      ),
      "{frame:?}"
    );
  }
}

#[test]
fn null_encoding_follows_the_dialect() {
  assert_eq!(
    encode_vec(&RespFrame::Null, RespVersion::Resp2).unwrap(),
    b"$-1\r\n"
  );
  assert_eq!(
    encode_vec(&RespFrame::Null, RespVersion::Resp3).unwrap(),
    b"_\r\n"
  );
}

#[test]
fn element_count_matches_wire_rule() {
  let map = RespFrame::Map(Some(vec![
    (RespFrame::Null, RespFrame::Null),
    (RespFrame::Null, RespFrame::Null),
  ]));
  assert_eq!(map.element_cnt(), 4);
  assert_eq!(RespFrame::Set(Some(vec![RespFrame::Null])).element_cnt(), 1);
  assert_eq!(RespFrame::Bulk(Some(b"x")).element_cnt(), 0);
}
