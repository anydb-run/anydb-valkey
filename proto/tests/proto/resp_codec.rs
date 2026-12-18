use anydb_valkey_proto::{Error, RespDecoder, RespFrame, RespVersion, encode_vec};

#[test]
fn decodes_resp2_command_array() {
  let raw = b"*2\r\n$3\r\nGET\r\n$3\r\nkey\r\n";
  let mut decoder = RespDecoder::new(raw);
  let frame = decoder.next_frame().unwrap().unwrap();
  let RespFrame::Array(Some(arg_li)) = frame else {
    panic!("expected an array frame");
  };
  assert_eq!(arg_li.len(), 2);
  assert_eq!(arg_li[0], RespFrame::Bulk(Some(b"GET")));
  assert_eq!(arg_li[1], RespFrame::Bulk(Some(b"key")));
  assert_eq!(decoder.position(), raw.len());
  assert!(decoder.next_frame().unwrap().is_none());
}

#[test]
fn reports_incomplete_frame_without_consuming() {
  let mut decoder = RespDecoder::new(b"$5\r\nhel");
  assert!(matches!(decoder.next_frame(), Err(Error::Incomplete)));
  assert_eq!(decoder.position(), 0);
}

#[test]
fn round_trips_resp3_aggregate() {
  let frame = RespFrame::Map(Some(vec![
    (
      RespFrame::Simple(b"server"),
      RespFrame::Bulk(Some(b"valkey")),
    ),
    (RespFrame::Simple(b"proto"), RespFrame::Integer(3)),
  ]));
  let raw = encode_vec(&frame, RespVersion::Resp3).unwrap();
  let mut decoder = RespDecoder::new(&raw);
  let decoded = decoder.next_frame().unwrap().unwrap();
  assert_eq!(decoded, frame);
}

#[test]
fn encodes_resp2_null_as_null_bulk() {
  let raw = encode_vec(&RespFrame::Null, RespVersion::Resp2).unwrap();
  assert_eq!(raw, b"$-1\r\n");
  let raw3 = encode_vec(&RespFrame::Null, RespVersion::Resp3).unwrap();
  assert_eq!(raw3, b"_\r\n");
}

#[test]
fn rejects_resp3_only_frame_for_resp2() {
  let frame = RespFrame::Bool(true);
  assert!(matches!(
    encode_vec(&frame, RespVersion::Resp2),
    Err(Error::Resp2Only)
  ));
}

#[test]
fn decodes_resp3_scalars() {
  let mut decoder = RespDecoder::new(b"#t\r\n,1.5\r\n(12345678901234567890\r\n");
  assert_eq!(
    decoder.next_frame().unwrap().unwrap(),
    RespFrame::Bool(true)
  );
  assert_eq!(
    decoder.next_frame().unwrap().unwrap(),
    RespFrame::Double(1.5)
  );
  assert_eq!(
    decoder.next_frame().unwrap().unwrap(),
    RespFrame::BigNumber(b"12345678901234567890")
  );
}

#[test]
fn hello_version_round_trips() {
  assert_eq!(RespVersion::from_hello_ver(2), Some(RespVersion::Resp2));
  assert_eq!(RespVersion::from_hello_ver(3), Some(RespVersion::Resp3));
  assert_eq!(RespVersion::from_hello_ver(4), None);
}
