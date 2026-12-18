//! Official error replies and RESP2/RESP3 typed response writers.

use anydb_valkey_proto::{
  ErrReply, Error, RespDecoder, RespFrame, RespVersion, Result, put_array_len, put_attribute_len,
  put_bignum, put_blob_error, put_bool, put_bulk, put_busy, put_busygroup, put_busykey, put_double,
  put_err_code, put_err_msg, put_err_reply, put_error, put_integer, put_loading, put_map_len,
  put_misconf, put_noauth, put_noperm, put_noproto, put_null, put_ok, put_pong, put_push_len,
  put_queued, put_reply_frame, put_set_len, put_simple, put_verbatim, put_wrongtype,
};
use hio_buf::LocalBufMut;

fn wire(write: impl FnOnce(&mut LocalBufMut) -> Result<()>) -> Vec<u8> {
  let mut out = LocalBufMut::new();
  write(&mut out).unwrap();
  out.as_slice().to_vec()
}

#[test]
fn fixed_error_body_matches_valkey() {
  assert_eq!(
    wire(|out| put_err_reply(out, ErrReply::Err)).as_slice(),
    b"-ERR\r\n"
  );
  assert_eq!(
    wire(|out| put_err_reply(out, ErrReply::NoKey)).as_slice(),
    b"-ERR no such key\r\n"
  );
  assert_eq!(
    wire(|out| put_err_reply(out, ErrReply::Syntax)).as_slice(),
    b"-ERR syntax error\r\n"
  );
  assert_eq!(
    wire(|out| put_err_reply(out, ErrReply::WrongType)).as_slice(),
    b"-WRONGTYPE Operation against a key holding the wrong kind of value\r\n"
  );
  assert_eq!(
    wire(|out| put_err_reply(out, ErrReply::NoAuth)).as_slice(),
    b"-NOAUTH Authentication required.\r\n"
  );
  assert_eq!(
    wire(|out| put_err_reply(out, ErrReply::BusyKey)).as_slice(),
    b"-BUSYKEY Target key name already exists.\r\n"
  );
  assert_eq!(
    wire(|out| put_err_reply(out, ErrReply::NoProto)).as_slice(),
    b"-NOPROTO unsupported protocol version\r\n"
  );
  assert_eq!(
    wire(|out| put_err_reply(out, ErrReply::Oom)).as_slice(),
    b"-OOM command not allowed when used memory > 'maxmemory'.\r\n"
  );
}

#[test]
fn dedicated_error_helper_matches_the_catalogue() {
  assert_eq!(
    wire(put_wrongtype).as_slice(),
    wire(|out| put_err_reply(out, ErrReply::WrongType)).as_slice()
  );
  assert_eq!(
    wire(put_noauth).as_slice(),
    wire(|out| put_err_reply(out, ErrReply::NoAuth)).as_slice()
  );
  assert_eq!(
    wire(put_busykey).as_slice(),
    wire(|out| put_err_reply(out, ErrReply::BusyKey)).as_slice()
  );
  assert_eq!(
    wire(put_noproto).as_slice(),
    wire(|out| put_err_reply(out, ErrReply::NoProto)).as_slice()
  );
  assert_eq!(
    wire(|out| put_err_msg(out, b"bad request")).as_slice(),
    b"-ERR bad request\r\n"
  );
  assert_eq!(
    wire(|out| put_err_code(out, b"ERR", b"")).as_slice(),
    b"-ERR\r\n"
  );
  assert_eq!(
    wire(|out| put_noperm(out, b"no permission")).as_slice(),
    b"-NOPERM no permission\r\n"
  );
  assert_eq!(
    wire(|out| put_loading(out, b"valkey")).as_slice(),
    b"-LOADING valkey is loading the dataset in memory\r\n"
  );
  assert_eq!(
    wire(|out| put_busy(out, b"script")).as_slice(),
    b"-BUSY script\r\n"
  );
  assert_eq!(
    wire(|out| put_busygroup(out, b"Consumer Group name already exists")).as_slice(),
    b"-BUSYGROUP Consumer Group name already exists\r\n"
  );
  assert_eq!(
    wire(|out| put_misconf(out, b"no disk")).as_slice(),
    b"-MISCONF no disk\r\n"
  );
}

#[test]
fn resp3_typed_writer_round_trips() {
  let check = |raw: Vec<u8>, expected: RespFrame<'_>| {
    let decoded = RespDecoder::new(&raw).next_frame().unwrap().unwrap();
    assert_eq!(decoded, expected, "{}", String::from_utf8_lossy(&raw));
  };
  check(
    wire(|out| put_bool(out, RespVersion::Resp3, true)),
    RespFrame::Bool(true),
  );
  check(
    wire(|out| put_double(out, RespVersion::Resp3, 1.5)),
    RespFrame::Double(1.5),
  );
  check(
    wire(|out| put_bignum(out, RespVersion::Resp3, b"1234567890")),
    RespFrame::BigNumber(b"1234567890"),
  );
  check(
    wire(|out| put_verbatim(out, RespVersion::Resp3, b"txt:body")),
    RespFrame::Verbatim(b"txt:body"),
  );
  check(
    wire(|out| put_blob_error(out, RespVersion::Resp3, b"ERR blob")),
    RespFrame::BlobError(b"ERR blob"),
  );
  check(
    wire(|out| put_null(out, RespVersion::Resp3)),
    RespFrame::Null,
  );
  check(wire(|out| put_integer(out, -42)), RespFrame::Integer(-42));
  check(
    wire(|out| put_bulk(out, Some(b"hi"))),
    RespFrame::Bulk(Some(b"hi")),
  );
}

#[test]
fn resp2_downgrades_resp3_shape() {
  assert_eq!(
    wire(|out| put_bool(out, RespVersion::Resp2, true)).as_slice(),
    b":1\r\n"
  );
  assert_eq!(
    wire(|out| put_bool(out, RespVersion::Resp2, false)).as_slice(),
    b":0\r\n"
  );
  assert_eq!(
    wire(|out| put_double(out, RespVersion::Resp2, 1.5)).as_slice(),
    b"$3\r\n1.5\r\n"
  );
  assert_eq!(
    wire(|out| put_bignum(out, RespVersion::Resp2, b"123")).as_slice(),
    b"$3\r\n123\r\n"
  );
  // RESP2 has no verbatim type: the `fmt:` tag is dropped, matching Valkey.
  assert_eq!(
    wire(|out| put_verbatim(out, RespVersion::Resp2, b"txt:body")).as_slice(),
    b"$4\r\nbody\r\n"
  );
  assert_eq!(
    wire(|out| put_blob_error(out, RespVersion::Resp2, b"ERR blob")).as_slice(),
    b"-ERR blob\r\n"
  );
  assert_eq!(
    wire(|out| put_null(out, RespVersion::Resp2)).as_slice(),
    b"$-1\r\n"
  );
}

#[test]
fn map_downgrades_to_a_flat_array() {
  let raw = wire(|out| {
    put_map_len(out, RespVersion::Resp2, Some(2))?;
    put_bulk(out, Some(b"a"))?;
    put_integer(out, 1)?;
    put_bulk(out, Some(b"b"))?;
    put_integer(out, 2)
  });
  assert_eq!(raw.as_slice(), b"*4\r\n$1\r\na\r\n:1\r\n$1\r\nb\r\n:2\r\n");
  let decoded = RespDecoder::new(&raw).next_frame().unwrap().unwrap();
  assert!(matches!(decoded, RespFrame::Array(Some(arg_li)) if arg_li.len() == 4));

  let raw = wire(|out| put_map_len(out, RespVersion::Resp3, Some(1)));
  assert_eq!(raw.as_slice(), b"%1\r\n");
  let raw = wire(|out| put_map_len(out, RespVersion::Resp2, None));
  assert_eq!(raw.as_slice(), b"*-1\r\n");
  let raw = wire(|out| put_map_len(out, RespVersion::Resp3, None));
  assert_eq!(raw.as_slice(), b"%-1\r\n");
}

#[test]
fn set_push_and_attribute_header_follows_the_dialect() {
  assert_eq!(
    wire(|out| put_set_len(out, RespVersion::Resp3, Some(3))).as_slice(),
    b"~3\r\n"
  );
  assert_eq!(
    wire(|out| put_set_len(out, RespVersion::Resp2, Some(3))).as_slice(),
    b"*3\r\n"
  );
  assert_eq!(
    wire(|out| put_push_len(out, RespVersion::Resp3, 2)).as_slice(),
    b">2\r\n"
  );
  assert_eq!(
    wire(|out| put_push_len(out, RespVersion::Resp2, 2)).as_slice(),
    b"*2\r\n"
  );
  assert_eq!(
    wire(|out| put_attribute_len(out, RespVersion::Resp3, 2)).as_slice(),
    b"|2\r\n"
  );
  assert!(wire(|out| put_attribute_len(out, RespVersion::Resp2, 2)).is_empty());
}

#[test]
fn single_line_writers_reject_crlf_injection() {
  let mut out = LocalBufMut::new();
  assert!(matches!(
    put_simple(&mut out, b"OK\r\n+INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_error(&mut out, b"ERR bad\n-INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_err_code(&mut out, b"ERR\r\n", b"msg"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_err_code(&mut out, b"ERR", b"bad\r\n-INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_err_msg(&mut out, b"bad\n-INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_noperm(&mut out, b"no\r\n-INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_busy(&mut out, b"script\r\n-INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_busygroup(&mut out, b"group\n-INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_misconf(&mut out, b"disk\r\n-INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_loading(&mut out, b"valkey\r\n-INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_bignum(&mut out, RespVersion::Resp3, b"1\r\n+INJECTED"),
    Err(Error::Newline)
  ));
  assert!(matches!(
    put_bignum(&mut out, RespVersion::Resp2, b"1\n-INJECTED"),
    Err(Error::Newline)
  ));
}

#[test]
fn verbatim_requires_a_format_prefix_in_both_dialects() {
  let mut out = LocalBufMut::new();
  assert!(matches!(
    put_verbatim(&mut out, RespVersion::Resp3, b"body"),
    Err(Error::Length)
  ));
  assert!(matches!(
    put_verbatim(&mut out, RespVersion::Resp2, b"body"),
    Err(Error::Length)
  ));
}

#[test]
fn verbatim_resp2_bulk_keeps_binary_body_bytes() {
  // The body is length-prefixed, so CR and LF need no sanitizing.
  assert_eq!(
    wire(|out| put_verbatim(out, RespVersion::Resp2, b"txt:a\r\nb")).as_slice(),
    b"$4\r\na\r\nb\r\n"
  );
}

#[test]
fn blob_error_resp2_sanitizes_line_breaks() {
  assert_eq!(
    wire(|out| put_blob_error(out, RespVersion::Resp2, b"ERR bad\r\n+INJECTED")).as_slice(),
    b"-ERR bad  +INJECTED\r\n"
  );
  assert_eq!(
    wire(|out| put_blob_error(out, RespVersion::Resp2, b"ERR\nbad")).as_slice(),
    b"-ERR bad\r\n"
  );
  // RESP3 blob errors are length-prefixed, so raw bytes stay intact.
  assert_eq!(
    wire(|out| put_blob_error(out, RespVersion::Resp3, b"ERR bad\r\n")).as_slice(),
    b"!9\r\nERR bad\r\n\r\n"
  );
}

#[test]
fn reply_frame_downgrades_nested_aggregates() {
  let nested = RespFrame::Map(Some(vec![
    (
      RespFrame::Bulk(Some(b"m")),
      RespFrame::Map(Some(vec![(
        RespFrame::Bulk(Some(b"k")),
        RespFrame::Bool(true),
      )])),
    ),
    (
      RespFrame::Bulk(Some(b"s")),
      RespFrame::Set(Some(vec![RespFrame::Integer(1), RespFrame::Integer(2)])),
    ),
    (
      RespFrame::Bulk(Some(b"p")),
      RespFrame::Push(vec![RespFrame::Bulk(Some(b"msg"))]),
    ),
  ]));
  assert_eq!(
    wire(|out| put_reply_frame(out, &nested, RespVersion::Resp3)).as_slice(),
    b"%3\r\n$1\r\nm\r\n%1\r\n$1\r\nk\r\n#t\r\n$1\r\ns\r\n~2\r\n:1\r\n:2\r\n$1\r\np\r\n>1\r\n$3\r\nmsg\r\n"
  );
  // RESP2 flattens the map to a six-element array and downgrades set/push/bool.
  assert_eq!(
    wire(|out| put_reply_frame(out, &nested, RespVersion::Resp2)).as_slice(),
    b"*6\r\n$1\r\nm\r\n*2\r\n$1\r\nk\r\n:1\r\n$1\r\ns\r\n*2\r\n:1\r\n:2\r\n$1\r\np\r\n*1\r\n$3\r\nmsg\r\n"
  );
}

#[test]
fn reply_frame_skips_attributes_under_resp2() {
  let attribute =
    RespFrame::Attribute(vec![(RespFrame::Bulk(Some(b"ttl")), RespFrame::Integer(5))]);
  assert!(wire(|out| put_reply_frame(out, &attribute, RespVersion::Resp2)).is_empty());
  assert_eq!(
    wire(|out| put_reply_frame(out, &attribute, RespVersion::Resp3)).as_slice(),
    b"|1\r\n$3\r\nttl\r\n:5\r\n"
  );
}

#[test]
fn reply_frame_verbatim_strips_the_format_header_under_resp2() {
  let frame = RespFrame::Verbatim(b"txt:body");
  assert_eq!(
    wire(|out| put_reply_frame(out, &frame, RespVersion::Resp2)).as_slice(),
    b"$4\r\nbody\r\n"
  );
  assert_eq!(
    wire(|out| put_reply_frame(out, &frame, RespVersion::Resp3)).as_slice(),
    b"=8\r\ntxt:body\r\n"
  );
}

#[test]
fn reply_frame_downgrades_scalars_under_resp2() {
  let case_li = [
    (RespFrame::Double(2.5), b"$3\r\n2.5\r\n".as_slice()),
    (RespFrame::BigNumber(b"123"), b"$3\r\n123\r\n"),
    (
      RespFrame::BlobError(b"ERR bad\r\n+INJECTED"),
      b"-ERR bad  +INJECTED\r\n",
    ),
  ];
  for (frame, expected) in case_li {
    assert_eq!(
      wire(|out| put_reply_frame(out, &frame, RespVersion::Resp2)).as_slice(),
      expected
    );
  }
}

#[test]
fn scalar_reply_helper_is_exact() {
  assert_eq!(wire(put_ok).as_slice(), b"+OK\r\n");
  assert_eq!(wire(put_pong).as_slice(), b"+PONG\r\n");
  assert_eq!(wire(put_queued).as_slice(), b"+QUEUED\r\n");
  assert_eq!(
    wire(|out| put_simple(out, b"custom")).as_slice(),
    b"+custom\r\n"
  );
  assert_eq!(
    wire(|out| put_error(out, b"ERR custom")).as_slice(),
    b"-ERR custom\r\n"
  );
  assert_eq!(wire(|out| put_bulk(out, None)).as_slice(), b"$-1\r\n");
  assert_eq!(
    wire(|out| put_array_len(out, Some(2))).as_slice(),
    b"*2\r\n"
  );
  assert_eq!(wire(|out| put_array_len(out, None)).as_slice(), b"*-1\r\n");
}
