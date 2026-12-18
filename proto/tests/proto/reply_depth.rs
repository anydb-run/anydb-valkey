//! Reply writer nesting limit and error rollback, symmetric with the decoder.

use anydb_valkey_proto::{Error, MAX_DEPTH, RespFrame, RespVersion, put_reply_frame};
use hio_buf::LocalBufMut;

/// Bytes the caller already holds before the frame write starts.
const PREFIX: &[u8] = b"+prefix\r\n";

fn nest(
  mut frame: RespFrame<'static>,
  level_cnt: usize,
  wrap: fn(RespFrame<'static>) -> RespFrame<'static>,
) -> RespFrame<'static> {
  for _ in 0..level_cnt {
    frame = wrap(frame);
  }
  frame
}

fn array_chain(level_cnt: usize) -> RespFrame<'static> {
  nest(RespFrame::Simple(b"leaf"), level_cnt, |frame| {
    RespFrame::Array(Some(vec![frame]))
  })
}

fn map_chain(level_cnt: usize) -> RespFrame<'static> {
  nest(RespFrame::Simple(b"leaf"), level_cnt, |frame| {
    RespFrame::Map(Some(vec![(RespFrame::Simple(b"key"), frame)]))
  })
}

fn set_chain(level_cnt: usize) -> RespFrame<'static> {
  nest(RespFrame::Simple(b"leaf"), level_cnt, |frame| {
    RespFrame::Set(Some(vec![frame]))
  })
}

fn push_chain(level_cnt: usize) -> RespFrame<'static> {
  nest(RespFrame::Simple(b"leaf"), level_cnt, |frame| {
    RespFrame::Push(vec![frame])
  })
}

fn attribute_chain(level_cnt: usize) -> RespFrame<'static> {
  nest(RespFrame::Simple(b"leaf"), level_cnt, |frame| {
    RespFrame::Attribute(vec![(RespFrame::Simple(b"key"), frame)])
  })
}

/// Asserts the frame fails with `check` and leaves the pre-existing prefix intact.
fn assert_rollback(frame: &RespFrame<'_>, version: RespVersion, check: fn(&Error) -> bool) {
  let mut out = LocalBufMut::new();
  out.put_slice(PREFIX);
  let err = put_reply_frame(&mut out, frame, version).unwrap_err();
  assert!(check(&err), "unexpected error: {err:?}");
  assert_eq!(out.as_slice(), PREFIX, "failed write must roll back");
}

#[test]
fn array_nesting_at_the_limit_is_written() {
  let mut out = LocalBufMut::new();
  put_reply_frame(&mut out, &array_chain(MAX_DEPTH), RespVersion::Resp2).unwrap();
  assert!(!out.as_slice().is_empty());
}

#[test]
fn array_nesting_beyond_the_limit_is_rejected() {
  assert_rollback(&array_chain(MAX_DEPTH + 1), RespVersion::Resp2, |err| {
    matches!(err, Error::Depth)
  });
}

#[test]
fn map_nesting_beyond_the_limit_is_rejected() {
  assert_rollback(&map_chain(MAX_DEPTH + 1), RespVersion::Resp3, |err| {
    matches!(err, Error::Depth)
  });
}

#[test]
fn set_nesting_beyond_the_limit_is_rejected() {
  for version in [RespVersion::Resp3, RespVersion::Resp2] {
    assert_rollback(&set_chain(MAX_DEPTH + 1), version, |err| {
      matches!(err, Error::Depth)
    });
  }
}

#[test]
fn push_nesting_beyond_the_limit_is_rejected() {
  assert_rollback(&push_chain(MAX_DEPTH + 1), RespVersion::Resp3, |err| {
    matches!(err, Error::Depth)
  });
}

#[test]
fn attribute_nesting_beyond_the_limit_rolls_back_under_resp3() {
  assert_rollback(&attribute_chain(MAX_DEPTH + 1), RespVersion::Resp3, |err| {
    matches!(err, Error::Depth)
  });
}

#[test]
fn attribute_pair_is_skipped_under_resp2() {
  let mut out = LocalBufMut::new();
  out.put_slice(PREFIX);
  put_reply_frame(
    &mut out,
    &attribute_chain(MAX_DEPTH + 1),
    RespVersion::Resp2,
  )
  .unwrap();
  let attribute = RespFrame::Attribute(vec![(RespFrame::Simple(b"k"), RespFrame::Simple(b"v"))]);
  put_reply_frame(&mut out, &attribute, RespVersion::Resp2).unwrap();
  assert_eq!(out.as_slice(), PREFIX);
}

#[test]
fn newline_error_rolls_back_partial_output() {
  let frame = RespFrame::Array(Some(vec![
    RespFrame::Integer(1),
    RespFrame::Simple(b"bad\r"),
  ]));
  assert_rollback(&frame, RespVersion::Resp2, |err| {
    matches!(err, Error::Newline)
  });
}

#[test]
fn length_error_rolls_back_partial_output() {
  let frame = RespFrame::Array(Some(vec![
    RespFrame::Simple(b"ok"),
    RespFrame::Verbatim(b"bad"),
  ]));
  assert_rollback(&frame, RespVersion::Resp2, |err| {
    matches!(err, Error::Length)
  });
}

#[test]
fn success_keeps_the_existing_prefix() {
  let mut out = LocalBufMut::new();
  out.put_slice(PREFIX);
  put_reply_frame(&mut out, &RespFrame::Simple(b"OK"), RespVersion::Resp2).unwrap();
  assert_eq!(out.as_slice(), b"+prefix\r\n+OK\r\n");
}
