//! Mixed RESP and inline pipelining, incremental feeding and deterministic fuzz.

use anydb_valkey_proto::{
  Error, INLINE_MAX_BYTES, Request, RequestDecoder, RespDecoder, RespFrame,
};
use hio_buf::LocalBuf;

const BATCH: &[u8] = b"*2\r\n$3\r\nGET\r\n$1\r\nk\r\nPING\r\n\r\n\
*1\r\n$4\r\nPING\r\nSET \"a b\" c\r\n*1\r\n$4\r\nQUIT\r\n";

fn drain(raw: &[u8]) -> Vec<Request<'_>> {
  let mut decoder = RequestDecoder::new(raw);
  let mut out = Vec::new();
  while let Some(request) = decoder.next_request().unwrap() {
    out.push(request);
  }
  out
}

/// Feeds the buffer in `step`-byte growth windows and decodes every request.
fn drain_incremental(raw: &[u8], step: usize) -> Vec<Request<'_>> {
  let mut out = Vec::new();
  let mut pos = 0;
  let mut end = step.min(raw.len());
  while pos < raw.len() {
    let mut decoder = RequestDecoder::new(&raw[pos..end]);
    match decoder.next_request() {
      Ok(Some(request)) => {
        pos += decoder.position();
        out.push(request);
      }
      Ok(None) | Err(Error::Incomplete) => {
        if end >= raw.len() {
          break;
        }
        end = (end + step).min(raw.len());
      }
      Err(err) => panic!("unexpected decoder error: {err:?}"),
    }
  }
  out
}

#[test]
fn local_buffer_decodes_without_copying() {
  let buf = LocalBuf::copy_from_slice(BATCH);
  let mut decoder = RequestDecoder::from_buf(&buf);
  assert!(matches!(
    decoder.next_request().unwrap(),
    Some(Request::Frame(_))
  ));

  let raw = LocalBuf::copy_from_slice(b"$5\r\nhello\r\n");
  let mut decoder = RespDecoder::from_buf(&raw);
  assert_eq!(
    decoder.next_frame().unwrap().unwrap(),
    RespFrame::Bulk(Some(b"hello"))
  );
}

#[test]
fn mixed_batch_decodes_coalesced() {
  let request_li = drain(BATCH);
  assert_eq!(request_li.len(), 5, "{request_li:?}");
  match &request_li[0] {
    Request::Frame(RespFrame::Array(Some(arg_li))) => {
      assert_eq!(arg_li.len(), 2);
      assert_eq!(arg_li[0], RespFrame::Bulk(Some(b"GET")));
    }
    other => panic!("expected the first RESP array, got {other:?}"),
  }
  match &request_li[1] {
    Request::Inline(arg_li) => {
      assert_eq!(arg_li.len(), 1);
      assert_eq!(arg_li[0].as_bytes(), b"PING");
    }
    other => panic!("expected the second inline request, got {other:?}"),
  }
  match &request_li[3] {
    Request::Inline(arg_li) => {
      assert_eq!(arg_li.len(), 3);
      assert_eq!(arg_li[1].as_bytes(), b"a b");
    }
    other => panic!("expected the quoted inline request, got {other:?}"),
  }
}

#[test]
fn mixed_batch_decodes_at_every_growth_step() {
  let reference = drain(BATCH);
  for step in [1, 2, 3, 5, 7, 11, 32, BATCH.len()] {
    assert_eq!(drain_incremental(BATCH, step), reference, "step {step}");
  }
}

#[test]
fn partial_resp_frame_keeps_the_position() {
  let mut decoder = RequestDecoder::new(b"*2\r\n$3\r\nGE");
  assert!(matches!(decoder.next_request(), Err(Error::Incomplete)));
  assert_eq!(decoder.position(), 0);

  let mut decoder = RequestDecoder::new(b"PING");
  assert!(matches!(decoder.next_request(), Err(Error::Incomplete)));
  assert_eq!(decoder.position(), 0);
}

#[test]
fn inline_limit_accepts_a_maximal_payload_with_crlf() {
  let mut wire = vec![b'a'; INLINE_MAX_BYTES];
  wire.extend_from_slice(b"\r\n");
  let mut decoder = RequestDecoder::new(&wire);
  let Some(Request::Inline(arg_li)) = decoder.next_request().unwrap() else {
    panic!("expected one maximal inline request");
  };
  assert_eq!(arg_li.len(), 1);
  assert_eq!(arg_li[0].as_bytes().len(), INLINE_MAX_BYTES);
  assert_eq!(decoder.position(), wire.len());

  // A pending CR may still gain its LF, so it does not exceed the limit yet.
  let mut decoder = RequestDecoder::new(&wire[..=INLINE_MAX_BYTES]);
  assert!(matches!(decoder.next_request(), Err(Error::Incomplete)));
  assert_eq!(decoder.position(), 0);
}

#[test]
fn blank_lines_do_not_advance_the_position_before_a_complete_request() {
  let mut decoder = RequestDecoder::new(b"\r\nPING");
  assert!(matches!(decoder.next_request(), Err(Error::Incomplete)));
  assert_eq!(decoder.position(), 0);

  let mut decoder = RequestDecoder::new(b"\r\n\r\nPING\r\n");
  assert!(matches!(
    decoder.next_request().unwrap(),
    Some(Request::Inline(_))
  ));
  assert_eq!(decoder.position(), 10);
}

#[test]
fn blank_lines_before_an_incomplete_resp_frame_do_not_advance() {
  let mut decoder = RequestDecoder::new(b"\r\n*2\r\n");
  assert!(matches!(decoder.next_request(), Err(Error::Incomplete)));
  assert_eq!(decoder.position(), 0);
}

#[test]
fn oversized_inline_input_is_rejected_before_the_terminator() {
  let growing = vec![b'a'; INLINE_MAX_BYTES + 1];
  let mut decoder = RequestDecoder::new(&growing);
  assert!(matches!(decoder.next_request(), Err(Error::InlineTooLong)));

  let mut terminated = growing;
  terminated.push(b'\n');
  let mut decoder = RequestDecoder::new(&terminated);
  assert!(matches!(decoder.next_request(), Err(Error::InlineTooLong)));
}

#[test]
fn decoder_consumes_only_complete_request() {
  let mut decoder = RequestDecoder::new(b"PING\r\n*1\r\n");
  assert!(matches!(
    decoder.next_request().unwrap(),
    Some(Request::Inline(_))
  ));
  assert_eq!(decoder.position(), 6);
  assert!(matches!(decoder.next_request(), Err(Error::Incomplete)));
  assert_eq!(decoder.position(), 6);
}

fn lcg_next(state: &mut u64) -> u64 {
  *state = state
    .wrapping_mul(6_364_136_223_846_793_005)
    .wrapping_add(1_442_695_040_888_963_407);
  *state
}

fn fuzz_batch(seed: u64, cmd_cnt: usize) -> Vec<u8> {
  let mut state = seed;
  let mut wire = Vec::new();
  for _ in 0..cmd_cnt {
    let pick = lcg_next(&mut state) % 5;
    if pick == 0 {
      wire.extend_from_slice(b"PING\r\n");
    } else if pick == 1 {
      wire.extend_from_slice(b"SET 'a b' value\r\n");
    } else {
      let argc = 1 + (lcg_next(&mut state) % 4) as usize;
      wire.extend_from_slice(format!("*{argc}\r\n").as_bytes());
      for _ in 0..argc {
        let len = (lcg_next(&mut state) % 9) as usize;
        let mut payload = Vec::with_capacity(len);
        for _ in 0..len {
          payload.push(b'a' + (lcg_next(&mut state) % 4) as u8);
        }
        wire.extend_from_slice(format!("${}\r\n", payload.len()).as_bytes());
        wire.extend_from_slice(&payload);
        wire.extend_from_slice(b"\r\n");
      }
    }
  }
  wire
}

#[test]
fn inline_nul_reaches_the_dispatcher() {
  let mut decoder = RequestDecoder::new(b"SET key a\0b\r\n");
  let Some(Request::Inline(arg_li)) = decoder.next_request().unwrap() else {
    panic!("expected one inline request");
  };
  assert_eq!(arg_li.len(), 3);
  assert_eq!(arg_li[1].as_bytes(), b"key");
  assert_eq!(arg_li[2].as_bytes(), b"a\0b");
  assert_eq!(decoder.position(), 13);
}

#[test]
fn deterministic_fuzz_matches_across_chunking() {
  for seed in [1_u64, 7, 42, 0xdead_beef] {
    let wire = fuzz_batch(seed, 40);
    let reference = drain(&wire);
    assert!(!reference.is_empty(), "seed {seed}");
    for step in [1, 2, 4, 9, 17, 64] {
      assert_eq!(
        drain_incremental(&wire, step),
        reference,
        "seed {seed} step {step}"
      );
    }
  }
}
