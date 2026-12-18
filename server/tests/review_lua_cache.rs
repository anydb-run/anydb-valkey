//! Regression tests for the `EVAL` cache hand-off and Lua integer conversion.

pub mod support;
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::{RespDecoder, RespFrame};
use anydb_valkey_server::SessionControl;
use hio::join;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use support::{
  command::{default_session, run_cmd},
  snapshot::mock_server,
};

/// A loop long enough to cross the cooperative yield point of the Lua VM.
const LONG_SCRIPT: &[u8] =
  b"redis.call('SET', KEYS[1], 'started') local n = 0 for i = 1, 4000 do n = n + 1 end return n";

#[hio::test]
async fn eval_does_not_overwrite_a_concurrent_script_flush() {
  let server = mock_server();
  let mut eval_session = default_session(&server, 1).await;
  let mut flush_session = default_session(&server, 2).await;
  let mut probe = default_session(&server, 3).await;

  let eval_cmd = vec![
    b"EVAL".to_vec(),
    LONG_SCRIPT.to_vec(),
    b"1".to_vec(),
    b"mark".to_vec(),
  ];
  let flush_cmd = vec![b"SCRIPT".to_vec(), b"FLUSH".to_vec()];
  let eval_abort = AbortSource::new();
  let flush_abort = AbortSource::new();
  let mut eval_out = LocalBufMut::new();
  let mut flush_out = LocalBufMut::new();

  // Wait until the script has actually started before flushing, so the flush
  // is guaranteed to land while `EVAL` is suspended. A whole-store snapshot
  // taken before that await would write the flushed cache back afterwards.
  let ((eval_control, eval_reply), (flush_control, flush_reply)) = join(
    async {
      let control = server
        .execute(
          &mut eval_session,
          &eval_cmd,
          &mut eval_out,
          &eval_abort.token(),
        )
        .await
        .expect("eval");
      (control, eval_out.as_slice().to_vec())
    },
    async {
      for _ in 0..10_000 {
        let (out, _) = run_cmd(&server, &mut flush_session, &[b"GET", b"mark"]).await;
        if out != b"$-1\r\n" {
          break;
        }
        hio::yield_now().await;
      }
      let control = server
        .execute(
          &mut flush_session,
          &flush_cmd,
          &mut flush_out,
          &flush_abort.token(),
        )
        .await
        .expect("flush");
      (control, flush_out.as_slice().to_vec())
    },
  )
  .await;

  assert_eq!(eval_control, SessionControl::Continue);
  assert!(eval_reply.starts_with(b":4000\r\n"));
  assert_eq!(flush_control, SessionControl::Continue);
  assert_eq!(flush_reply, b"+OK\r\n");

  let hex = ScriptStore::sha1hex(LONG_SCRIPT);
  let (out, _) = run_cmd(&server, &mut probe, &[b"SCRIPT", b"EXISTS", hex.as_ref()]).await;
  assert_eq!(out, b"*1\r\n:0\r\n", "the concurrent flush must survive");

  let (out, _) = run_cmd(&server, &mut probe, &[b"EVALSHA", hex.as_ref(), b"0"]).await;
  assert!(
    String::from_utf8_lossy(&out).starts_with("-NOSCRIPT"),
    "flushed script must not be executable, got {}",
    String::from_utf8_lossy(&out)
  );
}

#[hio::test]
async fn eval_caches_and_evalsha_reuses_the_compiled_chunk() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &[b"EVAL", b"return 41 + 1", b"0"]).await;
  assert_eq!(out, b":42\r\n");

  let hex = ScriptStore::sha1hex(b"return 41 + 1");
  let (out, _) = run_cmd(&server, &mut session, &[b"EVALSHA", hex.as_ref(), b"0"]).await;
  assert_eq!(out, b":42\r\n");
}

fn decode_bulk(raw: &[u8]) -> Box<[u8]> {
  let mut decoder = RespDecoder::new(raw);
  match decoder.next_frame().expect("frame").expect("complete") {
    RespFrame::Bulk(Some(value)) => value.to_vec().into_boxed_slice(),
    other => panic!("expected bulk reply, got {other:?}"),
  }
}

#[hio::test]
async fn lua_number_to_resp_integer_does_not_saturate_at_two_pow_63() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"EVAL",
      b"return redis.call('SET', KEYS[1], -9223372036854775808)",
      b"1",
      b"k:min",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k:min"]).await;
  assert_eq!(
    decode_bulk(&out).as_ref(),
    b"-9223372036854775808".as_slice()
  );

  // `2^63` is representable as `f64` but not as `i64`; the conversion must not
  // silently clamp it to `i64::MAX`.
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"EVAL",
      b"return redis.call('SET', KEYS[1], 9223372036854775808)",
      b"1",
      b"k:max",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(&server, &mut session, &[b"GET", b"k:max"]).await;
  assert_ne!(
    decode_bulk(&out).as_ref(),
    b"9223372036854775807".as_slice()
  );
}
