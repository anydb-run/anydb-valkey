//! 2x2 client/script RESP2 vs RESP3 negotiation and downgrade matrix tests.

use anydb_valkey_proto::RespVersion;

use crate::support::{
  command::{run_ok, session_with_version},
  snapshot::mock_server,
};

#[hio::test]
async fn lua_null_results_use_the_session_resp3_null() {
  let server = mock_server();
  let mut resp3 = session_with_version(&server, RespVersion::Resp3, 6).await;
  assert_eq!(
    run_ok(&server, &mut resp3, &["EVAL", "return nil", "0"]).await,
    b"_\r\n"
  );
  assert_eq!(
    run_ok(&server, &mut resp3, &["EVAL", "return {false, 1}", "0"]).await,
    b"*2\r\n_\r\n:1\r\n"
  );
  let lib = concat!(
    "#!lua name=nullmat\n",
    "redis.register_function('nil_fn', function(keys, args)\n",
    "  return nil\n",
    "end)\n",
  );
  assert_eq!(
    run_ok(&server, &mut resp3, &["FUNCTION", "LOAD", lib]).await,
    b"$7\r\nnullmat\r\n"
  );
  assert_eq!(
    run_ok(&server, &mut resp3, &["FCALL", "nil_fn", "0"]).await,
    b"_\r\n"
  );

  let mut resp2 = session_with_version(&server, RespVersion::Resp2, 7).await;
  assert_eq!(
    run_ok(&server, &mut resp2, &["EVAL", "return nil", "0"]).await,
    b"$-1\r\n"
  );
  assert_eq!(
    run_ok(&server, &mut resp2, &["EVAL", "return {false, 1}", "0"]).await,
    b"*2\r\n$-1\r\n:1\r\n"
  );
}

#[hio::test]
async fn lua_eval_and_fcall_isolate_per_call_resp_version_for_resp2_and_resp3_clients() {
  let server = mock_server();
  let mut resp3 = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut resp2 = session_with_version(&server, RespVersion::Resp2, 2).await;

  let lib = concat!(
    "#!lua name=mat\n",
    "redis.register_function('def_bool', function(keys, args)\n",
    "  return { true, false }\n",
    "end)\n",
    "server.register_function{\n",
    "  function_name = 'r3_row',\n",
    "  callback = function(keys, args)\n",
    "    server.setresp(3)\n",
    "    local cur = server.call('HGET', keys[1], 'missing')\n",
    "    if not cur then\n",
    "      return { true, false, cjson.null, { map = { a = 1 } } }\n",
    "    end\n",
    "    return { cur }\n",
    "  end,\n",
    "  flags = { 'no-writes' },\n",
    "}\n",
  );
  assert_eq!(
    run_ok(&server, &mut resp3, &["FUNCTION", "LOAD", lib]).await,
    b"$3\r\nmat\r\n"
  );

  // 1. A default RESP2 script keeps its value semantics, while the null reply
  // is still encoded with the RESP3 null the session negotiated.
  let out_def_on_r3 = run_ok(&server, &mut resp3, &["FCALL", "def_bool", "0"]).await;
  assert_eq!(out_def_on_r3, b"*2\r\n:1\r\n_\r\n");

  // 2. `server.setresp(3)` emits true/false/null/map natively on a RESP3 session.
  let out_r3_on_r3 = run_ok(&server, &mut resp3, &["FCALL_RO", "r3_row", "1", "h:1"]).await;
  assert_eq!(
    out_r3_on_r3,
    b"*4\r\n#t\r\n#f\r\n_\r\n%1\r\n$1\r\na\r\n:1\r\n"
  );

  // 3. Same RESP3 function downgraded cleanly for a RESP2 session.
  let out_r3_on_r2 = run_ok(&server, &mut resp2, &["FCALL_RO", "r3_row", "1", "h:1"]).await;
  assert_eq!(
    out_r3_on_r2,
    b"*4\r\n:1\r\n:0\r\n$-1\r\n*2\r\n$1\r\na\r\n:1\r\n"
  );

  // 4. Subsequent EVAL without setresp(3) must NOT inherit RESP3 from prior call.
  let isolated = run_ok(
    &server,
    &mut resp3,
    &[
      "EVAL",
      "return { redis.call('GET', 'missing_k'), true }",
      "0",
    ],
  )
  .await;
  assert_eq!(isolated, b"*2\r\n_\r\n:1\r\n");

  // 5. EVAL_RO rejects writes, allows reads with `redis.setresp(3)`.
  let ro_err = run_ok(
    &server,
    &mut resp3,
    &["EVAL_RO", "return redis.call('SET', 'k1', 'v1')", "1", "k1"],
  )
  .await;
  assert!(
    ro_err.starts_with(b"-ERR Write commands are not allowed from read-only scripts"),
    "unexpected EVAL_RO error: {:?}",
    String::from_utf8_lossy(&ro_err)
  );
  let ro_ok = run_ok(
    &server,
    &mut resp3,
    &[
      "EVAL_RO",
      "redis.setresp(3) local v = redis.call('GET', 'missing_k') return v == nil",
      "0",
    ],
  )
  .await;
  assert_eq!(ro_ok, b"#t\r\n");
}

#[hio::test]
async fn lua_setresp_accepts_numeric_text_and_switches_both_ways() {
  let server = mock_server();
  let mut resp3 = session_with_version(&server, RespVersion::Resp3, 3).await;
  let upgraded = run_ok(
    &server,
    &mut resp3,
    &["EVAL", "redis.setresp('3') return true", "0"],
  )
  .await;
  assert_eq!(upgraded, b"#t\r\n");
  let downgraded = run_ok(
    &server,
    &mut resp3,
    &[
      "EVAL",
      "server.setresp(3) server.setresp('2') return true",
      "0",
    ],
  )
  .await;
  assert_eq!(downgraded, b":1\r\n");
}

#[hio::test]
async fn lua_multi_line_text_and_raised_errors_stay_single_line() {
  let server = mock_server();
  let mut session = session_with_version(&server, RespVersion::Resp3, 4).await;
  assert_eq!(
    run_ok(
      &server,
      &mut session,
      &["EVAL", "return { ok = 'a\\r\\nb' }", "0"]
    )
    .await,
    b"+a  b\r\n"
  );
  assert_eq!(
    run_ok(
      &server,
      &mut session,
      &["EVAL", "return { err = 'c\\nd' }", "0"]
    )
    .await,
    b"-c d\r\n"
  );
  assert_eq!(
    run_ok(
      &server,
      &mut session,
      &[
        "EVAL",
        "redis.setresp(3) return { big_number = '1\\r\\n2' }",
        "0",
      ],
    )
    .await,
    b"(1  2\r\n"
  );

  // A raised error carrying a newline must stay one frame, not break the stream.
  let raised = run_ok(
    &server,
    &mut session,
    &["EVAL", "error('line1\\nline2')", "0"],
  )
  .await;
  assert!(
    raised.starts_with(b"-ERR "),
    "unexpected raised reply: {:?}",
    String::from_utf8_lossy(&raised)
  );
  assert_eq!(raised.iter().filter(|byte| **byte == b'\n').count(), 1);
  assert!(raised.ends_with(b"\r\n"));
}

#[hio::test]
async fn lua_map_and_set_keep_integer_and_boolean_keys() {
  let server = mock_server();
  let mut session = session_with_version(&server, RespVersion::Resp3, 5).await;
  let map = run_ok(
    &server,
    &mut session,
    &[
      "EVAL",
      "redis.setresp(3) return { map = { [true] = 'yes', [7] = 'seven' } }",
      "0",
    ],
  )
  .await;
  let map_text = String::from_utf8_lossy(&map);
  assert!(
    map_text.starts_with("%2\r\n"),
    "unexpected map: {map_text:?}"
  );
  assert!(map_text.contains("#t\r\n$3\r\nyes\r\n"));
  assert!(map_text.contains(":7\r\n$5\r\nseven\r\n"));

  let set = run_ok(
    &server,
    &mut session,
    &[
      "EVAL",
      "redis.setresp(3) return { set = { [true] = true, [7] = true } }",
      "0",
    ],
  )
  .await;
  let set_text = String::from_utf8_lossy(&set);
  assert!(
    set_text.starts_with("~2\r\n"),
    "unexpected set: {set_text:?}"
  );
  assert!(set_text.contains("#t\r\n"));
  assert!(set_text.contains(":7\r\n"));
}
