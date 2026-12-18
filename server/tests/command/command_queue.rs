//! End-to-end RESP suites for list, blocking-pop and stream commands.

use anydb_valkey_queue::DEFAULT_MAX_ITEM_CNT;
use hio::join;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  block_on,
  command::{default_session, execute, run_cmd, run_str, text},
  snapshot::mock_server,
};

fn arg_li<'a>(raw: &'a [&'a str]) -> Vec<&'a [u8]> {
  raw.iter().map(|arg| arg.as_bytes()).collect()
}

/// Returns the net exact storage byte change recorded by one command.
fn take_net_byte(session: &mut anydb_valkey_server::ValkeySession) -> i128 {
  session
    .take_storage_transition_li()
    .iter()
    .map(|transition| {
      let before = transition
        .before
        .map_or(0, |object| i128::from(object.byte));
      let after = transition.after.map_or(0, |object| i128::from(object.byte));
      after - before
    })
    .sum()
}

#[hio::test]
async fn list_family_roundtrip() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let _ = session.take_storage_transition_li();
  let (out, _) = run_str(&server, &mut session, &["RPUSH", "q", "a", "b", "c"]).await;
  assert_eq!(out, b":3\r\n");
  assert!(take_net_byte(&mut session) > 0);
  let (out, _) = run_str(&server, &mut session, &["LPUSH", "q", "z"]).await;
  assert_eq!(out, b":4\r\n");
  assert!(take_net_byte(&mut session) > 0);
  let (out, _) = run_str(&server, &mut session, &["LLEN", "q"]).await;
  assert_eq!(out, b":4\r\n");
  let (out, _) = run_str(&server, &mut session, &["LINDEX", "q", "0"]).await;
  assert_eq!(out, b"$1\r\nz\r\n");
  let (out, _) = run_str(&server, &mut session, &["LRANGE", "q", "0", "-1"]).await;
  assert_eq!(out, b"*4\r\n$1\r\nz\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n");
  let (out, _) = run_str(&server, &mut session, &["LSET", "q", "0", "y"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["LINSERT", "q", "BEFORE", "y", "w"]).await;
  assert_eq!(out, b":5\r\n");
  let (out, _) = run_str(&server, &mut session, &["LPOS", "q", "b"]).await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_str(&server, &mut session, &["LREM", "q", "0", "w"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["LTRIM", "q", "0", "1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["LLEN", "q"]).await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["LMOVE", "q", "q2", "LEFT", "RIGHT"],
  )
  .await;
  assert_eq!(out, b"$1\r\ny\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["LMPOP", "2", "q", "q2", "LEFT", "COUNT", "5"],
  )
  .await;
  assert!(text(&out).starts_with("*2\r\n$1\r\nq\r\n"));
  let (out, _) = run_str(&server, &mut session, &["LPUSHX", "none", "x"]).await;
  assert_eq!(out, b":0\r\n");
  let _ = session.take_storage_transition_li();
  let (out, _) = run_str(&server, &mut session, &["LPOP", "q2"]).await;
  assert_eq!(out, b"$1\r\ny\r\n");
  assert!(take_net_byte(&mut session) < 0);
}

#[hio::test]
async fn rpoplpush_moves_and_rotates() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["RPUSH", "src", "a", "b", "c"]).await;
  assert_eq!(out, b":3\r\n");
  let (out, _) = run_str(&server, &mut session, &["RPOPLPUSH", "src", "dst"]).await;
  assert_eq!(out, b"$1\r\nc\r\n");
  let (out, _) = run_str(&server, &mut session, &["LRANGE", "src", "0", "-1"]).await;
  assert_eq!(out, b"*2\r\n$1\r\na\r\n$1\r\nb\r\n");
  let (out, _) = run_str(&server, &mut session, &["LRANGE", "dst", "0", "-1"]).await;
  assert_eq!(out, b"*1\r\n$1\r\nc\r\n");
  // A self-move rotates the list instead of duplicating the tail.
  let (out, _) = run_str(&server, &mut session, &["RPOPLPUSH", "src", "src"]).await;
  assert_eq!(out, b"$1\r\nb\r\n");
  let (out, _) = run_str(&server, &mut session, &["LRANGE", "src", "0", "-1"]).await;
  assert_eq!(out, b"*2\r\n$1\r\nb\r\n$1\r\na\r\n");
  let (out, _) = run_str(&server, &mut session, &["RPOPLPUSH", "none", "dst"]).await;
  assert_eq!(out, b"$-1\r\n");
  // BullMQ calls RPOPLPUSH from Lua, so the script host must dispatch it too.
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"EVAL",
      b"return redis.call('RPOPLPUSH', KEYS[1], KEYS[2])",
      b"2",
      b"src",
      b"dst",
    ],
  )
  .await;
  assert_eq!(out, b"$1\r\na\r\n");
}

#[hio::test]
async fn blocking_pop_wakes_on_push() {
  let server = mock_server();
  let mut consumer = default_session(&server, 1).await;
  let mut producer = default_session(&server, 2).await;
  let (blpop, push) = block_on(join(
    run_str(&server, &mut consumer, &["BLPOP", "wake", "1"]),
    run_str(&server, &mut producer, &["RPUSH", "wake", "item"]),
  ));
  assert_eq!(push.0, b":1\r\n");
  assert_eq!(blpop.0, b"*2\r\n$4\r\nwake\r\n$4\r\nitem\r\n");
}

#[hio::test]
async fn blocking_commands_time_out_as_null() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let cmd_li: [&[&str]; 6] = [
    &["BLPOP", "none", "0.05"],
    &["BRPOP", "none", "0.05"],
    &["BLMOVE", "none", "dst", "LEFT", "RIGHT", "0.05"],
    &["BLMPOP", "0.05", "1", "none", "LEFT"],
    &["BZPOPMIN", "none", "0.05"],
    &["BZMPOP", "0.05", "1", "none", "MIN"],
  ];
  for cmd in cmd_li {
    let (out, _) = run_str(&server, &mut session, cmd).await;
    assert_eq!(out, b"$-1\r\n", "blocking command must time out as null");
  }
  let (out, _) = run_str(&server, &mut session, &["INFO", "clients"]).await;
  assert!(text(&out).contains("blocked_clients:0"));
}

#[hio::test]
async fn info_clients_reports_active_blocked_client() {
  let server = mock_server();
  let mut blocked = default_session(&server, 1).await;
  let mut observer = default_session(&server, 2).await;
  let (block_out, (info_out, push_out)) = block_on(join(
    run_str(&server, &mut blocked, &["BLPOP", "wake", "0"]),
    async {
      let info = run_str(&server, &mut observer, &["INFO", "clients"]).await;
      let push = run_str(&server, &mut observer, &["RPUSH", "wake", "item"]).await;
      (info, push)
    },
  ));
  assert!(
    text(&info_out.0).contains("blocked_clients:1"),
    "INFO clients must report the active blocked client, got {}",
    text(&info_out.0)
  );
  assert_eq!(push_out.0, b":1\r\n");
  assert_eq!(block_out.0, b"*2\r\n$4\r\nwake\r\n$4\r\nitem\r\n");
}

#[hio::test]
async fn blocking_sorted_set_pop_wakes_on_add() {
  let server = mock_server();
  let mut consumer = default_session(&server, 1).await;
  let mut producer = default_session(&server, 2).await;
  let (bzpop, add) = block_on(join(
    run_str(&server, &mut consumer, &["BZPOPMIN", "wz", "1"]),
    run_str(&server, &mut producer, &["ZADD", "wz", "5", "m"]),
  ));
  assert_eq!(add.0, b":1\r\n");
  assert_eq!(bzpop.0, b"*3\r\n$2\r\nwz\r\n$1\r\nm\r\n$1\r\n5\r\n");
}

#[hio::test]
async fn stream_entry_and_trim_commands() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["XADD", "s", "*", "f", "v"]).await;
  assert!(text(&out).contains('-'), "XADD: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["XLEN", "s"]).await;
  assert_eq!(out, b":1\r\n");
  run_str(&server, &mut session, &["XADD", "s", "*", "f", "v2"]).await;
  let (out, _) = run_str(&server, &mut session, &["XRANGE", "s", "-", "+"]).await;
  assert!(text(&out).starts_with("*2"));
  let (out, _) = run_str(&server, &mut session, &["XREVRANGE", "s", "+", "-"]).await;
  assert!(text(&out).starts_with("*2"));
  let (out, _) = run_str(&server, &mut session, &["XTRIM", "s", "MAXLEN", "1"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["XINFO", "STREAM", "s"]).await;
  assert!(text(&out).contains("length"));
  let (out, _) = run_str(&server, &mut session, &["XRANGE", "s", "-", "+"]).await;
  let id = text(&out)
    .split("\r\n")
    .find(|line| line.contains('-') && line.len() > 2)
    .expect("stream id")
    .to_owned();
  let _ = session.take_storage_transition_li();
  let (out, _) = run_cmd(&server, &mut session, &[b"XDEL", b"s", id.as_bytes()]).await;
  assert_eq!(out, b":1\r\n");
  assert!(take_net_byte(&mut session) < 0);
}

#[hio::test]
async fn stream_group_read_claim_and_info() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  run_str(&server, &mut session, &["XADD", "s", "1-0", "f", "v"]).await;
  run_str(&server, &mut session, &["XADD", "s", "2-0", "f", "v2"]).await;
  let (out, _) = run_str(&server, &mut session, &["XGROUP", "CREATE", "s", "g", "0"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "XREADGROUP",
      "GROUP",
      "g",
      "c1",
      "COUNT",
      "1",
      "STREAMS",
      "s",
      ">",
    ],
  )
  .await;
  assert!(text(&out).contains("1-0"), "XREADGROUP: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["XPENDING", "s", "g"]).await;
  assert!(text(&out).starts_with("*4\r\n:1\r\n"));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XPENDING", "s", "g", "-", "+", "10"],
  )
  .await;
  assert!(text(&out).starts_with("*1"));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XCLAIM", "s", "g", "c2", "0", "1-0"],
  )
  .await;
  assert!(text(&out).starts_with("*1"), "XCLAIM: {}", text(&out));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XAUTOCLAIM", "s", "g", "c3", "0", "0-0", "COUNT", "10"],
  )
  .await;
  assert!(text(&out).starts_with("*3"));
  let (out, _) = run_str(&server, &mut session, &["XACK", "s", "g", "1-0"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["XINFO", "GROUPS", "s"]).await;
  assert!(text(&out).contains("g"));
  let (out, _) = run_str(&server, &mut session, &["XINFO", "CONSUMERS", "s", "g"]).await;
  assert!(text(&out).contains("c1"));
  let (out, _) = run_str(&server, &mut session, &["XGROUP", "DESTROY", "s", "g"]).await;
  assert_eq!(out, b":1\r\n");
}

#[hio::test]
async fn abort_token_cancels_blocking_pop_and_clears_blocked_clients() {
  let server = mock_server();
  let mut blocked = default_session(&server, 1).await;
  let mut observer = default_session(&server, 2).await;
  let owned = vec![b"BLPOP".to_vec(), b"never".to_vec(), b"0".to_vec()];
  let source = AbortSource::new();
  let token = source.token();
  let mut out = LocalBufMut::new();
  let (result, ()) = block_on(join(
    server.execute(&mut blocked, &owned, &mut out, &token),
    async {
      source.abort();
    },
  ));
  assert!(
    result.is_err(),
    "an aborted blocking pop must not return a normal reply"
  );
  let (out, _) = run_str(&server, &mut observer, &["INFO", "clients"]).await;
  assert!(
    text(&out).contains("blocked_clients:0"),
    "a cancelled blocking command must release its blocked slot, got {}",
    text(&out)
  );
}

#[hio::test]
async fn stream_read_block_times_out_as_null() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["XADD", "s", "*", "f", "v"]).await;
  assert!(text(&out).contains('-'));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XREAD", "BLOCK", "50", "STREAMS", "s", "$"],
  )
  .await;
  assert_eq!(out, b"$-1\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XREAD", "COUNT", "10", "STREAMS", "s", "0"],
  )
  .await;
  assert!(text(&out).contains("f"));
}

#[hio::test]
async fn stream_batch_commands_enforce_item_budget_with_ordered_errors() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_cmd(&server, &mut session, &arg_li(&["SET", "str", "v"])).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XADD", "s", "1-0", "f", "v"]),
  )
  .await;
  assert!(!out.starts_with(b"-"), "XADD setup failed: {out:?}");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&["XGROUP", "CREATE", "s", "g", "0"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &arg_li(&[
      "XREADGROUP",
      "GROUP",
      "g",
      "c",
      "COUNT",
      "1",
      "STREAMS",
      "s",
      ">",
    ]),
  )
  .await;
  assert!(
    text(&out).contains("1-0"),
    "XREADGROUP setup failed: {out:?}"
  );

  let over = DEFAULT_MAX_ITEM_CNT + 1;
  let mut arg_li = Vec::with_capacity(2 + over);
  arg_li.push(b"XDEL".to_vec());
  arg_li.push(b"s".to_vec());
  for idx in 1..=over {
    arg_li.push(format!("{idx}-0").into_bytes());
  }
  let (out, _) = execute(&server, &mut session, &arg_li).await;
  assert_eq!(out, b"-ERR value is not an integer or out of range\r\n");
  arg_li[1] = b"str".to_vec();
  let (out, _) = execute(&server, &mut session, &arg_li).await;
  assert!(
    out.starts_with(b"-WRONGTYPE"),
    "wrong type must win: {out:?}"
  );
  arg_li[1] = b"s".to_vec();
  arg_li[over + 1] = b"bad".to_vec();
  let (out, _) = execute(&server, &mut session, &arg_li).await;
  assert_eq!(
    out,
    b"-ERR Invalid stream ID specified as stream command argument\r\n"
  );
  arg_li[over + 1] = format!("{over}-0").into_bytes();

  arg_li[0] = b"XACK".to_vec();
  arg_li.insert(2, b"g".to_vec());
  let (out, _) = execute(&server, &mut session, &arg_li).await;
  assert_eq!(out, b"-ERR value is not an integer or out of range\r\n");
  arg_li[1] = b"str".to_vec();
  let (out, _) = execute(&server, &mut session, &arg_li).await;
  assert!(
    out.starts_with(b"-WRONGTYPE"),
    "wrong type must win: {out:?}"
  );
  arg_li[1] = b"s".to_vec();
  arg_li[over + 2] = b"bad".to_vec();
  let (out, _) = execute(&server, &mut session, &arg_li).await;
  assert_eq!(
    out,
    b"-ERR Invalid stream ID specified as stream command argument\r\n"
  );
  arg_li[over + 2] = format!("{over}-0").into_bytes();

  for id in &mut arg_li[3..] {
    id.clear();
    id.extend_from_slice(b"1-0");
  }
  let (out, _) = execute(&server, &mut session, &arg_li).await;
  assert_eq!(out, b":1\r\n");
  arg_li.remove(2);
  arg_li[0] = b"XDEL".to_vec();
  let (out, _) = execute(&server, &mut session, &arg_li).await;
  assert_eq!(out, b":1\r\n");
}
