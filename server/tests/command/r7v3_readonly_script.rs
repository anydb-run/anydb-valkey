//! Read-only script gates, `CMD_NOSCRIPT` isolation and read/write accounting.

use anydb_valkey_server::ValkeySession;

use crate::support::{
  command::{default_session, run_str, text},
  snapshot::{MockServer, mock_server},
};

const RO_SCRIPT: &str = r#"local tunpack = table.unpack or unpack
local cmd = ARGV[1]
local arg_li = {}
for i = 2, #ARGV do arg_li[#arg_li + 1] = ARGV[i] end
return redis.call(cmd, tunpack(arg_li))"#;

const RO_LIB: &str = r#"#!lua name=r7v3_ro
local tunpack = table.unpack or unpack
redis.register_function{ function_name = 'run', callback = function(keys, args)
  local cmd = args[1]
  local arg_li = {}
  for i = 2, #args do arg_li[#arg_li + 1] = args[i] end
  return redis.call(cmd, tunpack(arg_li))
end, flags = { 'no-writes' } }
"#;

const WRITE_CASE_LI: &[&[&str]] = &[
  &["XGROUP", "CREATE", "r7:s", "r7:g", "0", "MKSTREAM"],
  &["PUBLISH", "r7:ch", "msg"],
  &["SPUBLISH", "r7:ch", "msg"],
  &["JSON.SET", "r7:j", "$", "1"],
  &[
    "FT.CREATE",
    "r7:bad:idx",
    "PREFIX",
    "1",
    "r7:bad:",
    "SCHEMA",
    "t",
    "TEXT",
  ],
  &["BITFIELD", "r7:bf", "SET", "u8", "0", "1"],
  &["BITFIELD", "r7:bf", "INCRBY", "u8", "0", "1"],
  &["BITFIELD", "r7:bf", "GET", "u8"],
  &["ACL", "SETUSER", "r7_evil", "on"],
  &["FUNCTION", "LOAD", "x"],
  &["GETSET", "r7:k", "v"],
  &["BRPOPLPUSH", "r7:src", "r7:dst", "0"],
  &[
    "GEORADIUS",
    "r7:geo",
    "15",
    "37",
    "10",
    "km",
    "STORE",
    "r7:g",
  ],
  &["XSETID", "r7:s", "1-0"],
];

const READ_CASE_LI: &[&[&str]] = &[
  &["GET", "r7:k"],
  &["KEYS", "r7:*"],
  &["JSON.GET", "r7:j"],
  &["FT.SEARCH", "r7:idx", "hello"],
  &["BITFIELD", "r7:bf", "GET", "u8", "0"],
  &["BITFIELD", "r7:bf", "OVERFLOW", "WRAP", "GET", "u8", "0"],
  &["OBJECT", "ENCODING", "r7:k"],
  &["MEMORY", "USAGE", "r7:k"],
  &["XINFO", "GROUPS", "r7:s"],
  &["LCS", "r7:a", "r7:b", "LEN"],
  &["HSTRLEN", "r7:h", "f"],
  &["EXPIRETIME", "r7:a"],
  &["PEXPIRETIME", "r7:a"],
  &["GEORADIUS_RO", "r7:geo", "15", "37", "10", "km"],
  &["GEORADIUSBYMEMBER_RO", "r7:geo", "r7:m", "10", "km"],
  &["TOUCH", "r7:k"],
];

const NOSCRIPT_CASE_LI: &[&[&str]] = &[
  &["CONFIG", "GET", "databases"],
  &["ACL", "SETUSER", "r7_script_user", "on"],
  &["FUNCTION", "LOAD", "x"],
  &["SCRIPT", "FLUSH"],
  &["REPLICAOF", "NO", "ONE"],
];

#[derive(Debug, Clone, Copy)]
enum RoMode {
  Eval,
  EvalSha,
  Fcall,
}

impl RoMode {
  const ALL: [Self; 3] = [Self::Eval, Self::EvalSha, Self::Fcall];
}

fn bulk_text(raw: &[u8]) -> String {
  let reply = text(raw);
  let (_, rest) = reply.split_once("\r\n").expect("bulk header");
  rest.split_once("\r\n").expect("bulk body").0.to_owned()
}

fn last_integer(raw: &[u8]) -> i64 {
  let reply = text(raw);
  let trimmed = reply.trim_end();
  let start = trimmed.rfind(':').expect("integer prefix");
  trimmed[start + 1..].parse().expect("integer reply")
}

async fn run_ro_script(
  server: &MockServer,
  session: &mut ValkeySession,
  mode: RoMode,
  sha: &str,
  cmd_li: &[&str],
) -> Vec<u8> {
  let mut arg_li: Vec<&str> = match mode {
    RoMode::Eval => vec!["EVAL_RO", RO_SCRIPT, "0"],
    RoMode::EvalSha => vec!["EVALSHA_RO", sha, "0"],
    RoMode::Fcall => vec!["FCALL_RO", "run", "0"],
  };
  arg_li.extend_from_slice(cmd_li);
  run_str(server, session, &arg_li).await.0
}

async fn load_ro_artifacts(server: &MockServer, session: &mut ValkeySession) -> String {
  let (out, _) = run_str(server, session, &["SCRIPT", "LOAD", RO_SCRIPT]).await;
  let sha = bulk_text(&out);
  assert_eq!(sha.len(), 40, "unexpected SHA reply {}", text(&out));
  let (out, _) = run_str(server, session, &["FUNCTION", "LOAD", RO_LIB]).await;
  assert_eq!(
    out,
    b"$7\r\nr7v3_ro\r\n",
    "function load failed: {}",
    text(&out)
  );
  sha
}

async fn seed_read_fixture(server: &MockServer, session: &mut ValkeySession) {
  for arg_li in [
    ["SET", "r7:k", "v"].as_slice(),
    ["JSON.SET", "r7:j", "$", r#"{"a":1}"#].as_slice(),
    ["BITFIELD", "r7:bf", "SET", "u8", "0", "3"].as_slice(),
    [
      "FT.CREATE",
      "r7:idx",
      "PREFIX",
      "1",
      "r7:doc:",
      "SCHEMA",
      "title",
      "TEXT",
    ]
    .as_slice(),
    ["HSET", "r7:doc:1", "title", "hello"].as_slice(),
    ["HSET", "r7:doc:2", "title", "world"].as_slice(),
    ["XGROUP", "CREATE", "r7:s", "r7:sg", "0", "MKSTREAM"].as_slice(),
    ["SET", "r7:a", "ohmytext"].as_slice(),
    ["SET", "r7:b", "mynewtext"].as_slice(),
    ["HSET", "r7:h", "f", "hello"].as_slice(),
    ["GEOADD", "r7:geo", "15", "37", "r7:m"].as_slice(),
  ] {
    let (out, _) = run_str(server, session, arg_li).await;
    assert!(
      !text(&out).starts_with('-'),
      "{arg_li:?} failed: {}",
      text(&out)
    );
  }
}

async fn open_cursor(server: &MockServer, session: &mut ValkeySession, index: &str) -> String {
  let (out, _) = run_str(
    server,
    session,
    &[
      "FT.SEARCH",
      index,
      "*",
      "LIMIT",
      "0",
      "1",
      "WITHCURSOR",
      "COUNT",
      "1",
    ],
  )
  .await;
  let cursor = last_integer(&out);
  assert!(cursor > 0, "cursor setup failed: {}", text(&out));
  cursor.to_string()
}

#[hio::test]
async fn readonly_scripts_reject_write_commands() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let sha = load_ro_artifacts(&server, &mut session).await;
  for mode in RoMode::ALL {
    for cmd_li in WRITE_CASE_LI {
      let out = run_ro_script(&server, &mut session, mode, &sha, cmd_li).await;
      let msg = text(&out);
      assert!(
        msg.starts_with('-') && msg.contains("not allowed"),
        "{mode:?} {cmd_li:?} must be rejected, got {msg}"
      );
    }
  }
}

#[hio::test]
async fn readonly_scripts_allow_read_commands() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  seed_read_fixture(&server, &mut session).await;
  let sha = load_ro_artifacts(&server, &mut session).await;
  for mode in RoMode::ALL {
    for cmd_li in READ_CASE_LI {
      let out = run_ro_script(&server, &mut session, mode, &sha, cmd_li).await;
      let msg = text(&out);
      assert!(
        !msg.starts_with('-'),
        "{mode:?} {cmd_li:?} must pass, got {msg}"
      );
      match cmd_li[0] {
        "GET" => assert_eq!(out, b"$1\r\nv\r\n", "{mode:?} GET"),
        "KEYS" => assert!(msg.contains("r7:k"), "{mode:?} KEYS: {msg}"),
        "JSON.GET" => assert!(msg.contains("\"a\":1"), "{mode:?} JSON.GET: {msg}"),
        "FT.SEARCH" => assert!(msg.starts_with("*3\r\n:1\r\n"), "{mode:?} FT.SEARCH: {msg}"),
        "BITFIELD" => assert_eq!(out, b"*1\r\n:3\r\n", "{mode:?} BITFIELD"),
        "OBJECT" => assert!(msg.starts_with('$'), "{mode:?} OBJECT: {msg}"),
        "MEMORY" => assert!(msg.starts_with(':'), "{mode:?} MEMORY: {msg}"),
        "XINFO" => assert!(
          msg.starts_with('*') && msg.contains("r7:sg"),
          "{mode:?} XINFO: {msg}"
        ),
        _ => {}
      }
    }
    let cursor = open_cursor(&server, &mut session, "r7:idx").await;
    let out = run_ro_script(
      &server,
      &mut session,
      mode,
      &sha,
      &["FT.CURSOR", "READ", "r7:idx", &cursor, "COUNT", "1"],
    )
    .await;
    let msg = text(&out);
    assert!(
      !msg.starts_with('-'),
      "{mode:?} FT.CURSOR READ must pass, got {msg}"
    );
  }
}

#[hio::test]
async fn readonly_scripts_reject_ft_cursor_del() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  seed_read_fixture(&server, &mut session).await;
  let sha = load_ro_artifacts(&server, &mut session).await;
  for mode in RoMode::ALL {
    let cursor = open_cursor(&server, &mut session, "r7:idx").await;
    let out = run_ro_script(
      &server,
      &mut session,
      mode,
      &sha,
      &["FT.CURSOR", "DEL", "r7:idx", &cursor],
    )
    .await;
    let msg = text(&out);
    assert!(
      msg.starts_with('-') && msg.contains("not allowed"),
      "{mode:?} FT.CURSOR DEL must be rejected, got {msg}"
    );
  }
}

#[hio::test]
async fn scripts_block_noscript_commands() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  for cmd_li in NOSCRIPT_CASE_LI {
    let mut arg_li = vec!["EVAL", RO_SCRIPT, "0"];
    arg_li.extend_from_slice(cmd_li);
    let (out, _) = run_str(&server, &mut session, &arg_li).await;
    let msg = text(&out);
    assert!(
      msg.starts_with('-') && msg.contains("not allowed from script"),
      "{cmd_li:?} must be blocked by CMD_NOSCRIPT, got {msg}"
    );
  }
}

#[hio::test]
async fn xgroup_create_registers_nonzero_db_mapping() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["SELECT", "4"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XGROUP", "CREATE", "s", "g", "0", "MKSTREAM"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "XGROUP CREATE failed: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["INFO", "keyspace"]).await;
  let info = text(&out);
  assert!(info.contains("db4:keys="), "db4 mapping missing: {info}");
  let (out, _) = run_str(&server, &mut session, &["FLUSHALL"]).await;
  assert_eq!(out, b"+OK\r\n", "FLUSHALL failed: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["INFO", "keyspace"]).await;
  let info = text(&out);
  assert!(
    !info.contains("db4:keys="),
    "FLUSHALL left db4 behind: {info}"
  );
}

#[hio::test]
async fn usage_accounts_subcommand_and_json_ft_categories() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XGROUP", "CREATE", "u:s", "u:g", "0", "MKSTREAM"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let slice = session.take_usage_slice(0).expect("xgroup usage");
  assert_eq!(
    (slice.read_op_cnt, slice.write_op_cnt),
    (0, 1),
    "XGROUP CREATE"
  );
  let (out, _) = run_str(&server, &mut session, &["JSON.SET", "u:j", "$", "1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let slice = session.take_usage_slice(0).expect("json set usage");
  assert_eq!((slice.read_op_cnt, slice.write_op_cnt), (0, 1), "JSON.SET");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "u:j"]).await;
  assert_eq!(out, b"$1\r\n1\r\n");
  let slice = session.take_usage_slice(0).expect("json get usage");
  assert_eq!((slice.read_op_cnt, slice.write_op_cnt), (1, 0), "JSON.GET");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "u:idx",
      "PREFIX",
      "1",
      "u:doc:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["HSET", "u:doc:1", "title", "hello"],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["HSET", "u:doc:2", "title", "world"],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  assert!(session.take_usage_slice(0).is_some());
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "u:idx", "hello"]).await;
  assert!(!text(&out).starts_with('-'), "{}", text(&out));
  let slice = session.take_usage_slice(0).expect("ft search usage");
  assert_eq!((slice.read_op_cnt, slice.write_op_cnt), (1, 0), "FT.SEARCH");
  let cursor = open_cursor(&server, &mut session, "u:idx").await;
  assert!(session.take_usage_slice(0).is_some());
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.CURSOR", "DEL", "u:idx", &cursor],
  )
  .await;
  assert_eq!(out, b":1\r\n", "{}", text(&out));
  let slice = session.take_usage_slice(0).expect("ft cursor del usage");
  assert_eq!(
    (slice.read_op_cnt, slice.write_op_cnt),
    (0, 1),
    "FT.CURSOR DEL"
  );
}
