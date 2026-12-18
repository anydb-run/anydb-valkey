//! Administrative command regressions: `CLIENT INFO/SETINFO`, `MEMORY`,
//! `OBJECT`, `SLOWLOG`, `MONITOR`, `DUMP/RESTORE`, `INFO` and `CONFIG GET`.

use core::str::from_utf8;

use crate::support::{
  command::{default_session, execute, run_str, text},
  snapshot::mock_server,
};

/// Builds a byte argument list with an opaque payload in the middle.
fn owned_args(head: &[&str], payload: &[u8], tail: &[&str]) -> Vec<Vec<u8>> {
  let mut owned: Vec<Vec<u8>> = head.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  owned.push(payload.to_vec());
  owned.extend(tail.iter().map(|arg| arg.as_bytes().to_vec()));
  owned
}

fn bulk_of(raw: &[u8]) -> Vec<u8> {
  let body = raw.strip_prefix(b"$").expect("bulk reply");
  let split = body
    .windows(2)
    .position(|pair| pair == b"\r\n")
    .expect("bulk header");
  let len: usize = from_utf8(&body[..split])
    .expect("bulk length")
    .parse()
    .expect("bulk length");
  body[split + 2..split + 2 + len].to_vec()
}

fn int_of(raw: &[u8]) -> i64 {
  from_utf8(raw.strip_prefix(b":").expect("integer reply"))
    .expect("integer text")
    .trim_end()
    .parse()
    .expect("integer body")
}

#[hio::test]
async fn client_info_and_setinfo_reflect_session_state() {
  let server = mock_server();
  let mut session = default_session(&server, 7).await;
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "SETNAME", "tester"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["CLIENT", "SETINFO", "LIB-NAME", "ioredis"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["CLIENT", "SETINFO", "LIB-VER", "5.4.1"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "INFO"]).await;
  let line = text(&bulk_of(&out));
  for field in [
    "id=",
    "addr=",
    "name=tester",
    "age=",
    "idle=",
    "db=0",
    "resp=2",
    "cmd=client|info",
    "user=default",
    "lib-name=ioredis",
    "lib-ver=5.4.1",
  ] {
    assert!(line.contains(field), "missing {field} in {line}");
  }
  let (out, _) = run_str(
    &server,
    &mut session,
    &["CLIENT", "SETINFO", "LIB-TYPE", "x"],
  )
  .await;
  assert!(text(&out).starts_with("-ERR CLIENT SETINFO"));
  let long = "x".repeat(129);
  let (out, _) = run_str(
    &server,
    &mut session,
    &["CLIENT", "SETINFO", "LIB-NAME", &long],
  )
  .await;
  assert!(text(&out).starts_with("-ERR lib-name"));
}

#[hio::test]
async fn memory_usage_is_bounded_and_reports_stat() {
  let server = mock_server();
  let mut session = default_session(&server, 8).await;
  let field_li: Vec<String> = (0..200).map(|idx| format!("f{idx}")).collect();
  let mut hset = vec!["HSET".to_owned(), "big".to_owned()];
  for field in &field_li {
    hset.push(field.clone());
    hset.push("value-payload".to_owned());
  }
  let hset_li: Vec<&str> = hset.iter().map(String::as_str).collect();
  let (out, _) = run_str(&server, &mut session, &hset_li).await;
  assert_eq!(int_of(&out), 200);
  let (out, _) = run_str(&server, &mut session, &["MEMORY", "USAGE", "big"]).await;
  let big = int_of(&out);
  assert!(big > 0, "memory usage must be positive");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["MEMORY", "USAGE", "big", "SAMPLES", "0"],
  )
  .await;
  assert!(int_of(&out) > 0);
  let (out, _) = run_str(
    &server,
    &mut session,
    &["MEMORY", "USAGE", "big", "SAMPLES", "bad"],
  )
  .await;
  assert!(text(&out).starts_with("-ERR value is not an integer"));
  let (out, _) = run_str(&server, &mut session, &["MEMORY", "USAGE", "missing"]).await;
  assert_eq!(out, b"$-1\r\n");
  let (out, _) = run_str(&server, &mut session, &["MEMORY", "STATS"]).await;
  let body = text(&out);
  assert!(body.contains("used_memory"), "missing used_memory: {body}");
  assert!(body.contains("keys.count"), "missing keys.count: {body}");
}

#[hio::test]
async fn object_reports_real_encoding_and_missing_key() {
  let server = mock_server();
  let mut session = default_session(&server, 9).await;
  let cases = [
    (vec!["SET", "int", "123"], "int"),
    (vec!["SET", "short", "abc"], "embstr"),
    (vec!["HSET", "hash", "f", "v"], "listpack"),
    (vec!["SADD", "intset", "1", "2", "3"], "intset"),
    (vec!["SADD", "strset", "a", "b"], "listpack"),
    (vec!["ZADD", "zset", "1", "a"], "listpack"),
    (vec!["LPUSH", "list", "a"], "listpack"),
  ];
  for (cmd, expected) in cases {
    let (out, _) = run_str(&server, &mut session, &cmd).await;
    assert!(!text(&out).starts_with('-'), "setup failed: {}", text(&out));
    let key = cmd[1];
    let (out, _) = run_str(&server, &mut session, &["OBJECT", "ENCODING", key]).await;
    assert_eq!(text(&bulk_of(&out)), expected, "encoding of {key}");
  }
  let big = "x".repeat(70_000);
  let (..) = run_str(&server, &mut session, &["SET", "raw", &big]).await;
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "ENCODING", "raw"]).await;
  assert_eq!(text(&bulk_of(&out)), "raw");
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "ENCODING", "missing"]).await;
  assert_eq!(out, b"$-1\r\n");
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "REFCOUNT", "int"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "IDLETIME", "int"]).await;
  assert!(int_of(&out) >= 0);
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "FREQ", "int"]).await;
  assert!(text(&out).contains("LFU maxmemory policy"));
}

#[hio::test]
async fn object_promotes_large_container_to_external_encoding() {
  let server = mock_server();
  let mut session = default_session(&server, 10).await;
  let mut hset = vec!["HSET".to_owned(), "bighash".to_owned()];
  let mut sadd = vec!["SADD".to_owned(), "bigset".to_owned()];
  let mut zadd = vec!["ZADD".to_owned(), "bigzset".to_owned()];
  let mut lpush = vec!["LPUSH".to_owned(), "biglist".to_owned()];
  for idx in 0..200 {
    hset.push(format!("f{idx}"));
    hset.push("value".to_owned());
    sadd.push(format!("m{idx}"));
    zadd.push(idx.to_string());
    zadd.push(format!("m{idx}"));
    lpush.push(format!("e{idx}"));
  }
  for cmd in [hset, sadd, zadd, lpush] {
    let cmd_li: Vec<&str> = cmd.iter().map(String::as_str).collect();
    let (out, _) = run_str(&server, &mut session, &cmd_li).await;
    assert!(!text(&out).starts_with('-'), "setup failed: {}", text(&out));
  }
  for (key, expected) in [
    ("bighash", "hashtable"),
    ("bigset", "hashtable"),
    ("bigzset", "skiplist"),
    ("biglist", "quicklist"),
  ] {
    let (out, _) = run_str(&server, &mut session, &["OBJECT", "ENCODING", key]).await;
    assert_eq!(text(&bulk_of(&out)), expected, "encoding of {key}");
  }
}

#[hio::test]
async fn slowlog_ring_overwrites_and_resets() {
  let server = mock_server();
  let mut session = default_session(&server, 11).await;
  for idx in 0..130_u32 {
    let raw = idx.to_string();
    let arg_li = [b"SET".to_vec(), b"k".to_vec(), raw.into_bytes()];
    server.slowlog_record(&session, &arg_li, 20_000);
  }
  let (out, _) = run_str(&server, &mut session, &["SLOWLOG", "LEN"]).await;
  assert_eq!(out, b":128\r\n");
  let (out, _) = run_str(&server, &mut session, &["SLOWLOG", "GET", "1"]).await;
  let body = text(&out);
  assert!(
    body.starts_with("*1\r\n*6\r\n:129\r\n"),
    "unexpected {body}"
  );
  let (out, _) = run_str(&server, &mut session, &["SLOWLOG", "GET", "-1"]).await;
  assert!(text(&out).starts_with("*128\r\n"));
  let (out, _) = run_str(&server, &mut session, &["SLOWLOG", "RESET"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["SLOWLOG", "LEN"]).await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_str(&server, &mut session, &["SLOWLOG", "GET", "bad"]).await;
  assert!(text(&out).starts_with("-ERR value is not an integer"));
}

#[hio::test]
async fn monitor_streams_command_of_one_session() {
  let server = mock_server();
  let mut watcher = default_session(&server, 12).await;
  let mut writer = default_session(&server, 13).await;
  let (out, _) = run_str(&server, &mut watcher, &["MONITOR"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut writer, &["PING"]).await;
  assert_eq!(out, b"+PONG\r\n");
  let (out, _) = run_str(&server, &mut writer, &["SET", "mon", "value"]).await;
  assert_eq!(out, b"+OK\r\n");
  // The watcher's own command drains the lines queued for its outbox.
  let (out, _) = run_str(&server, &mut watcher, &["PING"]).await;
  let body = text(&out);
  assert!(body.contains("\"PING\""), "missing PING line: {body}");
  assert!(
    body.contains("\"SET\" \"mon\" \"value\""),
    "missing SET line: {body}"
  );
  assert!(body.contains("[0 "), "missing db/addr prefix: {body}");
  drop(watcher);
}

#[hio::test]
async fn dump_and_restore_round_trip_every_supported_type() {
  let server = mock_server();
  let mut session = default_session(&server, 14).await;
  let setup = [
    vec!["SET", "s", "payload"],
    vec!["HSET", "h", "f1", "v1", "f2", "v2"],
    vec!["SADD", "st", "a", "b", "c"],
    vec!["ZADD", "z", "1", "a", "2", "b"],
    vec!["RPUSH", "l", "x", "y", "z"],
  ];
  for cmd in setup {
    let (out, _) = run_str(&server, &mut session, &cmd).await;
    assert!(!text(&out).starts_with('-'), "setup failed: {}", text(&out));
    let key = cmd[1];
    let (out, _) = run_str(&server, &mut session, &["DUMP", key]).await;
    let payload = bulk_of(&out);
    assert!(!payload.is_empty(), "empty dump of {key}");
    let (out, _) = run_str(&server, &mut session, &["DEL", key]).await;
    assert_eq!(int_of(&out), 1);
    let restore = owned_args(&["RESTORE", key, "0"], &payload, &[]);
    let (out, _) = execute(&server, &mut session, &restore).await;
    assert_eq!(text(&out), "+OK\r\n", "restore of {key}");
    let (out, _) = run_str(&server, &mut session, &["TYPE", key]).await;
    assert_ne!(text(&out), "+none\r\n", "missing {key}");
  }
  let (out, _) = run_str(&server, &mut session, &["GET", "s"]).await;
  assert_eq!(bulk_of(&out), b"payload");
  let (out, _) = run_str(&server, &mut session, &["HGET", "h", "f2"]).await;
  assert_eq!(bulk_of(&out), b"v2");
  let (out, _) = run_str(&server, &mut session, &["SCARD", "st"]).await;
  assert_eq!(int_of(&out), 3);
  let (out, _) = run_str(&server, &mut session, &["ZSCORE", "z", "b"]).await;
  assert_eq!(bulk_of(&out), b"2");
  let (out, _) = run_str(&server, &mut session, &["LRANGE", "l", "0", "-1"]).await;
  assert!(text(&out).contains("x"));
}

#[hio::test]
async fn restore_rejects_busy_key_corrupt_payload_and_applies_ttl() {
  let server = mock_server();
  let mut session = default_session(&server, 15).await;
  let (..) = run_str(&server, &mut session, &["SET", "src", "value"]).await;
  let (out, _) = run_str(&server, &mut session, &["DUMP", "src"]).await;
  let payload = bulk_of(&out);
  let (..) = run_str(&server, &mut session, &["SET", "dst", "other"]).await;
  let busy = owned_args(&["RESTORE", "dst", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &busy).await;
  assert!(text(&out).starts_with("-BUSYKEY"));
  let replace = owned_args(&["RESTORE", "dst", "0"], &payload, &["REPLACE"]);
  let (out, _) = execute(&server, &mut session, &replace).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["GET", "dst"]).await;
  assert_eq!(bulk_of(&out), b"value");

  let mut corrupt = payload.clone();
  let last = corrupt.len() - 1;
  corrupt[last] ^= 0xff;
  let corrupt_arg = owned_args(&["RESTORE", "fresh", "0"], &corrupt, &[]);
  let (out, _) = execute(&server, &mut session, &corrupt_arg).await;
  assert!(text(&out).contains("DUMP payload version or checksum are wrong"));

  let ttl = owned_args(&["RESTORE", "fresh", "5000"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &ttl).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["PTTL", "fresh"]).await;
  assert!(int_of(&out) > 0);
}

#[hio::test]
async fn info_memory_cpu_and_config_get_report_real_value() {
  let server = mock_server();
  let mut session = default_session(&server, 16).await;
  let (..) = run_str(&server, &mut session, &["SET", "k", "0123456789"]).await;
  let (out, _) = run_str(&server, &mut session, &["INFO", "memory"]).await;
  let body = text(&bulk_of(&out));
  assert!(body.contains("maxmemory:0"), "missing maxmemory: {body}");
  assert!(
    body.contains("maxmemory_policy:noeviction"),
    "missing policy: {body}"
  );
  let used = body
    .lines()
    .find_map(|line| line.strip_prefix("used_memory:"))
    .expect("used_memory line");
  assert!(used.parse::<u64>().expect("used_memory") > 0);
  let (out, _) = run_str(&server, &mut session, &["INFO", "cpu"]).await;
  let body = text(&bulk_of(&out));
  assert!(body.contains("used_cpu_user:"), "missing user cpu: {body}");
  assert!(body.contains("used_cpu_sys:"), "missing system cpu: {body}");
  let (out, _) = run_str(&server, &mut session, &["CONFIG", "GET", "maxmemory"]).await;
  assert!(text(&out).contains("maxmemory"));
  assert!(text(&out).contains("0"));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["CONFIG", "GET", "maxmemory_policy"],
  )
  .await;
  assert!(text(&out).contains("noeviction"));
}

#[hio::test]
async fn client_capa_acknowledges_declared_capability() {
  let server = mock_server();
  let mut session = default_session(&server, 19).await;
  // Redisson sends CLIENT CAPA during its Netty handshake; Valkey answers OK
  // for every non-empty list, including names it does not implement.
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "CAPA", "REDIRECT"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["CLIENT", "CAPA", "REDIRECT", "UNKNOWN"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "CAPA"]).await;
  assert!(text(&out).starts_with("-ERR wrong number of arguments"));
}

#[hio::test]
async fn client_setname_accepts_full_valkey_limit() {
  let server = mock_server();
  let mut session = default_session(&server, 17).await;
  // BullMQ names its QueueEvents connection from the queue prefix, the base64
  // queue name and a role suffix, which is longer than the old 64-byte bound.
  let name = format!("bullmq-e2e-queue-roundtrip:{}:qe", "A".repeat(48));
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "SETNAME", &name]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "GETNAME"]).await;
  assert_eq!(bulk_of(&out), name.as_bytes());
  let max_name = "n".repeat(128);
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "SETNAME", &max_name]).await;
  assert_eq!(out, b"+OK\r\n");
  let over_name = "n".repeat(129);
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "SETNAME", &over_name]).await;
  assert!(text(&out).starts_with("-ERR"));
}
