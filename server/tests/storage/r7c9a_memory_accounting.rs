//! Maintained logical memory accounting through INFO, MEMORY, MULTI and Lua.

use core::str::from_utf8;

use crate::support::{
  command::{default_session, run_cmd},
  snapshot::mock_server,
};

fn text(raw: &[u8]) -> String {
  String::from_utf8_lossy(raw).into_owned()
}

fn integer(raw: &[u8]) -> u64 {
  text(raw)
    .trim_start_matches(':')
    .trim_end()
    .parse()
    .unwrap_or_else(|_| panic!("integer reply: {raw:?}"))
}

fn bulk(raw: &[u8]) -> Vec<u8> {
  let head_end = raw
    .windows(2)
    .position(|pair| pair == b"\r\n")
    .expect("bulk header");
  let len: usize = from_utf8(&raw[1..head_end])
    .expect("bulk length utf8")
    .parse()
    .expect("bulk length");
  raw[head_end + 2..head_end + 2 + len].to_vec()
}

fn info_used_memory(raw: &[u8]) -> u64 {
  text(raw)
    .lines()
    .find_map(|line| line.strip_prefix("used_memory:"))
    .and_then(|value| value.trim_end_matches('\r').parse().ok())
    .unwrap_or_else(|| panic!("missing used_memory: {raw:?}"))
}

#[hio::test]
async fn info_memory_memory_usage_and_dbsize_agree_across_mutations() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let payload = "p".repeat(1 << 20);
  let (out, _) = run_cmd(&server, &mut session, &[b"SET", b"big", payload.as_bytes()]).await;
  assert_eq!(out, b"+OK\r\n");
  let (info, _) = run_cmd(&server, &mut session, &[b"INFO", b"memory"]).await;
  let big_used = info_used_memory(&info);
  assert!(big_used >= payload.len() as u64, "used {big_used}");
  let (usage, _) = run_cmd(&server, &mut session, &[b"MEMORY", b"USAGE", b"big"]).await;
  assert!(integer(&usage) >= payload.len() as u64);
  let (size, _) = run_cmd(&server, &mut session, &[b"DBSIZE"]).await;
  assert_eq!(integer(&size), 1);

  // MULTI/EXEC replaces the chunked value with a small one atomically.
  for cmd in [
    vec![b"MULTI".as_slice()],
    vec![b"SET", b"a", b"value"],
    vec![b"DEL", b"big"],
    vec![b"EXEC"],
  ] {
    let (out, _) = run_cmd(&server, &mut session, &cmd).await;
    assert!(!out.starts_with(b"-"), "command {cmd:?} failed: {out:?}");
  }
  let (info, _) = run_cmd(&server, &mut session, &[b"INFO", b"memory"]).await;
  let small_used = info_used_memory(&info);
  assert!(small_used < big_used, "chunk bytes must leave used_memory");
  let (size, _) = run_cmd(&server, &mut session, &[b"DBSIZE"]).await;
  assert_eq!(integer(&size), 1);

  // Lua writes are accounted in the same maintained counter.
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"EVAL",
      b"return redis.call('SET', KEYS[1], ARGV[1])",
      b"1",
      b"lua",
      b"l",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (size, _) = run_cmd(&server, &mut session, &[b"DBSIZE"]).await;
  assert_eq!(integer(&size), 2);

  // DUMP/RESTORE duplicates the same logical bytes.
  let (dump, _) = run_cmd(&server, &mut session, &[b"DUMP", b"a"]).await;
  let body = bulk(&dump);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"RESTORE", b"b", b"0", body.as_slice()],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (usage_a, _) = run_cmd(&server, &mut session, &[b"MEMORY", b"USAGE", b"a"]).await;
  let (usage_b, _) = run_cmd(&server, &mut session, &[b"MEMORY", b"USAGE", b"b"]).await;
  assert_eq!(integer(&usage_a), integer(&usage_b));
  let (stats, _) = run_cmd(&server, &mut session, &[b"MEMORY", b"STATS"]).await;
  assert!(text(&stats).contains("used_memory"));
  assert!(
    text(&stats).contains("keys.count"),
    "MEMORY STATS lacks keys.count"
  );

  let (out, _) = run_cmd(&server, &mut session, &[b"FLUSHALL"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (size, _) = run_cmd(&server, &mut session, &[b"DBSIZE"]).await;
  assert_eq!(integer(&size), 0);
  let (info, _) = run_cmd(&server, &mut session, &[b"INFO", b"memory"]).await;
  assert_eq!(info_used_memory(&info), 0);
}
