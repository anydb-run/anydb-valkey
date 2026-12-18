//! DUMP/RESTORE coverage for Stream, JSON, HLL and the IDLETIME/FREQ options.

use core::str::from_utf8;

use anydb_base::now_ms;
use anydb_valkey_repl::{Crc64, DUMP_VERSION};

use crate::support::{
  command::{default_session, execute, run_cmd, run_str, text},
  snapshot::mock_server,
};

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

fn int_of(raw: &[u8]) -> i64 {
  text(raw)
    .trim_start_matches(':')
    .trim_end()
    .parse()
    .unwrap_or_else(|_| panic!("integer reply: {raw:?}"))
}

fn owned_args(prefix: &[&str], payload: &[u8], suffix: &[&str]) -> Vec<Vec<u8>> {
  let mut out: Vec<Vec<u8>> = prefix.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  out.push(payload.to_vec());
  out.extend(suffix.iter().map(|arg| arg.as_bytes().to_vec()));
  out
}

fn reseal(payload: &[u8]) -> Vec<u8> {
  let body_len = payload.len() - 10;
  let mut sealed = payload[..body_len + 2].to_vec();
  let mut crc = Crc64::new();
  crc.update(&sealed);
  sealed.extend_from_slice(&crc.digest().to_le_bytes());
  sealed
}

fn typed_payload(value_type: u8, body: &[u8]) -> Vec<u8> {
  let mut payload = Vec::with_capacity(1 + body.len() + 10);
  payload.push(value_type);
  payload.extend_from_slice(body);
  payload.extend_from_slice(&DUMP_VERSION.to_le_bytes());
  let mut crc = Crc64::new();
  crc.update(&payload);
  payload.extend_from_slice(&crc.digest().to_le_bytes());
  payload
}

#[hio::test]
async fn dump_restore_stream_round_trip_keeps_groups_and_pending() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  for cmd in [
    vec!["XADD", "src:st", "1-0", "f", "v1"],
    vec!["XADD", "src:st", "2-0", "f", "v2"],
    vec!["XGROUP", "CREATE", "src:st", "g", "0"],
  ] {
    let (out, _) = run_str(&server, &mut session, &cmd).await;
    assert!(
      !text(&out).starts_with('-'),
      "{cmd:?} failed: {}",
      text(&out)
    );
  }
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
      "src:st",
      ">",
    ],
  )
  .await;
  assert!(text(&out).contains("1-0"), "XREADGROUP: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["XPENDING", "src:st", "g"]).await;
  assert!(
    text(&out).starts_with("*4\r\n:1\r\n"),
    "XPENDING: {}",
    text(&out)
  );

  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:st"]).await;
  let payload = bulk(&dump);
  assert!(
    dump.starts_with(b"$"),
    "stream DUMP unsupported: {}",
    text(&dump)
  );
  let (usage_src, _) = run_str(&server, &mut session, &["MEMORY", "USAGE", "src:st"]).await;

  let (out, _) = run_str(&server, &mut session, &["DEL", "src:st"]).await;
  assert_eq!(int_of(&out), 1);
  let restore = owned_args(&["RESTORE", "dst:st", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &restore).await;
  assert_eq!(text(&out), "+OK\r\n");

  let (out, _) = run_str(&server, &mut session, &["XLEN", "dst:st"]).await;
  assert_eq!(int_of(&out), 2);
  let (out, _) = run_str(&server, &mut session, &["XRANGE", "dst:st", "-", "+"]).await;
  let range = text(&out);
  assert!(
    range.contains("v1") && range.contains("v2"),
    "XRANGE: {range}"
  );
  let (out, _) = run_str(&server, &mut session, &["XPENDING", "dst:st", "g"]).await;
  assert!(
    text(&out).starts_with("*4\r\n:1\r\n"),
    "XPENDING: {}",
    text(&out)
  );
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XPENDING", "dst:st", "g", "-", "+", "10"],
  )
  .await;
  let pending = text(&out);
  assert!(
    pending.contains("1-0") && pending.contains("c1"),
    "{pending}"
  );
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XINFO", "CONSUMERS", "dst:st", "g"],
  )
  .await;
  assert!(text(&out).contains("c1"), "{}", text(&out));
  let (usage_dst, _) = run_str(&server, &mut session, &["MEMORY", "USAGE", "dst:st"]).await;
  assert_eq!(int_of(&usage_src), int_of(&usage_dst));

  // Empty stream with a consumer group round-trips too.
  let (out, _) = run_str(
    &server,
    &mut session,
    &["XGROUP", "CREATE", "src:empty", "eg", "0", "MKSTREAM"],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:empty"]).await;
  let payload = bulk(&dump);
  let restore = owned_args(&["RESTORE", "dst:empty", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &restore).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["XINFO", "GROUPS", "dst:empty"]).await;
  assert!(text(&out).contains("eg"), "{}", text(&out));

  // More entries than one segment round-trip across the segment boundary.
  for idx in 0..260_u64 {
    let id = format!("{}-0", idx + 1);
    let val = format!("v{idx}");
    let (out, _) = run_str(&server, &mut session, &["XADD", "src:big", &id, "f", &val]).await;
    assert!(!text(&out).starts_with('-'), "XADD failed: {}", text(&out));
  }
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:big"]).await;
  let payload = bulk(&dump);
  let restore = owned_args(&["RESTORE", "dst:big", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &restore).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["XLEN", "dst:big"]).await;
  assert_eq!(int_of(&out), 260);
  let (out, _) = run_str(&server, &mut session, &["XRANGE", "dst:big", "260-0", "+"]).await;
  assert!(text(&out).contains("v259"), "{}", text(&out));
}

#[hio::test]
async fn dump_restore_json_inline_and_large_documents() {
  let server = mock_server();
  let mut session = default_session(&server, 2).await;
  let small = r#"{"path":{"a":1,"b":"two"},"flag":true}"#;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"JSON.SET", b"src:js", b"$", small.as_bytes()],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");

  let pad = "x".repeat(70_000);
  let large = format!(r#"{{"path":{{"a":2}},"pad":"{pad}"}}"#);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"JSON.SET", b"src:jl", b"$", large.as_bytes()],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");

  for (src, dst) in [("src:js", "dst:js"), ("src:jl", "dst:jl")] {
    let (dump, _) = run_str(&server, &mut session, &["DUMP", src]).await;
    let payload = bulk(&dump);
    let restore = owned_args(&["RESTORE", dst, "0"], &payload, &[]);
    let (out, _) = execute(&server, &mut session, &restore).await;
    assert_eq!(text(&out), "+OK\r\n", "restore {dst}");
  }
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "dst:js", "$.path.a"]).await;
  assert_eq!(text(&bulk(&out)), "1");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "dst:jl", "$.path.a"]).await;
  assert_eq!(text(&bulk(&out)), "2");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "dst:jl"]).await;
  assert!(bulk(&out).len() > 70_000);
  let (out, _) = run_str(&server, &mut session, &["TYPE", "dst:js"]).await;
  assert_eq!(text(&out), "+ReJSON-RL\r\n");
}

#[hio::test]
async fn dump_restore_hll_preserves_cardinality() {
  let server = mock_server();
  let mut session = default_session(&server, 3).await;
  let item_li: Vec<String> = (0..1_000).map(|idx| format!("item:{idx}")).collect();
  let mut args: Vec<&str> = vec!["PFADD", "src:hll"];
  args.extend(item_li.iter().map(String::as_str));
  let (out, _) = run_str(&server, &mut session, &args).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["PFCOUNT", "src:hll"]).await;
  let before = int_of(&out);
  assert!((900..=1_100).contains(&before), "cardinality {before}");

  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:hll"]).await;
  let payload = bulk(&dump);
  let restore = owned_args(&["RESTORE", "dst:hll", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &restore).await;
  assert_eq!(text(&out), "+OK\r\n");

  let (out, _) = run_str(&server, &mut session, &["PFCOUNT", "dst:hll"]).await;
  assert_eq!(int_of(&out), before);
  // Restored HLL keeps accepting elements like a native sketch.
  let (out, _) = run_str(&server, &mut session, &["PFADD", "dst:hll", "fresh"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["PFCOUNT", "dst:hll"]).await;
  assert!(int_of(&out) >= before);
  let (out, _) = run_str(&server, &mut session, &["TYPE", "dst:hll"]).await;
  assert_eq!(text(&out), "+string\r\n");
}

#[hio::test]
async fn restore_options_and_failure_modes() {
  let server = mock_server();
  let mut session = default_session(&server, 4).await;
  let (..) = run_str(&server, &mut session, &["SET", "src", "value"]).await;
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src"]).await;
  let payload = bulk(&dump);

  let (out, _) = run_str(&server, &mut session, &["SET", "dst", "old"]).await;
  assert_eq!(out, b"+OK\r\n");
  let busy = owned_args(&["RESTORE", "dst", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &busy).await;
  assert!(text(&out).starts_with("-BUSYKEY"), "{}", text(&out));

  let replace = owned_args(&["RESTORE", "dst", "0"], &payload, &["REPLACE"]);
  let (out, _) = execute(&server, &mut session, &replace).await;
  assert_eq!(text(&out), "+OK\r\n");

  let deadline = now_ms() + 30_000;
  let absttl = owned_args(
    &["RESTORE", "abs", &deadline.to_string()],
    &payload,
    &["ABSTTL"],
  );
  let (out, _) = execute(&server, &mut session, &absttl).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["PTTL", "abs"]).await;
  let pttl = int_of(&out);
  assert!(pttl > 0, "ABSTTL pttl {pttl}");

  let ttl = owned_args(&["RESTORE", "ttl", "5000"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &ttl).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["PTTL", "ttl"]).await;
  assert!((1..=5_000).contains(&int_of(&out)));

  // IDLETIME records an approximate idle clock visible through OBJECT IDLETIME.
  let idle = owned_args(&["RESTORE", "idle", "0"], &payload, &["IDLETIME", "120"]);
  let (out, _) = execute(&server, &mut session, &idle).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "IDLETIME", "idle"]).await;
  assert!(int_of(&out) >= 100, "idletime {}", text(&out));

  let bad_idle = owned_args(&["RESTORE", "bad", "0"], &payload, &["IDLETIME", "-1"]);
  let (out, _) = execute(&server, &mut session, &bad_idle).await;
  assert!(
    text(&out).contains("Invalid IDLETIME value"),
    "{}",
    text(&out)
  );
  let non_int = owned_args(&["RESTORE", "bad", "0"], &payload, &["IDLETIME", "x"]);
  let (out, _) = execute(&server, &mut session, &non_int).await;
  assert!(text(&out).contains("not an integer"), "{}", text(&out));

  // FREQ validates its range; without an LFU policy it reports unsupported.
  let bad_freq = owned_args(&["RESTORE", "bad", "0"], &payload, &["FREQ", "300"]);
  let (out, _) = execute(&server, &mut session, &bad_freq).await;
  assert!(text(&out).contains("Invalid FREQ value"), "{}", text(&out));
  let freq = owned_args(&["RESTORE", "bad", "0"], &payload, &["FREQ", "5"]);
  let (out, _) = execute(&server, &mut session, &freq).await;
  assert!(
    text(&out).contains("LFU maxmemory policy"),
    "{}",
    text(&out)
  );
  let both = owned_args(
    &["RESTORE", "bad", "0"],
    &payload,
    &["IDLETIME", "1", "FREQ", "5"],
  );
  let (out, _) = execute(&server, &mut session, &both).await;
  assert!(text(&out).starts_with('-'), "{}", text(&out));

  // Corrupted checksum and unknown/corrupt bodies are rejected.
  let mut corrupt = payload.clone();
  let last = corrupt.len() - 1;
  corrupt[last] ^= 0xff;
  let corrupt_arg = owned_args(&["RESTORE", "fresh", "0"], &corrupt, &[]);
  let (out, _) = execute(&server, &mut session, &corrupt_arg).await;
  assert!(text(&out).contains("DUMP payload version or checksum are wrong"));

  let unknown = typed_payload(0x7f, b"body");
  let unknown_arg = owned_args(&["RESTORE", "fresh", "0"], &unknown, &[]);
  let (out, _) = execute(&server, &mut session, &unknown_arg).await;
  assert!(text(&out).contains("Bad data format"), "{}", text(&out));

  let newer = {
    let mut payload = payload.clone();
    let version_at = payload.len() - 10;
    payload[version_at..version_at + 2].copy_from_slice(&(DUMP_VERSION + 1).to_le_bytes());
    reseal(&payload)
  };
  let newer_arg = owned_args(&["RESTORE", "fresh", "0"], &newer, &[]);
  let (out, _) = execute(&server, &mut session, &newer_arg).await;
  assert!(text(&out).contains("DUMP payload version or checksum are wrong"));

  // A corrupt stream payload fails validation without touching an existing key.
  let (..) = run_str(
    &server,
    &mut session,
    &["XADD", "st:fresh", "1-0", "f", "v"],
  )
  .await;
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "st:fresh"]).await;
  let stream_payload = bulk(&dump);
  let mut bad_stream = stream_payload.clone();
  for byte in bad_stream
    .iter_mut()
    .take(stream_payload.len() - 10)
    .skip(1)
  {
    *byte = 0xff;
  }
  let bad_stream = reseal(&bad_stream);
  let bad_stream_arg = owned_args(&["RESTORE", "st:fresh", "0"], &bad_stream, &["REPLACE"]);
  let (out, _) = execute(&server, &mut session, &bad_stream_arg).await;
  assert!(text(&out).contains("Bad data format"), "{}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["XLEN", "st:fresh"]).await;
  assert_eq!(int_of(&out), 1);
  let (out, _) = run_str(&server, &mut session, &["XRANGE", "st:fresh", "-", "+"]).await;
  assert!(text(&out).contains("v"), "{}", text(&out));
}

#[hio::test]
async fn restore_json_updates_search_index_and_memory() {
  let server = mock_server();
  let mut session = default_session(&server, 5).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "jidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "rj:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");
  let json = r#"{"title":"restoredjson"}"#;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"JSON.SET", b"src:js", b"$", json.as_bytes()],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");

  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:js"]).await;
  let payload = bulk(&dump);
  let restore = owned_args(&["RESTORE", "rj:100", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &restore).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.SEARCH", "jidx", "restoredjson"],
  )
  .await;
  assert!(
    text(&out).contains("rj:100"),
    "restored JSON not indexed: {}",
    text(&out)
  );

  let (usage_src, _) = run_str(&server, &mut session, &["MEMORY", "USAGE", "src:js"]).await;
  let (usage_dst, _) = run_str(&server, &mut session, &["MEMORY", "USAGE", "rj:100"]).await;
  assert_eq!(int_of(&usage_src), int_of(&usage_dst));

  // Replacing the indexed JSON with a plain string purges the stale document.
  let (..) = run_str(&server, &mut session, &["SET", "src:plain", "text"]).await;
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:plain"]).await;
  let plain = bulk(&dump);
  let replace = owned_args(&["RESTORE", "rj:100", "0"], &plain, &["REPLACE"]);
  let (out, _) = execute(&server, &mut session, &replace).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.SEARCH", "jidx", "restoredjson"],
  )
  .await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "stale JSON index row: {}",
    text(&out)
  );
}
