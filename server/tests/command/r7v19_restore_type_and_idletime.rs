//! r7v19: OBJECT IDLETIME write visibility, RESTORE option syntax and typed DUMP payloads.

use core::str::from_utf8;

use anydb_base::{JsonbDoc, now_ms};
use anydb_valkey_repl::{
  Crc64, DUMP_VERSION, SNAPSHOT_JSON_MAGIC, SnapshotValue, decode_dump_value, encode_dump_value,
  json_envelope,
};
use anydb_valkey_store::HLL_DENSE_BYTES;

use crate::support::{
  command::{default_session, execute, run_cmd, run_str, text},
  snapshot::mock_server,
};

/// Standard RDB string object type.
const RDB_TYPE_STRING: u8 = 0;
/// Standard RDB module object type (`MODULE_2`).
const RDB_TYPE_MODULE_2: u8 = 7;
/// Module opcode carrying one string payload.
const RDB_MODULE_OPCODE_STRING: u8 = 5;
/// Legacy pre-r7v20 type-tag header that broke RDB framing compatibility.
const LEGACY_DUMP_TAG_MAGIC: &[u8] = b"\xffANYDB_DUMP_TAG_V1\x00";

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

fn seal_body(body: &[u8]) -> Vec<u8> {
  let mut out = body.to_vec();
  out.extend_from_slice(&DUMP_VERSION.to_le_bytes());
  let mut crc = Crc64::new();
  crc.update(&out);
  out.extend_from_slice(&crc.digest().to_le_bytes());
  out
}

fn reseal(payload: &[u8]) -> Vec<u8> {
  let body_len = payload.len() - 10;
  seal_body(&payload[..body_len])
}

fn hll_wire_collision() -> Vec<u8> {
  let mut wire = vec![0_u8; 16 + HLL_DENSE_BYTES];
  wire[..4].copy_from_slice(b"HYLL");
  wire[4] = 0;
  wire
}

#[hio::test]
async fn restore_rejects_duplicate_and_conflicting_idletime_freq() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["SET", "src", "value"]).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src"]).await;
  let payload = bulk(&dump);

  for options in [
    vec!["IDLETIME", "1", "IDLETIME", "2"],
    vec!["FREQ", "1", "FREQ", "2"],
    vec!["IDLETIME", "1", "FREQ", "5"],
    vec!["FREQ", "5", "IDLETIME", "1"],
  ] {
    let args = owned_args(&["RESTORE", "dup", "0"], &payload, &options);
    let (out, _) = execute(&server, &mut session, &args).await;
    assert_eq!(
      text(&out),
      "-ERR syntax error\r\n",
      "options {options:?} must be rejected as a syntax error"
    );
  }
}

#[hio::test]
async fn object_idletime_observes_latest_write() {
  let server = mock_server();
  let mut session = default_session(&server, 2).await;
  // Baseline: a script-only write leaves no access-clock entry, so the reply
  // reflects the write clock alone.
  let (out, _) = run_str(
    &server,
    &mut session,
    &["EVAL", "return redis.call('SET', 'idle:base', 'v')", "0"],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "IDLETIME", "idle:base"]).await;
  let baseline = int_of(&out);

  let (out, _) = run_str(&server, &mut session, &["SET", "src", "value"]).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src"]).await;
  let payload = bulk(&dump);
  // Backdate the access clock to zero, older than the write clock.
  let idle_sec = now_ms() / 1_000 + 10;
  let args = owned_args(
    &["RESTORE", "idle:live", "0"],
    &payload,
    &["IDLETIME", &idle_sec.to_string()],
  );
  let (out, _) = execute(&server, &mut session, &args).await;
  assert_eq!(text(&out), "+OK\r\n");
  // The script write advances the store version without naming the key in
  // KEYS, so only taking the newer of access and write clocks is correct.
  let (out, _) = run_str(
    &server,
    &mut session,
    &["EVAL", "return redis.call('SET', 'idle:live', 'new')", "0"],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "IDLETIME", "idle:live"]).await;
  let idle = int_of(&out);
  assert!(
    (idle - baseline).abs() <= 2,
    "write clock ignored: idle {idle}, baseline {baseline}"
  );
}

#[hio::test]
async fn restore_preserves_restored_idletime_option() {
  let server = mock_server();
  let mut session = default_session(&server, 3).await;
  let (out, _) = run_str(&server, &mut session, &["SET", "src", "value"]).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src"]).await;
  let payload = bulk(&dump);
  let idle = owned_args(&["RESTORE", "idle", "0"], &payload, &["IDLETIME", "120"]);
  let (out, _) = execute(&server, &mut session, &idle).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["OBJECT", "IDLETIME", "idle"]).await;
  assert!(int_of(&out) >= 100, "idletime {}", text(&out));
}

#[hio::test]
async fn dump_restore_keeps_string_collisions_as_string() {
  let server = mock_server();
  let mut session = default_session(&server, 4).await;

  let doc = JsonbDoc::from_json_str(r#"{"a":1}"#).expect("jsonb doc");
  let json_lookalike = json_envelope(doc.as_bytes());
  assert!(json_lookalike.starts_with(SNAPSHOT_JSON_MAGIC));
  let hll_lookalike = hll_wire_collision();

  for (src, value) in [
    ("src:json-like", json_lookalike.as_slice()),
    ("src:hll-like", hll_lookalike.as_slice()),
  ] {
    let (out, _) = run_cmd(&server, &mut session, &[b"SET", src.as_bytes(), value]).await;
    assert_eq!(text(&out), "+OK\r\n");
    let (dump, _) = run_str(&server, &mut session, &["DUMP", src]).await;
    let payload = bulk(&dump);
    assert_eq!(
      payload.first(),
      Some(&RDB_TYPE_MODULE_2),
      "ambiguous string must use a standard RDB module marker: {}",
      text(&dump)
    );
    assert_eq!(
      payload[1 + 1 + 8],
      RDB_MODULE_OPCODE_STRING,
      "module must carry one standard string opcode"
    );
    let dst = format!("dst:{}", &src[4..]);
    let restore = owned_args(&["RESTORE", &dst, "0"], &payload, &[]);
    let (out, _) = execute(&server, &mut session, &restore).await;
    assert_eq!(text(&out), "+OK\r\n");
    let (out, _) = run_str(&server, &mut session, &["TYPE", &dst]).await;
    assert_eq!(
      text(&out),
      "+string\r\n",
      "collision changed type for {dst}"
    );
    let (out, _) = run_str(&server, &mut session, &["GET", &dst]).await;
    assert_eq!(bulk(&out), value, "collision changed bytes for {dst}");
  }
}

#[hio::test]
async fn dump_restore_json_and_hll_keep_their_types() {
  let server = mock_server();
  let mut session = default_session(&server, 5).await;

  let json = r#"{"path":{"a":7}}"#;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"JSON.SET", b"src:js", b"$", json.as_bytes()],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:js"]).await;
  let payload = bulk(&dump);
  let restore = owned_args(&["RESTORE", "dst:js", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &restore).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["TYPE", "dst:js"]).await;
  assert_eq!(text(&out), "+ReJSON-RL\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "dst:js", "$.path.a"]).await;
  assert_eq!(text(&bulk(&out)), "7");

  let (out, _) = run_str(&server, &mut session, &["PFADD", "src:hll", "a", "b", "c"]).await;
  assert_eq!(int_of(&out), 1);
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:hll"]).await;
  let payload = bulk(&dump);
  let restore = owned_args(&["RESTORE", "dst:hll", "0"], &payload, &[]);
  let (out, _) = execute(&server, &mut session, &restore).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["PFADD", "dst:hll", "d"]).await;
  assert_eq!(int_of(&out), 1);
  let (out, _) = run_str(&server, &mut session, &["PFCOUNT", "dst:hll"]).await;
  assert!(int_of(&out) >= 4);
}

#[hio::test]
async fn restore_rejects_unknown_and_corrupt_module_payloads() {
  let server = mock_server();
  let mut session = default_session(&server, 6).await;
  let json = r#"{"a":1}"#;
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"JSON.SET", b"src:js", b"$", json.as_bytes()],
  )
  .await;
  assert_eq!(text(&out), "+OK\r\n");
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "src:js"]).await;
  let payload = bulk(&dump);
  assert_eq!(payload.first(), Some(&RDB_TYPE_MODULE_2));
  assert_eq!(
    payload[1], 0x81,
    "module id must use the standard 64-bit length"
  );
  assert_eq!(payload[10], RDB_MODULE_OPCODE_STRING);
  let body = &payload[..payload.len() - 10];
  assert_eq!(body.last(), Some(&0), "module must end with EOF opcode");

  // Any body bit flip without a matching checksum is a checksum failure.
  for idx in 0..payload.len() - 10 {
    let mut corrupt = payload.clone();
    corrupt[idx] ^= 0xff;
    let args = owned_args(&["RESTORE", "bad:magic", "0"], &corrupt, &[]);
    let (out, _) = execute(&server, &mut session, &args).await;
    assert_eq!(
      text(&out),
      "-ERR DUMP payload version or checksum are wrong\r\n",
      "corrupt module byte {idx}"
    );
  }

  // A correctly resealed unknown module id is an undecodable body.
  let mut unknown_id = payload.clone();
  unknown_id[2] ^= 0xff;
  let unknown_id = reseal(&unknown_id);
  let args = owned_args(&["RESTORE", "bad:tag", "0"], &unknown_id, &[]);
  let (out, _) = execute(&server, &mut session, &args).await;
  assert_eq!(text(&out), "-ERR Bad data format\r\n");

  // A correctly resealed unknown module opcode is an undecodable body.
  let mut unknown_opcode = payload.clone();
  unknown_opcode[10] = 0x7f;
  let unknown_opcode = reseal(&unknown_opcode);
  let args = owned_args(&["RESTORE", "bad:tag", "0"], &unknown_opcode, &[]);
  let (out, _) = execute(&server, &mut session, &args).await;
  assert_eq!(text(&out), "-ERR Bad data format\r\n");

  // A module body truncated before its EOF opcode is rejected after resealing.
  let truncated = seal_body(&body[..body.len() - 1]);
  let args = owned_args(&["RESTORE", "bad:tag", "0"], &truncated, &[]);
  let (out, _) = execute(&server, &mut session, &args).await;
  assert_eq!(text(&out), "-ERR Bad data format\r\n");

  // Legacy 0xff-tagged payloads are not valid RDB bodies.
  let mut legacy = LEGACY_DUMP_TAG_MAGIC.to_vec();
  legacy.extend_from_slice(&payload);
  let args = owned_args(&["RESTORE", "bad:legacy", "0"], &legacy, &[]);
  let (out, _) = execute(&server, &mut session, &args).await;
  assert_eq!(
    text(&out),
    "-ERR DUMP payload version or checksum are wrong\r\n"
  );

  // Old untagged JSON/HLL payloads must fail validation, never downgrade to String.
  let doc = JsonbDoc::from_json_str(r#"{"a":1}"#).expect("jsonb doc");
  for old in [
    encode_dump_value(&SnapshotValue::String(json_envelope(doc.as_bytes()))).expect("encode"),
    encode_dump_value(&SnapshotValue::String(hll_wire_collision())).expect("encode"),
  ] {
    let args = owned_args(&["RESTORE", "legacy:typed", "0"], &old, &[]);
    let (out, _) = execute(&server, &mut session, &args).await;
    assert_eq!(
      text(&out),
      "-ERR Bad data format\r\n",
      "old untagged JSON/HLL payload must fail validation"
    );
  }

  // An untagged plain string keeps the standard RDB string encoding.
  let (out, _) = run_str(&server, &mut session, &["SET", "plain", "value"]).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (dump, _) = run_str(&server, &mut session, &["DUMP", "plain"]).await;
  let plain = bulk(&dump);
  assert_eq!(plain.first(), Some(&RDB_TYPE_STRING));
  assert_eq!(
    decode_dump_value(&plain).expect("standard string payload"),
    SnapshotValue::String(b"value".to_vec())
  );
  let args = owned_args(&["RESTORE", "legacy", "0"], &plain, &[]);
  let (out, _) = execute(&server, &mut session, &args).await;
  assert_eq!(text(&out), "+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["GET", "legacy"]).await;
  assert_eq!(bulk(&out), b"value");
}
