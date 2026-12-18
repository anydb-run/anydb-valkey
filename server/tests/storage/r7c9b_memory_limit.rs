//! Org memory limit admission, bounded eviction and real CONFIG/INFO output.

use std::rc::Rc;

use anydb_base::KeyspaceId;
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{ValkeyBackend, ValkeyServer, ValkeySession};

use crate::support::{
  command::run_cmd,
  snapshot::{MockServer, auth_default_nopass},
};

fn server_with_memory(max_memory: u64, policy: &str) -> MockServer {
  let cluster = MockCluster::new();
  let raw = cluster.add_keyspace("valkey").id.unwrap_or(1).max(1);
  let keyspace_id = KeyspaceId::new(raw.min(0x00FF_FFFF)).expect("ks");
  let client = MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey"));
  let backend = Rc::new(
    ValkeyBackend::from_parts_with_pd(client, keyspace_id, "valkey", 1_024, cluster)
      .with_max_memory(max_memory, policy),
  );
  ValkeyServer::with_backend(Rc::new(auth_default_nopass()), backend)
}

async fn login(server: &MockServer, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [7; 16], 0);
  let (out, _) = run_cmd(server, &mut session, &[b"AUTH", b"default@acme", b""]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

fn used_memory(info: &[u8]) -> u64 {
  let text = String::from_utf8_lossy(info);
  text
    .lines()
    .find_map(|line| line.strip_prefix("used_memory:"))
    .and_then(|value| value.trim_end_matches('\r').parse().ok())
    .expect("used_memory line")
}

#[hio::test]
async fn noeviction_rejects_over_limit_writes_and_keeps_reads() {
  let server = server_with_memory(900, "noeviction");
  let mut session = login(&server, 1).await;
  let value = "v".repeat(120);
  let mut stored = 0_u64;
  for idx in 0..32 {
    let key = format!("k{idx}");
    let (out, _) = run_cmd(
      &server,
      &mut session,
      &[b"SET", key.as_bytes(), value.as_bytes()],
    )
    .await;
    if out == b"+OK\r\n" {
      stored += 1;
      continue;
    }
    assert_eq!(
      out, b"-OOM command not allowed when used memory > 'maxmemory'.\r\n",
      "over-limit reply"
    );
    let (exists, _) = run_cmd(&server, &mut session, &[b"EXISTS", key.as_bytes()]).await;
    assert_eq!(exists, b":0\r\n", "rejected write must roll back");
    let (get, _) = run_cmd(&server, &mut session, &[b"GET", b"k0"]).await;
    assert!(get.starts_with(b"$"), "reads must still succeed: {get:?}");
    break;
  }
  assert!(stored > 0, "at least one write must fit");
  let (size, _) = run_cmd(&server, &mut session, &[b"DBSIZE"]).await;
  assert_eq!(size, format!(":{stored}\r\n").as_bytes());
  let (config, _) = run_cmd(&server, &mut session, &[b"CONFIG", b"GET", b"maxmemory"]).await;
  assert!(
    String::from_utf8_lossy(&config).contains("900"),
    "config {config:?}"
  );
  let (config, _) = run_cmd(
    &server,
    &mut session,
    &[b"CONFIG", b"GET", b"maxmemory_policy"],
  )
  .await;
  assert!(String::from_utf8_lossy(&config).contains("noeviction"));
  let (info, _) = run_cmd(&server, &mut session, &[b"INFO", b"memory"]).await;
  let text = String::from_utf8_lossy(&info);
  assert!(text.contains("maxmemory:900"), "info {text}");
  assert!(text.contains("maxmemory_policy:noeviction"), "info {text}");
  assert!(used_memory(&info) > 0, "used memory must be tracked");
}

#[hio::test]
async fn allkeys_lru_evicts_old_keys_and_keeps_usage_bounded() {
  let server = server_with_memory(900, "allkeys-lru");
  let mut session = login(&server, 1).await;
  let value = "x".repeat(120);
  for idx in 0..12 {
    let key = format!("k{idx}");
    let (out, _) = run_cmd(
      &server,
      &mut session,
      &[b"SET", key.as_bytes(), value.as_bytes()],
    )
    .await;
    assert_eq!(out, b"+OK\r\n", "write {idx} must evict instead of failing");
  }
  let (info, _) = run_cmd(&server, &mut session, &[b"INFO", b"memory"]).await;
  assert!(
    used_memory(&info) <= 900,
    "eviction keeps usage under the limit"
  );
  let (first, _) = run_cmd(&server, &mut session, &[b"GET", b"k0"]).await;
  let (last, _) = run_cmd(&server, &mut session, &[b"GET", b"k11"]).await;
  assert_eq!(first, b"$-1\r\n", "oldest key must be evicted first");
  assert_eq!(last, format!("${}\r\n{value}\r\n", value.len()).as_bytes());
}

#[hio::test]
async fn volatile_ttl_evicts_only_volatile_keys() {
  let server = server_with_memory(1_000, "volatile-ttl");
  let mut session = login(&server, 1).await;
  let value = "y".repeat(120);
  let (out, _) = run_cmd(&server, &mut session, &[b"SET", b"keep", value.as_bytes()]).await;
  assert_eq!(out, b"+OK\r\n");
  for idx in 0..8 {
    let key = format!("t{idx}");
    let (out, _) = run_cmd(
      &server,
      &mut session,
      &[b"SET", key.as_bytes(), value.as_bytes(), b"PX", b"60000"],
    )
    .await;
    assert_eq!(out, b"+OK\r\n");
  }
  let (keep, _) = run_cmd(&server, &mut session, &[b"GET", b"keep"]).await;
  assert!(
    keep.starts_with(b"$"),
    "persistent key survives volatile eviction"
  );
  let (info, _) = run_cmd(&server, &mut session, &[b"INFO", b"memory"]).await;
  assert!(
    used_memory(&info) <= 1_000,
    "volatile eviction stays bounded"
  );
}

#[hio::test]
async fn multi_and_lua_over_limit_roll_back_with_oom() {
  let server = server_with_memory(320, "noeviction");
  let mut session = login(&server, 1).await;
  let value = "z".repeat(120);
  let (out, _) = run_cmd(&server, &mut session, &[b"SET", b"seed", value.as_bytes()]).await;
  assert_eq!(out, b"+OK\r\n");

  for cmd in [
    vec![b"MULTI".as_slice()],
    vec![b"SET", b"txn-key", value.as_bytes()],
    vec![b"EXEC"],
  ] {
    let (out, _) = run_cmd(&server, &mut session, &cmd).await;
    if cmd[0] == b"EXEC" {
      let text = String::from_utf8_lossy(&out);
      assert!(text.contains("OOM"), "EXEC must report OOM: {text}");
    }
  }
  let (out, _) = run_cmd(&server, &mut session, &[b"EXISTS", b"txn-key"]).await;
  assert_eq!(out, b":0\r\n", "failed EXEC must roll back");

  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"EVAL",
      b"return redis.call('SET', KEYS[1], ARGV[1])",
      b"1",
      b"lua-key",
      value.as_bytes(),
    ],
  )
  .await;
  let text = String::from_utf8_lossy(&out);
  assert!(text.contains("OOM"), "Lua write must report OOM: {text}");
  let (out, _) = run_cmd(&server, &mut session, &[b"EXISTS", b"lua-key"]).await;
  assert_eq!(out, b":0\r\n", "failed Lua write must roll back");
}
