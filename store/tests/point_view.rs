//! Checked point reads reuse their snapshot and never return a raced value.

use core::{cell::Cell, future::Future};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{Expire, FieldExpireCond, SetCfg, ValkeyKeyspace, ValkeyStore};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    // Let a spawned phase-two commit settle before the runtime is dropped.
    hio::yield_now().await;
    out
  })
}

fn store(cluster: &MockCluster, codec: &anydb_kv::KeyspaceCodec) -> ValkeyStore<MockTiKvClient> {
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace,
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .expect("store")
}

#[test]
fn point_read_retries_at_a_fresh_timestamp_after_a_raced_commit() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let store_a = store(&cluster, &codec);
  let store_b = store(&cluster, &codec);
  block_on(store_a.set(b"k", b"v1", SetCfg::default())).expect("write v1");
  // The read observes v1 and caches the timestamp it used.
  assert_eq!(
    block_on(store_b.get(b"k")).expect("first read"),
    Some(b"v1".to_vec())
  );
  // Another core commits a newer value without touching the cache of `store_b`.
  block_on(store_a.set(b"k", b"v2", SetCfg::default())).expect("write v2");
  // `RcCheckTs` rejects the cached snapshot and the read retries at a fresh
  // timestamp, so a stale value is never returned.
  assert_eq!(
    block_on(store_b.get(b"k")).expect("checked read"),
    Some(b"v2".to_vec())
  );
}

#[test]
fn point_read_of_a_missing_key_keeps_reusing_its_snapshot() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let store = store(&cluster, &codec);
  for _ in 0..4 {
    assert_eq!(block_on(store.get(b"absent")).expect("read"), None);
  }
  assert_eq!(
    block_on(store.get(b"absent")).expect("read"),
    None,
    "a missing key stays missing at every cached snapshot"
  );
}

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

#[test]
fn point_read_hides_a_key_after_its_ttl_elapses() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let store = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace,
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .expect("store")
  .with_clock(now_ms);
  block_on(store.set(
    b"ttl",
    b"v",
    SetCfg {
      expire: Some(Expire::Px(1_000)),
      ..SetCfg::default()
    },
  ))
  .expect("write with ttl");
  assert_eq!(
    block_on(store.get(b"ttl")).expect("live read"),
    Some(b"v".to_vec())
  );
  NOW_MS.with(|cell| cell.set(cell.get() + 2_000));
  assert_eq!(
    block_on(store.get(b"ttl")).expect("expired read"),
    None,
    "a checked point read never returns an expired key"
  );
}

#[test]
fn plain_point_read_reuses_its_cached_snapshot() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let store = store(&cluster, &codec);
  block_on(store.set(b"plain", b"v", SetCfg::default())).expect("write");
  assert_eq!(
    block_on(store.get(b"plain")).expect("warm").as_deref(),
    Some(b"v".as_slice())
  );
  let before = cluster.tso_batch_cnt();
  assert_eq!(
    block_on(store.get(b"plain")).expect("read"),
    Some(b"v".to_vec())
  );
  assert_eq!(
    cluster.tso_batch_cnt(),
    before,
    "a persistent point read never spends a TSO round trip"
  );
}

#[test]
fn read_only_connection_hides_a_key_after_its_ttl_across_snapshots() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let writer = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .expect("writer")
  .with_clock(now_ms);
  let reader = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace,
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .expect("reader")
  .with_clock(now_ms);
  block_on(writer.set(
    b"ttl",
    b"v",
    SetCfg {
      expire: Some(Expire::Px(1_000)),
      ..SetCfg::default()
    },
  ))
  .expect("write");
  // Warm the cached snapshot of the read-only connection before the deadline.
  assert_eq!(
    block_on(reader.get(b"ttl")).expect("warm read"),
    Some(b"v".to_vec())
  );
  NOW_MS.with(|cell| cell.set(cell.get() + 2_000));
  assert_eq!(
    block_on(reader.get(b"ttl")).expect("expired read"),
    None,
    "a read-only connection never returns a key past its TTL"
  );
}

#[test]
fn read_only_connection_hides_an_expired_hash_field() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").expect("keyspace codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let writer = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace.clone(),
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .expect("writer")
  .with_clock(now_ms);
  let reader = ValkeyStore::new(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    keyspace,
    OrgId::new(1),
    DatabaseId::new(2),
  )
  .expect("reader")
  .with_clock(now_ms);
  block_on(writer.hset(b"h", &[(b"f".to_vec(), b"v".to_vec())])).expect("hset");
  block_on(writer.hpexpire(b"h", &[b"f".to_vec()], 1_000, FieldExpireCond::Always))
    .expect("field ttl");
  assert_eq!(
    block_on(reader.hget(b"h", b"f")).expect("warm read"),
    Some(b"v".to_vec())
  );
  NOW_MS.with(|cell| cell.set(cell.get() + 2_000));
  assert_eq!(
    block_on(reader.hget(b"h", b"f")).expect("expired read"),
    None,
    "an expired hash field stays hidden on a read-only connection"
  );
}
