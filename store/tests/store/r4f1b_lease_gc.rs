//! r4f1b regressions: database-map lease window and starvation-free GC drain.
//!
//! The `SYS_VALKEY_GC` queue orders tasks by enqueue timestamp, so a task that
//! already left the lease window is never hidden behind a backlog of tasks that
//! are still inside it. The destroy honours the same lease window a fenced
//! writer holds between its map validation and its commit.

use core::time::Duration;

use anydb_base::TSO_LOGICAL_BIT;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  DbMapEntry, DbSpace, GC_GRACE_MS, GcDrain, GcTask, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace,
  ValkeyStore, chunk_key, decode_meta, meta_key,
};

use super::fixture::{block_on, db, org, phys};

/// Lease window expressed in TSO units, mirroring the grace window.
fn lease_tso() -> u64 {
  GC_GRACE_MS << TSO_LOGICAL_BIT
}

/// Store without a deterministic clock, so the lease window applies.
fn timed_store() -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db()).unwrap();
  (store, cluster, keyspace)
}

/// Chunked value so the discarded version owns external rows to reclaim.
fn large(byte: u8) -> Vec<u8> {
  vec![byte; STRING_CHUNK_BYTES * 2 + 8]
}

fn version_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> u64 {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  decode_meta(&raw).unwrap().version
}

fn chunk_of(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  version: u64,
  idx: u32,
) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&chunk_key(org(), phys(), version, idx));
  cluster.get_value(&physical, cluster.tso_one())
}

/// Replaces the queue with explicit tasks written at one raw commit.
fn seed_tasks(cluster: &MockCluster, keyspace: &ValkeyKeyspace, task_li: &[GcTask]) {
  let write_li = task_li
    .iter()
    .map(|task| {
      (
        keyspace.pack(&task.key().unwrap()),
        Some(task.encode().to_vec()),
      )
    })
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

#[test]
fn lease_expired_version_is_reclaimed() {
  let (store, cluster, keyspace) = timed_store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  // Enqueue two full lease windows ago in complete-TSO terms.
  let now = cluster.tso_one();
  let task = GcTask::new(org(), phys(), version, now.saturating_sub(lease_tso() * 2));
  seed_tasks(&cluster, &keyspace, &[task]);

  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 1);
  assert_eq!(
    chunk_of(&cluster, &keyspace, version, 0),
    None,
    "an expired lease window must release the version to the drain"
  );
}

#[test]
fn active_lease_window_blocks_the_destroy() {
  let (store, cluster, keyspace) = timed_store();
  block_on(store.set(b"k", &large(b'a'), SetCfg::default())).unwrap();
  let version = version_of(&cluster, &keyspace, b"k");
  let task = GcTask::new(org(), phys(), version, cluster.tso_one());
  seed_tasks(&cluster, &keyspace, &[task]);

  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 0);
  assert!(
    chunk_of(&cluster, &keyspace, version, 0).is_some(),
    "an active lease window must keep the version intact"
  );
}

#[test]
fn ready_task_leads_the_time_ordered_queue() {
  let (store, cluster, keyspace) = timed_store();
  // More tasks than the one-drain scan budget, every one of them still inside
  // the lease window except the crafted last one.
  let stale_cnt = 4_100_usize;
  let mut task_li = Vec::with_capacity(stale_cnt + 1);
  for idx in 0..=stale_cnt {
    let key = format!("k{idx}").into_bytes();
    block_on(store.set(&key, b"v", SetCfg::default())).unwrap();
    let version = version_of(&cluster, &keyspace, &key);
    let enqueued = if idx == stale_cnt {
      // The only task outside the lease window.
      0
    } else {
      cluster.tso_one()
    };
    task_li.push(GcTask::new(org(), phys(), version, enqueued));
  }
  seed_tasks(&cluster, &keyspace, &task_li);

  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(
    drain,
    GcDrain {
      task_cnt: 1,
      next_ready_in: Some(Duration::from_millis(GC_GRACE_MS)),
    },
    "the lease-expired task must drain past every not-ready task"
  );
  assert!(
    cluster.destroy_li().is_empty(),
    "small lease-expired inline version needs no range destroy"
  );
}

#[test]
fn rotation_invalidates_the_acquired_lease() {
  let (store, _cluster, _keyspace) = timed_store();
  let lease = block_on(store.acquire_db_map_lease()).unwrap();
  assert_eq!(lease.logical_db_id, db().get());
  assert_eq!(lease.entry, DbMapEntry::identity(db().get()));
  // The lease window always reaches past its acquisition stamp.
  assert!(lease.valid_until_ts() > lease.acquired_ts);
  assert!(lease.covers(
    db().get(),
    DbMapEntry::identity(db().get()),
    lease.valid_until_ts()
  ));
  assert!(
    !lease.covers(
      db().get(),
      DbMapEntry::identity(db().get()),
      lease.acquired_ts.saturating_sub(1)
    ),
    "a commit stamp before the fence read is outside the lease window"
  );

  // A concurrent rotation moves the map row, so the lease no longer names the
  // binding a fenced write would target.
  block_on(store.flush_db()).unwrap();
  let rotated = block_on(store.acquire_db_map_lease()).unwrap();
  assert_ne!(rotated.entry, lease.entry);
  assert!(!lease.covers(db().get(), rotated.entry, lease.valid_until_ts()));
  assert!(!lease.covers(db().get() + 1, lease.entry, lease.valid_until_ts()));
  assert!(rotated.entry.phys.space() == DbSpace::Rotation);
}
