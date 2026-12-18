//! Cursor pagination, global budgets, lease ownership, poison isolation and
//! restart recovery of the server GC queue.

use std::{rc::Rc, time::Duration};

use anydb_base::OrgId;
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_server::{NoopWake, ValkeyServer};
use anydb_valkey_store::{
  DB_MAP_LEASE_TSO, GC_GRACE_MS, GcQuarantineReason, GcTask, KeyValue, PhysDb, SYS_VALKEY_GC,
  ValkeyKeyspace, decode_gc_quarantine_value, gc_key, gc_quarantine_key,
};

use crate::support::{
  block_on,
  cluster::{attach, new_cluster, org_store},
  snapshot::seeded_auth,
};

type MockServer = ValkeyServer<MockTiKvClient, NoopWake, MockCluster>;

fn org() -> OrgId {
  OrgId::new(1)
}

fn phys(id: u64) -> PhysDb {
  PhysDb::identity(id)
}

fn server(cluster: &MockCluster) -> MockServer {
  let auth = seeded_auth(8, org_store(cluster, "valkey"), "default", None, 1, 0);
  attach(cluster, Rc::new(auth), "valkey")
}

fn node_server(cluster: &MockCluster, node_id: u64) -> MockServer {
  let auth = seeded_auth(
    8,
    org_store(cluster, "valkey"),
    "default",
    None,
    node_id as u32,
    0,
  );
  attach(cluster, Rc::new(auth), "valkey").with_node_id(node_id)
}

fn seed_rows(cluster: &MockCluster, keyspace: &ValkeyKeyspace, row_li: Vec<KeyValue>) {
  let write_li = row_li
    .into_iter()
    .map(|(key, value)| (keyspace.pack(&key), Some(value)))
    .collect();
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

fn task_row(org_id: OrgId, phys_db: PhysDb, version: u64, enqueued: u64) -> (Vec<u8>, Vec<u8>) {
  let task = GcTask::new(org_id, phys_db, version, enqueued);
  (task.key().expect("queue key"), task.encode().to_vec())
}

fn queue_row_cnt(cluster: &MockCluster, keyspace: &ValkeyKeyspace) -> usize {
  cluster
    .key_li()
    .into_iter()
    .filter(|physical| {
      keyspace
        .strip(physical)
        .ok()
        .is_some_and(|logical| logical.starts_with(SYS_VALKEY_GC))
        && cluster.get_value(physical, u64::MAX).is_some()
    })
    .count()
}

fn queue_row_exists(cluster: &MockCluster, keyspace: &ValkeyKeyspace, logical: &[u8]) -> bool {
  cluster
    .get_value(&keyspace.pack(logical), u64::MAX)
    .is_some()
}

#[test]
fn sparse_million_shards_uses_bounded_pages_and_byte_budget() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let enqueued = cluster.tso_one().saturating_add(DB_MAP_LEASE_TSO);
  let total = 1_000_000_u64;
  let mut write_li = Vec::with_capacity(total as usize);
  for db_id in 0..total {
    let task = GcTask::new(org(), phys(db_id), 1, enqueued);
    let logical = task.key().expect("queue key");
    write_li.push((keyspace.pack(&logical), Some(task.encode().to_vec())));
  }
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);

  let row_byte_len = gc_key(org(), phys(0), enqueued, 1).len()
    + GcTask::new(org(), phys(0), 1, enqueued).encode().len();
  let server = server(&cluster).with_gc_drain_byte_max(row_byte_len);
  let report = block_on(server.drain_all_gc_report(16));
  assert_eq!(report.failed_cnt, 0);
  assert_eq!(report.task_cnt, 0);
  assert_eq!(report.deferred_cnt, 1);
  assert_eq!(report.quarantined_cnt, 0);
  assert_eq!(report.next_ready_in, Some(Duration::ZERO));
  let expected_cursor = gc_key(org(), phys(1), enqueued, 1);
  assert_eq!(
    server.gc_queue_cursor().as_deref(),
    Some(expected_cursor.as_slice()),
    "one bounded row is consumed and the cursor resumes at the next shard"
  );
}

#[test]
fn same_shard_over_task_budget_continues_until_drained() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let row_li: Vec<KeyValue> = (1..=5)
    .map(|version| task_row(org(), phys(0), version, 0))
    .collect();
  seed_rows(&cluster, &keyspace, row_li);
  let server = server(&cluster);

  let first = block_on(server.drain_all_gc_report(2));
  assert_eq!(first.failed_cnt, 0);
  assert_eq!(first.task_cnt, 2);
  assert_eq!(first.next_ready_in, Some(Duration::ZERO));
  assert!(server.gc_queue_cursor().is_some());
  assert_eq!(queue_row_cnt(&cluster, &keyspace), 3);
  assert!(!queue_row_exists(
    &cluster,
    &keyspace,
    &gc_key(org(), phys(0), 0, 1)
  ));
  assert!(!queue_row_exists(
    &cluster,
    &keyspace,
    &gc_key(org(), phys(0), 0, 2)
  ));
  assert!(queue_row_exists(
    &cluster,
    &keyspace,
    &gc_key(org(), phys(0), 0, 3)
  ));

  let second = block_on(server.drain_all_gc_report(2));
  assert_eq!(second.task_cnt, 2);
  assert_eq!(second.next_ready_in, Some(Duration::ZERO));
  assert_eq!(queue_row_cnt(&cluster, &keyspace), 1);

  let third = block_on(server.drain_all_gc_report(2));
  assert_eq!(third.task_cnt, 1);
  assert_eq!(third.next_ready_in, None);
  assert_eq!(server.gc_queue_cursor(), None);
  assert_eq!(queue_row_cnt(&cluster, &keyspace), 0);

  let empty = block_on(server.drain_all_gc_report(2));
  assert_eq!(empty.task_cnt, 0);
  assert_eq!(empty.next_ready_in, None);
}

#[test]
fn byte_budget_truncates_rounds_and_resumes() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let row_li: Vec<KeyValue> = (1..=4)
    .map(|version| task_row(org(), phys(0), version, 0))
    .collect();
  let row_byte_len = row_li[0].0.len() + row_li[0].1.len();
  seed_rows(&cluster, &keyspace, row_li);
  let server = server(&cluster).with_gc_drain_byte_max(row_byte_len);

  for expected_remaining in (1..=3).rev() {
    let report = block_on(server.drain_all_gc_report(16));
    assert_eq!(report.task_cnt, 1);
    assert_eq!(report.failed_cnt, 0);
    assert_eq!(report.next_ready_in, Some(Duration::ZERO));
    assert!(server.gc_queue_cursor().is_some());
    assert_eq!(queue_row_cnt(&cluster, &keyspace), expected_remaining);
  }
  let last = block_on(server.drain_all_gc_report(16));
  assert_eq!(last.task_cnt, 1);
  assert_eq!(last.next_ready_in, None);
  assert_eq!(server.gc_queue_cursor(), None);
  assert_eq!(queue_row_cnt(&cluster, &keyspace), 0);
}

#[test]
fn future_tasks_sleep_until_the_nearest_deadline() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let now = cluster.tso_one();
  let near = now.saturating_sub(DB_MAP_LEASE_TSO / 2);
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      task_row(org(), phys(0), 1, now),
      task_row(org(), phys(1), 2, near),
    ],
  );
  let server = server(&cluster);
  let report = block_on(server.drain_all_gc_report(16));
  assert_eq!(report.task_cnt, 0);
  assert_eq!(report.deferred_cnt, 2);
  assert_eq!(report.failed_cnt, 0);
  let wait = report.next_ready_in.expect("future task wake");
  assert_ne!(wait, Duration::ZERO);
  assert!(
    wait <= Duration::from_millis(GC_GRACE_MS / 2 + 100),
    "{wait:?}"
  );
  assert!(
    wait >= Duration::from_millis(GC_GRACE_MS / 2 - 100),
    "{wait:?}"
  );
}

#[test]
fn poison_rows_are_quarantined_without_blocking_normal_task() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let mut raw_key = SYS_VALKEY_GC.to_vec();
  raw_key.extend_from_slice(&[0, 0, 0]);
  let raw_value = vec![9_u8; 3];
  let poison_key = gc_key(org(), phys(0), 0, 7);
  let poison_raw = vec![0_u8; 8];
  let normal_key = gc_key(org(), phys(0), 0, 9);
  let normal_task = GcTask::new(org(), phys(0), 9, 0);
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      (raw_key.clone(), raw_value.clone()),
      (poison_key.clone(), poison_raw.clone()),
      (normal_key.clone(), normal_task.encode().to_vec()),
    ],
  );
  let server = server(&cluster);
  let report = block_on(server.drain_all_gc_report(16));
  assert_eq!(report.failed_cnt, 0);
  assert_eq!(report.task_cnt, 1);
  assert_eq!(report.quarantined_cnt, 2);
  assert_eq!(server.gc_quarantine_cnt(), 2);

  let ts = cluster.tso_one();
  assert!(cluster.get_value(&keyspace.pack(&normal_key), ts).is_none());
  assert!(cluster.get_value(&keyspace.pack(&poison_key), ts).is_none());
  assert!(cluster.get_value(&keyspace.pack(&raw_key), ts).is_none());
  let raw_quarantine = gc_quarantine_key(&raw_key).expect("raw quarantine key");
  let poison_quarantine = gc_quarantine_key(&poison_key).expect("poison quarantine key");
  let raw_stored = cluster
    .get_value(&keyspace.pack(&raw_quarantine), ts)
    .expect("raw quarantine row");
  let raw_entry = decode_gc_quarantine_value(&raw_stored).expect("raw quarantine metadata");
  assert_eq!(raw_entry.raw, raw_value.as_slice());
  assert_eq!(raw_entry.reason, GcQuarantineReason::UndecodableKey);
  let poison_stored = cluster
    .get_value(&keyspace.pack(&poison_quarantine), ts)
    .expect("poison quarantine row");
  let poison_entry =
    decode_gc_quarantine_value(&poison_stored).expect("poison quarantine metadata");
  assert_eq!(poison_entry.raw, poison_raw.as_slice());
  assert_eq!(poison_entry.reason, GcQuarantineReason::CorruptValue);

  let again = block_on(server.drain_all_gc_report(16));
  assert_eq!(again.quarantined_cnt, 0);
  assert_eq!(server.gc_quarantine_cnt(), 2);
  assert_eq!(again.next_ready_in, None);
}

#[test]
fn restart_recovers_persistent_queue_after_release() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let row_li: Vec<KeyValue> = (1..=3)
    .map(|version| task_row(org(), phys(0), version, 0))
    .collect();
  seed_rows(&cluster, &keyspace, row_li);

  let first_server = server(&cluster);
  let first = block_on(first_server.drain_all_gc_report(1));
  assert_eq!(first.task_cnt, 1);
  assert!(first_server.gc_queue_cursor().is_some());
  assert!(block_on(first_server.release_gc_lease()).expect("release lease"));

  let second_server = server(&cluster);
  let second = block_on(second_server.drain_all_gc_report(16));
  assert_eq!(second.failed_cnt, 0);
  assert_eq!(second.task_cnt, 2);
  assert_eq!(second.next_ready_in, None);
  assert_eq!(second_server.gc_queue_cursor(), None);
  assert_eq!(queue_row_cnt(&cluster, &keyspace), 0);
}

#[test]
fn injected_task_failure_keeps_queue_and_later_round_recovers() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let row_li: Vec<KeyValue> = (1..=2)
    .map(|version| task_row(org(), phys(0), version, 0))
    .collect();
  seed_rows(&cluster, &keyspace, row_li);
  let server = server(&cluster);
  cluster.inject_scan_lock_error(KvError::RegionError("injected gc failure"));
  let report = block_on(server.drain_all_gc_report(16));
  assert!(report.failed_cnt >= 1, "injected failure must be counted");
  assert_eq!(report.task_cnt, 0);
  assert_eq!(queue_row_cnt(&cluster, &keyspace), 2);

  let recovery = block_on(server.drain_all_gc_report(16));
  assert_eq!(recovery.failed_cnt, 0);
  assert_eq!(recovery.task_cnt, 2);
  assert_eq!(queue_row_cnt(&cluster, &keyspace), 0);
}

#[test]
fn empty_queue_reports_no_timer_or_cursor() {
  let cluster = new_cluster();
  let server = server(&cluster);
  let first = block_on(server.drain_all_gc_report(16));
  assert_eq!(first.failed_cnt, 0);
  assert_eq!(first.next_ready_in, None);
  assert_eq!(server.gc_queue_cursor(), None);
  let second = block_on(server.drain_all_gc_report(16));
  assert_eq!(second.failed_cnt, 0);
  assert_eq!(second.next_ready_in, None);
  assert_eq!(server.gc_queue_cursor(), None);
}

#[hio::test]
async fn lease_preempt_failure_and_expiry_takeover_reset_cursor() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let row_li: Vec<KeyValue> = (1..=4)
    .map(|version| task_row(org(), phys(0), version, 0))
    .collect();
  seed_rows(&cluster, &keyspace, row_li);
  let node_a = node_server(&cluster, 1).with_gc_lease_ttl_ms(200);
  let node_b = node_server(&cluster, 2).with_gc_lease_ttl_ms(200);

  let first = node_a.drain_all_gc_report(1).await;
  assert!(first.lease_held);
  assert_eq!(first.task_cnt, 1);
  assert!(node_a.gc_queue_cursor().is_some());

  let standby = node_b.drain_all_gc_report(16).await;
  assert!(!standby.lease_held);
  assert_eq!(standby.task_cnt, 0);
  assert_eq!(node_b.gc_queue_cursor(), None);

  cluster.advance_physical_ms(GC_GRACE_MS + 350);
  let takeover = node_b.drain_all_gc_report(16).await;
  assert!(takeover.lease_held);
  assert!(takeover.lease_epoch > first.lease_epoch);
  assert_eq!(takeover.failed_cnt, 0);
  assert_eq!(takeover.task_cnt, 3);
  assert_eq!(takeover.next_ready_in, None);
  assert_eq!(node_b.gc_queue_cursor(), None);

  let stale = node_a.drain_all_gc_report(16).await;
  assert!(!stale.lease_held);
  assert_eq!(node_a.gc_queue_cursor(), None);
}
