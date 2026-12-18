//! Review regressions for global GC queue wake handoff, deferred expiry,
//! poison quarantine validation and retention, and bounded page reads.

use core::time::Duration;
use std::rc::Rc;

use anydb_base::OrgId;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_server::{NoopWake, ValkeyServer};
use anydb_valkey_store::{
  DB_MAP_LEASE_TSO, GC_GRACE_MS, GC_QUARANTINE_RETENTION_MS, GcQuarantineReason, GcTask, KeyValue,
  PhysDb, STRING_CHUNK_BYTES, SYS_VALKEY_GC, ValkeyKeyspace, decode_gc_quarantine_value,
  decode_meta, encode_gc_quarantine_value, gc_commit_stamp_key, gc_key, gc_quarantine_key,
  meta_key,
};

use crate::support::{
  batch::{Metric, counting_server_with_cluster},
  block_on,
  cluster::{attach, new_cluster, org_store},
  command::{default_session, run_cmd, run_str},
  snapshot::{cluster_auth_nopass, seeded_auth},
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

fn command_server(cluster: &MockCluster) -> MockServer {
  let auth = cluster_auth_nopass(cluster, 1, 0);
  attach(cluster, auth, "valkey")
}

fn keyspace(cluster: &MockCluster) -> ValkeyKeyspace {
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  ValkeyKeyspace::new(codec.id(), codec.name())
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

fn task_row(org_id: OrgId, phys_db: PhysDb, version: u64, enqueued: u64) -> KeyValue {
  let task = GcTask::new(org_id, phys_db, version, enqueued);
  (task.key().expect("queue key"), task.encode().to_vec())
}

fn row_exists(cluster: &MockCluster, keyspace: &ValkeyKeyspace, logical: &[u8]) -> bool {
  cluster
    .get_value(&keyspace.pack(logical), cluster.tso_one())
    .is_some()
}

#[test]
fn truncated_rounds_preserve_the_earliest_pending_wake() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let now = cluster.tso_one();
  let near = now.saturating_sub(DB_MAP_LEASE_TSO / 2);
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      task_row(org(), phys(0), 1, near),
      task_row(org(), phys(1), 2, now),
    ],
  );
  let row_byte_len =
    gc_key(org(), phys(0), near, 1).len() + GcTask::new(org(), phys(0), 1, near).encode().len();
  let server = server(&cluster).with_gc_drain_byte_max(row_byte_len);

  let first = block_on(server.drain_all_gc_report(16));
  assert_eq!(first.failed_cnt, 0);
  assert_eq!(first.task_cnt, 0);
  assert_eq!(first.deferred_cnt, 1);
  assert_eq!(first.next_ready_in, Some(Duration::ZERO));
  assert!(server.gc_queue_cursor().is_some());

  let second = block_on(server.drain_all_gc_report(16));
  assert_eq!(second.failed_cnt, 0);
  assert_eq!(second.task_cnt, 0);
  assert!(second.deferred_cnt >= 1);
  let wait = second
    .next_ready_in
    .expect("earliest pending wake across rounds");
  assert_ne!(wait, Duration::ZERO);
  assert!(
    wait <= Duration::from_millis(GC_GRACE_MS / 2 + 100),
    "nearest deadline was overwritten by the tail task: {wait:?}"
  );
  assert!(
    wait >= Duration::from_millis(GC_GRACE_MS / 2 - 100),
    "{wait:?}"
  );
  assert_eq!(server.gc_queue_cursor(), None);
}

#[test]
fn global_drain_flushes_foreground_deferred_expiry() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let org_id = OrgId::new(7);
  let normal_key = task_row(org_id, PhysDb::identity(0), 77, 0);
  seed_rows(&cluster, &keyspace, vec![normal_key.clone()]);
  let server = command_server(&cluster);

  block_on(async {
    let mut session = default_session(&server, 1).await;
    let large = vec![b'x'; STRING_CHUNK_BYTES + 8];
    let (reply, _) = run_cmd(
      &server,
      &mut session,
      &[b"SET", b"expired", &large, b"PX", b"1000"],
    )
    .await;
    assert_eq!(reply, b"+OK\r\n");
    let meta_row = keyspace.pack(&meta_key(org_id, PhysDb::identity(0), b"expired"));
    let expired_version = decode_meta(
      &cluster
        .get_value(&meta_row, cluster.tso_one())
        .expect("expiring meta row"),
    )
    .expect("meta decode")
    .version;
    cluster.advance_physical_ms(2_000);
    let (reply, _) = run_str(&server, &mut session, &["GET", "expired"]).await;
    assert_eq!(reply, b"$-1\r\n");

    let report = server.drain_all_gc_report(16).await;
    assert_eq!(report.failed_cnt, 0);
    assert!(
      cluster.get_value(&meta_row, cluster.tso_one()).is_none(),
      "expired metadata row must be removed"
    );
    assert!(!row_exists(&cluster, &keyspace, &normal_key.0));
    let ts = cluster.tso_one();
    let mut queued_expired = false;
    let mut seen_logical = Vec::new();
    for physical in cluster.key_li() {
      let Ok(logical) = keyspace.strip(&physical) else {
        continue;
      };
      seen_logical.push(logical.to_vec());
      if !logical.starts_with(SYS_VALKEY_GC) {
        continue;
      }
      let Some(raw) = cluster.get_value(&physical, ts) else {
        continue;
      };
      let task = GcTask::decode(&raw).expect("queued task");
      if task.version.get() == expired_version {
        queued_expired = true;
      }
    }
    assert!(
      queued_expired,
      "global drain must flush deferred expiry and enqueue the GC task: {report:?} {seen_logical:?}"
    );
    assert_eq!(report.next_ready_in, Some(Duration::ZERO));
  });
}

#[test]
fn empty_queue_drain_flushes_foreground_deferred_expiry() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let org_id = OrgId::new(7);
  let server = command_server(&cluster);

  block_on(async {
    let mut session = default_session(&server, 1).await;
    let large = vec![b'x'; STRING_CHUNK_BYTES + 8];
    let (reply, _) = run_cmd(
      &server,
      &mut session,
      &[b"SET", b"expired", &large, b"PX", b"1000"],
    )
    .await;
    assert_eq!(reply, b"+OK\r\n");
    let meta_row = keyspace.pack(&meta_key(org_id, PhysDb::identity(0), b"expired"));
    let expired_version = decode_meta(
      &cluster
        .get_value(&meta_row, cluster.tso_one())
        .expect("expiring meta row"),
    )
    .expect("meta decode")
    .version;
    cluster.advance_physical_ms(2_000);
    let (reply, _) = run_str(&server, &mut session, &["GET", "expired"]).await;
    assert_eq!(reply, b"$-1\r\n");

    let report = server.drain_all_gc_report(16).await;
    assert_eq!(report.failed_cnt, 0, "report: {report:?}");
    assert!(
      cluster.get_value(&meta_row, cluster.tso_one()).is_none(),
      "expired metadata row must be removed"
    );
    let ts = cluster.tso_one();
    let mut queued_expired = false;
    for physical in cluster.key_li() {
      let Ok(logical) = keyspace.strip(&physical) else {
        continue;
      };
      if !logical.starts_with(SYS_VALKEY_GC) {
        continue;
      }
      let Some(raw) = cluster.get_value(&physical, ts) else {
        continue;
      };
      let task = GcTask::decode(&raw).expect("queued task");
      if task.version.get() == expired_version {
        queued_expired = true;
      }
    }
    assert!(
      queued_expired,
      "an empty global queue must still flush deferred expiry: {report:?}"
    );
    assert_eq!(report.next_ready_in, Some(Duration::ZERO));

    cluster.advance_physical_ms(GC_GRACE_MS + 100);
    let follow = server.drain_all_gc_report(16).await;
    assert_eq!(follow.failed_cnt, 0, "report: {follow:?}");
    assert_eq!(follow.task_cnt, 1);
    assert_eq!(follow.next_ready_in, None);
  });
}

#[test]
fn zero_org_poison_removes_its_drop_stamp_and_records_metadata() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let zero = OrgId::new(0);
  let poison_key = gc_key(zero, phys(0), 0, 7);
  let stamp_key = gc_commit_stamp_key(zero, phys(0), 7);
  let poison_raw = vec![0_u8; 8];
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      (poison_key.clone(), poison_raw.clone()),
      (stamp_key.clone(), vec![1_u8; 9]),
    ],
  );
  let server = server(&cluster);
  let report = block_on(server.drain_all_gc_report(16));
  assert_eq!(report.failed_cnt, 0, "report: {report:?}");
  assert_eq!(report.quarantined_cnt, 1);
  assert_eq!(server.gc_quarantine_cnt(), 1);
  assert!(!row_exists(&cluster, &keyspace, &poison_key));
  assert!(!row_exists(&cluster, &keyspace, &stamp_key));
  let quarantine_key = gc_quarantine_key(&poison_key).expect("quarantine key");
  let stored = cluster
    .get_value(&keyspace.pack(&quarantine_key), cluster.tso_one())
    .expect("quarantine row");
  let entry = decode_gc_quarantine_value(&stored).expect("quarantine metadata");
  assert_eq!(entry.raw, poison_raw.as_slice());
  assert_eq!(entry.reason, GcQuarantineReason::ZeroOrg);
  assert!(entry.quarantined_ts > 0);
}

#[test]
fn quarantine_retention_prunes_only_expired_rows() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let server = server(&cluster).with_gc_lease_ttl_ms(GC_QUARANTINE_RETENTION_MS.saturating_mul(2));
  let mut key_a = SYS_VALKEY_GC.to_vec();
  key_a.push(1);
  seed_rows(&cluster, &keyspace, vec![(key_a.clone(), vec![7_u8])]);
  let first = block_on(server.drain_all_gc_report(16));
  assert_eq!(first.failed_cnt, 0);
  assert_eq!(first.quarantined_cnt, 1);
  let quarantine_a = gc_quarantine_key(&key_a).expect("quarantine key a");
  assert!(row_exists(&cluster, &keyspace, &quarantine_a));

  cluster.advance_physical_ms(GC_QUARANTINE_RETENTION_MS / 2);
  let mut key_b = SYS_VALKEY_GC.to_vec();
  key_b.push(2);
  seed_rows(&cluster, &keyspace, vec![(key_b.clone(), vec![8_u8])]);
  let second = block_on(server.drain_all_gc_report(16));
  assert_eq!(second.failed_cnt, 0);
  assert_eq!(second.quarantined_cnt, 1);
  let quarantine_b = gc_quarantine_key(&key_b).expect("quarantine key b");
  assert!(row_exists(&cluster, &keyspace, &quarantine_a));
  assert!(row_exists(&cluster, &keyspace, &quarantine_b));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 0);

  cluster.advance_physical_ms(GC_QUARANTINE_RETENTION_MS / 2 + 1_000);
  let third = block_on(server.drain_all_gc_report(16));
  assert_eq!(third.failed_cnt, 0);
  assert!(!row_exists(&cluster, &keyspace, &quarantine_a));
  assert!(row_exists(&cluster, &keyspace, &quarantine_b));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 1);
}

#[test]
fn poison_quarantine_commit_failure_retries_without_blocking_normal_task() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let raw_key = SYS_VALKEY_GC.to_vec();
  let raw_value = vec![5_u8; 4];
  let normal_key = task_row(org(), phys(0), 9, 0);
  seed_rows(
    &cluster,
    &keyspace,
    vec![(raw_key.clone(), raw_value.clone()), normal_key.clone()],
  );
  let metric = Rc::new(Metric::default());
  let server = counting_server_with_cluster(cluster.clone(), Rc::clone(&metric));
  metric.fail_quarantine_prewrite.set(true);
  let failed = block_on(server.drain_all_gc_report(16));
  assert!(failed.failed_cnt >= 1);
  assert_eq!(failed.quarantined_cnt, 0);
  assert_eq!(failed.task_cnt, 1);
  assert_eq!(
    failed.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert!(row_exists(&cluster, &keyspace, &raw_key));
  assert!(!row_exists(&cluster, &keyspace, &normal_key.0));

  let retry = block_on(server.drain_all_gc_report(16));
  assert_eq!(retry.failed_cnt, 0);
  assert_eq!(retry.quarantined_cnt, 1);
  assert_eq!(server.gc_quarantine_cnt(), 1);
  assert!(!row_exists(&cluster, &keyspace, &raw_key));
  let quarantine_key = gc_quarantine_key(&raw_key).expect("quarantine key");
  assert!(row_exists(&cluster, &keyspace, &quarantine_key));
}

#[test]
fn scan_pages_and_single_round_bytes_stay_bounded() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let metric = Rc::new(Metric::default());
  let org_id = OrgId::new(7);
  let now = cluster.tso_one();
  let row_li: Vec<KeyValue> = (1..=5)
    .map(|version| task_row(org_id, PhysDb::identity(0), version, now))
    .collect();
  let row_byte_len = row_li[0].0.len() + row_li[0].1.len();
  let budget = row_byte_len * 3;
  seed_rows(&cluster, &keyspace, row_li);
  let server = counting_server_with_cluster(cluster.clone(), Rc::clone(&metric))
    .with_gc_drain_byte_max(budget);
  metric.reset();

  let report = block_on(server.drain_all_gc_report(16));
  assert_eq!(report.failed_cnt, 0, "report: {report:?}");
  assert_eq!(report.deferred_cnt, 3);
  assert_eq!(report.next_ready_in, Some(Duration::ZERO));
  assert_eq!(
    server.gc_queue_cursor().as_deref(),
    Some(gc_key(org_id, PhysDb::identity(0), now, 4).as_slice())
  );
  assert!(metric.max_scan_limit.get() <= 64);
  assert!(metric.max_scan_byte_cap.get() <= budget);
  assert!(metric.gc_scan_call.get() <= 6);
  assert!((1..=5).contains(&metric.scan_byte_call.get()));
  assert!(metric.scan_row_total.get() >= report.deferred_cnt);
  assert!(
    metric.scan_byte_total.get() <= budget + metric.max_scan_row_byte.get().saturating_mul(2),
    "single round fetched bytes exceed budget plus one page row"
  );
}

#[test]
fn cursor_scan_failure_keeps_retry_wait_and_cursor() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let metric = Rc::new(Metric::default());
  let row_li: Vec<KeyValue> = (1..=5)
    .map(|version| task_row(org(), phys(0), version, 0))
    .collect();
  seed_rows(&cluster, &keyspace, row_li);
  let server = counting_server_with_cluster(cluster.clone(), Rc::clone(&metric));

  let first = block_on(server.drain_all_gc_report(1));
  assert_eq!(first.failed_cnt, 0, "report: {first:?}");
  assert_eq!(first.task_cnt, 1);
  assert_eq!(first.next_ready_in, Some(Duration::ZERO));
  let cursor = server.gc_queue_cursor().expect("cursor after first round");

  metric.fail_gc_queue_scan.set(true);
  let failed = block_on(server.drain_all_gc_report(16));
  assert!(failed.failed_cnt >= 1, "report: {failed:?}");
  assert_eq!(failed.task_cnt, 0);
  assert_eq!(
    failed.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert_eq!(server.gc_queue_cursor().as_deref(), Some(cursor.as_slice()));

  metric.fail_gc_queue_scan.set(false);
  let recovered = block_on(server.drain_all_gc_report(16));
  assert_eq!(recovered.failed_cnt, 0, "report: {recovered:?}");
  assert_eq!(recovered.task_cnt, 4);
  assert_eq!(recovered.next_ready_in, None);
  assert_eq!(server.gc_queue_cursor(), None);
}

#[test]
fn quarantine_prune_scan_failure_schedules_retry_wait() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let old_ts = cluster.tso_one();
  let poison_key = gc_key(org(), phys(0), 0, 5);
  let quarantine_key = gc_quarantine_key(&poison_key).expect("quarantine key");
  let value = encode_gc_quarantine_value(old_ts, GcQuarantineReason::CorruptValue, b"corrupt");
  seed_rows(&cluster, &keyspace, vec![(quarantine_key.clone(), value)]);
  cluster.advance_physical_ms(GC_QUARANTINE_RETENTION_MS + 1_000);
  let metric = Rc::new(Metric::default());
  let server = counting_server_with_cluster(cluster.clone(), Rc::clone(&metric))
    .with_gc_lease_ttl_ms(GC_QUARANTINE_RETENTION_MS.saturating_mul(2));

  metric.fail_gc_quarantine_scan.set(true);
  let failed = block_on(server.drain_all_gc_report(16));
  assert!(failed.failed_cnt >= 1, "report: {failed:?}");
  assert_eq!(
    failed.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert!(row_exists(&cluster, &keyspace, &quarantine_key));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 0);

  metric.fail_gc_quarantine_scan.set(false);
  let retry = block_on(server.drain_all_gc_report(16));
  assert_eq!(retry.failed_cnt, 0, "report: {retry:?}");
  assert!(!row_exists(&cluster, &keyspace, &quarantine_key));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 1);
  assert_eq!(server.gc_quarantine_cursor(), None);
}

#[test]
fn corrupt_quarantine_value_is_rewritten_and_counted() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let poison_key = gc_key(org(), phys(0), 0, 5);
  let quarantine_key = gc_quarantine_key(&poison_key).expect("quarantine key");
  let corrupt_value = vec![0_u8; 4];
  seed_rows(
    &cluster,
    &keyspace,
    vec![(quarantine_key.clone(), corrupt_value.clone())],
  );
  let server = server(&cluster).with_gc_lease_ttl_ms(GC_QUARANTINE_RETENTION_MS.saturating_mul(2));

  let first = block_on(server.drain_all_gc_report(16));
  assert!(first.failed_cnt >= 1, "report: {first:?}");
  assert_eq!(
    first.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert_eq!(server.gc_quarantine_corrupt_cnt(), 1);
  let stored = cluster
    .get_value(&keyspace.pack(&quarantine_key), cluster.tso_one())
    .expect("rewritten quarantine row");
  let entry = decode_gc_quarantine_value(&stored).expect("rewritten quarantine metadata");
  assert_eq!(entry.reason, GcQuarantineReason::CorruptValue);
  assert_eq!(entry.raw, corrupt_value.as_slice());

  cluster.advance_physical_ms(GC_QUARANTINE_RETENTION_MS + 1_000);
  let second = block_on(server.drain_all_gc_report(16));
  assert_eq!(second.failed_cnt, 0, "report: {second:?}");
  assert!(!row_exists(&cluster, &keyspace, &quarantine_key));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 1);
  assert_eq!(server.gc_quarantine_corrupt_cnt(), 1);
}

#[test]
fn quarantine_cursor_resets_when_lease_is_released() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let old_ts = cluster.tso_one();
  let poison_key = |version| gc_key(org(), phys(0), 0, version);
  let quarantine_key = |version| gc_quarantine_key(&poison_key(version)).expect("quarantine key");
  let earliest = quarantine_key(0);
  let first_key = quarantine_key(1);
  let second_key = quarantine_key(2);
  let value = encode_gc_quarantine_value(old_ts, GcQuarantineReason::CorruptValue, b"corrupt");
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      (first_key.clone(), value.clone()),
      (second_key.clone(), value.clone()),
    ],
  );
  cluster.advance_physical_ms(GC_QUARANTINE_RETENTION_MS + 1_000);
  let server = server(&cluster)
    .with_gc_drain_byte_max(1)
    .with_gc_lease_ttl_ms(GC_QUARANTINE_RETENTION_MS.saturating_mul(2));

  let first = block_on(server.drain_all_gc_report(16));
  assert_eq!(first.failed_cnt, 0, "report: {first:?}");
  assert_eq!(first.next_ready_in, Some(Duration::ZERO));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 1);
  assert_eq!(
    server.gc_quarantine_cursor().as_deref(),
    Some(second_key.as_slice())
  );
  assert!(!row_exists(&cluster, &keyspace, &first_key));
  assert!(row_exists(&cluster, &keyspace, &second_key));

  seed_rows(&cluster, &keyspace, vec![(earliest.clone(), value)]);
  assert!(block_on(server.release_gc_lease()).expect("release lease"));
  assert_eq!(server.gc_quarantine_cursor(), None);

  let second = block_on(server.drain_all_gc_report(16));
  assert_eq!(second.failed_cnt, 0, "report: {second:?}");
  assert!(!row_exists(&cluster, &keyspace, &earliest));
  assert!(row_exists(&cluster, &keyspace, &second_key));
}

#[test]
fn quarantine_pending_wake_clears_when_lease_is_released() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let now = cluster.tso_one();
  let near = now.saturating_sub(DB_MAP_LEASE_TSO / 2);
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      task_row(org(), phys(0), 1, near),
      task_row(org(), phys(1), 2, now),
    ],
  );
  let row_byte_len =
    gc_key(org(), phys(0), near, 1).len() + GcTask::new(org(), phys(0), 1, near).encode().len();
  let server = server(&cluster).with_gc_drain_byte_max(row_byte_len);
  let first = block_on(server.drain_all_gc_report(16));
  assert_eq!(first.next_ready_in, Some(Duration::ZERO));
  assert!(server.gc_queue_cursor().is_some());
  assert!(block_on(server.release_gc_lease()).expect("release lease"));
  assert_eq!(server.gc_queue_cursor(), None);
  cluster.advance_physical_ms(GC_GRACE_MS + 100);
  let second = block_on(server.drain_all_gc_report(16));
  assert_eq!(second.failed_cnt, 0);
  assert_eq!(second.task_cnt, 1);
  assert_eq!(second.next_ready_in, Some(Duration::ZERO));
  let third = block_on(server.drain_all_gc_report(16));
  assert_eq!(third.failed_cnt, 0);
  assert_eq!(third.task_cnt, 1);
  assert_eq!(third.next_ready_in, None);
}

#[test]
fn prune_delete_commit_failure_keeps_cursor_and_schedules_retry() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let old_ts = cluster.tso_one();
  let poison_key = |version| gc_key(org(), phys(0), 0, version);
  let quarantine_key = |version| gc_quarantine_key(&poison_key(version)).expect("quarantine key");
  let first_key = quarantine_key(1);
  let second_key = quarantine_key(2);
  let value = encode_gc_quarantine_value(old_ts, GcQuarantineReason::CorruptValue, b"corrupt");
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      (first_key.clone(), value.clone()),
      (second_key.clone(), value.clone()),
    ],
  );
  cluster.advance_physical_ms(GC_QUARANTINE_RETENTION_MS + 1_000);
  let metric = Rc::new(Metric::default());
  let server = counting_server_with_cluster(cluster.clone(), Rc::clone(&metric))
    .with_gc_drain_byte_max(1)
    .with_gc_lease_ttl_ms(GC_QUARANTINE_RETENTION_MS.saturating_mul(2));

  let first = block_on(server.drain_all_gc_report(16));
  assert_eq!(first.failed_cnt, 0, "report: {first:?}");
  assert_eq!(first.next_ready_in, Some(Duration::ZERO));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 1);
  assert_eq!(
    server.gc_quarantine_cursor().as_deref(),
    Some(second_key.as_slice())
  );
  assert!(!row_exists(&cluster, &keyspace, &first_key));
  assert!(row_exists(&cluster, &keyspace, &second_key));

  metric.fail_quarantine_prewrite.set(true);
  let failed = block_on(server.drain_all_gc_report(16));
  assert!(failed.failed_cnt >= 1, "report: {failed:?}");
  assert_eq!(
    failed.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert_eq!(
    server.gc_quarantine_cursor().as_deref(),
    Some(second_key.as_slice())
  );
  assert_eq!(server.gc_quarantine_pruned_cnt(), 1);
  assert!(row_exists(&cluster, &keyspace, &second_key));

  let retry = block_on(server.drain_all_gc_report(16));
  assert_eq!(retry.failed_cnt, 0, "report: {retry:?}");
  assert_eq!(server.gc_quarantine_pruned_cnt(), 2);
  assert_eq!(server.gc_quarantine_cursor(), None);
  assert!(!row_exists(&cluster, &keyspace, &second_key));
}

#[test]
fn prune_rewrite_commit_failure_keeps_cursor_and_schedules_retry() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let poison_key = |version| gc_key(org(), phys(0), 0, version);
  let quarantine_key = |version| gc_quarantine_key(&poison_key(version)).expect("quarantine key");
  let first_key = quarantine_key(1);
  let second_key = quarantine_key(2);
  let corrupt_value = vec![0_u8; 4];
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      (first_key.clone(), corrupt_value.clone()),
      (second_key.clone(), corrupt_value.clone()),
    ],
  );
  let metric = Rc::new(Metric::default());
  let server = counting_server_with_cluster(cluster.clone(), Rc::clone(&metric))
    .with_gc_drain_byte_max(1)
    .with_gc_lease_ttl_ms(GC_QUARANTINE_RETENTION_MS.saturating_mul(2));

  let first = block_on(server.drain_all_gc_report(16));
  assert!(first.failed_cnt >= 1, "report: {first:?}");
  assert_eq!(server.gc_quarantine_corrupt_cnt(), 1);
  assert_eq!(
    server.gc_quarantine_cursor().as_deref(),
    Some(second_key.as_slice())
  );

  metric.fail_quarantine_prewrite.set(true);
  let failed = block_on(server.drain_all_gc_report(16));
  assert!(failed.failed_cnt >= 1, "report: {failed:?}");
  assert_eq!(
    failed.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert_eq!(
    server.gc_quarantine_cursor().as_deref(),
    Some(second_key.as_slice())
  );
  assert_eq!(server.gc_quarantine_corrupt_cnt(), 1);
  let stored = cluster
    .get_value(&keyspace.pack(&second_key), cluster.tso_one())
    .expect("unrewritten quarantine row");
  assert!(decode_gc_quarantine_value(&stored).is_err());

  let retry = block_on(server.drain_all_gc_report(16));
  assert!(retry.failed_cnt >= 1, "report: {retry:?}");
  assert_eq!(server.gc_quarantine_corrupt_cnt(), 2);
  assert_eq!(server.gc_quarantine_cursor(), None);
  let rewritten = cluster
    .get_value(&keyspace.pack(&second_key), cluster.tso_one())
    .expect("rewritten quarantine row");
  let entry = decode_gc_quarantine_value(&rewritten).expect("rewritten metadata");
  assert_eq!(entry.reason, GcQuarantineReason::CorruptValue);
  assert_eq!(entry.raw, corrupt_value.as_slice());
}

#[test]
fn queue_scan_failure_preserves_quarantine_cursor_and_pending_wake() {
  let cluster = new_cluster();
  let keyspace = keyspace(&cluster);
  let old_ts = cluster.tso_one();
  let poison_key = |version| gc_key(org(), phys(0), 0, version);
  let quarantine_key = |version| gc_quarantine_key(&poison_key(version)).expect("quarantine key");
  let first_key = quarantine_key(1);
  let second_key = quarantine_key(2);
  let value = encode_gc_quarantine_value(old_ts, GcQuarantineReason::CorruptValue, b"corrupt");
  seed_rows(
    &cluster,
    &keyspace,
    vec![
      (first_key.clone(), value.clone()),
      (second_key.clone(), value.clone()),
    ],
  );
  cluster.advance_physical_ms(GC_QUARANTINE_RETENTION_MS + 1_000);
  let metric = Rc::new(Metric::default());
  let server = counting_server_with_cluster(cluster.clone(), Rc::clone(&metric))
    .with_gc_drain_byte_max(1)
    .with_gc_lease_ttl_ms(GC_QUARANTINE_RETENTION_MS.saturating_mul(2));

  let first = block_on(server.drain_all_gc_report(16));
  assert_eq!(first.failed_cnt, 0, "report: {first:?}");
  assert_eq!(first.next_ready_in, Some(Duration::ZERO));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 1);
  assert_eq!(
    server.gc_quarantine_cursor().as_deref(),
    Some(second_key.as_slice())
  );
  assert!(!row_exists(&cluster, &keyspace, &first_key));
  assert!(row_exists(&cluster, &keyspace, &second_key));

  // Fail the first queue page scan after quarantine truncation left a cursor.
  // Holding the quarantine prewrite as well keeps that cursor observable so a
  // queue-progress reset must not clear it before the next round retries.
  metric.fail_gc_queue_scan.set(true);
  metric.fail_quarantine_prewrite.set(true);
  let failed = block_on(server.drain_all_gc_report(16));
  assert!(failed.failed_cnt >= 2, "report: {failed:?}");
  assert_eq!(
    failed.next_ready_in,
    Some(Duration::from_millis(GC_GRACE_MS))
  );
  assert_eq!(
    server.gc_quarantine_cursor().as_deref(),
    Some(second_key.as_slice())
  );
  assert_eq!(server.gc_quarantine_pruned_cnt(), 1);
  assert!(row_exists(&cluster, &keyspace, &second_key));

  metric.fail_gc_queue_scan.set(false);
  metric.fail_quarantine_prewrite.set(false);
  let retry = block_on(server.drain_all_gc_report(16));
  assert_eq!(retry.failed_cnt, 0, "report: {retry:?}");
  assert_eq!(retry.next_ready_in, None);
  assert!(!row_exists(&cluster, &keyspace, &second_key));
  assert_eq!(server.gc_quarantine_pruned_cnt(), 2);
  assert_eq!(server.gc_quarantine_cursor(), None);
}
