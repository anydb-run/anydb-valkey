//! Host-facing earliest-ready propagation and failure boundaries of server GC.

use std::{rc::Rc, time::Duration};

use anydb_base::OrgId;
use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_server::{NoopWake, ValkeyServer};
use anydb_valkey_store::{GC_GRACE_MS, GcTask, PhysDb, ValkeyKeyspace};

use crate::support::{
  block_on,
  cluster::{attach, new_cluster, org_store},
  snapshot::seeded_auth,
};

fn server(cluster: &MockCluster) -> ValkeyServer<MockTiKvClient, NoopWake, MockCluster> {
  let auth = seeded_auth(8, org_store(cluster, "valkey"), "default", None, 1, 0);
  attach(cluster, Rc::new(auth), "valkey")
}

#[test]
fn pending_scope_reports_earliest_ready_wait() {
  let cluster = new_cluster();
  let codec = cluster.codec("valkey").expect("valkey keyspace");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let org_id = OrgId::new(77);
  let task = GcTask::new(org_id, PhysDb::identity(0), 5, cluster.tso_one());
  let key = keyspace.pack(&task.key().expect("gc key"));
  let ts = cluster.tso_one();
  cluster.commit_write(vec![(key, Some(task.encode().to_vec()))], ts, ts, 0);

  let server = server(&cluster);
  let (failed, next_ready_in) = block_on(server.drain_all_gc_ready(16));
  assert_eq!(failed, 0);
  let wait = next_ready_in.expect("pending task must report a wake");
  assert!(wait <= Duration::from_millis(GC_GRACE_MS));
  assert!(
    wait >= Duration::from_millis(GC_GRACE_MS - 1),
    "unexpected wake wait: {wait:?}"
  );
}

#[test]
fn empty_global_queue_reports_no_wake() {
  let cluster = new_cluster();
  let server = server(&cluster);
  let (failed, next_ready_in) = block_on(server.drain_all_gc_ready(16));
  assert_eq!(failed, 0);
  assert_eq!(next_ready_in, None);
}

#[test]
fn failed_coordination_counts_failure_without_a_wake() {
  let cluster = new_cluster();
  let server = server(&cluster);
  cluster.inject_scan_lock_error(KvError::RegionError("injected gc coordination failure"));
  let (failed, next_ready_in) = block_on(server.drain_all_gc_ready(16));
  assert!(failed >= 1, "coordination failure must be reported");
  assert_eq!(next_ready_in, None);
}
