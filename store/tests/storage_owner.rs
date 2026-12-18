//! Exact storage ownership behavior of one Valkey store.

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  SetCfg, ValkeyKeyspace, ValkeyStore, storage_usage_log, track_storage_usage,
};
use hio::MockRuntime;

#[test]
fn replication_replay_does_not_report_storage_transitions() {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace codec");
    let store = ValkeyStore::new(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      ValkeyKeyspace::new(codec.id(), codec.name()),
      OrgId::new(1),
      DatabaseId::new(0),
    )
    .expect("store")
    .with_txn_source(1);
    let log = storage_usage_log();
    let first = track_storage_usage(
      Some(101),
      log.clone(),
      store.set(b"k", b"v", SetCfg::default()),
    )
    .await
    .expect("replicated write");
    assert!(first.applied);
    let second = track_storage_usage(
      Some(102),
      log.clone(),
      store.set(b"k", b"value", SetCfg::default()),
    )
    .await
    .expect("replicated replay");
    assert!(second.applied);
    assert!(log.borrow().is_empty(), "{:?}", log.borrow());
  });
}
