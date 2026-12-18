//! Scope GC and optional orphan rewrite hook delegation tests for `ValkeyStore`.

use core::{cell::Cell, future::Future};
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  GcPermitCtx, STRING_CHUNK_BYTES, SetCfg, UnattachedGcPd, ValkeyKeyspace, ValkeyStore,
};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn org(id: u64) -> OrgId {
  OrgId::new(id)
}

fn fixture() -> (MockCluster, ValkeyKeyspace, MockTiKvClient) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), keyspace.codec().clone());
  (cluster, keyspace, client)
}

#[test]
fn store_delegates_orphan_rewrite_hook_when_installed() {
  let (_cluster, keyspace, client) = fixture();
  let store = ValkeyStore::new(client, keyspace, org(1), DatabaseId::new(2))
    .unwrap()
    .with_clock(|| 1_700_000_000_000);
  assert_eq!(block_on(store.recover_orphan_list_rewrite()).unwrap(), 0);
  let called = Rc::new(Cell::new(0_usize));
  let flag = Rc::clone(&called);
  store.install_orphan_rewrite_hook(move |_store| {
    let flag = Rc::clone(&flag);
    Box::pin(async move {
      flag.set(flag.get() + 1);
      Ok(3)
    })
  });
  assert_eq!(block_on(store.recover_orphan_list_rewrite()).unwrap(), 3);
  assert_eq!(called.get(), 1);
}

#[test]
fn task_only_drain_skips_the_orphan_rewrite_hook() {
  let (_cluster, keyspace, client) = fixture();
  let store = ValkeyStore::new(client, keyspace, org(1), DatabaseId::new(2))
    .unwrap()
    .with_clock(|| 1_700_000_000_000);
  let called = Rc::new(Cell::new(0_usize));
  let flag = Rc::clone(&called);
  store.install_orphan_rewrite_hook(move |_store| {
    let flag = Rc::clone(&flag);
    Box::pin(async move {
      flag.set(flag.get() + 1);
      Ok(1)
    })
  });
  let large = vec![b'x'; STRING_CHUNK_BYTES + 1];
  block_on(store.set(b"k", &large, SetCfg::default())).unwrap();
  block_on(store.del(&[b"k".to_vec()])).unwrap();

  let ctx = GcPermitCtx::<UnattachedGcPd>::unattached();
  let report = block_on(store.drain_scope_gc_task_with_pd(8, &ctx)).unwrap();
  assert!(report.task_cnt >= 1);
  assert_eq!(called.get(), 0);

  let _ = block_on(store.drain_scope_gc_with_pd(8, &ctx)).unwrap();
  assert_eq!(called.get(), 1);
}
