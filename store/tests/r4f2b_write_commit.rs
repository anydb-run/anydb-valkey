//! Write-commit attribution and read/no-op isolation on `ValkeyStore`.

use core::future::Future;

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  SetCfg, SetOutcome, ValkeyKeyspace, ValkeyStore, WriteCommitLog, track_write_commit,
};
use hio::MockRuntime;

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(fut)
}

fn new_store(
  org_id: u64,
  db_id: u64,
) -> (
  ValkeyStore<anydb_kv_mock::MockTiKvClient>,
  anydb_kv_mock::MockTiKvClient,
  ValkeyKeyspace,
) {
  let cluster = MockCluster::new();
  cluster.add_keyspace("valkey");
  let codec = cluster.codec("valkey").expect("valkey codec");
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  let store = ValkeyStore::new(
    client.clone(),
    keyspace.clone(),
    OrgId::new(org_id),
    DatabaseId::new(db_id),
  )
  .expect("store");
  (store, client, keyspace)
}

#[test]
fn read_and_noop_write_do_not_advance_last_write_ts_or_log() {
  block_on(async {
    let (store, ..) = new_store(7, 0);
    assert_eq!(store.last_write_ts(), 0);

    let read_log = WriteCommitLog::new();
    let got = track_write_commit(read_log.clone(), store.get(b"missing"))
      .await
      .expect("get missing");
    assert_eq!(got, None);
    assert_eq!(store.last_write_ts(), 0);
    assert!(read_log.take().is_empty());

    let write_log = WriteCommitLog::new();
    let outcome = track_write_commit(
      write_log.clone(),
      store.set(b"k1", b"v1", SetCfg::default()),
    )
    .await
    .expect("set k1");
    assert!(matches!(outcome, SetOutcome { applied: true, .. }));
    let first_write_ts = store.last_write_ts();
    assert!(first_write_ts > 0);
    assert_eq!(
      write_log.take(),
      vec![(OrgId::new(7), DatabaseId::new(0), first_write_ts)]
    );

    let read_log = WriteCommitLog::new();
    let got = track_write_commit(read_log.clone(), store.get(b"k1"))
      .await
      .expect("get k1");
    assert_eq!(got.as_deref(), Some(b"v1".as_slice()));
    let _ = track_write_commit(read_log.clone(), store.snapshot_view())
      .await
      .expect("snapshot view");
    let _ = track_write_commit(read_log.clone(), store.point_view())
      .await
      .expect("point view");
    assert_eq!(store.last_write_ts(), first_write_ts);
    assert!(read_log.take().is_empty());

    let nx_cfg = SetCfg {
      nx: true,
      ..SetCfg::default()
    };
    let noop_log = WriteCommitLog::new();
    let nx_out = track_write_commit(noop_log.clone(), store.set(b"k1", b"v2", nx_cfg))
      .await
      .expect("set nx existing");
    assert!(!nx_out.applied);
    let del_cnt = track_write_commit(noop_log.clone(), store.del(&[b"missing".to_vec()]))
      .await
      .expect("del missing");
    assert_eq!(del_cnt, 0);
    assert_eq!(store.last_write_ts(), first_write_ts);
    assert!(noop_log.take().is_empty());

    let del_log = WriteCommitLog::new();
    let del_cnt = track_write_commit(del_log.clone(), store.del(&[b"k1".to_vec()]))
      .await
      .expect("del k1");
    assert_eq!(del_cnt, 1);
    let second_write_ts = store.last_write_ts();
    assert!(second_write_ts > first_write_ts);
    assert_eq!(
      del_log.take(),
      vec![(OrgId::new(7), DatabaseId::new(0), second_write_ts)]
    );
  });
}

#[test]
fn copy_swap_and_flush_attribute_committed_db_li() {
  block_on(async {
    let (store_db0, client, keyspace) = new_store(7, 0);
    store_db0
      .set(b"src_key", b"hello", SetCfg::default())
      .await
      .expect("seed db0");
    let write_before = store_db0.last_write_ts();

    let copy_log = WriteCommitLog::new();
    let copied = track_write_commit(
      copy_log.clone(),
      store_db0.copy_to_db(b"src_key", DatabaseId::new(1), b"dst_key", true),
    )
    .await
    .expect("copy to db 1");
    assert!(copied);
    let copy_entry_li = copy_log.take();
    assert_eq!(copy_entry_li.len(), 1);
    assert_eq!(copy_entry_li[0].0, OrgId::new(7));
    assert_eq!(copy_entry_li[0].1, DatabaseId::new(1));
    assert!(copy_entry_li[0].2 > write_before);

    let swap_log = WriteCommitLog::new();
    track_write_commit(
      swap_log.clone(),
      store_db0.swap_db(DatabaseId::new(0), DatabaseId::new(2)),
    )
    .await
    .expect("swap db 0 and 2");
    let swap_entry_li = swap_log.take();
    assert_eq!(swap_entry_li.len(), 2);
    assert_eq!(swap_entry_li[0].1, DatabaseId::new(0));
    assert_eq!(swap_entry_li[1].1, DatabaseId::new(2));
    assert_eq!(swap_entry_li[0].2, swap_entry_li[1].2);

    let store_db1 =
      ValkeyStore::new(client, keyspace, OrgId::new(7), DatabaseId::new(1)).expect("store db1");
    let got = store_db1.get(b"dst_key").await.expect("get copied key");
    assert_eq!(got.as_deref(), Some(b"hello".as_slice()));

    let flush_log = WriteCommitLog::new();
    track_write_commit(flush_log.clone(), store_db0.flush_db())
      .await
      .expect("flush db0");
    let flush_entry_li = flush_log.take();
    assert_eq!(flush_entry_li.len(), 1);
    assert_eq!(flush_entry_li[0].1, DatabaseId::new(0));
  });
}

#[test]
fn concurrent_tracked_futures_keep_write_logs_isolated() {
  block_on(async {
    let (store, ..) = new_store(7, 0);
    store
      .set(b"shared", b"v0", SetCfg::default())
      .await
      .expect("seed shared");

    let read_log = WriteCommitLog::new();
    let write_log = WriteCommitLog::new();

    let read_fut = track_write_commit(read_log.clone(), async {
      let mut round = 0_u8;
      while round < 4 {
        let _ = store.get(b"shared").await.expect("concurrent get");
        hio::yield_now().await;
        round += 1;
      }
    });
    let write_fut = track_write_commit(write_log.clone(), async {
      hio::yield_now().await;
      store
        .set(b"other", b"v1", SetCfg::default())
        .await
        .expect("concurrent set");
    });

    hio::join(read_fut, write_fut).await;

    assert!(read_log.take().is_empty());
    let write_entry_li = write_log.take();
    assert_eq!(write_entry_li.len(), 1);
    assert_eq!(
      write_entry_li[0],
      (OrgId::new(7), DatabaseId::new(0), store.last_write_ts())
    );
  });
}
