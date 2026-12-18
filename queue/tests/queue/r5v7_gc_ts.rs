//! GC enqueue timestamp completeness and barrier regressions.

use anydb_valkey_queue::{AddId, GroupStart, QueueCfg, StreamId, XAddCfg};
use anydb_valkey_store::{decode_meta, meta_key};

use super::support::{
  assert_full_tso_task_li, assert_grace_and_read_barrier_denied, block_on, gc_task_li, item, org,
  phys, setup_timed_with, v,
};

fn meta_version(
  cluster: &anydb_kv_mock::MockCluster,
  keyspace: &anydb_valkey_store::ValkeyKeyspace,
  key: &[u8],
) -> u64 {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  decode_meta(&raw).unwrap().version
}

#[test]
fn list_rewrite_publish_enqueues_full_tso_and_barrier_denies() {
  let cfg = QueueCfg {
    chunk_item_max: 4,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  };
  let (queue, store, cluster, keyspace) = setup_timed_with(cfg);
  let mut item_li: Vec<Vec<u8>> = (0..220).map(item).collect();
  item_li.extend(vec![b"hit".to_vec(); 200]);
  block_on(queue.rpush(b"l", &item_li)).unwrap();
  let old_version = meta_version(&cluster, &keyspace, b"l");
  assert_eq!(block_on(queue.lrem(b"l", 0, b"hit")).unwrap(), 200);

  let task_li = gc_task_li(&cluster, &keyspace);
  assert_full_tso_task_li(&cluster, &task_li);
  assert!(
    task_li.iter().any(|task| task.version.get() == old_version),
    "published rewrite must queue its retired old version"
  );
  assert_grace_and_read_barrier_denied(&store, &cluster);
}

#[test]
fn autoid_promote_enqueues_full_tso_and_barrier_denies() {
  let cfg = QueueCfg {
    chunk_item_max: 2,
    inline_max_bytes: 1,
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  };
  let (queue, store, cluster, keyspace) = setup_timed_with(cfg);
  block_on(queue.rpush(b"a", &[v("a"), v("b")])).unwrap();
  let old_version = meta_version(&cluster, &keyspace, b"a");
  block_on(queue.rpush(b"a", &[v("c"), v("d")])).unwrap();

  let task_li = gc_task_li(&cluster, &keyspace);
  assert_full_tso_task_li(&cluster, &task_li);
  assert!(
    task_li.iter().any(|task| task.version.get() == old_version),
    "AutoID promotion must queue the replaced chunked version"
  );
  assert_grace_and_read_barrier_denied(&store, &cluster);
}

#[test]
fn stream_group_gc_enqueues_full_tso_and_barrier_denies() {
  let (queue, store, cluster, keyspace) = setup_timed_with(QueueCfg::default());
  for key in [&b"s1"[..], &b"s2"[..]] {
    block_on(queue.xadd(
      key,
      AddId::Explicit(StreamId::new(1, 0)),
      &[v("f"), v("v")],
      &XAddCfg::default(),
    ))
    .unwrap();
    block_on(queue.xgroup_create(key, b"g", GroupStart::Last, true, None)).unwrap();
    block_on(queue.xgroup_createconsumer(key, b"g", b"c")).unwrap();
  }
  block_on(queue.xgroup_destroy(b"s1", b"g")).unwrap();
  block_on(queue.xgroup_delconsumer(b"s2", b"g", b"c")).unwrap();

  let task_li = gc_task_li(&cluster, &keyspace);
  assert_full_tso_task_li(&cluster, &task_li);
  assert!(
    task_li.len() >= 3,
    "group destroy and consumer delete must queue every retired version"
  );
  assert_grace_and_read_barrier_denied(&store, &cluster);
}
