use anydb_base::tso_physical_ms;
use anydb_kv_mock::MockCluster;
use anydb_valkey_queue::{Error, QueueCfg};
use anydb_valkey_store::{
  GcTask, ValkeyKeyspace, ValkeyMeta, ValkeyType, decode_meta, encode_meta, gc_queue_end,
  gc_queue_prefix, meta_key,
};

use super::support::{block_on, db, now_ms, org, phys, set_now, setup, setup_with, v};

fn seed_meta(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8], meta: &ValkeyMeta) {
  let raw = encode_meta(meta).unwrap();
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, Some(raw))], ts, ts, 0);
}

fn physical(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  cluster.get_value(&physical, cluster.tso_one())
}

#[test]
fn lset_ltrim_and_pushx() {
  let (queue, cluster, keyspace) = setup();
  assert_eq!(block_on(queue.rpushx(b"l", &[v("a")])).unwrap(), 0);
  assert_eq!(block_on(queue.lpushx(b"l", &[v("a")])).unwrap(), 0);
  block_on(queue.rpush(b"l", &[v("a"), v("b"), v("c"), v("d")])).unwrap();
  assert!(block_on(queue.lset(b"l", 1, b"B")).unwrap());
  assert!(block_on(queue.lset(b"l", -1, b"D")).unwrap());
  assert_eq!(
    block_on(queue.lrange(b"l", 0, -1)).unwrap(),
    vec![v("a"), v("B"), v("c"), v("D")]
  );
  assert!(matches!(
    block_on(queue.lset(b"l", 9, b"x")),
    Err(Error::BadIndex)
  ));
  block_on(queue.ltrim(b"l", 1, 2)).unwrap();
  assert_eq!(
    block_on(queue.lrange(b"l", 0, -1)).unwrap(),
    vec![v("B"), v("c")]
  );
  block_on(queue.ltrim(b"l", 5, 9)).unwrap();
  assert_eq!(block_on(queue.llen(b"l")).unwrap(), 0);
  assert!(physical(&cluster, &keyspace, b"l").is_none());
}

#[test]
fn lmove_between_and_inside_lists() {
  let (queue, ..) = setup();
  block_on(queue.rpush(b"src", &[v("a"), v("b"), v("c")])).unwrap();
  block_on(queue.rpush(b"dst", &[v("x")])).unwrap();
  assert_eq!(
    block_on(queue.lmove(b"src", b"dst", true, false)).unwrap(),
    Some(v("a"))
  );
  assert_eq!(
    block_on(queue.lrange(b"src", 0, -1)).unwrap(),
    vec![v("b"), v("c")]
  );
  assert_eq!(
    block_on(queue.lrange(b"dst", 0, -1)).unwrap(),
    vec![v("x"), v("a")]
  );
  assert_eq!(
    block_on(queue.lmove(b"src", b"src", false, true)).unwrap(),
    Some(v("c"))
  );
  assert_eq!(
    block_on(queue.lrange(b"src", 0, -1)).unwrap(),
    vec![v("c"), v("b")]
  );
  block_on(queue.rpush(b"empty", &[v("only")])).unwrap();
  block_on(queue.lpop(b"empty", 1)).unwrap();
  assert_eq!(
    block_on(queue.lmove(b"empty", b"dst", true, true)).unwrap(),
    None
  );
}

#[test]
fn lpos_rank_count_and_maxlen() {
  let (queue, ..) = setup();
  for item in [v("a"), v("b"), v("a"), v("c"), v("a")] {
    block_on(queue.rpush(b"l", &[item])).unwrap();
  }
  assert_eq!(
    block_on(queue.lpos(b"l", b"a", 1, Some(0), 0)).unwrap(),
    vec![0, 2, 4]
  );
  assert_eq!(
    block_on(queue.lpos(b"l", b"a", -1, None, 0)).unwrap(),
    vec![4]
  );
  assert_eq!(
    block_on(queue.lpos(b"l", b"a", 2, None, 0)).unwrap(),
    vec![2]
  );
  assert_eq!(
    block_on(queue.lpos(b"l", b"a", 1, Some(2), 0)).unwrap(),
    vec![0, 2]
  );
  assert_eq!(
    block_on(queue.lpos(b"l", b"a", 1, Some(0), 2)).unwrap(),
    vec![0]
  );
  assert!(matches!(
    block_on(queue.lpos(b"l", b"a", 0, None, 0)),
    Err(Error::BadOption)
  ));
}

#[test]
fn lpos_pages_chunked_lists_in_both_directions() {
  let (queue, ..) = setup();
  let mut item_li = vec![v("x"); 1_000];
  for index in [0_usize, 257, 513, 999] {
    item_li[index] = v("a");
  }
  block_on(queue.rpush(b"lp", &item_li)).unwrap();
  assert_eq!(
    block_on(queue.lpos(b"lp", b"a", 1, Some(0), 0)).unwrap(),
    vec![0, 257, 513, 999]
  );
  assert_eq!(
    block_on(queue.lpos(b"lp", b"a", -1, None, 0)).unwrap(),
    vec![999]
  );
  assert_eq!(
    block_on(queue.lpos(b"lp", b"a", -2, None, 0)).unwrap(),
    vec![513]
  );
  assert_eq!(
    block_on(queue.lpos(b"lp", b"a", -1, Some(2), 500)).unwrap(),
    vec![999, 513]
  );
  assert_eq!(
    block_on(queue.lpos(b"lp", b"a", 1, Some(0), 257)).unwrap(),
    vec![0]
  );
  assert_eq!(
    block_on(queue.lpos(b"lp", b"a", 1, Some(0), 258)).unwrap(),
    vec![0, 257]
  );
}

#[test]
fn lpos_reads_chunked_storage_by_page() {
  let (queue, ..) = setup_with(QueueCfg {
    // Keep the list in chunked storage instead of promoting it to AutoID.
    autoid_promote_append_cnt: u64::MAX,
    ..QueueCfg::default()
  });
  let mut item_li = vec![v("x"); 1_000];
  item_li[700] = v("a");
  item_li[999] = v("a");
  block_on(queue.rpush(b"chunk", &item_li)).unwrap();
  assert_eq!(
    block_on(queue.lpos(b"chunk", b"a", 1, Some(0), 0)).unwrap(),
    vec![700, 999]
  );
  assert_eq!(
    block_on(queue.lpos(b"chunk", b"a", -1, Some(0), 0)).unwrap(),
    vec![999, 700]
  );
}

#[test]
fn lmpop_linsert_and_lrem() {
  let (queue, ..) = setup();
  block_on(queue.rpush(b"a", &[v("1"), v("2")])).unwrap();
  let pop = block_on(queue.lmpop(&[b"missing".to_vec(), b"a".to_vec()], true, 2))
    .unwrap()
    .unwrap();
  assert_eq!(pop.key, b"a".to_vec());
  assert_eq!(pop.item_li, vec![v("1"), v("2")]);
  assert!(
    block_on(queue.lmpop(&[b"a".to_vec()], true, 1))
      .unwrap()
      .is_none()
  );

  block_on(queue.rpush(b"l", &[v("a"), v("c")])).unwrap();
  assert_eq!(block_on(queue.linsert(b"l", true, b"c", b"b")).unwrap(), 3);
  assert_eq!(block_on(queue.linsert(b"l", false, b"c", b"d")).unwrap(), 4);
  assert_eq!(block_on(queue.linsert(b"l", true, b"z", b"x")).unwrap(), -1);
  assert_eq!(block_on(queue.linsert(b"no", true, b"a", b"x")).unwrap(), 0);
  assert_eq!(
    block_on(queue.lrange(b"l", 0, -1)).unwrap(),
    vec![v("a"), v("b"), v("c"), v("d")]
  );

  block_on(queue.rpush(b"r", &[v("x"), v("x"), v("y"), v("x"), v("x")])).unwrap();
  assert_eq!(block_on(queue.lrem(b"r", 2, b"x")).unwrap(), 2);
  assert_eq!(
    block_on(queue.lrange(b"r", 0, -1)).unwrap(),
    vec![v("y"), v("x"), v("x")]
  );
  assert_eq!(block_on(queue.lrem(b"r", -1, b"x")).unwrap(), 1);
  assert_eq!(
    block_on(queue.lrange(b"r", 0, -1)).unwrap(),
    vec![v("y"), v("x")]
  );
  assert_eq!(block_on(queue.lrem(b"r", 0, b"x")).unwrap(), 1);
  assert_eq!(block_on(queue.lrange(b"r", 0, -1)).unwrap(), vec![v("y")]);
}

#[test]
fn wrong_type_and_ttl_are_enforced() {
  let (queue, cluster, keyspace) = setup();
  seed_meta(
    &cluster,
    &keyspace,
    b"hash",
    &ValkeyMeta::new(ValkeyType::Hash, cluster.tso_one()),
  );
  assert!(matches!(
    block_on(queue.rpush(b"hash", &[v("a")])),
    Err(Error::WrongType)
  ));
  let mut expired = ValkeyMeta::new(ValkeyType::List, cluster.tso_one());
  expired.expire_at_ms = now_ms().saturating_sub(1);
  seed_meta(&cluster, &keyspace, b"stale", &expired);
  assert_eq!(block_on(queue.llen(b"stale")).unwrap(), 0);
  assert!(physical(&cluster, &keyspace, b"stale").is_none());
  set_now(now_ms().saturating_add(10));
}

#[test]
fn del_enqueues_one_version_gc_task() {
  let (queue, cluster, keyspace) = setup();
  let item_li: Vec<Vec<u8>> = (0..100).map(|idx| format!("v{idx}").into_bytes()).collect();
  block_on(queue.rpush(b"l", &item_li)).unwrap();
  let meta_key_physical = keyspace.pack(&meta_key(org(), phys(), b"l"));
  let raw = cluster
    .get_value(&meta_key_physical, cluster.tso_one())
    .unwrap();
  let meta = decode_meta(&raw).unwrap();

  assert_eq!(block_on(queue.del(&[b"l".to_vec()])).unwrap(), 1);
  assert!(
    cluster
      .get_value(&meta_key_physical, cluster.tso_one())
      .is_none()
  );
  // The queue key is time-ordered, so the task is found by scanning the
  // org/database queue and matched by its discarded version.
  let queue_prefix = keyspace.pack(&gc_queue_prefix(org(), phys()));
  let queue_end = keyspace.pack(&gc_queue_end(org(), phys()));
  let (_, value) = cluster
    .scan_range(&queue_prefix, &queue_end, cluster.tso_one(), 8)
    .pop()
    .unwrap();
  let task = GcTask::decode(&value).unwrap();
  // The ordered key must agree with the complete task carried by the value.
  assert_eq!(
    task.key().unwrap(),
    GcTask::new(org(), phys(), meta.version, task.enqueued_ts.get())
      .key()
      .unwrap()
  );
  assert_eq!(task.org_id.get(), org().get());
  assert_eq!(task.db_id.get(), db().get());
  assert_eq!(task.version.get(), meta.version);
  // The enqueue stamp is the complete commit TSO allocated while the discard
  // ran, not its truncated millisecond part, so the lease window compares
  // exactly.
  let now = cluster.tso_one();
  assert!(task.enqueued_ts.get() <= now);
  assert!(task.enqueued_ts.get() > tso_physical_ms(now));
}

#[test]
fn bounded_item_count_and_config_validation() {
  let cfg = QueueCfg {
    max_item_cnt: 2,
    ..QueueCfg::default()
  };
  let (queue, ..) = setup_with(cfg);
  assert!(matches!(
    block_on(queue.rpush(b"l", &[v("a"), v("b"), v("c")])),
    Err(Error::BadCount)
  ));
  let bad = QueueCfg {
    chunk_item_max: 0,
    ..QueueCfg::default()
  };
  assert!(bad.validate().is_err());
}
