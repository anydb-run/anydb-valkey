use anydb_kv::KvError;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{Error, QueueCfg, ValkeyQueue};
use anydb_valkey_store::{ValkeyKeyspace, meta_key};

use super::support::{block_on, db, now_ms, optimistic_txn, org, phys};

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  cluster: MockCluster,
}

fn setup() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(client, keyspace, org(), db(), QueueCfg::default())
    .unwrap()
    .with_clock(now_ms);
  Fixture { queue, cluster }
}

#[test]
fn same_chunk_rotation_conflicts_with_an_in_flight_del() {
  let fixture = setup();
  let queue = &fixture.queue;
  // Three large items keep the list chunked in one physical chunk, so `LMOVE`
  // rotates the chunk in place instead of rewriting the metadata row.
  let item_li = (*b"abc").map(|byte| vec![byte; 30_000]);
  block_on(queue.rpush(b"l", &item_li)).unwrap();
  assert_eq!(
    block_on(queue.lrange(b"l", 0, -1)).unwrap(),
    item_li.to_vec()
  );

  let meta = meta_key(org(), phys(), b"l");
  let mut del_txn = optimistic_txn(&fixture.cluster);
  del_txn.ensure_primary(&meta);
  block_on(del_txn.lock(&[meta], true)).unwrap();

  assert!(matches!(
    block_on(queue.lmove(b"l", b"l", true, false)),
    Err(Error::Kv(KvError::Conflict))
  ));

  block_on(del_txn.rollback()).unwrap();
  assert_eq!(
    block_on(queue.lmove(b"l", b"l", true, false)).unwrap(),
    Some(item_li[0].clone())
  );
  assert_eq!(
    block_on(queue.lrange(b"l", 0, -1)).unwrap(),
    vec![item_li[1].clone(), item_li[2].clone(), item_li[0].clone()]
  );
}
