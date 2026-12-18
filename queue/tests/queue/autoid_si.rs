use anydb_base::TimeoutBudget;
use anydb_kv::{KvError, MutationEntry, TiKvTxn, TxnCfg, TxnMode};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_valkey_queue::{Error, QueueCfg, ValkeyQueue};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, ValkeyType, decode_meta, meta_key, sub_key};

use super::support::{block_on, db, item, now_ms, optimistic_txn, org, phys, v};

struct Fixture {
  queue: ValkeyQueue<MockTiKvClient>,
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

fn setup() -> Fixture {
  let cfg = QueueCfg {
    autoid_promote_append_cnt: 2,
    ..QueueCfg::default()
  };
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(client, keyspace.clone(), org(), db(), cfg)
    .unwrap()
    .with_clock(now_ms);
  Fixture {
    queue,
    cluster,
    keyspace,
  }
}

/// Promotes `key` to AutoID mode and returns its metadata version.
fn promote(fixture: &Fixture, key: &[u8]) -> u64 {
  let item_li: Vec<Vec<u8>> = (0..70).map(item).collect();
  block_on(fixture.queue.rpush(key, &item_li)).unwrap();
  block_on(fixture.queue.rpush(key, &item_li)).unwrap();
  let physical = fixture.keyspace.pack(&meta_key(org(), phys(), key));
  let raw = fixture
    .cluster
    .get_value(&physical, fixture.cluster.tso_one())
    .unwrap();
  let meta = decode_meta(&raw).unwrap();
  assert_eq!(meta.kind, ValkeyType::List);
  assert_eq!(meta.encoding_tag(), 2);
  meta.version
}

fn push_mutation_li(version: u64) -> Vec<MutationEntry> {
  let meta = meta_key(org(), phys(), b"q");
  let data = sub_key(org(), phys(), version, SubTag::Data, b"si-push");
  vec![
    MutationEntry::shared_lock(&meta),
    MutationEntry::put(&data, b"pushed"),
  ]
}

#[test]
fn emptying_pop_conflicts_with_an_in_flight_push() {
  let fixture = setup();
  let version = promote(&fixture, b"q");

  let mut push_txn = optimistic_txn(&fixture.cluster);
  let push_li = push_mutation_li(version);
  push_txn
    .record_mutation_li(push_li.clone(), &push_li[1].key)
    .unwrap();

  // The pop empties the queue while the push is still in flight.
  let emptied = block_on(fixture.queue.lpop(b"q", 1_000)).unwrap();
  assert_eq!(emptied.len(), 140);
  assert!(block_on(fixture.queue.llen(b"q")).unwrap() == 0);

  // The push shared-locks the metadata row, so the emptying delete made its
  // prewrite conflict instead of letting it commit into a dropped version.
  assert!(matches!(
    block_on(push_txn.commit()),
    Err(KvError::Conflict)
  ));

  // A retry sees the committed empty state and writes a fresh version, so the
  // pushed element is never silently dropped.
  assert_eq!(
    block_on(fixture.queue.rpush(b"q", &[v("retry")])).unwrap(),
    1
  );
  assert_eq!(
    block_on(fixture.queue.lrange(b"q", 0, -1)).unwrap(),
    vec![v("retry")]
  );
}

fn hold_meta_lock(fixture: &Fixture) -> TiKvTxn<MockTiKvClient> {
  let codec = fixture.cluster.codec("anydb").unwrap();
  let guard_key = meta_key(org(), phys(), b"q");
  let mut guard = block_on(begin_mock(
    fixture.cluster.clone(),
    codec,
    TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::new()
    },
    TimeoutBudget::empty(),
  ))
  .unwrap();
  guard.ensure_primary(&guard_key);
  block_on(guard.lock(&[guard_key], false)).unwrap();
  guard
}

#[test]
fn partial_pop_runs_without_exclusive_meta_lock_while_emptying_pop_conflicts() {
  let fixture = setup();
  promote(&fixture, b"q");

  // Non-emptying partial pops use lock-free sharded counters without locking
  // `meta_key`, whereas an emptying pop deletes `meta_key` and conflicts.
  let guard = hold_meta_lock(&fixture);
  let outcome = block_on(fixture.queue.lpop(b"q", 1));
  assert_eq!(outcome.unwrap().len(), 1);
  let emptying = block_on(fixture.queue.lpop(b"q", 1_000));
  assert!(
    matches!(emptying, Err(Error::Kv(KvError::Conflict))),
    "emptying pop must conflict: {emptying:?}"
  );
  block_on(guard.rollback()).unwrap();

  assert_eq!(block_on(fixture.queue.lpop(b"q", 1)).unwrap().len(), 1);
}

#[test]
fn concurrent_push_locks_share_the_metadata_row() {
  let fixture = setup();
  let version = promote(&fixture, b"q");

  let mut first = optimistic_txn(&fixture.cluster);
  let first_li = push_mutation_li(version);
  first
    .record_mutation_li(first_li.clone(), &first_li[1].key)
    .unwrap();

  let mut second = optimistic_txn(&fixture.cluster);
  let meta = meta_key(org(), phys(), b"q");
  let data = sub_key(org(), phys(), version, SubTag::Data, b"si-push-two");
  let second_li = vec![
    MutationEntry::shared_lock(&meta),
    MutationEntry::put(&data, b"pushed"),
  ];
  second
    .record_mutation_li(second_li.clone(), &second_li[1].key)
    .unwrap();

  // Two shared holders coexist, so a concurrent append is never serialized on
  // the metadata row.
  block_on(first.commit()).unwrap();
  block_on(second.commit()).unwrap();
}
