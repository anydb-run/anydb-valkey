//! MOVE conflict-chain and inline-command regressions of the r4f1a card.

use anydb_base::{DatabaseId, TimeoutBudget};
use anydb_kv::{KvError, TiKvTxn, TxnCfg};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  DbMapEntry, Error, HASH_ENC_EXTERNAL, KeyValue, MoveCfg, NoHook, STRING_CHUNK_BYTES, SetCfg,
  TxnHook, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType, ZAddCfg, ZAggregate, ZItem,
  ZRangeBy, ZRangeCfg, db_map_encode, db_map_key, encode_meta, hash_field_key, hash_meta_empty,
  meta_key,
};

use super::fixture::{block_on, db, now_ms, org, phys};

struct Fixture {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
}

impl Fixture {
  fn new() -> Self {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").expect("keyspace codec");
    let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
    Self { cluster, keyspace }
  }

  fn client(&self) -> MockTiKvClient {
    MockTiKvClient::new(self.cluster.clone(), self.keyspace.codec().clone())
  }

  fn store(&self, db_id: DatabaseId) -> ValkeyStore<MockTiKvClient> {
    ValkeyStore::new(self.client(), self.keyspace.clone(), org(), db_id)
      .expect("store")
      .with_clock(now_ms)
  }
}

/// Stages the identity map rows of both databases, so the fenced commit of a
/// command never registers a database row and the race below isolates the
/// metadata conflict chain alone.
fn stage_db_map_rows(fx: &Fixture, db_raw_li: &[u64]) {
  block_on(async {
    let mut txn = TiKvTxn::begin(fx.client(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .expect("begin");
    for db_raw in db_raw_li {
      let key = db_map_key(org(), *db_raw);
      txn
        .put(&key, &db_map_encode(DbMapEntry::identity(*db_raw)))
        .unwrap();
    }
    txn.commit().await.expect("commit");
  });
}

/// Stages one external hash whose cardinality counter is already sharded.
///
/// A sharded counter is the exact silent-loss window of the card: a pure value
/// overwrite used to commit without any metadata trace, so a concurrent MOVE
/// could publish its stale copy and let the GC reclaim the update.
fn stage_sharded_external_hash(fx: &Fixture, key: &[u8], pair_li: &[(&str, &str)]) {
  let version = fx.cluster.tso_one();
  let mut meta = ValkeyMeta::new(ValkeyType::Hash, version);
  meta.encoding = HASH_ENC_EXTERNAL;
  meta.len_mode = 1;
  meta.exact_len = -1;
  meta.ext_header = hash_meta_empty();
  block_on(async {
    let mut txn = TiKvTxn::begin(fx.client(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .expect("begin");
    txn
      .put(&meta_key(org(), phys(), key), &encode_meta(&meta).unwrap())
      .unwrap();
    for (field, value) in pair_li {
      let mut raw = vec![0_u8; 8];
      raw.extend_from_slice(value.as_bytes());
      txn
        .put(
          &hash_field_key(org(), phys(), version, field.as_bytes()),
          &raw,
        )
        .unwrap();
    }
    txn.commit().await.expect("commit");
  });
}

/// Hook that stages a shared lock so only the publication commit uses 2PC.
struct FenceMoveHook;

impl TxnHook<MockTiKvClient> for FenceMoveHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    txn.shared_lock_key(b"move-fence")?;
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

/// Hook that performs one pure-value `HSET` inside the publication window.
struct MoveRacer<'a> {
  fx: &'a Fixture,
  key: &'a [u8],
  field: &'a str,
  value: &'a str,
}

impl TxnHook<MockTiKvClient> for MoveRacer<'_> {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    _txn: &'a mut TiKvTxn<MockTiKvClient>,
    _key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    // Runs between the row copy and the metadata publication: the overwrite
    // changes no counter slot, so its only conflict trace is the metadata row.
    let store = self.fx.store(db());
    let pair_li = vec![KeyValue::from((
      self.field.as_bytes().to_vec(),
      self.value.as_bytes().to_vec(),
    ))];
    store.hset(self.key, &pair_li).await?;
    Ok(Vec::new())
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

#[test]
fn pure_value_hset_racing_a_move_is_never_lost() {
  let fx = Fixture::new();
  stage_db_map_rows(&fx, &[db().get(), 15]);
  let src = fx.store(db());
  stage_sharded_external_hash(&fx, b"h", &[("f1", "old")]);
  let dst_db = DatabaseId::new(15);
  let racer = MoveRacer {
    fx: &fx,
    key: b"h",
    field: "f1",
    value: "new",
  };
  let cfg = MoveCfg {
    replace: true,
    src_hook: &racer,
    dst_hook: &NoHook,
  };
  // The publication conflicts with the racing overwrite and backs off; the
  // caller simply retries the whole move. A conflict-free commit is only
  // acceptable when it already carries the new value.
  let first: Result<bool, Error> = block_on(src.move_to_db_with_hook(b"h", dst_db, b"h", cfg));
  if first.is_ok() {
    let dst = fx.store(dst_db);
    let value = block_on(dst.hget(b"h", b"f1")).unwrap();
    assert_eq!(
      value,
      Some(b"new".to_vec()),
      "lost update in the move window"
    );
    return;
  }
  assert!(block_on(src.move_to_db(b"h", dst_db, b"h", true)).unwrap());
  let dst = fx.store(dst_db);
  let value = block_on(dst.hget(b"h", b"f1")).unwrap();
  assert_eq!(
    value,
    Some(b"new".to_vec()),
    "the retried move must carry the update"
  );
  assert_eq!(block_on(src.hget(b"h", b"f1")).unwrap(), None);
}

#[test]
fn streamed_move_undetermined_commit_keeps_relocated_row() {
  let fx = Fixture::new();
  stage_db_map_rows(&fx, &[db().get(), 15]);
  let src = fx.store(db());
  let dst_db = DatabaseId::new(15);
  let value = vec![b'z'; STRING_CHUNK_BYTES * 2 + 8];
  block_on(src.set(b"s", &value, SetCfg::default())).unwrap();
  fx.cluster
    .inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
  fx.cluster
    .inject_check_txn_status_error(KvError::RegionError("probe unavailable"));
  let hook = FenceMoveHook;
  let res: Result<bool, Error> = block_on(src.move_to_db_with_hook(
    b"s",
    dst_db,
    b"m",
    MoveCfg {
      replace: true,
      src_hook: &hook,
      dst_hook: &NoHook,
    },
  ));
  assert!(matches!(res, Err(Error::Kv(KvError::RegionError(_)))));
  let dst = fx.store(dst_db);
  assert_eq!(block_on(dst.get(b"m")).unwrap(), Some(value));
  let drained = block_on(dst.drain_gc(usize::MAX)).unwrap();
  assert_eq!(
    drained.task_cnt, 0,
    "an undetermined move must not reclaim relocated rows"
  );
}

#[test]
fn inline_commands_keep_repeated_member_and_field_semantics() {
  let fx = Fixture::new();
  let store = fx.store(db());
  // Repeated members inside one `ZADD` are evaluated pair by pair: `NX`
  // rejects the second occurrence of the same member.
  let outcome = block_on(store.zadd(
    b"z",
    &[
      ZItem::new(1.0, b"a".to_vec()),
      ZItem::new(2.0, b"a".to_vec()),
      ZItem::new(3.0, b"b".to_vec()),
    ],
    ZAddCfg {
      nx: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(outcome.added, 2);
  assert_eq!(block_on(store.zscore(b"z", b"a")).unwrap(), Some(1.0));
  assert_eq!(block_on(store.zcard(b"z")).unwrap(), 2);
  let incr = block_on(store.zadd(
    b"z",
    &[ZItem::new(5.0, b"a".to_vec())],
    ZAddCfg {
      incr: true,
      ..ZAddCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(incr.score, Some(6.0));
  assert_eq!(block_on(store.zscore(b"z", b"a")).unwrap(), Some(6.0));
  // Repeated fields inside one inline `HSET` overwrite in request order and
  // count once.
  let pair_li: Vec<KeyValue> = vec![
    KeyValue::from((b"f".to_vec(), b"v1".to_vec())),
    KeyValue::from((b"f".to_vec(), b"v2".to_vec())),
    KeyValue::from((b"g".to_vec(), b"w".to_vec())),
  ];
  let cnt = block_on(store.hset(b"h", &pair_li)).unwrap();
  assert_eq!(cnt, 2);
  assert_eq!(
    block_on(store.hget(b"h", b"f")).unwrap(),
    Some(b"v2".to_vec())
  );
  assert_eq!(
    block_on(store.hget(b"h", b"g")).unwrap(),
    Some(b"w".to_vec())
  );
  // `HMGET` keeps the request order for repeated requested fields.
  let got = block_on(store.hmget(b"h", &[b"g".to_vec(), b"f".to_vec(), b"g".to_vec()])).unwrap();
  assert_eq!(
    got,
    vec![
      Some(b"w".to_vec()),
      Some(b"v2".to_vec()),
      Some(b"w".to_vec())
    ]
  );
}

#[test]
fn streamed_zunionstore_keeps_union_intersection_and_diff_exact() {
  let fx = Fixture::new();
  let store = fx.store(db());
  // Both sources stay external and exceed the streaming threshold, so the
  // store pass merges member-ordered streams instead of materializing.
  let mut a_li = Vec::new();
  let mut b_li = Vec::new();
  for idx in 0..6_000_u64 {
    a_li.push(ZItem::new(idx as f64, format!("k{idx}").into_bytes()));
    if idx % 2 == 0 {
      b_li.push(ZItem::new(
        (idx as f64) * 2.0,
        format!("k{idx}").into_bytes(),
      ));
    }
  }
  block_on(store.zadd(b"a", &a_li, ZAddCfg::default())).unwrap();
  block_on(store.zadd(b"b", &b_li, ZAddCfg::default())).unwrap();
  let union =
    block_on(store.zunionstore(b"u", &[b"a".to_vec(), b"b".to_vec()], &[], ZAggregate::Sum))
      .unwrap();
  assert_eq!(union, 6_000);
  assert_eq!(block_on(store.zscore(b"u", b"k8")).unwrap(), Some(24.0));
  let inter =
    block_on(store.zinterstore(b"i", &[b"a".to_vec(), b"b".to_vec()], &[], ZAggregate::Sum))
      .unwrap();
  assert_eq!(inter, 3_000);
  assert_eq!(block_on(store.zscore(b"i", b"k8")).unwrap(), Some(24.0));
  let diff = block_on(store.zdiffstore(b"d", &[b"a".to_vec(), b"b".to_vec()])).unwrap();
  assert_eq!(diff, 3_000);
  assert_eq!(block_on(store.zscore(b"d", b"k8")).unwrap(), None);
  assert_eq!(block_on(store.zscore(b"d", b"k1")).unwrap(), Some(1.0));
  // The streamed result stays score ordered for rank and seek queries.
  let page = block_on(store.zrange(
    b"i",
    &ZRangeBy::Index { start: 0, stop: 2 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  assert_eq!(page.len(), 3);
  assert_eq!(page[0].member, b"k0".to_vec());
  assert_eq!(page[2].member, b"k4".to_vec());
  assert_eq!(page[2].score, 12.0);
}
