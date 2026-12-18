use std::time::Duration;

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::Error;
use anydb_valkey_store::{
  ValkeyKeyspace, ValkeyMeta, ValkeyStore, ZAddCfg, ZItem, decode_meta, meta_key,
};

use super::support::{block_on, db, join2, now_ms, org, phys, setup, v};

fn pair(score: f64, member: &str) -> (f64, Vec<u8>) {
  (score, v(member))
}

fn item(score: f64, member: &str) -> ZItem {
  ZItem::new(score, v(member))
}

fn store_for(cluster: &MockCluster, keyspace: &ValkeyKeyspace) -> ValkeyStore<MockTiKvClient> {
  let codec = cluster.codec("anydb").unwrap();
  let client = MockTiKvClient::new(cluster.clone(), codec);
  ValkeyStore::new(client, keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms)
}

fn meta_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> ValkeyMeta {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  decode_meta(&raw).unwrap()
}

#[test]
fn non_zset_keys_report_wrong_type() {
  let (queue, ..) = setup();
  block_on(queue.rpush(b"l", &[v("a")])).unwrap();
  assert!(matches!(
    block_on(queue.zadd(b"l", &[pair(1.0, "a")])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.zpopmin(b"l", 1)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.bzpopmin(&[b"l".to_vec()], Some(Duration::from_millis(1)))),
    Err(Error::WrongType)
  ));
}

#[test]
fn zadd_and_inline_pop_order() {
  let (queue, ..) = setup();
  assert_eq!(
    block_on(queue.zadd(b"z", &[pair(1.0, "a"), pair(2.0, "b"), pair(1.0, "c")])).unwrap(),
    3
  );
  assert_eq!(block_on(queue.zadd(b"z", &[pair(3.0, "a")])).unwrap(), 0);
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 3);
  assert_eq!(
    block_on(queue.zpopmin(b"z", 2)).unwrap(),
    vec![pair(1.0, "c"), pair(2.0, "b")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 1)).unwrap(),
    vec![pair(3.0, "a")]
  );
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 0);
}

#[test]
fn large_sorted_set_promotes_to_external_rows() {
  let (queue, cluster, keyspace) = setup();
  let pair_li: Vec<(f64, Vec<u8>)> = (0..100)
    .map(|idx| (f64::from(idx), v(&format!("m{idx}"))))
    .collect();
  assert_eq!(block_on(queue.zadd(b"z", &pair_li)).unwrap(), 100);
  let physical = keyspace.pack(&meta_key(org(), phys(), b"z"));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  let meta = decode_meta(&raw).unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  let low = block_on(queue.zpopmin(b"z", 3)).unwrap();
  assert_eq!(low, vec![pair(0.0, "m0"), pair(1.0, "m1"), pair(2.0, "m2")]);
  let high = block_on(queue.zpopmax(b"z", 3)).unwrap();
  assert_eq!(
    high,
    vec![pair(99.0, "m99"), pair(98.0, "m98"), pair(97.0, "m97")]
  );
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 94);
}

#[test]
fn external_ties_follow_member_order() {
  let (queue, ..) = setup();
  let pair_li: Vec<(f64, Vec<u8>)> = (0..100)
    .map(|idx| (0.0, v(&format!("m{idx:03}"))))
    .collect();
  block_on(queue.zadd(b"z", &pair_li)).unwrap();
  assert_eq!(
    block_on(queue.zpopmin(b"z", 3)).unwrap(),
    vec![pair(0.0, "m000"), pair(0.0, "m001"), pair(0.0, "m002")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 3)).unwrap(),
    vec![pair(0.0, "m099"), pair(0.0, "m098"), pair(0.0, "m097")]
  );
}

#[test]
fn negative_scores_sort_before_positive_ones() {
  let (queue, ..) = setup();
  block_on(queue.zadd(
    b"z",
    &[pair(1.0, "pos"), pair(-2.5, "neg"), pair(0.0, "zero")],
  ))
  .unwrap();
  assert_eq!(
    block_on(queue.zpopmin(b"z", 1)).unwrap(),
    vec![pair(-2.5, "neg")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 1)).unwrap(),
    vec![pair(1.0, "pos")]
  );
}

#[test]
fn bzpopmin_wakes_on_zadd() {
  let (queue, ..) = setup();
  let key_li = [b"z".to_vec()];
  let consumer = queue.bzpopmin(&key_li, None);
  let producer = async {
    hio::yield_now().await;
    queue.zadd(b"z", &[pair(2.0, "b")]).await.unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  let pop = pop.unwrap().unwrap();
  assert_eq!(pop.key, b"z".to_vec());
  assert_eq!(pop.pair_li, vec![pair(2.0, "b")]);
}

#[test]
fn bzpopmax_wakes_with_the_highest_score() {
  let (queue, ..) = setup();
  let key_li = [b"z".to_vec()];
  let consumer = queue.bzpopmax(&key_li, None);
  let producer = async {
    hio::yield_now().await;
    queue
      .zadd(b"z", &[pair(1.0, "low"), pair(4.0, "high")])
      .await
      .unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  let pop = pop.unwrap().unwrap();
  assert_eq!(pop.pair_li, vec![pair(4.0, "high")]);
}

#[test]
fn bzmpop_waits_and_expires() {
  let (queue, ..) = setup();
  let key_li = [b"a".to_vec(), b"b".to_vec()];
  let consumer = queue.bzmpop(&key_li, false, 1, None);
  let producer = async {
    hio::yield_now().await;
    queue
      .zadd(b"b", &[pair(1.0, "low"), pair(5.0, "high")])
      .await
      .unwrap();
  };
  let (pop, ()) = join2(consumer, producer);
  let pop = pop.unwrap().unwrap();
  assert_eq!(pop.key, b"b".to_vec());
  assert_eq!(pop.pair_li, vec![pair(5.0, "high")]);

  let timeout =
    block_on(queue.bzpopmax(&[b"empty".to_vec()], Some(Duration::from_millis(5)))).unwrap();
  assert!(timeout.is_none());
}

#[test]
fn inline_store_rows_pop_through_the_queue() {
  let (queue, cluster, keyspace) = setup();
  let store = store_for(&cluster, &keyspace);
  let item_li = [item(1.0, "a"), item(2.0, "b"), item(3.0, "c")];
  assert_eq!(
    block_on(store.zadd(b"z", &item_li, ZAddCfg::default()))
      .unwrap()
      .added,
    3
  );
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 3);
  assert_eq!(
    block_on(queue.zpopmin(b"z", 1)).unwrap(),
    vec![pair(1.0, "a")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 1)).unwrap(),
    vec![pair(3.0, "c")]
  );
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 1);
  assert_eq!(block_on(store.zscore(b"z", b"b")).unwrap(), Some(2.0));
  assert_eq!(
    block_on(store.zrank(b"z", b"b"))
      .unwrap()
      .map(|rank| rank.rank),
    Some(0)
  );
}

#[test]
fn external_store_rows_pop_through_the_queue() {
  let (queue, cluster, keyspace) = setup();
  let store = store_for(&cluster, &keyspace);
  let item_li: Vec<ZItem> = (0..100)
    .map(|idx| item(f64::from(idx), &format!("m{idx}")))
    .collect();
  block_on(store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(meta_of(&cluster, &keyspace, b"z").encoding_tag(), 1);

  assert_eq!(
    block_on(queue.zpopmin(b"z", 2)).unwrap(),
    vec![pair(0.0, "m0"), pair(1.0, "m1")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 2)).unwrap(),
    vec![pair(99.0, "m99"), pair(98.0, "m98")]
  );
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 96);
  assert_eq!(block_on(store.zscore(b"z", b"m50")).unwrap(), Some(50.0));
  assert_eq!(
    block_on(store.zrank(b"z", b"m50"))
      .unwrap()
      .map(|rank| rank.rank),
    Some(48)
  );
}

#[test]
fn bct_store_rows_pop_through_the_queue() {
  let (queue, cluster, keyspace) = setup();
  let store = store_for(&cluster, &keyspace);
  let item_li: Vec<ZItem> = (0..8_200)
    .map(|idx| item(f64::from(idx), &format!("m{idx:05}")))
    .collect();
  block_on(store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert!(block_on(store.zrank(b"z", b"m04000")).unwrap().is_some());
  assert!(meta_of(&cluster, &keyspace, b"z").bct_enabled());

  assert_eq!(
    block_on(queue.zpopmin(b"z", 1)).unwrap(),
    vec![pair(0.0, "m00000")]
  );
  assert_eq!(
    block_on(queue.zpopmax(b"z", 1)).unwrap(),
    vec![pair(8199.0, "m08199")]
  );
  assert_eq!(block_on(queue.zcard(b"z")).unwrap(), 8_198);
  assert_eq!(
    block_on(store.zscore(b"z", b"m04000")).unwrap(),
    Some(4000.0)
  );
  assert_eq!(
    block_on(store.zrank(b"z", b"m04000"))
      .unwrap()
      .map(|rank| rank.rank),
    Some(3_999)
  );
}

#[test]
fn negative_zero_is_normalized_across_store_and_queue() {
  let (queue, cluster, keyspace) = setup();
  let store = store_for(&cluster, &keyspace);
  block_on(store.zadd(b"z", &[item(-0.0, "z")], ZAddCfg::default())).unwrap();
  let score = block_on(store.zscore(b"z", b"z")).unwrap().unwrap();
  assert_eq!(score.to_bits(), 0.0_f64.to_bits());
  let popped = block_on(queue.zpopmin(b"z", 1)).unwrap();
  assert_eq!(popped, vec![pair(0.0, "z")]);
  assert!(popped[0].0.is_sign_positive());
}

#[test]
fn blocking_pops_read_store_rows() {
  let (queue, cluster, keyspace) = setup();
  let store = store_for(&cluster, &keyspace);
  block_on(store.zadd(
    b"z",
    &[item(1.0, "low"), item(5.0, "high")],
    ZAddCfg::default(),
  ))
  .unwrap();
  let key_li = [b"z".to_vec()];
  let pop = block_on(queue.bzpopmin(&key_li, Some(Duration::from_millis(50))))
    .unwrap()
    .unwrap();
  assert_eq!(pop.pair_li, vec![pair(1.0, "low")]);
  let pop = block_on(queue.bzmpop(&key_li, false, 1, Some(Duration::from_millis(50))))
    .unwrap()
    .unwrap();
  assert_eq!(pop.pair_li, vec![pair(5.0, "high")]);
  assert_eq!(block_on(store.zcard(b"z")).unwrap(), 0);
}
