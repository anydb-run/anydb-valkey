//! TDD tests for `r5v14`: sharded counter fencing, slot-scoped reads,
//! all-slot retirement protection, and `delta_by_slot.is_empty()` boundaries.

use core::slice;

use anydb_kv::KvError;
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{Error, FieldExpireCond, ValkeyStore, ZAddCfg, ZItem, counter_shard_of};
use hio::spawn_local;

use super::{wide_hash_seed, wide_set_seed, wide_zset_seed};
use crate::fixture::{block_on, db, fixture, now_ms, set_now};

fn drain_all(store: &ValkeyStore<MockTiKvClient>) {
  for _ in 0..64 {
    if block_on(store.drain_gc(16)).unwrap().task_cnt == 0 {
      break;
    }
  }
}

fn distinct_slot_pair() -> (Vec<u8>, u8, Vec<u8>, u8) {
  let first = b"alpha_slot_0".to_vec();
  let slot_a = counter_shard_of(&first);
  for idx in 0..1_000_u32 {
    let candidate = format!("beta_slot_{idx}").into_bytes();
    let slot_b = counter_shard_of(&candidate);
    if slot_b != slot_a {
      return (first, slot_a, candidate, slot_b);
    }
  }
  unreachable!("64 shards must produce two distinct slots")
}

#[test]
fn pure_add_reads_only_touched_counter_slots_and_avoids_meta_lock() {
  let fx = fixture();
  let (store, client) = fx.tracing_store();
  let (m1, slot_a, m2, slot_b) = distinct_slot_pair();
  let mut m3 = b"gamma_extra".to_vec();
  while counter_shard_of(&m3) == slot_a || counter_shard_of(&m3) == slot_b {
    m3.push(b'x');
  }

  // Set: promote and verify single-slot and two-slot additions.
  block_on(store.sadd(b"s", &wide_set_seed(65))).unwrap();
  let s_ver = fx.meta(b"s").unwrap().version;
  fx.force_promote(b"s", &[(0, 65)]);
  client.reset_trace();
  assert_eq!(block_on(store.sadd(b"s", slice::from_ref(&m1))).unwrap(), 1);
  assert_eq!(client.counter_read_cnt(s_ver), 1);
  assert!(!client.has_meta_prewrite(b"s"));
  client.reset_trace();
  assert_eq!(
    block_on(store.sadd(b"s", &[m2.clone(), m3.clone()])).unwrap(),
    2
  );
  assert_eq!(client.counter_read_cnt(s_ver), 2);
  assert!(!client.has_meta_prewrite(b"s"));
  assert_eq!(block_on(store.scard(b"s")).unwrap(), 68);

  // Hash: promote and verify single-slot addition avoids 64-slot read and meta write.
  block_on(store.hset(b"h", &wide_hash_seed(65))).unwrap();
  let h_ver = fx.meta(b"h").unwrap().version;
  fx.force_promote(b"h", &[(0, 65)]);
  client.reset_trace();
  assert_eq!(
    block_on(store.hset(b"h", &[(m1.clone(), b"v1".to_vec())])).unwrap(),
    1
  );
  assert_eq!(client.counter_read_cnt(h_ver), 1);
  assert!(!client.has_meta_prewrite(b"h"));
  assert_eq!(block_on(store.hlen(b"h")).unwrap(), 66);

  // ZSet: promote and verify single-slot addition avoids 64-slot read and meta write.
  block_on(store.zadd(b"z", &wide_zset_seed(65), ZAddCfg::default())).unwrap();
  let z_ver = fx.meta(b"z").unwrap().version;
  fx.force_promote(b"z", &[(0, 65)]);
  client.reset_trace();
  let outcome =
    block_on(store.zadd(b"z", &[ZItem::new(1.0, m1.clone())], ZAddCfg::default())).unwrap();
  assert_eq!(outcome.added, 1);
  assert_eq!(client.counter_read_cnt(z_ver), 1);
  assert!(!client.has_meta_prewrite(b"z"));
  assert_eq!(block_on(store.zcard(b"z")).unwrap(), 66);
}

#[test]
fn concurrent_adds_on_distinct_shards_do_not_conflict_even_in_two_pc() {
  let fx = fixture();
  fx.cluster.set_one_pc(false);
  let (m1, slot_a, m2, slot_b) = distinct_slot_pair();
  assert_ne!(slot_a, slot_b);

  // Set
  let (node_a, client_a) = fx.tracing_store();
  let node_b = &fx.store;
  block_on(node_b.sadd(b"s", &wide_set_seed(65))).unwrap();
  fx.force_promote(b"s", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let m1_copy = m1.clone();
    let fut_a = spawn_local(async move { node_a.sadd(b"s", slice::from_ref(&m1_copy)).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.sadd(b"s", slice::from_ref(&m2)).await.unwrap(), 1);
    client_a.release_prewrite();
    assert_eq!(fut_a.await.unwrap().unwrap(), 1);
  });
  assert_eq!(block_on(node_b.scard(b"s")).unwrap(), 67);

  // Hash
  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.hset(b"h", &wide_hash_seed(65))).unwrap();
  fx.force_promote(b"h", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let m1_copy = m1.clone();
    let fut_a = spawn_local(async move { node_a.hset(b"h", &[(m1_copy, b"v1".to_vec())]).await });
    client_a.wait_until_paused().await;
    assert_eq!(
      node_b
        .hset(b"h", &[(m2.clone(), b"v2".to_vec())])
        .await
        .unwrap(),
      1
    );
    client_a.release_prewrite();
    assert_eq!(fut_a.await.unwrap().unwrap(), 1);
  });
  assert_eq!(block_on(node_b.hlen(b"h")).unwrap(), 67);

  // ZSet
  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.zadd(b"z", &wide_zset_seed(65), ZAddCfg::default())).unwrap();
  fx.force_promote(b"z", &[(0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let m1_copy = m1.clone();
    let fut_a = spawn_local(async move {
      node_a
        .zadd(b"z", &[ZItem::new(1.0, m1_copy)], ZAddCfg::default())
        .await
    });
    client_a.wait_until_paused().await;
    assert_eq!(
      node_b
        .zadd(b"z", &[ZItem::new(2.0, m2.clone())], ZAddCfg::default())
        .await
        .unwrap()
        .added,
      1
    );
    client_a.release_prewrite();
    assert_eq!(fut_a.await.unwrap().unwrap().added, 1);
  });
  assert_eq!(block_on(node_b.zcard(b"z")).unwrap(), 67);
}

#[test]
fn concurrent_last_two_deletes_at_same_snapshot_drop_container_cleanly() {
  let fx = fixture();
  let (m1, _, m2, _) = distinct_slot_pair();
  let mut pad1 = m1.clone();
  pad1.resize(5_000, b'a');
  let mut pad2 = m2.clone();
  pad2.resize(5_000, b'b');
  let slot_a = counter_shard_of(&pad1);
  let slot_b = counter_shard_of(&pad2);
  assert_ne!(slot_a, slot_b);

  // Case 1: Set with two slots each holding 1 member, two nodes at same snapshot.
  let (node_a, client_a) = fx.tracing_store();
  let node_b = &fx.store;
  block_on(node_b.sadd(b"s1", &[pad1.clone(), pad2.clone()])).unwrap();
  fx.force_promote(b"s1", &[(slot_a, 1), (slot_b, 1)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let p1 = pad1.clone();
    let fut_a = spawn_local(async move { node_a.srem(b"s1", &[p1]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.srem(b"s1", slice::from_ref(&pad2)).await.unwrap(), 1);
    client_a.release_prewrite();
    let err = fut_a.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Kv(KvError::Conflict)));
  });
  // Retry on node_a deletes the final member and drops the container.
  assert_eq!(
    block_on(node_b.srem(b"s1", slice::from_ref(&pad1))).unwrap(),
    1
  );
  assert_eq!(block_on(node_b.exists(&[b"s1".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(node_b.type_of(b"s1")).unwrap(), None);
  assert_eq!(block_on(node_b.scard(b"s1")).unwrap(), 0);
  assert_eq!(block_on(node_b.ttl(b"s1")).unwrap(), -2);
  assert!(fx.meta(b"s1").is_none());

  // Case 2: Promoted base seeded in slot 0 (count=2) while pad1/pad2 live in non-zero slots.
  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.sadd(b"s2", &[pad1.clone(), pad2.clone()])).unwrap();
  fx.force_promote(b"s2", &[(0, 2)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let p1 = pad1.clone();
    let fut_a = spawn_local(async move { node_a.srem(b"s2", &[p1]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.srem(b"s2", slice::from_ref(&pad2)).await.unwrap(), 1);
    client_a.release_prewrite();
    let err = fut_a.await.unwrap().unwrap_err();
    assert!(matches!(err, Error::Kv(KvError::Conflict)));
  });
  assert_eq!(
    block_on(node_b.srem(b"s2", slice::from_ref(&pad1))).unwrap(),
    1
  );
  assert_eq!(block_on(node_b.exists(&[b"s2".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(node_b.type_of(b"s2")).unwrap(), None);
  assert_eq!(block_on(node_b.scard(b"s2")).unwrap(), 0);
  assert_eq!(block_on(node_b.ttl(b"s2")).unwrap(), -2);
  assert!(fx.meta(b"s2").is_none());

  // Case 3: Hash & ZSet last-two-deletes + GC drain + rebuild + CDC commit check.
  block_on(node_b.del(&[b"s1".to_vec()])).unwrap();

  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.hset(
    b"h1",
    &[
      (pad1.clone(), b"v1".to_vec()),
      (pad2.clone(), b"v2".to_vec()),
    ],
  ))
  .unwrap();
  let h_ver = fx.meta(b"h1").unwrap().version;
  fx.force_promote(b"h1", &[(slot_a, 1), (slot_b, 1)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let p1 = pad1.clone();
    let fut_a = spawn_local(async move { node_a.hdel(b"h1", &[p1]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.hdel(b"h1", slice::from_ref(&pad2)).await.unwrap(), 1);
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert_eq!(
    block_on(node_b.hdel(b"h1", slice::from_ref(&pad1))).unwrap(),
    1
  );
  assert_eq!(block_on(node_b.exists(&[b"h1".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(node_b.hlen(b"h1")).unwrap(), 0);
  assert_eq!(block_on(node_b.ttl(b"h1")).unwrap(), -2);
  drain_all(node_b);
  assert_eq!(fx.version_row_cnt(h_ver), 0);

  let (node_a, client_a) = fx.tracing_store();
  block_on(node_b.zadd(
    b"z1",
    &[ZItem::new(1.0, pad1.clone()), ZItem::new(2.0, pad2.clone())],
    ZAddCfg::default(),
  ))
  .unwrap();
  let z_ver = fx.meta(b"z1").unwrap().version;
  fx.force_promote(b"z1", &[(slot_a, 1), (slot_b, 1)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let p1 = pad1.clone();
    let fut_a = spawn_local(async move { node_a.zrem(b"z1", &[p1]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.zrem(b"z1", slice::from_ref(&pad2)).await.unwrap(), 1);
    client_a.release_prewrite();
    assert!(matches!(
      fut_a.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  assert_eq!(
    block_on(node_b.zrem(b"z1", slice::from_ref(&pad1))).unwrap(),
    1
  );
  assert_eq!(block_on(node_b.exists(&[b"z1".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(node_b.zcard(b"z1")).unwrap(), 0);
  assert_eq!(block_on(node_b.ttl(b"z1")).unwrap(), -2);
  drain_all(node_b);
  assert_eq!(fx.version_row_cnt(z_ver), 0);
  // Recreating after drop works cleanly.
  assert_eq!(
    block_on(node_b.zadd(
      b"z1",
      &[ZItem::new(3.0, b"rebuilt".to_vec())],
      ZAddCfg::default()
    ))
    .unwrap()
    .added,
    1
  );
  assert_eq!(block_on(node_b.zcard(b"z1")).unwrap(), 1);
}

#[test]
fn non_zero_crossing_concurrent_deletes_and_delta_empty_boundary() {
  let fx = fixture();
  fx.seed_db_map(db().get());
  let (m1, slot_a, m2, slot_b) = distinct_slot_pair();
  let (node_a, client_a) = fx.tracing_store();
  let node_b = &fx.store;

  // Non-zero-crossing deletes in distinct slots do not conflict.
  let mut seed_li = wide_set_seed(65);
  let mut m1_b = m1.clone();
  while counter_shard_of(&m1_b) != slot_a || m1_b == m1 {
    m1_b.push(b'a');
  }
  let mut m2_b = m2.clone();
  while counter_shard_of(&m2_b) != slot_b || m2_b == m2 {
    m2_b.push(b'b');
  }
  seed_li.extend([m1.clone(), m1_b.clone(), m2.clone(), m2_b.clone()]);
  block_on(node_b.sadd(b"sc", &seed_li)).unwrap();
  fx.force_promote(b"sc", &[(slot_a, 2), (slot_b, 2), (0, 65)]);
  block_on(async {
    client_a.pause_next_prewrite();
    let m1_copy = m1.clone();
    let fut_a = spawn_local(async move { node_a.srem(b"sc", &[m1_copy]).await });
    client_a.wait_until_paused().await;
    assert_eq!(node_b.srem(b"sc", slice::from_ref(&m2)).await.unwrap(), 1);
    client_a.release_prewrite();
    assert_eq!(fut_a.await.unwrap().unwrap(), 1);
  });
  assert_eq!(block_on(node_b.scard(b"sc")).unwrap(), 67);

  // `delta_by_slot.is_empty()` boundary on Hash/ZSet: pure overwrite reads 0 counter
  // shards, writes `meta_key`, and conflicts with `DEL`; no-ops stage zero prewrites.
  let (store, client) = fx.tracing_store();
  block_on(store.hset(b"he", &wide_hash_seed(65))).unwrap();
  let he_ver = fx.meta(b"he").unwrap().version;
  fx.force_promote(b"he", &[(0, 65)]);
  client.reset_trace();
  let prewrites_before = fx.cluster.prewrite_call_cnt();
  assert_eq!(block_on(store.hset(b"he", &[])).unwrap(), 0);
  assert_eq!(
    block_on(store.hdel(b"he", &[b"missing".to_vec()])).unwrap(),
    0
  );
  assert_eq!(
    block_on(store.sadd(b"sc", slice::from_ref(&m1_b))).unwrap(),
    0
  );
  assert_eq!(
    block_on(store.srem(b"sc", slice::from_ref(&m1))).unwrap(),
    0
  );
  assert_eq!(fx.cluster.prewrite_call_cnt(), prewrites_before);

  client.reset_trace();
  assert_eq!(
    block_on(store.hset(b"he", &[(b"h0000".to_vec(), b"new".to_vec())])).unwrap(),
    0
  );
  assert_eq!(client.counter_read_cnt(he_ver), 0);
  assert!(client.has_meta_prewrite(b"he"));

  // Transitioning a sharded Hash from persistent to field-TTL initializes `persist_cnt`
  // from all 64 shards and fences concurrent additions.
  assert_eq!(
    block_on(store.hpexpire(b"he", &[b"h0000".to_vec()], 5_000, FieldExpireCond::Always)).unwrap(),
    vec![1]
  );
  set_now(now_ms() + 6_000);
  assert_eq!(block_on(store.hlen(b"he")).unwrap(), 64);

  let mut staged = Vec::new();
  store.share_meta(b"he", &mut staged);
  assert_eq!(staged.len(), 1);
}
