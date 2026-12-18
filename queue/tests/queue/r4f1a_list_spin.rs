//! AutoID spin and random-access regressions of the r4f1a card.

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::ValkeyQueue;
use anydb_valkey_store::{LIST_ENC_AUTOID, ValkeyKeyspace, ValkeyMeta, decode_meta, meta_key};

use super::support::{autoid_queue, item, org, phys, settle as block_on};

fn meta_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> ValkeyMeta {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw = cluster
    .get_value(&physical, cluster.tso_one())
    .expect("missing meta row");
  decode_meta(&raw).unwrap()
}

/// Builds one AutoID list holding `items[..n]` in order.
fn build_autoid(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], n: usize) {
  let half = n / 2;
  let first: Vec<Vec<u8>> = (0..half).map(item).collect();
  let second: Vec<Vec<u8>> = (half..n).map(item).collect();
  block_on(queue.rpush(key, &first)).unwrap();
  block_on(queue.rpush(key, &second)).unwrap();
}

#[test]
fn single_element_autoid_lmove_spin_never_drops_the_list() {
  let (queue, cluster, keyspace) = autoid_queue();
  build_autoid(&queue, b"q", 2);
  // One pop leaves the AutoID list with exactly one element.
  let popped = block_on(queue.lpop(b"q", 1)).unwrap();
  assert_eq!(popped, vec![item(0)]);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 1);
  assert_eq!(
    meta_of(&cluster, &keyspace, b"q").encoding_tag(),
    LIST_ENC_AUTOID
  );
  // The same-key rotation must keep the element and the length, never drop
  // the container and re-push onto a destroyed version.
  let got = block_on(queue.lmove(b"q", b"q", true, false)).unwrap();
  assert_eq!(got, Some(item(1)));
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 1);
  let range = block_on(queue.lrange(b"q", 0, -1)).unwrap();
  assert_eq!(range, vec![item(1)]);
  // A second rotation still rotates the single element in place.
  let got = block_on(queue.lmove(b"q", b"q", true, false)).unwrap();
  assert_eq!(got, Some(item(1)));
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 1);
}

#[test]
fn repeated_same_key_lmove_spin_keeps_data_and_llen_exact() {
  let (queue, _cluster, _keyspace) = autoid_queue();
  let n = 300;
  build_autoid(&queue, b"q", n);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), n as u64);
  // 300 left-to-right rotations turn the list into every rotation of the
  // original order. Each spin pops one chunk element and appends a fresh
  // chunk; colliding counter slots must merge into one write.
  for spin in 0..n {
    let got = block_on(queue.lmove(b"q", b"q", true, false)).unwrap();
    assert_eq!(
      got.as_deref(),
      Some(item(spin % n).as_slice()),
      "spin {spin}"
    );
    let len = block_on(queue.llen(b"q")).unwrap();
    assert_eq!(len, n as u64, "LLEN drifted after spin {spin}");
    if spin % 40 == 39 {
      // Spot-check the rotation invariant on the head elements.
      let range = block_on(queue.lrange(b"q", 0, 1)).unwrap();
      assert_eq!(range[0], item((spin + 1) % n));
    }
  }
  let range = block_on(queue.lrange(b"q", 0, -1)).unwrap();
  let expect: Vec<Vec<u8>> = (0..n).map(item).collect();
  assert_eq!(range, expect, "300 rotations restore the original order");
}

#[test]
fn autoid_random_access_reads_and_rewrites_local_chunks() {
  let (queue, _cluster, _keyspace) = autoid_queue();
  let n = 300;
  build_autoid(&queue, b"q", n);
  // `LINDEX` at both ends and in the middle.
  assert_eq!(block_on(queue.lindex(b"q", 0)).unwrap(), Some(item(0)));
  assert_eq!(block_on(queue.lindex(b"q", 150)).unwrap(), Some(item(150)));
  assert_eq!(block_on(queue.lindex(b"q", -1)).unwrap(), Some(item(299)));
  // `LRANGE` returns exactly the requested window.
  let range = block_on(queue.lrange(b"q", 100, 199)).unwrap();
  let expect: Vec<Vec<u8>> = (100..200).map(item).collect();
  assert_eq!(range, expect);
  let tail = block_on(queue.lrange(b"q", -3, -1)).unwrap();
  assert_eq!(tail, vec![item(297), item(298), item(299)]);
  // `LSET` rewrites one chunk row and keeps the length exact.
  assert!(block_on(queue.lset(b"q", 250, b"new")).unwrap());
  assert_eq!(
    block_on(queue.lindex(b"q", 250)).unwrap(),
    Some(b"new".to_vec())
  );
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), n as u64);
  assert_eq!(block_on(queue.lindex(b"q", 249)).unwrap(), Some(item(249)));
  // `LTRIM` drops whole chunks and trims the two boundary chunks.
  block_on(queue.ltrim(b"q", 100, 199)).unwrap();
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 100);
  let kept = block_on(queue.lrange(b"q", 0, -1)).unwrap();
  let expect: Vec<Vec<u8>> = (100..200).map(item).collect();
  assert_eq!(kept, expect);
  // A trim inside one single chunk keeps only the window.
  block_on(queue.ltrim(b"q", 10, 19)).unwrap();
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 10);
  let kept = block_on(queue.lrange(b"q", 0, -1)).unwrap();
  let expect: Vec<Vec<u8>> = (110..120).map(item).collect();
  assert_eq!(kept, expect);
}

#[test]
fn autoid_ltrim_to_empty_and_out_of_range_drop_the_container() {
  let (queue, _cluster, _keyspace) = autoid_queue();
  build_autoid(&queue, b"q", 64);
  block_on(queue.ltrim(b"q", 5, 2)).unwrap();
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 0);
  // Recreate and trim everything away.
  build_autoid(&queue, b"q2", 64);
  block_on(queue.ltrim(b"q2", 0, 63)).unwrap();
  assert_eq!(block_on(queue.llen(b"q2")).unwrap(), 64);
}

#[test]
fn lrem_without_a_match_returns_zero_and_keeps_the_container() {
  let (queue, _cluster, _keyspace) = autoid_queue();
  build_autoid(&queue, b"q", 10);
  let removed = block_on(queue.lrem(b"q", 0, b"absent")).unwrap();
  assert_eq!(removed, 0);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 10);
  let range = block_on(queue.lrange(b"q", 0, -1)).unwrap();
  let expect: Vec<Vec<u8>> = (0..10).map(item).collect();
  assert_eq!(range, expect);
  // A matching removal still rewrites.
  let removed = block_on(queue.lrem(b"q", 1, b"v3")).unwrap();
  assert_eq!(removed, 1);
  assert_eq!(block_on(queue.llen(b"q")).unwrap(), 9);
  assert_eq!(block_on(queue.lindex(b"q", 3)).unwrap(), Some(item(4)));
}
