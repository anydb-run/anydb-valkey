use anydb_kv_mock::MockCluster;
use anydb_valkey_queue::{decode_inline_item_li, encode_i64};
use anydb_valkey_store::{SubTag, ValkeyKeyspace, ValkeyMeta, decode_meta, meta_key, sub_key};

use super::support::{block_on, chunk_key, item, org, phys, setup};

fn meta_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> Option<ValkeyMeta> {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  cluster
    .get_value(&physical, cluster.tso_one())
    .map(|raw| decode_meta(&raw).unwrap())
}

fn chunk_value(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  version: u64,
  seq: i64,
) -> Option<Vec<u8>> {
  let physical = chunk_key(keyspace, org(), phys(), version, seq);
  cluster.get_value(&physical, cluster.tso_one())
}

#[test]
fn small_list_stays_inline() {
  let (queue, cluster, keyspace) = setup();
  let item_li = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
  assert_eq!(block_on(queue.rpush(b"l", &item_li)).unwrap(), 3);
  let meta = meta_of(&cluster, &keyspace, b"l").unwrap();
  assert_eq!(meta.encoding_tag(), 0);
  assert_eq!(meta.exact_len, 3);
  assert_eq!(
    block_on(queue.lindex(b"l", 0)).unwrap(),
    Some(b"a".to_vec())
  );
  assert_eq!(
    block_on(queue.lindex(b"l", -1)).unwrap(),
    Some(b"c".to_vec())
  );
  assert_eq!(block_on(queue.lpop(b"l", 1)).unwrap(), vec![b"a".to_vec()]);
  assert_eq!(block_on(queue.llen(b"l")).unwrap(), 2);
  assert_eq!(
    block_on(queue.rpop(b"l", 9)).unwrap(),
    vec![b"c".to_vec(), b"b".to_vec()]
  );
  assert!(meta_of(&cluster, &keyspace, b"l").is_none());
}

#[test]
fn large_list_splits_and_coalesces_chunks() {
  let (queue, cluster, keyspace) = setup();
  let item_li: Vec<Vec<u8>> = (0..130).map(item).collect();
  assert_eq!(block_on(queue.rpush(b"l", &item_li)).unwrap(), 130);
  let meta = meta_of(&cluster, &keyspace, b"l").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  assert_eq!(meta.exact_len, 130);
  assert_eq!(block_on(queue.llen(b"l")).unwrap(), 130);
  let version = meta.version;
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_some());
  assert!(chunk_value(&cluster, &keyspace, version, 1).is_some());
  assert!(chunk_value(&cluster, &keyspace, version, 2).is_some());
  assert!(chunk_value(&cluster, &keyspace, version, 3).is_none());
  assert_eq!(block_on(queue.lindex(b"l", 0)).unwrap(), Some(item(0)));
  assert_eq!(block_on(queue.lindex(b"l", -1)).unwrap(), Some(item(129)));
  let range = block_on(queue.lrange(b"l", -3, -1)).unwrap();
  assert_eq!(range, vec![item(127), item(128), item(129)]);
  let popped = block_on(queue.lpop(b"l", 70)).unwrap();
  assert_eq!(popped.len(), 70);
  assert_eq!(popped.first(), Some(&item(0)));
  assert_eq!(popped.last(), Some(&item(69)));
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
  assert!(chunk_value(&cluster, &keyspace, version, 1).is_some());
  assert_eq!(block_on(queue.llen(b"l")).unwrap(), 60);
  let rest = block_on(queue.rpop(b"l", 60)).unwrap();
  assert_eq!(rest.len(), 60);
  assert_eq!(rest.first(), Some(&item(129)));
  assert_eq!(rest.last(), Some(&item(70)));
  assert!(meta_of(&cluster, &keyspace, b"l").is_none());
}

#[test]
fn lpush_crosses_chunk_boundaries_in_reverse_order() {
  let (queue, ..) = setup();
  let item_li: Vec<Vec<u8>> = (0..100).map(item).collect();
  block_on(queue.rpush(b"l", &item_li)).unwrap();
  let added = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];
  assert_eq!(block_on(queue.lpush(b"l", &added)).unwrap(), 103);
  let all = block_on(queue.lrange(b"l", 0, -1)).unwrap();
  assert_eq!(all.len(), 103);
  assert_eq!(all[0], b"c".to_vec());
  assert_eq!(all[1], b"b".to_vec());
  assert_eq!(all[2], b"a".to_vec());
  assert_eq!(all[3], item(0));
  assert_eq!(all[102], item(99));
}

#[test]
fn head_rewrite_after_pop_keeps_positions() {
  let (queue, ..) = setup();
  let item_li: Vec<Vec<u8>> = (0..80).map(item).collect();
  block_on(queue.rpush(b"l", &item_li)).unwrap();
  assert_eq!(
    block_on(queue.lpop(b"l", 3)).unwrap(),
    vec![item(0), item(1), item(2)]
  );
  assert_eq!(block_on(queue.lpush(b"l", &[b"x".to_vec()])).unwrap(), 78);
  let all = block_on(queue.lrange(b"l", 0, 4)).unwrap();
  assert_eq!(all, vec![b"x".to_vec(), item(3), item(4), item(5), item(6)]);
  assert_eq!(block_on(queue.llen(b"l")).unwrap(), 78);
}

#[test]
fn public_inline_decoder_reads_a_length_prefixed_sequence() {
  let mut raw = Vec::new();
  raw.extend_from_slice(&2_u32.to_be_bytes());
  raw.extend_from_slice(&1_u32.to_be_bytes());
  raw.push(b'a');
  raw.extend_from_slice(&2_u32.to_be_bytes());
  raw.extend_from_slice(b"bc");
  assert_eq!(
    decode_inline_item_li(&raw).unwrap(),
    vec![b"a".to_vec(), b"bc".to_vec()]
  );
  assert!(decode_inline_item_li(&[]).unwrap().is_empty());
  assert!(decode_inline_item_li(&raw[..4]).is_err());
}

#[test]
fn encoded_chunk_keys_sort_numerically() {
  let (_, _, keyspace) = setup();
  let low = chunk_key(&keyspace, org(), phys(), 1, -3);
  let high = chunk_key(&keyspace, org(), phys(), 1, 3);
  assert!(low < high);
  let encoded = keyspace.pack(&sub_key(org(), phys(), 1, SubTag::Data, &encode_i64(-3)));
  assert_eq!(low, encoded);
}
