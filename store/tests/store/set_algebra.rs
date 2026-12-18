use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, KeyValue, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, ValkeyStore,
};

use super::fixture::{block_on, db, now_ms, org};

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  let store = ValkeyStore::new(client, keyspace, org(), db())
    .unwrap()
    .with_clock(now_ms);
  Fixture { store }
}

fn byte_li(item_li: &[&[u8]]) -> Vec<Vec<u8>> {
  item_li.iter().map(|item| item.to_vec()).collect()
}

fn sorted(mut item_li: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
  item_li.sort();
  item_li
}

fn seed(store: &ValkeyStore<MockTiKvClient>, key: &[u8], item_li: &[&[u8]]) {
  block_on(store.sadd(key, &byte_li(item_li))).unwrap();
}

fn pair(field: &[u8], value: &[u8]) -> (Vec<u8>, Vec<u8>) {
  (field.to_vec(), value.to_vec())
}

#[derive(Clone, Copy)]
enum DstKind {
  StrInline,
  StrExt,
  HashInline,
  HashExt,
}

impl DstKind {
  const ALL: [Self; 4] = [
    Self::StrInline,
    Self::StrExt,
    Self::HashInline,
    Self::HashExt,
  ];

  fn seed(self, store: &ValkeyStore<MockTiKvClient>, key: &[u8]) {
    block_on(store.del(&[key.to_vec()])).unwrap();
    match self {
      Self::StrInline => {
        block_on(store.set(key, b"value", SetCfg::default())).unwrap();
      }
      Self::StrExt => {
        let value = vec![b'x'; STRING_CHUNK_BYTES + 1];
        block_on(store.set(key, &value, SetCfg::default())).unwrap();
      }
      Self::HashInline => {
        block_on(store.hset(key, &[pair(b"f", b"v")])).unwrap();
      }
      Self::HashExt => {
        let pair_li: Vec<KeyValue> = (0..16)
          .map(|idx| (format!("f{idx:02}").into_bytes(), vec![b'v'; 5_000]))
          .collect();
        block_on(store.hset(key, &pair_li)).unwrap();
      }
    }
  }
}

#[test]
fn inline_set_algebra_matches_the_expected_members() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1", b"2", b"3"]);
  seed(&f.store, b"b", &[b"2", b"3", b"4"]);
  seed(&f.store, b"c", &[b"3", b"4", b"5"]);
  let a = vec![b"a".to_vec()];
  let ab = vec![b"a".to_vec(), b"b".to_vec()];
  let abc = vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()];

  assert_eq!(
    sorted(block_on(f.store.sinter(&ab)).unwrap()),
    byte_li(&[b"2", b"3"])
  );
  assert_eq!(
    sorted(block_on(f.store.sinter(&abc)).unwrap()),
    byte_li(&[b"3"])
  );
  assert_eq!(
    sorted(block_on(f.store.sunion(&ab)).unwrap()),
    byte_li(&[b"1", b"2", b"3", b"4"])
  );
  assert_eq!(
    sorted(block_on(f.store.sdiff(&ab)).unwrap()),
    byte_li(&[b"1"])
  );
  assert_eq!(
    sorted(block_on(f.store.sdiff(&a)).unwrap()),
    byte_li(&[b"1", b"2", b"3"])
  );
  assert!(
    block_on(f.store.sinter(&[b"a".to_vec(), b"missing".to_vec()]))
      .unwrap()
      .is_empty()
  );
  assert!(
    block_on(f.store.sdiff(&[b"missing".to_vec(), b"a".to_vec()]))
      .unwrap()
      .is_empty()
  );
}

#[test]
fn sintercard_honours_the_limit() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1", b"2", b"3"]);
  seed(&f.store, b"b", &[b"2", b"3", b"4"]);
  let ab = vec![b"a".to_vec(), b"b".to_vec()];
  assert_eq!(block_on(f.store.sintercard(&ab, 0)).unwrap(), 2);
  assert_eq!(block_on(f.store.sintercard(&ab, 1)).unwrap(), 1);
  assert_eq!(block_on(f.store.sintercard(&ab, 9)).unwrap(), 2);
  assert_eq!(
    block_on(f.store.sintercard(&[b"a".to_vec(), b"missing".to_vec()], 0)).unwrap(),
    0
  );
}

#[test]
fn store_variants_replace_the_destination() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1", b"2", b"3"]);
  seed(&f.store, b"b", &[b"2", b"3", b"4"]);
  let ab = vec![b"a".to_vec(), b"b".to_vec()];

  assert_eq!(block_on(f.store.sinterstore(b"dst", &ab)).unwrap(), 2);
  assert_eq!(
    sorted(block_on(f.store.smembers(b"dst")).unwrap()),
    byte_li(&[b"2", b"3"])
  );
  assert_eq!(block_on(f.store.sunionstore(b"dst", &ab)).unwrap(), 4);
  assert_eq!(
    sorted(block_on(f.store.smembers(b"dst")).unwrap()),
    byte_li(&[b"1", b"2", b"3", b"4"])
  );
  assert_eq!(block_on(f.store.sdiffstore(b"dst", &ab)).unwrap(), 1);
  assert_eq!(
    block_on(f.store.smembers(b"dst")).unwrap(),
    byte_li(&[b"1"])
  );
}

#[test]
fn store_into_a_source_key_overwrites_it() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1", b"2", b"3"]);
  seed(&f.store, b"b", &[b"2", b"3"]);
  let ab = vec![b"a".to_vec(), b"b".to_vec()];
  assert_eq!(block_on(f.store.sinterstore(b"a", &ab)).unwrap(), 2);
  assert_eq!(
    sorted(block_on(f.store.smembers(b"a")).unwrap()),
    byte_li(&[b"2", b"3"])
  );
}

#[test]
fn empty_store_result_deletes_the_destination() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1"]);
  seed(&f.store, b"b", &[b"2"]);
  seed(&f.store, b"dst", &[b"9"]);
  let ab = vec![b"a".to_vec(), b"b".to_vec()];
  assert_eq!(block_on(f.store.sinterstore(b"dst", &ab)).unwrap(), 0);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 0);
  assert!(!block_on(f.store.sismember(b"dst", b"9")).unwrap());
}

#[test]
fn store_overwrites_non_set_destinations() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1", b"2", b"3"]);
  seed(&f.store, b"b", &[b"2", b"3", b"4"]);
  let ab = vec![b"a".to_vec(), b"b".to_vec()];
  for kind in DstKind::ALL {
    kind.seed(&f.store, b"dst");
    assert_eq!(block_on(f.store.sinterstore(b"dst", &ab)).unwrap(), 2);
    assert_eq!(
      sorted(block_on(f.store.smembers(b"dst")).unwrap()),
      byte_li(&[b"2", b"3"])
    );
    assert!(matches!(
      block_on(f.store.get(b"dst")),
      Err(Error::WrongType)
    ));

    kind.seed(&f.store, b"dst");
    assert_eq!(block_on(f.store.sunionstore(b"dst", &ab)).unwrap(), 4);
    assert_eq!(
      sorted(block_on(f.store.smembers(b"dst")).unwrap()),
      byte_li(&[b"1", b"2", b"3", b"4"])
    );

    kind.seed(&f.store, b"dst");
    assert_eq!(block_on(f.store.sdiffstore(b"dst", &ab)).unwrap(), 1);
    assert_eq!(
      block_on(f.store.smembers(b"dst")).unwrap(),
      byte_li(&[b"1"])
    );
  }
}

#[test]
fn empty_store_result_deletes_non_set_destinations() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1"]);
  let missing = vec![b"a".to_vec(), b"missing".to_vec()];
  for kind in DstKind::ALL {
    kind.seed(&f.store, b"dst");
    assert_eq!(block_on(f.store.sinterstore(b"dst", &missing)).unwrap(), 0);
    assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 0);
    assert_eq!(block_on(f.store.get(b"dst")).unwrap(), None);
    assert_eq!(block_on(f.store.hlen(b"dst")).unwrap(), 0);
  }
}

#[test]
fn overwriting_external_non_set_destination_queues_gc() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1"]);
  let key_li = vec![b"a".to_vec()];
  for kind in [DstKind::StrExt, DstKind::HashExt] {
    kind.seed(&f.store, b"dst");
    assert_eq!(block_on(f.store.sunionstore(b"dst", &key_li)).unwrap(), 1);
    assert_eq!(
      block_on(f.store.smembers(b"dst")).unwrap(),
      byte_li(&[b"1"])
    );
    assert!(block_on(f.store.drain_gc(16)).unwrap().task_cnt > 0);
  }
}

#[test]
fn algebra_crosses_inline_and_external_inputs() {
  let f = fixture();
  let mut big_li: Vec<Vec<u8>> = (0..100)
    .map(|idx| format!("m{idx:03}").into_bytes())
    .collect();
  block_on(f.store.sadd(b"big", &big_li)).unwrap();
  big_li.truncate(10);
  block_on(f.store.sadd(b"small", &big_li)).unwrap();

  let key_li = vec![b"big".to_vec(), b"small".to_vec()];
  assert_eq!(block_on(f.store.sintercard(&key_li, 0)).unwrap(), 10);
  assert_eq!(block_on(f.store.sunion(&key_li)).unwrap().len(), 100);
  assert_eq!(block_on(f.store.sdiff(&key_li)).unwrap().len(), 90);
  assert_eq!(block_on(f.store.sinterstore(b"out", &key_li)).unwrap(), 10);
  assert_eq!(block_on(f.store.scard(b"out")).unwrap(), 10);
}

#[test]
fn store_clears_the_destination_ttl() {
  let f = fixture();
  seed(&f.store, b"a", &[b"1"]);
  seed(&f.store, b"dst", &[b"9"]);
  assert!(block_on(f.store.expire(b"dst", 100)).unwrap());
  assert_eq!(
    block_on(f.store.sunionstore(b"dst", &[b"a".to_vec()])).unwrap(),
    1
  );
  assert_eq!(block_on(f.store.pttl(b"dst")).unwrap(), -1);
}
