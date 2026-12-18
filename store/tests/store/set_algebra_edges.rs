//! Boundary cases of Set algebra storage and read paths.

use anydb_valkey_store::{Error, KeyValue, ValkeyType, parse_version_key};

use super::fixture::{Fixture, block_on, fixture};

fn padded(prefix: &str, cnt: usize, byte_len: usize) -> Vec<Vec<u8>> {
  (0..cnt)
    .map(|idx| {
      let mut member = format!("{prefix}{idx:05}").into_bytes();
      member.resize(byte_len, b'x');
      member
    })
    .collect()
}

fn sorted(mut member_li: Vec<Vec<u8>>) -> Vec<Vec<u8>> {
  member_li.sort();
  member_li
}

fn version_key_li(f: &Fixture) -> Vec<(u64, Vec<u8>)> {
  let mut out = Vec::new();
  let ts = f.cluster.tso_one();
  for key in f.cluster.key_li() {
    if f.cluster.get_value(&key, ts).is_none() {
      continue;
    }
    let logical = match f.keyspace.strip(&key) {
      Ok(logical) => logical,
      Err(_) => continue,
    };
    if let Some(parsed) = parse_version_key(logical) {
      out.push((parsed.version, logical.to_vec()));
    }
  }
  out
}

fn drain_all(f: &Fixture) {
  for _ in 0..64 {
    let drain = block_on(f.store.drain_gc(16)).unwrap();
    if drain.task_cnt == 0 {
      break;
    }
  }
}

#[test]
fn identical_content_in_distinct_key_keeps_set_semantics() {
  let f = fixture();
  let inline_li = vec![b"1".to_vec(), b"2".to_vec(), b"3".to_vec()];
  block_on(f.store.sadd(b"a", &inline_li)).unwrap();
  block_on(f.store.sadd(b"a2", &inline_li)).unwrap();
  let key_li = vec![b"a".to_vec(), b"a2".to_vec()];
  assert_eq!(
    sorted(block_on(f.store.sinter(&key_li)).unwrap()),
    sorted(inline_li.clone())
  );
  assert!(block_on(f.store.sdiff(&key_li)).unwrap().is_empty());
  assert_eq!(
    sorted(block_on(f.store.sunion(&key_li)).unwrap()),
    sorted(inline_li)
  );
  assert_eq!(block_on(f.store.sintercard(&key_li, 0)).unwrap(), 3);

  let external_li = padded("m", 250, 500);
  block_on(f.store.sadd(b"big", &external_li)).unwrap();
  block_on(f.store.sadd(b"big2", &external_li)).unwrap();
  let big_key_li = vec![b"big".to_vec(), b"big2".to_vec()];
  assert_eq!(
    sorted(block_on(f.store.sinter(&big_key_li)).unwrap()),
    sorted(external_li.clone())
  );
  assert!(block_on(f.store.sdiff(&big_key_li)).unwrap().is_empty());
  assert_eq!(block_on(f.store.sunion(&big_key_li)).unwrap().len(), 250);
}

#[test]
fn streamed_store_overwrites_external_non_set_destination() {
  let f = fixture();
  let member_li = padded("a", 1_200, 1_200);
  block_on(f.store.sadd(b"src", &member_li)).unwrap();
  let hash_pair_li: Vec<KeyValue> = (0..16)
    .map(|idx| {
      let field = format!("f{idx:02}").into_bytes();
      (field, vec![b'v'; 5_000])
    })
    .collect();
  block_on(f.store.hset(b"dst", &hash_pair_li)).unwrap();
  let old_meta = f.meta(b"dst").unwrap();
  assert_eq!(old_meta.kind, ValkeyType::Hash);
  let old_row_li = version_key_li(&f);
  assert!(
    old_row_li
      .iter()
      .any(|(version, _)| *version == old_meta.version)
  );

  let cnt = block_on(f.store.sunionstore(b"dst", &[b"src".to_vec()])).unwrap();
  assert_eq!(cnt, 1_200);
  let new_meta = f.meta(b"dst").unwrap();
  assert_eq!(new_meta.kind, ValkeyType::Set);
  assert_ne!(new_meta.version, old_meta.version);
  assert_eq!(
    sorted(block_on(f.store.smembers(b"dst")).unwrap()),
    sorted(member_li)
  );
  assert!(matches!(
    block_on(f.store.hlen(b"dst")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.get(b"dst")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.hgetall(b"dst")),
    Err(Error::WrongType)
  ));

  drain_all(&f);
  let new_row_li = version_key_li(&f);
  assert!(
    new_row_li
      .iter()
      .all(|(version, _)| *version != old_meta.version),
    "old external hash rows survived the streamed overwrite"
  );
  assert!(
    new_row_li
      .iter()
      .any(|(version, _)| *version == new_meta.version)
  );
}
