//! Bounded byte consumption of Set algebra scan pages.

use anydb_valkey_store::Error;

use super::{
  fixture::block_on,
  probe_support::{PROBE_BYTE_LIMIT, padded_member_li, probe_fixture, sorted},
};

#[test]
fn heterogeneous_scan_page_stays_within_the_byte_budget() {
  let f = probe_fixture();
  let mut a_li = vec![b"a".to_vec()];
  a_li.extend(padded_member_li("b", 900, 3_000));
  let b_li = padded_member_li("c", 901, 3_000);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  f.client.reset();
  let scan_before = f.cluster.scan_call_cnt();
  let out = block_on(f.store.sinter(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  assert!(out.is_empty());
  let scan_cnt = f.cluster.scan_call_cnt().saturating_sub(scan_before);
  let state = f.client.state.borrow();
  assert!(
    state.max_scan_byte_cnt <= PROBE_BYTE_LIMIT,
    "one scan page carried {} bytes",
    state.max_scan_byte_cnt
  );
  assert!(
    state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT,
    "probe request carried {} key bytes",
    state.max_get_key_byte_cnt
  );
  assert!(scan_cnt <= 12, "intersection issued {scan_cnt} scans");
}

#[test]
fn empty_intersection_with_large_tail_members_stays_flat() {
  let f = probe_fixture();
  let a_li = {
    let mut member_li = vec![b"a".to_vec()];
    member_li.extend(padded_member_li("b", 700, 4_000));
    member_li
  };
  let b_li = padded_member_li("c", 701, 4_000);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  f.client.reset();
  let out = block_on(f.store.sinter(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  assert!(out.is_empty());
  let state = f.client.state.borrow();
  assert!(
    state.max_scan_byte_cnt <= PROBE_BYTE_LIMIT,
    "empty intersection scan page carried {} bytes",
    state.max_scan_byte_cnt
  );
  assert!(
    state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT,
    "empty intersection probe carried {} key bytes",
    state.max_get_key_byte_cnt
  );
}

#[test]
fn sunion_read_path_respects_the_scan_byte_budget() {
  let f = probe_fixture();
  let a_li = padded_member_li("a", 900, 3_000);
  let b_li = padded_member_li("b", 900, 3_000);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  f.client.reset();
  let mut out = block_on(f.store.sunion(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  assert_eq!(out.len(), 1_800);
  out.sort();
  let mut expected = a_li;
  expected.extend(b_li);
  expected.sort();
  assert_eq!(out, sorted(expected));
  let state = f.client.state.borrow();
  assert!(
    state.max_scan_byte_cnt <= PROBE_BYTE_LIMIT,
    "union scan page carried {} bytes",
    state.max_scan_byte_cnt
  );
  assert!(
    state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT,
    "union probe carried {} key bytes",
    state.max_get_key_byte_cnt
  );
}

#[test]
fn wrong_type_source_is_rejected_by_every_algebra_form() {
  let f = probe_fixture();
  block_on(f.store.sadd(b"a", &[b"1".to_vec()])).unwrap();
  block_on(f.store.set(b"plain", b"value", Default::default())).unwrap();
  let mixed = vec![b"a".to_vec(), b"plain".to_vec()];
  let bad_first = vec![b"plain".to_vec(), b"a".to_vec()];
  assert!(matches!(
    block_on(f.store.sinter(&mixed)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.sunion(&mixed)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.sdiff(&bad_first)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.sintercard(&mixed, 0)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.sinterstore(b"dst", &mixed)),
    Err(Error::WrongType)
  ));
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 0);
}
