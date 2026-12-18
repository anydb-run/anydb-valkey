//! Streaming and failure-recovery contracts of Set algebra.
//!
//! These tests cover the paged probe budget of empty intersections, chunked
//! `*STORE` commits with a single visible metadata row, unpublished version
//! reclamation on midway failures, hook participation, duplicate inputs and the
//! single-huge-member boundary.

use core::{cell::Cell, slice};

use anydb_kv::{CdcClient, CdcOp, KvError, TiKvTxn};
use anydb_valkey_store::{
  Error, PROBE_ROW_MAX, SubTag, TxnHook, ValkeyType, decode_meta, parse_meta_key, parse_version_key,
};

use super::{
  fixture::{block_on, now_ms, set_now},
  probe_support::{
    INLINE_LIMIT, PROBE_BYTE_LIMIT, ProbeClient, drain_all, member_li, padded_member_li,
    probe_fixture, raw_key, raw_meta, sorted, version_key_li,
  },
};

#[test]
fn empty_intersection_probe_stays_bounded() {
  let f = probe_fixture();
  let a_li = padded_member_li("a", 1_600, 1_200);
  let b_li = padded_member_li("b", 1_600, 1_200);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  f.client.reset();
  let scan_before = f.cluster.scan_call_cnt();
  let out = block_on(f.store.sinter(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  assert!(out.is_empty());
  let scan_cnt = f.cluster.scan_call_cnt().saturating_sub(scan_before);
  let state = f.client.state.borrow();
  assert!(
    state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT,
    "probe request carried {} key bytes",
    state.max_get_key_byte_cnt
  );
  assert!(
    state.max_scan_byte_cnt <= PROBE_BYTE_LIMIT + 16 * 1_024,
    "one scan page carried {} bytes",
    state.max_scan_byte_cnt
  );
  assert!(scan_cnt <= 8, "intersection issued {scan_cnt} scans");
  assert!(
    state.get_req_cnt <= 8,
    "probe issued {} gets",
    state.get_req_cnt
  );
}

#[test]
fn union_store_streams_chunks_atomically() {
  let f = probe_fixture();
  let a_li = member_li("a", 1_200);
  let mut b_li = member_li("b", 1_500);
  b_li.extend(member_li("a", 300));
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  block_on(f.store.sadd(b"dst", &[b"old".to_vec()])).unwrap();
  let checkpoint = f.cluster.tso_one();
  let mut cdc = CdcClient::subscribe(
    f.cluster.clone(),
    f.keyspace.codec().clone(),
    checkpoint,
    false,
    true,
  );
  f.client.reset();
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let cnt = block_on(f.store.sunionstore(b"dst", &key_li)).unwrap();
  assert_eq!(cnt, 2_700);
  let meta = block_on(f.store.scard(b"dst")).unwrap();
  assert_eq!(meta, 2_700);
  let meta_row = raw_meta(&f, b"dst").unwrap();
  let decoded = decode_meta(&meta_row).unwrap();
  assert_eq!(decoded.len_mode, 1);
  assert_eq!(decoded.exact_len, -1);
  let state = f.client.state.borrow();
  assert!(state.flush_req_cnt >= 2, "streamed store flushed once");
  assert_eq!(state.commit_req_cnt, 1, "command committed more than once");
  assert!(
    state.max_flush_mutation_cnt <= 2 * PROBE_ROW_MAX + 16,
    "one flush chunk carried {} mutations",
    state.max_flush_mutation_cnt
  );
  drop(state);
  let expected = sorted({
    let mut all = member_li("a", 1_200);
    all.extend(member_li("b", 1_500));
    all
  });
  let got = sorted(block_on(f.store.smembers(b"dst")).unwrap());
  assert_eq!(got, expected);

  let batch = block_on(cdc.poll()).unwrap();
  let meta_event_li: Vec<_> = batch
    .event_li
    .iter()
    .filter(|event| parse_meta_key(&event.key).is_some_and(|parsed| parsed.key == b"dst"))
    .collect();
  assert_eq!(meta_event_li.len(), 1);
  let meta_event = meta_event_li[0];
  assert_eq!(meta_event.op, CdcOp::Update);
  let old_meta = decode_meta(meta_event.old_value.as_deref().unwrap()).unwrap();
  assert_ne!(old_meta.version, decoded.version);
  let data_event_li: Vec<_> = batch
    .event_li
    .iter()
    .filter(|event| {
      parse_version_key(&event.key)
        .is_some_and(|parsed| parsed.version == decoded.version && parsed.sub_tag == SubTag::Data)
    })
    .collect();
  assert_eq!(data_event_li.len(), 2_700);
  assert!(
    data_event_li
      .iter()
      .all(|event| event.commit_ts == meta_event.commit_ts),
    "new version rows published outside the metadata commit"
  );
}

#[test]
fn precommit_failure_reclaims_unpublished_version() {
  let f = probe_fixture();
  let a_li = member_li("a", 1_200);
  let b_li = member_li("b", 1_500);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  block_on(f.store.sadd(b"dst", &[b"old".to_vec()])).unwrap();
  let meta_before = raw_meta(&f, b"dst");
  let before_row_li = version_key_li(&f);
  f.client.reset();
  f.cluster.inject_prewrite_error(KvError::Conflict);
  let res = block_on(f.store.sunionstore(b"dst", &[b"a".to_vec(), b"b".to_vec()]));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert!(f.client.state.borrow().flush_req_cnt >= 2);
  assert_eq!(raw_meta(&f, b"dst"), meta_before);
  assert_eq!(
    block_on(f.store.smembers(b"dst")).unwrap(),
    vec![b"old".to_vec()]
  );
  let drained = drain_all(&f.store);
  assert!(
    drained.task_cnt >= 1,
    "failed version was not queued for GC"
  );
  assert_eq!(version_key_li(&f), before_row_li);
}

#[test]
fn flush_failure_rolls_back_and_reclaims() {
  let f = probe_fixture();
  let a_li = member_li("a", 1_200);
  let b_li = member_li("b", 1_500);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  let before_row_li = version_key_li(&f);
  f.client.reset();
  f.client.state.borrow_mut().fail_flush_at = 2;
  let res = block_on(f.store.sunionstore(b"dst", &[b"a".to_vec(), b"b".to_vec()]));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  let state = f.client.state.borrow();
  assert!(state.flush_req_cnt >= 2);
  assert!(state.rollback_req_cnt >= 1, "failed stream kept its locks");
  drop(state);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 0);
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
}

#[test]
fn prewrite_conflict_reclaims_unpublished_version() {
  let f = probe_fixture();
  block_on(f.store.sadd(b"a", &member_li("a", 1_200))).unwrap();
  let b_li: Vec<Vec<u8>> = (500..2_000)
    .map(|item| format!("a{item:05}").into_bytes())
    .collect();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  block_on(f.store.sadd(b"dst", &[b"old".to_vec()])).unwrap();
  let meta_before = raw_meta(&f, b"dst");
  let before_row_li = version_key_li(&f);
  f.client.reset();
  f.cluster.inject_prewrite_conflict();
  let res = block_on(f.store.sinterstore(b"dst", &[b"a".to_vec(), b"b".to_vec()]));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert!(f.client.state.borrow().flush_req_cnt >= 2);
  assert_eq!(raw_meta(&f, b"dst"), meta_before);
  assert_eq!(
    block_on(f.store.smembers(b"dst")).unwrap(),
    vec![b"old".to_vec()]
  );
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
}

#[test]
fn sdiffstore_conflict_reclaims_unpublished_version() {
  let f = probe_fixture();
  block_on(f.store.sadd(b"a", &member_li("a", 1_200))).unwrap();
  block_on(f.store.sadd(b"b", &member_li("b", 600))).unwrap();
  block_on(f.store.sadd(b"dst", &[b"old".to_vec()])).unwrap();
  let meta_before = raw_meta(&f, b"dst");
  let before_row_li = version_key_li(&f);
  f.client.reset();
  f.cluster.inject_prewrite_conflict();
  let res = block_on(f.store.sdiffstore(b"dst", &[b"a".to_vec(), b"b".to_vec()]));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert!(f.client.state.borrow().flush_req_cnt >= 2);
  assert_eq!(raw_meta(&f, b"dst"), meta_before);
  assert_eq!(
    block_on(f.store.smembers(b"dst")).unwrap(),
    vec![b"old".to_vec()]
  );
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
}

struct MarkerHook {
  marker: Vec<u8>,
  attach_cnt: Cell<usize>,
  done_cnt: Cell<usize>,
  fail_attach: bool,
}

impl MarkerHook {
  fn new() -> Self {
    Self {
      marker: b"hook-marker".to_vec(),
      attach_cnt: Cell::new(0),
      done_cnt: Cell::new(0),
      fail_attach: false,
    }
  }
}

impl TxnHook<ProbeClient> for MarkerHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<ProbeClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self.attach_cnt.set(self.attach_cnt.get() + key_li.len());
    if self.fail_attach {
      return Err(Error::BadOption);
    }
    txn.shared_lock_key(b"schema-fence")?;
    txn.put(&self.marker, b"1")?;
    Ok(vec![Box::from("marker")])
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> Result<(), Error> {
    self.done_cnt.set(self.done_cnt.get() + name_li.len());
    Ok(())
  }
}

#[test]
fn hook_mutations_join_the_streamed_commit() {
  let f = probe_fixture();
  let a_li = member_li("a", 1_200);
  let b_li = member_li("b", 1_500);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  let hook = MarkerHook::new();
  let res: Result<u64, Error> = block_on(f.store.sunionstore_with_hook(
    b"dst",
    &[b"a".to_vec(), b"b".to_vec()],
    &hook,
  ));
  assert_eq!(res.unwrap(), 2_700);
  assert_eq!(hook.attach_cnt.get(), 1);
  assert_eq!(hook.done_cnt.get(), 1);
  assert!(
    f.client.state.borrow().commit_shared_lock_cnt >= 1,
    "hook shared lock was not committed"
  );
  assert_eq!(raw_key(&f, b"hook-marker"), Some(b"1".to_vec()));
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 2_700);

  let failing = MarkerHook {
    fail_attach: true,
    ..MarkerHook::new()
  };
  block_on(f.store.sadd(b"c", &member_li("c", 1_200))).unwrap();
  let before_row_li = version_key_li(&f);
  let res: Result<u64, Error> = block_on(f.store.sunionstore_with_hook(
    b"dst2",
    &[b"c".to_vec(), b"b".to_vec()],
    &failing,
  ));
  assert!(matches!(res, Err(Error::BadOption)));
  assert_eq!(block_on(f.store.scard(b"dst2")).unwrap(), 0);
  assert_eq!(raw_key(&f, b"hook-marker"), Some(b"1".to_vec()));
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(version_key_li(&f), before_row_li);
}

#[test]
fn duplicate_inputs_and_same_destination_are_correct() {
  let f = probe_fixture();
  let a_li = member_li("a", 1_200);
  let b_li = member_li("b", 1_500);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  block_on(f.store.sadd(b"dst", &a_li)).unwrap();
  assert!(
    block_on(f.store.sdiff(&[b"dst".to_vec(), b"dst".to_vec()]))
      .unwrap()
      .is_empty()
  );
  assert_eq!(
    sorted(block_on(f.store.sinter(&[b"dst".to_vec(), b"dst".to_vec()])).unwrap()),
    sorted(a_li.clone())
  );
  let cnt = block_on(f.store.sdiffstore(
    b"dst",
    &[b"dst".to_vec(), b"missing".to_vec(), b"dst".to_vec()],
  ))
  .unwrap();
  assert_eq!(cnt, 0);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 0);
  let cnt = block_on(
    f.store
      .sinterstore(b"dst2", &[b"dst".to_vec(), b"dst".to_vec(), b"b".to_vec()]),
  )
  .unwrap();
  assert_eq!(cnt, 0);
  assert_eq!(block_on(f.store.scard(b"dst2")).unwrap(), 0);
  let cnt = block_on(
    f.store
      .sunionstore(b"dst", &[b"dst".to_vec(), b"a".to_vec(), b"b".to_vec()]),
  )
  .unwrap();
  assert_eq!(cnt, 2_700);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 2_700);
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 2_700);
}

#[test]
fn large_member_diff_and_intersection_stay_bounded() {
  let f = probe_fixture();
  let a_li = padded_member_li("a", 1_200, 1_200);
  let mut b_li = padded_member_li("a", 600, 1_200);
  b_li.extend(padded_member_li("b", 600, 1_200));
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"b", &b_li)).unwrap();
  f.client.reset();
  let diff_li = block_on(f.store.sdiff(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  assert_eq!(diff_li.len(), 600);
  let state = f.client.state.borrow();
  assert!(
    state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT,
    "diff probe carried {} key bytes",
    state.max_get_key_byte_cnt
  );
  assert!(state.max_scan_byte_cnt <= PROBE_BYTE_LIMIT + 16 * 1_024);
  drop(state);
  f.client.reset();
  let inter_li = block_on(f.store.sinter(&[b"a".to_vec(), b"b".to_vec()])).unwrap();
  assert_eq!(inter_li.len(), 600);
  let state = f.client.state.borrow();
  assert!(state.max_get_key_byte_cnt <= PROBE_BYTE_LIMIT);
  assert!(state.max_scan_byte_cnt <= PROBE_BYTE_LIMIT + 16 * 1_024);
  drop(state);
  assert_eq!(
    block_on(f.store.sintercard(&[b"a".to_vec(), b"b".to_vec()], 10)).unwrap(),
    10
  );
  assert_eq!(
    block_on(f.store.sdiffstore(b"diff", &[b"a".to_vec(), b"b".to_vec()])).unwrap(),
    600
  );
  let meta = decode_meta(&raw_meta(&f, b"diff").unwrap()).unwrap();
  assert_eq!(meta.len_mode, 1);
}

#[test]
fn huge_single_member_promotes_to_external() {
  let f = probe_fixture();
  let mut huge = vec![b'h'; INLINE_LIMIT + 1];
  huge[..4].copy_from_slice(b"huge");
  block_on(f.store.sunionstore(b"dst", &[b"a".to_vec(), b"b".to_vec()])).unwrap();
  block_on(f.store.sadd(b"big", slice::from_ref(&huge))).unwrap();
  let cnt = block_on(f.store.sunionstore(b"dst", &[b"big".to_vec()])).unwrap();
  assert_eq!(cnt, 1);
  let meta = decode_meta(&raw_meta(&f, b"dst").unwrap()).unwrap();
  assert_eq!(meta.len_mode, 1);
  assert_eq!(meta.exact_len, -1);
  assert_eq!(block_on(f.store.smembers(b"dst")).unwrap(), vec![huge]);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 1);
}

#[test]
fn expired_source_cleanup_keeps_the_destination_publish() {
  let f = probe_fixture();
  let a_li = member_li("a", 100);
  block_on(f.store.sadd(b"a", &a_li)).unwrap();
  block_on(f.store.sadd(b"dst", &[b"old".to_vec()])).unwrap();
  let meta_dst = raw_meta(&f, b"dst");
  block_on(f.store.pexpire(b"dst", 1)).unwrap();
  set_now(now_ms() + 2);
  let cnt = block_on(
    f.store
      .sunionstore(b"dst", &[b"a".to_vec(), b"dst".to_vec()]),
  )
  .unwrap();
  assert_eq!(cnt, 100);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 100);
  assert_ne!(raw_meta(&f, b"dst"), meta_dst);
}

#[test]
fn expired_destination_small_result_replaces_meta_without_delete_race() {
  let f = probe_fixture();
  block_on(f.store.sadd(b"dst", &[b"old".to_vec()])).unwrap();
  block_on(f.store.sadd(b"src", &[b"x".to_vec(), b"y".to_vec()])).unwrap();
  block_on(f.store.pexpire(b"dst", 1)).unwrap();
  set_now(now_ms() + 2);
  let cnt = block_on(
    f.store
      .sunionstore(b"dst", &[b"src".to_vec(), b"dst".to_vec()]),
  )
  .unwrap();
  assert_eq!(cnt, 2);
  assert_eq!(
    sorted(block_on(f.store.smembers(b"dst")).unwrap()),
    vec![b"x".to_vec(), b"y".to_vec()]
  );
  let meta = decode_meta(&raw_meta(&f, b"dst").unwrap()).unwrap();
  assert_eq!(meta.kind, ValkeyType::Set);
}
