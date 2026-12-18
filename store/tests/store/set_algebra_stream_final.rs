//! Final-batch metadata publication, commit-state recovery and races.

use core::cell::Cell;

use anydb_kv::{KvError, TiKvTxn};
use anydb_valkey_store::{
  Error, SYS_VALKEY_GC, TxnHook, db_end, db_prefix, decode_meta, meta_key, set_data_end,
  set_data_key, set_data_start,
};

use super::{
  fixture::{block_on, org, phys},
  probe_support::{
    ProbeClient, drain_all, member_li, padded_member_li, probe_fixture, raw_meta, sorted,
    version_key_li,
  },
};

struct FullViewHook {
  dst: Vec<u8>,
  member: Vec<u8>,
  meta_seen: Cell<bool>,
  member_seen: Cell<bool>,
  scan_seen: Cell<bool>,
  version: Cell<u64>,
  attach_cnt: Cell<usize>,
  done_cnt: Cell<usize>,
}

impl FullViewHook {
  fn new(dst: &[u8], member: &[u8]) -> Self {
    Self {
      dst: dst.to_vec(),
      member: member.to_vec(),
      meta_seen: Cell::new(false),
      member_seen: Cell::new(false),
      scan_seen: Cell::new(false),
      version: Cell::new(0),
      attach_cnt: Cell::new(0),
      done_cnt: Cell::new(0),
    }
  }
}

impl TxnHook<ProbeClient> for FullViewHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<ProbeClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self.attach_cnt.set(self.attach_cnt.get() + key_li.len());
    let meta_logical = meta_key(org(), phys(), &self.dst);
    if let Some(raw) = txn.get(&meta_logical).await? {
      let meta = decode_meta(&raw)?;
      self.version.set(meta.version);
      self.meta_seen.set(true);
      let row_key = set_data_key(org(), phys(), meta.version, &self.member);
      if txn.get(&row_key).await?.is_some() {
        self.member_seen.set(true);
      }
      // Mirror the search hook registry scan over a flushed transaction.
      let mut scan_end = row_key.clone();
      scan_end.push(0);
      let scanned_li = txn.scan(&row_key, &scan_end, 1).await?;
      self
        .scan_seen
        .set(scanned_li.iter().any(|(key, _)| key == &row_key));
    }
    Ok(vec![Box::from("full-view")])
  }

  async fn after_commit<'a>(&'a self, name_li: &'a [Box<str>]) -> Result<(), Error> {
    self.done_cnt.set(self.done_cnt.get() + name_li.len());
    Ok(())
  }
}

struct FlushedScanHook {
  dst: Vec<u8>,
  marker_dst: Vec<u8>,
  delete_member: Vec<u8>,
  keep_member: Vec<u8>,
  version: Cell<u64>,
  attach_cnt: Cell<usize>,
  order_ok: Cell<bool>,
  limit_ok: Cell<bool>,
  byte_ok: Cell<bool>,
  delete_flushed: Cell<bool>,
  delete_ok: Cell<bool>,
}

impl FlushedScanHook {
  fn new(dst: &[u8], marker_dst: &[u8], delete_member: &[u8], keep_member: &[u8]) -> Self {
    Self {
      dst: dst.to_vec(),
      marker_dst: marker_dst.to_vec(),
      delete_member: delete_member.to_vec(),
      keep_member: keep_member.to_vec(),
      version: Cell::new(0),
      attach_cnt: Cell::new(0),
      order_ok: Cell::new(false),
      limit_ok: Cell::new(false),
      byte_ok: Cell::new(false),
      delete_flushed: Cell::new(false),
      delete_ok: Cell::new(false),
    }
  }
}

impl TxnHook<ProbeClient> for FlushedScanHook {
  type Error = Error;

  async fn attach<'a>(
    &'a self,
    txn: &'a mut TiKvTxn<ProbeClient>,
    key_li: &'a [&'a [u8]],
  ) -> Result<Vec<Box<str>>, Error> {
    self.attach_cnt.set(self.attach_cnt.get() + key_li.len());
    let meta_logical = meta_key(org(), phys(), &self.dst);
    let Some(raw) = txn.get(&meta_logical).await? else {
      return Ok(vec![Box::from("flushed-scan")]);
    };
    self.version.set(decode_meta(&raw)?.version);
    // The database range mixes buffered metadata, flushed version rows and
    // committed snapshot rows, so one scan checks their merged order.
    let begin = db_prefix(org(), phys());
    let end = db_end(org(), phys());
    let full_li = txn.scan(&begin, &end, 1_000).await?;
    let sorted_ok = full_li.len() > 3 && full_li.windows(2).all(|pair| pair[0].0 <= pair[1].0);
    self.order_ok.set(sorted_ok);
    let limit_li = txn.scan(&begin, &end, 3).await?;
    let prefix_li: Vec<_> = full_li.iter().take(3).cloned().collect();
    self
      .limit_ok
      .set(full_li.len() > 3 && limit_li == prefix_li);
    if let (Some(first), Some(second)) = (full_li.first(), full_li.get(1)) {
      let budget = first
        .0
        .len()
        .saturating_add(first.1.len())
        .saturating_add(second.0.len())
        .saturating_add(second.1.len());
      let byte_li = txn.scan_byte(&begin, &end, 1_000, budget).await?;
      let byte_cnt: usize = byte_li
        .iter()
        .map(|(key, value)| key.len().saturating_add(value.len()))
        .sum();
      self
        .byte_ok
        .set(byte_li == vec![first.clone(), second.clone()] && byte_cnt <= budget);
    }
    let marker_meta_key = meta_key(org(), phys(), &self.marker_dst);
    if let Some(marker_raw) = txn.get(&marker_meta_key).await? {
      let marker_meta = decode_meta(&marker_raw)?;
      let deleted_key = set_data_key(org(), phys(), marker_meta.version, &self.delete_member);
      let mut delete_end = deleted_key.clone();
      delete_end.push(0);
      let before_li = txn.scan(&deleted_key, &delete_end, 1).await?;
      let present_before = before_li.iter().any(|(key, _)| key == &deleted_key);
      txn.delete(&deleted_key)?;
      txn.flush_chunk().await?;
      let delete_flushed = txn.state().is_flushed_key(&deleted_key);
      self.delete_flushed.set(delete_flushed);
      let start = set_data_start(org(), phys(), marker_meta.version);
      let end = set_data_end(org(), phys(), marker_meta.version);
      let after_li = txn.scan(&start, &end, 200).await?;
      let keep_key = set_data_key(org(), phys(), marker_meta.version, &self.keep_member);
      let gone = !after_li.iter().any(|(key, _)| key == &deleted_key);
      let kept = after_li.iter().any(|(key, _)| key == &keep_key);
      let sorted = after_li.len() > 1 && after_li.windows(2).all(|pair| pair[0].0 <= pair[1].0);
      self
        .delete_ok
        .set(present_before && delete_flushed && gone && kept && sorted);
    }
    Ok(vec![Box::from("flushed-scan")])
  }

  async fn after_commit<'a>(&'a self, _name_li: &'a [Box<str>]) -> Result<(), Error> {
    Ok(())
  }
}

fn seed_source() -> super::probe_support::ProbeFixture {
  let f = probe_fixture();
  block_on(f.store.sadd(b"a", &member_li("a", 1_200))).unwrap();
  block_on(f.store.sadd(b"b", &member_li("b", 1_500))).unwrap();
  f
}

#[test]
fn streamed_metadata_lands_in_the_final_batch_and_hook_sees_full_state() {
  let f = seed_source();
  block_on(f.store.sadd(b"dst", &padded_member_li("old", 100, 800))).unwrap();
  f.client.reset();
  let first_member = member_li("a", 1_200)[0].clone();
  let hook = FullViewHook::new(b"dst", &first_member);
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res: Result<u64, Error> = block_on(f.store.sunionstore_with_hook(b"dst", &key_li, &hook));
  assert_eq!(res.unwrap(), 2_700);
  assert!(hook.meta_seen.get(), "hook did not observe staged metadata");
  assert!(
    hook.member_seen.get(),
    "hook did not observe a flushed target row"
  );
  assert!(
    hook.scan_seen.get(),
    "hook scan did not observe a flushed target row"
  );
  assert_eq!(hook.attach_cnt.get(), 1);
  assert_eq!(hook.done_cnt.get(), 1);
  let meta_logical = meta_key(org(), phys(), b"dst");
  let state = f.client.state.borrow();
  assert!(state.flush_req_cnt >= 2, "result was not streamed");
  assert!(
    state
      .flush_key_li
      .iter()
      .all(|key| key.as_slice() != meta_logical.as_slice()),
    "metadata row was flushed in an early chunk"
  );
  assert!(
    state
      .flush_key_li
      .iter()
      .all(|key| !key.starts_with(SYS_VALKEY_GC)),
    "old-version GC task was flushed in an early chunk"
  );
  assert!(
    state
      .prewrite_key_li
      .iter()
      .any(|key| key.as_slice() == meta_logical.as_slice()),
    "metadata row was missing from the final commit batch"
  );
  assert!(
    state
      .prewrite_key_li
      .iter()
      .any(|key| key.starts_with(SYS_VALKEY_GC)),
    "old-version GC task was missing from the final commit batch"
  );
  drop(state);
  let meta = decode_meta(&raw_meta(&f, b"dst").unwrap()).unwrap();
  assert_eq!(meta.version, hook.version.get());
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 2_700);
}

#[test]
fn flushed_scan_checks_delete_order_limit_and_byte_budget() {
  let f = probe_fixture();
  block_on(f.store.sadd(b"a", &member_li("a", 70))).unwrap();
  block_on(f.store.sadd(b"b", &member_li("b", 70))).unwrap();
  block_on(f.store.sadd(b"marker", &member_li("m", 70))).unwrap();
  let marker_member_li = member_li("m", 70);
  let delete_member = marker_member_li[0].clone();
  let keep_member = marker_member_li[69].clone();
  let hook = FlushedScanHook::new(b"dst", b"marker", &delete_member, &keep_member);
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res: Result<u64, Error> = block_on(f.store.sunionstore_with_hook(b"dst", &key_li, &hook));
  let cnt = res.unwrap();
  assert_eq!(cnt, 140);
  assert!(hook.order_ok.get(), "flushed scan rows were not sorted");
  assert!(
    hook.limit_ok.get(),
    "flushed scan did not truncate to the requested limit"
  );
  assert!(
    hook.byte_ok.get(),
    "flushed scan did not stop at the byte budget"
  );
  assert!(
    hook.delete_flushed.get(),
    "the marker delete was not flushed into the transaction"
  );
  assert!(
    hook.delete_ok.get(),
    "a flushed delete did not hide its snapshot row"
  );
  assert_eq!(hook.attach_cnt.get(), 1);
  let meta = decode_meta(&raw_meta(&f, b"dst").unwrap()).unwrap();
  assert_eq!(meta.version, hook.version.get());
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 140);
}

#[test]
fn unresolved_commit_outcome_never_reclaims_the_published_version() {
  let f = seed_source();
  let expected = {
    let mut all = member_li("a", 1_200);
    all.extend(member_li("b", 1_500));
    sorted(all)
  };
  f.client.reset();
  f.cluster
    .inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
  f.cluster
    .inject_check_txn_status_error(KvError::RegionError("probe unavailable"));
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res = block_on(f.store.sunionstore(b"dst", &key_li));
  assert!(matches!(res, Err(Error::Kv(KvError::RegionError(_)))));
  let published_row_li = version_key_li(&f);
  assert!(!published_row_li.is_empty());
  assert_eq!(
    sorted(block_on(f.store.smembers(b"dst")).unwrap()),
    expected
  );
  let drained = drain_all(&f.store);
  assert_eq!(
    drained.task_cnt, 0,
    "an undetermined commit must not be queued for GC"
  );
  assert_eq!(version_key_li(&f), published_row_li);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 2_700);
}

#[test]
fn lost_commit_reply_recovered_by_primary_probe_publishes_once() {
  let f = seed_source();
  f.client.reset();
  f.cluster
    .inject_commit_reply_loss(KvError::RegionError("lost commit reply"));
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let cnt = block_on(f.store.sunionstore(b"dst", &key_li)).unwrap();
  assert_eq!(cnt, 2_700);
  assert_eq!(block_on(f.store.scard(b"dst")).unwrap(), 2_700);
  let published_row_li = version_key_li(&f);
  assert!(!published_row_li.is_empty());
  let drained = drain_all(&f.store);
  assert_eq!(drained.task_cnt, 0);
  assert_eq!(version_key_li(&f), published_row_li);
}

#[test]
fn concurrent_destination_write_during_stream_conflicts_and_reclaims() {
  let f = seed_source();
  block_on(f.store.sadd(b"dst", &[b"old".to_vec()])).unwrap();
  let before_row_li = version_key_li(&f);
  f.client.reset();
  f.client.race_write_at_flush(1, b"dst", b"concurrent");
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res = block_on(f.store.sunionstore(b"dst", &key_li));
  assert!(matches!(res, Err(Error::Kv(KvError::Conflict))));
  assert_eq!(
    sorted(block_on(f.store.smembers(b"dst")).unwrap()),
    sorted(vec![b"old".to_vec(), b"concurrent".to_vec()])
  );
  let drained = drain_all(&f.store);
  assert!(
    drained.task_cnt >= 1,
    "unpublished stream version was not queued for GC"
  );
  assert_eq!(
    version_key_li(&f),
    before_row_li,
    "failed stream left unpublished rows after GC"
  );
}

#[test]
fn cleanup_failure_keeps_the_original_business_error() {
  let f = seed_source();
  f.client.reset();
  f.client.state.borrow_mut().fail_flush_at = 2;
  f.cluster
    .inject_prewrite_error(KvError::RegionError("gc commit prewrite lost"));
  let key_li = vec![b"a".to_vec(), b"b".to_vec()];
  let res = block_on(f.store.sunionstore(b"dst", &key_li));
  let (original, cleanup) = match res {
    Err(Error::Cleanup { original, cleanup }) => (original, cleanup),
    Err(other) => panic!("expected a cleanup error, got {other:?}"),
    Ok(_) => panic!("expected the failing store to error"),
  };
  assert!(matches!(*original, Error::Kv(KvError::Conflict)));
  assert!(matches!(*cleanup, Error::Kv(KvError::RegionError(_))));
}
