//! Transaction primary and commit semantics of small and empty `BITOP` results.

use anydb_valkey_store::{
  BitOp, Error, STRING_CHUNK_BYTES, SetCfg, chunk_key, decode_meta, meta_key, parse_version_key,
};

use super::{
  fixture::{block_on, now_ms, org, phys, set_now},
  probe_support::{ProbeFixture, drain_all, probe_fixture, raw_meta, version_key_li},
};

/// Version of one stored key.
fn meta_version(f: &ProbeFixture, key: &[u8]) -> u64 {
  decode_meta(&raw_meta(f, key).unwrap()).unwrap().version
}

#[test]
fn bitop_single_chunk_primary_targets_destination_with_expired_source() {
  let f = probe_fixture();
  let base = now_ms();
  block_on(f.store.set(b"live", &[0x0F], SetCfg::default())).unwrap();
  block_on(f.store.set(b"dst", b"old", SetCfg::default())).unwrap();
  let gone = vec![0xA5_u8; 2 * STRING_CHUNK_BYTES + 13];
  block_on(f.store.set(b"gone", &gone, SetCfg::default())).unwrap();
  let gone_version = meta_version(&f, b"gone");
  block_on(f.store.pexpire(b"gone", 1)).unwrap();
  set_now(base + 2);
  f.client.reset();
  let src_li = vec![b"gone".to_vec(), b"live".to_vec()];
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap();
  assert_eq!(len, 1);
  let meta_logical = meta_key(org(), phys(), b"dst");
  let state = f.client.state.borrow();
  assert_eq!(
    state.prewrite_primary_li.first(),
    Some(&meta_logical),
    "single-chunk commit primary drifted away from the destination"
  );
  assert_eq!(
    state.prewrite_key_li.first(),
    Some(&meta_logical),
    "destination metadata was not the first committed mutation"
  );
  assert_eq!(state.flush_req_cnt, 0);
  drop(state);
  assert_eq!(
    block_on(f.store.get(b"dst")).unwrap(),
    Some(vec![0x0F]),
    "expired source contributed bytes to the result"
  );
  assert!(raw_meta(&f, b"gone").is_none());
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert!(
    version_key_li(&f).iter().all(|key| !matches!(
      parse_version_key(key),
      Some(parsed) if parsed.version == gone_version
    )),
    "expired source rows survived the commit"
  );
}

#[test]
fn bitop_empty_result_primary_targets_destination_with_expired_source() {
  let f = probe_fixture();
  let base = now_ms();
  let gone = vec![0x5A_u8; 2 * STRING_CHUNK_BYTES + 13];
  block_on(f.store.set(b"gone", &gone, SetCfg::default())).unwrap();
  let gone_version = meta_version(&f, b"gone");
  block_on(f.store.pexpire(b"gone", 1)).unwrap();
  set_now(base + 2);
  f.client.reset();
  let src_li = vec![b"gone".to_vec()];
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &src_li)).unwrap();
  assert_eq!(len, 0);
  let meta_logical = meta_key(org(), phys(), b"dst");
  let state = f.client.state.borrow();
  assert_eq!(
    state.prewrite_primary_li.first(),
    Some(&meta_logical),
    "empty-result commit primary drifted away from the destination"
  );
  assert_eq!(
    state.prewrite_key_li.first(),
    Some(&meta_logical),
    "destination metadata was not the first committed mutation"
  );
  assert_eq!(state.flush_req_cnt, 0);
  drop(state);
  assert!(raw_meta(&f, b"dst").is_none());
  assert!(block_on(f.store.get(b"dst")).unwrap().is_none());
  assert!(raw_meta(&f, b"gone").is_none());
  assert!(drain_all(&f.store).task_cnt >= 1);
  assert!(
    version_key_li(&f).iter().all(|key| !matches!(
      parse_version_key(key),
      Some(parsed) if parsed.version == gone_version
    )),
    "expired source rows survived the empty-result commit"
  );
  f.client.reset();
  assert!(matches!(
    block_on(f.store.bit_op(BitOp::Or, b"dst", &[b"absent".to_vec()])),
    Ok(0)
  ));
  let state = f.client.state.borrow();
  assert_eq!(
    state.prewrite_primary_li.len(),
    0,
    "empty no-op opened a transaction"
  );
  assert_eq!(state.commit_req_cnt, 0, "empty no-op committed a tombstone");
}

#[test]
fn bitop_first_window_corrupt_chunk_keeps_error_and_queues_no_gc() {
  let f = probe_fixture();
  block_on(f.store.set(b"dst", b"old", SetCfg::default())).unwrap();
  let source = vec![0x3C_u8; 2 * STRING_CHUNK_BYTES];
  block_on(f.store.set(b"a", &source, SetCfg::default())).unwrap();
  let source_version = meta_version(&f, b"a");
  let row_key = f
    .keyspace
    .pack(&chunk_key(org(), phys(), source_version, 0));
  let start_ts = f.cluster.tso_one();
  let commit_ts = f.cluster.tso_one();
  f.cluster
    .commit_write(vec![(row_key, Some(vec![0_u8; 7]))], start_ts, commit_ts, 0);
  let meta_before = raw_meta(&f, b"dst");
  let row_li_before = version_key_li(&f);
  f.client.reset();
  let res = block_on(f.store.bit_op(BitOp::Or, b"dst", &[b"a".to_vec()]));
  assert!(
    matches!(res, Err(Error::CorruptChunk)),
    "first-window corruption error was not preserved: {res:?}"
  );
  let state = f.client.state.borrow();
  assert_eq!(state.flush_req_cnt, 0, "corrupt first window flushed rows");
  assert_eq!(state.prewrite_primary_li.len(), 0);
  assert_eq!(state.commit_req_cnt, 0);
  drop(state);
  assert_eq!(
    drain_all(&f.store).task_cnt,
    0,
    "first-window failure queued a phantom version GC task"
  );
  assert_eq!(raw_meta(&f, b"dst"), meta_before);
  assert_eq!(version_key_li(&f), row_li_before);
}

#[test]
fn bitop_streamed_primary_stays_on_destination_metadata() {
  let f = probe_fixture();
  let value_len = 20 * STRING_CHUNK_BYTES + 7;
  let value = vec![0x5A_u8; value_len];
  block_on(f.store.set(b"src", &value, SetCfg::default())).unwrap();
  block_on(f.store.set(b"dst", b"old", SetCfg::default())).unwrap();
  f.client.reset();
  let len = block_on(f.store.bit_op(BitOp::Or, b"dst", &[b"src".to_vec()])).unwrap();
  assert_eq!(len as usize, value_len);
  assert_eq!(block_on(f.store.get(b"dst")).unwrap(), Some(value));
  let meta_logical = meta_key(org(), phys(), b"dst");
  let state = f.client.state.borrow();
  assert!(
    state.flush_req_cnt >= 2,
    "streamed target flushed {} batches instead of multiple blocks",
    state.flush_req_cnt
  );
  assert!(!state.flush_primary_li.is_empty());
  assert!(
    state
      .flush_primary_li
      .iter()
      .all(|primary| primary == &meta_logical),
    "a streamed flush primary drifted away from the destination metadata"
  );
  assert_eq!(
    state.prewrite_primary_li.last(),
    Some(&meta_logical),
    "the final commit primary drifted away from the destination metadata"
  );
  assert_eq!(
    state.commit_req_cnt, 1,
    "streamed target committed more than once"
  );
}
