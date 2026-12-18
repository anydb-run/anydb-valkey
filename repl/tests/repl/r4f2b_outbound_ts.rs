//! Commit-timestamp alignment for `OutboundPlane` replication acknowledgements.

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_cdc::CdcChange;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{OutboundPlane, ReplScope};
use anydb_valkey_store::{PhysDb, ValkeyMeta, ValkeyType, encode_meta, meta_key};

fn scope() -> ReplScope {
  ReplScope::new(OrgId::new(7), DatabaseId::new(0))
}

fn string_meta(version: u64, value: &[u8]) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: value.len() as i64,
    ext_header: value.to_vec(),
  })
  .expect("encode string meta")
}

fn put_change(key: &[u8], value: &[u8], commit_ts: u64) -> CdcChange {
  let phys = PhysDb::identity(0);
  CdcChange::put(
    meta_key(OrgId::new(7), phys, key),
    string_meta(commit_ts, value),
    Tso::new(commit_ts.saturating_sub(1)),
    Tso::new(commit_ts),
  )
}

#[test]
fn frozen_projection_and_partial_ack_do_not_satisfy_newer_commit_ts() {
  let mut plane = OutboundPlane::new();
  let sc = scope();
  plane
    .ensure(sc, PhysDb::identity(0), RespVersion::Resp2)
    .expect("ensure scope");
  assert!(plane.attach(sc, 101, "127.0.0.1", 6380));

  let change_first = put_change(b"k1", b"val1", 100);
  let (applied, prog_li) = plane
    .append_batch_prog(100, &[change_first])
    .expect("append ts 100");
  assert_eq!(applied, 1);
  assert_eq!(prog_li, vec![sc]);

  let off_first = plane
    .target_offset_for_ts(sc, 100)
    .expect("target offset for ts 100");
  assert!(off_first > 0);
  assert_eq!(plane.count_acked_at_ts(sc, 100), Some(0));
  assert!(plane.ack_client(101, off_first));
  assert_eq!(plane.count_acked_at_ts(sc, 100), Some(1));
  assert_eq!(plane.replica_ack_ts_li(sc), vec![100]);

  // Write commit_ts = 200 exists in KV, while CDC projection is still frozen at 100.
  assert_eq!(plane.target_offset_for_ts(sc, 200), None);
  assert_eq!(plane.count_acked_at_ts(sc, 200), Some(0));

  // Unrelated empty resolved_ts tick still below 200 leaves target unresolved.
  let (_, prog_li) = plane
    .append_batch_prog(150, &[])
    .expect("append resolved 150");
  assert_eq!(prog_li, vec![sc]);
  assert_eq!(plane.count_acked_at_ts(sc, 200), Some(0));

  // Projection resumes and emits commit_ts = 200, but replica has only acked off_first.
  let change_second = put_change(b"k2", b"val2", 200);
  let (applied, prog_li) = plane
    .append_batch_prog(200, &[change_second])
    .expect("append ts 200");
  assert_eq!(applied, 1);
  assert_eq!(prog_li, vec![sc]);

  let off_second = plane
    .target_offset_for_ts(sc, 200)
    .expect("target offset for ts 200");
  assert!(off_second > off_first);
  assert_eq!(plane.count_acked_at_ts(sc, 200), Some(0));

  // Partial ACK one byte shy of off_second still returns 0.
  assert!(plane.ack_client(101, off_second - 1));
  assert_eq!(plane.count_acked_at_ts(sc, 200), Some(0));
  assert_eq!(plane.replica_ack_ts_li(sc), vec![199]);

  // Exact end offset of ts 200 satisfies count_acked_at_ts(200).
  assert!(plane.ack_client(101, off_second));
  assert_eq!(plane.count_acked_at_ts(sc, 200), Some(1));
  assert_eq!(plane.replica_ack_ts_li(sc), vec![200]);
}

#[test]
fn commit_without_frames_resolves_after_watermark_reaches_target_ts() {
  let mut plane = OutboundPlane::new();
  let sc = scope();
  plane
    .ensure(sc, PhysDb::identity(0), RespVersion::Resp2)
    .expect("ensure scope");
  assert!(plane.attach(sc, 201, "127.0.0.1", 6381));

  let change_first = put_change(b"base", b"v1", 50);
  plane
    .append_batch_prog(50, &[change_first])
    .expect("append ts 50");
  let off_first = plane.target_offset_for_ts(sc, 50).expect("offset ts 50");
  assert!(plane.ack_client(201, off_first));

  // Suppose ts 80 produced zero RESP frames (watermark jumps to 90 without ts 80 commit entry).
  assert_eq!(plane.count_acked_at_ts(sc, 80), Some(0));
  plane
    .append_batch_prog(90, &[])
    .expect("advance watermark to 90");
  assert_eq!(plane.target_offset_for_ts(sc, 80), Some(off_first));
  assert_eq!(plane.count_acked_at_ts(sc, 80), Some(1));
  assert_eq!(plane.replica_ack_ts_li(sc), vec![90]);
}

#[test]
fn target_ts_zero_and_replica_disconnect_behave_cleanly() {
  let mut plane = OutboundPlane::new();
  let sc = scope();
  plane
    .ensure(sc, PhysDb::identity(0), RespVersion::Resp2)
    .expect("ensure scope");
  assert!(plane.attach(sc, 301, "127.0.0.1", 6382));

  assert_eq!(plane.target_offset_for_ts(sc, 0), Some(0));
  assert_eq!(plane.count_acked_at_ts(sc, 0), Some(1));

  let change = put_change(b"k", b"v", 120);
  plane
    .append_batch_prog(120, &[change])
    .expect("append ts 120");
  let off = plane.target_offset_for_ts(sc, 120).expect("offset ts 120");
  assert_eq!(plane.count_acked_at_ts(sc, 120), Some(0));
  assert!(plane.ack_client(301, off));
  assert_eq!(plane.count_acked_at_ts(sc, 120), Some(1));

  assert!(plane.detach_client(301));
  assert_eq!(plane.count_acked_at_ts(sc, 120), Some(0));
  assert!(plane.replica_ack_ts_li(sc).is_empty());
}
