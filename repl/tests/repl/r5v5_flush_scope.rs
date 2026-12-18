//! Outbound stream rebuilds after a database-map or org-generation change.

use std::slice;

use anydb_base::{DatabaseId, OrgId, Tso};
use anydb_cdc::CdcChange;
use anydb_engine_spi::{CdcOrigin, ChangeOp};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{OutboundPlane, ReplScope};
use anydb_valkey_store::{PhysDb, ValkeyMeta, ValkeyType, encode_meta, meta_key};

fn meta_change(key: Vec<u8>, value: Vec<u8>, commit_ts: u64) -> CdcChange {
  CdcChange {
    op: ChangeOp::Put,
    key,
    value: Some(value),
    old_value: None,
    start_ts: Tso::ZERO,
    commit_ts: Tso::new(commit_ts),
    origin: CdcOrigin::Local,
  }
}

fn meta_value(version: u64, value: &[u8]) -> Vec<u8> {
  encode_meta(&ValkeyMeta {
    kind: ValkeyType::String,
    version,
    expire_at_ms: 0,
    encoding: 0,
    len_mode: 0,
    exact_len: i64::try_from(value.len()).expect("length"),
    ext_header: value.to_vec(),
  })
  .expect("metadata")
}

#[test]
fn physical_scope_change_rebuilds_stream_and_drops_old_rows() {
  let org = OrgId::new(1);
  let db = DatabaseId::new(2);
  let scope = ReplScope::new(org, db);
  let old_phys = PhysDb::identity(2).with_gen(0);
  let new_phys = PhysDb::identity(2).with_gen(1);
  let mut plane = OutboundPlane::new();
  assert!(
    plane
      .ensure(scope, old_phys, RespVersion::Resp2)
      .expect("create old stream")
  );
  assert!(
    !plane
      .ensure(scope, old_phys, RespVersion::Resp2)
      .expect("same scope")
  );
  let old_change = meta_change(meta_key(org, old_phys, b"k"), meta_value(7, b"old"), 20);
  assert_eq!(
    plane
      .append_batch(20, slice::from_ref(&old_change))
      .expect("old"),
    1
  );

  assert!(
    plane
      .ensure(scope, new_phys, RespVersion::Resp2)
      .expect("rebuild new stream")
  );
  assert_eq!(
    plane.append_batch(21, &[old_change]).expect("old ignored"),
    0,
    "rows of the retired generation must not reach the rebuilt stream"
  );
  let new_change = meta_change(meta_key(org, new_phys, b"k"), meta_value(8, b"new"), 22);
  assert_eq!(
    plane
      .append_batch(22, slice::from_ref(&new_change))
      .expect("new"),
    1
  );
  assert!(plane.resolved_ts(scope).is_some());
}

#[test]
fn invalidation_drops_db_and_org_streams() {
  let org = OrgId::new(1);
  let db0 = ReplScope::new(org, DatabaseId::new(0));
  let db1 = ReplScope::new(org, DatabaseId::new(1));
  let other_org = ReplScope::new(OrgId::new(2), DatabaseId::new(0));
  let phys = PhysDb::identity(0);
  let mut plane = OutboundPlane::new();
  for scope in [db0, db1, other_org] {
    assert!(
      plane
        .ensure(scope, phys, RespVersion::Resp2)
        .expect("create stream")
    );
  }
  assert!(plane.invalidate_scope(db0));
  assert!(!plane.invalidate_scope(db0));
  assert_eq!(plane.resolved_ts(db0), None);
  assert!(plane.resolved_ts(db1).is_some());
  assert_eq!(plane.invalidate_org(org), 1);
  assert_eq!(plane.resolved_ts(db1), None);
  assert!(plane.resolved_ts(other_org).is_some());
  plane.clear();
  assert_eq!(plane.resolved_ts(other_org), None);
}
