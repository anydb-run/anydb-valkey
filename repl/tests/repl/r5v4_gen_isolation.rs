use anydb_base::{DatabaseId, EngineKind, OrgId, TimeoutBudget, Tso};
use anydb_engine_spi::{CdcOrigin, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{OutboundCfg, ValkeyReplSink};
use anydb_valkey_store::{PhysDb, ValkeyMeta, ValkeyType, encode_meta, meta_key};
use hio::MockRuntime;
use hio_sync::AbortSource;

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
  .unwrap()
}

#[test]
fn repl_sink_filters_mutations_by_org_generation() {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let oid = OrgId::new(1);
    let phys_gen6 = PhysDb::identity(2).with_gen(6);
    let phys_gen7 = PhysDb::identity(2).with_gen(7);
    let mut sink = ValkeyReplSink::new(OutboundCfg::new(
      oid,
      DatabaseId::new(2),
      phys_gen7,
      RespVersion::Resp2,
    ));

    let k_gen6 = meta_key(oid, phys_gen6, b"old:k");
    let k_gen7 = meta_key(oid, phys_gen7, b"new:k");
    let v_gen6 = string_meta(5, b"stale");
    let v_gen7 = string_meta(6, b"live");
    let mutation_li = [
      LogicalMutation {
        key: &k_gen6,
        change: MutationChange::Put(&v_gen6),
        old_value: None,
        start_ts: Tso::new(1),
        commit_ts: Tso::new(2),
        origin: CdcOrigin::Local,
      },
      LogicalMutation {
        key: &k_gen7,
        change: MutationChange::Put(&v_gen7),
        old_value: None,
        start_ts: Tso::new(1),
        commit_ts: Tso::new(2),
        origin: CdcOrigin::Local,
      },
    ];
    let batch = LogicalBatch {
      engine: EngineKind::Valkey,
      resolved_ts: Tso::new(9),
      mutation_li: &mutation_li,
    };
    let abort = AbortSource::new().token();
    let frame = sink
      .encode_batch(&batch, TimeoutBudget::empty(), &abort)
      .await
      .unwrap()
      .expect("gen 7 mutation must produce outbound frame");
    assert_eq!(frame.mutation_cnt, 2);
    let wire = String::from_utf8_lossy(&frame.bytes);
    assert!(wire.contains("new:k"));
    assert!(!wire.contains("old:k"));
  });
}
