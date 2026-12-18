//! Physical anti-loop persistence of inbound Valkey replication batches.

use anydb_base::{DatabaseId, EngineKind, OrgId, Tso};
use anydb_engine_spi::{CdcOrigin, LogicalBatch, LogicalMutation, MutationChange, ReplSourceSpi};
use anydb_kv::{CdcPollReq, CdcSource};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_repl::{REPL_SOURCE_TAG, ReplPos, ValkeyReplSource, source_tag};
use anydb_valkey_store::{
  PhysDb, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType, encode_meta, meta_key,
};
use hio::MockRuntime;
use hio_sync::AbortSource;

fn org() -> OrgId {
  OrgId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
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
  .unwrap()
}

fn store(cluster: &MockCluster) -> ValkeyStore<MockTiKvClient> {
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  ValkeyStore::new(client, keyspace, org(), db()).unwrap()
}

#[test]
fn tagged_batch_lands_physically_and_is_loop_filtered() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut source = ValkeyReplSource::new(store(&cluster), ReplPos::default());
    let key = meta_key(org(), phys(), b"user:1");
    let value = string_meta(9, b"persisted");
    let mutation = LogicalMutation {
      key: &key,
      change: MutationChange::Put(&value),
      old_value: None,
      start_ts: Tso::new(1),
      commit_ts: Tso::new(2),
      origin: CdcOrigin::Replica(source_tag()),
    };
    let batch = LogicalBatch {
      engine: EngineKind::Valkey,
      resolved_ts: Tso::new(30),
      mutation_li: &[mutation],
    };
    let source_token = AbortSource::new();
    let checkpoint = source
      .apply_batch(&batch, &source_token.token())
      .await
      .expect("tagged batch commits");
    assert_eq!(checkpoint.offset, 30);
    assert_eq!(
      source
        .store()
        .get(b"user:1")
        .await
        .expect("read committed key"),
      Some(b"persisted".to_vec())
    );

    let codec = cluster.codec("anydb").unwrap();
    let (start, end) = codec.mce_bound();
    let filtered = cluster
      .poll_commit(CdcPollReq {
        observed_start: start.clone(),
        observed_end: end.clone(),
        checkpoint_ts: 0,
        filter_loop: true,
        extra_op_old_value: false,
      })
      .await
      .expect("filtered poll");
    assert!(
      filtered.row_li.is_empty(),
      "an inbound write must never echo into an outbound feed"
    );
    let unfiltered = cluster
      .poll_commit(CdcPollReq {
        observed_start: start,
        observed_end: end,
        checkpoint_ts: 0,
        filter_loop: false,
        extra_op_old_value: false,
      })
      .await
      .expect("unfiltered poll");
    assert!(
      unfiltered
        .row_li
        .iter()
        .any(|row| row.txn_source == u64::from(REPL_SOURCE_TAG)),
      "the physical commit must carry the inbound replica txn_source"
    );
  });
}

#[test]
fn untagged_batch_is_rejected_without_writing() {
  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut source = ValkeyReplSource::new(store(&cluster), ReplPos::default());
    let key = meta_key(org(), phys(), b"user:2");
    let value = string_meta(3, b"rejected");
    let mutation = LogicalMutation {
      key: &key,
      change: MutationChange::Put(&value),
      old_value: None,
      start_ts: Tso::new(1),
      commit_ts: Tso::new(2),
      origin: CdcOrigin::Local,
    };
    let batch = LogicalBatch {
      engine: EngineKind::Valkey,
      resolved_ts: Tso::new(30),
      mutation_li: &[mutation],
    };
    let source_token = AbortSource::new();
    assert!(
      source
        .apply_batch(&batch, &source_token.token())
        .await
        .is_err()
    );
    assert_eq!(
      source.store().get(b"user:2").await.expect("read key"),
      None,
      "a rejected batch must not reach the physical store"
    );
    assert_eq!(source.checkpoint().offset, 0);
  });
}

#[test]
fn cpu_limit_stops_replication_batch_replay() {
  use core::cell::Cell;
  use std::num::NonZeroU32;

  use anydb_base::{
    Error as BaseError,
    cpu::{CpuClock, CpuMeter},
  };

  struct StepClock;

  thread_local! {
    static TICK: Cell<u64> = const { Cell::new(0) };
  }

  impl CpuClock for StepClock {
    fn thread_ns() -> anydb_base::Result<u64> {
      TICK.with(|tick| {
        let next = tick.get().saturating_add(1_000_000);
        tick.set(next);
        Ok(next)
      })
    }
  }

  let runtime = MockRuntime::new().expect("mock runtime");
  runtime.block_on(async {
    let cluster = MockCluster::new();
    let mut source = ValkeyReplSource::new(store(&cluster), ReplPos::default());
    let key_li: Vec<Vec<u8>> = (0..16_u64)
      .map(|idx| meta_key(org(), phys(), format!("user:{idx}").as_bytes()))
      .collect();
    let value_li: Vec<Vec<u8>> = (0..16_u64).map(|idx| string_meta(idx + 1, b"v")).collect();
    let mutation_li: Vec<LogicalMutation<'_>> = key_li
      .iter()
      .zip(&value_li)
      .map(|(key, value)| LogicalMutation {
        key,
        change: MutationChange::Put(value),
        old_value: None,
        start_ts: Tso::new(1),
        commit_ts: Tso::new(2),
        origin: CdcOrigin::Replica(source_tag()),
      })
      .collect();
    let batch = LogicalBatch {
      engine: EngineKind::Valkey,
      resolved_ts: Tso::new(9),
      mutation_li: &mutation_li,
    };
    let source_token = AbortSource::new();
    let mut meter = CpuMeter::with_clock::<StepClock>(NonZeroU32::new(1));
    let err = meter
      .track(async { source.apply_batch(&batch, &source_token.token()).await })
      .await
      .unwrap()
      .unwrap_err();
    assert!(matches!(err, BaseError::CpuLimit), "{err:?}");
    assert!(meter.used_ns() >= 1_000_000);
    assert_eq!(source.checkpoint().offset, 0);
  });
}
