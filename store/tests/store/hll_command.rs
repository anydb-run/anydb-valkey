use core::{cell::RefCell, ops::Range};

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, HLL_DENSE_BYTES, HLL_ENC_DENSE, HLL_ENC_SPARSE, SetCfg, ValkeyKeyspace, ValkeyStore,
};

use super::fixture::{Fixture, block_on, chunk_value, db, fixture, meta_of, now_ms, org, store};

thread_local! {
  static RACE: RefCell<Option<RacePlan>> = const { RefCell::new(None) };
}

/// One armed interruption of a `PFCOUNT` cache write.
struct RacePlan {
  cluster: MockCluster,
  keyspace: ValkeyKeyspace,
  armed: bool,
}

/// Clock that commits a concurrent `PFADD` on the first read of a `PFCOUNT`.
///
/// `PFCOUNT` reads the sketch from a snapshot and later re-reads its metadata
/// in a fresh transaction before caching the estimate. Firing the add from the
/// clock hook runs it exactly between those two reads, so the cache write sees
/// registers that no longer match the observed snapshot.
fn racy_now() -> u64 {
  let fired = RACE.with(|slot| {
    let mut slot = slot.borrow_mut();
    match slot.as_mut() {
      Some(plan) if plan.armed => {
        plan.armed = false;
        true
      }
      _ => false,
    }
  });
  if fired {
    let (cluster, keyspace) = RACE.with(|slot| {
      let slot = slot.borrow();
      let plan = slot.as_ref().expect("armed race plan");
      (plan.cluster.clone(), plan.keyspace.clone())
    });
    let codec = cluster.codec("anydb").unwrap();
    let client = MockTiKvClient::new(cluster, codec);
    let store = ValkeyStore::new(client, keyspace, org(), db())
      .unwrap()
      .with_clock(now_ms);
    block_on(store.pfadd(b"hll", &[b"beta".to_vec()])).unwrap();
  }
  now_ms()
}

fn item_li(range: Range<u64>, salt: u64) -> Vec<Vec<u8>> {
  range
    .map(|idx| {
      let mut raw = Vec::with_capacity(16);
      raw.extend_from_slice(&salt.to_be_bytes());
      raw.extend_from_slice(&idx.to_be_bytes());
      raw
    })
    .collect()
}

fn add_many(store: &ValkeyStore<MockTiKvClient>, key: &[u8], range: Range<u64>, salt: u64) {
  const BATCH: usize = 1_000;
  let mut items = item_li(0..BATCH as u64, salt);
  block_on(async {
    let end = range.end;
    for start in range.step_by(BATCH) {
      let len = (end - start).min(BATCH as u64) as usize;
      let batch = &mut items[..len];
      for (item, idx) in batch.iter_mut().zip(start..) {
        item[8..].copy_from_slice(&idx.to_be_bytes());
      }
      store.pfadd(key, batch).await.unwrap();
      hio::yield_now().await;
    }
  });
}

fn relative_error(estimate: u64, expected: u64) -> f64 {
  (estimate as f64 - expected as f64).abs() / expected as f64
}

#[test]
fn pfadd_and_pfcount_roundtrip() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let one = vec![b"alpha".to_vec()];
  assert!(block_on(store.pfadd(b"hll", &one)).unwrap());
  assert!(!block_on(store.pfadd(b"hll", &one)).unwrap());
  let count = block_on(store.pfcount(&[b"hll".to_vec()])).unwrap();
  assert_eq!(count, 1);
  assert!(meta_of(&cluster, &keyspace, b"hll").is_some());
  assert!(block_on(store.pfadd(b"empty", &[])).unwrap());
  assert_eq!(block_on(store.pfcount(&[b"empty".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(store.pfcount(&[b"absent".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(store.pfcount(&[])).unwrap(), 0);
}

#[test]
fn concurrent_pfadd_rejects_the_stale_estimate() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(racy_now);
  RACE.with(|slot| {
    *slot.borrow_mut() = Some(RacePlan {
      cluster: cluster.clone(),
      keyspace: keyspace.clone(),
      armed: false,
    });
  });

  block_on(store.pfadd(b"hll", &[b"alpha".to_vec()])).unwrap();
  RACE.with(|slot| slot.borrow_mut().as_mut().unwrap().armed = true);
  let observed = block_on(store.pfcount(&[b"hll".to_vec()])).unwrap();
  assert_eq!(observed, 1);
  // The interleaved add rewrote the registers, so the estimate computed from
  // the older snapshot must not be persisted.
  assert_eq!(meta_of(&cluster, &keyspace, b"hll").unwrap().exact_len, -1);
  let fresh = block_on(store.pfcount(&[b"hll".to_vec()])).unwrap();
  assert_eq!(fresh, 2);
  assert_eq!(meta_of(&cluster, &keyspace, b"hll").unwrap().exact_len, 2);
  RACE.with(|slot| *slot.borrow_mut() = None);
}

#[test]
fn sparse_sketch_promotes_to_inline_dense() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  add_many(&store, b"hll", 0..2_000, 7);
  let meta = meta_of(&cluster, &keyspace, b"hll").unwrap();
  assert_eq!(meta.encoding_tag(), HLL_ENC_DENSE);
  assert_eq!(meta.ext_header.len(), HLL_DENSE_BYTES);
  for idx in 0..3 {
    assert!(chunk_value(&cluster, &keyspace, meta.version, idx).is_none());
  }
  let extra_li = item_li(5_000..5_100, 7);
  assert!(block_on(store.pfadd(b"hll", &extra_li)).unwrap());
  let next_meta = meta_of(&cluster, &keyspace, b"hll").unwrap();
  assert_eq!(next_meta.version, meta.version);
  assert_eq!(next_meta.ext_header.len(), HLL_DENSE_BYTES);
  let count = block_on(store.pfcount(&[b"hll".to_vec()])).unwrap();
  assert!(relative_error(count, 2_100) < 0.03);
  // PFCOUNT persists the estimate and a later call reads the cache.
  assert_eq!(
    meta_of(&cluster, &keyspace, b"hll").unwrap().exact_len,
    i64::try_from(count).unwrap()
  );
  assert_eq!(block_on(store.pfcount(&[b"hll".to_vec()])).unwrap(), count);
}

#[test]
fn small_sketch_stays_sparse_inline() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  block_on(store.pfadd(b"hll", &[b"only".to_vec()])).unwrap();
  let meta = meta_of(&cluster, &keyspace, b"hll").unwrap();
  assert_eq!(meta.encoding_tag(), HLL_ENC_SPARSE);
  assert!(!meta.ext_header.is_empty());
  assert!(chunk_value(&cluster, &keyspace, meta.version, 0).is_none());
}

#[test]
fn pfcount_merges_multi_key_without_mutating_inputs() {
  let store = store();
  add_many(&store, b"left", 0..3_000, 1);
  add_many(&store, b"right", 1_500..4_500, 1);
  let left = block_on(store.pfcount(&[b"left".to_vec()])).unwrap();
  let right = block_on(store.pfcount(&[b"right".to_vec()])).unwrap();
  let union = block_on(store.pfcount(&[b"left".to_vec(), b"right".to_vec()])).unwrap();
  assert!(relative_error(union, 4_500) < 0.03);
  assert!(union >= left.max(right));
  assert_eq!(block_on(store.pfcount(&[b"left".to_vec()])).unwrap(), left);
  assert_eq!(
    block_on(store.pfcount(&[b"right".to_vec()])).unwrap(),
    right
  );
  let with_missing =
    block_on(store.pfcount(&[b"left".to_vec(), b"absent".to_vec(), b"right".to_vec()])).unwrap();
  assert_eq!(with_missing, union);
}

#[test]
fn pfmerge_unions_and_overwrites_the_destination() {
  let store = store();
  add_many(&store, b"left", 0..2_000, 2);
  add_many(&store, b"right", 1_000..3_000, 2);
  let left_count = block_on(store.pfcount(&[b"left".to_vec()])).unwrap();
  block_on(store.pfmerge(b"dst", &[b"left".to_vec(), b"right".to_vec()])).unwrap();
  let merged = block_on(store.pfcount(&[b"dst".to_vec()])).unwrap();
  assert!(relative_error(merged, 3_000) < 0.03);
  assert_eq!(
    block_on(store.pfcount(&[b"left".to_vec()])).unwrap(),
    left_count
  );

  block_on(store.pfmerge(b"dst", &[b"left".to_vec()])).unwrap();
  let again = block_on(store.pfcount(&[b"dst".to_vec()])).unwrap();
  assert_eq!(again, merged);

  block_on(store.pfmerge(b"empty", &[])).unwrap();
  assert_eq!(block_on(store.pfcount(&[b"empty".to_vec()])).unwrap(), 0);
}

#[test]
fn pfmerge_rejects_non_hll_keys() {
  let store = store();
  block_on(store.set(b"text", b"plain", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.pfmerge(b"dst", &[b"text".to_vec()])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(store.pfmerge(b"text", &[])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(store.pfadd(b"text", &[b"x".to_vec()])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(store.pfcount(&[b"text".to_vec()])),
    Err(Error::WrongType)
  ));
}

#[test]
fn ttl_survives_updates() {
  let store = store();
  block_on(store.pfadd(b"hll", &[b"a".to_vec()])).unwrap();
  assert!(block_on(store.expire(b"hll", 60)).unwrap());
  assert!(block_on(store.pttl(b"hll")).unwrap() > 0);
  assert!(block_on(store.pfadd(b"hll", &[b"b".to_vec()])).unwrap());
  assert!(block_on(store.pttl(b"hll")).unwrap() > 0);
}

#[test]
fn del_drops_inline_dense_without_gc() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  add_many(&store, b"hll", 0..2_000, 3);
  let version = meta_of(&cluster, &keyspace, b"hll").unwrap().version;
  assert_eq!(block_on(store.del(&[b"hll".to_vec()])).unwrap(), 1);
  assert!(meta_of(&cluster, &keyspace, b"hll").is_none());
  for idx in 0..3 {
    assert!(chunk_value(&cluster, &keyspace, version, idx).is_none());
  }
  let drain = block_on(store.drain_gc(8)).unwrap();
  assert_eq!(drain.task_cnt, 0);
}

#[test]
fn estimate_stays_within_one_percent() {
  let store = store();
  // The same 20 input streams grow through all three checkpoints.
  const SAMPLES: u64 = 20;
  let mut start = 0;
  for size in [10_000_u64, 50_000, 100_000] {
    let mut sum = 0.0;
    let mut squares = 0.0;
    for salt in 0..SAMPLES {
      let keys = [format!("hll{salt}").into_bytes()];
      add_many(&store, &keys[0], start..size, salt + 11);
      let estimate = block_on(store.pfcount(&keys)).unwrap();
      let error = relative_error(estimate, size);
      sum += error;
      squares += error * error;
    }
    let mean = sum / SAMPLES as f64;
    let rms = (squares / SAMPLES as f64).sqrt();
    assert!(mean < 0.01, "size {size} mean error {mean}");
    assert!(rms < 0.01, "size {size} rms error {rms}");
    start = size;
  }
}
