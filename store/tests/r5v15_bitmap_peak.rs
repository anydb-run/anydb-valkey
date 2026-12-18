//! Peak heap bound of the `BITOP` source metadata plan.
//!
//! The allocator wrapper measures only allocations on the owning test thread
//! while `BITOP` loads source metadata, so a plan that keeps complete key and
//! metadata copies for every source exceeds the bound and fails.

use core::{cell::Cell, future::Future};
use std::alloc::{GlobalAlloc, Layout, System};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  BitOp, PhysDb, STRING_CHUNK_BYTES, SetCfg, ValkeyKeyspace, ValkeyMeta, ValkeyStore, ValkeyType,
  encode_meta, meta_key,
};
use hio::MockRuntime;

#[derive(Clone, Copy)]
struct AllocState {
  current: isize,
  peak: isize,
  base: isize,
}

thread_local! {
  static ALLOC_STATE: Cell<AllocState> = const {
    Cell::new(AllocState {
      current: 0,
      peak: 0,
      base: 0,
    })
  };
}

struct PeakAlloc;

fn size_delta(size: usize) -> isize {
  match isize::try_from(size) {
    Ok(value) => value,
    Err(_) => isize::MAX,
  }
}

fn record(delta: isize) {
  let outcome = ALLOC_STATE.try_with(|state| {
    let mut next = state.get();
    next.current = next.current.saturating_add(delta);
    if next.current > next.peak {
      next.peak = next.current;
    }
    state.set(next);
  });
  if outcome.is_err() {
    // Thread-local teardown disables accounting; the allocator must not panic.
  }
}

fn reset_peak() {
  let outcome = ALLOC_STATE.try_with(|state| {
    let current = state.get().current;
    state.set(AllocState {
      current,
      peak: current,
      base: current,
    });
  });
  if outcome.is_err() {
    // Thread-local teardown disables accounting; the reset is a no-op then.
  }
}

fn peak_bytes() -> usize {
  ALLOC_STATE
    .try_with(|state| {
      let snapshot = state.get();
      snapshot.peak.saturating_sub(snapshot.base)
    })
    .map_or(0, |delta| delta.max(0) as usize)
}

// SAFETY: every method forwards the exact layout and pointer to `System`, and
// the accounting state is thread-local.
unsafe impl GlobalAlloc for PeakAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    record(size_delta(layout.size()));
    // SAFETY: the caller upholds the allocator contract and forwards layout.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    record(size_delta(layout.size()));
    // SAFETY: the caller upholds the allocator contract and forwards layout.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    record(size_delta(layout.size()).saturating_neg());
    // SAFETY: the pointer and layout come from a previous allocation.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    record(size_delta(new_size).saturating_sub(size_delta(layout.size())));
    // SAFETY: the caller upholds the realloc contract and forwards arguments.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: PeakAlloc = PeakAlloc;

fn block_on<F: Future>(fut: F) -> F::Output {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn block_on_measure<F: Future>(fut: F) -> (F::Output, usize) {
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    reset_peak();
    let out = fut.await;
    let peak = peak_bytes();
    hio::yield_now().await;
    (out, peak)
  })
}

#[test]
fn bitop_long_key_plan_peak_stays_bounded() {
  const KEY_CNT: usize = 1_024;
  const KEY_LEN: usize = 8 * 1_024;
  const VALUE_LEN: usize = 1_024;
  const PEAK_MAX: usize = 6 * 1_024 * 1_024;
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store =
    ValkeyStore::new(client, keyspace.clone(), OrgId::new(1), DatabaseId::new(2)).unwrap();
  let phys = PhysDb::identity(2);
  let mut write_li = Vec::with_capacity(KEY_CNT);
  let mut src_li = Vec::with_capacity(KEY_CNT);
  for idx in 0..KEY_CNT {
    let mut key = format!("peak{idx:04}").into_bytes();
    key.resize(KEY_LEN, b'p');
    let version = u64::try_from(idx.saturating_add(1)).unwrap();
    let mut meta = ValkeyMeta::new(ValkeyType::String, version);
    meta.exact_len = i64::try_from(VALUE_LEN).unwrap();
    meta.ext_header = vec![0x5A_u8; VALUE_LEN];
    let physical = keyspace.pack(&meta_key(OrgId::new(1), phys, &key));
    write_li.push((physical, Some(encode_meta(&meta).unwrap())));
    src_li.push(key);
  }
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
  let (res, peak) = block_on_measure(store.bit_op(BitOp::Or, b"dst", &src_li));
  let len = res.unwrap();
  assert_eq!(len as usize, VALUE_LEN);
  assert_eq!(
    block_on(store.get(b"dst")).unwrap(),
    Some(vec![0x5A_u8; VALUE_LEN])
  );
  assert!(
    peak <= PEAK_MAX,
    "long-key bitmap plan peaked at {peak} bytes, above {PEAK_MAX}"
  );
}

#[test]
fn bitop_duplicate_inline_source_peak_stays_bounded() {
  const REPEAT_CNT: usize = 512;
  const PEAK_MAX: usize = 4 * 1_024 * 1_024;
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster, codec);
  let store = ValkeyStore::new(client, keyspace, OrgId::new(1), DatabaseId::new(2)).unwrap();
  let value = vec![0x5A_u8; STRING_CHUNK_BYTES];
  block_on(store.set(b"big", &value, SetCfg::default())).unwrap();
  let src_li = vec![b"big".to_vec(); REPEAT_CNT];
  let (res, peak) = block_on_measure(store.bit_op(BitOp::Or, b"dst", &src_li));
  let len = res.unwrap();
  assert_eq!(len as usize, STRING_CHUNK_BYTES);
  assert_eq!(block_on(store.get(b"dst")).unwrap(), Some(value));
  assert!(
    peak <= PEAK_MAX,
    "duplicate inline bitmap plan peaked at {peak} bytes, above {PEAK_MAX}"
  );
}
