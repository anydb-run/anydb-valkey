use core::{cell::Cell, future::Future};
use std::alloc::{GlobalAlloc, Layout, System};

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  GeoAddCfg, GeoFrom, GeoItem, GeoSearchCfg, GeoShape, GeoSort, GeoUnit, ValkeyKeyspace,
  ValkeyStore, geo_decode, geo_encode,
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
  // Thread-local teardown disables accounting; the reset is a no-op then.
  if outcome.is_err() {}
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

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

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

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace, OrgId::new(1), DatabaseId::new(2))
    .unwrap()
    .with_clock(now_ms);
  Fixture { store, cluster }
}

fn store() -> ValkeyStore<MockTiKvClient> {
  fixture().store
}

fn item(lon: f64, lat: f64, member: Vec<u8>) -> GeoItem {
  GeoItem { lon, lat, member }
}

fn add(store: &ValkeyStore<MockTiKvClient>, key: &[u8], item_li: &[GeoItem]) {
  block_on(store.geoadd(key, item_li, GeoAddCfg::default())).unwrap();
}

fn base_cfg(from: GeoFrom, shape: GeoShape) -> GeoSearchCfg {
  GeoSearchCfg {
    from,
    shape,
    unit: GeoUnit::Meter,
    sort: None,
    count: None,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  }
}

fn query_member(
  store: &ValkeyStore<MockTiKvClient>,
  key: &[u8],
  cfg: &GeoSearchCfg,
) -> Vec<Vec<u8>> {
  block_on(store.geosearch(key, cfg))
    .unwrap()
    .into_iter()
    .map(|result| result.member)
    .collect()
}

fn assert_finite_matches_reference(
  store: &ValkeyStore<MockTiKvClient>,
  key: &[u8],
  from: GeoFrom,
  shape: GeoShape,
  count_li: &[usize],
) {
  for sort in [None, Some(GeoSort::Asc), Some(GeoSort::Desc)] {
    let mut reference_cfg = base_cfg(from.clone(), shape);
    reference_cfg.sort = Some(match sort {
      Some(sort) => sort,
      None => GeoSort::Asc,
    });
    reference_cfg.count = None;
    let reference = query_member(store, key, &reference_cfg);
    for &count in count_li {
      let mut cfg = base_cfg(from.clone(), shape);
      cfg.sort = sort;
      cfg.count = Some((count, false));
      let actual = query_member(store, key, &cfg);
      let expected = reference
        .iter()
        .take(count)
        .cloned()
        .collect::<Vec<Vec<u8>>>();
      assert_eq!(
        actual, expected,
        "sort {sort:?} count {count} diverged from the unbounded reference"
      );
    }
  }
}

fn tie_item_li() -> Vec<GeoItem> {
  let mut out = Vec::new();
  for group in 0..25_usize {
    let lon = 10.0 + (group as f64 - 12.0) * 0.001;
    let lat = 45.0 + ((group % 5) as f64 - 2.0) * 0.001;
    for rep in 0..60_usize {
      out.push(item(lon, lat, format!("g{group:02}r{rep:02}").into_bytes()));
    }
  }
  out
}

const CROSS_CELL_EARLY_ITEMS: usize = 1_100;
const CROSS_CELL_LATE_ITEMS: usize = 300;

fn cross_cell_tie_item_li() -> Vec<GeoItem> {
  let lon = 0.1;
  let lat = 0.0;
  let score_pos = geo_encode(lon, lat).unwrap();
  let score_neg = geo_encode(-lon, lat).unwrap();
  let pos_pos = geo_decode(score_pos as f64).unwrap();
  let pos_neg = geo_decode(score_neg as f64).unwrap();
  assert_eq!(pos_pos.lon, -pos_neg.lon);
  assert_eq!(pos_pos.lat, pos_neg.lat);
  assert_ne!(score_pos, score_neg);
  let (early_lon, late_lon) = if score_neg < score_pos {
    (-lon, lon)
  } else {
    (lon, -lon)
  };
  let mut out = Vec::with_capacity(CROSS_CELL_EARLY_ITEMS + CROSS_CELL_LATE_ITEMS);
  for idx in 0..CROSS_CELL_EARLY_ITEMS {
    out.push(item(early_lon, lat, format!("z{idx:05}").into_bytes()));
  }
  for idx in 0..CROSS_CELL_LATE_ITEMS {
    out.push(item(late_lon, lat, format!("a{idx:05}").into_bytes()));
  }
  out
}

#[test]
fn finite_count_cross_cell_ties_follow_protocol_order() {
  let store = store();
  let item_li = cross_cell_tie_item_li();
  add(&store, b"cross_tie", &item_li);
  let from = GeoFrom::LonLat { lon: 0.0, lat: 0.0 };
  let shape = GeoShape::Radius { radius: 20_000.0 };
  let mut asc_cfg = base_cfg(from.clone(), shape);
  asc_cfg.sort = Some(GeoSort::Asc);
  let asc = query_member(&store, b"cross_tie", &asc_cfg);
  let mut desc_cfg = base_cfg(from.clone(), shape);
  desc_cfg.sort = Some(GeoSort::Desc);
  let desc = query_member(&store, b"cross_tie", &desc_cfg);
  let mut expected = item_li
    .iter()
    .map(|geo_item| geo_item.member.clone())
    .collect::<Vec<Vec<u8>>>();
  expected.sort();
  assert_eq!(asc, expected);
  assert_eq!(desc, expected);
  let count_li = [0, 1, 5, 300, 301, 1_024, 1_025, 1_400];
  assert_finite_matches_reference(&store, b"cross_tie", from.clone(), shape, &count_li);
  let mut default_cfg = base_cfg(from, shape);
  default_cfg.count = Some((5, false));
  assert_eq!(
    query_member(&store, b"cross_tie", &default_cfg),
    expected[..5].to_vec()
  );
}

#[test]
fn finite_count_tie_order_matches_reference_across_pages() {
  let store = store();
  let item_li = tie_item_li();
  add(&store, b"tie_a", &item_li);
  let mut reversed = item_li;
  reversed.reverse();
  add(&store, b"tie_b", &reversed);
  let from = GeoFrom::LonLat {
    lon: 10.0,
    lat: 45.0,
  };
  let shape = GeoShape::Radius { radius: 20_000.0 };
  let count_li = [0, 1, 2, 60, 61, 1_024, 1_025, 1_500];
  assert_finite_matches_reference(&store, b"tie_a", from.clone(), shape, &count_li);
  assert_finite_matches_reference(&store, b"tie_b", from, shape, &count_li);
}

#[test]
fn finite_count_handles_cross_meridian_cells() {
  let store = store();
  let mut item_li = Vec::new();
  for (idx, (lon, lat)) in [
    (179.9, 0.0),
    (-179.9, 0.0),
    (179.5, 0.2),
    (-179.5, -0.2),
    (179.0, 0.1),
    (-179.0, 0.1),
    (178.0, 0.0),
    (-178.0, 0.0),
  ]
  .into_iter()
  .enumerate()
  {
    for rep in 0..20_usize {
      item_li.push(item(lon, lat, format!("m{idx:02}r{rep:02}").into_bytes()));
    }
  }
  add(&store, b"meridian", &item_li);
  let from = GeoFrom::LonLat {
    lon: 179.99,
    lat: 0.0,
  };
  let shape = GeoShape::Radius { radius: 300_000.0 };
  assert_finite_matches_reference(&store, b"meridian", from, shape, &[1, 2, 5, 17, 80]);
}

#[test]
fn finite_count_handles_polar_cells() {
  let store = store();
  let mut item_li = Vec::new();
  for lon_idx in 0..36_usize {
    let lon = -180.0 + lon_idx as f64 * 10.0;
    for lat_idx in 0..4_usize {
      let lat = 82.0 + lat_idx as f64;
      for rep in 0..2_usize {
        item_li.push(item(
          lon,
          lat,
          format!("h{lon_idx:02}{lat_idx:01}{rep:01}").into_bytes(),
        ));
      }
    }
  }
  add(&store, b"polar", &item_li);
  let from = GeoFrom::LonLat {
    lon: 0.0,
    lat: 84.0,
  };
  let shape = GeoShape::Radius {
    radius: 1_400_000.0,
  };
  assert_finite_matches_reference(&store, b"polar", from, shape, &[1, 2, 9, 40, 200]);
}

#[test]
fn finite_count_handles_overlapping_box_cells() {
  let store = store();
  let mut item_li = Vec::new();
  for lon_idx in 0..24_usize {
    for lat_idx in 0..24_usize {
      let lon = 30.0 + lon_idx as f64 * 0.002;
      let lat = 60.0 + lat_idx as f64 * 0.002;
      item_li.push(item(
        lon,
        lat,
        format!("b{lon_idx:02}{lat_idx:02}").into_bytes(),
      ));
    }
  }
  add(&store, b"box", &item_li);
  let from = GeoFrom::LonLat {
    lon: 30.023,
    lat: 60.023,
  };
  let shape = GeoShape::Box {
    width: 3_000.0,
    height: 4_000.0,
  };
  assert_finite_matches_reference(&store, b"box", from, shape, &[1, 3, 50, 300, 600]);
}

#[test]
fn count_any_keeps_its_scan_stop_bound() {
  let fixture = fixture();
  let item_li = tie_item_li();
  add(&fixture.store, b"tie", &item_li);
  let from = GeoFrom::LonLat {
    lon: 10.0,
    lat: 45.0,
  };
  let shape = GeoShape::Radius { radius: 20_000.0 };
  let mut cfg = base_cfg(from.clone(), shape);
  cfg.sort = Some(GeoSort::Asc);
  cfg.count = Some((3, true));
  let before = fixture.cluster.scan_call_cnt();
  let result = query_member(&fixture.store, b"tie", &cfg);
  let scan_cnt = fixture.cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(result.len(), 3);
  let before_full = fixture.cluster.scan_call_cnt();
  let mut expected = query_member(&fixture.store, b"tie", &{
    let mut full = base_cfg(from, shape);
    full.sort = Some(GeoSort::Asc);
    full
  });
  let full_scan_cnt = fixture.cluster.scan_call_cnt().saturating_sub(before_full);
  // Four empty cells precede the matching center cell in the 3x3 sweep.
  assert!(scan_cnt <= 5, "count-any search issued {scan_cnt} scans");
  assert!(
    scan_cnt < full_scan_cnt,
    "count-any scans {scan_cnt} did not stop before full scan {full_scan_cnt}"
  );
  expected.sort();
  for member in &result {
    assert!(expected.binary_search(member).is_ok());
  }
}

#[test]
fn finite_count_applies_to_store_destination() {
  let store = store();
  let item_li = tie_item_li();
  add(&store, b"tie", &item_li);
  let from = GeoFrom::LonLat {
    lon: 10.0,
    lat: 45.0,
  };
  let shape = GeoShape::Radius { radius: 20_000.0 };
  let reference = query_member(&store, b"tie", &{
    let mut cfg = base_cfg(from.clone(), shape);
    cfg.sort = Some(GeoSort::Desc);
    cfg
  });
  let mut cfg = base_cfg(from, shape);
  cfg.sort = Some(GeoSort::Desc);
  cfg.count = Some((5, false));
  assert_eq!(
    block_on(store.geosearch_store(b"dst", b"tie", &cfg, false)).unwrap(),
    5
  );
  assert_eq!(block_on(store.zcard(b"dst")).unwrap(), 5);
  let mut stored = query_member(
    &store,
    b"dst",
    &base_cfg(
      GeoFrom::LonLat {
        lon: 10.0,
        lat: 45.0,
      },
      GeoShape::Radius { radius: 20_000.0 },
    ),
  );
  stored.sort();
  let mut expected = reference.into_iter().take(5).collect::<Vec<Vec<u8>>>();
  expected.sort();
  assert_eq!(stored, expected);
}

fn same_point_item_li(count: usize) -> Vec<GeoItem> {
  (0..count)
    .map(|idx| item(12.0, 50.0, format!("p{idx:05}").into_bytes()))
    .collect()
}

// Mirrors zset::ZSET_SWEEP_PAGE, which bounds one index scan page.
const SWEEP_PAGE: usize = 1_024;
// Upper bound for one swept index row including keys and scan buffers.
const PAGE_ENTRY_BYTES_BOUND: usize = 256;
// Upper bound for one buffered candidate including heap slot and member bytes.
const CANDIDATE_BYTES_BOUND: usize = 128;

#[test]
fn finite_count_peak_buffer_is_bounded() {
  let store = store();
  let small_cnt = 2_000;
  let large_cnt = 7_000;
  add(&store, b"small", &same_point_item_li(small_cnt));
  add(&store, b"large", &same_point_item_li(large_cnt));
  let from = GeoFrom::LonLat {
    lon: 12.0,
    lat: 50.0,
  };
  let shape = GeoShape::Radius { radius: 1_000.0 };
  let mut small_cfg = base_cfg(from.clone(), shape);
  small_cfg.count = Some((1, false));
  let (small_result, small_peak) = block_on_measure(store.geosearch(b"small", &small_cfg));
  let small_result = small_result.unwrap();
  assert_eq!(small_result.len(), 1);
  let mut large_cfg = base_cfg(from.clone(), shape);
  large_cfg.count = Some((1, false));
  let (large_result, large_peak) = block_on_measure(store.geosearch(b"large", &large_cfg));
  let large_result = large_result.unwrap();
  assert_eq!(large_result.len(), 1);
  let large_count = 512;
  let mut large_count_cfg = base_cfg(from.clone(), shape);
  large_count_cfg.count = Some((large_count, false));
  let (large_count_result, large_count_peak) =
    block_on_measure(store.geosearch(b"large", &large_count_cfg));
  assert_eq!(large_count_result.unwrap().len(), large_count);
  let unlimited_cfg = base_cfg(from, shape);
  let (unlimited_result, unlimited_peak) =
    block_on_measure(store.geosearch(b"large", &unlimited_cfg));
  let unlimited_result = unlimited_result.unwrap();
  assert_eq!(unlimited_result.len(), large_cnt);
  let page_peak_bound = SWEEP_PAGE * PAGE_ENTRY_BYTES_BOUND;
  assert!(
    small_peak <= page_peak_bound,
    "finite count 1 peak {small_peak} exceeds page bound {page_peak_bound}"
  );
  assert!(
    large_peak <= page_peak_bound,
    "finite count 1 peak {large_peak} exceeds page bound {page_peak_bound}"
  );
  assert!(
    large_peak.abs_diff(small_peak) <= SWEEP_PAGE,
    "count 1 peak {large_peak} drifted from {small_peak} across total matches"
  );
  assert!(
    large_count_peak > large_peak,
    "count {large_count} peak {large_count_peak} did not grow over count 1 peak {large_peak}"
  );
  assert!(
    large_count_peak <= large_peak + (large_count - 1) * CANDIDATE_BYTES_BOUND,
    "count {large_count} peak {large_count_peak} exceeded candidate bound from count 1 peak {large_peak}"
  );
  assert!(
    large_peak * 2 < unlimited_peak,
    "finite count 1 peak {large_peak} is not below unlimited peak {unlimited_peak}"
  );
  assert!(
    large_count_peak * 2 < unlimited_peak,
    "finite count {large_count} peak {large_count_peak} is not below unlimited peak {unlimited_peak}"
  );
}
