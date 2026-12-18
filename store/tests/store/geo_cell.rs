use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  GeoAddCfg, GeoFrom, GeoItem, GeoSearchCfg, GeoShape, GeoUnit, ValkeyKeyspace, ValkeyStore,
  geo_decode, geo_encode,
};

use super::fixture::{block_on, db, now_ms, org};

struct Fixture {
  store: ValkeyStore<MockTiKvClient>,
  cluster: MockCluster,
}

fn fixture() -> Fixture {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace, org(), db())
    .unwrap()
    .with_clock(now_ms);
  Fixture { store, cluster }
}

impl Fixture {
  fn scan_call_cnt(&self) -> u64 {
    self.cluster.scan_call_cnt()
  }
}

/// Grid point of one test member.
fn point(idx: usize) -> (f64, f64, Vec<u8>) {
  let lon = -10.0 + (idx % 100) as f64 * 0.2;
  let lat = -10.0 + ((idx / 100) % 50) as f64 * 0.4;
  (lon, lat, format!("m{idx:05}").into_bytes())
}

fn grid_li() -> Vec<GeoItem> {
  (0..5_000)
    .map(|idx| {
      let (lon, lat, member) = point(idx);
      GeoItem { lon, lat, member }
    })
    .collect()
}

/// Mean-radius haversine distance in meters.
fn distance_m(lon1: f64, lat1: f64, lon2: f64, lat2: f64) -> f64 {
  const R: f64 = 6_372_797.560_856;
  let lat1r = lat1.to_radians();
  let lat2r = lat2.to_radians();
  let u = ((lat2r - lat1r) / 2.0).sin();
  let v = ((lon1.to_radians() - lon2.to_radians()) / 2.0).sin();
  let a = (u * u + lat1r.cos() * lat2r.cos() * v * v).clamp(0.0, 1.0);
  2.0 * R * a.sqrt().clamp(0.0, 1.0).asin()
}

fn search_cfg(shape: GeoShape, count: Option<(usize, bool)>) -> GeoSearchCfg {
  GeoSearchCfg {
    from: GeoFrom::LonLat { lon: 0.0, lat: 0.0 },
    shape,
    unit: GeoUnit::Meter,
    sort: None,
    count,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  }
}

#[test]
fn nine_cell_search_matches_brute_force_without_full_scan() {
  let f = fixture();
  block_on(f.store.geoadd(b"geo", &grid_li(), GeoAddCfg::default())).unwrap();
  let cfg = search_cfg(GeoShape::Radius { radius: 18_000.0 }, None);
  let before = f.scan_call_cnt();
  let mut member_li: Vec<Vec<u8>> = block_on(f.store.geosearch(b"geo", &cfg))
    .unwrap()
    .into_iter()
    .map(|result| result.member)
    .collect();
  let delta = f.scan_call_cnt().saturating_sub(before);
  assert!(delta <= 18, "radius search issued {delta} scans");
  let mut expected: Vec<Vec<u8>> = (0..5_000)
    .filter_map(|idx| {
      let (lon, lat, member) = point(idx);
      (distance_m(0.0, 0.0, lon, lat) <= 18_000.0).then_some(member)
    })
    .collect();
  member_li.sort();
  expected.sort();
  assert_eq!(member_li, expected);
  assert!(!member_li.is_empty());
}

#[test]
fn count_any_stops_inside_the_first_cells() {
  let f = fixture();
  block_on(f.store.geoadd(b"geo", &grid_li(), GeoAddCfg::default())).unwrap();
  let cfg = search_cfg(GeoShape::Radius { radius: 60_000.0 }, Some((3, true)));
  let before = f.scan_call_cnt();
  let result_li = block_on(f.store.geosearch(b"geo", &cfg)).unwrap();
  let delta = f.scan_call_cnt().saturating_sub(before);
  assert_eq!(result_li.len(), 3);
  assert!(delta <= 6, "count-any search issued {delta} scans");
  for result in result_li {
    let (lon, lat, _) = (0..5_000)
      .map(point)
      .find(|(_, _, candidate)| *candidate == result.member)
      .unwrap();
    assert!(distance_m(0.0, 0.0, lon, lat) <= 60_000.0);
  }
}

#[test]
fn box_search_and_member_origin_cover_the_nine_cells() {
  let f = fixture();
  block_on(f.store.geoadd(b"geo", &grid_li(), GeoAddCfg::default())).unwrap();
  let cfg = GeoSearchCfg {
    from: GeoFrom::Member(b"m02250".to_vec()),
    shape: GeoShape::Box {
      width: 30_000.0,
      height: 30_000.0,
    },
    unit: GeoUnit::Meter,
    sort: None,
    count: None,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  };
  let mut member_li: Vec<Vec<u8>> = block_on(f.store.geosearch(b"geo", &cfg))
    .unwrap()
    .into_iter()
    .map(|result| result.member)
    .collect();
  member_li.sort();
  let (center_lon, center_lat, _) = point(2_250);
  let mut expected: Vec<Vec<u8>> = (0..5_000)
    .filter_map(|idx| {
      let (lon, lat, member) = point(idx);
      (distance_m(center_lon, lat, lon, lat) <= 15_000.0
        && distance_m(center_lon, center_lat, center_lon, lat) <= 15_000.0)
        .then_some(member)
    })
    .collect();
  expected.sort();
  assert_eq!(member_li, expected);
  assert!(member_li.contains(&b"m02250".to_vec()));
}

#[test]
fn geosearch_store_persists_exactly_the_matches() {
  let f = fixture();
  block_on(f.store.geoadd(b"geo", &grid_li(), GeoAddCfg::default())).unwrap();
  let cfg = search_cfg(GeoShape::Radius { radius: 18_000.0 }, None);
  let matched = block_on(f.store.geosearch(b"geo", &cfg)).unwrap().len();
  let cnt = block_on(f.store.geosearch_store(b"dst", b"geo", &cfg, false)).unwrap();
  assert_eq!(usize::try_from(cnt).unwrap(), matched);
  assert_eq!(block_on(f.store.zcard(b"dst")).unwrap(), cnt);
}

/// Decoded position of one added item, matching what the search predicate sees.
fn decoded(item: &GeoItem) -> (f64, f64) {
  let pos = geo_decode(geo_encode(item.lon, item.lat).unwrap() as f64).unwrap();
  (pos.lon, pos.lat)
}

/// Whether one item lies inside the box predicate around the given center.
fn in_box(center: (f64, f64), half_m: f64, item: &GeoItem) -> bool {
  let (lon, lat) = decoded(item);
  let lat_dist = distance_m(center.0, center.1, center.0, lat);
  let lon_dist = distance_m(center.0, lat, lon, lat);
  lat_dist <= half_m && lon_dist <= half_m
}

#[test]
fn box_search_reaches_polar_corners() {
  let f = fixture();
  let mut item_li = Vec::with_capacity(80);
  for lon_idx in 0..12 {
    for lat_idx in 0..6 {
      let lon = -150.0 + f64::from(lon_idx) * 30.0;
      let lat = 60.0 + f64::from(lat_idx) * 5.0;
      item_li.push(GeoItem {
        lon,
        lat,
        member: format!("g{lon_idx:02}{lat_idx:01}").into_bytes(),
      });
    }
  }
  item_li.push(GeoItem {
    lon: 90.1,
    lat: 85.05,
    member: b"corner".to_vec(),
  });
  block_on(f.store.geoadd(b"geo", &item_li, GeoAddCfg::default())).unwrap();
  let center = (-0.1, 78.0);
  let cfg = GeoSearchCfg {
    from: GeoFrom::LonLat {
      lon: center.0,
      lat: center.1,
    },
    shape: GeoShape::Box {
      width: 1_650_000.0,
      height: 1_650_000.0,
    },
    unit: GeoUnit::Meter,
    sort: None,
    count: None,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  };
  let mut member_li: Vec<Vec<u8>> = block_on(f.store.geosearch(b"geo", &cfg))
    .unwrap()
    .into_iter()
    .map(|result| result.member)
    .collect();
  let mut expected: Vec<Vec<u8>> = item_li
    .into_iter()
    .filter(|item| in_box(center, 825_000.0, item))
    .map(|item| item.member)
    .collect();
  member_li.sort();
  expected.sort();
  assert!(expected.contains(&b"corner".to_vec()));
  assert_eq!(member_li, expected);
}

#[test]
fn radius_search_crossing_the_pole_spans_the_longitude_circle() {
  let f = fixture();
  let item_li = vec![
    GeoItem {
      lon: 0.0,
      lat: 84.0,
      member: b"center".to_vec(),
    },
    GeoItem {
      lon: 179.0,
      lat: 84.0,
      member: b"east".to_vec(),
    },
    GeoItem {
      lon: 90.0,
      lat: 84.0,
      member: b"mid".to_vec(),
    },
    GeoItem {
      lon: 0.0,
      lat: 70.0,
      member: b"south".to_vec(),
    },
  ];
  block_on(f.store.geoadd(b"geo", &item_li, GeoAddCfg::default())).unwrap();
  let center = (0.0, 84.0);
  let cfg = GeoSearchCfg {
    from: GeoFrom::LonLat {
      lon: center.0,
      lat: center.1,
    },
    shape: GeoShape::Radius {
      radius: 1_400_000.0,
    },
    unit: GeoUnit::Meter,
    sort: None,
    count: None,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  };
  let mut member_li: Vec<Vec<u8>> = block_on(f.store.geosearch(b"geo", &cfg))
    .unwrap()
    .into_iter()
    .map(|result| result.member)
    .collect();
  member_li.sort();
  assert_eq!(
    member_li,
    vec![b"center".to_vec(), b"east".to_vec(), b"mid".to_vec()]
  );
  let pos = geo_decode(geo_encode(center.0, center.1).unwrap() as f64).unwrap();
  assert!(distance_m(pos.lon, pos.lat, pos.lon, 70.0) > 1_400_000.0);
}
