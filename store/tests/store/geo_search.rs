use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  Error, GeoAddCfg, GeoFrom, GeoItem, GeoSearchCfg, GeoShape, GeoSort, GeoUnit, SetCfg,
  ValkeyStore, geo_encode, meta_key,
};

use super::fixture::{Fixture, block_on, fixture, org, phys, store};

fn item(lon: f64, lat: f64, member: &[u8]) -> GeoItem {
  GeoItem {
    lon,
    lat,
    member: member.to_vec(),
  }
}

fn add_sicily(store: &ValkeyStore<MockTiKvClient>) {
  let item_li = [
    item(13.361_389, 38.115_556, b"Palermo"),
    item(15.087_269, 37.502_669, b"Catania"),
    item(10.0, 40.0, b"Far"),
  ];
  assert_eq!(
    block_on(store.geoadd(b"Sicily", &item_li, GeoAddCfg::default())).unwrap(),
    3
  );
}

fn cfg(from: GeoFrom, shape: GeoShape) -> GeoSearchCfg {
  GeoSearchCfg {
    from,
    shape,
    unit: GeoUnit::Kilometer,
    sort: Some(GeoSort::Asc),
    count: None,
    with_coord: false,
    with_dist: false,
    with_hash: false,
  }
}

fn approx(left: f64, right: f64, tolerance: f64) {
  assert!(
    (left - right).abs() <= tolerance,
    "{left} is not within {tolerance} of {right}"
  );
}

#[test]
fn radius_search_orders_and_projects_results() {
  let store = store();
  add_sicily(&store);
  let mut search = cfg(
    GeoFrom::LonLat {
      lon: 13.361_389,
      lat: 38.115_556,
    },
    GeoShape::Radius { radius: 200.0 },
  );
  search.with_coord = true;
  search.with_dist = true;
  search.with_hash = true;
  let result_li = block_on(store.geosearch(b"Sicily", &search)).unwrap();
  assert_eq!(result_li.len(), 2);
  assert_eq!(result_li[0].member, b"Palermo");
  approx(result_li[0].dist.unwrap(), 0.0, 0.001);
  assert!(result_li[0].coord.is_some());
  assert!(result_li[0].hash.is_some());
  assert_eq!(result_li[1].member, b"Catania");
  approx(result_li[1].dist.unwrap(), 166.274, 0.01);
  assert!(result_li[0].dist.unwrap() <= result_li[1].dist.unwrap());

  search.count = Some((1, false));
  let limited = block_on(store.geosearch(b"Sicily", &search)).unwrap();
  assert_eq!(limited.len(), 1);
  assert_eq!(limited[0].member, b"Palermo");

  search.count = Some((1, true));
  let any = block_on(store.geosearch(b"Sicily", &search)).unwrap();
  assert_eq!(any.len(), 1);
}

#[test]
fn search_from_member_matches_explicit_coordinates() {
  let store = store();
  add_sicily(&store);
  let from_member = cfg(
    GeoFrom::Member(b"Palermo".to_vec()),
    GeoShape::Radius { radius: 50.0 },
  );
  let result_li = block_on(store.geosearch(b"Sicily", &from_member)).unwrap();
  assert_eq!(result_li.len(), 1);
  assert_eq!(result_li[0].member, b"Palermo");
  assert!(matches!(
    block_on(store.geosearch(
      b"Sicily",
      &cfg(
        GeoFrom::Member(b"missing".to_vec()),
        GeoShape::Radius { radius: 50.0 }
      )
    )),
    Err(Error::BadOption)
  ));
  assert!(
    block_on(store.geosearch(
      b"absent",
      &cfg(
        GeoFrom::Member(b"missing".to_vec()),
        GeoShape::Radius { radius: 50.0 }
      )
    ))
    .unwrap()
    .is_empty()
  );
  assert!(matches!(
    block_on(store.geosearch(
      b"absent",
      &cfg(
        GeoFrom::LonLat {
          lon: 200.0,
          lat: 0.0,
        },
        GeoShape::Radius { radius: 50.0 },
      )
    )),
    Err(Error::BadGeo)
  ));
}

#[test]
fn box_search_applies_both_axes() {
  let store = store();
  add_sicily(&store);
  let wide = cfg(
    GeoFrom::LonLat {
      lon: 13.361_389,
      lat: 38.115_556,
    },
    GeoShape::Box {
      width: 400.0,
      height: 200.0,
    },
  );
  assert_eq!(
    block_on(store.geosearch(b"Sicily", &wide)).unwrap().len(),
    2
  );
  let narrow = cfg(
    GeoFrom::LonLat {
      lon: 13.361_389,
      lat: 38.115_556,
    },
    GeoShape::Box {
      width: 20.0,
      height: 20.0,
    },
  );
  let result_li = block_on(store.geosearch(b"Sicily", &narrow)).unwrap();
  assert_eq!(result_li.len(), 1);
  assert_eq!(result_li[0].member, b"Palermo");
}

#[test]
fn descending_sort_and_invalid_shapes() {
  let store = store();
  add_sicily(&store);
  let mut search = cfg(
    GeoFrom::LonLat {
      lon: 13.361_389,
      lat: 38.115_556,
    },
    GeoShape::Radius { radius: 500.0 },
  );
  search.sort = Some(GeoSort::Desc);
  let result_li = block_on(store.geosearch(b"Sicily", &search)).unwrap();
  assert!(result_li[0].dist.is_none());
  assert_eq!(result_li[0].member, b"Far");
  assert!(matches!(
    block_on(store.geosearch(
      b"Sicily",
      &cfg(
        GeoFrom::LonLat { lon: 0.0, lat: 0.0 },
        GeoShape::Radius { radius: -1.0 }
      )
    )),
    Err(Error::BadOption)
  ));
  assert!(matches!(
    block_on(store.geosearch(
      b"Sicily",
      &cfg(
        GeoFrom::LonLat { lon: 0.0, lat: 0.0 },
        GeoShape::Box {
          width: f64::NAN,
          height: 1.0
        }
      )
    )),
    Err(Error::BadOption)
  ));
}

#[test]
fn geosearch_store_keeps_hashes_or_distances() {
  let store = store();
  add_sicily(&store);
  let search = cfg(
    GeoFrom::LonLat {
      lon: 13.361_389,
      lat: 38.115_556,
    },
    GeoShape::Radius { radius: 200.0 },
  );
  assert_eq!(
    block_on(store.geosearch_store(b"near", b"Sicily", &search, false)).unwrap(),
    2
  );
  let palermo_hash = geo_encode(13.361_389, 38.115_556).unwrap() as f64;
  assert_eq!(
    block_on(store.zscore(b"near", b"Palermo")).unwrap(),
    Some(palermo_hash)
  );
  assert_eq!(block_on(store.zcard(b"near")).unwrap(), 2);

  assert_eq!(
    block_on(store.geosearch_store(b"dist", b"Sicily", &search, true)).unwrap(),
    2
  );
  let palermo_dist = block_on(store.zscore(b"dist", b"Palermo"))
    .unwrap()
    .unwrap();
  approx(palermo_dist, 0.0, 0.001);
  let catania_dist = block_on(store.zscore(b"dist", b"Catania"))
    .unwrap()
    .unwrap();
  approx(catania_dist, 166.274, 0.01);
}

#[test]
fn geosearch_store_can_replace_its_own_source() {
  let store = store();
  add_sicily(&store);
  let search = cfg(
    GeoFrom::LonLat {
      lon: 13.361_389,
      lat: 38.115_556,
    },
    GeoShape::Radius { radius: 200.0 },
  );
  assert_eq!(
    block_on(store.geosearch_store(b"Sicily", b"Sicily", &search, false)).unwrap(),
    2
  );
  assert_eq!(block_on(store.zcard(b"Sicily")).unwrap(), 2);
  assert_eq!(
    block_on(store.zscore(b"Sicily", b"Palermo")).unwrap(),
    Some(geo_encode(13.361_389, 38.115_556).unwrap() as f64)
  );
  assert_eq!(block_on(store.zscore(b"Sicily", b"Far")).unwrap(), None);
  assert!(matches!(
    block_on(store.get(b"Sicily")),
    Err(Error::WrongType)
  ));
}

#[test]
fn geosearch_store_overwrites_and_deletes_the_destination() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  add_sicily(&store);
  block_on(store.set(b"dst", b"plain", SetCfg::default())).unwrap();
  let search = cfg(
    GeoFrom::LonLat {
      lon: 13.361_389,
      lat: 38.115_556,
    },
    GeoShape::Radius { radius: 50.0 },
  );
  assert_eq!(
    block_on(store.geosearch_store(b"dst", b"Sicily", &search, false)).unwrap(),
    1
  );
  assert_eq!(block_on(store.zcard(b"dst")).unwrap(), 1);
  assert!(matches!(block_on(store.get(b"dst")), Err(Error::WrongType)));

  let empty = cfg(
    GeoFrom::LonLat { lon: 0.0, lat: 0.0 },
    GeoShape::Radius { radius: 1.0 },
  );
  assert_eq!(
    block_on(store.geosearch_store(b"dst", b"Sicily", &empty, false)).unwrap(),
    0
  );
  let physical = keyspace.pack(&meta_key(org(), phys(), b"dst"));
  assert!(cluster.get_value(&physical, cluster.tso_one()).is_none());
}
