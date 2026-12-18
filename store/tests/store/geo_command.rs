use core::slice::from_ref;

use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  Error, GEO_LAT_MAX, GEO_LAT_MIN, GEO_LON_MAX, GEO_LON_MIN, GeoAddCfg, GeoItem, GeoUnit, SetCfg,
  ValkeyStore, geo_decode, geo_encode, geo_hash_string,
};

use super::fixture::{block_on, store};

fn palermo() -> GeoItem {
  GeoItem {
    lon: 13.361_389,
    lat: 38.115_556,
    member: b"Palermo".to_vec(),
  }
}

fn catania() -> GeoItem {
  GeoItem {
    lon: 15.087_269,
    lat: 37.502_669,
    member: b"Catania".to_vec(),
  }
}

fn add_sicily(store: &ValkeyStore<MockTiKvClient>) {
  let item_li = [palermo(), catania()];
  let added = block_on(store.geoadd(b"Sicily", &item_li, GeoAddCfg::default())).unwrap();
  assert_eq!(added, 2);
}

fn approx(left: f64, right: f64, tolerance: f64) {
  assert!(
    (left - right).abs() <= tolerance,
    "{left} is not within {tolerance} of {right}"
  );
}

#[test]
fn encode_and_decode_roundtrip_inside_the_cell() {
  for (lon, lat) in [(13.361_389, 38.115_556), (-122.419_4, 37.774_9), (0.0, 0.0)] {
    let score = geo_encode(lon, lat).unwrap();
    assert!(score < 1 << 52);
    let pos = geo_decode(score as f64).unwrap();
    approx(pos.lon, lon, 0.000_1);
    approx(pos.lat, lat, 0.000_1);
  }
}

#[test]
fn encode_rejects_out_of_range_and_non_finite_coordinates() {
  for (lon, lat) in [
    (GEO_LON_MAX + 1.0, 0.0),
    (GEO_LON_MIN - 1.0, 0.0),
    (0.0, GEO_LAT_MAX + 1.0),
    (0.0, GEO_LAT_MIN - 1.0),
    (f64::NAN, 0.0),
    (0.0, f64::INFINITY),
  ] {
    assert!(matches!(geo_encode(lon, lat), Err(Error::BadGeo)));
  }
  assert!(geo_decode(-1.0).is_none());
  assert!(geo_decode((1_u64 << 52) as f64).is_none());
}

#[test]
fn geohash_strings_match_the_standard_alphabet() {
  let palermo_score = geo_encode(palermo().lon, palermo().lat).unwrap() as f64;
  let catania_score = geo_encode(catania().lon, catania().lat).unwrap() as f64;
  assert_eq!(geo_hash_string(palermo_score).unwrap(), "sqc8b49rny0");
  assert_eq!(geo_hash_string(catania_score).unwrap(), "sqdtr74hyu0");
}

#[test]
fn geoadd_geopos_and_geodist_interoperate_with_zsets() {
  let store = store();
  add_sicily(&store);
  assert_eq!(block_on(store.zcard(b"Sicily")).unwrap(), 2);
  let palermo_score = geo_encode(palermo().lon, palermo().lat).unwrap() as f64;
  assert_eq!(
    block_on(store.zscore(b"Sicily", b"Palermo")).unwrap(),
    Some(palermo_score)
  );

  let pos_li =
    block_on(store.geopos(b"Sicily", &[b"Palermo".to_vec(), b"missing".to_vec()])).unwrap();
  let pos = pos_li[0].unwrap();
  approx(pos.lon, palermo().lon, 0.000_1);
  approx(pos.lat, palermo().lat, 0.000_1);
  assert!(pos_li[1].is_none());

  let hash_li = block_on(store.geohash(
    b"Sicily",
    &[
      b"Palermo".to_vec(),
      b"Catania".to_vec(),
      b"missing".to_vec(),
    ],
  ))
  .unwrap();
  assert_eq!(hash_li[0], Some(String::from("sqc8b49rny0")));
  assert_eq!(hash_li[1], Some(String::from("sqdtr74hyu0")));
  assert!(hash_li[2].is_none());

  let meter = block_on(store.geodist(b"Sicily", b"Palermo", b"Catania", GeoUnit::Meter))
    .unwrap()
    .unwrap();
  approx(meter, 166_274.15, 1.0);
  let km = block_on(store.geodist(b"Sicily", b"Palermo", b"Catania", GeoUnit::Kilometer))
    .unwrap()
    .unwrap();
  approx(km, 166.274, 0.01);
  let mile = block_on(store.geodist(b"Sicily", b"Palermo", b"Catania", GeoUnit::Mile))
    .unwrap()
    .unwrap();
  approx(mile, 103.318, 0.01);
  let foot = block_on(store.geodist(b"Sicily", b"Palermo", b"Catania", GeoUnit::Foot))
    .unwrap()
    .unwrap();
  approx(foot, 545_518.0, 10.0);
  assert_eq!(
    block_on(store.geodist(b"Sicily", b"Palermo", b"missing", GeoUnit::Meter)).unwrap(),
    None
  );
}

#[test]
fn geodist_between_antipodal_members_stays_finite() {
  let store = store();
  let item_li = [
    GeoItem {
      lon: 0.0,
      lat: 0.0,
      member: b"origin".to_vec(),
    },
    GeoItem {
      lon: 180.0,
      lat: 0.0,
      member: b"antipode".to_vec(),
    },
    GeoItem {
      lon: -45.0,
      lat: 45.0,
      member: b"north".to_vec(),
    },
    GeoItem {
      lon: 135.0,
      lat: -45.0,
      member: b"south".to_vec(),
    },
  ];
  let added = block_on(store.geoadd(b"axis", &item_li, GeoAddCfg::default())).unwrap();
  assert_eq!(added, 4);
  let pair_li = [
    (b"origin".as_slice(), b"antipode".as_slice()),
    (b"north".as_slice(), b"south".as_slice()),
  ];
  for (first, second) in pair_li {
    let dist = block_on(store.geodist(b"axis", first, second, GeoUnit::Meter))
      .unwrap()
      .unwrap();
    assert!(dist.is_finite(), "antipodal distance is not finite");
    assert!(
      (19_000_000.0..=21_000_000.0).contains(&dist),
      "{dist} is not near half the equator"
    );
  }
}

#[test]
fn geoadd_honors_nx_xx_and_ch() {
  let store = store();
  add_sicily(&store);
  let changed = GeoItem {
    lon: 13.5,
    lat: 38.2,
    member: b"Palermo".to_vec(),
  };
  let nx_cfg = GeoAddCfg {
    nx: true,
    ..GeoAddCfg::default()
  };
  assert_eq!(
    block_on(store.geoadd(b"Sicily", from_ref(&changed), nx_cfg)).unwrap(),
    0
  );
  let xx_cfg = GeoAddCfg {
    xx: true,
    ..GeoAddCfg::default()
  };
  let new_item = GeoItem {
    lon: 12.0,
    lat: 37.0,
    member: b"Trapani".to_vec(),
  };
  assert_eq!(
    block_on(store.geoadd(b"Sicily", from_ref(&new_item), xx_cfg)).unwrap(),
    0
  );
  let ch_cfg = GeoAddCfg {
    xx: true,
    ch: true,
    ..GeoAddCfg::default()
  };
  assert_eq!(
    block_on(store.geoadd(b"Sicily", from_ref(&changed), ch_cfg)).unwrap(),
    1
  );
  assert_eq!(
    block_on(store.geoadd(b"Sicily", &[changed], ch_cfg)).unwrap(),
    0
  );
  let nx_xx_cfg = GeoAddCfg {
    nx: true,
    xx: true,
    ..GeoAddCfg::default()
  };
  assert!(matches!(
    block_on(store.geoadd(b"Sicily", &[new_item], nx_xx_cfg)),
    Err(Error::BadOption)
  ));
}

#[test]
fn geoadd_rejects_invalid_coordinates_and_wrong_types() {
  let store = store();
  let bad = [GeoItem {
    lon: 181.0,
    lat: 0.0,
    member: b"bad".to_vec(),
  }];
  assert!(matches!(
    block_on(store.geoadd(b"Sicily", &bad, GeoAddCfg::default())),
    Err(Error::BadGeo)
  ));
  block_on(store.set(b"text", b"plain", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.geoadd(b"text", &[palermo()], GeoAddCfg::default())),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(store.geopos(b"text", &[b"Palermo".to_vec()])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(store.geohash(b"text", &[b"Palermo".to_vec()])),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(store.geodist(b"text", b"a", b"b", GeoUnit::Meter)),
    Err(Error::WrongType)
  ));
}

#[test]
fn zrem_removes_a_geo_member() {
  let store = store();
  add_sicily(&store);
  assert_eq!(
    block_on(store.zrem(b"Sicily", &[b"Palermo".to_vec()])).unwrap(),
    1
  );
  let pos_li = block_on(store.geopos(b"Sicily", &[b"Palermo".to_vec()])).unwrap();
  assert!(pos_li[0].is_none());
  assert_eq!(block_on(store.zcard(b"Sicily")).unwrap(), 1);
}
