use core::slice;

use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_store::{
  Error, Expire, STRING_CHUNK_BYTES, STRING_ENC_INT64, STRING_INT64_BYTES, SetCfg, ValkeyKeyspace,
  ValkeyMeta, ValkeyStore, ValkeyType, decode_meta, encode_meta, meta_key,
};

use super::fixture::{
  Fixture, block_on, chunk_value, db, fixture, now_ms, org, phys, set_now, store,
};

fn store_with_inline(
  inline_max_byte: usize,
) -> (ValkeyStore<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let store = ValkeyStore::new(client, keyspace.clone(), org(), db())
    .unwrap()
    .with_clock(now_ms)
    .with_inline_max_byte(inline_max_byte);
  (store, cluster, keyspace)
}

fn version_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> u64 {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  decode_meta(&raw).unwrap().version
}

fn seed_meta(
  cluster: &MockCluster,
  keyspace: &ValkeyKeyspace,
  key: &[u8],
  kind: ValkeyType,
  version: u64,
  bct: bool,
) {
  let meta = ValkeyMeta::new(kind, version).with_bct_enabled(bct);
  let raw = encode_meta(&meta).unwrap();
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, Some(raw))], start_ts, commit_ts, 0);
}

fn meta_of(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> ValkeyMeta {
  let physical = keyspace.pack(&meta_key(org(), phys(), key));
  let raw = cluster.get_value(&physical, cluster.tso_one()).unwrap();
  decode_meta(&raw).unwrap()
}

#[test]
fn kv_backend_enum_drives_the_engine() {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let backend = MockTiKvClient::new(cluster, codec);
  let store = ValkeyStore::new(backend, keyspace, org(), db())
    .unwrap()
    .with_clock(now_ms);
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(b"v".to_vec()));
}

#[test]
fn inline_value_stays_in_metadata() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let value = vec![b'a'; STRING_CHUNK_BYTES];
  block_on(store.set(b"k", &value, SetCfg::default())).unwrap();
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(value.clone()));
  assert_eq!(block_on(store.str_len(b"k")).unwrap(), value.len());
  let version = version_of(&cluster, &keyspace, b"k");
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
}

#[test]
fn large_value_promotes_to_chunk() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let value = vec![b'b'; STRING_CHUNK_BYTES + 1];
  block_on(store.set(b"k", &value, SetCfg::default())).unwrap();
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(value.clone()));
  let version = version_of(&cluster, &keyspace, b"k");
  // One byte past the inline budget spills into two chunk rows: a full chunk
  // and the single trailing byte.
  assert_eq!(
    chunk_value(&cluster, &keyspace, version, 0).map(|raw| raw.len()),
    Some(STRING_CHUNK_BYTES)
  );
  assert_eq!(
    chunk_value(&cluster, &keyspace, version, 1).map(|raw| raw.len()),
    Some(value.len() - STRING_CHUNK_BYTES)
  );
  assert!(chunk_value(&cluster, &keyspace, version, 2).is_none());
}

#[test]
fn multi_chunk_round_trip() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let value: Vec<u8> = (0..200_000).map(|idx| (idx % 251) as u8).collect();
  block_on(store.set(b"big", &value, SetCfg::default())).unwrap();
  assert_eq!(block_on(store.get(b"big")).unwrap(), Some(value.clone()));
  let version = version_of(&cluster, &keyspace, b"big");
  let chunk_cnt = value.len().div_ceil(STRING_CHUNK_BYTES) as u32;
  for idx in 0..chunk_cnt {
    assert!(chunk_value(&cluster, &keyspace, version, idx).is_some());
  }
  assert!(chunk_value(&cluster, &keyspace, version, chunk_cnt).is_none());
  assert_eq!(block_on(store.str_len(b"big")).unwrap(), value.len());
}

#[test]
fn range_and_append_cross_chunk_boundary() {
  let store = store();
  let mut value = vec![b'a'; STRING_CHUNK_BYTES];
  value.extend_from_slice(b"0123456789");
  block_on(store.set(b"k", &value, SetCfg::default())).unwrap();

  let window = block_on(store.get_range(
    b"k",
    (STRING_CHUNK_BYTES - 6) as i64,
    (STRING_CHUNK_BYTES + 9) as i64,
  ))
  .unwrap();
  assert_eq!(
    window,
    value[STRING_CHUNK_BYTES - 6..=STRING_CHUNK_BYTES + 9].to_vec()
  );

  let offset = STRING_CHUNK_BYTES - 2;
  let replaced = block_on(store.set_range(b"k", offset, b"XYZW")).unwrap();
  value[offset..offset + 4].copy_from_slice(b"XYZW");
  assert_eq!(replaced, value.len());
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(value.clone()));

  let appended = block_on(store.append(b"k", &[b'z'; 300])).unwrap();
  value.extend_from_slice(&[b'z'; 300]);
  assert_eq!(appended, value.len());
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(value));
}

#[test]
fn get_range_handles_negative_and_out_of_bound_index() {
  let store = store();
  block_on(store.set(b"k", b"Hello World", SetCfg::default())).unwrap();
  let case_li = [
    (0, -1, "Hello World"),
    (0, -5, "Hello W"),
    (0, -100, "H"),
    (-5, -1, "World"),
    (6, 3, ""),
    (-100, 2, "Hel"),
    (20, 30, ""),
  ];
  for (start, end, want) in case_li {
    assert_eq!(
      block_on(store.get_range(b"k", start, end)).unwrap(),
      want.as_bytes()
    );
  }
  assert!(
    block_on(store.get_range(b"missing", 0, -1))
      .unwrap()
      .is_empty()
  );
}

#[test]
fn get_range_scans_only_the_overlapping_chunk() {
  let Fixture { store, cluster, .. } = fixture();
  let value = vec![b'a'; 200_000];
  block_on(store.set(b"k", &value, SetCfg::default())).unwrap();
  let start = STRING_CHUNK_BYTES as i64 + 10;
  let slice = block_on(store.get_range(b"k", start, start + 5)).unwrap();
  assert_eq!(slice.len(), 6);
  assert_eq!(cluster.scan_limit_li().last().copied(), Some(1));
}

#[test]
fn zero_absolute_deadline_deletes_the_key() {
  let store = store();
  block_on(store.set(b"px", b"v1", SetCfg::default())).unwrap();
  block_on(store.set(
    b"px",
    b"v2",
    SetCfg {
      expire: Some(Expire::PxAt(0)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(block_on(store.get(b"px")).unwrap(), None);

  block_on(store.set(b"ex", b"v1", SetCfg::default())).unwrap();
  block_on(store.set(
    b"ex",
    b"v2",
    SetCfg {
      expire: Some(Expire::ExAt(0)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(block_on(store.get(b"ex")).unwrap(), None);
}

#[test]
fn set_rejects_zero_relative_expire() {
  let store = store();
  for expire in [Expire::Ex(0), Expire::Px(0)] {
    assert!(matches!(
      block_on(store.set(
        b"k",
        b"v",
        SetCfg {
          expire: Some(expire),
          ..SetCfg::default()
        },
      )),
      Err(Error::BadOption)
    ));
  }
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);

  block_on(store.set(b"k", b"keep", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.set(
      b"k",
      b"gone",
      SetCfg {
        expire: Some(Expire::Ex(0)),
        ..SetCfg::default()
      },
    )),
    Err(Error::BadOption)
  ));
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(b"keep".to_vec()));
}

#[test]
fn set_validates_expire_before_nx_xx_abort() {
  let store = store();
  block_on(store.set(b"k", b"v1", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.set(
      b"k",
      b"v2",
      SetCfg {
        nx: true,
        expire: Some(Expire::Ex(0)),
        ..SetCfg::default()
      },
    )),
    Err(Error::BadOption)
  ));
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(b"v1".to_vec()));

  assert!(matches!(
    block_on(store.set(
      b"missing",
      b"v",
      SetCfg {
        xx: true,
        expire: Some(Expire::Px(0)),
        ..SetCfg::default()
      },
    )),
    Err(Error::BadOption)
  ));
  assert!(matches!(
    block_on(store.set(
      b"k",
      b"v2",
      SetCfg {
        nx: true,
        expire: Some(Expire::Ex(u64::MAX)),
        ..SetCfg::default()
      },
    )),
    Err(Error::Overflow)
  ));
  assert!(matches!(
    block_on(store.set(
      b"missing",
      b"v",
      SetCfg {
        xx: true,
        expire: Some(Expire::Px(u64::MAX)),
        ..SetCfg::default()
      },
    )),
    Err(Error::Overflow)
  ));
}

#[test]
fn overwriting_bct_container_with_string_clears_the_flag() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  seed_meta(&cluster, &keyspace, b"set", ValkeyType::Hash, 1, true);
  block_on(store.set(b"set", b"v", SetCfg::default())).unwrap();

  seed_meta(&cluster, &keyspace, b"mset", ValkeyType::Hash, 1, true);
  block_on(store.mset(&[(b"mset".to_vec(), b"v".to_vec())])).unwrap();

  for key in [b"set".as_slice(), b"mset".as_slice()] {
    let meta = meta_of(&cluster, &keyspace, key);
    assert_eq!(meta.kind, ValkeyType::String);
    assert!(!meta.bct_enabled());
  }
}

#[test]
fn set_get_returns_old_value_when_nx_aborts() {
  let store = store();
  block_on(store.set(b"k", b"v1", SetCfg::default())).unwrap();
  let outcome = block_on(store.set(
    b"k",
    b"v2",
    SetCfg {
      nx: true,
      get: true,
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(!outcome.applied);
  assert_eq!(outcome.old, Some(b"v1".to_vec()));

  let ok = block_on(store.set(
    b"k",
    b"v3",
    SetCfg {
      xx: true,
      get: true,
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(ok.applied);
  assert_eq!(ok.old, Some(b"v1".to_vec()));
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(b"v3".to_vec()));
}

#[test]
fn set_range_pads_the_gap() {
  let store = store();
  block_on(store.set(b"k", b"Hello", SetCfg::default())).unwrap();
  assert_eq!(block_on(store.set_range(b"k", 10, b"World")).unwrap(), 15);
  assert_eq!(
    block_on(store.get(b"k")).unwrap(),
    Some(b"Hello\0\0\0\0\0World".to_vec())
  );
  assert_eq!(block_on(store.set_range(b"new", 2, b"abc")).unwrap(), 5);
  assert_eq!(
    block_on(store.get(b"new")).unwrap(),
    Some(b"\0\0abc".to_vec())
  );
  assert_eq!(block_on(store.set_range(b"empty", 5, b"")).unwrap(), 0);
  assert_eq!(block_on(store.get(b"empty")).unwrap(), None);
}

#[test]
fn integer_arithmetic_and_overflow() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  assert_eq!(block_on(store.incr(b"n")).unwrap(), 1);
  assert_eq!(block_on(store.incr(b"n")).unwrap(), 2);
  assert_eq!(block_on(store.incr_by(b"n", 10)).unwrap(), 12);
  assert_eq!(block_on(store.decr(b"n")).unwrap(), 11);
  assert_eq!(block_on(store.decr_by(b"n", 5)).unwrap(), 6);
  let meta = meta_of(&cluster, &keyspace, b"n");
  assert_eq!(meta.encoding_tag(), STRING_ENC_INT64);
  assert_eq!(meta.ext_header.len(), STRING_INT64_BYTES);
  assert_eq!(block_on(store.get(b"n")).unwrap(), Some(b"6".to_vec()));

  // A canonical integer SET takes the inline fast path, while a text form with
  // leading zeroes keeps its exact bytes.
  block_on(store.set(b"canon", b"-42", SetCfg::default())).unwrap();
  assert_eq!(
    meta_of(&cluster, &keyspace, b"canon").encoding_tag(),
    STRING_ENC_INT64
  );
  block_on(store.set(b"padded", b"007", SetCfg::default())).unwrap();
  assert_ne!(
    meta_of(&cluster, &keyspace, b"padded").encoding_tag(),
    STRING_ENC_INT64
  );
  assert_eq!(
    block_on(store.get(b"padded")).unwrap(),
    Some(b"007".to_vec())
  );

  block_on(store.set(b"bad", b"12x", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.incr(b"bad")),
    Err(Error::BadInteger)
  ));

  let max = i64::MAX.to_string();
  block_on(store.set(b"max", max.as_bytes(), SetCfg::default())).unwrap();
  assert!(matches!(block_on(store.incr(b"max")), Err(Error::Overflow)));
}

#[test]
fn float_arithmetic_rejects_non_finite_value() {
  let store = store();
  block_on(store.set(b"f", b"10.5", SetCfg::default())).unwrap();
  assert_eq!(block_on(store.incr_by_float(b"f", 0.25)).unwrap(), 10.75);
  assert_eq!(block_on(store.get(b"f")).unwrap(), Some(b"10.75".to_vec()));
  // zmij emits the shortest exact form, which keeps all 17 significant digits
  // needed to round-trip a binary double.
  block_on(store.set(b"precise", b"0.1", SetCfg::default())).unwrap();
  assert_eq!(
    block_on(store.incr_by_float(b"precise", 0.2)).unwrap(),
    0.300_000_000_000_000_04
  );
  assert_eq!(
    block_on(store.get(b"precise")).unwrap(),
    Some(b"0.30000000000000004".to_vec())
  );

  assert!(matches!(
    block_on(store.incr_by_float(b"f", f64::NAN)),
    Err(Error::BadFloat)
  ));
  assert!(matches!(
    block_on(store.incr_by_float(b"f", f64::INFINITY)),
    Err(Error::BadFloat)
  ));

  block_on(store.set(b"bad", b"nope", SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.incr_by_float(b"bad", 1.0)),
    Err(Error::BadFloat)
  ));

  let max = f64::MAX.to_string();
  block_on(store.set(b"huge", max.as_bytes(), SetCfg::default())).unwrap();
  assert!(matches!(
    block_on(store.incr_by_float(b"huge", f64::MAX)),
    Err(Error::Overflow)
  ));
}

#[test]
fn set_option_apply_nx_xx_keep_ttl_and_get() {
  let store = store();
  let base = now_ms();

  let first = block_on(store.set(
    b"k",
    b"v1",
    SetCfg {
      expire: Some(Expire::Px(5_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(first.applied);
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), 5_000);

  let nx = block_on(store.set(
    b"k",
    b"v2",
    SetCfg {
      nx: true,
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(!nx.applied);
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(b"v1".to_vec()));

  let missing_xx = block_on(store.set(
    b"missing",
    b"v",
    SetCfg {
      xx: true,
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(!missing_xx.applied);

  set_now(base + 1_000);
  block_on(store.set(
    b"k",
    b"v3",
    SetCfg {
      keep_ttl: true,
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), 4_000);

  let got = block_on(store.set(
    b"k",
    b"v4",
    SetCfg {
      get: true,
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(got.applied);
  assert_eq!(got.old, Some(b"v3".to_vec()));
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), -1);
}

#[test]
fn set_in_the_past_discards_the_key() {
  let store = store();
  let now = now_ms();
  block_on(store.set(b"k", b"v1", SetCfg::default())).unwrap();
  let outcome = block_on(store.set(
    b"k",
    b"v2",
    SetCfg {
      expire: Some(Expire::PxAt(now - 1)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(outcome.applied);
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
}

#[test]
fn set_supports_every_expire_form() {
  let store = store();
  let base = now_ms();
  block_on(store.set(
    b"ex",
    b"v",
    SetCfg {
      expire: Some(Expire::Ex(10)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(block_on(store.pttl(b"ex")).unwrap(), 10_000);

  block_on(store.set(
    b"exat",
    b"v",
    SetCfg {
      expire: Some(Expire::ExAt((base + 20_000) / 1000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(block_on(store.pttl(b"exat")).unwrap() > 18_000);

  block_on(store.set(
    b"pxat",
    b"v",
    SetCfg {
      expire: Some(Expire::PxAt(base + 30_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert!(block_on(store.pttl(b"pxat")).unwrap() > 28_000);

  assert!(matches!(
    block_on(store.set(
      b"bad",
      b"v",
      SetCfg {
        nx: true,
        xx: true,
        ..SetCfg::default()
      },
    )),
    Err(Error::BadOption)
  ));
  assert!(matches!(
    block_on(store.set(
      b"bad",
      b"v",
      SetCfg {
        keep_ttl: true,
        expire: Some(Expire::Ex(1)),
        ..SetCfg::default()
      },
    )),
    Err(Error::BadOption)
  ));
}

#[test]
fn mset_mget_and_msetnx() {
  let store = store();
  let pair_li = vec![
    (b"a".to_vec(), b"1".to_vec()),
    (b"b".to_vec(), b"2".to_vec()),
    (b"c".to_vec(), b"3".to_vec()),
  ];
  block_on(store.mset(&pair_li)).unwrap();
  assert_eq!(
    block_on(store.mget(&[b"a".to_vec(), b"b".to_vec(), b"x".to_vec()])).unwrap(),
    vec![Some(b"1".to_vec()), Some(b"2".to_vec()), None]
  );
  assert!(!block_on(store.msetnx(&[(b"a".to_vec(), b"9".to_vec())])).unwrap());
  assert!(block_on(store.msetnx(&[(b"x".to_vec(), b"9".to_vec())])).unwrap());
  assert_eq!(block_on(store.get(b"x")).unwrap(), Some(b"9".to_vec()));
}

#[test]
fn mset_duplicate_key_keeps_the_last_value() {
  let Fixture {
    store,
    cluster,
    keyspace,
  } = fixture();
  let pair_li = vec![
    (b"k".to_vec(), vec![b'a'; 140_000]),
    (b"k".to_vec(), vec![b'b'; 8]),
  ];
  block_on(store.mset(&pair_li)).unwrap();
  assert_eq!(block_on(store.get(b"k")).unwrap(), Some(vec![b'b'; 8]));
  let version = version_of(&cluster, &keyspace, b"k");
  assert!(chunk_value(&cluster, &keyspace, version, 0).is_none());
}

#[test]
fn expiry_is_lazy_and_persist_clears_it() {
  let store = store();
  let base = now_ms();
  block_on(store.set(
    b"k",
    b"v",
    SetCfg {
      expire: Some(Expire::Px(1_000)),
      ..SetCfg::default()
    },
  ))
  .unwrap();
  assert_eq!(block_on(store.ttl(b"k")).unwrap(), 1);
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), 1_000);
  assert!(block_on(store.persist(b"k")).unwrap());
  assert_eq!(block_on(store.ttl(b"k")).unwrap(), -1);
  assert!(!block_on(store.persist(b"k")).unwrap());

  block_on(store.pexpire(b"k", 2_000)).unwrap();
  assert_eq!(block_on(store.pttl(b"k")).unwrap(), 2_000);
  set_now(base + 2_001);
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  assert_eq!(block_on(store.ttl(b"k")).unwrap(), -2);
}

#[test]
fn expire_relative_and_absolute_deadline() {
  let store = store();
  let base = now_ms();
  block_on(store.set(b"k", b"v", SetCfg::default())).unwrap();
  assert!(block_on(store.expire(b"k", 10)).unwrap());
  assert_eq!(block_on(store.ttl(b"k")).unwrap(), 10);
  assert!(block_on(store.expire_at(b"k", ((base + 30_000) / 1000) as i64)).unwrap());
  assert!(block_on(store.pttl(b"k")).unwrap() > 20_000);
  assert!(block_on(store.pexpire_at(b"k", (base + 40_000) as i64)).unwrap());
  assert!(block_on(store.pttl(b"k")).unwrap() > 30_000);
  assert!(block_on(store.pexpire(b"k", 0)).unwrap());
  assert_eq!(block_on(store.get(b"k")).unwrap(), None);
  assert!(!block_on(store.expire(b"k", 1)).unwrap());
}

#[test]
fn small_inline_budget_round_trips_chunked_values() {
  let (store, cluster, keyspace) = store_with_inline(1_024);
  for len in [1_025_usize, 65_536, 65_537, 200_000] {
    let key = format!("k{len}").into_bytes();
    let value: Vec<u8> = (0..len).map(|idx| (idx % 251) as u8).collect();
    block_on(store.set(&key, &value, SetCfg::default())).unwrap();
    assert_eq!(block_on(store.get(&key)).unwrap(), Some(value.clone()));
    assert_eq!(
      block_on(store.mget(slice::from_ref(&key))).unwrap(),
      vec![Some(value.clone())]
    );
    assert_eq!(block_on(store.get_range(&key, 0, -1)).unwrap(), value);
    let meta = meta_of(&cluster, &keyspace, &key);
    assert!(meta.owns_external_rows());
    let chunk_cnt = len.div_ceil(STRING_CHUNK_BYTES);
    let last = u32::try_from(chunk_cnt - 1).unwrap();
    let past = u32::try_from(chunk_cnt).unwrap();
    assert!(chunk_value(&cluster, &keyspace, meta.version, last).is_some());
    assert!(chunk_value(&cluster, &keyspace, meta.version, past).is_none());

    let mut grown = value.clone();
    grown.extend_from_slice(b"0123456789");
    assert_eq!(
      block_on(store.append(&key, b"0123456789")).unwrap(),
      grown.len()
    );
    assert_eq!(
      block_on(store.mget(slice::from_ref(&key))).unwrap(),
      vec![Some(grown.clone())]
    );
    let patch = b"XYZWVUT";
    let offset = (grown.len() - patch.len()).min(STRING_CHUNK_BYTES - 3);
    grown[offset..offset + patch.len()].copy_from_slice(patch);
    assert_eq!(
      block_on(store.set_range(&key, offset, patch)).unwrap(),
      grown.len()
    );
    assert_eq!(block_on(store.get(&key)).unwrap(), Some(grown.clone()));
    if grown.len() > STRING_CHUNK_BYTES {
      let begin = STRING_CHUNK_BYTES - 2;
      assert_eq!(
        block_on(store.get_range(&key, begin as i64, (begin + 6) as i64)).unwrap(),
        grown[begin..begin + 7].to_vec()
      );
    }
  }
}

#[test]
fn del_unlink_exists_and_type() {
  let store = store();
  block_on(store.set(b"a", b"1", SetCfg::default())).unwrap();
  block_on(store.set(b"b", b"2", SetCfg::default())).unwrap();
  assert_eq!(
    block_on(store.exists(&[b"a".to_vec(), b"b".to_vec(), b"a".to_vec()])).unwrap(),
    3
  );
  assert_eq!(
    block_on(store.type_of(b"a")).unwrap(),
    Some(ValkeyType::String)
  );
  assert_eq!(block_on(store.type_of(b"missing")).unwrap(), None);
  assert_eq!(
    block_on(store.del(&[b"a".to_vec(), b"a".to_vec(), b"b".to_vec()])).unwrap(),
    2
  );
  assert_eq!(block_on(store.exists(&[b"a".to_vec()])).unwrap(), 0);
  assert_eq!(block_on(store.unlink(&[b"b".to_vec()])).unwrap(), 0);
}
