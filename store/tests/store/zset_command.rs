use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_store::{
  Error, GcDrain, GcTask, SetCfg, SubTag, ValkeyStore, ZAddCfg, ZAddOutcome, ZItem, ZRangeBy,
  ZRangeCfg, ZScoreBound, decode_meta, gc_queue_end, gc_queue_prefix, meta_key,
};

use super::fixture::{block_on, fixture, item, now_ms, org, phys, set_now};

fn drain_all(store: &ValkeyStore<MockTiKvClient>) -> GcDrain {
  let mut total = GcDrain::default();
  for _ in 0..64 {
    let drain = block_on(store.drain_gc(16)).unwrap();
    total.task_cnt += drain.task_cnt;
    if drain.task_cnt == 0 {
      break;
    }
  }
  total
}

/// Distinct elements wide enough to exceed the 64 KiB inline cap when combined.
fn wide_seed_li(cnt: usize, width: usize) -> Vec<ZItem> {
  (0..cnt)
    .map(|idx| {
      let mut member = vec![b'w'; width];
      member[..4].copy_from_slice(format!("{idx:04}").as_bytes());
      item(idx as f64, &member)
    })
    .collect()
}

#[test]
fn zadd_scores_updates_and_order() {
  let f = fixture();
  let seed_li = vec![item(2.0, b"b"), item(1.0, b"a"), item(3.0, b"c")];
  let out = block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  assert_eq!(out.added, 3);
  assert_eq!(out.changed, 0);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 3);
  assert_eq!(block_on(f.store.zscore(b"z", b"a")).unwrap(), Some(1.0));
  assert_eq!(block_on(f.store.zscore(b"z", b"missing")).unwrap(), None);
  assert_eq!(
    block_on(
      f.store
        .zmscore(b"z", &[b"c".to_vec(), b"missing".to_vec(), b"a".to_vec()])
    )
    .unwrap(),
    vec![Some(3.0), None, Some(1.0)]
  );
  let range = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: -1 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let member_li: Vec<&[u8]> = range.iter().map(|entry| entry.member.as_slice()).collect();
  assert_eq!(member_li, vec![b"a".as_slice(), b"b", b"c"]);
}

#[test]
fn zadd_conditions_and_ch_counts() {
  let f = fixture();
  block_on(f.store.zadd(
    b"z",
    &[item(1.0, b"a"), item(2.0, b"b")],
    ZAddCfg::default(),
  ))
  .unwrap();
  let nx = ZAddCfg {
    nx: true,
    ..ZAddCfg::default()
  };
  let out = block_on(f.store.zadd(b"z", &[item(9.0, b"a"), item(3.0, b"c")], nx)).unwrap();
  assert_eq!(out.added, 1);
  assert_eq!(block_on(f.store.zscore(b"z", b"a")).unwrap(), Some(1.0));
  let xx = ZAddCfg {
    xx: true,
    ..ZAddCfg::default()
  };
  let out = block_on(f.store.zadd(b"z", &[item(4.0, b"a"), item(5.0, b"d")], xx)).unwrap();
  assert_eq!(out.added, 0);
  assert_eq!(out.changed, 1);
  let gt = ZAddCfg {
    gt: true,
    ..ZAddCfg::default()
  };
  let out = block_on(f.store.zadd(b"z", &[item(3.0, b"a"), item(9.0, b"b")], gt)).unwrap();
  assert_eq!(out.changed, 1);
  let ch = ZAddCfg {
    gt: true,
    ch: true,
    ..ZAddCfg::default()
  };
  let out = block_on(f.store.zadd(b"z", &[item(7.0, b"a")], ch)).unwrap();
  assert_eq!(out.changed, 1);
  assert_eq!(block_on(f.store.zscore(b"z", b"a")).unwrap(), Some(7.0));
  let lt = ZAddCfg {
    lt: true,
    ..ZAddCfg::default()
  };
  let out = block_on(f.store.zadd(b"z", &[item(8.0, b"a")], lt)).unwrap();
  assert_eq!(out.changed, 0);
  assert!(matches!(
    block_on(f.store.zadd(
      b"z",
      &[item(1.0, b"a")],
      ZAddCfg {
        nx: true,
        gt: true,
        ..ZAddCfg::default()
      }
    )),
    Err(Error::BadOption)
  ));
}

#[test]
fn infinity_scores_are_stored_and_ordered() {
  let f = fixture();
  let seed_li = [
    item(f64::INFINITY, b"high"),
    item(f64::NEG_INFINITY, b"low"),
    item(0.0, b"mid"),
  ];
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zscore(b"z", b"high")).unwrap(),
    Some(f64::INFINITY)
  );
  assert_eq!(
    block_on(f.store.zscore(b"z", b"low")).unwrap(),
    Some(f64::NEG_INFINITY)
  );
  let range = block_on(f.store.zrange(
    b"z",
    &ZRangeBy::Index { start: 0, stop: -1 },
    ZRangeCfg::default(),
  ))
  .unwrap();
  let member_li: Vec<&[u8]> = range.iter().map(|entry| entry.member.as_slice()).collect();
  assert_eq!(member_li, vec![b"low".as_slice(), b"mid", b"high"]);
  assert_eq!(
    block_on(
      f.store
        .zcount(b"z", ZScoreBound::NegInf, ZScoreBound::PosInf)
    )
    .unwrap(),
    3
  );
  assert_eq!(
    block_on(f.store.zcount(
      b"z",
      ZScoreBound::Excl(f64::NEG_INFINITY),
      ZScoreBound::PosInf
    ))
    .unwrap(),
    2
  );
  assert!(matches!(
    block_on(
      f.store
        .zcount(b"z", ZScoreBound::Incl(f64::NAN), ZScoreBound::PosInf)
    ),
    Err(Error::BadFloat)
  ));
}

#[test]
fn zincrby_updates_and_creates_scores() {
  let f = fixture();
  assert_eq!(block_on(f.store.zincrby(b"z", b"a", 2.5)).unwrap(), 2.5);
  assert_eq!(block_on(f.store.zincrby(b"z", b"a", -0.5)).unwrap(), 2.0);
  assert_eq!(block_on(f.store.zscore(b"z", b"a")).unwrap(), Some(2.0));
  assert!(matches!(
    block_on(f.store.zincrby(b"z", b"a", f64::NAN)),
    Err(Error::BadFloat)
  ));
  assert!(matches!(
    block_on(
      f.store
        .zadd(b"z", &[item(f64::NAN, b"x")], ZAddCfg::default())
    ),
    Err(Error::BadFloat)
  ));
}

#[test]
fn inline_container_promotes_past_the_byte_cap() {
  let f = fixture();
  let small = vec![item(1.0, b"a"), item(2.0, b"b"), item(3.0, b"c")];
  block_on(f.store.zadd(b"z", &small, ZAddCfg::default())).unwrap();
  assert_eq!(f.meta(b"z").unwrap().encoding_tag(), 0);
  let more = wide_seed_li(20, 3_300);
  block_on(f.store.zadd(b"z", &more, ZAddCfg::default())).unwrap();
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  assert_eq!(meta.exact_len, 23);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 23);
  assert_eq!(f.tag_pair_li(meta.version, SubTag::Index).len(), 23);
  assert_eq!(f.tag_pair_li(meta.version, SubTag::Data).len(), 23);
}

#[test]
fn oversized_member_promotes_without_a_narrow_cast() {
  let f = fixture();
  block_on(
    f.store
      .zadd(b"z", &[item(1.0, b"small")], ZAddCfg::default()),
  )
  .unwrap();
  assert_eq!(f.meta(b"z").unwrap().encoding_tag(), 0);
  let big = vec![b'x'; 70_000];
  let big_li = [item(2.0, &big)];
  let out = block_on(f.store.zadd(b"z", &big_li, ZAddCfg::default())).unwrap();
  assert_eq!(out.added, 1);
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 2);
  assert_eq!(block_on(f.store.zscore(b"z", &big)).unwrap(), Some(2.0));
  assert_eq!(
    block_on(f.store.zrem(
      b"z",
      &big_li.iter().map(|i| i.member.clone()).collect::<Vec<_>>()
    ))
    .unwrap(),
    1
  );
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 1);
}

#[test]
fn zrem_drops_an_empty_external_container() {
  let f = fixture();
  let seed_li = wide_seed_li(30, 2_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  let member_li: Vec<Vec<u8>> = seed_li.iter().map(|entry| entry.member.clone()).collect();
  assert_eq!(block_on(f.store.zrem(b"z", &member_li)).unwrap(), 30);
  assert!(f.meta(b"z").is_none());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 0);
  drain_all(&f.store);
  assert!(f.tag_pair_li(meta.version, SubTag::Index).is_empty());
  assert!(f.tag_pair_li(meta.version, SubTag::Data).is_empty());
}

#[test]
fn wrong_type_is_rejected_on_every_command() {
  let f = fixture();
  block_on(f.store.set(b"str", b"v", SetCfg::default())).unwrap();
  let pair = [item(1.0, b"a")];
  assert!(matches!(
    block_on(f.store.zadd(b"str", &pair, ZAddCfg::default())),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.zadd(b"str", &[], ZAddCfg::default())),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.zpopmin(b"str", Some(0))),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.zpopmax(b"str", Some(0))),
    Err(Error::WrongType)
  ));
  assert!(
    block_on(f.store.zpopmin(b"absent", Some(0)))
      .unwrap()
      .is_empty()
  );
  assert!(matches!(
    block_on(f.store.zscore(b"str", b"a")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.zcard(b"str")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(f.store.zrange(
      b"str",
      &ZRangeBy::Index { start: 0, stop: -1 },
      ZRangeCfg::default()
    )),
    Err(Error::WrongType)
  ));
  assert_eq!(
    block_on(f.store.zrem(b"absent", &[b"a".to_vec()])).unwrap(),
    0
  );
}

#[test]
fn ttl_expiry_drops_the_container_and_queues_gc() {
  let f = fixture();
  let seed_li = wide_seed_li(30, 2_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.encoding_tag(), 1);
  assert!(block_on(f.store.expire(b"z", 1)).unwrap());
  set_now(now_ms() + 2_000);
  // The read path reports zero and defers cleanup to the GC drain.
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 0);
  assert!(f.meta(b"z").is_some());
  drain_all(&f.store);
  assert!(f.meta(b"z").is_none());
  assert!(f.tag_pair_li(meta.version, SubTag::Index).is_empty());
  set_now(1_700_000_000_000);
}

#[test]
fn del_queues_the_whole_version_for_lazy_gc() {
  let f = fixture();
  let seed_li = wide_seed_li(30, 2_200);
  block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  let meta = f.meta(b"z").unwrap();
  assert_eq!(block_on(f.store.del(&[b"z".to_vec()])).unwrap(), 1);
  assert!(f.meta(b"z").is_none());
  assert!(!f.tag_pair_li(meta.version, SubTag::Index).is_empty());
  let drain = drain_all(&f.store);
  assert_eq!(drain.task_cnt, 1);
  assert!(f.tag_pair_li(meta.version, SubTag::Index).is_empty());
  assert!(f.tag_pair_li(meta.version, SubTag::Data).is_empty());
}

#[test]
fn zadd_xx_on_a_missing_key_writes_nothing() {
  let f = fixture();
  let xx = ZAddCfg {
    xx: true,
    ..ZAddCfg::default()
  };
  let out = block_on(f.store.zadd(b"z", &[item(1.0, b"a")], xx)).unwrap();
  assert_eq!(out, ZAddOutcome::default());
  assert!(f.meta(b"z").is_none());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 0);

  let xx_ch = ZAddCfg {
    xx: true,
    ch: true,
    ..ZAddCfg::default()
  };
  let out = block_on(f.store.zadd(b"z", &[item(1.0, b"a")], xx_ch)).unwrap();
  assert_eq!(out, ZAddOutcome::default());
  assert!(f.meta(b"z").is_none());

  let xx_incr = ZAddCfg {
    xx: true,
    incr: true,
    ..ZAddCfg::default()
  };
  let out = block_on(f.store.zadd(b"z", &[item(1.0, b"a")], xx_incr)).unwrap();
  assert_eq!(out, ZAddOutcome::default());
  assert_eq!(out.score, None);
  assert!(f.meta(b"z").is_none());
}

#[test]
fn full_range_removal_drops_the_container_in_one_step() {
  let fixture = fixture();
  let s = &fixture.store;
  let seed_li = wide_seed_li(200, 400);
  block_on(s.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  let raw = fixture
    .cluster
    .get_value(
      &fixture.keyspace.pack(&meta_key(org(), phys(), b"z")),
      fixture.cluster.tso_one(),
    )
    .unwrap();
  let version = decode_meta(&raw).unwrap().version;
  assert_eq!(
    block_on(s.zremrangebyscore(b"z", ZScoreBound::NegInf, ZScoreBound::PosInf)).unwrap(),
    200
  );
  assert_eq!(block_on(s.zcard(b"z")).unwrap(), 0);
  let begin = fixture.keyspace.pack(&gc_queue_prefix(org(), phys()));
  let end = fixture.keyspace.pack(&gc_queue_end(org(), phys()));
  let task_li: Vec<GcTask> = fixture
    .cluster
    .scan_range(&begin, &end, fixture.cluster.tso_one(), 16)
    .into_iter()
    .map(|(_, raw)| GcTask::decode(&raw).unwrap())
    .collect();
  assert!(
    task_li.iter().any(|task| task.version.get() == version),
    "the whole sorted set must be handed to GC"
  );
}

#[test]
fn inline_batch_add_updates_and_inserts_in_one_linear_pass() {
  let f = fixture();
  let seed_li: Vec<ZItem> = (0..40)
    .map(|idx| item(idx as f64, format!("m{idx:04}").as_bytes()))
    .collect();
  let out = block_on(f.store.zadd(b"z", &seed_li, ZAddCfg::default())).unwrap();
  assert_eq!(out.added, 40);
  assert_eq!(f.meta(b"z").unwrap().encoding_tag(), 0);

  let mut batch_li: Vec<ZItem> = (0..40)
    .map(|idx| item(1_000.0 + idx as f64, format!("m{idx:04}").as_bytes()))
    .collect();
  batch_li.push(item(7.0, b"fresh"));
  batch_li.push(item(8.0, b"fresh"));
  let out = block_on(f.store.zadd(b"z", &batch_li, ZAddCfg::default())).unwrap();
  assert_eq!(out.added, 1);
  assert_eq!(out.changed, 40);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 41);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"m0000")).unwrap(),
    Some(1_000.0)
  );
  assert_eq!(block_on(f.store.zscore(b"z", b"fresh")).unwrap(), Some(8.0));
  assert_eq!(f.meta(b"z").unwrap().encoding_tag(), 0);
}
