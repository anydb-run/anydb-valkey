//! Sorted-set trim full-removal fast paths and large local rewrite coverage.

use anydb_kv::{CdcClient, CdcOp, KvError};
use anydb_valkey_store::{
  COUNTER_SHARD_CNT, CounterDelta, Error, GcTask, SubTag, ZAddCfg, ZItem, ZLexBound, ZRangeBy,
  ZRangeCfg, ZScoreBound, counter_shard_of, counter_slot_key, decode_meta, encode_meta,
  gc_queue_end, gc_queue_prefix, meta_key, parse_meta_key, parse_version_key, sub_key, version_end,
  version_start, zset_score_decode,
};
use hio::spawn_local;

use super::fixture::{Fixture, block_on, fixture, org, phys};

pub(super) fn score_li(cnt: usize) -> Vec<ZItem> {
  (0..cnt)
    .map(|idx| ZItem::new(idx as f64, format!("q{idx:05}").into_bytes()))
    .collect()
}

pub(super) fn promote_sharded(f: &Fixture, key: &[u8], item_li: &[ZItem]) {
  let mut count_li = vec![0_i64; usize::from(COUNTER_SHARD_CNT)];
  for item in item_li {
    let slot = usize::from(counter_shard_of(&item.member));
    if let Some(count) = count_li.get_mut(slot) {
      *count = count.saturating_add(1);
    }
  }
  let mut meta = f.meta(key).unwrap();
  meta.len_mode = 1;
  meta.exact_len = -1;
  let meta_row = meta_key(org(), phys(), key);
  let mut write_li = vec![(
    f.keyspace.pack(&meta_row),
    Some(encode_meta(&meta).unwrap()),
  )];
  for (slot, count) in count_li.into_iter().enumerate() {
    if count == 0 {
      continue;
    }
    let slot = u8::try_from(slot).unwrap();
    let slot_key = counter_slot_key(org(), phys(), meta.version, slot);
    write_li.push((
      f.keyspace.pack(&slot_key),
      Some(CounterDelta::encode(count).to_vec()),
    ));
  }
  let start_ts = f.cluster.tso_one();
  let commit_ts = f.cluster.tso_one();
  f.cluster.commit_write(write_li, start_ts, commit_ts, 0);
}

pub(super) fn gc_task_li(f: &Fixture) -> Vec<GcTask> {
  let begin = f.keyspace.pack(&gc_queue_prefix(org(), phys()));
  let end = f.keyspace.pack(&gc_queue_end(org(), phys()));
  f.cluster
    .scan_range(&begin, &end, f.cluster.tso_one(), 4_096)
    .into_iter()
    .map(|(_, raw)| GcTask::decode(&raw).unwrap())
    .collect()
}

pub(super) fn version_row_cnt(f: &Fixture, version: u64) -> usize {
  let begin = f.keyspace.pack(&version_start(org(), phys(), version));
  let end = f.keyspace.pack(&version_end(org(), phys(), version));
  f.cluster
    .scan_range(&begin, &end, f.cluster.tso_one(), 4_096)
    .len()
}

pub(super) fn drain_all(f: &Fixture) -> usize {
  let mut total = 0_usize;
  for _ in 0..64 {
    let drain = block_on(f.store.drain_gc(16)).unwrap();
    total = total.saturating_add(drain.task_cnt);
    if drain.task_cnt == 0 {
      break;
    }
  }
  total
}

#[test]
fn full_rank_trim_skips_tree_and_individual_deletes() {
  let f = fixture();
  let item_li = score_li(8_200);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  assert!(!old.bct_enabled());
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z", 0, -1)).unwrap(),
    8_200
  );
  assert!(f.meta(b"z").is_none());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 0);
  assert!(f.tag_pair_li(old.version, SubTag::Bct).is_empty());
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), 8_200);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Index).len(), 8_200);
  let task_li = gc_task_li(&f);
  assert!(task_li.iter().any(|task| task.version.get() == old.version));
}

#[test]
fn rank_trim_handles_negative_out_of_range_and_empty() {
  let f = fixture();
  let item_li = score_li(80);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z", -1_000, -1)).unwrap(),
    80
  );
  assert!(f.meta(b"z").is_none());

  let item_li = score_li(80);
  block_on(f.store.zadd(b"z2", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(block_on(f.store.zremrangebyrank(b"z2", -3, -1)).unwrap(), 3);
  assert_eq!(block_on(f.store.zcard(b"z2")).unwrap(), 77);
  assert_eq!(
    block_on(f.store.zscore(b"z2", b"q00076")).unwrap(),
    Some(76.0)
  );
  assert_eq!(block_on(f.store.zscore(b"z2", b"q00077")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z2", 1_000, 2_000)).unwrap(),
    0
  );
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z2", 0, -1_000)).unwrap(),
    0
  );
  assert_eq!(block_on(f.store.zremrangebyrank(b"z2", 10, 5)).unwrap(), 0);
  assert_eq!(block_on(f.store.zcard(b"z2")).unwrap(), 77);

  assert_eq!(
    block_on(f.store.zremrangebyrank(b"missing", 0, -1)).unwrap(),
    0
  );
  let inline_li = vec![
    ZItem::new(1.0, b"a".to_vec()),
    ZItem::new(2.0, b"b".to_vec()),
  ];
  block_on(f.store.zadd(b"inline", &inline_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"inline", 5, 10)).unwrap(),
    0
  );
  assert_eq!(block_on(f.store.zcard(b"inline")).unwrap(), 2);
}

#[test]
fn sharded_full_trim_reports_exact_card_and_retires_slots() {
  let f = fixture();
  let item_li = score_li(80);
  block_on(f.store.zadd(b"zr", &item_li, ZAddCfg::default())).unwrap();
  promote_sharded(&f, b"zr", &item_li);
  let rank_meta = f.meta(b"zr").unwrap();
  assert_ne!(rank_meta.len_mode, 0);
  assert_eq!(rank_meta.exact_len, -1);
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"zr", -1_000, -1)).unwrap(),
    80
  );
  assert!(f.meta(b"zr").is_none());
  assert_eq!(f.shard_sum(rank_meta.version), 0);
  assert_eq!(f.tag_pair_li(rank_meta.version, SubTag::Data).len(), 80);

  let item_li = score_li(80);
  block_on(f.store.zadd(b"zs", &item_li, ZAddCfg::default())).unwrap();
  promote_sharded(&f, b"zs", &item_li);
  let score_meta = f.meta(b"zs").unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebyscore(b"zs", ZScoreBound::NegInf, ZScoreBound::PosInf)
    )
    .unwrap(),
    80
  );
  assert!(f.meta(b"zs").is_none());
  assert_eq!(f.shard_sum(score_meta.version), 0);

  let item_li = score_li(80);
  block_on(f.store.zadd(b"zl", &item_li, ZAddCfg::default())).unwrap();
  promote_sharded(&f, b"zl", &item_li);
  let lex_meta = f.meta(b"zl").unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebylex(b"zl", &ZLexBound::NegInf, &ZLexBound::PosInf)
    )
    .unwrap(),
    80
  );
  assert!(f.meta(b"zl").is_none());
  assert_eq!(f.shard_sum(lex_meta.version), 0);

  let item_li = score_li(80);
  block_on(f.store.zadd(b"zp", &item_li, ZAddCfg::default())).unwrap();
  promote_sharded(&f, b"zp", &item_li);
  assert_eq!(block_on(f.store.zremrangebyrank(b"zp", 0, 9)).unwrap(), 10);
  let partial = f.meta(b"zp").unwrap();
  assert_ne!(partial.len_mode, 0);
  assert_eq!(partial.exact_len, -1);
  assert_eq!(f.shard_sum(partial.version), 70);
  assert_eq!(block_on(f.store.zcard(b"zp")).unwrap(), 70);
}

#[test]
fn score_infinity_and_finite_full_coverage_drop_atomically() {
  let f = fixture();
  let mut item_li = score_li(80);
  if let Some(first) = item_li.first_mut() {
    first.score = f64::NEG_INFINITY;
  }
  if let Some(last) = item_li.last_mut() {
    last.score = f64::INFINITY;
  }
  block_on(f.store.zadd(b"z1", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z1").unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebyscore(b"z1", ZScoreBound::NegInf, ZScoreBound::PosInf)
    )
    .unwrap(),
    80
  );
  assert!(f.meta(b"z1").is_none());
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), 80);

  let item_li = score_li(80);
  block_on(f.store.zadd(b"z2", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyscore(
      b"z2",
      ZScoreBound::Incl(f64::NEG_INFINITY),
      ZScoreBound::Incl(f64::INFINITY)
    ))
    .unwrap(),
    80
  );
  assert!(f.meta(b"z2").is_none());

  let item_li = score_li(80);
  block_on(f.store.zadd(b"z3", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z3").unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebyscore(b"z3", ZScoreBound::Incl(0.0), ZScoreBound::Incl(79.0))
    )
    .unwrap(),
    80
  );
  assert!(f.meta(b"z3").is_none());
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), 80);

  let mut item_li = score_li(4);
  item_li[0].score = f64::NEG_INFINITY;
  item_li[3].score = f64::INFINITY;
  block_on(f.store.zadd(b"z4", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyscore(
      b"z4",
      ZScoreBound::Excl(f64::NEG_INFINITY),
      ZScoreBound::Excl(f64::INFINITY)
    ))
    .unwrap(),
    2
  );
  assert_eq!(block_on(f.store.zcard(b"z4")).unwrap(), 2);
  assert_eq!(
    block_on(f.store.zscore(b"z4", b"q00000")).unwrap(),
    Some(f64::NEG_INFINITY)
  );
  assert_eq!(
    block_on(f.store.zscore(b"z4", b"q00003")).unwrap(),
    Some(f64::INFINITY)
  );
}

#[test]
fn lex_unbounded_and_finite_full_coverage_drop_atomically() {
  let f = fixture();
  let item_li = score_li(80);
  block_on(f.store.zadd(b"z1", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z1").unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebylex(b"z1", &ZLexBound::NegInf, &ZLexBound::PosInf)
    )
    .unwrap(),
    80
  );
  assert!(f.meta(b"z1").is_none());
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), 80);

  let item_li = score_li(80);
  block_on(f.store.zadd(b"z2", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebylex(b"z2", &ZLexBound::Incl(Vec::new()), &ZLexBound::PosInf)
    )
    .unwrap(),
    80
  );
  assert!(f.meta(b"z2").is_none());

  let item_li = score_li(80);
  block_on(f.store.zadd(b"z3", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z3").unwrap();
  assert_eq!(
    block_on(f.store.zremrangebylex(
      b"z3",
      &ZLexBound::Incl(b"q00000".to_vec()),
      &ZLexBound::Incl(b"q00079".to_vec())
    ))
    .unwrap(),
    80
  );
  assert!(f.meta(b"z3").is_none());
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), 80);

  let item_li = score_li(80);
  block_on(f.store.zadd(b"z4", &item_li, ZAddCfg::default())).unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebylex(b"z4", &ZLexBound::PosInf, &ZLexBound::PosInf)
    )
    .unwrap(),
    0
  );
  assert_eq!(
    block_on(f.store.zremrangebylex(
      b"z4",
      &ZLexBound::Incl(b"q00050".to_vec()),
      &ZLexBound::Incl(b"q00010".to_vec())
    ))
    .unwrap(),
    0
  );
  assert_eq!(block_on(f.store.zcard(b"z4")).unwrap(), 80);
}

#[test]
fn large_rank_trim_rebuilds_fresh_version() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z", 100, 2_099)).unwrap(),
    2_000
  );
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  assert_eq!(next.exact_len, 1_000);
  assert_eq!(next.len_mode, 0);
  assert!(!next.bct_enabled());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 1_000);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q00099")).unwrap(),
    Some(99.0)
  );
  assert_eq!(block_on(f.store.zscore(b"z", b"q00100")).unwrap(), None);
  assert_eq!(block_on(f.store.zscore(b"z", b"q02099")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q02100")).unwrap(),
    Some(2_100.0)
  );
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q02999")).unwrap(),
    Some(2_999.0)
  );
  assert_eq!(f.tag_pair_li(old.version, SubTag::Data).len(), 3_000);
  assert_eq!(f.tag_pair_li(old.version, SubTag::Index).len(), 3_000);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Data).len(), 1_000);
  assert_eq!(f.tag_pair_li(next.version, SubTag::Index).len(), 1_000);
  assert_eq!(
    block_on(f.store.zrank(b"z", b"q02100"))
      .unwrap()
      .unwrap()
      .rank,
    100
  );
  let task_li = gc_task_li(&f);
  assert!(task_li.iter().any(|task| task.version.get() == old.version));
}

#[test]
fn large_score_trim_rebuilds_fresh_version() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  assert_eq!(
    block_on(
      f.store
        .zremrangebyscore(b"z", ZScoreBound::Incl(100.0), ZScoreBound::Incl(2_099.0))
    )
    .unwrap(),
    2_000
  );
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  assert_eq!(next.exact_len, 1_000);
  assert!(!next.bct_enabled());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 1_000);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q00099")).unwrap(),
    Some(99.0)
  );
  assert_eq!(block_on(f.store.zscore(b"z", b"q00100")).unwrap(), None);
  assert_eq!(block_on(f.store.zscore(b"z", b"q02099")).unwrap(), None);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q02100")).unwrap(),
    Some(2_100.0)
  );
  assert_eq!(f.tag_pair_li(next.version, SubTag::Data).len(), 1_000);
  let task_li = gc_task_li(&f);
  assert!(task_li.iter().any(|task| task.version.get() == old.version));
}

#[test]
fn large_trim_publishes_fresh_version_atomically_for_cdc_projection() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  let checkpoint = f.cluster.tso_one();
  let mut cdc = CdcClient::subscribe(
    f.cluster.clone(),
    f.keyspace.codec().clone(),
    checkpoint,
    false,
    true,
  );
  assert_eq!(
    block_on(f.store.zremrangebyrank(b"z", 100, 2_099)).unwrap(),
    2_000
  );
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  let batch = block_on(cdc.poll()).unwrap();
  let meta_event_li: Vec<_> = batch
    .event_li
    .iter()
    .filter(|event| parse_meta_key(&event.key).is_some_and(|parsed| parsed.key == b"z"))
    .collect();
  assert_eq!(meta_event_li.len(), 1);
  let meta_event = meta_event_li[0];
  assert_eq!(meta_event.op, CdcOp::Update);
  let old_meta = decode_meta(meta_event.old_value.as_deref().unwrap()).unwrap();
  assert_eq!(old_meta.version, old.version);
  let new_meta = decode_meta(&meta_event.value).unwrap();
  assert_eq!(new_meta.version, next.version);
  assert_eq!(new_meta.exact_len, 1_000);
  let mut data_li: Vec<(Vec<u8>, f64)> = Vec::new();
  let mut index_cnt = 0_usize;
  for event in &batch.event_li {
    let Some(parsed) = parse_version_key(&event.key) else {
      continue;
    };
    assert_eq!(
      parsed.version, next.version,
      "unpublished or stale version row exposed"
    );
    assert_eq!(event.commit_ts, meta_event.commit_ts);
    assert_eq!(event.start_ts, meta_event.start_ts);
    assert_eq!(event.op, CdcOp::Insert);
    match parsed.sub_tag {
      SubTag::Data => {
        data_li.push((
          parsed.payload.to_vec(),
          zset_score_decode(&event.value).unwrap(),
        ));
      }
      SubTag::Index => index_cnt = index_cnt.saturating_add(1),
      other => panic!("unexpected zset rewrite row tag: {other:?}"),
    }
  }
  data_li.sort_by(|left, right| left.0.cmp(&right.0));
  let mut expect_li: Vec<(Vec<u8>, f64)> = item_li[..100]
    .iter()
    .chain(item_li[2_100..].iter())
    .map(|item| (item.member.clone(), item.score))
    .collect();
  expect_li.sort_by(|left, right| left.0.cmp(&right.0));
  assert_eq!(data_li, expect_li);
  assert_eq!(index_cnt, 1_000);
}

#[test]
fn large_lex_trim_rebuilds_fresh_version() {
  let f = fixture();
  let item_li: Vec<ZItem> = (0..3_000)
    .map(|idx| ZItem::new((2_999 - idx) as f64, format!("q{idx:05}").into_bytes()))
    .collect();
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  assert_eq!(
    block_on(f.store.zremrangebylex(
      b"z",
      &ZLexBound::Incl(b"q01000".to_vec()),
      &ZLexBound::Incl(b"q02999".to_vec())
    ))
    .unwrap(),
    2_000
  );
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  assert_eq!(next.exact_len, 1_000);
  assert!(!next.bct_enabled());
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 1_000);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q00000")).unwrap(),
    Some(2_999.0)
  );
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q00999")).unwrap(),
    Some(2_000.0)
  );
  assert_eq!(block_on(f.store.zscore(b"z", b"q01000")).unwrap(), None);
  assert_eq!(block_on(f.store.zscore(b"z", b"q02999")).unwrap(), None);
  let task_li = gc_task_li(&f);
  assert!(task_li.iter().any(|task| task.version.get() == old.version));
}

#[test]
fn full_rank_trim_conflicts_with_concurrent_write() {
  let f = fixture();
  let item_li = score_li(80);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let (store_a, client_a) = f.tracing_store();
  block_on(async {
    client_a.pause_next_prewrite();
    let fut = spawn_local(async move { store_a.zremrangebyrank(b"z", 0, -1).await });
    client_a.wait_until_paused().await;
    let late = [ZItem::new(999.0, b"late".to_vec())];
    assert_eq!(
      f.store
        .zadd(b"z", &late, ZAddCfg::default())
        .await
        .unwrap()
        .added,
      1
    );
    client_a.release_prewrite();
    assert!(matches!(
      fut.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  let meta = f.meta(b"z").unwrap();
  assert_eq!(meta.exact_len, 81);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 81);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"late")).unwrap(),
    Some(999.0)
  );
}

#[test]
fn full_trim_prewrites_only_metadata_and_gc_rows() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let (store_a, client_a) = f.tracing_store();
  assert_eq!(
    block_on(store_a.zremrangebyrank(b"z", 0, -1)).unwrap(),
    3_000
  );
  let key_li = client_a.prewrite_key_li();
  assert!(!key_li.is_empty());
  for key in &key_li {
    if let Some(parsed) = parse_version_key(key) {
      assert!(
        !matches!(parsed.sub_tag, SubTag::Data | SubTag::Index | SubTag::Bct),
        "full trim must not delete individual sorted-set rows"
      );
    }
  }
}

#[test]
fn sharded_full_trim_conflicts_with_concurrent_slot_writer() {
  let f = fixture();
  let item_li = score_li(80);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  promote_sharded(&f, b"z", &item_li);
  let (store_a, client_a) = f.tracing_store();
  block_on(async {
    client_a.pause_next_prewrite();
    let fut = spawn_local(async move { store_a.zremrangebyrank(b"z", 0, -1).await });
    client_a.wait_until_paused().await;
    let late = [ZItem::new(999.0, b"late".to_vec())];
    assert_eq!(
      f.store
        .zadd(b"z", &late, ZAddCfg::default())
        .await
        .unwrap()
        .added,
      1
    );
    client_a.release_prewrite();
    assert!(matches!(
      fut.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  let meta = f.meta(b"z").unwrap();
  assert_ne!(meta.len_mode, 0);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 81);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"late")).unwrap(),
    Some(999.0)
  );
}

#[test]
fn large_trim_preserves_old_snapshot_until_publish() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  let (store_a, client_a) = f.tracing_store();
  block_on(async {
    client_a.pause_next_prewrite();
    let fut = spawn_local(async move { store_a.zremrangebyrank(b"z", 100, 2_099).await });
    client_a.wait_until_paused().await;
    assert_eq!(f.store.zcard(b"z").await.unwrap(), 3_000);
    assert_eq!(f.store.zscore(b"z", b"q00100").await.unwrap(), Some(100.0));
    let page = f
      .store
      .zrange(
        b"z",
        &ZRangeBy::Index { start: 0, stop: 0 },
        ZRangeCfg::default(),
      )
      .await
      .unwrap();
    assert_eq!(
      page.first().map(|entry| entry.member.as_slice()),
      Some(b"q00000".as_slice())
    );
    assert_eq!(f.meta(b"z").unwrap().version, old.version);
    client_a.release_prewrite();
    assert_eq!(fut.await.unwrap().unwrap(), 2_000);
  });
  let next = f.meta(b"z").unwrap();
  assert_ne!(next.version, old.version);
  assert_eq!(next.exact_len, 1_000);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 1_000);
  assert_eq!(block_on(f.store.zscore(b"z", b"q00100")).unwrap(), None);
}

#[test]
fn large_trim_conflict_reclaims_unpublished_version() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  let (store_a, client_a) = f.tracing_store();
  block_on(async {
    client_a.pause_next_prewrite();
    let fut = spawn_local(async move { store_a.zremrangebyrank(b"z", 100, 2_099).await });
    client_a.wait_until_paused().await;
    assert_eq!(f.store.zincrby(b"z", b"q00100", 1.0).await.unwrap(), 101.0);
    client_a.release_prewrite();
    assert!(matches!(
      fut.await.unwrap().unwrap_err(),
      Error::Kv(KvError::Conflict)
    ));
  });
  let cur = f.meta(b"z").unwrap();
  assert_eq!(cur.version, old.version);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 3_000);
  assert_eq!(
    block_on(f.store.zscore(b"z", b"q00100")).unwrap(),
    Some(101.0)
  );
  let task_li = gc_task_li(&f);
  let new_version = task_li
    .iter()
    .find(|task| task.version.get() != old.version)
    .map(|task| task.version.get());
  assert!(
    new_version.is_some(),
    "failed rewrite must queue its version"
  );
  assert!(drain_all(&f) >= 1);
  if let Some(version) = new_version {
    assert_eq!(version_row_cnt(&f, version), 0);
  }
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 3_000);
}

#[test]
fn large_trim_decode_failure_aborts_unpublished_version() {
  let f = fixture();
  let item_li = score_li(3_000);
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let old = f.meta(b"z").unwrap();
  let corrupt = sub_key(org(), phys(), old.version, SubTag::Index, &[0xFF; 4]);
  let start_ts = f.cluster.tso_one();
  let commit_ts = f.cluster.tso_one();
  f.cluster.commit_write(
    vec![(f.keyspace.pack(&corrupt), Some(Vec::new()))],
    start_ts,
    commit_ts,
    0,
  );
  assert!(matches!(
    block_on(f.store.zremrangebyrank(b"z", 100, 2_099)),
    Err(Error::CorruptZSet)
  ));
  let cur = f.meta(b"z").unwrap();
  assert_eq!(cur.version, old.version);
  assert_eq!(block_on(f.store.zcard(b"z")).unwrap(), 3_000);
  let task_li = gc_task_li(&f);
  let new_version = task_li
    .iter()
    .find(|task| task.version.get() != old.version)
    .map(|task| task.version.get());
  assert!(
    new_version.is_some(),
    "aborted rewrite must queue its version"
  );
  assert!(drain_all(&f) >= 1);
  if let Some(version) = new_version {
    assert_eq!(version_row_cnt(&f, version), 0);
  }
}
