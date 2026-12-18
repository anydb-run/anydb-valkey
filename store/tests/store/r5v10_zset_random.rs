//! r5v10 regressions: uniform rank sampling for `ZRANDMEMBER`.
//!
//! Fixed random draws traverse every `[0, N)` rank on equal-score and mixed
//! score sets, proving every tie member is reachable by element count instead
//! of by score gaps. Below-threshold external sets sample through direct index
//! pages without materializing the tree, while large sets batch leaf reads
//! through the shared rank selector and restore the draw order.

use std::collections::BTreeSet;

use anydb_valkey_store::{
  Error, SubTag, ZAddCfg, ZItem, ZRandMember, ZSET_BCT_MIN_CARD, ZSET_ENC_EXTERNAL,
};

use super::fixture::{Fixture, block_on, fixture};

fn sorted_ref(mut item_li: Vec<ZItem>) -> Vec<ZItem> {
  item_li.sort_by(|left, right| {
    left
      .score
      .total_cmp(&right.score)
      .then_with(|| left.member.cmp(&right.member))
  });
  item_li
}

fn single_item(outcome: ZRandMember) -> ZItem {
  match outcome {
    ZRandMember::Item(Some(item)) => item,
    ZRandMember::Item(None) => panic!("expected one sampled item"),
    ZRandMember::ItemList(_) => panic!("expected single-item form"),
  }
}

fn item_li_of(outcome: ZRandMember) -> Vec<ZItem> {
  match outcome {
    ZRandMember::ItemList(item_li) => item_li,
    ZRandMember::Item(_) => panic!("expected item-list form"),
  }
}

fn mixed_item_li() -> Vec<ZItem> {
  let mut item_li = Vec::new();
  for idx in 0..40 {
    item_li.push(ZItem::new(-10.0, format!("tie_neg{idx:03}").into_bytes()));
  }
  for (member, score) in [
    (b"a_neg_inf".as_slice(), f64::NEG_INFINITY),
    (b"b_neg_huge".as_slice(), -1e300),
    (b"c_neg".as_slice(), -42.0),
    (b"d_zero".as_slice(), 0.0),
    (b"e_pos_tiny".as_slice(), 1e-300),
    (b"f_pos".as_slice(), 3.5),
    (b"g_pos_huge".as_slice(), 1e300),
    (b"h_pos_inf".as_slice(), f64::INFINITY),
  ] {
    item_li.push(ZItem::new(score, member.to_vec()));
  }
  for idx in 0..60 {
    item_li.push(ZItem::new(42.0, format!("tie_pos{idx:03}").into_bytes()));
  }
  for idx in 0..40 {
    item_li.push(ZItem::new(
      f64::INFINITY,
      format!("tie_inf{idx:03}").into_bytes(),
    ));
  }
  item_li
}

fn assert_external_below_threshold(f: &Fixture, key: &[u8]) {
  let meta = f.meta(key).unwrap();
  assert_eq!(meta.encoding_tag(), ZSET_ENC_EXTERNAL);
  assert!(!meta.bct_enabled());
  assert!(u64::try_from(meta.exact_len).unwrap() < ZSET_BCT_MIN_CARD);
}

#[test]
fn fixed_draws_cover_every_rank_of_tie_and_mixed_sets() {
  let f = fixture();
  let tie_li: Vec<ZItem> = (0..200)
    .map(|idx| ZItem::new(7.5, format!("tie{idx:03}").into_bytes()))
    .collect();
  let tie_ref = sorted_ref(tie_li.clone());
  block_on(f.store.zadd(b"tie", &tie_li, ZAddCfg::default())).unwrap();
  assert_external_below_threshold(&f, b"tie");
  let mut reached = BTreeSet::new();
  for rank in 0..u64::try_from(tie_ref.len()).unwrap() {
    let got = single_item(
      block_on(f.store.zrandmember_with(b"tie", None, |bound| {
        assert!(rank < bound);
        rank
      }))
      .unwrap(),
    );
    assert_eq!(got, tie_ref[usize::try_from(rank).unwrap()]);
    reached.insert(got.member);
  }
  assert_eq!(reached.len(), tie_ref.len());

  let mixed_li = mixed_item_li();
  let mixed_ref = sorted_ref(mixed_li.clone());
  block_on(f.store.zadd(b"mix", &mixed_li, ZAddCfg::default())).unwrap();
  assert_external_below_threshold(&f, b"mix");
  for rank in 0..u64::try_from(mixed_ref.len()).unwrap() {
    let got_li = item_li_of(
      block_on(f.store.zrandmember_with(b"mix", Some(1), |bound| {
        assert!(rank < bound);
        rank
      }))
      .unwrap(),
    );
    assert_eq!(got_li.len(), 1);
    let got = got_li.first().unwrap();
    assert_item_eq(got, mixed_ref.get(usize::try_from(rank).unwrap()).unwrap());
  }
}

fn assert_item_eq(got: &ZItem, expect: &ZItem) {
  assert_eq!(got.member, expect.member);
  assert_eq!(got.score, expect.score);
}

#[test]
fn below_threshold_external_sampling_skips_bct_and_full_scan() {
  let f = fixture();
  let item_li: Vec<ZItem> = (0..3_000)
    .map(|idx| {
      let score = if idx % 17 == 0 {
        1e300
      } else if idx % 13 == 0 {
        -1e300
      } else {
        (idx % 50) as f64
      };
      ZItem::new(score, format!("item{idx:04}").into_bytes())
    })
    .collect();
  let ref_li = sorted_ref(item_li.clone());
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  assert_external_below_threshold(&f, b"z");
  let before_meta = f.meta(b"z").unwrap();
  assert!(f.tag_pair_li(before_meta.version, SubTag::Bct).is_empty());

  let before = f.cluster.scan_call_cnt();
  let got = single_item(block_on(f.store.zrandmember_with(b"z", None, |_| 0)).unwrap());
  let scan_cnt = f.cluster.scan_call_cnt().saturating_sub(before);
  assert_item_eq(&got, ref_li.first().unwrap());
  assert!(
    scan_cnt <= 2,
    "single low-rank sample issued {scan_cnt} scans instead of bounded pages"
  );

  let before = f.cluster.scan_call_cnt();
  let distinct = item_li_of(block_on(f.store.zrandmember_with(b"z", Some(4), |_| 0)).unwrap());
  let scan_cnt = f.cluster.scan_call_cnt().saturating_sub(before);
  assert_eq!(distinct.len(), 4);
  for (slot, item) in distinct.iter().enumerate() {
    assert_item_eq(item, ref_li.get(slot).unwrap());
  }
  assert!(
    scan_cnt <= 2,
    "four low-rank samples issued {scan_cnt} scans"
  );

  let draw_seq = [2_u64, 0, 0, 1, 2, 0];
  let mut step = 0_usize;
  let repeated = item_li_of(
    block_on(f.store.zrandmember_with(b"z", Some(-6), |bound| {
      let val = draw_seq[step];
      step += 1;
      assert!(val < bound);
      val
    }))
    .unwrap(),
  );
  assert_eq!(repeated.len(), 6);
  for (idx, rank) in draw_seq.iter().enumerate() {
    assert_item_eq(
      repeated.get(idx).unwrap(),
      ref_li.get(usize::try_from(*rank).unwrap()).unwrap(),
    );
  }

  let after_meta = f.meta(b"z").unwrap();
  assert_eq!(after_meta.version, before_meta.version);
  assert_eq!(after_meta.ext_header, before_meta.ext_header);
  assert!(!after_meta.bct_enabled());
  assert!(f.tag_pair_li(after_meta.version, SubTag::Bct).is_empty());
}

fn large_mixed_item_li() -> Vec<ZItem> {
  let mut item_li = Vec::with_capacity(8_200);
  for idx in 0..4_100 {
    item_li.push(ZItem::new(5.0, format!("tie_low{idx:05}").into_bytes()));
  }
  for idx in 0..4_090 {
    item_li.push(ZItem::new(
      f64::from(idx % 97) - 48.0,
      format!("mixed{idx:05}").into_bytes(),
    ));
  }
  for (member, score) in [
    (b"edge_neg_inf".as_slice(), f64::NEG_INFINITY),
    (b"edge_neg_huge".as_slice(), -1e300),
    (b"edge_zero".as_slice(), 0.0),
    (b"edge_pos_tiny".as_slice(), 1e-300),
    (b"edge_pos_huge".as_slice(), 1e300),
    (b"edge_pos_inf".as_slice(), f64::INFINITY),
    (b"edge_pos_inf2".as_slice(), f64::INFINITY),
    (b"edge_pos_inf3".as_slice(), f64::INFINITY),
    (b"edge_pos_inf4".as_slice(), f64::INFINITY),
    (b"edge_pos_inf5".as_slice(), f64::INFINITY),
  ] {
    item_li.push(ZItem::new(score, member.to_vec()));
  }
  item_li
}

#[test]
fn bct_equal_score_and_mixed_ranks_stay_reachable_and_bounded() {
  let f = fixture();
  let item_li = large_mixed_item_li();
  let ref_li = sorted_ref(item_li.clone());
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  let first_rank = block_on(f.store.zrank(b"z", b"tie_low00000"))
    .unwrap()
    .unwrap()
    .rank;
  assert!(f.meta(b"z").unwrap().bct_enabled());
  assert!(first_rank < 4_100);

  let card = u64::try_from(ref_li.len()).unwrap();
  let mut step = 0_usize;
  let all = item_li_of(
    block_on(f.store.zrandmember_with(b"z", Some(-8_200), |bound| {
      let rank = u64::try_from(step).unwrap();
      step += 1;
      assert!(rank < bound);
      rank
    }))
    .unwrap(),
  );
  assert_eq!(all.len(), ref_li.len());
  assert_eq!(step, ref_li.len());
  assert_eq!(u64::try_from(all.len()).unwrap(), card);
  for (got, expect) in all.iter().zip(ref_li.iter()) {
    assert_item_eq(got, expect);
  }

  let before = f.cluster.scan_call_cnt();
  let got = single_item(block_on(f.store.zrandmember_with(b"z", None, |_| 8_199)).unwrap());
  let single_scan = f.cluster.scan_call_cnt().saturating_sub(before);
  assert_item_eq(&got, ref_li.last().unwrap());
  assert!(
    single_scan <= 8,
    "single BCT sample issued {single_scan} scans"
  );

  let before_full = f.cluster.scan_call_cnt();
  let all = item_li_of(block_on(f.store.zrandmember_with(b"z", Some(8_200), |_| 0)).unwrap());
  let full_scan = f.cluster.scan_call_cnt().saturating_sub(before_full);
  assert_eq!(all.len(), ref_li.len());
  assert!(
    single_scan < full_scan,
    "small sample scans {single_scan} did not beat full sweep {full_scan}"
  );
}

#[test]
fn bct_positive_and_negative_draws_restore_order_with_scores() {
  let f = fixture();
  let item_li = large_mixed_item_li();
  let ref_li = sorted_ref(item_li.clone());
  block_on(f.store.zadd(b"z", &item_li, ZAddCfg::default())).unwrap();
  block_on(f.store.zrank(b"z", b"mixed00000")).unwrap();
  assert!(f.meta(b"z").unwrap().bct_enabled());

  let target_li = [0_u64, 100, 5_000, 8_199];
  let mut step = 0_usize;
  let distinct = item_li_of(
    block_on(f.store.zrandmember_with(b"z", Some(4), |bound| {
      let target = target_li[step];
      let val = target.saturating_sub(u64::try_from(step).unwrap());
      step += 1;
      assert!(val < bound);
      val
    }))
    .unwrap(),
  );
  assert_eq!(distinct.len(), 4);
  for (slot, rank) in target_li.iter().enumerate() {
    assert_item_eq(
      distinct.get(slot).unwrap(),
      ref_li.get(usize::try_from(*rank).unwrap()).unwrap(),
    );
  }

  let draw_seq = [8_199_u64, 0, 8_199, 100, 5_000, 0];
  let mut step = 0_usize;
  let repeated = item_li_of(
    block_on(f.store.zrandmember_with(b"z", Some(-6), |bound| {
      let val = draw_seq[step];
      step += 1;
      assert!(val < bound);
      val
    }))
    .unwrap(),
  );
  assert_eq!(repeated.len(), 6);
  assert_eq!(
    repeated.first().unwrap().member,
    repeated.get(2).unwrap().member
  );
  assert_eq!(
    repeated.get(1).unwrap().member,
    repeated.get(5).unwrap().member
  );
  for (slot, rank) in draw_seq.iter().enumerate() {
    assert_item_eq(
      repeated.get(slot).unwrap(),
      ref_li.get(usize::try_from(*rank).unwrap()).unwrap(),
    );
  }

  let all = item_li_of(block_on(f.store.zrandmember_with(b"z", Some(9_000), |_| 0)).unwrap());
  assert_eq!(all.len(), ref_li.len());
  let unique: BTreeSet<Vec<u8>> = all.iter().map(|item| item.member.clone()).collect();
  assert_eq!(unique.len(), ref_li.len());
  for (got, expect) in all.iter().zip(ref_li.iter()) {
    assert_item_eq(got, expect);
  }
}

#[test]
fn inline_and_missing_sets_keep_random_reply_shapes() {
  let f = fixture();
  assert!(matches!(
    block_on(f.store.zrandmember_with(b"missing", None, |_| 0)).unwrap(),
    ZRandMember::Item(None)
  ));
  for count in [Some(0), Some(5), Some(-4)] {
    assert!(
      item_li_of(block_on(f.store.zrandmember_with(b"missing", count, |_| 0)).unwrap()).is_empty()
    );
  }

  let inline_li: Vec<ZItem> = (0..12)
    .map(|idx| ZItem::new(2.0, format!("in{idx:02}").into_bytes()))
    .collect();
  let ref_li = sorted_ref(inline_li.clone());
  block_on(f.store.zadd(b"in", &inline_li, ZAddCfg::default())).unwrap();
  for rank in 0..12_u64 {
    let got = single_item(
      block_on(f.store.zrandmember_with(b"in", None, |bound| {
        assert!(rank < bound);
        rank
      }))
      .unwrap(),
    );
    assert_item_eq(&got, ref_li.get(usize::try_from(rank).unwrap()).unwrap());
  }
  let repeat = item_li_of(block_on(f.store.zrandmember_with(b"in", Some(-5), |_| 1)).unwrap());
  assert_eq!(repeat.len(), 5);
  for item in &repeat {
    assert_item_eq(item, ref_li.get(1).unwrap());
  }
  assert!(matches!(
    block_on(f.store.zrandmember_with(b"in", Some(-1_000_001), |_| 0)),
    Err(Error::TooLarge)
  ));
}
