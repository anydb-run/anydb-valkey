use core::future::Future;

use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_queue::{AddId, Error, IdBound, StreamId, TrimBy, TrimCfg, ValkeyQueue, XAddCfg};

use super::support::setup;

fn block_on<F: Future>(fut: F) -> F::Output {
  super::support::block_on(async {
    let out = fut.await;
    hio::yield_now().await;
    out
  })
}

fn add(queue: &ValkeyQueue<MockTiKvClient>, idx: u64) {
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(idx, 0)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
}

#[test]
fn exact_xtrim_removes_more_than_one_work_window() {
  let queue = setup().0;
  for idx in 1..=16_500_u64 {
    add(&queue, idx);
  }
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 16_500);
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(1),
      approx: false,
      limit: None,
    },
  ))
  .unwrap();
  assert_eq!(removed, 16_499);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1);
  let entry_li = block_on(queue.xrange(
    b"s",
    IdBound::Included(StreamId::new(16_500, 0)),
    IdBound::Included(StreamId::new(16_500, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(entry_li.len(), 1);
  assert_eq!(entry_li[0].id, StreamId::new(16_500, 0));
}

#[test]
fn approximate_xtrim_honours_the_explicit_limit() {
  let queue = setup().0;
  for idx in 1..=200_u64 {
    add(&queue, idx);
  }
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(1),
      approx: true,
      limit: Some(10),
    },
  ))
  .unwrap();
  assert_eq!(removed, 10);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 190);
}

#[test]
fn xsetid_after_full_trim_keeps_new_entries_visible() {
  let queue = setup().0;
  for idx in 1..=2_000_u64 {
    add(&queue, idx);
  }
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    },
  ))
  .unwrap();
  assert_eq!(removed, 2_000);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
  assert!(matches!(
    block_on(queue.xsetid(b"s", StreamId::new(5, 0), None, None)),
    Err(Error::InvalidId)
  ));
  assert!(matches!(
    block_on(queue.xsetid(b"s", StreamId::new(1_999, 0), None, None)),
    Err(Error::InvalidId)
  ));
  assert!(matches!(
    block_on(queue.xsetid(
      b"s",
      StreamId::new(2_000, 0),
      None,
      Some(StreamId::new(2_001, 0))
    )),
    Err(Error::InvalidId)
  ));
  block_on(queue.xsetid(b"s", StreamId::new(2_000, 0), None, None)).unwrap();
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(2_000, 1)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_li.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(2_000, 1)]
  );
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.len, 1);
  assert_eq!(
    info.first.map(|entry| entry.id),
    Some(StreamId::new(2_000, 1))
  );
  assert_eq!(
    info.last.map(|entry| entry.id),
    Some(StreamId::new(2_000, 1))
  );

  block_on(queue.xsetid(
    b"s",
    StreamId::new(3_000, 0),
    None,
    Some(StreamId::new(2_500, 0)),
  ))
  .unwrap();
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(3_000, 1)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg::default(),
  ))
  .unwrap();
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_li.iter().map(|entry| entry.id).collect::<Vec<_>>(),
    vec![StreamId::new(2_000, 1), StreamId::new(3_000, 1)]
  );
}

#[test]
fn approximate_maxlen_limit_across_segment_stays_bounded() {
  let queue = setup().0;
  for idx in 1..=2_500_u64 {
    add(&queue, idx);
  }
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: true,
      limit: Some(1_500),
    },
  ))
  .unwrap();
  assert_eq!(removed, 1_500);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1_000);
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, Some(1))).unwrap();
  assert_eq!(
    entry_li.first().map(|entry| entry.id),
    Some(StreamId::new(1_501, 0))
  );
}

#[test]
fn approximate_xadd_limit_across_segment_keeps_new_entry() {
  let queue = setup().0;
  for idx in 1..=2_500_u64 {
    add(&queue, idx);
  }
  let added = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(2_501, 0)),
    &[b"f".to_vec(), b"v".to_vec()],
    &XAddCfg {
      nomkstream: false,
      trim: Some(TrimCfg {
        by: TrimBy::MaxLen(0),
        approx: true,
        limit: Some(1_500),
      }),
    },
  ))
  .unwrap()
  .unwrap();
  assert_eq!(added, StreamId::new(2_501, 0));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1_001);
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(entry_li.len(), 1_001);
  assert_eq!(
    entry_li.first().map(|entry| entry.id),
    Some(StreamId::new(1_501, 0))
  );
  assert_eq!(
    entry_li.last().map(|entry| entry.id),
    Some(StreamId::new(2_501, 0))
  );
}

#[test]
fn approximate_xtrim_limit_zero_trims_without_limit() {
  let queue = setup().0;
  for idx in 1..=200_u64 {
    add(&queue, idx);
  }
  let removed = block_on(queue.xtrim(
    b"s",
    &TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: true,
      limit: Some(0),
    },
  ))
  .unwrap();
  assert_eq!(removed, 200);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
}
