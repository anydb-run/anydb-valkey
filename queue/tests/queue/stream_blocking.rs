use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::time::Duration;

use anydb_base::Tso;
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_queue::{
  AddId, GroupReadId, GroupStart, StreamId, StreamReadId, ValkeyQueue, XAddCfg, XReadCfg,
  XReadGroupCfg,
};

use super::support::{block_on, join2, setup, setup_pair, v};

fn poll_until_blocked<F: Future>(
  fut: &mut Pin<&mut F>,
  queue: &ValkeyQueue<MockTiKvClient>,
  want: usize,
) -> bool {
  let mut cx = Context::from_waker(Waker::noop());
  for _ in 0..256 {
    if fut.as_mut().poll(&mut cx).is_ready() {
      return false;
    }
    if queue.blocked_cnt() >= want {
      return true;
    }
  }
  false
}

#[test]
fn xread_wakes_on_xadd() {
  let (queue, ..) = setup();
  let key_li = [b"s".to_vec()];
  let consumer = queue.xread(
    &key_li,
    &[StreamReadId::Id(StreamId::ZERO)],
    &XReadCfg {
      count: None,
      block: Some(Duration::ZERO),
    },
  );
  let producer = async {
    hio::yield_now().await;
    queue
      .xadd(b"s", AddId::Auto, &[v("f"), v("v")], &XAddCfg::default())
      .await
      .unwrap();
  };
  let (reads, ()) = join2(consumer, producer);
  let reads = reads.unwrap().unwrap();
  assert_eq!(reads[0].key, b"s".to_vec());
  assert_eq!(reads[0].entry_li.len(), 1);
  assert_eq!(reads[0].entry_li[0].field_li, vec![v("f"), v("v")]);
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn one_xadd_wakes_every_blocked_reader() {
  let (queue, ..) = setup();
  let key_li = [b"s".to_vec()];
  let cfg = XReadCfg {
    count: None,
    block: Some(Duration::ZERO),
  };
  let mut first = pin!(queue.xread(&key_li, &[StreamReadId::Id(StreamId::ZERO)], &cfg));
  let mut second = pin!(queue.xread(&key_li, &[StreamReadId::Id(StreamId::ZERO)], &cfg));
  assert!(poll_until_blocked(&mut first, &queue, 1));
  assert!(poll_until_blocked(&mut second, &queue, 2));
  block_on(queue.xadd(b"s", AddId::Auto, &[v("f"), v("v")], &XAddCfg::default())).unwrap();
  assert_eq!(queue.blocked_cnt(), 0);
  let mut cx = Context::from_waker(Waker::noop());
  let first_reads = loop {
    if let Poll::Ready(value) = first.as_mut().poll(&mut cx) {
      break value;
    }
  };
  let second_reads = loop {
    if let Poll::Ready(value) = second.as_mut().poll(&mut cx) {
      break value;
    }
  };
  assert!(first_reads.unwrap().is_some());
  assert!(second_reads.unwrap().is_some());
}

#[test]
fn xread_timeout_expires_without_an_append() {
  let (queue, ..) = setup();
  let key_li = [b"s".to_vec()];
  let reads = block_on(queue.xread(
    &key_li,
    &[StreamReadId::Id(StreamId::ZERO)],
    &XReadCfg {
      count: None,
      block: Some(Duration::from_millis(5)),
    },
  ))
  .unwrap();
  assert!(reads.is_none());
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn xread_non_blocking_returns_immediately() {
  let (queue, ..) = setup();
  let key_li = [b"s".to_vec()];
  let reads = block_on(queue.xread(
    &key_li,
    &[StreamReadId::Id(StreamId::ZERO)],
    &XReadCfg {
      count: None,
      block: None,
    },
  ))
  .unwrap();
  assert!(reads.is_none());
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn xread_last_sentinel_receives_a_later_append() {
  let (queue, ..) = setup();
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(1, 0)),
    &[v("old"), v("entry")],
    &XAddCfg::default(),
  ))
  .unwrap();
  let key_li = [b"s".to_vec()];
  let mut waiting = pin!(queue.xread(
    &key_li,
    &[StreamReadId::Last],
    &XReadCfg {
      count: None,
      block: Some(Duration::ZERO),
    },
  ));
  assert!(poll_until_blocked(&mut waiting, &queue, 1));
  block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(2, 0)),
    &[v("f"), v("v")],
    &XAddCfg::default(),
  ))
  .unwrap();
  assert_eq!(queue.blocked_cnt(), 0);
  let mut cx = Context::from_waker(Waker::noop());
  let reads = loop {
    if let Poll::Ready(value) = waiting.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  let id_li: Vec<_> = reads[0].entry_li.iter().map(|entry| entry.id).collect();
  assert_eq!(id_li, vec![StreamId::new(2, 0)]);
}

#[test]
fn cross_core_xread_wake_reaches_another_engine() {
  let (producer, consumer, _cluster, _keyspace) = setup_pair();
  let key_li = [b"s".to_vec()];
  let mut waiting = pin!(consumer.xread(
    &key_li,
    &[StreamReadId::Id(StreamId::ZERO)],
    &XReadCfg {
      count: None,
      block: Some(Duration::ZERO),
    },
  ));
  assert!(poll_until_blocked(&mut waiting, &consumer, 1));

  block_on(producer.xadd(b"s", AddId::Auto, &[v("f"), v("v")], &XAddCfg::default())).unwrap();
  let mut cx = Context::from_waker(Waker::noop());
  assert!(waiting.as_mut().poll(&mut cx).is_pending());
  assert!(consumer.wake_pending());
  assert_eq!(consumer.pump_wake(), 1);
  let reads = loop {
    if let Poll::Ready(value) = waiting.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(reads[0].entry_li.len(), 1);
}

#[test]
fn xreadgroup_block_wakes_and_creates_pending() {
  let (queue, ..) = setup();
  assert!(block_on(queue.xgroup_create(b"s", b"g", GroupStart::Last, true, None)).unwrap());
  let key_li = [b"s".to_vec()];
  let consumer = queue.xreadgroup(
    b"g",
    b"c1",
    &key_li,
    &[GroupReadId::New],
    &XReadGroupCfg {
      count: None,
      block: Some(Duration::ZERO),
      noack: false,
    },
  );
  let producer = async {
    hio::yield_now().await;
    queue
      .xadd(b"s", AddId::Auto, &[v("f"), v("v")], &XAddCfg::default())
      .await
      .unwrap();
  };
  let (reads, ()) = join2(consumer, producer);
  assert_eq!(reads.unwrap().unwrap()[0].entry_li.len(), 1);
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 1);
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn xreadgroup_timeout_expires_without_an_append() {
  let (queue, ..) = setup();
  assert!(block_on(queue.xgroup_create(b"s", b"g", GroupStart::Last, true, None)).unwrap());
  let key_li = [b"s".to_vec()];
  let reads = block_on(queue.xreadgroup(
    b"g",
    b"c1",
    &key_li,
    &[GroupReadId::New],
    &XReadGroupCfg {
      count: None,
      block: Some(Duration::from_millis(5)),
      noack: false,
    },
  ))
  .unwrap();
  assert!(reads.is_none());
  assert_eq!(queue.blocked_cnt(), 0);
}

#[test]
fn cross_core_xreadgroup_wake_reaches_another_engine() {
  let (producer, consumer, _cluster, _keyspace) = setup_pair();
  assert!(block_on(consumer.xgroup_create(b"s", b"g", GroupStart::Last, true, None)).unwrap());
  let key_li = [b"s".to_vec()];
  let mut waiting = pin!(consumer.xreadgroup(
    b"g",
    b"c1",
    &key_li,
    &[GroupReadId::New],
    &XReadGroupCfg {
      count: None,
      block: Some(Duration::ZERO),
      noack: false,
    },
  ));
  assert!(poll_until_blocked(&mut waiting, &consumer, 1));
  block_on(producer.xadd(b"s", AddId::Auto, &[v("f"), v("v")], &XAddCfg::default())).unwrap();
  let mut cx = Context::from_waker(Waker::noop());
  assert!(waiting.as_mut().poll(&mut cx).is_pending());
  assert!(consumer.wake_pending());
  assert_eq!(consumer.pump_wake(), 1);
  let reads = loop {
    if let Poll::Ready(value) = waiting.as_mut().poll(&mut cx) {
      break value;
    }
  }
  .unwrap()
  .unwrap();
  assert_eq!(reads[0].entry_li.len(), 1);
  assert_eq!(block_on(consumer.xpending(b"s", b"g")).unwrap().cnt, 1);
}

#[test]
fn dropped_reader_unregisters_and_keeps_the_entry() {
  let (queue, ..) = setup();
  let key_li = [b"s".to_vec()];
  {
    let mut fut = pin!(queue.xread(
      &key_li,
      &[StreamReadId::Id(StreamId::ZERO)],
      &XReadCfg {
        count: None,
        block: Some(Duration::ZERO),
      },
    ));
    assert!(poll_until_blocked(&mut fut, &queue, 1));
  }
  assert_eq!(queue.blocked_cnt(), 0);
  block_on(queue.xadd(b"s", AddId::Auto, &[v("f"), v("v")], &XAddCfg::default())).unwrap();
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1);
}

#[test]
fn dropped_group_reader_unregisters_and_leaves_no_pending() {
  let (queue, ..) = setup();
  assert!(block_on(queue.xgroup_create(b"s", b"g", GroupStart::Last, true, None)).unwrap());
  let key_li = [b"s".to_vec()];
  {
    let mut fut = pin!(queue.xreadgroup(
      b"g",
      b"c1",
      &key_li,
      &[GroupReadId::New],
      &XReadGroupCfg {
        count: None,
        block: Some(Duration::ZERO),
        noack: false,
      },
    ));
    assert!(poll_until_blocked(&mut fut, &queue, 1));
  }
  assert_eq!(queue.blocked_cnt(), 0);
  block_on(queue.xadd(b"s", AddId::Auto, &[v("f"), v("v")], &XAddCfg::default())).unwrap();
  assert_eq!(block_on(queue.xpending(b"s", b"g")).unwrap().cnt, 0);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 1);
}

#[test]
fn stream_watch_event_wakes_a_blocked_reader() {
  let (queue, ..) = setup();
  let key_li = [b"s".to_vec()];
  let mut waiting = pin!(queue.xread(
    &key_li,
    &[StreamReadId::Id(StreamId::ZERO)],
    &XReadCfg {
      count: None,
      block: Some(Duration::ZERO),
    },
  ));
  assert!(poll_until_blocked(&mut waiting, &queue, 1));
  let event = WatchEvent {
    payload: WatchPayload::Key(b"s".to_vec()),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::StreamRead,
  };
  assert_eq!(queue.on_watch_event(&event).expect("watch wake"), 1);
  assert_eq!(queue.blocked_cnt(), 0);
  let other = WatchEvent {
    kind: WatchKind::Generic,
    ..event
  };
  assert_eq!(queue.on_watch_event(&other).expect("ignored kind"), 0);
}
