use super::*;

#[test]
fn copy_owns_every_relocated_row() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");
    let big = vec![b'x'; 100_000];
    assert_eq!(
      run(
        server,
        &mut a,
        &[b"SET".as_slice(), b"src".as_slice(), big.as_slice()]
      ),
      "+OK\r\n"
    );
    let _ = a.take_storage_transition_li();
    assert_eq!(run(server, &mut a, &[b"COPY", b"src", b"dst"]), ":1\r\n");
    let copied = a.take_storage_transition_li();
    assert!(
      copied.len() >= 2,
      "copy must report the metadata and chunk rows: {copied:?}"
    );
    for transition in &copied {
      assert_eq!(transition.before, None);
      assert_eq!(
        transition.after.expect("copied row").owner.user_id,
        Some(UserId::new(101))
      );
    }
    assert_eq!(run(server, &mut a, &[b"DEL", b"dst"]), ":1\r\n");
    let deleted = a.take_storage_transition_li();
    assert_eq!(deleted.len(), copied.len(), "{deleted:?}");
    for transition in &deleted {
      assert_eq!(
        transition.before.expect("deleted row").owner.user_id,
        Some(UserId::new(101))
      );
      assert_eq!(transition.after, None);
    }
  });
}

#[test]
fn stream_group_rows_retire_with_the_stream() {
  block_on(async {
    let fixture = Fixture::new(START_MS);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");
    assert!(
      run(server, &mut a, &[b"XADD", b"s", b"1-0", b"f", b"v"]).starts_with('$'),
      "XADD must return the entry id"
    );
    assert_eq!(
      run(server, &mut a, &[b"XGROUP", b"CREATE", b"s", b"g", b"0"]),
      "+OK\r\n"
    );
    let _ = a.take_storage_transition_li();
    assert_eq!(run(server, &mut a, &[b"DEL", b"s"]), ":1\r\n");
    let deleted = a.take_storage_transition_li();
    assert!(
      deleted.len() >= 3,
      "stream entries and group rows must retire together: {deleted:?}"
    );
    for transition in &deleted {
      assert_eq!(
        transition.before.expect("stream row").owner.user_id,
        Some(UserId::new(101))
      );
      assert_eq!(transition.after, None);
    }
  });
}

#[test]
fn ring_batches_reach_the_usage_store_once() {
  block_on(async {
    let (fixture, mut rx) = Fixture::with_ring(START_MS);
    let server = &fixture.server;
    let mut a = session();
    login(server, &mut a, "alice");
    let (_sink, mut collector) = channel_with_id(8, 9, 7);
    assert_eq!(run(server, &mut a, &[b"SET", b"k", b"payload"]), "+OK\r\n");
    drain_storage_transition_rx(&mut rx, &mut collector.storage);
    let source = AbortSource::new();
    let budget = TimeoutBudget::empty();
    let abort = source.token();
    fixture.advance(HOUR_MS);
    collector
      .storage
      .advance(fixture.now_ms.get())
      .expect("advance");
    assert_eq!(
      collector
        .flush(&fixture.usage, budget, &abort)
        .await
        .expect("flush"),
      1
    );
    let usage = fixture
      .usage
      .storage_usage(owner(7, 0, 101), period(10, 11, 0), budget, &abort)
      .await
      .expect("usage");
    assert!(usage.closing_byte > 0);
    assert_eq!(
      usage.byte_ms,
      u128::from(usage.closing_byte) * u128::from(HOUR_MS)
    );
  });
}
