//! Pipeline per-command ownership, batch fallback and slow-log isolation.

use core::{cell::Cell, num::NonZeroU32};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, RoleId, UsageSlice};
use anydb_usage::{UsageCollector, channel, channel_pair};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;
use hio::{current_net_core, sync::AbortSource, tcp::TcpStream, time::sleep};
use hio_buf::LocalBufMut;

use crate::support::{
  batch::{Metric, counting_server, read_reply, spawn_server},
  block_on,
  command::encode_str,
  peer::send,
  snapshot::{MockServer, ORG_ID, ROLE_ID, auth_two_org, server_from},
};

fn run(server: &MockServer, session: &mut ValkeySession, raw: &[&[u8]]) -> Vec<u8> {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let arg_li: Vec<Vec<u8>> = raw.iter().map(|arg| arg.to_vec()).collect();
  block_on(server.execute(session, &arg_li, &mut out, &source.token())).expect("execute");
  out.as_slice().to_vec()
}

fn drain_all(collector: &mut UsageCollector) -> Vec<UsageSlice> {
  let mut slice_li = Vec::new();
  collector.drain_limit_with(64, |slice| slice_li.push(slice));
  slice_li
}

#[test]
fn window_reset_charges_the_command_to_its_start_window() {
  let server = server_from(auth_two_org());
  let (sink, mut collector) = channel(16);
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  session.usage_sink = Some(sink);
  assert_eq!(
    run(&server, &mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    b"+OK\r\n"
  );
  session.add_usage(5, 0, 0, 0);
  let start = session.usage.window_start_ms / 3_600_000 * 3_600_000;
  session.usage.window_start_ms = start;
  assert_eq!(run(&server, &mut session, &[b"SELECT", b"0"]), b"+OK\r\n");
  session.flush_usage();
  let slice_li = drain_all(&mut collector);
  let old_net: u64 = slice_li
    .iter()
    .filter(|slice| slice.window_start_ms == start && slice.org_id == ORG_ID)
    .map(|slice| slice.net_byte_cnt)
    .sum();
  // The flushed five bytes and the SELECT request/reply bytes both stay on
  // the window that was open when the command started.
  assert_eq!(old_net, 5 + 12, "SELECT must settle on its start window");
  assert!(
    slice_li
      .iter()
      .filter(|slice| slice.org_id == ORG_ID)
      .all(|slice| slice.window_start_ms == start || slice.net_byte_cnt == 0),
    "the reset window must not receive the old command cost"
  );
}

#[test]
fn cross_scope_cost_without_sink_is_preserved_in_detached_ledger() {
  let server = server_from(auth_two_org());
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  assert_eq!(
    run(&server, &mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut session, &[b"SET", b"alpha", b"1"]),
    b"+OK\r\n"
  );
  assert_eq!(run(&server, &mut session, &[b"SELECT", b"1"]), b"+OK\r\n");
  assert_eq!(run(&server, &mut session, &[b"PING"]), b"+PONG\r\n");
  let detached = session.take_detached_usage();
  assert!(
    detached
      .iter()
      .any(|slice| slice.org_id == 0 && slice.net_byte_cnt > 0),
    "the pre-login AUTH cost must stay in the detached ledger"
  );
  let old_db_net: u64 = detached
    .iter()
    .filter(|slice| slice.org_id == ORG_ID && slice.db_id == 0)
    .map(|slice| slice.net_byte_cnt)
    .sum();
  assert!(
    old_db_net >= 12,
    "SET and SELECT cost must not disappear without a sink: {old_db_net}"
  );
  let db1 = session.take_usage_slice(0).expect("current db ledger");
  assert_eq!((db1.db_id, db1.read_op_cnt), (1, 0));
  assert!(session.take_detached_usage().is_empty());
}

#[test]
fn long_lived_unmetered_session_keeps_detached_ledger_bounded() {
  let server = server_from(auth_two_org());
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  assert_eq!(
    run(&server, &mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    b"+OK\r\n"
  );
  for idx in 0..512_u64 {
    let db = if idx % 2 == 0 { b"0" } else { b"1" };
    assert_eq!(
      run(&server, &mut session, &[b"SELECT", db.as_slice()]),
      b"+OK\r\n"
    );
    if idx % 7 == 0 {
      assert_eq!(
        run(&server, &mut session, &[b"AUTH", b"alice@acme", b"secret"]),
        b"+OK\r\n"
      );
    }
  }
  assert_eq!(run(&server, &mut session, &[b"PING"]), b"+PONG\r\n");
  let detached = session.take_detached_usage();
  assert!(
    !detached.is_empty() && detached.len() <= 32,
    "the detached ledger must stay bounded: {}",
    detached.len()
  );
  let drop_before = session.usage_drop_cnt();
  assert!(
    drop_before > 0,
    "detached ledger overflow must surface in the drop counter"
  );
  for idx in 0..128_u64 {
    let db = if idx % 2 == 0 { b"0" } else { b"1" };
    assert_eq!(
      run(&server, &mut session, &[b"SELECT", db.as_slice()]),
      b"+OK\r\n"
    );
  }
  let detached = session.take_detached_usage();
  assert!(
    !detached.is_empty() && detached.len() <= 32,
    "the second round must stay bounded: {}",
    detached.len()
  );
  assert!(
    session.usage_drop_cnt() > drop_before,
    "further overflow must keep incrementing the drop counter"
  );
}

#[test]
fn usage_ring_rejection_accumulates_drop_count() {
  let server = server_from(auth_two_org());
  let (sink, mut collector) = channel(1);
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  session.usage_sink = Some(sink);
  session.add_usage(1, 0, 0, 0);
  session.flush_usage();
  session.add_usage(2, 0, 0, 0);
  session.flush_usage();
  assert_eq!(session.usage_drop_cnt(), 1);
  assert_eq!(
    run(&server, &mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    b"+OK\r\n"
  );
  assert_eq!(
    session.usage_drop_cnt(),
    2,
    "the cross-scope AUTH slice must surface the full ring"
  );
  let mut slice_li = Vec::new();
  collector.drain_limit_with(8, |slice| slice_li.push(slice));
  assert_eq!(slice_li.len(), 1);
}

#[test]
fn pipeline_settles_each_command_on_its_start_scope() {
  let server = server_from(auth_two_org());
  let (sink, mut collector) = channel(64);
  let mut session = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  session.usage_sink = Some(sink);
  assert_eq!(run(&server, &mut session, &[b"PING"]), b"+PONG\r\n");
  assert_eq!(
    run(&server, &mut session, &[b"AUTH", b"alice@acme", b"secret"]),
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut session, &[b"SET", b"alpha", b"1"]),
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut session, &[b"GET", b"alpha"]),
    b"$1\r\n1\r\n"
  );
  assert_eq!(run(&server, &mut session, &[b"SELECT", b"1"]), b"+OK\r\n");
  assert_eq!(
    run(&server, &mut session, &[b"SET", b"beta", b"2"]),
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut session, &[b"GET", b"beta"]),
    b"$1\r\n2\r\n"
  );
  assert_eq!(
    run(&server, &mut session, &[b"AUTH", b"bob@globex", b"secret"]),
    b"+OK\r\n"
  );
  let bob_db = session.db_id.get();
  assert_eq!(
    run(&server, &mut session, &[b"SET", b"gamma", b"3"]),
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut session, &[b"GET", b"gamma"]),
    b"$1\r\n3\r\n"
  );
  session.flush_usage();
  let slice_li = drain_all(&mut collector);
  let sum = |org: u64, db: u64, role: u64| {
    slice_li
      .iter()
      .filter(|slice| (slice.org_id, slice.db_id, slice.role_id) == (org, db, role))
      .fold((0_u64, 0_u64, 0_u64), |acc, slice| {
        (
          acc.0.saturating_add(slice.net_byte_cnt),
          acc.1.saturating_add(slice.read_op_cnt),
          acc.2.saturating_add(slice.write_op_cnt),
        )
      })
  };
  // Pre-login PING and AUTH stay on the system scope, never on the new user.
  assert_eq!(sum(0, 0, 0), (36, 0, 0), "pre-login ledger");
  // SELECT and the re-auth charge their old database before switching.
  assert_eq!(sum(ORG_ID, 0, ROLE_ID), (41, 1, 1), "old database ledger");
  assert_eq!(
    sum(ORG_ID, 1, ROLE_ID),
    (52, 1, 1),
    "switched database ledger"
  );
  assert_eq!(sum(8, bob_db, 21), (29, 1, 1), "second org ledger");
}

#[test]
fn blocking_wait_charges_only_the_cpu_fragment_and_keeps_other_org_clean() {
  let server = server_from(auth_two_org());
  let group = Rc::new(Cell::new(NonZeroU32::new(100).unwrap()));
  server
    .cpu_policy()
    .bind(OrgId::new(7), RoleId::new(11), Some(Rc::clone(&group)));
  let (alice_sink, mut alice_collector) = channel(64);
  let (bob_sink, mut bob_collector) = channel(64);
  let mut alice = ValkeySession::new(RespVersion::Resp2, 1, [1; 16], 0);
  alice.usage_sink = Some(alice_sink);
  let mut bob = ValkeySession::new(RespVersion::Resp2, 2, [2; 16], 0);
  bob.usage_sink = Some(bob_sink);
  assert_eq!(
    run(&server, &mut alice, &[b"AUTH", b"alice@acme", b"secret"]),
    b"+OK\r\n"
  );
  let reply = run(&server, &mut alice, &[b"BLPOP", b"missing", b"0.5"]);
  assert_eq!(reply, b"$-1\r\n");
  assert!(
    alice.usage.sql_cpu_us < 100_000,
    "the blocked wait must only charge the executed fragment: {}",
    alice.usage.sql_cpu_us
  );
  assert_eq!(run(&server, &mut alice, &[b"PING"]), b"+PONG\r\n");
  group.set(NonZeroU32::new(1).unwrap());
  let slow = run(&server, &mut alice, &[b"EVAL", b"while true do end", b"0"]);
  assert!(
    String::from_utf8_lossy(&slow).contains("CPU time limit exceeded"),
    "{}",
    String::from_utf8_lossy(&slow)
  );
  assert_eq!(run(&server, &mut alice, &[b"PING"]), b"+PONG\r\n");
  assert_eq!(
    run(&server, &mut bob, &[b"AUTH", b"bob@globex", b"secret"]),
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut bob, &[b"EVAL", b"return 7", b"0"]),
    b":7\r\n"
  );
  alice.flush_usage();
  bob.flush_usage();
  let alice_slice = drain_all(&mut alice_collector);
  let bob_slice = drain_all(&mut bob_collector);
  assert!(
    alice_slice
      .iter()
      .all(|slice| slice.org_id == 0 || slice.org_id == ORG_ID),
    "alice slices drifted to a foreign org"
  );
  assert!(alice_slice.iter().any(|slice| slice.org_id == ORG_ID));
  assert!(
    bob_slice
      .iter()
      .all(|slice| slice.org_id == 0 || slice.org_id == 8),
    "bob slices drifted to a foreign org"
  );
  assert!(bob_slice.iter().any(|slice| slice.org_id == 8));
  assert!(
    bob_slice
      .iter()
      .map(|slice| slice.net_byte_cnt)
      .sum::<u64>()
      > 0
  );
}

async fn pipeline_batch_width(limit: Option<NonZeroU32>) -> (u64, usize) {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  if let Some(limit) = limit {
    server.cpu_policy().set_default(limit);
  }
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();
  for raw in [
    vec!["AUTH", "alice@acme", "secret"],
    vec!["SET", "k1", "v1"],
    vec!["SET", "k2", "v2"],
  ] {
    send(&mut io, &encode_str(&raw)).await.expect("seed send");
    let reply = read_reply(&mut io, &mut buf).await;
    assert!(reply.starts_with(b"+"), "seed command failed: {:?}", reply);
  }
  metric.reset();
  let mut pipeline = encode_str(&["GET", "k1"]);
  pipeline.extend_from_slice(&encode_str(&["GET", "k2"]));
  pipeline.extend_from_slice(&encode_str(&["PING"]));
  pipeline.extend_from_slice(&encode_str(&["GET", "k1"]));
  pipeline.extend_from_slice(&encode_str(&["GET", "k2"]));
  send(&mut io, &pipeline).await.expect("pipeline");
  for expect in [
    b"$2\r\nv1\r\n".as_slice(),
    b"$2\r\nv2\r\n".as_slice(),
    b"+PONG\r\n".as_slice(),
    b"$2\r\nv1\r\n".as_slice(),
    b"$2\r\nv2\r\n".as_slice(),
  ] {
    let reply = read_reply(&mut io, &mut buf).await;
    assert_eq!(reply, expect);
  }
  let result = (metric.get_call.get(), metric.max_batch.get());
  drop(io);
  handle.stop.trigger();
  result
}

#[hio::test]
async fn pipeline_batch_fuses_consecutive_get() {
  let (get_call, max_batch) = pipeline_batch_width(None).await;
  assert_eq!(max_batch, 2, "the leading GET run must share one mget");
  assert_eq!(get_call, 2, "two fused pairs share two storage requests");
}

#[hio::test]
async fn pipeline_batch_fuses_consecutive_get_with_group_limit_enabled() {
  let (get_call, max_batch) = pipeline_batch_width(Some(NonZeroU32::new(100).unwrap())).await;
  assert_eq!(
    max_batch, 2,
    "a metered pipeline must keep fusing consecutive GET frames"
  );
  assert_eq!(
    get_call, 2,
    "two fused pairs with a CPU group limit must share two storage requests"
  );
}

#[hio::test]
async fn loopback_pipeline_settles_scope_without_double_counting() {
  let metric = Rc::new(Metric::default());
  let (usage, receiver) = channel_pair(64);
  let server = counting_server(metric).with_usage(usage);
  let mut collector = receiver.into_collector(1, 0);
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();
  let mut pipeline = Vec::new();
  for command in [
    &["AUTH", "alice@acme", "secret"][..],
    &["SET", "k", "v"][..],
    &["GET", "k"][..],
    &["SELECT", "1"][..],
    &["SET", "k", "v"][..],
    &["GET", "k"][..],
    &["AUTH", "bob@globex", "secret"][..],
    &["GET", "k"][..],
  ] {
    pipeline.extend_from_slice(&encode_str(command));
  }
  send(&mut io, &pipeline).await.expect("pipeline");
  for expect in [
    b"+OK\r\n".as_slice(),
    b"+OK\r\n".as_slice(),
    b"$1\r\nv\r\n".as_slice(),
    b"+OK\r\n".as_slice(),
    b"+OK\r\n".as_slice(),
    b"$1\r\nv\r\n".as_slice(),
    b"+OK\r\n".as_slice(),
    b"$-1\r\n".as_slice(),
  ] {
    let reply = read_reply(&mut io, &mut buf).await;
    assert_eq!(reply, expect);
  }
  drop(io);
  let deadline = Instant::now() + Duration::from_secs(2);
  let mut slice_li = Vec::new();
  loop {
    collector.drain_limit_with(64, |slice| slice_li.push(slice));
    if slice_li.iter().any(|slice| slice.org_id == 8) || Instant::now() >= deadline {
      break;
    }
    sleep(Duration::from_millis(2)).await;
  }
  handle.stop.trigger();
  let sum = |org: u64, db: Option<u64>, role: u64| {
    slice_li
      .iter()
      .filter(|slice| {
        slice.org_id == org && db.is_none_or(|db| slice.db_id == db) && slice.role_id == role
      })
      .fold((0_u64, 0_u64, 0_u64), |acc, slice| {
        (
          acc.0.saturating_add(slice.net_byte_cnt),
          acc.1.saturating_add(slice.read_op_cnt),
          acc.2.saturating_add(slice.write_op_cnt),
        )
      })
  };
  assert_eq!(sum(0, Some(0), 0), (25, 0, 0), "pre-login ledger");
  assert_eq!(sum(ORG_ID, Some(0), ROLE_ID), (33, 1, 1), "old db ledger");
  assert_eq!(sum(ORG_ID, Some(1), ROLE_ID), (46, 1, 1), "new db ledger");
  assert_eq!(sum(8, None, 21), (9, 1, 0), "second org ledger");
}

#[hio::test]
async fn slowlog_keeps_wall_time_and_cpu_usage_stays_separate() {
  let metric = Rc::new(Metric::default());
  let (usage, receiver) = channel_pair(32);
  let server = counting_server(Rc::clone(&metric)).with_usage(usage);
  let mut collector = receiver.into_collector(1, 0);
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();
  send(&mut io, &encode_str(&["AUTH", "alice@acme", "secret"]))
    .await
    .expect("auth");
  let reply = read_reply(&mut io, &mut buf).await;
  assert_eq!(reply, b"+OK\r\n");
  metric.delay_ms.set(50);
  let mut pipeline = encode_str(&["GET", "slowkey"]);
  pipeline.extend_from_slice(&encode_str(&["SLOWLOG", "GET", "1"]));
  send(&mut io, &pipeline).await.expect("slow pipeline");
  let reply = read_reply(&mut io, &mut buf).await;
  assert_eq!(reply, b"$-1\r\n");
  let log = read_reply(&mut io, &mut buf).await;
  assert!(
    String::from_utf8_lossy(&log).contains("slowkey"),
    "the slow command must be logged: {}",
    String::from_utf8_lossy(&log)
  );
  drop(io);
  let deadline = Instant::now() + Duration::from_secs(2);
  let mut slice_li = Vec::new();
  loop {
    collector.drain_limit_with(32, |slice| slice_li.push(slice));
    if slice_li.iter().any(|slice| slice.org_id == ORG_ID) || Instant::now() >= deadline {
      break;
    }
    sleep(Duration::from_millis(2)).await;
  }
  handle.stop.trigger();
  let net_byte: u64 = slice_li.iter().map(|slice| slice.net_byte_cnt).sum();
  let cpu_us: u64 = slice_li.iter().map(|slice| slice.sql_cpu_us).sum();
  assert!(net_byte > 0, "the session must report wire usage");
  assert!(
    cpu_us < 20_000,
    "billing CPU must exclude the 50 ms wall wait: {cpu_us} us"
  );
}
