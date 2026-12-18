//! Extended read-batch coalescing (`EXISTS`, `TTL`, `PTTL`, `HGET`, `GET`) and
//! Dragonfly-style plain-`SET` write pipeline batching (`mset_with_hook`).

use core::{cell::Cell, num::NonZeroU32};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, RoleId, UsageSlice};
use anydb_usage::{UsageCollector, channel_pair};
use hio::{current_net_core, tcp::TcpStream, time::sleep};

use super::fault::{GetFault, read_reply as fault_read_reply, spawn_server as spawn_fault_server};
use crate::support::{
  batch::{Metric, counting_server, read_reply, spawn_server},
  command::encode_str,
  peer::send,
  snapshot::{ORG_ID, ROLE_ID},
};

async fn drain_until(
  collector: &mut UsageCollector,
  mut pred: impl FnMut(&[UsageSlice]) -> bool,
) -> Vec<UsageSlice> {
  let deadline = Instant::now() + Duration::from_secs(2);
  let mut slice_li = Vec::new();
  loop {
    collector.drain_limit_with(64, |slice| slice_li.push(slice));
    if pred(&slice_li) || Instant::now() >= deadline {
      break;
    }
    sleep(Duration::from_millis(2)).await;
  }
  slice_li
}

#[hio::test]
async fn extended_read_batch_coalesces_get_exists_ttl_pttl_hget() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();

  send(&mut io, &encode_str(&["AUTH", "alice@acme", "secret"]))
    .await
    .expect("auth");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");

  // Seed persistent string, expiring string, inline hash, external hash (>64 fields), and list.
  let mut ext_hset: Vec<String> = vec!["HSET".into(), "r7v15:eh".into()];
  for idx in 0..70 {
    ext_hset.push(format!("f{idx}"));
    ext_hset.push(format!("ev{idx}"));
  }
  let ext_hset_ref: Vec<&str> = ext_hset.iter().map(String::as_str).collect();
  for cmd in [
    &["SET", "r7v15:s", "hello"][..],
    &["SET", "r7v15:ttl", "tv", "EX", "30"][..],
    &["HSET", "r7v15:ih", "f1", "iv1", "f2", "iv2"][..],
    ext_hset_ref.as_slice(),
    &["RPUSH", "r7v15:lst", "x"][..],
  ] {
    send(&mut io, &encode_str(cmd)).await.expect("seed");
    let reply = read_reply(&mut io, &mut buf).await;
    assert!(
      reply.starts_with(b"+") || reply.starts_with(b":"),
      "seed failed: {reply:?}"
    );
  }

  // Refresh ValkeyStore's cached point_view timestamp after RPUSH (ValkeyQueue).
  send(&mut io, &encode_str(&["TTL", "r7v15:lst"]))
    .await
    .expect("sync ts");
  assert_eq!(read_reply(&mut io, &mut buf).await, b":-1\r\n");

  metric.reset();
  let mut pipeline = Vec::new();
  for cmd in [
    &["GET", "r7v15:s"][..],
    &["EXISTS", "r7v15:s"][..],
    &["EXISTS", "r7v15:missing"][..],
    &["TTL", "r7v15:s"][..],
    &["TTL", "r7v15:ttl"][..],
    &["PTTL", "r7v15:ttl"][..],
    &["TTL", "r7v15:missing"][..],
    &["PTTL", "r7v15:missing"][..],
    &["HGET", "r7v15:ih", "f1"][..],
    &["HGET", "r7v15:ih", "no_field"][..],
    &["HGET", "r7v15:eh", "f0"][..],
    &["HGET", "r7v15:eh", "f65"][..],
    &["HGET", "r7v15:eh", "no_field"][..],
    &["HGET", "r7v15:s", "f1"][..],
    &["GET", "r7v15:ih"][..],
    &["EXISTS", "r7v15:ih"][..],
    &["TTL", "r7v15:lst"][..],
  ] {
    pipeline.extend_from_slice(&encode_str(cmd));
  }
  send(&mut io, &pipeline).await.expect("pipeline");

  assert_eq!(read_reply(&mut io, &mut buf).await, b"$5\r\nhello\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b":1\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b":0\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b":-1\r\n");

  let ttl_reply = String::from_utf8(read_reply(&mut io, &mut buf).await).expect("ttl utf8");
  let ttl_val: i64 = ttl_reply
    .trim_start_matches(':')
    .trim_end_matches("\r\n")
    .parse()
    .expect("ttl int");
  assert!((1..=30).contains(&ttl_val), "TTL out of range: {ttl_reply}");

  let pttl_reply = String::from_utf8(read_reply(&mut io, &mut buf).await).expect("pttl utf8");
  let pttl_val: i64 = pttl_reply
    .trim_start_matches(':')
    .trim_end_matches("\r\n")
    .parse()
    .expect("pttl int");
  assert!(
    (1..=30_000).contains(&pttl_val),
    "PTTL out of range: {pttl_reply}"
  );

  assert_eq!(read_reply(&mut io, &mut buf).await, b":-2\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b":-2\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$3\r\niv1\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$-1\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$3\r\nev0\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$4\r\nev65\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$-1\r\n");
  assert!(
    read_reply(&mut io, &mut buf)
      .await
      .starts_with(b"-WRONGTYPE")
  );
  assert!(
    read_reply(&mut io, &mut buf)
      .await
      .starts_with(b"-WRONGTYPE")
  );
  assert_eq!(read_reply(&mut io, &mut buf).await, b":1\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b":-1\r\n");

  // 17 commands must coalesce into at most 2 get RPCs (1 meta batch + 1 external hash field batch).
  assert!(
    metric.get_call.get() <= 2,
    "expected <= 2 get RPCs for 17 mixed read commands, got {}",
    metric.get_call.get()
  );

  drop(io);
  handle.stop.trigger();
}

#[hio::test]
async fn write_pipeline_coalesces_plain_sets_into_single_mset_txn() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();

  send(&mut io, &encode_str(&["AUTH", "alice@acme", "secret"]))
    .await
    .expect("auth");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");

  metric.reset();
  let mut write_pipe = Vec::new();
  for idx in 0..64 {
    write_pipe.extend_from_slice(&encode_str(&[
      "SET",
      &format!("r7v15:w{idx}"),
      &format!("wv{idx}"),
    ]));
  }
  send(&mut io, &write_pipe).await.expect("write pipeline");
  for _ in 0..64 {
    assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  }
  assert_eq!(
    metric.prewrite_call.get(),
    1,
    "64 plain SETs must commit in 1 atomic mset prewrite"
  );

  metric.reset();
  let mut read_pipe = Vec::new();
  for idx in 0..64 {
    read_pipe.extend_from_slice(&encode_str(&["GET", &format!("r7v15:w{idx}")]));
  }
  send(&mut io, &read_pipe).await.expect("read pipeline");
  for idx in 0..64 {
    let val = format!("wv{idx}");
    let expect = format!("${}\r\n{val}\r\n", val.len()).into_bytes();
    assert_eq!(read_reply(&mut io, &mut buf).await, expect);
  }
  assert_eq!(metric.get_call.get(), 1);
  assert_eq!(metric.max_batch.get(), 64);

  drop(io);
  handle.stop.trigger();
}

#[hio::test]
async fn write_pipeline_stops_at_options_select_and_isolates_multi_and_lua() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();

  send(&mut io, &encode_str(&["AUTH", "alice@acme", "secret"]))
    .await
    .expect("auth");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");

  // Warm db 0 and db 1 maps so only command writes issue prewrites.
  for cmd in [
    &["SET", "r7v15:warm0", "1"][..],
    &["SELECT", "1"][..],
    &["SET", "r7v15:warm1", "1"][..],
    &["SELECT", "0"][..],
  ] {
    send(&mut io, &encode_str(cmd)).await.expect("warm");
    assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  }

  metric.reset();
  let mut pipeline = Vec::new();
  for cmd in [
    &["SET", "r7v15:m:1", "v1"][..],
    &["SET", "r7v15:m:2", "v2"][..],
    &["SET", "r7v15:m:ex", "vex", "EX", "60"][..],
    &["SET", "r7v15:m:1", "nope", "NX"][..],
    &["SELECT", "1"][..],
    &["SET", "r7v15:m:db1a", "da"][..],
    &["SET", "r7v15:m:db1b", "db"][..],
    &[
      "EVAL",
      "return redis.call('SET', KEYS[1], ARGV[1])",
      "1",
      "r7v15:m:lua",
      "vlua",
    ][..],
    &["MULTI"][..],
    &["SET", "r7v15:m:tx1", "txv1"][..],
    &["SET", "r7v15:m:tx2", "txv2"][..],
    &["EXEC"][..],
  ] {
    pipeline.extend_from_slice(&encode_str(cmd));
  }
  send(&mut io, &pipeline).await.expect("mixed pipeline");

  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$-1\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+QUEUED\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+QUEUED\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"*2\r\n+OK\r\n+OK\r\n");

  // Batched runs: {m:1,m:2}=1, m:ex=1, m:1 NX=0, db1a+db1b=1, EVAL(script+SET)=2, EXEC=1 => 6 prewrites.
  assert_eq!(
    metric.prewrite_call.get(),
    6,
    "expected 6 prewrites (2 coalesced batches + EX + EVAL(script+SET) + EXEC)"
  );

  // Verify db 1 values, Lua value, MULTI values.
  for (cmd, expect) in [
    (&["GET", "r7v15:m:db1a"][..], b"$2\r\nda\r\n".as_slice()),
    (&["GET", "r7v15:m:db1b"][..], b"$2\r\ndb\r\n".as_slice()),
    (&["GET", "r7v15:m:lua"][..], b"$4\r\nvlua\r\n".as_slice()),
    (&["GET", "r7v15:m:tx1"][..], b"$4\r\ntxv1\r\n".as_slice()),
    (&["GET", "r7v15:m:tx2"][..], b"$4\r\ntxv2\r\n".as_slice()),
    (&["GET", "r7v15:m:1"][..], b"$-1\r\n".as_slice()),
    (&["SELECT", "0"][..], b"+OK\r\n".as_slice()),
    (&["GET", "r7v15:m:1"][..], b"$2\r\nv1\r\n".as_slice()),
  ] {
    send(&mut io, &encode_str(cmd)).await.expect("check");
    assert_eq!(read_reply(&mut io, &mut buf).await, expect);
  }
  send(&mut io, &encode_str(&["TTL", "r7v15:m:ex"]))
    .await
    .expect("ttl");
  let ttl_reply = String::from_utf8(read_reply(&mut io, &mut buf).await).expect("ttl utf8");
  let ttl_val: i64 = ttl_reply
    .trim_start_matches(':')
    .trim_end_matches("\r\n")
    .parse()
    .expect("ttl int");
  assert!((1..=60).contains(&ttl_val));

  drop(io);
  handle.stop.trigger();
}

#[hio::test]
async fn read_and_write_batch_acl_denial_and_usage_accounting() {
  let metric = Rc::new(Metric::default());
  let (usage, receiver) = channel_pair(64);
  let server = counting_server(Rc::clone(&metric)).with_usage(usage);
  server
    .cpu_policy()
    .set_default(NonZeroU32::new(100).unwrap());
  let mut collector = receiver.into_collector(1, 0);
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();

  for cmd in [
    &["AUTH", "alice@acme", "secret"][..],
    &[
      "ACL", "SETUSER", "limited", "on", ">pw", "~allow:*", "+get", "+exists", "+ttl", "+hget",
      "+set",
    ][..],
    &["AUTH", "limited", "pw"][..],
  ] {
    send(&mut io, &encode_str(cmd)).await.expect("setup");
    assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  }

  // Drain setup usage so we inspect only the limited user's pipeline.
  sleep(Duration::from_millis(5)).await;
  let _ = drain_until(&mut collector, |_| true).await;

  metric.reset();
  let mut write_pipe = Vec::new();
  for cmd in [
    &["SET", "allow:1", "a1"][..],
    &["SET", "allow:2", "a2"][..],
    &["SET", "secret", "s"][..],
    &["SET", "allow:3", "a3"][..],
  ] {
    write_pipe.extend_from_slice(&encode_str(cmd));
  }
  send(&mut io, &write_pipe).await.expect("write pipe");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert!(read_reply(&mut io, &mut buf).await.starts_with(b"-NOPERM"));
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(
    metric.prewrite_call.get(),
    2,
    "prefix allow:1..2 and follower allow:3 each use 1 prewrite"
  );

  metric.reset();
  let mut read_pipe = Vec::new();
  for cmd in [
    &["EXISTS", "allow:1"][..],
    &["TTL", "allow:1"][..],
    &["HGET", "secret", "f"][..],
    &["GET", "allow:2"][..],
  ] {
    read_pipe.extend_from_slice(&encode_str(cmd));
  }
  send(&mut io, &read_pipe).await.expect("read pipe");
  assert_eq!(read_reply(&mut io, &mut buf).await, b":1\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b":-1\r\n");
  assert!(read_reply(&mut io, &mut buf).await.starts_with(b"-NOPERM"));
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$2\r\na2\r\n");
  assert_eq!(metric.get_call.get(), 2);

  drop(io);
  let slice_li = drain_until(&mut collector, |li| {
    li.iter()
      .filter(|slice| slice.org_id == ORG_ID)
      .map(|slice| slice.read_op_cnt)
      .sum::<u64>()
      >= 3
      && li
        .iter()
        .filter(|slice| slice.org_id == ORG_ID)
        .map(|slice| slice.write_op_cnt)
        .sum::<u64>()
        >= 3
  })
  .await;
  handle.stop.trigger();

  let write_op: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.write_op_cnt)
    .sum();
  let read_op: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.read_op_cnt)
    .sum();
  let cpu_ns: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.cpu_ns)
    .sum();
  assert_eq!(write_op, 3, "denied SET excluded from write_op_cnt");
  assert_eq!(read_op, 3, "denied HGET excluded from read_op_cnt");
  assert!(cpu_ns > 0);
}

#[hio::test]
async fn write_pipeline_bumps_watch_and_cleans_search_hook() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut io_a = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect a");
  let mut io_b = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect b");
  let mut buf_a = Vec::new();
  let mut buf_b = Vec::new();

  for (io, buf) in [(&mut io_a, &mut buf_a), (&mut io_b, &mut buf_b)] {
    send(io, &encode_str(&["AUTH", "alice@acme", "secret"]))
      .await
      .expect("auth");
    assert_eq!(read_reply(io, buf).await, b"+OK\r\n");
  }

  // Part A: WATCH existing key + absent key aborted by pipelined SET batch.
  send(&mut io_a, &encode_str(&["SET", "r7v15:watch:k", "init"]))
    .await
    .expect("seed watch");
  assert_eq!(read_reply(&mut io_a, &mut buf_a).await, b"+OK\r\n");

  send(
    &mut io_a,
    &encode_str(&["WATCH", "r7v15:watch:k", "r7v15:watch:absent"]),
  )
  .await
  .expect("watch");
  assert_eq!(read_reply(&mut io_a, &mut buf_a).await, b"+OK\r\n");
  send(&mut io_a, &encode_str(&["MULTI"]))
    .await
    .expect("multi");
  assert_eq!(read_reply(&mut io_a, &mut buf_a).await, b"+OK\r\n");
  send(&mut io_a, &encode_str(&["SET", "r7v15:watch:other", "1"]))
    .await
    .expect("queued set");
  assert_eq!(read_reply(&mut io_a, &mut buf_a).await, b"+QUEUED\r\n");

  let mut pipe_b = encode_str(&["SET", "r7v15:watch:k", "bumped"]);
  pipe_b.extend_from_slice(&encode_str(&["SET", "r7v15:watch:absent", "created"]));
  send(&mut io_b, &pipe_b).await.expect("pipe b");
  assert_eq!(read_reply(&mut io_b, &mut buf_b).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io_b, &mut buf_b).await, b"+OK\r\n");

  send(&mut io_a, &encode_str(&["EXEC"])).await.expect("exec");
  assert_eq!(
    read_reply(&mut io_a, &mut buf_a).await,
    b"*-1\r\n",
    "WATCH must abort EXEC when pipelined SET batch modified watched keys"
  );

  // Part B: SearchHook removes overwritten hash from secondary index in same mset txn.
  for cmd in [
    &[
      "FT.CREATE",
      "r7v15idx",
      "PREFIX",
      "1",
      "r7v15:sh:",
      "SCHEMA",
      "title",
      "TEXT",
    ][..],
    &["HSET", "r7v15:sh:1", "title", "hello"][..],
  ] {
    send(&mut io_a, &encode_str(cmd))
      .await
      .expect("search seed");
    let reply = read_reply(&mut io_a, &mut buf_a).await;
    assert!(reply.starts_with(b"+") || reply.starts_with(b":"));
  }
  send(&mut io_a, &encode_str(&["FT.SEARCH", "r7v15idx", "hello"]))
    .await
    .expect("search before");
  let before = read_reply(&mut io_a, &mut buf_a).await;
  assert!(
    before.starts_with(b"*3\r\n:1\r\n"),
    "expected indexed doc before overwrite: {:?}",
    before
  );

  let mut overwrite_pipe = encode_str(&["SET", "r7v15:sh:1", "plain"]);
  overwrite_pipe.extend_from_slice(&encode_str(&["SET", "r7v15:sh:2", "other"]));
  send(&mut io_b, &overwrite_pipe)
    .await
    .expect("overwrite pipe");
  assert_eq!(read_reply(&mut io_b, &mut buf_b).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io_b, &mut buf_b).await, b"+OK\r\n");

  send(&mut io_a, &encode_str(&["FT.SEARCH", "r7v15idx", "hello"]))
    .await
    .expect("search after");
  assert_eq!(
    read_reply(&mut io_a, &mut buf_a).await,
    b"*1\r\n:0\r\n",
    "SearchHook must delete stale hash index entry when overwritten by SET batch"
  );

  drop(io_a);
  drop(io_b);
  handle.stop.trigger();
}

#[hio::test]
async fn write_pipeline_conflict_rolls_back_and_replays_per_frame() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();

  send(&mut io, &encode_str(&["AUTH", "alice@acme", "secret"]))
    .await
    .expect("auth");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");

  metric.reset();
  metric.fail_multi_prewrite.set(true);
  let mut pipe = encode_str(&["SET", "r7v15:cb:1", "v1"]);
  pipe.extend_from_slice(&encode_str(&["SET", "r7v15:cb:2", "v2"]));
  pipe.extend_from_slice(&encode_str(&["SET", "r7v15:cb:3", "v3"]));
  pipe.extend_from_slice(&encode_str(&["GET", "r7v15:cb:2"]));
  pipe.extend_from_slice(&encode_str(&["PING"]));
  send(&mut io, &pipe).await.expect("conflict pipe");

  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$2\r\nv2\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+PONG\r\n");

  assert!(
    !metric.fail_multi_prewrite.get(),
    "multi-key prewrite conflict fault must have triggered"
  );
  assert!(
    metric.prewrite_call.get() >= 4,
    "expected 1 failed batch prewrite + 3 per-frame replay prewrites, got {}",
    metric.prewrite_call.get()
  );

  drop(io);
  handle.stop.trigger();
}

#[hio::test]
async fn write_pipeline_cpu_limit_rejects_batch_without_committing() {
  let metric = Rc::new(Metric::default());
  let (usage, receiver) = channel_pair(64);
  let server = counting_server(Rc::clone(&metric)).with_usage(usage);
  let group = Rc::new(Cell::new(NonZeroU32::new(100).unwrap()));
  server.cpu_policy().bind(
    OrgId::new(ORG_ID),
    RoleId::new(ROLE_ID),
    Some(Rc::clone(&group)),
  );
  let mut collector = receiver.into_collector(1, 0);
  let handle = spawn_server(server).expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();

  send(&mut io, &encode_str(&["AUTH", "alice@acme", "secret"]))
    .await
    .expect("auth");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");

  group.set(NonZeroU32::new(1).unwrap());
  metric.reset();
  metric.cpu_burn_ms.set(3);

  let mut pipe = Vec::new();
  for idx in 1..=3 {
    pipe.extend_from_slice(&encode_str(&[
      "SET",
      &format!("r7v15:cl:{idx}"),
      &format!("v{idx}"),
    ]));
  }
  pipe.extend_from_slice(&encode_str(&["PING"]));
  send(&mut io, &pipe).await.expect("cpu limit pipe");

  for idx in 1..=3 {
    let reply = read_reply(&mut io, &mut buf).await;
    let text = String::from_utf8_lossy(&reply);
    assert!(
      text.contains("CPU time limit exceeded"),
      "frame {idx} must report CPU limit: {text}"
    );
  }
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+PONG\r\n");
  assert_eq!(metric.prewrite_call.get(), 0);

  group.set(NonZeroU32::new(100).unwrap());
  metric.cpu_burn_ms.set(0);
  for idx in 1..=3 {
    send(&mut io, &encode_str(&["GET", &format!("r7v15:cl:{idx}")]))
      .await
      .expect("verify absent");
    assert_eq!(read_reply(&mut io, &mut buf).await, b"$-1\r\n");
  }

  drop(io);
  let slice_li = drain_until(&mut collector, |li| {
    li.iter()
      .filter(|slice| slice.org_id == ORG_ID)
      .map(|slice| slice.read_op_cnt)
      .sum::<u64>()
      >= 3
  })
  .await;
  handle.stop.trigger();

  let write_op: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.write_op_cnt)
    .sum();
  let cpu_ns: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.cpu_ns)
    .sum();
  assert_eq!(write_op, 0, "CPU-limited writes must not count write_op");
  assert!(
    cpu_ns >= 1_000_000,
    "CPU-limited write batch must charge CPU"
  );
}

#[hio::test]
async fn extended_read_batch_fault_rolls_back_and_replays_in_order() {
  let (handle, fault) = spawn_fault_server().expect("loopback server");
  let mut io = TcpStream::connect(current_net_core(), handle.addr)
    .await
    .expect("connect");
  let mut buf = Vec::new();

  for cmd in [
    &["SET", "r7v15:f:k", "val"][..],
    &["SET", "r7v15:f:ttl", "tv", "EX", "30"][..],
    &["HSET", "r7v15:f:h", "field", "hv"][..],
  ] {
    send(&mut io, &encode_str(cmd)).await.expect("seed");
    let reply = fault_read_reply(&mut io, &mut buf).await;
    assert!(reply.starts_with(b"+") || reply.starts_with(b":"));
  }

  fault.arm(GetFault::MultiRow);
  let mut pipe = Vec::new();
  for cmd in [
    &["EXISTS", "r7v15:f:k"][..],
    &["TTL", "r7v15:f:ttl"][..],
    &["HGET", "r7v15:f:h", "field"][..],
    &["GET", "r7v15:f:k"][..],
    &["PING"][..],
  ] {
    pipe.extend_from_slice(&encode_str(cmd));
  }
  send(&mut io, &pipe).await.expect("fault pipe");

  assert_eq!(fault_read_reply(&mut io, &mut buf).await, b":1\r\n");
  let ttl_reply = String::from_utf8(fault_read_reply(&mut io, &mut buf).await).expect("ttl utf8");
  let ttl_val: i64 = ttl_reply
    .trim_start_matches(':')
    .trim_end_matches("\r\n")
    .parse()
    .expect("ttl int");
  assert!((1..=30).contains(&ttl_val));
  assert_eq!(fault_read_reply(&mut io, &mut buf).await, b"$2\r\nhv\r\n");
  assert_eq!(fault_read_reply(&mut io, &mut buf).await, b"$3\r\nval\r\n");
  assert_eq!(fault_read_reply(&mut io, &mut buf).await, b"+PONG\r\n");

  fault.assert_consumed();
  drop(io);
  handle.stop.trigger();
}
