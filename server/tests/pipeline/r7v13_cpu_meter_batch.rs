//! Pipelined read batching under active `CpuMeter` group limits and usage collection.

use core::{cell::Cell, num::NonZeroU32};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, RoleId, UsageSlice};
use anydb_usage::{UsageCollector, channel_pair};
use hio::{current_net_core, tcp::TcpStream, time::sleep};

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
async fn sixty_four_gets_coalesce_with_usage_and_group_limit_enabled() {
  let metric = Rc::new(Metric::default());
  let (usage, receiver) = channel_pair(128);
  let server = counting_server(Rc::clone(&metric)).with_usage(usage);
  server.cpu_policy().bind(
    OrgId::new(ORG_ID),
    RoleId::new(ROLE_ID),
    Some(Rc::new(Cell::new(NonZeroU32::new(100).unwrap()))),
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

  let mut seed = Vec::new();
  for idx in 0..64 {
    seed.extend_from_slice(&encode_str(&[
      "SET",
      &format!("r7v13:k{idx}"),
      &format!("v{idx}"),
    ]));
  }
  send(&mut io, &seed).await.expect("seed");
  for _ in 0..64 {
    assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  }

  metric.reset();
  let mut pipeline = Vec::new();
  for idx in 0..64 {
    pipeline.extend_from_slice(&encode_str(&["GET", &format!("r7v13:k{idx}")]));
  }
  send(&mut io, &pipeline).await.expect("pipeline");
  for idx in 0..64 {
    let val = format!("v{idx}");
    let expect = format!("${}\r\n{val}\r\n", val.len()).into_bytes();
    assert_eq!(read_reply(&mut io, &mut buf).await, expect);
  }
  assert_eq!(
    metric.get_call.get(),
    1,
    "64 GETs must coalesce into one batch_get RPC even with usage + CpuMeter"
  );
  assert_eq!(metric.max_batch.get(), 64);

  drop(io);
  let slice_li = drain_until(&mut collector, |li| {
    li.iter()
      .filter(|slice| slice.org_id == ORG_ID)
      .map(|slice| slice.read_op_cnt)
      .sum::<u64>()
      >= 64
  })
  .await;
  handle.stop.trigger();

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
  assert_eq!(read_op, 64);
  assert!(cpu_ns > 0, "batch must report CPU nanoseconds");
}

#[hio::test]
async fn acl_denial_excluded_from_read_op_under_group_limit_and_usage() {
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

  for command in [
    &["AUTH", "alice@acme", "secret"][..],
    &["SET", "allow:1", "v1"][..],
    &["SET", "allow:2", "v2"][..],
    &["SET", "allow:3", "v3"][..],
    &["SET", "secret", "s"][..],
    &["ACL", "SETUSER", "limited", "on", ">pw", "~allow:*", "+get"][..],
    &["AUTH", "limited", "pw"][..],
  ] {
    send(&mut io, &encode_str(command)).await.expect("setup");
    assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  }

  metric.reset();
  let mut pipeline = Vec::new();
  pipeline.extend_from_slice(&encode_str(&["GET", "allow:1"]));
  pipeline.extend_from_slice(&encode_str(&["GET", "allow:2"]));
  pipeline.extend_from_slice(&encode_str(&["GET", "secret"]));
  pipeline.extend_from_slice(&encode_str(&["GET", "allow:3"]));
  send(&mut io, &pipeline).await.expect("pipeline");

  assert_eq!(read_reply(&mut io, &mut buf).await, b"$2\r\nv1\r\n");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$2\r\nv2\r\n");
  assert!(read_reply(&mut io, &mut buf).await.starts_with(b"-NOPERM"));
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$2\r\nv3\r\n");

  assert_eq!(
    metric.max_batch.get(),
    2,
    "allowed prefix must still fuse into one batch_get"
  );
  assert_eq!(metric.get_call.get(), 2);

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

  let read_op: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.read_op_cnt)
    .sum();
  assert_eq!(read_op, 3, "denied frame must be excluded from read_op_cnt");
}

#[hio::test]
async fn cpu_limit_rejects_fused_batch_without_extra_reads_and_keeps_conn_open() {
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

  for command in [
    &["AUTH", "alice@acme", "secret"][..],
    &["SET", "cpu:1", "v1"][..],
    &["SET", "cpu:2", "v2"][..],
    &["SET", "cpu:3", "v3"][..],
    &["SET", "cpu:4", "v4"][..],
  ] {
    send(&mut io, &encode_str(command)).await.expect("setup");
    assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  }

  group.set(NonZeroU32::new(1).unwrap());
  metric.reset();
  metric.cpu_burn_ms.set(3);
  let mut pipeline = Vec::new();
  for idx in 1..=4 {
    pipeline.extend_from_slice(&encode_str(&["GET", &format!("cpu:{idx}")]));
  }
  pipeline.extend_from_slice(&encode_str(&["PING"]));
  send(&mut io, &pipeline).await.expect("pipeline");

  for idx in 1..=4 {
    let reply = read_reply(&mut io, &mut buf).await;
    let text = String::from_utf8_lossy(&reply);
    assert!(
      text.contains("CPU time limit exceeded"),
      "frame {idx} must report CPU limit: {text}"
    );
  }
  assert_eq!(
    read_reply(&mut io, &mut buf).await,
    b"+PONG\r\n",
    "connection must remain usable after batch CPU limit"
  );
  assert!(
    metric.get_call.get() <= 1,
    "CPU-limited batch must not fall back to per-frame reads: {}",
    metric.get_call.get()
  );

  group.set(NonZeroU32::new(100).unwrap());
  metric.cpu_burn_ms.set(0);
  send(&mut io, &encode_str(&["GET", "cpu:1"]))
    .await
    .expect("after");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$2\r\nv1\r\n");

  drop(io);
  let slice_li = drain_until(&mut collector, |li| {
    li.iter()
      .filter(|slice| slice.org_id == ORG_ID)
      .map(|slice| slice.read_op_cnt)
      .sum::<u64>()
      >= 1
  })
  .await;
  handle.stop.trigger();

  let read_op: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.read_op_cnt)
    .sum();
  assert_eq!(
    read_op, 1,
    "only the single post-limit GET should count as a read_op"
  );
  let cpu_ns: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.cpu_ns)
    .sum();
  assert!(
    cpu_ns >= 1_000_000,
    "CPU-limited batch must still charge consumed CPU: {cpu_ns}"
  );
}
