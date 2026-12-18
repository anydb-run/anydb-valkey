//! Reproducible batch-on/off comparison and batch-path slow-log coverage.
//!
//! The mock key-value client stands in for TiKV, so the measured numbers are
//! deterministic proxies: storage request count (`get_call`), simulated storage
//! round-trip wall latency (a fixed delay per `get`), and heap allocation count
//! on the owning thread. The same test can append its measurements to the file
//! named by `R7A3C_PERF_REPORT` for cross-run comparison.

pub mod support;

use core::{alloc::Layout, cell::Cell, num::NonZeroU32};
use std::{
  alloc::{GlobalAlloc, System},
  env,
  fs::OpenOptions,
  io::Write,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_usage::channel_pair;
use anydb_valkey_proto::{RespDecoder, RespFrame};
use hio::time::sleep;
use support::{
  batch::{Metric, connect, counting_server, read_reply, seed_alice, spawn_server},
  command::encode_str,
  snapshot::ORG_ID,
};

use crate::support::peer::send;

thread_local! {
  /// Per-thread allocation counter owned by the measured test thread.
  static ALLOC_CNT: Cell<u64> = const { Cell::new(0) };
}

/// Allocator wrapper that counts allocations without touching the allocator.
struct CountingAlloc;

fn note_alloc() {
  if ALLOC_CNT
    .try_with(|cell| cell.set(cell.get().saturating_add(1)))
    .is_err()
  {}
}

fn alloc_cnt() -> u64 {
  let Ok(cnt) = ALLOC_CNT.try_with(Cell::get) else {
    return 0;
  };
  cnt
}

// SAFETY: every method forwards the caller contract and exact layout to the
// system allocator, and the counter is thread-local.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    note_alloc();
    // SAFETY: the caller upholds the GlobalAlloc::alloc contract.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    note_alloc();
    // SAFETY: the caller upholds the GlobalAlloc::alloc_zeroed contract.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the pointer and layout came from a previous allocation.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    note_alloc();
    // SAFETY: the caller upholds the GlobalAlloc::realloc contract.
    unsafe { System.realloc(ptr, layout, new_size) }
  }
}

#[global_allocator]
static GLOBAL_ALLOC: CountingAlloc = CountingAlloc;

/// One measured pipeline mode.
#[derive(Debug, Clone, Copy)]
struct Mode {
  /// Label written to the optional report.
  label: &'static str,
  /// Whether the server carries a usage ring.
  usage: bool,
  /// Optional CPU group limit forcing per-command dispatch.
  group_limit: Option<NonZeroU32>,
}

impl Mode {
  const BATCH: Self = Self {
    label: "batch_on",
    usage: false,
    group_limit: None,
  };
  const USAGE: Self = Self {
    label: "usage_batch",
    usage: true,
    group_limit: None,
  };
  fn group() -> Self {
    Self {
      label: "group_batch",
      usage: false,
      group_limit: NonZeroU32::new(100),
    }
  }
}

/// One measured pipeline phase.
///
/// `elapsed_us` is the tail completion time of the last frame, so throughput
/// is `frame_cnt / elapsed_us` and the allocation count covers the whole
/// measured send and reply window on the owning thread.
struct Measure {
  get_call: u64,
  max_batch: usize,
  elapsed_us: u64,
  alloc_cnt: u64,
}

async fn measure_pipeline(mode: Mode, frame_cnt: usize, delay_ms: u64) -> Measure {
  let metric = Rc::new(Metric::default());
  let (usage, receiver) = channel_pair(64);
  let collector = receiver.into_collector(1, 0);
  let mut server = counting_server(Rc::clone(&metric));
  if mode.usage {
    server = server.with_usage(usage);
  } else {
    drop(usage);
  }
  if let Some(limit) = mode.group_limit {
    server.cpu_policy().set_default(limit);
  }
  let handle = spawn_server(server).expect("loopback server");
  let mut io = connect(&handle).await;
  let mut buf = Vec::new();
  seed_alice(&mut io, &mut buf, "k", "v").await;
  metric.reset();
  metric.delay_ms.set(delay_ms);
  let mut pipeline = Vec::new();
  for _ in 0..frame_cnt {
    pipeline.extend_from_slice(&encode_str(&["GET", "k"]));
  }
  let alloc_before = alloc_cnt();
  let started = Instant::now();
  send(&mut io, &pipeline).await.expect("pipeline");
  for _ in 0..frame_cnt {
    let reply = read_reply(&mut io, &mut buf).await;
    assert_eq!(reply, b"$1\r\nv\r\n");
  }
  let elapsed = started.elapsed();
  let alloc_after = alloc_cnt();
  let measure = Measure {
    get_call: metric.get_call.get(),
    max_batch: metric.max_batch.get(),
    elapsed_us: u64::try_from(elapsed.as_micros()).expect("elapsed"),
    alloc_cnt: alloc_after.saturating_sub(alloc_before),
  };
  drop(io);
  handle.stop.trigger();
  drop(collector);
  measure
}

fn report(mode: Mode, frame_cnt: usize, measure: &Measure) {
  let Some(path) = env::var_os("R7A3C_PERF_REPORT") else {
    return;
  };
  let text = format!(
    "{}\t{frame_cnt}\t{}\t{}\t{}\t{}\n",
    mode.label, measure.get_call, measure.max_batch, measure.elapsed_us, measure.alloc_cnt
  );
  let Ok(mut file) = OpenOptions::new().create(true).append(true).open(path) else {
    return;
  };
  if file.write_all(text.as_bytes()).is_err() {}
}

async fn measure_interleaved(frame_cnt: usize, delay_ms: u64) -> Measure {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut io = connect(&handle).await;
  let mut buf = Vec::new();
  seed_alice(&mut io, &mut buf, "k", "v").await;
  metric.reset();
  metric.delay_ms.set(delay_ms);
  let mut pipeline = Vec::new();
  for _ in 0..frame_cnt {
    pipeline.extend_from_slice(&encode_str(&["GET", "k"]));
    pipeline.extend_from_slice(&encode_str(&["PING"]));
  }
  let alloc_before = alloc_cnt();
  let started = Instant::now();
  send(&mut io, &pipeline).await.expect("pipeline");
  for _ in 0..frame_cnt {
    let reply = read_reply(&mut io, &mut buf).await;
    assert_eq!(reply, b"$1\r\nv\r\n");
    let pong = read_reply(&mut io, &mut buf).await;
    assert_eq!(pong, b"+PONG\r\n");
  }
  let elapsed = started.elapsed();
  let alloc_after = alloc_cnt();
  let measure = Measure {
    get_call: metric.get_call.get(),
    max_batch: metric.max_batch.get(),
    elapsed_us: u64::try_from(elapsed.as_micros()).expect("elapsed"),
    alloc_cnt: alloc_after.saturating_sub(alloc_before),
  };
  drop(io);
  handle.stop.trigger();
  measure
}

#[hio::test]
async fn batch_on_off_compare_request_latency_and_alloc() {
  const FRAME_CNT: usize = 8;
  const DELAY_MS: u64 = 5;
  let batch = measure_pipeline(Mode::BATCH, FRAME_CNT, DELAY_MS).await;
  let usage = measure_pipeline(Mode::USAGE, FRAME_CNT, DELAY_MS).await;
  let group_mode = Mode::group();
  let group = measure_pipeline(group_mode, FRAME_CNT, DELAY_MS).await;
  let unfused = measure_interleaved(FRAME_CNT, DELAY_MS).await;
  report(Mode::BATCH, FRAME_CNT, &batch);
  report(Mode::USAGE, FRAME_CNT, &usage);
  report(group_mode, FRAME_CNT, &group);
  for (label, m) in [("batch", &batch), ("usage", &usage), ("group", &group)] {
    assert_eq!(m.get_call, 1, "{label}: one mget serves the fused GET run");
    assert_eq!(m.max_batch, FRAME_CNT, "{label}: the run fuses every GET");
    assert!(
      m.elapsed_us.saturating_mul(2) < unfused.elapsed_us,
      "{label} latency {} us must beat unfused {} us",
      m.elapsed_us,
      unfused.elapsed_us
    );
    assert!(
      m.alloc_cnt < unfused.alloc_cnt,
      "{label} alloc {} must beat unfused {}",
      m.alloc_cnt,
      unfused.alloc_cnt
    );
  }
  assert_eq!(
    unfused.get_call, FRAME_CNT as u64,
    "interleaved PING breaks fusion"
  );
  assert_eq!(unfused.max_batch, 1);
  assert!(
    batch.alloc_cnt > 0 && usage.alloc_cnt > 0 && group.alloc_cnt > 0,
    "allocation counter must observe the measured path"
  );
}

#[hio::test]
async fn batch_slowlog_split_wall_time_across_fused_frame() {
  let metric = Rc::new(Metric::default());
  let server = counting_server(Rc::clone(&metric));
  let handle = spawn_server(server).expect("loopback server");
  let mut io = connect(&handle).await;
  let mut buf = Vec::new();
  seed_alice(&mut io, &mut buf, "slowkey", "v").await;
  // A busy worker can log setup commands before the measured batch.
  send(&mut io, &encode_str(&["SLOWLOG", "RESET"]))
    .await
    .expect("reset slowlog");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"+OK\r\n");
  metric.reset();
  metric.delay_ms.set(80);
  let mut pipeline = Vec::new();
  for _ in 0..4 {
    pipeline.extend_from_slice(&encode_str(&["GET", "slowkey"]));
  }
  pipeline.extend_from_slice(&encode_str(&["SLOWLOG", "GET", "10"]));
  send(&mut io, &pipeline).await.expect("slow pipeline");
  for _ in 0..4 {
    let reply = read_reply(&mut io, &mut buf).await;
    assert_eq!(reply, b"$1\r\nv\r\n");
  }
  let raw = read_reply(&mut io, &mut buf).await;
  assert_eq!(
    metric.get_call.get(),
    1,
    "the slow-log pipeline must run on the fused batch path"
  );
  let (entry_cnt, duration_li) = slowlog_reply(&raw);
  assert_eq!(entry_cnt, 4, "each fused frame owns one slow-log entry");
  for duration in duration_li {
    assert!(
      duration >= 10_000,
      "each frame share must cross the slow threshold: {duration} us"
    );
    assert!(
      duration < 60_000,
      "no frame may be charged the whole 80 ms batch: {duration} us"
    );
  }
  drop(io);
  handle.stop.trigger();
}

fn slowlog_reply(raw: &[u8]) -> (usize, Vec<u64>) {
  let mut decoder = RespDecoder::new(raw);
  let frame = decoder
    .next_frame()
    .expect("valid slowlog reply")
    .expect("complete slowlog reply");
  let RespFrame::Array(Some(entry_li)) = frame else {
    panic!("SLOWLOG GET must answer an array");
  };
  let mut duration_li = Vec::new();
  for entry in entry_li.iter() {
    let RespFrame::Array(Some(field_li)) = entry else {
      panic!("slowlog entry must be an array");
    };
    let RespFrame::Integer(duration_us) = field_li[2] else {
      panic!("slowlog duration must be an integer");
    };
    let RespFrame::Array(Some(arg_li)) = &field_li[3] else {
      panic!("slowlog command must be an array");
    };
    assert_eq!(arg_li[0], RespFrame::Bulk(Some(b"GET")));
    duration_li.push(u64::try_from(duration_us).expect("non-negative duration"));
  }
  (entry_li.len(), duration_li)
}

#[hio::test]
async fn usage_enabled_pipeline_exclude_denied_frame_from_read_op() {
  let metric = Rc::new(Metric::default());
  let (usage, receiver) = channel_pair(64);
  let server = counting_server(metric).with_usage(usage);
  let mut collector = receiver.into_collector(1, 0);
  let handle = spawn_server(server).expect("loopback server");
  let mut io = connect(&handle).await;
  let mut buf = Vec::new();
  seed_alice(&mut io, &mut buf, "allow:1", "v1").await;
  for command in [
    &["SET", "allow:2", "v2"][..],
    &["SET", "secret", "s"][..],
    &["ACL", "SETUSER", "batcher", "on", ">pw", "~allow:*", "+get"][..],
    &["AUTH", "batcher", "pw"][..],
  ] {
    send(&mut io, &encode_str(command)).await.expect("setup");
    let reply = read_reply(&mut io, &mut buf).await;
    assert!(reply.starts_with(b"+"), "setup failed: {reply:?}");
  }
  let mut pipeline = encode_str(&["GET", "allow:1"]);
  pipeline.extend_from_slice(&encode_str(&["GET", "secret"]));
  pipeline.extend_from_slice(&encode_str(&["GET", "allow:2"]));
  send(&mut io, &pipeline).await.expect("pipeline");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$2\r\nv1\r\n");
  let denied = read_reply(&mut io, &mut buf).await;
  assert!(denied.starts_with(b"-NOPERM"), "denial reply: {denied:?}");
  assert_eq!(read_reply(&mut io, &mut buf).await, b"$2\r\nv2\r\n");
  drop(io);
  let deadline = Instant::now() + Duration::from_secs(2);
  let mut slice_li = Vec::new();
  loop {
    collector.drain_limit_with(64, |slice| slice_li.push(slice));
    let read_op: u64 = slice_li
      .iter()
      .filter(|slice| slice.org_id == ORG_ID)
      .map(|slice| slice.read_op_cnt)
      .sum();
    if read_op >= 2 || Instant::now() >= deadline {
      break;
    }
    sleep(Duration::from_millis(2)).await;
  }
  handle.stop.trigger();
  let read_op: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.read_op_cnt)
    .sum();
  assert_eq!(
    read_op, 2,
    "only the two allowed GET frames are read operations"
  );
  let net_byte: u64 = slice_li
    .iter()
    .filter(|slice| slice.org_id == ORG_ID)
    .map(|slice| slice.net_byte_cnt)
    .sum();
  assert!(net_byte > 0, "the denied frame still carries wire bytes");
}
