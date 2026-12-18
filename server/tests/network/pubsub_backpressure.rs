//! Byte-budget backpressure for pub/sub outboxes, monitor lines and the mesh inbox.

use std::thread;

use anydb_base::OrgId;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  MeshEvent, MeshPub, PubSubInbox, ReplProg, Result, SessionControl, ValkeySession,
};
use hio::{ErrorKind, join};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  block_on,
  snapshot::{MockServer, auth, server, server_from},
};

fn session(id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, id, [1; 16], 0)
}

fn run_owned(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[Vec<u8>],
) -> Result<(Vec<u8>, SessionControl)> {
  let source = AbortSource::new();
  let mut out = LocalBufMut::new();
  let control = block_on(server.execute(session, arg_li, &mut out, &source.token()))?;
  Ok((out.as_slice().to_vec(), control))
}

fn run(
  server: &MockServer,
  session: &mut ValkeySession,
  arg_li: &[&str],
) -> (Vec<u8>, SessionControl) {
  let owned: Vec<Vec<u8>> = arg_li.iter().map(|arg| arg.as_bytes().to_vec()).collect();
  run_owned(server, session, &owned).expect("execute")
}

fn text(raw: &[u8]) -> String {
  String::from_utf8_lossy(raw).into_owned()
}

fn mesh_pub(payload: Vec<u8>) -> MeshEvent {
  MeshEvent::Pub(MeshPub {
    org_id: OrgId::new(1),
    is_shard: false,
    channel: vec![b'c'; 16],
    payload,
  })
}

fn mesh_repl(i: u64) -> MeshEvent {
  MeshEvent::Repl(ReplProg {
    scope: (1, 2),
    from_core: 3,
    ack_offset_li: vec![i; 8],
    ack_ts_li: vec![i; 8],
    resolved_ts: i,
  })
}

fn marked_payload(marker: &str, len: usize) -> Vec<u8> {
  let mut payload = marker.as_bytes().to_vec();
  assert!(payload.len() <= len, "marker exceeds payload length");
  payload.resize(len, b'x');
  payload
}

#[test]
fn pubsub_pending_byte_matches_encoded_frame_and_resets_on_drain() {
  let server = server();
  let mut sub = session(1);
  let mut publisher = session(2);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  assert_eq!(server.pubsub_pending_byte(), 0);
  assert_eq!(server.pubsub_pending_cnt(), 0);
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  assert_eq!(out, b":1\r\n");
  assert_eq!(server.pubsub_pending_cnt(), 1);
  // `*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n` is 35 bytes.
  assert_eq!(server.pubsub_pending_byte(), 35);
  assert_eq!(server.pubsub_dropped_cnt(), 0);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(out.starts_with(b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n"));
  assert_eq!(server.pubsub_pending_byte(), 0);
  assert_eq!(server.pubsub_pending_cnt(), 0);

  let mut resp3 = session(3);
  run(&server, &mut resp3, &["HELLO", "3"]);
  run(&server, &mut resp3, &["SUBSCRIBE", "news"]);
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  assert_eq!(out, b":2\r\n");
  // Both RESP2 and RESP3 headers are four bytes, so the budget counts one frame.
  assert_eq!(server.pubsub_pending_cnt(), 2);
  assert_eq!(server.pubsub_pending_byte(), 70);
}

#[test]
fn repeated_pubsub_overflow_drops_oldest_and_recovers() {
  let server = server();
  let limit = 300;
  server.set_pubsub_outbox_max_byte(limit);
  let mut sub = session(4);
  let mut publisher = session(5);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  for i in 0..10 {
    let payload = format!("{i:03}{}", "x".repeat(97));
    let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), payload.into_bytes()];
    let (out, _) = run_owned(&server, &mut publisher, &owned).expect("publish");
    assert_eq!(out, b":1\r\n");
    assert!(server.pubsub_pending_byte() <= limit);
  }
  assert_eq!(server.pubsub_pending_cnt(), 2);
  assert_eq!(server.pubsub_pending_byte(), 270);
  assert_eq!(server.pubsub_dropped_cnt(), 8);
  assert_eq!(server.pubsub_overflow_cnt(), 8);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("009"), "newest message missing: {body}");
  assert!(
    body.contains("008"),
    "second newest message missing: {body}"
  );
  assert!(!body.contains("000"), "oldest message survived: {body}");
  assert_eq!(server.pubsub_pending_cnt(), 0);

  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "after"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(text(&out).contains("after"));
  assert_eq!(server.pubsub_dropped_cnt(), 8);
  assert_eq!(server.pubsub_overflow_cnt(), 8);
}

#[test]
fn pattern_and_shard_push_share_the_outbox_budget() {
  let server = server();
  let limit = 4096;
  server.set_pubsub_outbox_max_byte(limit);
  let mut sub = session(6);
  let mut publisher = session(7);
  assert!(text(&run(&server, &mut sub, &["PSUBSCRIBE", "n*"]).0).contains("psubscribe"));
  assert!(text(&run(&server, &mut sub, &["SSUBSCRIBE", "sh"]).0).contains("ssubscribe"));
  for i in 0..10 {
    let payload = format!("P{i:04}{}", "p".repeat(995));
    let owned_pub = vec![
      b"PUBLISH".to_vec(),
      b"news".to_vec(),
      payload.clone().into_bytes(),
    ];
    let (out, _) = run_owned(&server, &mut publisher, &owned_pub).expect("publish");
    assert_eq!(out, b":1\r\n");
    let owned_shard = vec![b"SPUBLISH".to_vec(), b"sh".to_vec(), payload.into_bytes()];
    let (out, _) = run_owned(&server, &mut publisher, &owned_shard).expect("spublish");
    assert_eq!(out, b":1\r\n");
    assert!(server.pubsub_pending_byte() <= limit);
  }
  let pending_cnt = server.pubsub_pending_cnt();
  assert!(pending_cnt > 0 && pending_cnt < 20);
  assert_eq!(
    server.pubsub_dropped_cnt() + pending_cnt,
    20,
    "every message is either pending or dropped"
  );
  let (out, _) = run(&server, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("P0009"), "newest payload missing: {body}");
  assert!(!body.contains("P0000"), "oldest payload survived: {body}");
  assert_eq!(server.pubsub_pending_byte(), 0);

  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "after"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut publisher, &["SPUBLISH", "sh", "after"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("pmessage"));
  assert!(body.contains("smessage"));
  assert!(body.contains("after"));
}

#[test]
fn lowering_pubsub_limit_trims_pending_message() {
  let server = server();
  let mut sub = session(8);
  let mut publisher = session(9);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  for i in 0..5 {
    let payload = format!("m{i}");
    let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", &payload]);
    assert_eq!(out, b":1\r\n");
  }
  assert_eq!(server.pubsub_pending_cnt(), 5);
  assert!(server.pubsub_pending_byte() > 80);
  server.set_pubsub_outbox_max_byte(80);
  assert!(server.pubsub_pending_byte() <= 80);
  assert_eq!(server.pubsub_pending_cnt(), 2);
  assert_eq!(server.pubsub_dropped_cnt(), 3);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("m4"));
  assert!(body.contains("m3"));
  assert!(!body.contains("m0"));
}

#[test]
fn local_pubsub_rejects_single_oversize_message_and_counts_only_admitted() {
  let server = server();
  let limit = 128;
  server.set_pubsub_outbox_max_byte(limit);
  let mut exact = session(41);
  let mut pattern = session(42);
  let mut publisher = session(43);
  run(&server, &mut exact, &["SUBSCRIBE", "news"]);
  run(&server, &mut pattern, &["PSUBSCRIBE", "n*"]);
  let huge = marked_payload("huge", 256);
  let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), huge];
  let (out, _) = run_owned(&server, &mut publisher, &owned).expect("publish");
  assert_eq!(out, b":0\r\n");
  assert_eq!(server.pubsub_pending_cnt(), 0);
  assert_eq!(server.pubsub_pending_byte(), 0);
  assert_eq!(server.pubsub_dropped_cnt(), 2);
  assert_eq!(server.pubsub_overflow_cnt(), 2);
  assert!(server.pubsub_dropped_byte() >= 2 * 256);
  let (out, _) = run(&server, &mut exact, &["PING"]);
  assert!(!text(&out).contains("huge"));
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "ok"]);
  assert_eq!(out, b":2\r\n");
  let (out, _) = run(&server, &mut exact, &["PING"]);
  assert!(text(&out).contains("ok"));
  let (out, _) = run(&server, &mut pattern, &["PING"]);
  assert!(text(&out).contains("ok"));
}

#[test]
fn disconnect_drops_buffered_pubsub_byte_and_resubscribe_recovers() {
  let server = server();
  server.set_pubsub_outbox_max_byte(256);
  let mut publisher = session(10);
  {
    let mut sub = session(11);
    run(&server, &mut sub, &["SUBSCRIBE", "news"]);
    let payload = "q".repeat(200);
    let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", &payload]);
    assert_eq!(out, b":1\r\n");
    assert!(server.pubsub_pending_byte() <= 256);
    assert!(server.pubsub_pending_cnt() > 0);
  }
  assert_eq!(server.pubsub_pending_byte(), 0);
  assert_eq!(server.pubsub_pending_cnt(), 0);

  let mut sub = session(12);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "ok"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(text(&out).contains("ok"));
}

#[test]
fn monitor_outbox_byte_budget_drops_oldest_and_counts() {
  let server = server();
  let limit = 4096;
  server.set_monitor_outbox_max_byte(limit);
  let mut watcher = session(13);
  let mut writer = session(14);
  assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
  for i in 0..20 {
    let payload = format!("M{i:04}{}", "x".repeat(995));
    let owned = vec![b"ECHO".to_vec(), payload.into_bytes()];
    let (out, _) = run_owned(&server, &mut writer, &owned).expect("echo");
    assert!(out.len() > 1000);
    assert!(server.monitor_pending_byte() <= limit);
  }
  let pending_cnt = server.monitor_pending_cnt();
  assert!(pending_cnt > 0 && pending_cnt <= 3);
  assert!(server.monitor_pending_byte() <= limit);
  assert_eq!(server.monitor_dropped_cnt() + pending_cnt, 20);
  assert!(server.monitor_overflow_cnt() > 0);
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  let body = text(&out);
  assert!(
    body.contains("M0019"),
    "newest monitor line missing: {body}"
  );
  assert!(
    !body.contains("M0000"),
    "oldest monitor line survived: {body}"
  );
  assert!(
    out.len() <= limit + 512,
    "drained batch is bounded: {}",
    out.len()
  );
  assert_eq!(server.monitor_pending_byte(), 0);
  assert_eq!(server.monitor_pending_cnt(), 0);
}

#[test]
fn monitor_outbox_rejects_an_oversize_line() {
  let server = server();
  server.set_monitor_outbox_max_byte(1024);
  let mut watcher = session(15);
  let mut writer = session(16);
  assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
  let mut payload = b"huge-".to_vec();
  payload.resize(1024 * 1024, b'x');
  let owned = vec![b"ECHO".to_vec(), payload];
  let (out, _) = run_owned(&server, &mut writer, &owned).expect("echo");
  assert!(out.len() > 1024 * 1024);
  assert_eq!(server.monitor_pending_cnt(), 0);
  assert_eq!(server.monitor_pending_byte(), 0);
  assert_eq!(server.monitor_dropped_cnt(), 1);
  assert!(server.monitor_dropped_byte() > 1024 * 1024);
  assert_eq!(server.monitor_overflow_cnt(), 1);
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(out.len() < 1024, "the huge line was never buffered");
  assert!(text(&out).contains("PING"));
}

#[test]
fn monitor_outbox_rejects_escaped_control_char_expansion() {
  let server = server();
  let limit = 1024;
  server.set_monitor_outbox_max_byte(limit);
  let mut watcher = session(46);
  let mut writer = session(47);
  assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
  // The raw payload fits the budget, but each byte escapes to four bytes.
  let payload = vec![0x01_u8; 512];
  let owned = vec![b"ECHO".to_vec(), payload];
  let (out, _) = run_owned(&server, &mut writer, &owned).expect("echo");
  assert_eq!(out.len(), 512 + b"$512\r\n\r\n".len());
  assert_eq!(server.monitor_pending_cnt(), 0);
  assert_eq!(server.monitor_pending_byte(), 0);
  assert_eq!(server.monitor_dropped_cnt(), 1);
  assert!(
    server.monitor_dropped_byte() > 4 * 512,
    "rejection must account for the escaped width"
  );
  assert_eq!(server.monitor_overflow_cnt(), 1);
  let (out, _) = run(&server, &mut writer, &["ECHO", "ok"]);
  assert_eq!(out, b"$2\r\nok\r\n");
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(text(&out).contains("ok"));
  assert_eq!(server.monitor_dropped_cnt(), 1);
}

#[test]
fn monitor_outbox_keeps_the_line_count_limit() {
  let server = server();
  server.set_monitor_outbox_max_byte(4 * 1024 * 1024);
  let mut watcher = session(17);
  let mut writer = session(18);
  assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
  for _ in 0..1026 {
    let (out, _) = run(&server, &mut writer, &["ECHO", "x"]);
    assert_eq!(out, b"$1\r\nx\r\n");
  }
  assert_eq!(server.monitor_pending_cnt(), 1024);
  assert_eq!(server.monitor_dropped_cnt(), 2);
  assert_eq!(server.monitor_overflow_cnt(), 2);
  assert!(server.monitor_pending_byte() <= 4 * 1024 * 1024);
}

#[test]
fn lowering_monitor_limit_trims_registered_outbox() {
  let server = server();
  let mut watcher = session(44);
  let mut writer = session(45);
  assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
  for i in 0..5 {
    let payload = format!("m{i}");
    let (out, _) = run(&server, &mut writer, &["ECHO", &payload]);
    assert_eq!(out, format!("$2\r\nm{i}\r\n").as_bytes());
  }
  assert_eq!(server.monitor_pending_cnt(), 5);
  assert!(server.monitor_pending_byte() > 100);
  let limit = 100;
  server.set_monitor_outbox_max_byte(limit);
  let pending = server.monitor_pending_cnt();
  assert!(pending > 0 && pending < 5, "pending {pending} not trimmed");
  assert!(server.monitor_pending_byte() <= limit);
  assert_eq!(server.monitor_dropped_cnt(), 5 - pending);
  assert_eq!(server.monitor_overflow_cnt(), 1);
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  let body = text(&out);
  assert!(body.contains("m4"));
  assert!(!body.contains("m0"));
  assert_eq!(server.monitor_pending_byte(), 0);
}

#[test]
fn mesh_inbox_byte_budget_rejects_full_and_oversize_event() {
  let inbox = PubSubInbox::with_byte_budget(4096, 1024);
  let budget = inbox.pending_byte_budget();
  assert_eq!(budget, 4096);
  assert_eq!(inbox.event_max_byte(), 1024);
  let handle = inbox.sender();
  let event_lower = 16 + 800;
  let mut accepted = 0usize;
  loop {
    match handle.push(mesh_pub(vec![accepted as u8; 800])) {
      Ok(()) => {
        accepted += 1;
        assert!(accepted < 8, "event admission did not converge");
        assert_eq!(inbox.pending_cnt(), accepted);
        assert!(inbox.pending_byte() <= budget);
      }
      Err(err) => {
        assert_eq!(err.kind(), ErrorKind::WouldBlock);
        break;
      }
    }
  }
  assert!(accepted > 0, "byte budget admitted no event");
  let reserved = inbox.pending_byte();
  assert!(reserved >= accepted * event_lower);
  assert!(reserved <= budget);
  let rejected = handle.push(mesh_pub(vec![9; 800]));
  assert_eq!(
    rejected.err().map(|err| err.kind()),
    Some(ErrorKind::WouldBlock)
  );
  assert_eq!(inbox.pending_cnt(), accepted);
  assert_eq!(inbox.pending_byte(), reserved);
  let mut total_upper = 0usize;
  let mut popped = 0usize;
  while let Some(event) = inbox.try_pop() {
    let MeshEvent::Pub(message) = event else {
      break;
    };
    // Struct and Vec headers are far below 128 bytes, so this proves the
    // retained payload stays inside the configured byte budget.
    total_upper = total_upper.saturating_add(message.channel.len() + message.payload.len() + 128);
    popped += 1;
  }
  assert_eq!(popped, accepted);
  assert!(
    total_upper <= budget,
    "pending mesh bytes {total_upper} exceed budget"
  );
  assert_eq!(inbox.pending_cnt(), 0);
  assert!(handle.push(mesh_pub(vec![1; 800])).is_ok());
  assert!(inbox.try_pop().is_some());

  let oversized = handle.push(mesh_pub(vec![2; 2000]));
  assert_eq!(
    oversized.err().map(|err| err.kind()),
    Some(ErrorKind::MessageTooLong)
  );
  assert_eq!(inbox.pending_cnt(), 0);
  assert!(handle.push(mesh_pub(vec![3; 16])).is_ok());
  assert_eq!(inbox.pending_cnt(), 1);
}

#[test]
fn mesh_inbox_repl_event_full_queue_boundary() {
  let inbox = PubSubInbox::with_byte_budget(4096, 1024);
  let handle = inbox.sender();
  let mut accepted = 0u64;
  while handle.push(mesh_repl(accepted)).is_ok() {
    assert!(inbox.pending_byte() <= 4096);
    accepted = accepted.saturating_add(1);
  }
  assert!(accepted > 0, "replication lane admitted no summary");
  assert_eq!(inbox.pending_cnt() as u64, accepted);
  let rejected = handle.push(mesh_repl(accepted));
  assert_eq!(
    rejected.err().map(|err| err.kind()),
    Some(ErrorKind::WouldBlock)
  );
  assert_eq!(inbox.pending_cnt() as u64, accepted);
  let mut resolved_li = Vec::new();
  while let Some(event) = inbox.try_pop() {
    let MeshEvent::Repl(prog) = event else {
      panic!("expected a repl event");
    };
    resolved_li.push(prog.resolved_ts);
  }
  assert_eq!(resolved_li, (0..accepted).collect::<Vec<_>>());
  assert_eq!(inbox.pending_byte(), 0);
  assert_eq!(inbox.pending_cnt(), 0);
  let oversized = MeshEvent::Repl(ReplProg {
    scope: (1, 2),
    from_core: 3,
    ack_offset_li: vec![0; 128],
    ack_ts_li: vec![0; 128],
    resolved_ts: 4,
  });
  assert_eq!(
    handle.push(oversized).err().map(|err| err.kind()),
    Some(ErrorKind::MessageTooLong)
  );
  assert_eq!(inbox.pending_cnt(), 0);
  assert!(handle.push(mesh_repl(5)).is_ok());
  assert!(inbox.try_pop().is_some());
}

#[test]
fn mesh_inbox_concurrent_producers_release_quota_to_receiver() {
  const PRODUCER_CNT: usize = 4;
  const EVENT_PER_PRODUCER: usize = 64;
  const TOTAL: usize = PRODUCER_CNT * EVENT_PER_PRODUCER;
  let inbox = PubSubInbox::with_byte_budget(4096, 1024);
  let handle = inbox.sender();
  assert!(inbox.event_max_byte() >= 256);
  thread::scope(|scope| {
    let mut producer_li = Vec::with_capacity(PRODUCER_CNT);
    for _ in 0..PRODUCER_CNT {
      let producer_handle = &handle;
      producer_li.push(scope.spawn(move || {
        for _ in 0..EVENT_PER_PRODUCER {
          loop {
            match producer_handle.push(mesh_pub(vec![b'x'; 256])) {
              Ok(()) => break,
              Err(err) if err.kind() == ErrorKind::WouldBlock => thread::yield_now(),
              Err(err) => panic!("unexpected inbox push error: {err:?}"),
            }
          }
        }
      }));
    }
    let mut popped = 0;
    while popped < TOTAL {
      if inbox.try_pop().is_some() {
        popped += 1;
      } else {
        thread::yield_now();
      }
    }
    for producer in producer_li {
      producer.join().expect("producer thread");
    }
  });
  assert_eq!(inbox.pending_cnt(), 0);
  assert_eq!(inbox.pending_byte(), 0);

  let handle = inbox.sender();
  handle
    .push(mesh_pub(vec![b'y'; 256]))
    .expect("quota is reusable");
  assert_eq!(inbox.pending_cnt(), 1);
  assert!(inbox.pending_byte() > 0);
  assert!(inbox.try_pop().is_some());
  assert_eq!(inbox.pending_cnt(), 0);
  assert_eq!(inbox.pending_byte(), 0);
}

#[test]
fn mesh_inbox_dropping_receiver_closes_sibling_handle() {
  let inbox = PubSubInbox::with_byte_budget(4096, 1024);
  let handle = inbox.sender();
  handle.push(mesh_pub(vec![b'a'; 64])).expect("initial push");
  drop(inbox);
  let err = handle
    .push(mesh_pub(vec![b'b'; 64]))
    .expect_err("receiver is closed");
  assert_eq!(err.kind(), ErrorKind::BrokenPipe);
  let oversized = handle
    .push(mesh_pub(vec![b'c'; 2048]))
    .expect_err("oversized event stays rejected");
  assert_eq!(oversized.kind(), ErrorKind::MessageTooLong);
}

#[test]
fn server_cross_core_publish_drops_new_when_peer_full_and_continues() {
  let core_a = server();
  let core_b = server();
  core_a.link_mesh(&core_b);
  let mut sub = session(19);
  let mut publisher = session(20);
  run(&core_b, &mut sub, &["SUBSCRIBE", "news"]);
  let fill_payload = marked_payload("fill", 4 * 1024 * 1024 - 1024);
  for _ in 0..12 {
    if core_a.pubsub_mesh_full_cnt() > 0 {
      break;
    }
    let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), fill_payload.clone()];
    let (out, _) = run_owned(&core_a, &mut publisher, &owned).expect("fill publish");
    assert_eq!(out, b":0\r\n");
  }
  assert!(core_a.pubsub_mesh_full_cnt() >= 1);
  assert_eq!(
    core_a.pubsub_mesh_reject_cnt(),
    core_a.pubsub_mesh_full_cnt()
  );
  assert_eq!(core_a.pubsub_mesh_oversize_cnt(), 0);
  assert_eq!(core_a.pubsub_mesh_closed_cnt(), 0);
  assert_eq!(core_a.pubsub_mesh_wake_fail_cnt(), 0);
  let (out, _) = run(&core_b, &mut sub, &["PING"]);
  assert!(text(&out).contains("message"));
  let (out, _) = run(&core_a, &mut publisher, &["PUBLISH", "news", "again"]);
  assert_eq!(out, b":0\r\n");
  let (out, _) = run(&core_b, &mut sub, &["PING"]);
  assert!(text(&out).contains("again"));

  let full_before_refill = core_a.pubsub_mesh_full_cnt();
  for _ in 0..12 {
    if core_a.pubsub_mesh_full_cnt() > full_before_refill {
      break;
    }
    let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), fill_payload.clone()];
    let (out, _) = run_owned(&core_a, &mut publisher, &owned).expect("refill publish");
    assert_eq!(out, b":0\r\n");
  }
  let core_c = server();
  let mut sub_c = session(21);
  run(&core_c, &mut sub_c, &["SUBSCRIBE", "news"]);
  core_a.link_mesh(&core_c);
  let full_before = core_a.pubsub_mesh_full_cnt();
  let fallback_payload = marked_payload("fallback", 4 * 1024 * 1024 - 1024);
  let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), fallback_payload];
  let (out, _) = run_owned(&core_a, &mut publisher, &owned).expect("fallback publish");
  assert_eq!(out, b":0\r\n");
  assert!(core_a.pubsub_mesh_full_cnt() > full_before);
  let (out, _) = run(&core_c, &mut sub_c, &["PING"]);
  assert!(text(&out).contains("fallback"));
  let (out, _) = run(&core_b, &mut sub, &["PING"]);
  assert!(text(&out).contains("fill"));
  let (out, _) = run(&core_a, &mut publisher, &["PUBLISH", "news", "recover"]);
  assert_eq!(out, b":0\r\n");
  let (out, _) = run(&core_b, &mut sub, &["PING"]);
  assert!(text(&out).contains("recover"));
}

#[test]
fn one_mib_pubsub_payload_stays_bounded_and_recovers() {
  let server = server();
  let limit = 3 * 1024 * 1024;
  server.set_pubsub_outbox_max_byte(limit);
  let mut sub = session(22);
  let mut publisher = session(23);
  run(&server, &mut sub, &["SUBSCRIBE", "bulk"]);
  for i in 0..6 {
    let payload = marked_payload(&format!("B{i:03}"), 1024 * 1024);
    let owned = vec![b"PUBLISH".to_vec(), b"bulk".to_vec(), payload];
    let (out, _) = run_owned(&server, &mut publisher, &owned).expect("publish");
    assert_eq!(out, b":1\r\n");
    assert!(server.pubsub_pending_byte() <= limit);
  }
  assert!(server.pubsub_dropped_cnt() > 0);
  assert!(server.pubsub_overflow_cnt() > 0);
  let pending_cnt = server.pubsub_pending_cnt();
  assert!(pending_cnt > 0 && pending_cnt < 6);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(out.len() <= limit + 1024, "drained bytes exceed budget");
  let body = text(&out);
  assert!(body.contains("B005"), "newest payload missing");
  assert!(!body.contains("B000"), "oldest payload survived");
  assert_eq!(server.pubsub_pending_byte(), 0);
  let dropped = server.pubsub_dropped_cnt();
  let overflow = server.pubsub_overflow_cnt();
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "bulk", "after"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(text(&out).contains("after"));
  assert_eq!(server.pubsub_dropped_cnt(), dropped);
  assert_eq!(server.pubsub_overflow_cnt(), overflow);
}

#[test]
fn pubsub_drop_counters_survive_disconnect_and_unsubscribe() {
  let server = server();
  let limit = 256;
  server.set_pubsub_outbox_max_byte(limit);
  let mut publisher = session(24);
  let mut first = session(25);
  run(&server, &mut first, &["SUBSCRIBE", "news"]);
  for i in 0..6 {
    let payload = format!("Q{i:03}{}", "q".repeat(180));
    let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), payload.into_bytes()];
    run_owned(&server, &mut publisher, &owned).expect("publish");
    assert!(server.pubsub_pending_byte() <= limit);
  }
  let dropped = server.pubsub_dropped_cnt();
  let overflow = server.pubsub_overflow_cnt();
  let dropped_byte = server.pubsub_dropped_byte();
  assert!(dropped > 0);
  assert!(overflow > 0);
  assert!(dropped_byte > 0);
  drop(first);
  assert_eq!(server.pubsub_pending_byte(), 0);
  assert_eq!(server.pubsub_pending_cnt(), 0);
  assert_eq!(server.pubsub_dropped_cnt(), dropped);
  assert_eq!(server.pubsub_dropped_byte(), dropped_byte);
  assert_eq!(server.pubsub_overflow_cnt(), overflow);

  let mut second = session(26);
  run(&server, &mut second, &["SUBSCRIBE", "news"]);
  for i in 0..4 {
    let payload = format!("R{i:03}{}", "r".repeat(180));
    let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), payload.into_bytes()];
    run_owned(&server, &mut publisher, &owned).expect("publish");
  }
  let dropped_after = server.pubsub_dropped_cnt();
  assert!(dropped_after > dropped);
  let (out, _) = run(&server, &mut second, &["UNSUBSCRIBE", "news"]);
  assert!(text(&out).contains("unsubscribe"));
  assert_eq!(server.pubsub_pending_byte(), 0);
  assert_eq!(server.pubsub_dropped_cnt(), dropped_after);

  let mut third = session(27);
  run(&server, &mut third, &["SUBSCRIBE", "news"]);
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "after"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut third, &["PING"]);
  assert!(text(&out).contains("after"));
}

#[test]
fn cancelled_blocking_command_preserves_pubsub_budget() {
  let server = server_from(auth(&[]));
  let limit = 512;
  server.set_pubsub_outbox_max_byte(limit);
  let mut sub = session(28);
  let mut publisher = session(29);
  let mut blocker = session(38);
  assert_eq!(
    run(&server, &mut sub, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut publisher, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut blocker, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  for i in 0..5 {
    let payload = format!("C{i:03}{}", "c".repeat(180));
    let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), payload.into_bytes()];
    run_owned(&server, &mut publisher, &owned).expect("publish");
    assert!(server.pubsub_pending_byte() <= limit);
  }
  let pending = server.pubsub_pending_byte();
  let dropped = server.pubsub_dropped_cnt();
  assert!(dropped > 0);
  let source = AbortSource::new();
  let token = source.token();
  let mut out = LocalBufMut::new();
  let owned = vec![b"BLPOP".to_vec(), b"never".to_vec(), b"0".to_vec()];
  let (result, ()) = block_on(join(
    server.execute(&mut blocker, &owned, &mut out, &token),
    async {
      source.abort();
    },
  ));
  assert!(
    result.is_err(),
    "aborted blocking command must fail: {}",
    text(out.as_slice())
  );
  assert_eq!(server.pubsub_pending_byte(), pending);
  assert_eq!(server.pubsub_dropped_cnt(), dropped);
  assert!(server.pubsub_pending_byte() <= limit);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(text(&out).contains("C004"));
  assert_eq!(server.pubsub_pending_byte(), 0);
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "ok"]);
  assert_eq!(out, b":1\r\n");
  assert!(server.pubsub_pending_byte() <= limit);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(text(&out).contains("ok"));
}

#[test]
fn monitor_one_mib_stream_stays_bounded() {
  let server = server();
  let limit = 3 * 1024 * 1024;
  server.set_monitor_outbox_max_byte(limit);
  let mut watcher = session(30);
  let mut writer = session(31);
  assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
  for i in 0..6 {
    let payload = marked_payload(&format!("M{i:03}"), 1024 * 1024);
    let owned = vec![b"ECHO".to_vec(), payload];
    let (out, _) = run_owned(&server, &mut writer, &owned).expect("echo");
    assert!(out.len() > 1024 * 1024);
    assert!(server.monitor_pending_byte() <= limit);
  }
  assert!(server.monitor_dropped_cnt() > 0);
  assert!(server.monitor_overflow_cnt() > 0);
  let pending_cnt = server.monitor_pending_cnt();
  assert!(pending_cnt > 0 && pending_cnt < 6);
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(
    out.len() <= limit + 1024,
    "drained monitor bytes exceed budget"
  );
  let body = text(&out);
  assert!(body.contains("M005"), "newest monitor line missing");
  assert!(!body.contains("M000"), "oldest monitor line survived");
  assert_eq!(server.monitor_pending_byte(), 0);
  assert_eq!(server.monitor_pending_cnt(), 0);
  let (out, _) = run(&server, &mut writer, &["ECHO", "after"]);
  assert_eq!(out, b"$5\r\nafter\r\n");
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(text(&out).contains("after"));
}

#[test]
fn monitor_cancelled_blocking_command_stays_bounded() {
  let server = server_from(auth(&[]));
  let limit = 4096;
  server.set_monitor_outbox_max_byte(limit);
  let mut watcher = session(39);
  let mut writer = session(40);
  assert_eq!(
    run(&server, &mut watcher, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut writer, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
  for i in 0..4 {
    let payload = format!("E{i:03}{}", "e".repeat(990));
    let owned = vec![b"ECHO".to_vec(), payload.into_bytes()];
    run_owned(&server, &mut writer, &owned).expect("echo");
    assert!(server.monitor_pending_byte() <= limit);
  }
  let dropped_before = server.monitor_dropped_cnt();
  assert!(dropped_before > 0);
  let source = AbortSource::new();
  let token = source.token();
  let mut out = LocalBufMut::new();
  let owned = vec![b"BLPOP".to_vec(), b"never".to_vec(), b"0".to_vec()];
  let (result, ()) = block_on(join(
    server.execute(&mut writer, &owned, &mut out, &token),
    async {
      source.abort();
    },
  ));
  assert!(
    result.is_err(),
    "aborted monitor command must fail: {}",
    text(out.as_slice())
  );
  assert!(server.monitor_pending_byte() <= limit);
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(out.len() <= limit + 1024);
  let body = text(&out);
  assert!(body.contains("BLPOP"), "cancelled command line missing");
  assert!(body.contains("E003"));
  assert!(!body.contains("E000"));
  assert_eq!(server.monitor_pending_byte(), 0);
  let (out, _) = run(&server, &mut writer, &["ECHO", "after"]);
  assert_eq!(out, b"$5\r\nafter\r\n");
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(text(&out).contains("after"));
}

#[test]
fn monitor_drop_counters_survive_watcher_disconnect() {
  let server = server();
  let limit = 512;
  server.set_monitor_outbox_max_byte(limit);
  let mut writer = session(32);
  let dropped_before;
  {
    let mut watcher = session(33);
    assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
    for i in 0..6 {
      let payload = format!("D{i:03}{}", "w".repeat(400));
      let owned = vec![b"ECHO".to_vec(), payload.into_bytes()];
      run_owned(&server, &mut writer, &owned).expect("echo");
      assert!(server.monitor_pending_byte() <= limit);
    }
    dropped_before = server.monitor_dropped_cnt();
    assert!(dropped_before > 0);
    assert!(server.monitor_pending_cnt() > 0);
  }
  assert_eq!(server.monitor_pending_cnt(), 0);
  assert_eq!(server.monitor_pending_byte(), 0);
  assert_eq!(server.monitor_dropped_cnt(), dropped_before);
  assert!(server.monitor_overflow_cnt() > 0);
  assert!(server.monitor_dropped_byte() > 0);
  let mut watcher = session(34);
  assert_eq!(run(&server, &mut watcher, &["MONITOR"]).0, b"+OK\r\n");
  let (out, _) = run(&server, &mut writer, &["ECHO", "ok"]);
  assert_eq!(out, b"$2\r\nok\r\n");
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(text(&out).contains("ok"));
}

#[test]
fn mesh_inbox_pending_byte_counts_backlog_within_budget() {
  let inbox = PubSubInbox::with_byte_budget(4096, 1024);
  let handle = inbox.sender();
  for i in 0..3u8 {
    assert!(handle.push(mesh_pub(vec![i; 800])).is_ok());
    assert!(inbox.pending_byte() <= 4096);
  }
  let reserved = inbox.pending_byte();
  assert!(reserved > 0);
  assert_eq!(inbox.pending_cnt(), 3);
  let rejected = handle.push(mesh_pub(vec![9; 800]));
  assert_eq!(
    rejected.err().map(|err| err.kind()),
    Some(ErrorKind::WouldBlock)
  );
  assert_eq!(inbox.pending_byte(), reserved);
  assert!(inbox.has_pending());
  assert_eq!(inbox.pending_cnt(), 3);
  assert!(inbox.pending_byte() <= reserved);
  assert!(inbox.pending_byte() > 2 * 800);
  assert!(handle.push(mesh_pub(vec![7; 400])).is_ok());
  assert_eq!(inbox.pending_cnt(), 4);
  assert!(inbox.pending_byte() <= 4096);
  let rejected = handle.push(mesh_pub(vec![9; 800]));
  assert_eq!(
    rejected.err().map(|err| err.kind()),
    Some(ErrorKind::WouldBlock)
  );
  let reserved_with_backlog = inbox.pending_byte();
  let Some(event) = inbox.try_pop() else {
    panic!("queued event missing");
  };
  let MeshEvent::Pub(message) = event else {
    panic!("expected a pub event");
  };
  assert_eq!(message.payload[0], 0);
  assert_eq!(message.payload.len(), 800);
  assert!(inbox.pending_byte() < reserved_with_backlog);
  while inbox.try_pop().is_some() {}
  assert_eq!(inbox.pending_byte(), 0);
  assert_eq!(inbox.pending_cnt(), 0);
  assert!(handle.push(mesh_pub(vec![1; 16])).is_ok());
  assert!(inbox.pending_byte() > 0);
  assert!(inbox.try_pop().is_some());
  assert_eq!(inbox.pending_byte(), 0);
}

#[test]
fn mesh_inbox_many_small_messages_fit_actual_byte_budget() {
  let inbox = PubSubInbox::with_byte_budget(4096, 1024);
  assert_eq!(inbox.pending_byte_budget(), 4096);
  assert_eq!(inbox.event_max_byte(), 1024);
  let handle = inbox.sender();
  let mut accepted = 0usize;
  while handle.push(mesh_pub(vec![b'm'; 100])).is_ok() {
    accepted = accepted.saturating_add(1);
    assert!(inbox.pending_byte() <= 4096);
    assert!(accepted < 64, "small-message admission did not converge");
  }
  assert!(
    accepted >= 8,
    "small messages rejected before their bytes fit: {accepted}"
  );
  assert!(inbox.pending_byte() <= 4096);
  assert_eq!(inbox.pending_cnt(), accepted);
  while inbox.try_pop().is_some() {}
  assert_eq!(inbox.pending_byte(), 0);
  assert_eq!(inbox.pending_cnt(), 0);

  let default_inbox = PubSubInbox::new();
  let budget = default_inbox.pending_byte_budget();
  assert_eq!(budget, 32 * 1024 * 1024);
  assert_eq!(default_inbox.event_max_byte(), 4 * 1024 * 1024);
  let handle = default_inbox.sender();
  let small_cnt = 4096usize;
  for i in 0..small_cnt {
    let mut payload = vec![b's'; 64];
    payload[0] = (i & 0xff) as u8;
    let event = MeshEvent::Pub(MeshPub {
      org_id: OrgId::new(1),
      is_shard: false,
      channel: b"news".to_vec(),
      payload,
    });
    assert!(
      handle.push(event).is_ok(),
      "small message {i} rejected inside the byte budget"
    );
  }
  assert_eq!(default_inbox.pending_cnt(), small_cnt);
  let reserved = default_inbox.pending_byte();
  assert!(reserved > small_cnt * 64);
  assert!(reserved < budget);
  let mut popped = 0usize;
  while default_inbox.try_pop().is_some() {
    popped = popped.saturating_add(1);
  }
  assert_eq!(popped, small_cnt);
  assert_eq!(default_inbox.pending_byte(), 0);
  assert_eq!(default_inbox.pending_cnt(), 0);

  let oversize = handle.push(mesh_pub(vec![b'x'; 4 * 1024 * 1024]));
  assert_eq!(
    oversize.err().map(|err| err.kind()),
    Some(ErrorKind::MessageTooLong)
  );
  let inside = mesh_pub(vec![b'x'; 4 * 1024 * 1024 - 1024]);
  assert!(handle.push(inside).is_ok());
  assert!(default_inbox.try_pop().is_some());
}

#[test]
fn peer_repl_removal_survives_full_pub_lane_and_wait_drops_disconnected_replica() {
  let core_a = server_from(auth(&[])).with_core_id(0);
  let core_b = server_from(auth(&[])).with_core_id(1);
  core_a.link_mesh(&core_b);

  let mut replica_b = session(60);
  assert_eq!(
    run(&core_b, &mut replica_b, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(
      &core_b,
      &mut replica_b,
      &["REPLCONF", "listening-port", "6380"]
    )
    .0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&core_b, &mut replica_b, &["REPLCONF", "capa", "eof"]).0,
    b"+OK\r\n"
  );
  let (out, control) = run(&core_b, &mut replica_b, &["PSYNC", "?", "-1"]);
  assert_eq!(control, SessionControl::Replica);
  assert!(out.is_empty(), "PSYNC reply is deferred, got {out:?}");

  let mut waiter_a = session(61);
  assert_eq!(
    run(&core_a, &mut waiter_a, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  let (out, _) = run(&core_a, &mut waiter_a, &["WAIT", "1", "20"]);
  assert_eq!(out, b":1\r\n", "attached replica must count across cores");

  let mut publisher_b = session(62);
  assert_eq!(
    run(&core_b, &mut publisher_b, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  let fill_payload = marked_payload("fill", 4 * 1024 * 1024 - 1024);
  for _ in 0..12 {
    if core_b.pubsub_mesh_full_cnt() > 0 {
      break;
    }
    let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), fill_payload.clone()];
    let (out, _) = run_owned(&core_b, &mut publisher_b, &owned).expect("fill publish");
    assert_eq!(out, b":0\r\n");
  }
  assert!(
    core_b.pubsub_mesh_full_cnt() > 0,
    "core A pub lane did not fill"
  );
  assert_eq!(
    core_b.pubsub_mesh_reject_cnt(),
    core_b.pubsub_mesh_full_cnt()
  );
  assert_eq!(core_b.pubsub_mesh_oversize_cnt(), 0);

  let removal = MeshEvent::Repl(ReplProg {
    scope: (7, 0),
    from_core: 1,
    ack_offset_li: Vec::new(),
    ack_ts_li: Vec::new(),
    resolved_ts: 0,
  });
  core_a
    .mesh_sender()
    .push(removal)
    .expect("removal summary must fit the reserved control lane");
  assert_eq!(
    core_b.pubsub_mesh_full_cnt(),
    core_b.pubsub_mesh_reject_cnt()
  );

  let (out, _) = run(&core_a, &mut waiter_a, &["WAIT", "1", "5"]);
  assert_eq!(
    out,
    b":0\r\n",
    "disconnected replica still counted by WAIT: {}",
    text(&out)
  );

  let rejects_before = core_b.pubsub_mesh_reject_cnt();
  let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), b"after".to_vec()];
  let (out, _) = run_owned(&core_b, &mut publisher_b, &owned).expect("publish after drain");
  assert_eq!(out, b":0\r\n");
  assert_eq!(
    core_b.pubsub_mesh_reject_cnt(),
    rejects_before,
    "pub delivery must recover after draining the filled lane"
  );
}

#[test]
fn pubsub_publish_without_mesh_peers_delivers_large_payload_locally() {
  let solo = server();
  let mut sub = session(63);
  let mut publisher = session(64);
  run(&solo, &mut sub, &["SUBSCRIBE", "bulk"]);
  let payload = marked_payload("solo", 4 * 1024 * 1024 - 1024);
  let owned = vec![b"PUBLISH".to_vec(), b"bulk".to_vec(), payload];
  let (out, _) = run_owned(&solo, &mut publisher, &owned).expect("solo publish");
  assert_eq!(out, b":1\r\n");
  assert_eq!(solo.pubsub_mesh_reject_cnt(), 0);
  assert_eq!(solo.pubsub_mesh_full_cnt(), 0);
  assert_eq!(solo.pubsub_mesh_oversize_cnt(), 0);
  let (out, _) = run(&solo, &mut sub, &["PING"]);
  assert!(text(&out).contains("solo"));
  assert!(out.len() >= 4 * 1024 * 1024 - 1024);
}

#[test]
fn server_cross_core_oversize_and_closed_peer_are_nonfatal() {
  let core_a = server();
  let core_b = server();
  core_a.link_mesh(&core_b);
  let mut local_sub = session(35);
  let mut remote_sub = session(36);
  let mut publisher = session(37);
  run(&core_a, &mut local_sub, &["SUBSCRIBE", "news"]);
  run(&core_b, &mut remote_sub, &["SUBSCRIBE", "news"]);
  let payload = vec![b'z'; 9 * 1024 * 1024];
  let owned = vec![b"PUBLISH".to_vec(), b"news".to_vec(), payload];
  let (out, _) = run_owned(&core_a, &mut publisher, &owned).expect("oversize publish");
  assert_eq!(out, b":1\r\n");
  assert_eq!(core_a.pubsub_mesh_oversize_cnt(), 1);
  assert_eq!(core_a.pubsub_mesh_full_cnt(), 0);
  assert_eq!(core_a.pubsub_mesh_reject_cnt(), 1);
  let (out, _) = run(&core_a, &mut local_sub, &["PING"]);
  assert!(out.len() > 9 * 1024 * 1024);
  assert!(out.starts_with(b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n"));
  let (out, _) = run(&core_b, &mut remote_sub, &["PING"]);
  assert_eq!(out, b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");
  let (out, _) = run(&core_a, &mut publisher, &["PUBLISH", "news", "ok"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&core_b, &mut remote_sub, &["PING"]);
  assert!(text(&out).contains("ok"));

  let closed_core = server();
  let closed_inbox = PubSubInbox::new();
  let closed_handle = closed_inbox.sender();
  drop(closed_inbox);
  closed_core.add_remote_peer(closed_handle);
  let (out, _) = run(&closed_core, &mut publisher, &["PUBLISH", "news", "gone"]);
  assert_eq!(out, b":0\r\n");
  assert_eq!(closed_core.pubsub_mesh_closed_cnt(), 1);
  assert_eq!(closed_core.pubsub_mesh_reject_cnt(), 1);
}
