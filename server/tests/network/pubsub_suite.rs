//! Pub/sub fan-out, push framing, channel ACLs and cross-core delivery.

use core::{
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{OrgId, Tso};
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{SessionControl, ValkeySession};
use hio_buf::LocalBufMut;

use crate::support::{
  command::{run, text},
  snapshot::{auth, auth_two_org, server, server_from},
};

fn session(id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, id, [1; 16], 0)
}

fn key_event(key: &[u8]) -> WatchEvent {
  WatchEvent {
    payload: WatchPayload::Key(key.to_vec()),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::Generic,
  }
}

#[test]
fn resp2_subscribe_publish_delivers_a_push() {
  let server = server();
  let mut sub = session(1);
  let mut publisher = session(2);
  let (out, _) = run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  assert_eq!(out, b"*3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert_eq!(
    out,
    b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n*2\r\n$4\r\npong\r\n$0\r\n\r\n"
  );
  assert!(!sub.is_clean_idle());
  run(&server, &mut sub, &["UNSUBSCRIBE", "news"]);
  assert!(sub.is_clean_idle());
}

#[test]
fn resp3_uses_push_frames() {
  let server = server();
  let mut sub = session(3);
  let mut publisher = session(4);
  run(&server, &mut sub, &["HELLO", "3"]);
  let (out, _) = run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  assert_eq!(out, b">3\r\n$9\r\nsubscribe\r\n$4\r\nnews\r\n:1\r\n");
  run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(out.starts_with(b">3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n"));
}

#[test]
fn pattern_and_shard_messages_use_their_own_frames() {
  let server = server();
  let mut sub = session(5);
  let mut publisher = session(6);
  let (out, _) = run(&server, &mut sub, &["PSUBSCRIBE", "n*"]);
  assert!(text(&out).contains("psubscribe"));
  run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("pmessage"));
  assert!(body.contains("n*"));
  let (out, _) = run(&server, &mut sub, &["SSUBSCRIBE", "sh"]);
  assert!(text(&out).contains("ssubscribe"));
  let (out, _) = run(&server, &mut publisher, &["SPUBLISH", "sh", "shard"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert!(text(&out).contains("smessage"));
}

#[test]
fn pubsub_introspection_reports_local_state() {
  let server = server();
  let mut sub = session(7);
  let mut probe = session(8);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  run(&server, &mut sub, &["PSUBSCRIBE", "n*"]);
  run(&server, &mut sub, &["SSUBSCRIBE", "shard"]);
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "CHANNELS"]);
  assert_eq!(out, b"*1\r\n$4\r\nnews\r\n");
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "NUMSUB", "news", "none"]);
  assert_eq!(out, b"*4\r\n$4\r\nnews\r\n:1\r\n$4\r\nnone\r\n:0\r\n");
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "NUMPAT"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "SHARDCHANNELS"]);
  assert_eq!(out, b"*1\r\n$5\r\nshard\r\n");
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "SHARDNUMSUB", "shard"]);
  assert_eq!(out, b"*2\r\n$5\r\nshard\r\n:1\r\n");
}

#[test]
fn channel_acl_blocks_subscribe_and_publish() {
  let server = server_from(auth(&["&allowed:*"]));
  let mut sub = session(9);
  let (out, _) = run(&server, &mut sub, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut sub, &["SUBSCRIBE", "allowed:1"]);
  assert!(text(&out).starts_with("*3\r\n$9\r\nsubscribe"));
  let (out, _) = run(&server, &mut sub, &["SUBSCRIBE", "denied:1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let mut publisher = session(19);
  run(&server, &mut publisher, &["AUTH", "alice@acme", "secret"]);
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "denied:1", "x"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn disconnect_deregisters_every_subscription() {
  let server = server();
  let mut probe = session(10);
  {
    let mut sub = session(11);
    run(&server, &mut sub, &["SUBSCRIBE", "gone"]);
  }
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "CHANNELS"]);
  assert_eq!(out, b"*0\r\n");
}

#[test]
fn linked_cores_exchange_published_messages() {
  let core_a = server();
  let core_b = server();
  core_a.link_mesh(&core_b);
  let mut sub = session(12);
  let mut publisher = session(13);
  run(&core_b, &mut sub, &["SUBSCRIBE", "news"]);
  run(&core_a, &mut publisher, &["PUBLISH", "news", "remote"]);
  let (out, _) = run(&core_b, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("message"));
  assert!(body.contains("remote"));
}

#[test]
fn cdc_event_fans_out_on_the_shard_channel() {
  let server = server();
  let mut sub = session(14);
  run(&server, &mut sub, &["SSUBSCRIBE", "invalidated"]);
  assert_eq!(
    server
      .on_watch_event(OrgId::new(0), &key_event(b"invalidated"))
      .expect("watch event"),
    1
  );
  let (out, _) = run(&server, &mut sub, &["PING"]);
  let body = text(&out);
  assert!(body.contains("smessage"));
  assert!(body.contains("invalidated"));
}

#[test]
fn resp2_subscribed_mode_filters_regular_commands() {
  let server = server();
  let mut sub = session(15);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  let (out, _) = run(&server, &mut sub, &["GET", "k"]);
  let body = text(&out);
  assert!(body.starts_with("-ERR"));
  assert!(body.contains("only (P|S)SUBSCRIBE"));
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert_eq!(out, b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");
}

#[test]
fn resp3_unsubscribe_without_subscriptions_emits_null() {
  let server = server();
  let mut sub = session(17);
  run(&server, &mut sub, &["HELLO", "3"]);
  let (out, _) = run(&server, &mut sub, &["UNSUBSCRIBE"]);
  assert_eq!(out, b">3\r\n$11\r\nunsubscribe\r\n_\r\n:0\r\n");
}

#[test]
fn shard_ack_counts_only_shard_subscriptions() {
  let server = server();
  let mut sub = session(18);
  run(&server, &mut sub, &["SUBSCRIBE", "a"]);
  let (out, _) = run(&server, &mut sub, &["SSUBSCRIBE", "b"]);
  assert_eq!(out, b"*3\r\n$10\r\nssubscribe\r\n$1\r\nb\r\n:1\r\n");
}

#[test]
fn channels_and_patterns_never_cross_a_org_boundary() {
  let server = server_from(auth_two_org());
  let mut sub_a = session(40);
  let mut sub_b = session(41);
  assert_eq!(
    run(&server, &mut sub_a, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut sub_b, &["AUTH", "bob@globex", "secret"]).0,
    b"+OK\r\n"
  );
  run(&server, &mut sub_a, &["SUBSCRIBE", "news"]);
  run(&server, &mut sub_b, &["SUBSCRIBE", "news"]);
  run(&server, &mut sub_b, &["PSUBSCRIBE", "*"]);

  let mut publisher = session(42);
  run(&server, &mut publisher, &["AUTH", "alice@acme", "secret"]);
  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "secret"]);
  assert_eq!(out, b":1\r\n");

  let (out, _) = run(&server, &mut sub_a, &["PING"]);
  let body = text(&out);
  assert!(body.contains("message"));
  assert!(body.contains("secret"));
  let (out, _) = run(&server, &mut sub_b, &["PING"]);
  assert_eq!(out, b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");

  let mut probe_a = session(54);
  let mut probe_b = session(55);
  run(&server, &mut probe_a, &["AUTH", "alice@acme", "secret"]);
  run(&server, &mut probe_b, &["AUTH", "bob@globex", "secret"]);
  let (out, _) = run(&server, &mut probe_a, &["PUBSUB", "NUMPAT"]);
  assert_eq!(out, b":0\r\n");
  let (out, _) = run(&server, &mut probe_b, &["PUBSUB", "NUMPAT"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut probe_a, &["PUBSUB", "CHANNELS"]);
  assert_eq!(out, b"*1\r\n$4\r\nnews\r\n");
  let (out, _) = run(&server, &mut probe_b, &["PUBSUB", "NUMSUB", "news"]);
  assert_eq!(out, b"*2\r\n$4\r\nnews\r\n:1\r\n");
}

#[test]
fn shard_channels_and_cdc_events_stay_inside_one_org() {
  let server = server_from(auth_two_org());
  let mut sub_a = session(43);
  let mut sub_b = session(44);
  run(&server, &mut sub_a, &["AUTH", "alice@acme", "secret"]);
  run(&server, &mut sub_b, &["AUTH", "bob@globex", "secret"]);
  run(&server, &mut sub_a, &["SSUBSCRIBE", "left"]);
  run(&server, &mut sub_b, &["SSUBSCRIBE", "right"]);

  let mut probe_a = session(56);
  let mut probe_b = session(57);
  run(&server, &mut probe_a, &["AUTH", "alice@acme", "secret"]);
  run(&server, &mut probe_b, &["AUTH", "bob@globex", "secret"]);
  let (out, _) = run(&server, &mut probe_a, &["PUBSUB", "SHARDCHANNELS"]);
  assert_eq!(out, b"*1\r\n$4\r\nleft\r\n");
  let (out, _) = run(&server, &mut probe_b, &["PUBSUB", "SHARDCHANNELS"]);
  assert_eq!(out, b"*1\r\n$5\r\nright\r\n");
  let (out, _) = run(&server, &mut probe_b, &["PUBSUB", "SHARDNUMSUB", "left"]);
  assert_eq!(out, b"*2\r\n$4\r\nleft\r\n:0\r\n");

  assert_eq!(
    server
      .on_watch_event(OrgId::new(8), &key_event(b"left"))
      .expect("watch event"),
    0
  );
  let (out, _) = run(&server, &mut sub_a, &["PING"]);
  assert_eq!(out, b"*2\r\n$4\r\npong\r\n$0\r\n\r\n");
}

#[test]
fn reauthentication_drops_subscriptions_of_the_previous_org() {
  let server = server_from(auth_two_org());
  let mut sub = session(45);
  run(&server, &mut sub, &["HELLO", "3"]);
  run(&server, &mut sub, &["AUTH", "alice@acme", "secret"]);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  assert!(sub.subscribed);
  assert_eq!(
    run(&server, &mut sub, &["AUTH", "bob@globex", "secret"]).0,
    b"+OK\r\n"
  );
  assert!(!sub.subscribed);
  let (out, _) = run(&server, &mut sub, &["PUBSUB", "CHANNELS"]);
  assert_eq!(out, b"*0\r\n");

  let mut probe = session(46);
  run(&server, &mut probe, &["AUTH", "alice@acme", "secret"]);
  let (out, _) = run(&server, &mut probe, &["PUBSUB", "CHANNELS"]);
  assert_eq!(out, b"*0\r\n");
}

#[test]
fn idle_subscriber_is_woken_without_a_follow_up_command() {
  let server = server();
  let mut sub = session(47);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  let mut publisher = session(48);

  let mut idle = pin!(async {
    server.await_push(&sub).await;
    let mut out = LocalBufMut::new();
    server.take_push(&mut sub, &mut out).expect("drain push");
    out.as_slice().to_vec()
  });
  let mut cx = Context::from_waker(Waker::noop());
  assert!(idle.as_mut().poll(&mut cx).is_pending());

  let (out, _) = run(&server, &mut publisher, &["PUBLISH", "news", "hi"]);
  assert_eq!(out, b":1\r\n");
  let Poll::Ready(frame) = idle.as_mut().poll(&mut cx) else {
    panic!("the idle subscriber was not woken by the publish");
  };
  assert_eq!(frame, b"*3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n");
}

#[test]
fn resp3_ping_while_subscribed_is_a_regular_reply() {
  let server = server();
  let mut sub = session(49);
  run(&server, &mut sub, &["HELLO", "3"]);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  let (out, _) = run(&server, &mut sub, &["PING"]);
  assert_eq!(out, b"+PONG\r\n");
  let (out, _) = run(&server, &mut sub, &["PING", "hi"]);
  assert_eq!(out, b"$2\r\nhi\r\n");
}

#[test]
fn zero_arg_unsubscribe_counts_down_per_ack() {
  let server = server();
  let mut sub = session(50);
  run(&server, &mut sub, &["SUBSCRIBE", "a", "b", "c"]);
  let (out, _) = run(&server, &mut sub, &["UNSUBSCRIBE"]);
  assert_eq!(
    out,
    b"*3\r\n$11\r\nunsubscribe\r\n$1\r\na\r\n:2\r\n\
      *3\r\n$11\r\nunsubscribe\r\n$1\r\nb\r\n:1\r\n\
      *3\r\n$11\r\nunsubscribe\r\n$1\r\nc\r\n:0\r\n"
  );
}

#[test]
fn exec_flushes_a_queued_publish_to_the_subscribed_session() {
  let server = server();
  let mut sub = session(52);
  run(&server, &mut sub, &["HELLO", "3"]);
  run(&server, &mut sub, &["SUBSCRIBE", "news"]);
  run(&server, &mut sub, &["MULTI"]);
  assert_eq!(
    run(&server, &mut sub, &["PUBLISH", "news", "hi"]).0,
    b"+QUEUED\r\n"
  );
  let (out, _) = run(&server, &mut sub, &["EXEC"]);
  assert_eq!(
    out,
    b"*1\r\n:1\r\n>3\r\n$7\r\nmessage\r\n$4\r\nnews\r\n$2\r\nhi\r\n"
  );
}

#[test]
fn subscribe_arity_error_uses_the_invoked_name() {
  let server = server();
  let mut sub = session(53);
  let (out, _) = run(&server, &mut sub, &["SSUBSCRIBE"]);
  assert_eq!(
    out,
    b"-ERR wrong number of arguments for 'SSUBSCRIBE' command\r\n"
  );
}

#[test]
fn unknown_pubsub_subcommand_sanitizes_control_bytes() {
  let server = server();
  let mut probe = session(51);
  let (out, control) = run(&server, &mut probe, &["PUBSUB", "BAD\r\nINJECT"]);
  assert_eq!(
    out,
    b"-ERR Unknown PUBSUB subcommand or wrong number of arguments for 'BAD??INJECT'\r\n"
  );
  assert_eq!(control, SessionControl::Continue);
}
