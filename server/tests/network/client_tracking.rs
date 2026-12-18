//! Client-side caching tracking: TRACKING/TRACKINGINFO/CACHING, invalidation
//! push framing, redirection, isolation and bounded eviction.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{DatabaseId, TimeoutBudget, Tso};
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_org::{DbRequest, TiKvOrgStore};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  ValkeyIdle, ValkeyProvision, ValkeySession,
  meta_codec::{client_core_id, client_node_id, make_client_id},
};
use anydb_valkey_store::{PhysDb, meta_key};

use crate::support::{
  cluster,
  command::{default_session, run_str, session_with_version, text},
  snapshot::{
    MockAuthPlane, MockServer, auth_default_nopass, auth_two_org, cluster_auth_nopass,
    data_backend, mock_server, server_data, server_from,
  },
};

const INVALIDATE_HEAD: &[u8] = b">2\r\n$10\r\ninvalidate\r\n";

async fn run(
  server: &MockServer,
  session: &mut anydb_valkey_server::ValkeySession,
  arg_li: &[&str],
) -> Vec<u8> {
  let (out, _) = run_str(server, session, arg_li).await;
  out
}

#[hio::test]
async fn trackinginfo_reports_defaults_and_enabled_flags() {
  let server = mock_server();
  let mut session = session_with_version(&server, RespVersion::Resp3, 1).await;
  let out = run(&server, &mut session, &["CLIENT", "TRACKINGINFO"]).await;
  let body = text(&out);
  assert!(body.starts_with("%3\r\n"), "{body}");
  assert!(
    body.contains("$5\r\nflags\r\n*1\r\n$3\r\noff\r\n"),
    "{body}"
  );
  assert!(body.contains("$8\r\nredirect\r\n:-1\r\n"), "{body}");
  assert!(body.contains("$8\r\nprefixes\r\n*0\r\n"), "{body}");

  assert_eq!(
    run(&server, &mut session, &["CLIENT", "TRACKING", "ON"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut session, &["CLIENT", "TRACKINGINFO"]).await;
  let body = text(&out);
  assert!(body.contains("$5\r\nflags\r\n*1\r\n$2\r\non\r\n"), "{body}");
  assert!(body.contains("$8\r\nredirect\r\n:0\r\n"), "{body}");

  assert_eq!(
    run(&server, &mut session, &["CLIENT", "TRACKING", "OFF"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run(
      &server,
      &mut session,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut session, &["CLIENT", "TRACKINGINFO"]).await;
  let body = text(&out);
  assert!(body.contains("bcast"), "{body}");
  assert!(
    body.contains("$8\r\nprefixes\r\n*1\r\n$4\r\nfoo:\r\n"),
    "{body}"
  );
}

#[hio::test]
async fn resp3_write_invalidates_tracked_key_after_reply() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "k"]).await;
  assert_eq!(
    run(&server, &mut writer, &["SET", "k", "v"]).await,
    b"+OK\r\n"
  );

  let out = run(&server, &mut reader, &["PING"]).await;
  let expected = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$1\r\nk\r\n+PONG\r\n";
  assert_eq!(out, expected);

  // The tracked slot is consumed by the invalidation: a second write with no
  // new read produces no frame.
  assert_eq!(
    run(&server, &mut writer, &["SET", "k", "v2"]).await,
    b"+OK\r\n"
  );
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");
}

#[hio::test]
async fn invalidation_is_isolated_by_database_and_org() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["SELECT", "0"]).await;
  run(&server, &mut reader, &["GET", "shared"]).await;

  run(&server, &mut writer, &["SELECT", "1"]).await;
  run(&server, &mut writer, &["SET", "shared", "other-db"]).await;
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");

  run(&server, &mut writer, &["SELECT", "0"]).await;
  run(&server, &mut writer, &["SET", "shared", "same-db"]).await;
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$6\r\nshared\r\n"),
    "{}",
    text(&out)
  );

  let dual = server_from(auth_two_org());
  let mut alice = ValkeySession::new(RespVersion::Resp3, 3, [3; 16], 0);
  let mut bob = ValkeySession::new(RespVersion::Resp3, 4, [4; 16], 0);
  assert_eq!(
    run(&dual, &mut alice, &["AUTH", "alice@acme", "secret"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&dual, &mut bob, &["AUTH", "bob@globex", "secret"]).await,
    b"+OK\r\n"
  );
  run(&dual, &mut alice, &["CLIENT", "TRACKING", "ON"]).await;
  run(&dual, &mut alice, &["GET", "acct"]).await;
  run(&dual, &mut bob, &["SET", "acct", "leak"]).await;
  assert_eq!(run(&dual, &mut alice, &["PING"]).await, b"+PONG\r\n");
}

#[hio::test]
async fn bcast_prefix_only_notifies_matching_keys() {
  let server = mock_server();
  let mut watcher = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  assert_eq!(
    run(
      &server,
      &mut watcher,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  run(&server, &mut writer, &["SET", "bar:1", "x"]).await;
  assert_eq!(run(&server, &mut watcher, &["PING"]).await, b"+PONG\r\n");

  run(&server, &mut writer, &["SET", "foo:1", "y"]).await;
  let out = run(&server, &mut watcher, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$5\r\nfoo:1\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn noloop_suppresses_own_writes_only() {
  let server = mock_server();
  let mut session = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(
    &server,
    &mut session,
    &["CLIENT", "TRACKING", "ON", "NOLOOP"],
  )
  .await;
  run(&server, &mut session, &["GET", "self"]).await;
  run(&server, &mut session, &["SET", "self", "1"]).await;
  assert_eq!(run(&server, &mut session, &["PING"]).await, b"+PONG\r\n");

  run(&server, &mut session, &["GET", "self"]).await;
  run(&server, &mut writer, &["SET", "self", "2"]).await;
  let out = run(&server, &mut session, &["PING"]).await;
  assert!(out.starts_with(INVALIDATE_HEAD), "{}", text(&out));
}

#[hio::test]
async fn redirect_delivers_resp2_message_to_subscribed_connection() {
  let server = mock_server();
  let mut sub = default_session(&server, 10).await;
  let mut tracked = default_session(&server, 11).await;
  let mut writer = default_session(&server, 12).await;
  let out = run(&server, &mut sub, &["SUBSCRIBE", "__redis__:invalidate"]).await;
  assert!(text(&out).contains("subscribe"), "{}", text(&out));

  let out = run(
    &server,
    &mut tracked,
    &["CLIENT", "TRACKING", "ON", "REDIRECT", "10"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let out = run(&server, &mut tracked, &["CLIENT", "TRACKINGINFO"]).await;
  assert!(
    text(&out).contains("$8\r\nredirect\r\n:10\r\n"),
    "{}",
    text(&out)
  );

  run(&server, &mut tracked, &["GET", "rk"]).await;
  run(&server, &mut writer, &["SET", "rk", "v"]).await;
  let out = run(&server, &mut sub, &["PING"]).await;
  let body = text(&out);
  assert!(
    body.starts_with("*3\r\n$7\r\nmessage\r\n$20\r\n__redis__:invalidate\r\n*1\r\n$2\r\nrk\r\n"),
    "{body}"
  );
  assert!(body.ends_with("*2\r\n$4\r\npong\r\n$0\r\n\r\n"), "{body}");
}

#[hio::test]
async fn optin_and_optout_gate_caching_commands() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;

  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON", "OPTIN"]).await;
  run(&server, &mut reader, &["GET", "a"]).await;
  run(&server, &mut writer, &["SET", "a", "1"]).await;
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");

  assert_eq!(
    run(&server, &mut reader, &["CLIENT", "CACHING", "YES"]).await,
    b"+OK\r\n"
  );
  run(&server, &mut reader, &["GET", "b"]).await;
  run(&server, &mut writer, &["SET", "b", "2"]).await;
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(text(&out).contains("$1\r\nb\r\n"), "{}", text(&out));

  let mut optout = session_with_version(&server, RespVersion::Resp3, 3).await;
  run(
    &server,
    &mut optout,
    &["CLIENT", "TRACKING", "ON", "OPTOUT"],
  )
  .await;
  run(&server, &mut optout, &["GET", "c"]).await;
  assert_eq!(
    run(&server, &mut optout, &["CLIENT", "CACHING", "NO"]).await,
    b"+OK\r\n"
  );
  run(&server, &mut optout, &["GET", "d"]).await;
  run(&server, &mut writer, &["SET", "d", "3"]).await;
  assert_eq!(run(&server, &mut optout, &["PING"]).await, b"+PONG\r\n");
  run(&server, &mut writer, &["SET", "c", "4"]).await;
  let out = run(&server, &mut optout, &["PING"]).await;
  assert!(text(&out).contains("$1\r\nc\r\n"), "{}", text(&out));
}

#[hio::test]
async fn tracking_option_validation_matches_valkey() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let err = |out: Vec<u8>| text(&out);

  let out = run(
    &server,
    &mut session,
    &["CLIENT", "TRACKING", "ON", "PREFIX", "p"],
  )
  .await;
  assert!(
    err(out).contains("PREFIX option requires BCAST mode to be enabled"),
    "prefix without bcast"
  );
  let out = run(
    &server,
    &mut session,
    &["CLIENT", "TRACKING", "ON", "OPTIN", "OPTOUT"],
  )
  .await;
  assert!(
    err(out).contains("You can't specify both OPTIN mode and OPTOUT mode"),
    "optin+optout"
  );
  let out = run(
    &server,
    &mut session,
    &["CLIENT", "TRACKING", "ON", "BCAST", "OPTIN"],
  )
  .await;
  assert!(
    err(out).contains("OPTIN and OPTOUT are not compatible with BCAST"),
    "bcast+optin"
  );
  let out = run(
    &server,
    &mut session,
    &[
      "CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "a", "PREFIX", "ab",
    ],
  )
  .await;
  assert!(err(out).contains("must not overlap"), "overlap");

  let out = run(&server, &mut session, &["CLIENT", "CACHING", "YES"]).await;
  assert!(
    err(out).contains("tracking mode with OPTIN or OPTOUT"),
    "caching off tracking"
  );
  run(&server, &mut session, &["CLIENT", "TRACKING", "ON"]).await;
  let out = run(&server, &mut session, &["CLIENT", "CACHING", "YES"]).await;
  assert!(
    err(out).contains("only valid when tracking is enabled in OPTIN mode"),
    "caching yes in plain mode"
  );
  let out = run(
    &server,
    &mut session,
    &["CLIENT", "TRACKING", "ON", "BCAST"],
  )
  .await;
  assert!(err(out).contains("can't switch BCAST mode"), "bcast switch");
}

#[hio::test]
async fn reset_clears_tracking_state() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "rk"]).await;
  assert_eq!(run(&server, &mut reader, &["RESET"]).await, b"+RESET\r\n");
  assert_eq!(server.tracking_client_cnt(), 0);
  let out = run(&server, &mut reader, &["CLIENT", "TRACKINGINFO"]).await;
  assert!(text(&out).contains("$3\r\noff\r\n"), "{}", text(&out));

  run(&server, &mut writer, &["SET", "rk", "v"]).await;
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");
}

#[hio::test]
async fn bounded_table_evicts_oldest_slot_with_invalidation() {
  let server = mock_server();
  server.set_tracking_key_max(2);
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "k1"]).await;
  run(&server, &mut reader, &["GET", "k2"]).await;
  let out = run(&server, &mut reader, &["GET", "k3"]).await;
  assert_eq!(server.tracking_key_cnt(), 2);
  assert!(text(&out).contains("$2\r\nk1\r\n"), "{}", text(&out));
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");

  run(&server, &mut writer, &["SET", "k1", "v"]).await;
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");

  run(&server, &mut writer, &["SET", "k3", "v"]).await;
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(text(&out).contains("$2\r\nk3\r\n"), "{}", text(&out));
}

#[hio::test]
async fn reaccess_and_flush_keep_eviction_on_newest_slot() {
  let server = mock_server();
  server.set_tracking_key_max(2);
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "k1"]).await;
  run(&server, &mut reader, &["GET", "k2"]).await;
  run(&server, &mut writer, &["SET", "k1", "v"]).await;
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(text(&out).contains("$2\r\nk1\r\n"), "{}", text(&out));
  run(&server, &mut reader, &["GET", "k1"]).await;
  for _ in 0..32 {
    run(&server, &mut writer, &["SET", "k1", "v2"]).await;
    let out = run(&server, &mut reader, &["PING"]).await;
    assert!(text(&out).contains("$2\r\nk1\r\n"), "{}", text(&out));
    run(&server, &mut reader, &["GET", "k1"]).await;
  }
  assert_eq!(server.tracking_key_cnt(), 2);

  let out = run(&server, &mut reader, &["GET", "k3"]).await;
  let body = text(&out);
  assert!(!body.contains("$2\r\nk1\r\n"), "{body}");
  assert_eq!(server.tracking_key_cnt(), 2);
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");

  run(&server, &mut writer, &["SET", "k2", "v"]).await;
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");
  run(&server, &mut writer, &["SET", "k1", "v"]).await;
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(text(&out).contains("$2\r\nk1\r\n"), "{}", text(&out));
}

#[hio::test]
async fn repeated_flush_keeps_eviction_on_newest_slot() {
  let server = mock_server();
  server.set_tracking_key_max(2);
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  for _ in 0..32 {
    run(&server, &mut reader, &["GET", "k1"]).await;
    assert_eq!(run(&server, &mut writer, &["FLUSHDB"]).await, b"+OK\r\n");
    let out = run(&server, &mut reader, &["PING"]).await;
    assert!(
      out.starts_with(b">2\r\n$10\r\ninvalidate\r\n_\r\n"),
      "{}",
      text(&out)
    );
  }
  assert_eq!(server.tracking_key_cnt(), 0);

  run(&server, &mut reader, &["GET", "k2"]).await;
  run(&server, &mut reader, &["GET", "k1"]).await;
  let out = run(&server, &mut reader, &["GET", "k3"]).await;
  let body = text(&out);
  assert!(body.contains("$2\r\nk2\r\n"), "{body}");
  assert!(!body.contains("$2\r\nk1\r\n"), "{body}");
  assert_eq!(server.tracking_key_cnt(), 2);
}

#[hio::test]
async fn flush_preserves_bcast_prefix_subscriptions() {
  let server = mock_server();
  let mut watcher = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  assert_eq!(
    run(
      &server,
      &mut watcher,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  assert_eq!(run(&server, &mut writer, &["FLUSHDB"]).await, b"+OK\r\n");
  let out = run(&server, &mut watcher, &["PING"]).await;
  assert!(
    out.starts_with(b">2\r\n$10\r\ninvalidate\r\n_\r\n"),
    "{}",
    text(&out)
  );
  assert_eq!(
    run(&server, &mut writer, &["SET", "foo:1", "x"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut watcher, &["PING"]).await;
  assert!(text(&out).contains("$5\r\nfoo:1\r\n"), "{}", text(&out));

  assert_eq!(run(&server, &mut writer, &["FLUSHALL"]).await, b"+OK\r\n");
  assert_eq!(
    run(&server, &mut writer, &["SET", "foo:2", "y"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut watcher, &["PING"]).await;
  let body = text(&out);
  assert!(
    out.starts_with(b">2\r\n$10\r\ninvalidate\r\n_\r\n"),
    "{body}"
  );
  assert!(body.contains("$5\r\nfoo:2\r\n"), "{body}");
}

#[hio::test]
async fn tracking_off_and_reset_clear_key_slots() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "o1"]).await;
  run(&server, &mut reader, &["GET", "o2"]).await;
  assert_eq!(server.tracking_key_cnt(), 2);
  assert_eq!(
    run(&server, &mut reader, &["CLIENT", "TRACKING", "OFF"]).await,
    b"+OK\r\n"
  );
  assert_eq!(server.tracking_key_cnt(), 0);
  assert_eq!(server.tracking_client_cnt(), 0);

  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "r1"]).await;
  assert_eq!(server.tracking_key_cnt(), 1);
  assert_eq!(run(&server, &mut reader, &["RESET"]).await, b"+RESET\r\n");
  assert_eq!(server.tracking_key_cnt(), 0);

  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "d1"]).await;
  assert_eq!(server.tracking_key_cnt(), 1);
  drop(reader);
  assert_eq!(server.tracking_key_cnt(), 0);
  assert_eq!(server.tracking_client_cnt(), 0);
}

#[hio::test]
async fn flushdb_and_lua_write_invalidate_tracked_keys() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "lua"]).await;
  run(
    &server,
    &mut writer,
    &["EVAL", "redis.call('set', KEYS[1], 'v')", "1", "lua"],
  )
  .await;
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(text(&out).contains("$3\r\nlua\r\n"), "{}", text(&out));

  run(&server, &mut reader, &["GET", "f"]).await;
  assert_eq!(run(&server, &mut writer, &["FLUSHDB"]).await, b"+OK\r\n");
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(
    out.starts_with(b">2\r\n$10\r\ninvalidate\r\n_\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn cdc_meta_change_invalidates_matching_scope_only() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "ck"]).await;
  let org_id = anydb_base::OrgId::new(reader.org_id().get());
  let db_id = DatabaseId::new(0);

  let other = WatchEvent {
    payload: WatchPayload::Key(meta_key(org_id, PhysDb::identity(1), b"ck")),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::Generic,
  };
  server.apply_watch_event(&other).expect("watch event");
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");

  let matching = WatchEvent {
    payload: WatchPayload::Key(meta_key(org_id, PhysDb::identity(db_id.get()), b"ck")),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::Generic,
  };
  server.apply_watch_event(&matching).expect("watch event");
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$2\r\nck\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn phys_scope_bindings_clear_on_disable_reset_disconnect_and_flush() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "k"]).await;
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));

  assert_eq!(
    run(&server, &mut reader, &["CLIENT", "TRACKING", "OFF"]).await,
    b"+OK\r\n"
  );
  assert_eq!(server.tracking_phys_binding_cnt(), (0, 0));

  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "r"]).await;
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));
  assert_eq!(run(&server, &mut reader, &["RESET"]).await, b"+RESET\r\n");
  assert_eq!(server.tracking_phys_binding_cnt(), (0, 0));

  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "d"]).await;
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));
  drop(reader);
  assert_eq!(server.tracking_phys_binding_cnt(), (0, 0));

  let mut reader = session_with_version(&server, RespVersion::Resp3, 3).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "f"]).await;
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));
  assert_eq!(run(&server, &mut writer, &["FLUSHDB"]).await, b"+OK\r\n");
  assert_eq!(server.tracking_phys_binding_cnt(), (0, 0));
  run(&server, &mut reader, &["GET", "f"]).await;
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));
  assert_eq!(run(&server, &mut writer, &["FLUSHALL"]).await, b"+OK\r\n");
  assert_eq!(server.tracking_phys_binding_cnt(), (0, 0));
}

#[hio::test]
async fn phys_scope_binding_survives_flush_for_bcast_prefix() {
  let server = mock_server();
  let mut watcher = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  assert_eq!(
    run(
      &server,
      &mut watcher,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));
  assert_eq!(run(&server, &mut writer, &["FLUSHALL"]).await, b"+OK\r\n");
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));
  let out = run(&server, &mut watcher, &["CLIENT", "TRACKING", "OFF"]).await;
  assert!(
    text(&out).ends_with("+OK\r\n"),
    "tracking off reply: {}",
    text(&out)
  );
  assert_eq!(server.tracking_phys_binding_cnt(), (0, 0));
}

#[hio::test]
async fn cross_core_redirect_delivers_invalidation_to_target_core() {
  let core_a = server_from(auth_default_nopass()).with_core_id(0);
  let core_b = server_from(auth_default_nopass()).with_core_id(1);
  core_a.link_mesh(&core_b);
  let target_id = encoding_core_id(0, 1, 2);
  let source_id = encoding_core_id(0, 0, 1);
  let writer_id = encoding_core_id(0, 0, 3);
  let pump_id = encoding_core_id(0, 1, 4);
  let mut target = tracking_session(&core_b, target_id).await;
  let mut source = tracking_session(&core_a, source_id).await;
  let mut writer = tracking_session(&core_a, writer_id).await;
  let mut pump = tracking_session(&core_b, pump_id).await;

  let out = run_with_pump(
    &core_a,
    &mut source,
    &core_b,
    &mut pump,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  run(&core_a, &mut source, &["GET", "rk"]).await;

  // A write in another logical database of the same org must not leak onto
  // the redirected target of database zero.
  run(&core_a, &mut writer, &["SELECT", "1"]).await;
  run(&core_a, &mut writer, &["SET", "rk", "other-db"]).await;
  assert_eq!(run(&core_b, &mut target, &["PING"]).await, b"+PONG\r\n");

  run(&core_a, &mut writer, &["SELECT", "0"]).await;
  run(&core_a, &mut writer, &["SET", "rk", "v"]).await;
  let out = run(&core_b, &mut target, &["PING"]).await;
  let body = text(&out);
  assert!(
    out.starts_with(INVALIDATE_HEAD) && body.contains("$2\r\nrk\r\n"),
    "{body}"
  );
  assert!(body.ends_with("+PONG\r\n"), "{body}");
}

#[hio::test]
async fn redirect_target_disconnect_reports_broken_redirect() {
  let server = mock_server();
  let mut source = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut target = session_with_version(&server, RespVersion::Resp3, 2).await;
  run(&server, &mut target, &["PING"]).await;
  let out = run(
    &server,
    &mut source,
    &["CLIENT", "TRACKING", "ON", "REDIRECT", "2"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  drop(target);

  let out = run(&server, &mut source, &["PING"]).await;
  let body = text(&out);
  assert!(
    body.starts_with(">2\r\n$21\r\ntracking-redir-broken\r\n:2\r\n"),
    "{body}"
  );
  assert!(body.ends_with("+PONG\r\n"), "{body}");
  assert!(!body.contains("invalidate"), "{body}");
  let info = text(&run(&server, &mut source, &["CLIENT", "TRACKINGINFO"]).await);
  assert!(info.contains("broken_redirect"), "{info}");
}

#[hio::test]
async fn cross_core_broken_redirect_reaches_source_core() {
  let core_a = server_from(auth_default_nopass()).with_core_id(0);
  let core_b = server_from(auth_default_nopass()).with_core_id(1);
  core_a.link_mesh(&core_b);
  let target_id = make_client_id(0, 1, 1);
  let source_id = make_client_id(0, 0, 2);
  let writer_id = make_client_id(0, 0, 3);
  let probe_id = make_client_id(0, 1, 4);
  let target = tracking_session(&core_b, target_id).await;
  let mut source = tracking_session(&core_a, source_id).await;
  let mut writer = tracking_session(&core_a, writer_id).await;
  let mut probe_b = tracking_session(&core_b, probe_id).await;
  let out = run_with_pump(
    &core_a,
    &mut source,
    &core_b,
    &mut probe_b,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  run(&core_a, &mut source, &["GET", "rk"]).await;
  drop(target);

  run(&core_a, &mut writer, &["SET", "rk", "v"]).await;
  assert_eq!(run(&core_b, &mut probe_b, &["PING"]).await, b"+PONG\r\n");
  let out = run(&core_a, &mut source, &["PING"]).await;
  let body = text(&out);
  let expected = format!(">2\r\n$21\r\ntracking-redir-broken\r\n:{target_id}\r\n");
  assert!(body.starts_with(&expected), "{body}");
  assert!(body.ends_with("+PONG\r\n"), "{body}");
  let info = text(&run(&core_a, &mut source, &["CLIENT", "TRACKINGINFO"]).await);
  assert!(info.contains("broken_redirect"), "{info}");
}

#[hio::test]
async fn broken_redirect_stops_sending_invalidations_to_old_target() {
  let server = mock_server();
  let mut source = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut target = session_with_version(&server, RespVersion::Resp3, 2).await;
  let mut reader = session_with_version(&server, RespVersion::Resp3, 3).await;
  let mut writer = default_session(&server, 4).await;
  run(&server, &mut target, &["PING"]).await;
  assert_eq!(
    run(
      &server,
      &mut source,
      &["CLIENT", "TRACKING", "ON", "REDIRECT", "2"]
    )
    .await,
    b"+OK\r\n"
  );
  drop(target);
  let out = run(&server, &mut source, &["PING"]).await;
  assert!(
    text(&out).starts_with(">2\r\n$21\r\ntracking-redir-broken\r\n:2\r\n"),
    "{}",
    text(&out)
  );

  // A new connection reusing the old target identifier must never receive
  // invalidations still addressed to the broken redirect target.
  let mut replacement = session_with_version(&server, RespVersion::Resp3, 2).await;
  run(&server, &mut source, &["GET", "rk"]).await;
  assert_eq!(
    run(&server, &mut writer, &["SET", "rk", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut replacement, &["PING"]).await,
    b"+PONG\r\n"
  );
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");

  // Normal tracking without redirection keeps delivering invalidations.
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "plain"]).await;
  assert_eq!(
    run(&server, &mut writer, &["SET", "plain", "v"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut reader, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$5\r\nplain\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn parked_redirect_target_disconnect_delivers_broken_and_null_on_restore() {
  let server = mock_server();
  let mut target = session_with_version(&server, RespVersion::Resp3, 2).await;
  let mut writer = default_session(&server, 3).await;
  let mut source = session_with_version(&server, RespVersion::Resp3, 1).await;
  run(&server, &mut target, &["PING"]).await;
  assert_eq!(
    run(
      &server,
      &mut source,
      &["CLIENT", "TRACKING", "ON", "REDIRECT", "2"]
    )
    .await,
    b"+OK\r\n"
  );
  run(&server, &mut source, &["GET", "rk"]).await;
  assert_eq!(server.tracking_key_cnt(), 1);

  let policy = Rc::new(source.policy.clone());
  let idle = ValkeyIdle::new(source, policy, None);
  assert_eq!(server.tracking_parked_cnt(), 1);
  drop(target);
  assert_eq!(
    run(&server, &mut writer, &["SET", "rk", "v1"]).await,
    b"+OK\r\n"
  );
  assert_eq!(server.tracking_key_cnt(), 0);

  let mut restored = idle.rebuild_session().expect("restored session");
  let out = run(&server, &mut restored, &["PING"]).await;
  let body = text(&out);
  assert!(
    body.starts_with(">2\r\n$21\r\ntracking-redir-broken\r\n:2\r\n"),
    "{body}"
  );
  assert!(body.contains(">2\r\n$10\r\ninvalidate\r\n_\r\n"), "{body}");
  assert!(body.ends_with("+PONG\r\n"), "{body}");
  let info = text(&run(&server, &mut restored, &["CLIENT", "TRACKINGINFO"]).await);
  assert!(info.contains("broken_redirect"), "{info}");

  // A later invalidation must not reach a replacement at the old target id.
  let mut replacement = session_with_version(&server, RespVersion::Resp3, 2).await;
  run(&server, &mut restored, &["GET", "rk"]).await;
  assert_eq!(
    run(&server, &mut writer, &["SET", "rk", "v2"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut replacement, &["PING"]).await,
    b"+PONG\r\n"
  );
}

#[hio::test]
async fn cross_core_parked_redirect_target_disconnect_delivers_broken_and_null_on_restore() {
  let core_a = server_from(auth_default_nopass()).with_core_id(0);
  let core_b = server_from(auth_default_nopass()).with_core_id(1);
  core_a.link_mesh(&core_b);
  let target_id = encoding_core_id(0, 1, 2);
  let source_id = encoding_core_id(0, 0, 1);
  let writer_id = encoding_core_id(0, 0, 3);
  let pump_a_id = encoding_core_id(0, 0, 4);
  let pump_b_id = encoding_core_id(0, 1, 5);
  let target = tracking_session(&core_b, target_id).await;
  let mut source = tracking_session(&core_a, source_id).await;
  let mut writer = tracking_session(&core_a, writer_id).await;
  let mut pump_a = tracking_session(&core_a, pump_a_id).await;
  let mut pump_b = tracking_session(&core_b, pump_b_id).await;
  let out = run_with_pump(
    &core_a,
    &mut source,
    &core_b,
    &mut pump_b,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  run(&core_a, &mut source, &["GET", "rk"]).await;
  assert_eq!(core_a.tracking_key_cnt(), 1);

  let policy = Rc::new(source.policy.clone());
  let idle = ValkeyIdle::new(source, policy, None);
  assert_eq!(core_a.tracking_parked_cnt(), 1);
  drop(target);

  run(&core_a, &mut writer, &["SET", "rk", "v1"]).await;
  // Drain core B's invalidation and return the broken notification before
  // resuming the parked source so the pending batch is ready on restore.
  assert_eq!(run(&core_b, &mut pump_b, &["PING"]).await, b"+PONG\r\n");
  assert_eq!(run(&core_a, &mut pump_a, &["PING"]).await, b"+PONG\r\n");

  let mut restored = idle.rebuild_session().expect("restored session");
  let out = run(&core_a, &mut restored, &["PING"]).await;
  let body = text(&out);
  let broken = format!(">2\r\n$21\r\ntracking-redir-broken\r\n:{target_id}\r\n");
  assert!(body.starts_with(&broken), "{body}");
  assert!(body.contains(">2\r\n$10\r\ninvalidate\r\n_\r\n"), "{body}");
  assert!(body.ends_with("+PONG\r\n"), "{body}");

  // Later invalidations must not cross to a replacement at the old target id.
  let mut replacement = tracking_session(&core_b, target_id).await;
  run(&core_a, &mut restored, &["GET", "rk"]).await;
  assert_eq!(
    run(&core_a, &mut writer, &["SET", "rk", "v2"]).await,
    b"+OK\r\n"
  );
  assert_eq!(run(&core_b, &mut pump_b, &["PING"]).await, b"+PONG\r\n");
  assert_eq!(
    run(&core_b, &mut replacement, &["PING"]).await,
    b"+PONG\r\n"
  );
}

#[hio::test]
async fn idle_parking_preserves_tracking_config_and_keys() {
  let server = mock_server();
  let mut writer = default_session(&server, 2).await;
  let mut session = session_with_version(&server, RespVersion::Resp3, 1).await;
  assert_eq!(
    run(&server, &mut session, &["CLIENT", "TRACKING", "ON"]).await,
    b"+OK\r\n"
  );
  run(&server, &mut session, &["GET", "pre"]).await;
  assert!(session.is_clean_idle());

  let policy = Rc::new(session.policy.clone());
  let idle = ValkeyIdle::new(session, policy, None);
  let mut restored = idle.rebuild_session().expect("restored session");
  assert!(restored.tracking.enabled());
  let info = text(&run(&server, &mut restored, &["CLIENT", "TRACKINGINFO"]).await);
  assert!(info.contains("$2\r\non\r\n"), "{info}");

  run(&server, &mut restored, &["GET", "post"]).await;
  run(&server, &mut writer, &["SET", "pre", "v"]).await;
  run(&server, &mut writer, &["SET", "post", "v"]).await;
  let out = run(&server, &mut restored, &["PING"]).await;
  let body = text(&out);
  assert!(
    out.starts_with(INVALIDATE_HEAD) && body.contains("$3\r\npre\r\n"),
    "{body}"
  );
  assert!(body.contains("$4\r\npost\r\n"), "{body}");
}

#[hio::test]
async fn script_undeclared_write_invalidates_tracked_key() {
  let server = mock_server();
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "undeclared"]).await;
  let out = run(
    &server,
    &mut writer,
    &[
      "EVAL",
      "redis.call('set', ARGV[1], 'v'); return 1",
      "0",
      "undeclared",
    ],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let out = run(&server, &mut reader, &["PING"]).await;
  let body = text(&out);
  assert!(
    out.starts_with(INVALIDATE_HEAD) && body.contains("$10\r\nundeclared\r\n"),
    "{body}"
  );
}

#[hio::test]
async fn lazy_expiry_read_invalidates_tracked_key() {
  let cluster = cluster::new_cluster();
  let auth = cluster_auth_nopass(&cluster, 1, 0);
  let server = cluster::attach(&cluster, Rc::clone(&auth), "valkey");
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  assert_eq!(
    run(&server, &mut writer, &["SET", "exp", "v", "PX", "1000"]).await,
    b"+OK\r\n"
  );
  run(&server, &mut reader, &["GET", "exp"]).await;
  cluster.advance_physical_ms(2_000);

  let out = run(&server, &mut reader, &["GET", "exp"]).await;
  let body = text(&out);
  assert!(body.starts_with("_\r\n"), "{body}");
  assert!(
    body.contains("invalidate") && body.contains("$3\r\nexp\r\n"),
    "{body}"
  );
  assert_eq!(run(&server, &mut reader, &["PING"]).await, b"+PONG\r\n");
}

#[hio::test]
async fn idle_park_keeps_tracking_and_replays_invalidation() {
  let server = mock_server();
  let mut writer = default_session(&server, 2).await;
  let mut session = session_with_version(&server, RespVersion::Resp3, 1).await;
  assert_eq!(
    run(&server, &mut writer, &["SET", "pre", "v1"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut session, &["CLIENT", "TRACKING", "ON"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut session, &["GET", "pre"]).await;
  assert!(text(&out).contains("v1"), "{}", text(&out));

  let policy = Rc::new(session.policy.clone());
  let idle = ValkeyIdle::new(session, policy, None);
  // The key changes while the tracking session rests in the idle slot.
  assert_eq!(
    run(&server, &mut writer, &["SET", "pre", "v2"]).await,
    b"+OK\r\n"
  );

  let mut restored = idle.rebuild_session().expect("restored session");
  let out = run(&server, &mut restored, &["PING"]).await;
  let body = text(&out);
  assert!(
    out.starts_with(INVALIDATE_HEAD) && body.contains("$3\r\npre\r\n"),
    "{body}"
  );

  // The invalidated key is not restored from the parked snapshot, so another
  // write without a fresh read emits no stale tracking frame.
  assert_eq!(
    run(&server, &mut writer, &["SET", "pre", "v3"]).await,
    b"+OK\r\n"
  );
  assert_eq!(run(&server, &mut restored, &["PING"]).await, b"+PONG\r\n");

  // A fresh read observes the new value and arms tracking again.
  let out = run(&server, &mut restored, &["GET", "pre"]).await;
  assert!(text(&out).ends_with("$2\r\nv3\r\n"), "{}", text(&out));
  assert_eq!(
    run(&server, &mut writer, &["SET", "pre", "v4"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut restored, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$3\r\npre\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn idle_park_bcast_replays_during_park_invalidation() {
  let server = mock_server();
  let mut writer = default_session(&server, 2).await;
  let mut session = session_with_version(&server, RespVersion::Resp3, 1).await;
  assert_eq!(
    run(
      &server,
      &mut session,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  let policy = Rc::new(session.policy.clone());
  let idle = ValkeyIdle::new(session, policy, None);
  assert_eq!(
    run(&server, &mut writer, &["SET", "foo:1", "v"]).await,
    b"+OK\r\n"
  );

  let mut restored = idle.rebuild_session().expect("restored session");
  let out = run(&server, &mut restored, &["PING"]).await;
  let body = text(&out);
  assert!(
    out.starts_with(INVALIDATE_HEAD) && body.contains("$5\r\nfoo:1\r\n"),
    "{body}"
  );
}

#[hio::test]
async fn tracking_key_byte_bound_invalidates_and_marks_broken() {
  let server = mock_server();
  server.set_tracking_key_byte_max(4);
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut reader, &["GET", "aa"]).await;
  run(&server, &mut reader, &["GET", "bb"]).await;
  assert_eq!(server.tracking_key_byte_cnt(), 4);

  let out = run(&server, &mut reader, &["GET", "cc"]).await;
  assert!(text(&out).contains("$2\r\naa\r\n"), "{}", text(&out));
  assert_eq!(server.tracking_key_cnt(), 2);
  assert_eq!(server.tracking_key_byte_cnt(), 4);

  let info = text(&run(&server, &mut reader, &["CLIENT", "TRACKINGINFO"]).await);
  assert!(info.contains("broken_redirect"), "{info}");
}

#[hio::test]
async fn tracking_single_key_over_byte_bound_is_invalidated() {
  let server = mock_server();
  server.set_tracking_key_byte_max(3);
  let mut reader = session_with_version(&server, RespVersion::Resp3, 1).await;
  run(&server, &mut reader, &["CLIENT", "TRACKING", "ON"]).await;
  let out = run(&server, &mut reader, &["GET", "longkey"]).await;
  assert!(text(&out).contains("$7\r\nlongkey\r\n"), "{}", text(&out));
  assert_eq!(server.tracking_key_cnt(), 0);
  assert_eq!(server.tracking_key_byte_cnt(), 0);
  let info = text(&run(&server, &mut reader, &["CLIENT", "TRACKINGINFO"]).await);
  assert!(info.contains("broken_redirect"), "{info}");
}

#[hio::test]
async fn tracking_prefix_count_bound_falls_back_to_wildcard() {
  let server = mock_server();
  server.set_tracking_prefix_max(2);
  let mut watcher = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  assert_eq!(
    run(
      &server,
      &mut watcher,
      &[
        "CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "a", "PREFIX", "b", "PREFIX", "c",
      ]
    )
    .await,
    b"+OK\r\n"
  );

  let out = run(&server, &mut watcher, &["PING"]).await;
  assert!(
    out.starts_with(b">2\r\n$10\r\ninvalidate\r\n_\r\n") && text(&out).ends_with("+PONG\r\n"),
    "{}",
    text(&out)
  );
  let info = text(&run(&server, &mut watcher, &["CLIENT", "TRACKINGINFO"]).await);
  assert!(info.contains("broken_redirect"), "{info}");
  assert!(
    info.contains("$8\r\nprefixes\r\n*1\r\n$0\r\n\r\n"),
    "{info}"
  );

  assert_eq!(
    run(&server, &mut writer, &["SET", "z", "v"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut watcher, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$1\r\nz\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn bcast_script_declared_write_invalidates_once() {
  let server = mock_server();
  let mut watcher = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  assert_eq!(
    run(
      &server,
      &mut watcher,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  let out = run(
    &server,
    &mut writer,
    &[
      "EVAL",
      "redis.call('set', KEYS[1], 'v'); return 1",
      "1",
      "foo:1",
    ],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let out = run(&server, &mut watcher, &["PING"]).await;
  let expected = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$5\r\nfoo:1\r\n+PONG\r\n";
  assert_eq!(text(&out), text(expected));
}

#[hio::test]
async fn bcast_script_undeclared_write_still_invalidates() {
  let server = mock_server();
  let mut watcher = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  assert_eq!(
    run(
      &server,
      &mut watcher,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  let out = run(
    &server,
    &mut writer,
    &[
      "EVAL",
      "redis.call('set', ARGV[1], 'v'); return 1",
      "0",
      "foo:2",
    ],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let out = run(&server, &mut watcher, &["PING"]).await;
  let expected = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$5\r\nfoo:2\r\n+PONG\r\n";
  assert_eq!(text(&out), text(expected));
}

#[hio::test]
async fn bcast_script_selected_db_declared_write_invalidates_selected_scope() {
  let server = mock_server();
  let mut watcher = session_with_version(&server, RespVersion::Resp3, 1).await;
  let mut writer = default_session(&server, 2).await;
  run(&server, &mut watcher, &["SELECT", "1"]).await;
  assert_eq!(
    run(
      &server,
      &mut watcher,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  let out = run(
    &server,
    &mut writer,
    &[
      "EVAL",
      "redis.call('select', 1); redis.call('set', KEYS[1], 'v'); return 1",
      "1",
      "foo:3",
    ],
  )
  .await;
  assert_eq!(out, b":1\r\n");
  let out = run(&server, &mut watcher, &["PING"]).await;
  let expected = b">2\r\n$10\r\ninvalidate\r\n*1\r\n$5\r\nfoo:3\r\n+PONG\r\n";
  assert_eq!(text(&out), text(expected));
}

#[hio::test]
async fn idle_destroy_reclaims_tracking_slots_and_frees_capacity() {
  let server = mock_server();
  server.set_tracking_client_max(1);
  let mut writer = default_session(&server, 2).await;
  let mut session = session_with_version(&server, RespVersion::Resp3, 1).await;
  run(&server, &mut session, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut session, &["GET", "pre"]).await;
  assert_eq!(server.tracking_client_cnt(), 1);
  assert_eq!(server.tracking_key_cnt(), 1);
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));

  let policy = Rc::new(session.policy.clone());
  let idle = ValkeyIdle::new(session, policy, None);
  assert_eq!(server.tracking_client_cnt(), 1);
  assert_eq!(server.tracking_parked_cnt(), 1);
  assert_eq!(server.tracking_key_cnt(), 1);
  drop(idle);
  assert_eq!(server.tracking_client_cnt(), 0);
  assert_eq!(server.tracking_parked_cnt(), 0);
  assert_eq!(server.tracking_key_cnt(), 0);
  assert_eq!(server.tracking_phys_binding_cnt(), (0, 0));

  let mut next = session_with_version(&server, RespVersion::Resp3, 3).await;
  run(&server, &mut next, &["CLIENT", "TRACKING", "ON"]).await;
  run(&server, &mut next, &["GET", "post"]).await;
  assert_eq!(server.tracking_client_cnt(), 1);
  assert_eq!(server.tracking_key_cnt(), 1);
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));

  assert_eq!(
    run(&server, &mut writer, &["SET", "post", "v"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut next, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$4\r\npost\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn idle_destroy_reclaims_bcast_prefix_registration() {
  let server = mock_server();
  let mut session = session_with_version(&server, RespVersion::Resp3, 1).await;
  assert_eq!(
    run(
      &server,
      &mut session,
      &["CLIENT", "TRACKING", "ON", "BCAST", "PREFIX", "foo:"]
    )
    .await,
    b"+OK\r\n"
  );
  assert_eq!(server.tracking_client_cnt(), 1);
  assert_eq!(server.tracking_phys_binding_cnt(), (1, 1));

  let policy = Rc::new(session.policy.clone());
  let idle = ValkeyIdle::new(session, policy, None);
  assert_eq!(server.tracking_parked_cnt(), 1);
  drop(idle);
  assert_eq!(server.tracking_client_cnt(), 0);
  assert_eq!(server.tracking_parked_cnt(), 0);
  assert_eq!(server.tracking_key_cnt(), 0);
  assert_eq!(server.tracking_phys_binding_cnt(), (0, 0));
}

#[hio::test]
async fn late_redirect_probe_reply_does_not_answer_newer_probe() {
  let core_a = server_from(auth_default_nopass()).with_core_id(0);
  let core_b = server_from(auth_default_nopass()).with_core_id(1);
  core_a.link_mesh(&core_b);
  let source_id = encoding_core_id(0, 0, 1);
  let target_id = encoding_core_id(0, 1, 2);
  let pump_id = encoding_core_id(0, 1, 3);
  let missing_id = encoding_core_id(0, 1, 999);
  let mut source = tracking_session(&core_a, source_id).await;
  let _target = tracking_session(&core_b, target_id).await;
  let mut pump = tracking_session(&core_b, pump_id).await;

  // The first probe times out before core_b drains its inbox, so core_b still
  // holds the stale probe. Draining core_b then queues the stale reply on
  // core_a before the second probe starts.
  let out = run(
    &core_a,
    &mut source,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &missing_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, REDIRECT_ERR);
  assert_eq!(run(&core_b, &mut pump, &["PING"]).await, b"+PONG\r\n");

  let out = run_with_pump(
    &core_a,
    &mut source,
    &core_b,
    &mut pump,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let info = text(&run(&core_a, &mut source, &["CLIENT", "TRACKINGINFO"]).await);
  assert!(
    info.contains(&format!("$8\r\nredirect\r\n:{target_id}\r\n")),
    "stale probe reply must not reject the newer probe: {info}"
  );
}

#[hio::test]
async fn idle_restore_skips_redirected_park_invalidation() {
  let server = mock_server();
  let mut target = session_with_version(&server, RespVersion::Resp3, 2).await;
  let mut writer = default_session(&server, 3).await;
  let mut source = session_with_version(&server, RespVersion::Resp3, 1).await;
  run(&server, &mut target, &["PING"]).await;
  assert_eq!(
    run(
      &server,
      &mut source,
      &["CLIENT", "TRACKING", "ON", "REDIRECT", "2"]
    )
    .await,
    b"+OK\r\n"
  );
  run(&server, &mut source, &["GET", "rk"]).await;
  assert_eq!(server.tracking_key_cnt(), 1);

  let policy = Rc::new(source.policy.clone());
  let idle = ValkeyIdle::new(source, policy, None);
  assert_eq!(server.tracking_parked_cnt(), 1);
  assert_eq!(
    run(&server, &mut writer, &["SET", "rk", "v1"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut target, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$2\r\nrk\r\n"),
    "{}",
    text(&out)
  );
  assert_eq!(server.tracking_key_cnt(), 0);

  let mut restored = idle.rebuild_session().expect("restored session");
  run(&server, &mut restored, &["PING"]).await;
  assert_eq!(server.tracking_key_cnt(), 0);
  assert_eq!(
    run(&server, &mut writer, &["SET", "rk", "v2"]).await,
    b"+OK\r\n"
  );
  assert_eq!(run(&server, &mut target, &["PING"]).await, b"+PONG\r\n");

  // Only a fresh read after resume arms the key again.
  run(&server, &mut restored, &["GET", "rk"]).await;
  assert_eq!(
    run(&server, &mut writer, &["SET", "rk", "v3"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut target, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$2\r\nrk\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn idle_restore_keeps_redirected_key_not_invalidated_during_park() {
  let server = mock_server();
  let mut target = session_with_version(&server, RespVersion::Resp3, 2).await;
  let mut writer = default_session(&server, 3).await;
  let mut source = session_with_version(&server, RespVersion::Resp3, 1).await;
  run(&server, &mut target, &["PING"]).await;
  assert_eq!(
    run(
      &server,
      &mut source,
      &["CLIENT", "TRACKING", "ON", "REDIRECT", "2"]
    )
    .await,
    b"+OK\r\n"
  );
  run(&server, &mut source, &["GET", "kept"]).await;
  run(&server, &mut source, &["GET", "gone"]).await;
  assert_eq!(server.tracking_key_cnt(), 2);

  let policy = Rc::new(source.policy.clone());
  let idle = ValkeyIdle::new(source, policy, None);
  assert_eq!(server.tracking_parked_cnt(), 1);
  assert_eq!(
    run(&server, &mut writer, &["SET", "gone", "v1"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut target, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$4\r\ngone\r\n"),
    "{}",
    text(&out)
  );
  assert_eq!(server.tracking_key_cnt(), 1);

  let mut restored = idle.rebuild_session().expect("restored session");
  run(&server, &mut restored, &["PING"]).await;
  assert_eq!(server.tracking_key_cnt(), 1);

  assert_eq!(
    run(&server, &mut writer, &["SET", "kept", "v"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut target, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$4\r\nkept\r\n"),
    "{}",
    text(&out)
  );
  assert_eq!(
    run(&server, &mut writer, &["SET", "gone", "v2"]).await,
    b"+OK\r\n"
  );
  assert_eq!(run(&server, &mut target, &["PING"]).await, b"+PONG\r\n");
}

const REDIRECT_ERR: &[u8] = b"-ERR The client ID you want redirect to does not exist\r\n";

async fn tracking_session(server: &MockServer, id: u64) -> ValkeySession {
  let mut session = session_with_version(server, RespVersion::Resp3, id).await;
  assert_eq!(run(server, &mut session, &["PING"]).await, b"+PONG\r\n");
  session
}

async fn login_session(server: &MockServer, id: u64, user: &str, password: &str) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp3, id, [9; 16], 0);
  let out = run(server, &mut session, &["AUTH", user, password]).await;
  assert_eq!(out, b"+OK\r\n");
  assert_eq!(run(server, &mut session, &["PING"]).await, b"+PONG\r\n");
  session
}

fn encoding_core_id(node_id: u64, core_id: u32, seq: u64) -> u64 {
  let id = make_client_id(node_id, core_id, seq);
  assert_eq!(client_node_id(id), node_id);
  assert_eq!(client_core_id(id), core_id);
  id
}

async fn run_with_pump(
  server: &MockServer,
  session: &mut ValkeySession,
  pump_server: &MockServer,
  pump: &mut ValkeySession,
  arg_li: &[&str],
) -> Vec<u8> {
  let done = Rc::new(Cell::new(false));
  let pump_done = Rc::clone(&done);
  let (out, _) = hio::join(
    async {
      let out = run(server, session, arg_li).await;
      done.set(true);
      out
    },
    async {
      hio::yield_now().await;
      while !pump_done.get() {
        let _ = run(pump_server, pump, &["PING"]).await;
        hio::yield_now().await;
      }
    },
  )
  .await;
  out
}

struct NamedTrackingFixture {
  core_a: MockServer,
  core_b: MockServer,
  user_a: String,
  user_b: String,
}

async fn named_tracking_fixture() -> NamedTrackingFixture {
  let hash = b"825b4a049e948e85c2c8926295216d295f05adfd65c90e6f9eb3f71d4517d7b0";
  let (control, _) = data_backend("sys");
  let (data, space) = data_backend("valkey");
  let store = TiKvOrgStore::new(control);
  let budget = TimeoutBudget::empty();
  let _org = store.ensure_bound_org(1, 42, budget).await.unwrap();
  let adapter = ValkeyProvision::new(data.clone(), space.codec().id());
  let req = DbRequest {
    source: 1,
    namespace: 0,
    binding: 42,
    ticket: 1,
  };
  let a = store
    .create_db(req, &adapter, "orders", hash, budget)
    .await
    .unwrap();
  let b = store
    .create_db(
      DbRequest {
        namespace: 2,
        ..req
      },
      &adapter,
      "orders",
      hash,
      budget,
    )
    .await
    .unwrap();
  let auth = Rc::new(MockAuthPlane::with_tikv_node(8, store, 1, 0).unwrap());
  let core_a = server_data(Rc::clone(&auth), data.clone(), space.clone()).with_core_id(0);
  let core_b = server_data(auth, data, space).with_core_id(1);
  core_a.link_mesh(&core_b);
  NamedTrackingFixture {
    core_a,
    core_b,
    user_a: format!("{}@{}", a.login, a.org_name),
    user_b: format!("{}@{}", b.login, b.org_name),
  }
}

#[hio::test]
async fn redirect_single_core_checks_target_scope_and_keeps_old_config() {
  let server = server_from(auth_two_org());
  let source_id = encoding_core_id(0, 0, 1);
  let target_id = encoding_core_id(0, 0, 2);
  let writer_id = encoding_core_id(0, 0, 3);
  let exited_id = encoding_core_id(0, 0, 4);
  let missing_id = encoding_core_id(0, 0, 999);
  let other_org_id = encoding_core_id(0, 0, 5);
  let mut source = login_session(&server, source_id, "alice@acme", "secret").await;
  let mut target = login_session(&server, target_id, "alice@acme", "secret").await;
  let mut writer = login_session(&server, writer_id, "alice@acme", "secret").await;
  let exited = login_session(&server, exited_id, "alice@acme", "secret").await;
  let mut other = login_session(&server, other_org_id, "bob@globex", "secret").await;
  drop(exited);

  let ok = run(
    &server,
    &mut source,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(ok, b"+OK\r\n");

  for bad in [missing_id, exited_id, other_org_id] {
    let out = run(
      &server,
      &mut source,
      &["CLIENT", "TRACKING", "ON", "REDIRECT", &bad.to_string()],
    )
    .await;
    assert_eq!(out, REDIRECT_ERR, "bad redirect {bad} must be rejected");
    let info = text(&run(&server, &mut source, &["CLIENT", "TRACKINGINFO"]).await);
    assert!(
      info.contains(&format!("$8\r\nredirect\r\n:{target_id}\r\n")),
      "rejected redirect changed config: {info}"
    );
  }
  run(&server, &mut source, &["GET", "scope"]).await;
  assert_eq!(
    run(&server, &mut writer, &["SET", "scope", "v"]).await,
    b"+OK\r\n"
  );
  let out = run(&server, &mut target, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$5\r\nscope\r\n"),
    "{}",
    text(&out)
  );
  assert_eq!(run(&server, &mut other, &["PING"]).await, b"+PONG\r\n");
}

#[hio::test]
async fn redirect_named_database_scope_separates_sibling_databases() {
  let fx = named_tracking_fixture().await;
  let source_id = encoding_core_id(0, 0, 1);
  let sibling_id = encoding_core_id(0, 0, 2);
  let same_scope_id = encoding_core_id(0, 0, 3);
  let writer_id = encoding_core_id(0, 0, 4);
  let mut source = login_session(&fx.core_a, source_id, &fx.user_a, "db-fixture").await;
  let mut sibling = login_session(&fx.core_a, sibling_id, &fx.user_b, "db-fixture").await;
  let mut same_scope = login_session(&fx.core_a, same_scope_id, &fx.user_a, "db-fixture").await;
  let mut writer = login_session(&fx.core_a, writer_id, &fx.user_a, "db-fixture").await;
  assert_eq!(source.org_id(), sibling.org_id());
  assert_ne!(source.database_id(), sibling.database_id());
  assert_eq!(source.database_id(), same_scope.database_id());

  let rejected = run(
    &fx.core_a,
    &mut source,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &sibling_id.to_string(),
    ],
  )
  .await;
  assert_eq!(rejected, REDIRECT_ERR);
  let accepted = run(
    &fx.core_a,
    &mut source,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &same_scope_id.to_string(),
    ],
  )
  .await;
  assert_eq!(accepted, b"+OK\r\n");

  run(&fx.core_a, &mut source, &["GET", "named"]).await;
  assert_eq!(
    run(&fx.core_a, &mut writer, &["SET", "named", "v"]).await,
    b"+OK\r\n"
  );
  let out = run(&fx.core_a, &mut same_scope, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$5\r\nnamed\r\n"),
    "{}",
    text(&out)
  );
  assert_eq!(run(&fx.core_a, &mut sibling, &["PING"]).await, b"+PONG\r\n");
}

#[hio::test]
async fn redirect_cross_core_verifies_target_core_and_scope() {
  let core_a = server_from(auth_default_nopass()).with_core_id(0);
  let core_b = server_from(auth_default_nopass()).with_core_id(1);
  core_a.link_mesh(&core_b);
  let source_id = encoding_core_id(0, 0, 1);
  let target_id = encoding_core_id(0, 1, 2);
  let pump_id = encoding_core_id(0, 1, 3);
  let writer_id = encoding_core_id(0, 0, 4);
  let exited_id = encoding_core_id(0, 1, 5);
  let pump2_id = encoding_core_id(0, 1, 6);
  let missing_id = encoding_core_id(0, 1, 999);
  let mut source = tracking_session(&core_a, source_id).await;
  let mut writer = tracking_session(&core_a, writer_id).await;
  let mut target = tracking_session(&core_b, target_id).await;
  let mut pump = tracking_session(&core_b, pump_id).await;
  let mut pump2 = tracking_session(&core_b, pump2_id).await;
  let exited = tracking_session(&core_b, exited_id).await;
  drop(exited);

  let out = run_with_pump(
    &core_a,
    &mut source,
    &core_b,
    &mut pump,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  for bad in [missing_id, exited_id] {
    let out = run_with_pump(
      &core_a,
      &mut source,
      &core_b,
      &mut pump,
      &["CLIENT", "TRACKING", "ON", "REDIRECT", &bad.to_string()],
    )
    .await;
    assert_eq!(out, REDIRECT_ERR, "bad cross-core redirect {bad}");
    let info = text(&run(&core_a, &mut source, &["CLIENT", "TRACKINGINFO"]).await);
    assert!(
      info.contains(&format!("$8\r\nredirect\r\n:{target_id}\r\n")),
      "rejected redirect changed config: {info}"
    );
  }

  run(&core_a, &mut source, &["GET", "xcore"]).await;
  assert_eq!(
    run(&core_a, &mut writer, &["SET", "xcore", "v"]).await,
    b"+OK\r\n"
  );
  let out = run(&core_b, &mut target, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$5\r\nxcore\r\n"),
    "{}",
    text(&out)
  );
  let _ = run(&core_b, &mut pump2, &["PING"]).await;
}

#[hio::test]
async fn redirect_cross_core_other_org_and_named_scope_reject() {
  let core_a = server_from(auth_two_org()).with_core_id(0);
  let core_b = server_from(auth_two_org()).with_core_id(1);
  core_a.link_mesh(&core_b);
  let source_id = encoding_core_id(0, 0, 1);
  let target_id = encoding_core_id(0, 1, 2);
  let other_id = encoding_core_id(0, 1, 3);
  let pump_id = encoding_core_id(0, 1, 4);
  let writer_id = encoding_core_id(0, 0, 5);
  let mut source = login_session(&core_a, source_id, "alice@acme", "secret").await;
  let mut target = login_session(&core_b, target_id, "alice@acme", "secret").await;
  let mut other = login_session(&core_b, other_id, "bob@globex", "secret").await;
  let mut pump = login_session(&core_b, pump_id, "alice@acme", "secret").await;
  let mut writer = login_session(&core_a, writer_id, "alice@acme", "secret").await;

  let ok = run_with_pump(
    &core_a,
    &mut source,
    &core_b,
    &mut pump,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(ok, b"+OK\r\n");
  run(&core_a, &mut source, &["GET", "orgk"]).await;
  let out = run_with_pump(
    &core_a,
    &mut source,
    &core_b,
    &mut pump,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &other_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, REDIRECT_ERR);
  assert_eq!(
    run(&core_a, &mut writer, &["SET", "orgk", "v"]).await,
    b"+OK\r\n"
  );
  let out = run(&core_b, &mut target, &["PING"]).await;
  assert!(out.starts_with(INVALIDATE_HEAD), "{}", text(&out));
  assert_eq!(run(&core_b, &mut other, &["PING"]).await, b"+PONG\r\n");

  let fx = named_tracking_fixture().await;
  let named_source = encoding_core_id(0, 0, 11);
  let named_target = encoding_core_id(0, 1, 12);
  let named_pump = encoding_core_id(0, 1, 13);
  let named_writer = encoding_core_id(0, 0, 14);
  let named_valid = encoding_core_id(0, 1, 15);
  let mut src = login_session(&fx.core_a, named_source, &fx.user_a, "db-fixture").await;
  let mut tgt = login_session(&fx.core_b, named_target, &fx.user_b, "db-fixture").await;
  let mut valid = login_session(&fx.core_b, named_valid, &fx.user_a, "db-fixture").await;
  let mut np = login_session(&fx.core_b, named_pump, &fx.user_a, "db-fixture").await;
  let mut nw = login_session(&fx.core_a, named_writer, &fx.user_a, "db-fixture").await;
  assert_eq!(src.org_id(), valid.org_id());
  assert_eq!(src.database_id(), valid.database_id());
  assert_eq!(src.database_id(), nw.database_id());
  let ok = run_with_pump(
    &fx.core_a,
    &mut src,
    &fx.core_b,
    &mut np,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &named_valid.to_string(),
    ],
  )
  .await;
  assert_eq!(ok, b"+OK\r\n");
  run(&fx.core_a, &mut src, &["GET", "namedk"]).await;
  let out = run_with_pump(
    &fx.core_a,
    &mut src,
    &fx.core_b,
    &mut np,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &named_target.to_string(),
    ],
  )
  .await;
  assert_eq!(out, REDIRECT_ERR);
  assert_eq!(
    run(&fx.core_a, &mut nw, &["SET", "namedk", "v"]).await,
    b"+OK\r\n"
  );
  assert_eq!(run(&fx.core_b, &mut tgt, &["PING"]).await, b"+PONG\r\n");
  let out = run(&fx.core_b, &mut valid, &["PING"]).await;
  assert!(
    out.starts_with(INVALIDATE_HEAD) && text(&out).contains("$6\r\nnamedk\r\n"),
    "{}",
    text(&out)
  );
}

#[hio::test]
async fn redirect_cross_core_target_disconnect_and_reauth_notify_source() {
  let fx = named_tracking_fixture().await;
  let source_id = encoding_core_id(0, 0, 21);
  let target_id = encoding_core_id(0, 1, 22);
  let pump_id = encoding_core_id(0, 1, 23);
  let writer_id = encoding_core_id(0, 0, 24);
  let writer_b_id = encoding_core_id(0, 0, 25);
  let mut source = login_session(&fx.core_a, source_id, &fx.user_a, "db-fixture").await;
  let mut target = login_session(&fx.core_b, target_id, &fx.user_a, "db-fixture").await;
  let mut pump = login_session(&fx.core_b, pump_id, &fx.user_a, "db-fixture").await;
  let mut writer = login_session(&fx.core_a, writer_id, &fx.user_a, "db-fixture").await;
  let mut writer_b = login_session(&fx.core_a, writer_b_id, &fx.user_b, "db-fixture").await;
  let out = run_with_pump(
    &fx.core_a,
    &mut source,
    &fx.core_b,
    &mut pump,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  run(&fx.core_a, &mut source, &["GET", "rk"]).await;

  // A write into another logical database must not reach the redirected target.
  run(&fx.core_a, &mut writer, &["SELECT", "1"]).await;
  assert_eq!(
    run(&fx.core_a, &mut writer, &["SET", "rk", "other"]).await,
    b"+OK\r\n"
  );
  assert_eq!(run(&fx.core_b, &mut target, &["PING"]).await, b"+PONG\r\n");
  run(&fx.core_a, &mut writer, &["SELECT", "0"]).await;

  // Reauthentication to a sibling named database invalidates the redirect.
  let reauth = run(&fx.core_b, &mut target, &["AUTH", &fx.user_b, "db-fixture"]).await;
  assert_eq!(reauth, b"+OK\r\n");
  assert_eq!(run(&fx.core_b, &mut target, &["PING"]).await, b"+PONG\r\n");
  assert_eq!(
    run(&fx.core_a, &mut writer, &["SET", "rk", "v"]).await,
    b"+OK\r\n"
  );
  let _ = run(&fx.core_b, &mut pump, &["PING"]).await;
  let out = run(&fx.core_a, &mut source, &["PING"]).await;
  let body = text(&out);
  assert!(
    body.starts_with(&format!(
      ">2\r\n$21\r\ntracking-redir-broken\r\n:{target_id}\r\n"
    )),
    "{body}"
  );
  assert!(body.ends_with("+PONG\r\n"), "{body}");

  // A fresh redirect to the target in its new data scope works, then dropping
  // the target stops delivery and reports broken once a write is routed.
  assert_eq!(
    run(&fx.core_a, &mut source, &["AUTH", &fx.user_b, "db-fixture"]).await,
    b"+OK\r\n"
  );
  let out = run_with_pump(
    &fx.core_a,
    &mut source,
    &fx.core_b,
    &mut pump,
    &[
      "CLIENT",
      "TRACKING",
      "ON",
      "REDIRECT",
      &target_id.to_string(),
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  run(&fx.core_a, &mut source, &["GET", "gone"]).await;
  drop(target);
  assert_eq!(
    run(&fx.core_a, &mut writer_b, &["SET", "gone", "v"]).await,
    b"+OK\r\n"
  );
  let _ = run(&fx.core_b, &mut pump, &["PING"]).await;
  let out = run(&fx.core_a, &mut source, &["PING"]).await;
  let body = text(&out);
  assert!(
    body.starts_with(&format!(
      ">2\r\n$21\r\ntracking-redir-broken\r\n:{target_id}\r\n"
    )),
    "{body}"
  );
  assert!(body.ends_with("+PONG\r\n"), "{body}");
}
