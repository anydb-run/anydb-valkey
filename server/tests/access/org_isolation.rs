//! Org isolation of `MONITOR`, `SLOWLOG` and `ACL LOG`, binary-safe ACL
//! patterns, transactional `HELLO` and conflict classification regressions.

use std::rc::Rc;

use anydb_base::{AuthCredential, OrgId, RoleId};
use anydb_kv::KvError;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{AclPolicy, ValkeyAuth, ValkeySession};
use hipstr::LocalHipStr;

use crate::support::{
  cluster::{attach, new_cluster, org_store},
  command::{run, text},
  snapshot::{MockServer, ORG, USER, auth_two_org, server_from, snapshot},
};

fn login(server: &MockServer, user: &str, client_id: u64) -> ValkeySession {
  let mut session = ValkeySession::new(RespVersion::Resp2, client_id, [3; 16], 0);
  let (out, _) = run(server, &mut session, &["AUTH", user, "secret"]);
  assert_eq!(
    out,
    b"+OK\r\n",
    "login of {user} failed: {}",
    String::from_utf8_lossy(&out)
  );
  session
}

/// Restricts one session to the given key prefix while keeping every command.
fn restrict_keys(session: &mut ValkeySession, prefix: &str) {
  session.policy = AclPolicy::default();
  session
    .policy
    .apply_clause(b"resetkeys")
    .expect("reset key rules");
  session
    .policy
    .apply_clause(format!("~{prefix}*").as_bytes())
    .expect("key pattern");
}

#[test]
fn monitor_streams_never_cross_a_org_boundary() {
  let server = server_from(auth_two_org());
  let mut watcher = login(&server, "alice@acme", 21);
  let mut other = login(&server, "bob@globex", 22);
  let (out, _) = run(&server, &mut watcher, &["MONITOR"]);
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run(&server, &mut other, &["ECHO", "globex-token"]);
  assert_eq!(out, b"$12\r\nglobex-token\r\n");
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(
    !text(&out).contains("globex-token"),
    "a foreign org command leaked into MONITOR: {}",
    text(&out)
  );

  let (out, _) = run(&server, &mut watcher, &["ECHO", "acme-token"]);
  let body = text(&out);
  assert!(body.starts_with("$10\r\nacme-token"), "{body}");
  // The line of the watcher's own command is drained with its reply.
  assert!(
    body.contains("\"ECHO\" \"acme-token\""),
    "the own org command is missing from MONITOR: {body}"
  );
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  assert!(
    !text(&out).contains("globex-token"),
    "a foreign org leak reappeared: {}",
    text(&out)
  );
}

#[test]
fn monitor_hides_credential_writes() {
  let server = server_from(auth_two_org());
  let mut watcher = login(&server, "alice@acme", 31);
  let mut admin = login(&server, "alice@acme", 32);
  let (out, _) = run(&server, &mut watcher, &["MONITOR"]);
  assert_eq!(out, b"+OK\r\n");

  let _ = run(
    &server,
    &mut admin,
    &[
      "ACL",
      "SETUSER",
      "spy",
      "on",
      ">plaintext-secret",
      "~*",
      "+@all",
    ],
  );
  let (out, _) = run(&server, &mut watcher, &["PING"]);
  let body = text(&out);
  assert!(
    !body.contains("plaintext-secret"),
    "MONITOR leaked a plaintext password: {body}"
  );
  assert!(
    !body.contains("ACL"),
    "MONITOR leaked an ACL SETUSER line: {body}"
  );
}

#[test]
fn slowlog_rings_are_per_org() {
  let server = server_from(auth_two_org());
  let mut acme = login(&server, "alice@acme", 41);
  let mut globex = login(&server, "bob@globex", 42);
  server.slowlog_record(&acme, &[b"SET".to_vec(), b"acme-slow-key".to_vec()], 20_000);
  server.slowlog_record(
    &globex,
    &[b"SET".to_vec(), b"globex-slow-key".to_vec()],
    20_000,
  );

  let (out, _) = run(&server, &mut acme, &["SLOWLOG", "LEN"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut acme, &["SLOWLOG", "GET", "-1"]);
  let body = text(&out);
  assert!(body.contains("acme-slow-key"), "{body}");
  assert!(!body.contains("globex-slow-key"), "{body}");

  let (out, _) = run(&server, &mut globex, &["SLOWLOG", "GET", "-1"]);
  let body = text(&out);
  assert!(body.contains("globex-slow-key"), "{body}");
  assert!(!body.contains("acme-slow-key"), "{body}");

  let (out, _) = run(&server, &mut acme, &["SLOWLOG", "RESET"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut acme, &["SLOWLOG", "LEN"]);
  assert_eq!(out, b":0\r\n");
  let (out, _) = run(&server, &mut globex, &["SLOWLOG", "LEN"]);
  assert_eq!(out, b":1\r\n");
}

#[test]
fn acl_log_entries_are_per_org() {
  let server = server_from(auth_two_org());
  let mut acme = login(&server, "alice@acme", 51);
  let mut globex = login(&server, "bob@globex", 52);
  restrict_keys(&mut acme, "acme-ok:");
  restrict_keys(&mut globex, "globex-ok:");

  let (out, _) = run(&server, &mut acme, &["GET", "acme-denied-key"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut globex, &["GET", "globex-denied-key"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));

  let (out, _) = run(&server, &mut acme, &["ACL", "LOG"]);
  let body = text(&out);
  assert!(body.contains("acme-denied-key"), "{body}");
  assert!(!body.contains("globex-denied-key"), "{body}");

  let (out, _) = run(&server, &mut globex, &["ACL", "LOG"]);
  let body = text(&out);
  assert!(body.contains("globex-denied-key"), "{body}");
  assert!(!body.contains("acme-denied-key"), "{body}");

  let (out, _) = run(&server, &mut acme, &["ACL", "LOG", "RESET"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut acme, &["ACL", "LOG"]);
  assert_eq!(out, b"*0\r\n");
  let (out, _) = run(&server, &mut globex, &["ACL", "LOG"]);
  assert!(text(&out).contains("globex-denied-key"));
}

#[test]
fn binary_acl_key_and_channel_patterns_round_trip() {
  let raw_key = b"~k:\xff\xfe".to_vec();
  let raw_channel = b"&ch:\x80".to_vec();
  let mut policy = AclPolicy::default();
  policy.apply_clause(&raw_key).expect("binary key pattern");
  policy
    .apply_clause(&raw_channel)
    .expect("binary channel pattern");

  let record_li = policy.record_li(OrgId::new(1), RoleId::new(1), &AuthCredential::None);
  let mut replayed = AclPolicy::default();
  for record in &record_li {
    if record.pattern.starts_with('~') || record.pattern.starts_with('&') {
      assert!(
        !record.pattern.contains('\u{FFFD}'),
        "persisted pattern lost its bytes: {}",
        record.pattern
      );
      replayed
        .apply_clause(record.pattern.as_bytes())
        .expect("replayed pattern");
    }
  }
  assert!(replayed.allows_key(b"k:\xff\xfe"));
  assert!(!replayed.allows_key(b"k:\xff\xfd"));
  assert!(replayed.allows_channel(b"ch:\x80"));
}

#[test]
fn failed_hello_keeps_the_current_dialect_and_client_name() {
  let server = server_from(auth_two_org());
  let mut session = ValkeySession::new(RespVersion::Resp2, 61, [4; 16], 0);
  let (out, _) = run(
    &server,
    &mut session,
    &[
      "HELLO",
      "3",
      "AUTH",
      "alice@acme",
      "wrong-password",
      "SETNAME",
      "pending",
    ],
  );
  assert!(text(&out).starts_with("-WRONGPASS"), "{}", text(&out));
  assert_eq!(session.version, RespVersion::Resp2);
  assert!(session.client_name.is_none());
  assert!(!session.authenticated());

  let (out, _) = run(
    &server,
    &mut session,
    &[
      "HELLO",
      "3",
      "AUTH",
      "alice@acme",
      "secret",
      "SETNAME",
      "committed",
    ],
  );
  assert!(text(&out).starts_with('%'), "{}", text(&out));
  assert_eq!(session.version, RespVersion::Resp3);
  assert_eq!(
    session.client_name.as_ref().map(LocalHipStr::as_str),
    Some("committed")
  );
}

#[test]
fn transport_and_region_failures_are_not_replayed_as_conflicts() {
  let cluster = new_cluster();
  let auth = ValkeyAuth::with_tikv_node(8, org_store(&cluster, "valkey"), 1, 0)
    .expect("auth plane")
    .with_default_org(ORG);
  auth.install_snapshot(snapshot(&[])).expect("seed snapshot");
  let server = attach(&cluster, Rc::new(auth), "valkey");
  let mut session = login(&server, USER, 71);

  cluster.inject_prewrite_error(KvError::RegionError("stale route"));
  let (out, _) = run(&server, &mut session, &["SET", "k", "v"]);
  assert!(
    text(&out).starts_with('-'),
    "a router error must surface instead of replaying: {}",
    text(&out)
  );
  assert_eq!(
    cluster.prewrite_call_cnt(),
    1,
    "a transport or region failure must not be replayed by the command layer"
  );
}
