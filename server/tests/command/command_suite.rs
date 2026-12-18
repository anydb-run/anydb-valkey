//! RESP command dispatch, multi-org authentication and ACL enforcement.

use anydb_base::{AuthCredential, DatabaseId, OrgId, RoleId};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{AclPolicy, SessionControl, ValkeySession};
use hipstr::LocalHipStr;

use crate::support::{
  command::{run, run_owned, text},
  snapshot::{auth, server, server_from},
};

fn open_session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 41, [5; 16], 0)
}

#[test]
fn hello_negotiates_resp3_and_resp2() {
  let server = server();
  let mut session = open_session();
  let (out, control) = run(&server, &mut session, &["HELLO", "3"]);
  assert_eq!(control, SessionControl::Continue);
  assert!(out.starts_with(b"%"));
  assert_eq!(session.version, RespVersion::Resp3);
  let body = text(&out);
  assert!(body.contains("proto"));
  assert!(body.contains("server"));
  let (out, _) = run(&server, &mut session, &["HELLO", "2"]);
  assert!(out.starts_with(b"*"));
  assert_eq!(session.version, RespVersion::Resp2);
  let (out, _) = run(&server, &mut session, &["HELLO", "9"]);
  assert!(text(&out).starts_with("-NOPROTO"));
}

#[test]
fn ping_and_select_signed_index() {
  let server = server();
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["PING"]);
  assert_eq!(out, b"+PONG\r\n");
  let (out, _) = run(&server, &mut session, &["PING", "hi"]);
  assert_eq!(out, b"$2\r\nhi\r\n");
  let (out, _) = run(&server, &mut session, &["SELECT", "9223372036854775807"]);
  assert_eq!(out, b"+OK\r\n");
  assert_eq!(session.db_id, DatabaseId::new(i64::MAX as u64));
  // The sparse database space covers the whole `u64` range, so the maximum
  // identifier is a valid index.
  let (out, _) = run(&server, &mut session, &["SELECT", "18446744073709551615"]);
  assert_eq!(out, b"+OK\r\n");
  assert_eq!(session.db_id, DatabaseId::new(u64::MAX));
  // A negative index is a well-formed request the runtime rejects.
  let (out, _) = run(&server, &mut session, &["SELECT", "-1"]);
  assert_eq!(text(&out), "-ERR DB index is out of range\r\n");
  assert_eq!(session.db_id, DatabaseId::new(u64::MAX));
}

#[test]
fn multi_keeps_a_negative_select_queued_without_marking_the_transaction_dirty() {
  let server = server();
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["MULTI"]);
  assert_eq!(out, b"+OK\r\n");
  // A negative `SELECT` is syntactically valid, so queueing it must not mark
  // the transaction dirty; the replay reports the out-of-range error instead.
  let (out, _) = run(&server, &mut session, &["SELECT", "-1"]);
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run(&server, &mut session, &["EXEC"]);
  let body = text(&out);
  assert!(!body.starts_with("-EXECABORT"), "unexpected abort: {body}");
  assert!(body.contains("-ERR DB index is out of range"));
  assert_eq!(session.db_id, DatabaseId::new(0));
}

#[test]
fn auth_supports_user_at_org_and_org_colon_password() {
  let server = server_from(auth(&[]));
  let mut session = open_session();
  let (out, control) = run(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  assert_eq!(control, SessionControl::Continue);
  let identity = session.identity.as_ref().expect("authenticated");
  assert_eq!(identity.org_id, OrgId::new(7));
  assert_eq!(identity.role_name.as_str(), "alice");
  let (out, _) = run(&server, &mut session, &["AUTH", "alice@acme", "wrong"]);
  assert!(text(&out).starts_with("-WRONGPASS"));

  let mut default_session = open_session();
  let (out, _) = run(&server, &mut default_session, &["AUTH", "acme:secret"]);
  assert_eq!(out, b"+OK\r\n");
  let identity = default_session.identity.as_ref().expect("default login");
  assert_eq!(identity.org_id, OrgId::new(7));
  assert_eq!(identity.role_name.as_str(), "default");
}

#[test]
fn sni_routes_above_the_org_hint() {
  let server = server_from(auth(&[]));
  let mut session = open_session();
  session.is_tls = true;
  session.sni = Some(LocalHipStr::from("acme.example.com"));
  let (out, _) = run(&server, &mut session, &["AUTH", "wrong:secret"]);
  assert_eq!(out, b"+OK\r\n");
  let identity = session.identity.as_ref().expect("sni login");
  assert_eq!(identity.org_id, OrgId::new(7));
}

#[test]
fn acl_enforces_key_pattern_and_command_category() {
  let server = server_from(auth(&["~allowed:*", "-@all", "+@read", "-@dangerous"]));
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut session, &["GET", "allowed:1"]);
  assert!(
    !text(&out).starts_with("-NOPERM"),
    "allowed key must pass, got {}",
    text(&out)
  );
  let (out, _) = run(&server, &mut session, &["GET", "denied:1"]);
  assert!(text(&out).starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["SET", "allowed:1", "value"]);
  assert!(text(&out).starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["FLUSHALL"]);
  assert!(text(&out).starts_with("-NOPERM"));
}

#[test]
fn acl_administration_command_work() {
  let server = server_from(auth(&[]));
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["ACL", "WHOAMI"]);
  assert!(text(&out).starts_with("-NOAUTH"));
  let (out, _) = run(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut session, &["ACL", "WHOAMI"]);
  assert_eq!(out, b"$5\r\nalice\r\n");
  let (out, _) = run(
    &server,
    &mut session,
    &["ACL", "SETUSER", "bob", "~bob:*", "+@read"],
  );
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut session, &["ACL", "LIST"]);
  let body = text(&out);
  assert!(body.contains("user bob"));
  let (out, _) = run(&server, &mut session, &["ACL", "CAT"]);
  let body = text(&out);
  assert!(body.contains("read"));
  let (out, _) = run(&server, &mut session, &["ACL", "CAT", "read"]);
  let body = text(&out);
  assert!(body.contains("GET"));
  let (out, _) = run(&server, &mut session, &["ACL", "DELUSER", "bob"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(
    &server,
    &mut session,
    &["ACL", "SETUSER", "bob", "not-a-clause"],
  );
  assert!(text(&out).starts_with("-ERR"));
  // Restricting the authenticated user closes the ACL surface for it: the
  // admin command is no longer reachable after the policy swap.
  let (out, _) = run(
    &server,
    &mut session,
    &["ACL", "SETUSER", "alice", "~app:*", "-@all", "+@read"],
  );
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut session, &["GET", "app:1"]);
  assert!(
    !text(&out).starts_with("-NOPERM"),
    "allowed key must pass, got {}",
    text(&out)
  );
  let (out, _) = run(&server, &mut session, &["GET", "other:1"]);
  assert!(text(&out).starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["SET", "app:1", "value"]);
  assert!(text(&out).starts_with("-NOPERM"));
  let (out, _) = run(&server, &mut session, &["ACL", "SETUSER", "alice", "+@all"]);
  assert!(text(&out).starts_with("-NOPERM"));
}

#[test]
fn client_command_and_kill() {
  let server = server();
  let mut session = open_session();
  let id = session.client_id;
  let (out, _) = run(&server, &mut session, &["CLIENT", "SETNAME", "app"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut session, &["CLIENT", "GETNAME"]);
  assert_eq!(out, b"$3\r\napp\r\n");
  let (out, _) = run(&server, &mut session, &["CLIENT", "ID"]);
  assert!(text(&out).starts_with(':'));
  let (out, _) = run(&server, &mut session, &["CLIENT", "LIST"]);
  assert!(text(&out).contains("name=app"));
  let arg_li = vec![
    b"CLIENT".to_vec(),
    b"KILL".to_vec(),
    b"ID".to_vec(),
    id.to_string().into_bytes(),
  ];
  let (out, control) = run_owned(&server, &mut session, &arg_li);
  assert_eq!(out, b":1\r\n");
  assert_eq!(control, SessionControl::Close);
  let (out, _) = run(&server, &mut session, &["CLIENT", "SETNAME", "bad name"]);
  assert!(text(&out).starts_with("-ERR"));
}

#[test]
fn command_and_info_introspection() {
  let server = server();
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["COMMAND", "COUNT"]);
  assert!(text(&out).starts_with(':'));
  let (out, _) = run(&server, &mut session, &["COMMAND", "DOCS", "GET"]);
  assert!(text(&out).contains("summary"));
  let (out, _) = run(&server, &mut session, &["COMMAND", "INFO", "GET"]);
  assert!(text(&out).starts_with('*'));
  let (out, _) = run(&server, &mut session, &["INFO"]);
  let body = text(&out);
  assert!(body.contains("redis_version"));
  assert!(body.contains("role:master"));
}

#[test]
fn acl_policy_round_trips_through_acl_record() {
  let mut policy = AclPolicy::default();
  policy.apply_clause(b"~app:*").expect("key clause");
  policy.apply_clause(b"+@read").expect("category clause");
  policy.apply_clause(b"-@dangerous").expect("deny clause");
  let record_li = policy.record_li(OrgId::new(7), RoleId::new(11), &AuthCredential::None);
  let restored = AclPolicy::try_from_record_li(&record_li).expect("record roundtrip");
  assert!(restored.allows_key(b"app:1"));
  assert!(!restored.allows_key(b"other:1"));
  assert!(restored.allows_command(b"GET"));
  assert!(!restored.allows_command(b"FLUSHALL"));

  let mut deny_only = AclPolicy::default();
  deny_only
    .apply_clause(b"-@dangerous")
    .expect("deny category");
  assert!(deny_only.allows_command(b"GET"));
  assert!(!deny_only.allows_command(b"FLUSHALL"));

  let mut key_literal = AclPolicy::default();
  key_literal
    .apply_clause(b"~!secret:*")
    .expect("literal key glob");
  // `~!pattern` is a literal key glob in Valkey 9.2.1, not a negation.
  assert!(key_literal.allows_key(b"!secret:1"));
  assert!(!key_literal.allows_key(b"secret:1"));
}

#[test]
fn unknown_command_and_malformed_core_command() {
  let server = server();
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["NOPE"]);
  assert!(text(&out).starts_with("-ERR unknown command"));
  let (out, _) = run(&server, &mut session, &["AUTH"]);
  assert!(text(&out).starts_with("-ERR"));
}

#[test]
fn echo_round_trips_and_rejects_extra_arguments() {
  let server = server();
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["ECHO", "hi"]);
  assert_eq!(out, b"$2\r\nhi\r\n");
  let (out, _) = run(&server, &mut session, &["ECHO"]);
  assert!(text(&out).starts_with("-ERR"));
}

#[test]
fn info_only_emits_the_requested_section() {
  let server = server();
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["INFO", "clients"]);
  let body = text(&out);
  assert!(body.contains("# Clients"), "{body}");
  assert!(!body.contains("# Server"), "{body}");
  let (out, _) = run(&server, &mut session, &["INFO", "server"]);
  let body = text(&out);
  assert!(body.contains("valkey_version:9.2.1"), "{body}");
  assert!(!body.contains("# Clients"), "{body}");
}

#[test]
fn command_info_keeps_a_null_slot_for_unknown_names() {
  let server = server();
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["COMMAND", "INFO", "NOSUCHCOMMAND"]);
  assert_eq!(out, b"*1\r\n$-1\r\n");
}

#[test]
fn command_docs_reports_the_static_group() {
  let server = server();
  let mut session = open_session();
  let (out, _) = run(&server, &mut session, &["COMMAND", "DOCS", "GET"]);
  let body = text(&out);
  assert!(
    body.contains("$3\r\nget\r\n") || body.contains("GET"),
    "{body}"
  );
  assert!(body.contains("group"), "{body}");
  assert!(body.contains("arity"), "{body}");
}
