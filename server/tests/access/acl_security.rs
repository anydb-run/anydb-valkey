//! Authentication, command-ACL, host, sanitizing and lease regression suites.

use std::rc::Rc;

use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, InlineOutcome, ProtocolServerSpi};
use anydb_usage::channel;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{AclPolicy, Error, SessionControl, ValkeyIdle, ValkeySession};
use hio_sync::AbortSource;

use crate::support::{
  block_on, command,
  command::{run_owned, text},
  snapshot::{MockServer, ORG, USER, auth, auth_plane, auth_with_limit, server_from, snapshot},
};

fn open_session() -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, 41, [5; 16], 0)
}

fn run(server: &MockServer, session: &mut ValkeySession, arg_li: &[&str]) -> Vec<u8> {
  command::run(server, session, arg_li).0
}

fn authenticate(server: &MockServer) -> ValkeySession {
  let mut session = open_session();
  let out = run(server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  session
}

fn policy(clause_li: &[&[u8]]) -> AclPolicy {
  let mut policy = AclPolicy::default();
  for clause in clause_li {
    policy.apply_clause(clause).expect("clause");
  }
  policy
}

/// Parks one session with the policy it currently carries.
fn park_idle(session: ValkeySession) -> ValkeyIdle {
  let policy = Rc::new(session.policy.clone());
  ValkeyIdle::new(session, policy, None)
}

#[test]
fn core_and_admin_commands_are_subject_to_the_command_acl() {
  let server = server_from(auth(&["-@all", "+@read"]));
  let mut session = authenticate(&server);
  for arg_li in [
    &["ACL", "WHOAMI"][..],
    &["ACL", "LIST"][..],
    &["CLIENT", "ID"][..],
    &["COMMAND", "COUNT"][..],
    &["INFO"][..],
    &["PING"][..],
    &["PING", "hi"][..],
    &["SELECT", "1"][..],
    &["ECHO", "hi"][..],
    &["FLUSHALL"][..],
    &["CONFIG", "GET", "maxmemory"][..],
  ] {
    let out = run(&server, &mut session, arg_li);
    assert!(
      text(&out).starts_with("-NOPERM"),
      "{arg_li:?} must be denied, got {}",
      text(&out)
    );
  }
  let out = run(&server, &mut session, &["GET", "app:1"]);
  assert!(
    !text(&out).starts_with("-NOPERM"),
    "a read command must pass the command ACL, got {}",
    text(&out)
  );
}

#[test]
fn acl_setuser_cannot_escalate_a_restricted_user() {
  let server = server_from(auth(&["-@all", "+@read"]));
  let mut session = authenticate(&server);
  let out = run(
    &server,
    &mut session,
    &["ACL", "SETUSER", "alice", "+@all", "~*"],
  );
  assert!(text(&out).starts_with("-NOPERM"));
  assert!(!session.policy.allows_command(b"FLUSHALL"));
  let out = run(&server, &mut session, &["FLUSHALL"]);
  assert!(text(&out).starts_with("-NOPERM"));
}

#[test]
fn acl_setuser_rejects_deprecated_sanitize_payload_clauses() {
  let server = server_from(auth(&["+@all"]));
  let mut session = authenticate(&server);
  for clause in ["sanitize-payload", "skip-sanitize-payload"] {
    let out = run(
      &server,
      &mut session,
      &["ACL", "SETUSER", "bob", "on", ">secret", clause],
    );
    assert!(
      text(&out).starts_with('-'),
      "deprecated clause {clause} must be rejected, got {}",
      text(&out)
    );
  }
}

#[test]
fn subcommand_acl_rules_are_enforced() {
  let server = server_from(auth(&["+@all", "-acl|setuser"]));
  let mut session = authenticate(&server);
  let out = run(&server, &mut session, &["ACL", "WHOAMI"]);
  assert_eq!(out, b"$5\r\nalice\r\n");
  let out = run(
    &server,
    &mut session,
    &["ACL", "SETUSER", "bob", "~bob:*", "+@read"],
  );
  assert!(text(&out).starts_with("-NOPERM"));
  let out = run(&server, &mut session, &["ACL", "LIST"]);
  assert!(text(&out).starts_with('*'));
}

#[test]
fn command_rules_follow_declared_order() {
  let deny_then_allow = policy(&[b"-@read", b"+get"]);
  assert!(deny_then_allow.allows_command(b"GET"));
  let allow_then_deny = policy(&[b"+get", b"-@read"]);
  assert!(!allow_then_deny.allows_command(b"GET"));
  let ordered = policy(&[b"+@all", b"-acl|setuser"]);
  assert!(ordered.allows_command(b"ACL"));
  assert!(ordered.allows_command_sub(b"ACL", Some(b"WHOAMI")));
  assert!(!ordered.allows_command_sub(b"ACL", Some(b"SETUSER")));
  let restore = policy(&[b"-@all", b"+acl|setuser"]);
  assert!(restore.allows_command_sub(b"ACL", Some(b"setuser")));
  assert!(!restore.allows_command_sub(b"ACL", Some(b"WHOAMI")));
}

#[test]
fn noauth_gate_covers_every_command_except_auth_quit_and_hello_auth() {
  let server = server_from(auth(&[]));
  let mut session = open_session();
  session.auth_required = true;
  for arg_li in [
    &["PING"][..],
    &["ECHO", "hi"][..],
    &["GET", "key"][..],
    &["ACL", "WHOAMI"][..],
    &["HELLO", "3"][..],
    &["SELECT", "1"][..],
  ] {
    let out = run(&server, &mut session, arg_li);
    assert_eq!(out, b"-NOAUTH Authentication required.\r\n", "{arg_li:?}");
  }
  let (out, control) = run_owned(&server, &mut session, &[b"QUIT".to_vec()]);
  assert_eq!(out, b"+OK\r\n");
  assert_eq!(control, SessionControl::Close);

  let mut hello_session = open_session();
  hello_session.auth_required = true;
  let out = run(
    &server,
    &mut hello_session,
    &["HELLO", "3", "AUTH", "alice@acme", "secret"],
  );
  assert!(out.starts_with(b"%"));
  assert!(hello_session.authenticated());
  let out = run(&server, &mut hello_session, &["PING"]);
  assert_eq!(out, b"+PONG\r\n");

  let mut auth_session = open_session();
  auth_session.auth_required = true;
  let out = run(
    &server,
    &mut auth_session,
    &["AUTH", "alice@acme", "secret"],
  );
  assert_eq!(out, b"+OK\r\n");
}

#[test]
fn ipv4_mapped_peers_reach_the_same_host_rules() {
  let allow_lan = policy(&[b"host:10.0.0.0/8"]);
  assert!(allow_lan.allows_host(Some("10.1.2.3")));
  assert!(allow_lan.allows_host(Some("::ffff:10.1.2.3")));
  assert!(!allow_lan.allows_host(Some("::ffff:11.0.0.1")));

  let deny_loopback = policy(&[b"!host:::ffff:127.0.0.1"]);
  assert!(!deny_loopback.allows_host(Some("127.0.0.1")));
  assert!(deny_loopback.allows_host(Some("::1")));

  let mapped_cidr = policy(&[b"host:::ffff:10.0.0.0/104"]);
  assert!(mapped_cidr.allows_host(Some("10.5.6.7")));
  assert!(!mapped_cidr.allows_host(Some("11.5.6.7")));

  let deny_mapped_cidr = policy(&[b"!host:::ffff:10.0.0.0/104"]);
  assert!(!deny_mapped_cidr.allows_host(Some("10.5.6.7")));
  assert!(deny_mapped_cidr.allows_host(Some("11.5.6.7")));
}

#[test]
fn host_rules_match_cidr_literal_and_folded_glob_without_reparsing() {
  let cidr = policy(&[b"host:192.168.0.0/16"]);
  assert!(cidr.allows_host(Some("192.168.1.9")));
  assert!(cidr.allows_host(Some("::ffff:192.168.1.9")));
  assert!(!cidr.allows_host(Some("10.0.0.1")));

  let literal = policy(&[b"host:2001:db8::1"]);
  assert!(literal.allows_host(Some("2001:db8:0::1")));
  assert!(!literal.allows_host(Some("2001:db8::2")));

  let glob = policy(&[b"host:LOCAL*"]);
  assert!(glob.allows_host(Some("localhost")));
  assert!(!glob.allows_host(Some("remotehost")));

  // An out-of-range prefix is rejected at clause time, so it can never
  // degrade into a wildcard rule that grants access.
  let mut malformed = AclPolicy::default();
  assert!(malformed.apply_clause(b"host:10.0.0.0/999").is_err());
}

#[test]
fn resolve_with_host_accepts_a_mapped_ipv4_peer() {
  let auth = auth(&["host:10.0.0.0/8"]);
  let source = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: USER,
    database_name: "0",
    org_hint: Some(ORG),
    sni_host: None,
    is_tls: false,
    default_org: None,
  };
  assert!(
    block_on(auth.resolve_with_host(
      &req,
      Some("::ffff:10.1.2.3"),
      TimeoutBudget::empty(),
      &source.token()
    ))
    .is_ok()
  );
  assert!(
    block_on(auth.resolve_with_host(
      &req,
      Some("192.168.1.10"),
      TimeoutBudget::empty(),
      &source.token()
    ))
    .is_err()
  );
}

#[test]
fn key_globs_are_case_sensitive() {
  let upper = policy(&[b"~APP:*"]);
  assert!(upper.allows_key(b"APP:1"));
  assert!(!upper.allows_key(b"app:1"));
  let lower = policy(&[b"~app:*"]);
  assert!(lower.allows_key(b"app:1"));
  assert!(!lower.allows_key(b"APP:1"));
}

#[test]
fn malformed_acl_clauses_are_rejected() {
  let mut policy = AclPolicy::default();
  for clause in [
    &b"~"[..],
    &b"host:"[..],
    &b"!host:"[..],
    &b"+"[..],
    &b"-"[..],
    &b"-acl|"[..],
    &b"+acl|setuser|extra"[..],
    &b"~app\nvalue"[..],
    &b"host:10.0.0.0/8\r"[..],
    &b"+get\0"[..],
  ] {
    assert!(
      policy.apply_clause(clause).is_err(),
      "{:?} must be rejected",
      String::from_utf8_lossy(clause)
    );
  }
}

#[test]
fn acl_setuser_rejects_control_bytes_in_every_clause() {
  let auth = auth(&[]);
  assert!(
    auth
      .set_user("acme", "bob", &[b">pass\nword".to_vec()])
      .is_err()
  );
  assert!(auth.user("acme", "bob").is_none());
}

#[test]
fn control_bytes_in_login_tokens_are_rejected_without_dropping_the_client() {
  let server = server_from(auth(&[]));
  let mut session = open_session();
  assert!(
    text(&run(
      &server,
      &mut session,
      &["AUTH", "alice\n@acme", "secret"]
    ))
    .starts_with("-WRONGPASS")
  );
  assert!(text(&run(&server, &mut session, &["AUTH", "ac\rme:secret"])).starts_with("-WRONGPASS"));
  assert!(
    text(&run(
      &server,
      &mut session,
      &["HELLO", "3", "AUTH", "alice\0@acme", "secret"]
    ))
    .starts_with("-WRONGPASS")
  );
  let out = run(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
}

#[test]
fn noperm_frames_sanitize_control_bytes_in_command_names() {
  let server = server_from(auth(&["-@all", "+@read"]));
  let mut session = authenticate(&server);
  let (out, _) = run_owned(
    &server,
    &mut session,
    &[b"BAD\r\nX".to_vec(), b"key".to_vec()],
  );
  let body = text(&out);
  assert!(body.starts_with("-NOPERM"));
  assert!(body.ends_with("\r\n"));
  assert!(body.contains("BAD??X"), "got {body}");
  assert_eq!(body.matches("\r\n").count(), 1);
}

#[test]
fn acl_list_renders_subcommand_and_host_rules() {
  let policy = policy(&[
    b"~app:*",
    b"+get",
    b"-acl|setuser",
    b"host:10.0.0.0/8",
    b"!host:::ffff:127.0.0.1",
  ]);
  let line = policy.render("alice", true);
  assert!(line.contains("+GET"), "{line}");
  assert!(line.contains("-ACL|SETUSER"), "{line}");
  assert!(line.contains("host:10.0.0.0/8"), "{line}");
  assert!(line.contains("!host:::ffff:127.0.0.1"), "{line}");
}

#[test]
fn acl_records_round_trip_ordered_command_and_host_rules() {
  let policy = policy(&[
    b"~app:*",
    b"+get",
    b"-@read",
    b"-acl|setuser",
    b"host:10.0.0.0/8",
  ]);
  let record_li = policy.record_li(OrgId::new(7), RoleId::new(11), &AuthCredential::None);
  let restored = AclPolicy::try_from_record_li(&record_li).expect("record roundtrip");
  assert!(!restored.allows_command(b"GET"));
  assert!(!restored.allows_command_sub(b"ACL", Some(b"SETUSER")));
  assert!(restored.allows_host(Some("10.1.1.1")));
  assert!(restored.allows_key(b"app:1"));
  assert!(!restored.allows_key(b"other:1"));
}

#[test]
fn invalid_persisted_acl_clause_rejects_the_snapshot() {
  let auth = auth_plane(8).with_default_org(ORG);
  let err = auth
    .install_snapshot(snapshot(&["~allowed:*", "bogus-clause"]))
    .expect_err("an unknown persisted ACL clause must be rejected");
  assert!(matches!(err, Error::Protocol(_)), "{err}");
  assert!(auth.get_user(ORG, USER).expect("resident lookup").is_none());
}

#[test]
fn rejected_reload_keeps_the_previous_binding_and_runtime_override() {
  let auth = auth_plane(8).with_default_org(ORG);
  auth
    .install_snapshot(snapshot(&["~allowed:*"]))
    .expect("valid ACL snapshot");
  auth
    .set_user(ORG, "bob", &[b"~runtime:*".to_vec(), b"+@read".to_vec()])
    .expect("runtime override");
  let err = auth
    .install_snapshot(snapshot(&["~other:*", "bogus-clause"]))
    .expect_err("an unknown persisted ACL clause must be rejected");
  assert!(matches!(err, Error::Protocol(_)), "{err}");
  // The failed reload must leave the resident binding untouched.
  let binding = auth
    .get_user(ORG, USER)
    .expect("resident lookup")
    .expect("resident binding");
  assert!(binding.policy.allows_key(b"allowed:1"));
  assert!(!binding.policy.allows_key(b"other:1"));
  // The failed reload must leave every runtime override untouched.
  let runtime = auth.user(ORG, "bob").expect("runtime override");
  assert!(runtime.policy.allows_key(b"runtime:1"));
  assert!(!runtime.policy.allows_key(b"other:1"));
  assert!(runtime.policy.allows_command(b"GET"));
  assert!(!runtime.policy.allows_command(b"FLUSHALL"));
}

#[test]
fn set_user_starts_from_the_resident_binding_policy() {
  let auth = auth(&["host:10.0.0.0/8", "-@all", "+@read"]);
  auth
    .set_user("acme", "alice", &[b"~app:*".to_vec()])
    .expect("set user");
  let record = auth.user("acme", "alice").expect("user");
  assert!(record.policy.allows_host(Some("10.1.1.1")));
  assert!(!record.policy.allows_host(Some("192.168.1.1")));
  assert!(record.policy.allows_key(b"app:1"));
  assert!(!record.policy.allows_key(b"other:1"));
  assert!(record.policy.allows_command(b"GET"));
  assert!(!record.policy.allows_command(b"FLUSHALL"));
}

#[test]
fn select_flushes_pending_usage_before_the_database_change() {
  let (sink, mut collector) = channel(8);
  let mut session = open_session();
  session.usage.org_id = 7;
  session.usage.role_id = 11;
  session.usage_sink = Some(sink);
  session.add_usage(5, 1, 1, 1);
  session.select(9);
  let mut captured = Vec::new();
  assert_eq!(
    collector.drain_limit_with(8, |slice| captured.push(slice)),
    1
  );
  assert_eq!(captured[0].org_id, 7);
  assert_eq!(captured[0].db_id, 0);
  assert!(session.take_usage_slice(0).is_none());
  assert_eq!(session.usage.db_id, 9);
}

#[test]
fn reauthentication_flushes_usage_before_the_identity_swap() {
  let auth = auth(&[]);
  let mut session = open_session();
  let (sink, mut collector) = channel(8);
  session.usage_sink = Some(sink);
  session.add_usage(4, 1, 0, 1);
  let source = AbortSource::new();
  let req = EngineLoginReq {
    engine: EngineKind::Valkey,
    role_name: "alice@acme",
    database_name: "0",
    org_hint: None,
    sni_host: None,
    is_tls: false,
    default_org: None,
  };
  let lookup =
    block_on(auth.resolve_with_host(&req, None, TimeoutBudget::empty(), &source.token()))
      .expect("lookup");
  session.authenticate(lookup);
  let mut captured = Vec::new();
  collector.drain_limit_with(8, |slice| captured.push(slice));
  assert_eq!(captured.len(), 1);
  assert_eq!(captured[0].org_id, 0);
  assert_eq!(session.usage.org_id, 7);
  assert_eq!(session.usage.db_id, 0);
  assert_eq!(session.usage.role_id, 11);
  assert!(session.take_usage_slice(0).is_none());
}

#[test]
fn failed_reauthentication_fails_closed_without_a_lease() {
  let auth = auth_with_limit(&[], 1);
  let server = server_from(auth);
  let mut session = open_session();
  let out = run(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  // Simulate the driver holding the slot while the session re-authenticates.
  let held = session.lease.take();
  assert!(held.is_some());
  let out = run(&server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert!(text(&out).starts_with("-ERR max number of clients reached"));
  assert!(session.identity.is_none());
  assert!(session.lease.is_none());
  assert!(session.auth_required);
  let held = held.expect("external slot");
  block_on(EngineAuthSpi::release_conn_lease(server.auth(), held)).expect("release");
}

#[test]
fn reauthentication_keeps_a_lease_on_success() {
  let server = server_from(auth(&[]));
  let mut session = open_session();
  assert_eq!(
    run(&server, &mut session, &["AUTH", "alice@acme", "secret"]),
    b"+OK\r\n"
  );
  assert!(session.lease.is_some());
  assert_eq!(
    run(&server, &mut session, &["AUTH", "alice@acme", "secret"]),
    b"+OK\r\n"
  );
  assert!(session.lease.is_some());
}

#[test]
fn inline_idle_ping_only_fast_paths_zero_argument_authenticated_commands() {
  let server = server_from(auth(&[]));
  let session = authenticate(&server);
  let mut idle = park_idle(session);
  let mut tx = Vec::new();
  let outcome = server.try_inline_idle(&mut idle, b"PING\r\n", &mut tx);
  assert!(matches!(outcome, InlineOutcome::Handled { .. }));
  assert_eq!(tx, b"+PONG\r\n");

  let mut tx = Vec::new();
  let outcome = server.try_inline_idle(&mut idle, b"PING hello\r\n", &mut tx);
  assert_eq!(outcome, InlineOutcome::Unpark);
  assert!(tx.is_empty());

  let mut plain = ValkeySession::new(RespVersion::Resp2, 7, [1; 16], 0);
  plain.auth_required = true;
  let mut idle = park_idle(plain);
  let mut tx = Vec::new();
  let outcome = server.try_inline_idle(&mut idle, b"PING\r\n", &mut tx);
  assert_eq!(outcome, InlineOutcome::Unpark);
}

#[test]
fn inline_idle_ping_respects_the_command_acl() {
  let server = server_from(auth(&["-@all", "+@read"]));
  let session = authenticate(&server);
  let mut idle = park_idle(session);
  let mut tx = Vec::new();
  let outcome = server.try_inline_idle(&mut idle, b"PING\r\n", &mut tx);
  assert_eq!(outcome, InlineOutcome::Unpark);
  assert!(tx.is_empty());
}

#[test]
fn inline_idle_ping_requires_an_authenticated_session() {
  let server = server_from(auth(&[]));
  let mut plain = ValkeySession::new(RespVersion::Resp2, 7, [1; 16], 0);
  plain.auth_required = true;
  let mut idle = park_idle(plain);
  let mut tx = Vec::new();
  let outcome = server.try_inline_idle(&mut idle, b"PING\r\n", &mut tx);
  assert_eq!(outcome, InlineOutcome::Unpark);
  assert!(tx.is_empty());
}

#[test]
fn multi_key_commands_validate_every_key_argument() {
  let server = server_from(auth(&["~allowed:*"]));
  let mut session = authenticate(&server);
  let denied = [
    &["MGET", "allowed:1", "denied:2"][..],
    &["MSET", "allowed:1", "v", "denied:2", "v"][..],
    &["DEL", "allowed:1", "denied:2"][..],
    &["EXISTS", "denied:2", "allowed:1"][..],
    &["UNLINK", "allowed:1", "denied:2"][..],
    &["SDIFFSTORE", "allowed:dest", "denied:src"][..],
    &["SINTERSTORE", "allowed:dest", "denied:src"][..],
    &["SUNIONSTORE", "allowed:dest", "denied:src"][..],
    &["PFMERGE", "allowed:dest", "denied:src"][..],
    &["BITOP", "AND", "allowed:dest", "denied:src"][..],
    &["BLPOP", "allowed:1", "denied:2", "0"][..],
    &["BRPOP", "allowed:1", "denied:2", "0"][..],
    &["LMPOP", "2", "allowed:1", "denied:2", "LEFT"][..],
    &["RENAME", "allowed:1", "denied:2"][..],
    &["RENAMENX", "allowed:1", "denied:2"][..],
    &["COPY", "allowed:1", "denied:2"][..],
    &["BLMOVE", "allowed:1", "denied:2", "LEFT", "RIGHT", "0"][..],
    &["WATCH", "allowed:1", "denied:2"][..],
  ];
  for arg_li in denied {
    let out = run(&server, &mut session, arg_li);
    assert!(
      text(&out).starts_with("-NOPERM"),
      "{arg_li:?} must be denied, got {}",
      text(&out)
    );
  }
  let allowed = [
    &["MGET", "allowed:1", "allowed:2"][..],
    &["MSET", "allowed:1", "value:not-a-key", "allowed:2", "v"][..],
    &["BITOP", "AND", "allowed:dest", "allowed:src"][..],
    &["BLPOP", "allowed:1", "allowed:2", "0"][..],
    &["LMPOP", "1", "allowed:1", "LEFT"][..],
    &["COPY", "allowed:1", "allowed:2"][..],
  ];
  for arg_li in allowed {
    let out = run(&server, &mut session, arg_li);
    assert!(
      !text(&out).starts_with("-NOPERM"),
      "{arg_li:?} must reach the key check, got {}",
      text(&out)
    );
  }
}
