//! Regression tests for the ACL command catalogue and password resets.

use anydb_base::{AuthCredential, OrgId, RoleId};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{AclPolicy, ValkeySession};

use crate::support::{
  command::{run, text},
  snapshot::{auth, server, server_from},
};

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [5; 16], 0)
}

fn policy(clause_li: &[&[u8]]) -> AclPolicy {
  let mut policy = AclPolicy::default();
  for clause in clause_li {
    policy.apply_clause(clause).expect("clause");
  }
  policy
}

#[test]
fn mset_and_zlexcount_belong_to_their_acl_categories() {
  let write = policy(&[b"-@all", b"+@write"]);
  assert!(write.allows_command(b"MSET"));
  assert!(!write.allows_command(b"ZLEXCOUNT"));

  let read = policy(&[b"-@all", b"+@read"]);
  assert!(read.allows_command(b"ZLEXCOUNT"));
  assert!(!read.allows_command(b"MSET"));

  let no_write = policy(&[b"+@write", b"-@write"]);
  assert!(!no_write.allows_command(b"MSET"));

  let no_read = policy(&[b"+@read", b"-@read"]);
  assert!(!no_read.allows_command(b"ZLEXCOUNT"));
}

#[test]
fn command_info_recognizes_mset_and_zlexcount() {
  let server = server();
  let mut s = session(1);
  let (out, _) = run(&server, &mut s, &["COMMAND", "INFO", "MSET", "ZLEXCOUNT"]);
  assert!(
    out.starts_with(b"*2\r\n"),
    "both commands must be catalogued, got {}",
    text(&out)
  );
}

#[test]
fn multi_queues_mset_and_zlexcount() {
  let server = server();
  let mut s = session(1);
  assert_eq!(run(&server, &mut s, &["MULTI"]).0, b"+OK\r\n");
  let (out, _) = run(&server, &mut s, &["MSET", "k1", "v1", "k2", "v2"]);
  assert_eq!(out, b"+QUEUED\r\n", "MSET must queue, got {}", text(&out));
  let (out, _) = run(&server, &mut s, &["ZLEXCOUNT", "z", "-", "+"]);
  assert_eq!(
    out,
    b"+QUEUED\r\n",
    "ZLEXCOUNT must queue, got {}",
    text(&out)
  );
  assert_eq!(run(&server, &mut s, &["DISCARD"]).0, b"+OK\r\n");
}

#[test]
fn restricted_key_mode_rejects_lua_and_keynum_commands() {
  let server = server_from(auth(&["~allowed:*"]));
  let mut s = session(9);
  run(&server, &mut s, &["AUTH", "alice@acme", "secret"]);
  let denied_arg_li: &[&[&str]] = &[
    &["ZDIFF", "2", "denied:1", "allowed:2"],
    &["EVAL", "return 1", "1", "denied:1"],
    &["EVALSHA", "0000", "1", "denied:1"],
    &["FCALL", "f", "1", "denied:1"],
    // A non-numeric key count and an out-of-range key count fail closed.
    &["EVAL", "return 1", "notanumber", "allowed:1"],
    &["ZDIFF", "5", "allowed:1"],
  ];
  for arg_li in denied_arg_li {
    let (out, _) = run(&server, &mut s, arg_li);
    assert!(
      text(&out).starts_with("-NOPERM"),
      "{arg_li:?} must be denied, got {}",
      text(&out)
    );
  }
  let (out, _) = run(&server, &mut s, &["ZDIFF", "1", "allowed:1"]);
  assert!(
    !text(&out).starts_with("-NOPERM"),
    "an allowed key must pass the ACL gate, got {}",
    text(&out)
  );
}

#[test]
fn resetpass_on_a_resident_role_disables_password_login() {
  let server = server_from(auth(&[]));
  let mut admin = session(1);
  assert_eq!(
    run(&server, &mut admin, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );

  assert_eq!(
    run(
      &server,
      &mut admin,
      &["ACL", "SETUSER", "alice", "resetpass"]
    )
    .0,
    b"+OK\r\n"
  );
  let (out, _) = run(&server, &mut admin, &["ACL", "GETUSER", "alice"]);
  assert!(
    text(&out).contains("$9\r\npasswords\r\n*0\r\n"),
    "GETUSER must report an empty password list, got {}",
    text(&out)
  );
  assert!(
    !text(&out).contains("$6\r\nnopass\r\n"),
    "resetpass must not imply nopass, got {}",
    text(&out)
  );

  // Before the fix this login inherited the resident `SYS_ORG_ROLE`
  // verifier and succeeded with the old password.
  let mut old_login = session(2);
  let (out, _) = run(&server, &mut old_login, &["AUTH", "alice@acme", "secret"]);
  assert!(
    text(&out).starts_with("-WRONGPASS"),
    "the resident verifier must stay disabled, got {}",
    text(&out)
  );

  assert_eq!(
    run(&server, &mut admin, &["ACL", "SETUSER", "alice", ">newpw"]).0,
    b"+OK\r\n"
  );
  let mut new_login = session(3);
  assert_eq!(
    run(&server, &mut new_login, &["AUTH", "alice@acme", "newpw"]).0,
    b"+OK\r\n"
  );
  let mut stale_login = session(4);
  let (out, _) = run(&server, &mut stale_login, &["AUTH", "alice@acme", "secret"]);
  assert!(text(&out).starts_with("-WRONGPASS"));

  assert_eq!(
    run(
      &server,
      &mut admin,
      &["ACL", "SETUSER", "alice", "resetpass", "nopass"],
    )
    .0,
    b"+OK\r\n"
  );
  let mut nopass_login = session(5);
  assert_eq!(
    run(&server, &mut nopass_login, &["AUTH", "alice@acme", "any"]).0,
    b"+OK\r\n"
  );
}

#[test]
fn acl_channel_clauses_and_getuser_render_match_valkey() {
  let unrestricted = policy(&[b"&*", b"+@all"]);
  assert!(unrestricted.allows_channel(b"events:1"));
  assert!(unrestricted.render("u", true).contains("&*"));

  let restricted = policy(&[b"resetchannels", b"&chat:*"]);
  assert!(!restricted.allows_channel(b"other"));
  assert!(restricted.allows_channel(b"chat:room1"));
  assert!(restricted.render("u", true).contains("&chat:*"));

  let none = policy(&[b"resetchannels"]);
  assert!(!none.allows_channel(b"chat:room1"));
  assert!(none.render("u", true).contains("resetchannels"));

  let all_again = policy(&[b"resetchannels", b"allchannels"]);
  assert!(all_again.allows_channel(b"anything"));

  let org = OrgId::new(1);
  let role = RoleId::new(2);
  let cred = AuthCredential::None;
  let rec_li = restricted.record_li(org, role, &cred);
  let decoded = AclPolicy::try_from_record_li(&rec_li).expect("roundtrip channel ACL");
  assert_eq!(decoded, restricted);

  let server = server_from(auth(&[]));
  let mut admin = session(1);
  assert_eq!(
    run(&server, &mut admin, &["AUTH", "alice@acme", "secret"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(
      &server,
      &mut admin,
      &[
        "ACL",
        "SETUSER",
        "ch_user",
        "on",
        ">pw",
        "~app:*",
        "resetchannels",
        "&chan:*",
        "+@all",
      ],
    )
    .0,
    b"+OK\r\n"
  );
  let (out, _) = run(&server, &mut admin, &["ACL", "GETUSER", "ch_user"]);
  assert!(
    text(&out).contains("$6\r\n&chan:*\r\n") || text(&out).contains("$7\r\n&chan:*\r\n"),
    "GETUSER must reflect &chan:*, got {}",
    text(&out)
  );
}
