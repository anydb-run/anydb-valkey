//! Valkey 9.2.1 selectors, RBAC roles, read/write keys, channels and ACL log.

use anydb_base::{AuthCredential, OrgId, RoleId};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  AclPolicy, AclUserRecord, ValkeySession,
  meta_codec::{decode_acl_user, encode_acl_user},
  sha256,
};
use hipstr::LocalHipStr;

use crate::support::{
  command::{run, text},
  snapshot::{MockServer, auth, server_from},
};

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [9; 16], 0)
}

fn admin(server: &MockServer) -> ValkeySession {
  let mut session = session(1);
  let (out, _) = run(server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  session
}

fn user(server: &MockServer, name: &str, password: &str, client_id: u64) -> ValkeySession {
  let mut session = session(client_id);
  let (out, _) = run(
    server,
    &mut session,
    &["AUTH", &format!("{name}@acme"), password],
  );
  assert_eq!(out, b"+OK\r\n", "user {name} must authenticate");
  session
}

fn set_user(server: &MockServer, admin: &mut ValkeySession, name: &str, clause_li: &[&str]) {
  let mut arg_li = vec!["ACL", "SETUSER", name];
  arg_li.extend_from_slice(clause_li);
  let (out, _) = run(server, admin, &arg_li);
  assert_eq!(
    out,
    b"+OK\r\n",
    "SETUSER {name} {clause_li:?} failed: {}",
    text(&out)
  );
}

#[test]
fn selector_or_evaluation_covers_user_and_role() {
  let mut policy = AclPolicy::default();
  policy.apply_clause(b"resetkeys").expect("resetkeys");
  policy.apply_clause(b"nocommands").expect("nocommands");
  policy.apply_clause(b"( ~b:* +@read )").expect("selector");
  assert!(policy.allows_key(b"b:1"));
  assert!(!policy.allows_key(b"other:1"));
  assert!(policy.allows_command(b"GET"));
  assert!(!policy.allows_command(b"SET"));

  let mut clear = AclPolicy::default();
  clear.apply_clause(b"resetkeys").expect("resetkeys");
  clear
    .apply_clause(b"clearselectors")
    .expect("clearselectors");
  assert!(!clear.allows_key(b"b:1"));

  let mut unmatched = AclPolicy::default();
  assert!(unmatched.apply_clause(b"( ~b:* +@read").is_err());
}

#[test]
fn read_and_write_key_permission_is_distinct() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "rw",
    &["reset", "on", ">pw", "%R~ro:*", "%W~wo:*", "+@all"],
  );
  let mut rw = user(&server, "rw", "pw", 2);
  let (out, _) = run(&server, &mut rw, &["LPUSH", "wo:1", "v"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut rw, &["GET", "ro:1"]);
  assert!(text(&out).starts_with("$-1"), "{}", text(&out));
  let (out, _) = run(&server, &mut rw, &["LPUSH", "ro:1", "v"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut rw, &["GET", "wo:1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut rw, &["LPUSH", "other:1", "v"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn channel_rule_and_resetchannels_guard_pubsub() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "chan",
    &[
      "reset",
      "on",
      ">pw",
      "allkeys",
      "+@all",
      "resetchannels",
      "&chat:*",
    ],
  );
  let mut chan = user(&server, "chan", "pw", 2);
  let (out, _) = run(&server, &mut chan, &["SUBSCRIBE", "chat:1"]);
  assert!(text(&out).contains("subscribe"), "{}", text(&out));
  let (out, _) = run(&server, &mut chan, &["SUBSCRIBE", "other"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));

  set_user(
    &server,
    &mut admin,
    "chan2",
    &["reset", "on", ">pw", "allkeys", "+@all", "allchannels"],
  );
  let mut chan2 = user(&server, "chan2", "pw", 3);
  let (out, _) = run(&server, &mut chan2, &["SUBSCRIBE", "anything"]);
  assert!(text(&out).contains("subscribe"), "{}", text(&out));
}

#[test]
fn sparse_database_rule_accepts_comma_list_and_reset() {
  let mut policy = AclPolicy::default();
  policy.apply_clause(b"db=0,5,1000000").expect("db list");
  assert!(policy.allows_db(0));
  assert!(policy.allows_db(5));
  assert!(policy.allows_db(1_000_000));
  assert!(!policy.allows_db(1));
  assert!(!policy.allows_all_dbs());

  policy.apply_clause(b"alldbs").expect("alldbs");
  assert!(policy.allows_db(99));
  assert!(policy.allows_all_dbs());

  policy.apply_clause(b"resetdbs").expect("resetdbs");
  assert!(!policy.allows_db(0));
  assert!(!policy.allows_all_dbs());
}

#[test]
fn rbac_role_grants_selector_and_protects_delrole() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let (out, _) = run(
    &server,
    &mut admin,
    &[
      "ACL",
      "SETROLE",
      "reader",
      "resetkeys",
      "-@all",
      "( ~app:* +@read )",
    ],
  );
  assert_eq!(out, b"+OK\r\n", "{}", text(&out));
  let (out, _) = run(&server, &mut admin, &["ACL", "GETROLE", "reader"]);
  assert!(text(&out).contains("commands"), "{}", text(&out));
  let (out, _) = run(&server, &mut admin, &["ACL", "ROLES"]);
  assert!(text(&out).contains("reader"), "{}", text(&out));

  set_user(
    &server,
    &mut admin,
    "bob",
    &[
      "reset",
      "on",
      ">pw",
      "resetkeys",
      "nocommands",
      "role=reader",
    ],
  );
  let mut bob = user(&server, "bob", "pw", 2);
  let (out, _) = run(&server, &mut bob, &["GET", "app:1"]);
  assert!(!text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut bob, &["SET", "app:1", "v"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut bob, &["GET", "other:1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));

  let (out, _) = run(&server, &mut admin, &["ACL", "GETROLE", "reader"]);
  assert!(text(&out).contains("bob"), "{}", text(&out));
  let (out, _) = run(&server, &mut admin, &["ACL", "DELROLE", "reader"]);
  assert!(text(&out).starts_with("-ERR"), "{}", text(&out));
}

#[test]
fn acl_digest_is_stable_and_changes_with_clause() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let (first, _) = run(&server, &mut admin, &["ACL", "DIGEST"]);
  let (second, _) = run(&server, &mut admin, &["ACL", "DIGEST"]);
  assert_eq!(first, second);
  assert!(text(&first).starts_with('$'));
  set_user(
    &server,
    &mut admin,
    "digest_user",
    &["reset", "on", ">pw", "~k:*", "+@all"],
  );
  let (third, _) = run(&server, &mut admin, &["ACL", "DIGEST"]);
  assert_ne!(first, third);
}

#[test]
fn acl_log_records_denial_and_reset_clears_it() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "logger",
    &["reset", "on", ">pw", "~k:*", "+get"],
  );
  let mut logger = user(&server, "logger", "pw", 2);
  let (out, _) = run(&server, &mut logger, &["SET", "k:1", "v"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut admin, &["ACL", "LOG"]);
  let body = text(&out);
  assert!(body.contains("command"), "{body}");
  assert!(body.contains("logger"), "{body}");
  let (out, _) = run(&server, &mut admin, &["ACL", "LOG", "RESET"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut admin, &["ACL", "LOG"]);
  assert_eq!(out, b"*0\r\n");
}

#[test]
fn acl_genpass_dryrun_user_help_and_load_save() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let (out, _) = run(&server, &mut admin, &["ACL", "GENPASS", "128"]);
  let body = text(&out);
  assert!(body.starts_with("$32\r\n"), "{body}");
  let (out, _) = run(&server, &mut admin, &["ACL", "GENPASS", "0"]);
  assert!(text(&out).starts_with("-ERR"), "{}", text(&out));

  set_user(
    &server,
    &mut admin,
    "dry",
    &["reset", "on", ">pw", "~app:*", "+get"],
  );
  let (out, _) = run(
    &server,
    &mut admin,
    &["ACL", "DRYRUN", "dry", "GET", "app:1"],
  );
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(
    &server,
    &mut admin,
    &["ACL", "DRYRUN", "dry", "SET", "app:1", "v"],
  );
  assert!(text(&out).starts_with('$'), "{}", text(&out));

  let (out, _) = run(&server, &mut admin, &["ACL", "USERS"]);
  assert!(text(&out).contains("dry"), "{}", text(&out));
  let (out, _) = run(&server, &mut admin, &["ACL", "HELP"]);
  assert!(text(&out).contains("SETUSER"), "{}", text(&out));
  let (out, _) = run(&server, &mut admin, &["ACL", "LOAD"]);
  assert!(text(&out).starts_with("-ERR"), "{}", text(&out));
  let (out, _) = run(&server, &mut admin, &["ACL", "SAVE"]);
  assert!(text(&out).starts_with("-ERR"), "{}", text(&out));
}

#[test]
fn multi_password_hash_add_and_remove() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let hash = {
    let digest = sha256(b"pw1");
    let mut out = String::new();
    for byte in digest {
      out.push_str(&format!("{byte:02x}"));
    }
    out
  };
  set_user(
    &server,
    &mut admin,
    "multi",
    &["reset", "on", &format!("#{hash}"), ">pw2", "~k:*", "+@all"],
  );
  let mut multi = user(&server, "multi", "pw1", 2);
  assert_eq!(run(&server, &mut multi, &["PING"]).0, b"+PONG\r\n");
  let mut multi2 = user(&server, "multi", "pw2", 3);
  assert_eq!(run(&server, &mut multi2, &["PING"]).0, b"+PONG\r\n");

  set_user(&server, &mut admin, "multi", &[&format!("!{hash}")]);
  let mut rejected = session(4);
  let (out, _) = run(&server, &mut rejected, &["AUTH", "multi@acme", "pw1"]);
  assert!(text(&out).starts_with("-WRONGPASS"), "{}", text(&out));
  let mut accepted = user(&server, "multi", "pw2", 5);
  assert_eq!(run(&server, &mut accepted, &["PING"]).0, b"+PONG\r\n");

  set_user(&server, &mut admin, "multi", &["<pw2"]);
  let mut rejected = session(6);
  let (out, _) = run(&server, &mut rejected, &["AUTH", "multi@acme", "pw2"]);
  assert!(text(&out).starts_with("-WRONGPASS"), "{}", text(&out));
}

#[test]
fn new_user_stays_off_until_explicitly_enabled() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let (out, _) = run(
    &server,
    &mut admin,
    &["ACL", "SETUSER", "ghost", ">pw", "~k:*", "+@all"],
  );
  assert_eq!(out, b"+OK\r\n");
  let mut ghost = session(2);
  let (out, _) = run(&server, &mut ghost, &["AUTH", "ghost@acme", "pw"]);
  assert!(text(&out).starts_with("-WRONGPASS"), "{}", text(&out));
  set_user(&server, &mut admin, "ghost", &["on"]);
  let mut ghost = user(&server, "ghost", "pw", 3);
  assert_eq!(run(&server, &mut ghost, &["PING"]).0, b"+PONG\r\n");
}

#[test]
fn first_argument_rule_allows_only_the_named_argument() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "firstarg",
    &["reset", "on", ">pw", "allkeys", "nocommands", "+select|0"],
  );
  let mut firstarg = user(&server, "firstarg", "pw", 2);
  let (out, _) = run(&server, &mut firstarg, &["SELECT", "0"]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut firstarg, &["SELECT", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut firstarg, &["GET", "k"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn invalid_cidr_is_rejected_when_the_clause_is_set() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let (out, _) = run(
    &server,
    &mut admin,
    &[
      "ACL",
      "SETUSER",
      "cidr",
      "reset",
      "on",
      ">pw",
      "host:10.0.0.0/999",
    ],
  );
  assert!(text(&out).starts_with("-ERR"), "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut admin,
    &[
      "ACL",
      "SETUSER",
      "cidr",
      "reset",
      "on",
      ">pw",
      "host:10.0.0.0/8",
    ],
  );
  assert_eq!(out, b"+OK\r\n");

  let mut policy = AclPolicy::default();
  assert!(policy.apply_clause(b"host:10.0.0.0/999").is_err());
  assert!(policy.apply_clause(b"!host:10.0.0.0/8").is_ok());
}

#[test]
fn new_runtime_user_without_reset_starts_least_privilege() {
  let auth = auth(&[]);
  auth
    .set_user("acme", "fresh", &[b"on".to_vec(), b">pw".to_vec()])
    .expect("set fresh user");
  let record = auth.user("acme", "fresh").expect("runtime user");
  assert!(record.enabled);
  assert!(!record.policy.allows_command(b"GET"));
  assert!(!record.policy.allows_key(b"k:1"));
  assert!(!record.policy.allows_channel(b"chan"));
  assert!(record.policy.allows_db(0));
  assert!(record.policy.allows_db(1_000_000));
  assert!(!record.policy.is_unrestricted());
}

#[test]
fn reset_clause_returns_to_the_restrictive_policy() {
  let mut policy = AclPolicy::default();
  assert!(policy.allows_command(b"GET"));
  assert!(policy.allows_channel(b"chan"));
  policy.apply_clause(b"reset").expect("reset");
  assert!(!policy.allows_command(b"GET"));
  assert!(!policy.allows_key(b"k:1"));
  assert!(!policy.allows_channel(b"chan"));
  assert!(policy.allows_db(0));
  let line = policy.render("u", true);
  assert!(line.contains("resetkeys"), "{line}");
  assert!(line.contains("resetchannels"), "{line}");
  assert!(line.contains("-@all"), "{line}");
}

#[test]
fn restrictive_user_document_round_trip_never_widens_commands() {
  let mut policy = AclPolicy::default();
  policy.apply_clause(b"reset").expect("reset");
  policy.apply_clause(b"-@all").expect("-@all");
  policy.apply_clause(b"-get").expect("-get");
  let record = AclUserRecord {
    org_name: LocalHipStr::from("acme"),
    name: LocalHipStr::from("u"),
    enabled: true,
    nopass: false,
    pass_reset: false,
    verifier_li: Vec::new(),
    is_runtime_role: true,
    role_id: RoleId::new(42),
    role_name_li: Vec::new(),
    policy: policy.clone(),
  };
  let raw = encode_acl_user(OrgId::new(1), &record).expect("encode acl user");
  let decoded = decode_acl_user(OrgId::new(1), "acme", "u", &raw).expect("decode acl user");
  assert!(!decoded.policy.allows_command(b"GET"));
  assert!(!decoded.policy.allows_command(b"SET"));
  assert!(!decoded.policy.allows_key(b"k:1"));
  assert!(!decoded.policy.allows_channel(b"chan"));

  let record_li = policy.record_li(OrgId::new(1), RoleId::new(42), &AuthCredential::None);
  let restored = AclPolicy::try_from_record_li(&record_li).expect("record roundtrip");
  assert!(!restored.allows_command(b"SET"));
  assert!(!restored.allows_key(b"k:1"));
}

#[test]
fn clearselectors_keeps_the_root_selector() {
  let mut policy = AclPolicy::default();
  policy.apply_clause(b"reset").expect("reset");
  policy.apply_clause(b"(+get ~a*)").expect("extra selector");
  assert!(policy.allows_command(b"GET"));
  assert!(policy.allows_key(b"a1"));

  policy.apply_clause(b"clearselectors").expect("clear");
  assert!(!policy.allows_command(b"GET"));
  assert!(!policy.allows_key(b"a1"));

  policy.apply_clause(b"+set").expect("root clause");
  assert!(policy.allows_command(b"SET"));
  assert!(!policy.allows_command(b"GET"));
  assert!(!policy.allows_key(b"a1"));
}

#[test]
fn read_only_commands_accept_a_read_permission_key_rule() {
  let server = server_from(auth(&["%R~*", "+@all"]));
  let mut read = user(&server, "alice", "secret", 2);
  for arg_li in [&["EXISTS", "k"][..], &["TTL", "k"][..], &["TYPE", "k"][..]] {
    let (out, _) = run(&server, &mut read, arg_li);
    assert!(
      !text(&out).starts_with("-NOPERM"),
      "{arg_li:?} must pass a %R rule, got {}",
      text(&out)
    );
  }
  let (out, _) = run(&server, &mut read, &["SET", "k", "v"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn duplicate_key_patterns_merge_read_and_write_bits() {
  let server = server_from(auth(&["%R~k*", "%W~k*", "+@all"]));
  let mut write = user(&server, "alice", "secret", 2);
  let (out, _) = run(&server, &mut write, &["INCR", "k1"]);
  assert_eq!(out, b":1\r\n");
  let (out, _) = run(&server, &mut write, &["GET", "k1"]);
  assert_eq!(out, b"$1\r\n1\r\n");
  let (out, _) = run(&server, &mut write, &["INCR", "other:1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn later_command_deny_revokes_the_first_argument_rule() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "fa_on",
    &["reset", "on", ">pw", "allkeys", "nocommands", "+set|foo"],
  );
  let mut allowed = user(&server, "fa_on", "pw", 2);
  assert_eq!(
    run(&server, &mut allowed, &["SET", "foo", "v"]).0,
    b"+OK\r\n"
  );
  assert!(text(&run(&server, &mut allowed, &["SET", "bar", "v"]).0).starts_with("-NOPERM"));

  set_user(
    &server,
    &mut admin,
    "fa_off",
    &[
      "reset",
      "on",
      ">pw",
      "allkeys",
      "nocommands",
      "+set|foo",
      "-set",
    ],
  );
  let mut denied = user(&server, "fa_off", "pw", 3);
  let (out, _) = run(&server, &mut denied, &["SET", "foo", "v"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn password_starting_with_less_than_is_added_and_removed() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "lt",
    &["reset", "on", "><secret", "~k:*", "+@all"],
  );
  let mut lt = user(&server, "lt", "<secret", 2);
  assert_eq!(run(&server, &mut lt, &["PING"]).0, b"+PONG\r\n");

  set_user(&server, &mut admin, "lt", &["<<secret"]);
  let mut rejected = session(3);
  let (out, _) = run(&server, &mut rejected, &["AUTH", "lt@acme", "<secret"]);
  assert!(text(&out).starts_with("-WRONGPASS"), "{}", text(&out));
}

#[test]
fn malformed_parentheses_and_cidr_prefix_are_rejected() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  for clause in ["((+get))", ")", "(+get"] {
    let (out, _) = run(
      &server,
      &mut admin,
      &["ACL", "SETUSER", "paren", "on", ">pw", clause],
    );
    assert!(
      text(&out).starts_with("-ERR"),
      "{clause:?} must be rejected, got {}",
      text(&out)
    );
  }

  let mut policy = AclPolicy::default();
  assert!(policy.apply_clause(b"host:10.0.0.0/+24").is_err());
  assert!(policy.apply_clause(b"host:10.0.0.0/ 24").is_err());
  assert!(policy.apply_clause(b"~!foo").is_ok());
  assert!(policy.allows_key(b"!foo"));
}

#[test]
fn selector_and_role_round_trip_through_acl_record() {
  let mut policy = AclPolicy::default();
  policy.apply_clause(b"resetkeys").expect("resetkeys");
  policy.apply_clause(b"nocommands").expect("nocommands");
  policy.apply_clause(b"( ~b:* +@read )").expect("selector");
  let record_li = policy.record_li(OrgId::new(2), RoleId::new(7), &AuthCredential::None);
  let restored = AclPolicy::try_from_record_li(&record_li).expect("roundtrip");
  assert_eq!(restored, policy);
  assert!(restored.allows_key(b"b:1"));
  assert!(!restored.allows_key(b"other:1"));
}
