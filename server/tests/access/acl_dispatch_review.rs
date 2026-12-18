//! Dispatch, idle revocation, subcommand arity and cross-node ACL regressions.

use anydb_base::OrgId;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::{
  ValkeySession,
  meta_codec::{decode_acl_user, encode_acl_user},
};

use crate::support::{
  command::{run, text},
  snapshot::{MockServer, ORG_ID, auth, server_from},
};

const ORG: &str = "acme";
const ADMIN: &str = "alice";
const PASSWORD: &str = "secret";

fn session(client_id: u64, version: RespVersion) -> ValkeySession {
  ValkeySession::new(version, client_id, [3; 16], 0)
}

fn admin(server: &MockServer) -> ValkeySession {
  let mut session = session(1, RespVersion::Resp2);
  let (out, _) = run(server, &mut session, &["AUTH", ADMIN, PASSWORD]);
  assert_eq!(out, b"+OK\r\n");
  session
}

fn user(server: &MockServer, name: &str, password: &str, client_id: u64) -> ValkeySession {
  let mut session = session(client_id, RespVersion::Resp2);
  let (out, _) = run(
    server,
    &mut session,
    &["AUTH", &format!("{name}@{ORG}"), password],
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
fn cross_selector_pubsub_permissions_never_combine() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "asm",
    &[
      "reset",
      "on",
      ">pw",
      "resetkeys",
      "nocommands",
      "resetchannels",
      "(+publish &a*)",
      "(+subscribe &b*)",
    ],
  );
  let mut asm = user(&server, "asm", "pw", 2);
  let (out, _) = run(&server, &mut asm, &["PUBLISH", "b", "msg"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut asm, &["PUBLISH", "a", "msg"]);
  assert!(!text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut asm, &["SUBSCRIBE", "a"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut asm, &["SUBSCRIBE", "b"]);
  assert!(!text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn container_subcommand_rules_and_dryrun_agree() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "cfg",
    &[
      "reset",
      "on",
      ">pw",
      "resetkeys",
      "resetchannels",
      "+@all",
      "-config|set",
    ],
  );
  let mut cfg = user(&server, "cfg", "pw", 2);
  let (out, _) = run(&server, &mut cfg, &["CONFIG", "GET", "maxmemory"]);
  assert!(!text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut cfg, &["CONFIG", "SET", "maxmemory", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));

  let (out, _) = run(
    &server,
    &mut admin,
    &["ACL", "DRYRUN", "cfg", "CONFIG", "GET", "*"],
  );
  assert_eq!(out, b"+OK\r\n", "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut admin,
    &["ACL", "DRYRUN", "cfg", "CONFIG", "SET", "maxmemory", "1"],
  );
  assert!(
    text(&out).contains("CONFIG|SET"),
    "the dry run must name the denied subcommand, got {}",
    text(&out)
  );
}

#[test]
fn database_rule_covers_select_move_copy_and_lua() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "onedb",
    &["reset", "on", ">pw", "resetkeys", "+@all", "db=0"],
  );
  let mut onedb = user(&server, "onedb", "pw", 2);
  let (out, _) = run(&server, &mut onedb, &["SELECT", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut onedb, &["MOVE", "k", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut onedb, &["COPY", "k", "j", "DB", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));

  assert_eq!(run(&server, &mut onedb, &["MULTI"]).0, b"+OK\r\n");
  let (out, _) = run(&server, &mut onedb, &["MOVE", "k", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut onedb, &["COPY", "k", "j", "DB", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let _ = run(&server, &mut onedb, &["DISCARD"]);

  let (out, _) = run(
    &server,
    &mut onedb,
    &["EVAL", "return redis.call('MOVE', KEYS[1], '1')", "1", "k"],
  );
  assert!(text(&out).contains("NOPERM"), "{}", text(&out));
}

#[test]
fn every_acl_subcommand_enforces_its_arity() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let over_arity_li: &[&[&str]] = &[
    &["ACL", "WHOAMI", "x"],
    &["ACL", "LIST", "x"],
    &["ACL", "USERS", "x"],
    &["ACL", "ROLES", "x"],
    &["ACL", "DIGEST", "x"],
    &["ACL", "LOAD", "x"],
    &["ACL", "SAVE", "x"],
    &["ACL", "HELP", "x"],
    &["ACL", "GETUSER", "alice", "x"],
    &["ACL", "GETROLE", "r", "x"],
    &["ACL", "CAT", "read", "x"],
    &["ACL", "GENPASS", "256", "x"],
    &["ACL", "LOG", "10", "x"],
    &["ACL", "DELUSER"],
    &["ACL", "DELROLE"],
    &["ACL", "DRYRUN", "alice"],
  ];
  for arg_li in over_arity_li {
    let (out, _) = run(&server, &mut admin, arg_li);
    let body = text(&out);
    assert!(
      body.starts_with("-ERR") && body.contains("wrong number of arguments"),
      "{arg_li:?} must report the subcommand arity, got {body}"
    );
  }
  // A create form with a name and no rule is valid upstream and creates a
  // disabled user with no command permission.
  assert_eq!(
    run(&server, &mut admin, &["ACL", "SETUSER", "fresh"]).0,
    b"+OK\r\n"
  );
  assert_eq!(
    run(&server, &mut admin, &["ACL", "SETROLE", "fresh_role"]).0,
    b"+OK\r\n"
  );
}

#[test]
fn getuser_getrole_digest_and_log_follow_the_upstream_shape() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "nodb",
    &["reset", "on", ">pw", "resetkeys", "nocommands", "resetdbs"],
  );
  let mut resp3 = session(9, RespVersion::Resp3);
  let (out, _) = run(&server, &mut resp3, &["AUTH", ADMIN, PASSWORD]);
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut resp3, &["ACL", "GETUSER", ADMIN]);
  let body = text(&out);
  assert!(body.contains("~1\r\n"), "flags must be a RESP3 set: {body}");

  let (out, _) = run(&server, &mut resp3, &["ACL", "GETUSER", "nodb"]);
  let body = text(&out);
  assert!(
    body.contains("databases\r\n$0\r\n\r\n"),
    "a resetdbs user must report an empty database string: {body}"
  );

  let (out, _) = run(
    &server,
    &mut admin,
    &[
      "ACL",
      "SETROLE",
      "shaped",
      "resetkeys",
      "-@all",
      "(~a:* +@read)",
    ],
  );
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run(&server, &mut admin, &["ACL", "GETROLE", "shaped"]);
  let body = text(&out);
  assert!(
    body.matches("commands\r\n").count() >= 2 && body.contains("databases"),
    "GETROLE selectors must carry the four selector fields: {body}"
  );

  set_user(
    &server,
    &mut admin,
    "zuser",
    &[
      "reset",
      "on",
      ">pw",
      "resetkeys",
      "nocommands",
      "role=shaped",
    ],
  );
  set_user(
    &server,
    &mut admin,
    "auser",
    &[
      "reset",
      "on",
      ">pw",
      "resetkeys",
      "nocommands",
      "role=shaped",
    ],
  );
  let (out, _) = run(&server, &mut admin, &["ACL", "GETROLE", "shaped"]);
  let body = text(&out);
  let (Some(auser), Some(zuser)) = (body.find("auser"), body.find("zuser")) else {
    panic!("both role members must be listed: {body}");
  };
  assert!(auser < zuser, "role members must be sorted: {body}");

  let (out, _) = run(&server, &mut admin, &["ACL", "DIGEST"]);
  assert!(text(&out).starts_with('$'), "{}", text(&out));

  // A denied command, a failed AUTH and a Lua denial each reach ACL LOG with
  // their own reason and context.
  let mut logger = user(&server, "nodb", "pw", 2);
  let (out, _) = run(&server, &mut logger, &["SET", "k", "v"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let mut wrong = session(3, RespVersion::Resp2);
  let (out, _) = run(&server, &mut wrong, &["AUTH", ADMIN, "wrong"]);
  assert!(text(&out).starts_with("-WRONGPASS"), "{}", text(&out));
  let mut scriptrunner = {
    set_user(
      &server,
      &mut admin,
      "scriptrunner",
      &["reset", "on", ">pw", "~allowed:*", "+@all"],
    );
    user(&server, "scriptrunner", "pw", 4)
  };
  let (out, _) = run(
    &server,
    &mut scriptrunner,
    &["EVAL", "return redis.call('SET', 'denied:1', 'v')", "0"],
  );
  assert!(text(&out).contains("NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut admin, &["ACL", "LOG", "50"]);
  let body = text(&out);
  assert!(
    body.contains("id=2"),
    "client info must carry the id: {body}"
  );
  assert!(
    body.contains("auth"),
    "an AUTH failure must be logged: {body}"
  );
  assert!(body.contains("lua"), "a Lua denial must be logged: {body}");
}

#[test]
fn runtime_user_document_round_trips_the_runtime_flag() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "flagged",
    &["reset", "on", ">pw", "resetkeys", "+@all"],
  );
  let record = server.auth().user(ORG, "flagged").expect("runtime user");
  assert!(record.is_runtime_role);
  let org_id = OrgId::new(ORG_ID);
  let raw = encode_acl_user(org_id, &record).expect("encode");
  let decoded = decode_acl_user(org_id, ORG, "flagged", &raw).expect("decode");
  assert!(decoded.is_runtime_role);
}
