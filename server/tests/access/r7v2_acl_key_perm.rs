//! Regression suite for dynamic ACL key permissions, `RESET` and selector seeds.

use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;

use crate::support::{
  command::{run, text},
  snapshot::{MockServer, auth, server_from},
};

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [6; 16], 0)
}

fn admin(server: &MockServer) -> ValkeySession {
  let mut session = session(1);
  let (out, _) = run(server, &mut session, &["AUTH", "alice@acme", "secret"]);
  assert_eq!(out, b"+OK\r\n");
  session
}

fn user(server: &MockServer, name: &str, client_id: u64) -> ValkeySession {
  let mut session = session(client_id);
  let (out, _) = run(
    server,
    &mut session,
    &["AUTH", &format!("{name}@acme"), "pw"],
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
fn set_key_permission_tracks_get_option() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "writer",
    &["reset", "on", ">pw", "%W~wo:*", "+@write"],
  );
  let mut writer = user(&server, "writer", 2);
  assert_eq!(
    run(&server, &mut writer, &["SET", "wo:1", "v"]).0,
    b"+OK\r\n"
  );
  let (out, _) = run(&server, &mut writer, &["SET", "wo:1", "v", "GET"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut writer, &["SET", "wo:1", "v", "get"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn bitfield_key_permission_tracks_write_operand() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "reader",
    &["reset", "on", ">pw", "%R~ro:*", "+bitfield"],
  );
  let mut reader = user(&server, "reader", 2);
  let (out, _) = run(
    &server,
    &mut reader,
    &["BITFIELD", "ro:1", "GET", "u8", "0"],
  );
  assert!(!text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut reader,
    &["BITFIELD", "ro:1", "OVERFLOW", "WRAP", "GET", "u8", "0"],
  );
  assert!(!text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut reader,
    &["BITFIELD", "ro:1", "SET", "u8", "0", "1"],
  );
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut reader,
    &["BITFIELD", "ro:1", "INCRBY", "u8", "0", "1"],
  );
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut reader, &["BITFIELD", "ro:1", "GET", "u8"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn json_key_permission_tracks_read_and_write() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let (out, _) = run(
    &server,
    &mut admin,
    &["JSON.SET", "app:j", "$", r#"{"a":1}"#],
  );
  assert_eq!(out, b"+OK\r\n", "{}", text(&out));
  set_user(
    &server,
    &mut admin,
    "reader",
    &["reset", "on", ">pw", "%R~*", "+@read"],
  );
  let mut reader = user(&server, "reader", 2);
  let (out, _) = run(&server, &mut reader, &["JSON.GET", "app:j", "$"]);
  assert!(!text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut reader, &["JSON.MGET", "app:j", "app:j", "$"]);
  assert!(!text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(&server, &mut reader, &["JSON.SET", "app:j", "$", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));

  set_user(
    &server,
    &mut admin,
    "writer",
    &["reset", "on", ">pw", "%W~wo:*", "+json.set"],
  );
  let mut writer = user(&server, "writer", 3);
  let (out, _) = run(&server, &mut writer, &["JSON.SET", "wo:1", "$", "1"]);
  assert_eq!(out, b"+OK\r\n", "{}", text(&out));
  let (out, _) = run(&server, &mut writer, &["JSON.SET", "ro:1", "$", "1"]);
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn geosearchstore_requires_destination_write_and_source_read() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  let (out, _) = run(
    &server,
    &mut admin,
    &[
      "GEOADD",
      "src:1",
      "13.361389",
      "38.115556",
      "Palermo",
      "15.087269",
      "37.502669",
      "Catania",
    ],
  );
  assert_eq!(out, b":2\r\n", "{}", text(&out));
  set_user(
    &server,
    &mut admin,
    "geo",
    &[
      "reset",
      "on",
      ">pw",
      "%W~dest:*",
      "%R~src:*",
      "+geosearchstore",
    ],
  );
  let mut geo = user(&server, "geo", 2);
  let (out, _) = run(
    &server,
    &mut geo,
    &[
      "GEOSEARCHSTORE",
      "dest:1",
      "src:1",
      "FROMMEMBER",
      "Palermo",
      "BYRADIUS",
      "200",
      "km",
    ],
  );
  assert_eq!(out, b":2\r\n", "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut geo,
    &[
      "GEOSEARCHSTORE",
      "other:1",
      "src:1",
      "FROMMEMBER",
      "Palermo",
      "BYRADIUS",
      "200",
      "km",
    ],
  );
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut geo,
    &[
      "GEOSEARCHSTORE",
      "dest:1",
      "other:1",
      "FROMMEMBER",
      "Palermo",
      "BYRADIUS",
      "200",
      "km",
    ],
  );
  assert!(text(&out).starts_with("-NOPERM"), "{}", text(&out));
}

#[test]
fn sort_checks_source_key_and_keyless_exec_passes() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "scoped",
    &["reset", "on", ">pw", "%R~app:*", "+@all"],
  );
  let (out, _) = run(&server, &mut admin, &["ACL", "DRYRUN", "scoped", "EXEC"]);
  assert_eq!(out, b"+OK\r\n", "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut admin,
    &["ACL", "DRYRUN", "scoped", "SORT", "app:1"],
  );
  assert_eq!(out, b"+OK\r\n", "{}", text(&out));
  let (out, _) = run(
    &server,
    &mut admin,
    &["ACL", "DRYRUN", "scoped", "SORT", "other:1"],
  );
  let body = text(&out);
  assert!(
    body.starts_with('$') && body.contains("'other:1' key"),
    "{body}"
  );
}

#[test]
fn reset_passes_command_restriction() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "none",
    &["reset", "on", ">pw", "allkeys", "-@all"],
  );
  let mut none = user(&server, "none", 2);
  assert_eq!(run(&server, &mut none, &["RESET"]).0, b"+RESET\r\n");

  set_user(
    &server,
    &mut admin,
    "reader",
    &["reset", "on", ">pw", "allkeys", "-@all", "+@read"],
  );
  let mut reader = user(&server, "reader", 3);
  assert_eq!(run(&server, &mut reader, &["RESET"]).0, b"+RESET\r\n");
}

#[test]
fn wildcard_key_permission_merge_is_unrestricted() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(
    &server,
    &mut admin,
    "merged",
    &["reset", "on", ">pw", "allchannels", "+@all", "%R~*", "%W~*"],
  );
  let record = server
    .auth()
    .get_user("acme", "merged")
    .expect("lookup")
    .expect("merged user");
  assert!(record.policy.is_unrestricted());
  let (out, _) = run(&server, &mut admin, &["ACL", "GETUSER", "merged"]);
  let body = text(&out);
  assert!(body.contains("keys\r\n$2\r\n~*\r\n"), "{body}");
}

#[test]
fn default_user_grant_keeps_command_surface() {
  let server = server_from(auth(&[]));
  let mut admin = admin(&server);
  set_user(&server, &mut admin, "default", &["+get"]);
  let record = server
    .auth()
    .get_user("acme", "default")
    .expect("lookup")
    .expect("default user");
  assert!(record.policy.allows_command(b"GET"));
  assert!(record.policy.allows_command(b"SET"));
  assert!(record.policy.allows_command(b"FLUSHALL"));
}
