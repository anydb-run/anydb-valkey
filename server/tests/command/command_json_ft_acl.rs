//! ACL catalogue coverage for the `JSON.*` and `FT.*` command families.

use anydb_valkey_proto::RespVersion;
use anydb_valkey_server::ValkeySession;

use crate::support::{
  command::{run_str, text},
  snapshot::{MockServer, auth_default_nopass, server_from},
};

fn server() -> MockServer {
  server_from(auth_default_nopass())
}

fn session(client_id: u64) -> ValkeySession {
  ValkeySession::new(RespVersion::Resp2, client_id, [11; 16], 0)
}

async fn admin(server: &MockServer) -> ValkeySession {
  let mut session = session(1);
  let (out, _) = run_str(server, &mut session, &["AUTH", "alice@acme", "secret"]).await;
  assert_eq!(out, b"+OK\r\n");
  session
}

async fn set_user(
  server: &MockServer,
  admin: &mut ValkeySession,
  name: &str,
  clause_li: &[&str],
) -> ValkeySession {
  let mut arg_li = vec!["ACL", "SETUSER", name];
  arg_li.extend_from_slice(clause_li);
  let (out, _) = run_str(server, admin, &arg_li).await;
  assert_eq!(
    out,
    b"+OK\r\n",
    "SETUSER {name} {clause_li:?} failed: {}",
    text(&out)
  );
  let mut user = session(2);
  let auth_cmd = format!("{name}@acme");
  let (out, _) = run_str(server, &mut user, &["AUTH", &auth_cmd, "pw"]).await;
  assert_eq!(out, b"+OK\r\n", "user {name} must authenticate");
  user
}

async fn seed_indexes(server: &MockServer, admin: &mut ValkeySession) {
  for (cmd, want) in [
    (
      vec!["JSON.SET", "app:j", "$", r#"{"name":"ada"}"#],
      "+OK\r\n",
    ),
    (
      vec!["JSON.SET", "other:j", "$", r#"{"name":"bob"}"#],
      "+OK\r\n",
    ),
    (
      vec!["HSET", "app:h", "title", "hello", "color", "red"],
      ":2\r\n",
    ),
    (
      vec!["HSET", "doc:d", "title", "doc", "color", "blue"],
      ":2\r\n",
    ),
    (
      vec![
        "FT.CREATE",
        "appidx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "app:",
        "SCHEMA",
        "title",
        "TEXT",
        "color",
        "TAG",
      ],
      "+OK\r\n",
    ),
    (
      vec![
        "FT.CREATE",
        "docidx",
        "ON",
        "HASH",
        "PREFIX",
        "1",
        "doc:",
        "SCHEMA",
        "title",
        "TEXT",
        "color",
        "TAG",
      ],
      "+OK\r\n",
    ),
    (
      vec![
        "FT.CREATE",
        "allidx",
        "ON",
        "HASH",
        "SCHEMA",
        "title",
        "TEXT",
      ],
      "+OK\r\n",
    ),
  ] {
    let (out, _) = run_str(server, admin, &cmd).await;
    assert_eq!(text(&out), want, "{cmd:?} failed");
  }
}

#[hio::test]
async fn denied_write_categories_block_all_json_and_ft_writes() {
  let server = server();
  let mut admin = admin(&server).await;
  let mut denied = set_user(
    &server,
    &mut admin,
    "nowrite",
    &[
      "reset",
      "on",
      ">pw",
      "allkeys",
      "+@all",
      "-@write",
      "-@dangerous",
      "-@admin",
    ],
  )
  .await;
  let write_li: &[&[&str]] = &[
    &["JSON.SET", "app:j", "$", "1"],
    &["JSON.MSET", "app:j", "$", "1"],
    &["JSON.DEL", "app:j"],
    &["JSON.FORGET", "app:j"],
    &["JSON.MERGE", "app:j", "$", "1"],
    &["JSON.CLEAR", "app:j"],
    &["JSON.NUMINCRBY", "app:j", "$", "1"],
    &["JSON.NUMMULTBY", "app:j", "$", "1"],
    &["JSON.STRAPPEND", "app:j", "$", "x"],
    &["JSON.TOGGLE", "app:j"],
    &["JSON.ARRAPPEND", "app:j", "$", "1"],
    &["JSON.ARRINSERT", "app:j", "$", "0", "1"],
    &["JSON.ARRPOP", "app:j"],
    &["JSON.ARRTRIM", "app:j", "$", "0", "1"],
    &[
      "FT.CREATE",
      "widx",
      "PREFIX",
      "1",
      "w:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
    &["FT.DROPINDEX", "widx"],
    &["FT.ALTER", "widx", "SCHEMA", "ADD", "body", "TEXT"],
    &["FT.ALIASADD", "wa", "widx"],
    &["FT.ALIASDEL", "wa"],
    &["FT.ALIASUPDATE", "wa", "widx"],
    &["FT.CURSOR", "DEL", "appidx", "1"],
  ];
  for cmd in write_li {
    let (out, _) = run_str(&server, &mut denied, cmd).await;
    assert!(
      text(&out).starts_with("-NOPERM"),
      "{cmd:?} must be denied, got {}",
      text(&out)
    );
  }
}

#[hio::test]
async fn restricted_read_user_reads_only_app_prefix_documents() {
  let server = server();
  let mut admin = admin(&server).await;
  seed_indexes(&server, &mut admin).await;
  let mut reader = set_user(
    &server,
    &mut admin,
    "reader",
    &["reset", "on", ">pw", "%R~app:*", "+@read"],
  )
  .await;

  let allowed_li: &[&[&str]] = &[
    &["JSON.GET", "app:j", "$"],
    &["JSON.MGET", "app:j", "app:j", "$"],
    &["JSON.TYPE", "app:j", "$"],
    &["JSON.STRLEN", "app:j", "$.name"],
    &["JSON.ARRLEN", "app:j", "$"],
    &["JSON.ARRINDEX", "app:j", "$", "1"],
    &["JSON.OBJKEYS", "app:j", "$"],
    &["JSON.OBJLEN", "app:j", "$"],
    &["JSON.RESP", "app:j", "$"],
    &["JSON.DEBUG", "MEMORY", "app:j", "$"],
    &["FT.SEARCH", "appidx", "*"],
    &["FT.AGGREGATE", "appidx", "*"],
    &["FT.INFO", "appidx"],
    &["FT._LIST"],
    &["FT.EXPLAIN", "appidx", "*"],
    &["FT.EXPLAINCLI", "appidx", "*"],
    &["FT.TAGVALS", "appidx", "color"],
    &["FT.CURSOR", "READ", "appidx", "1"],
  ];
  for cmd in allowed_li {
    let (out, _) = run_str(&server, &mut reader, cmd).await;
    assert!(
      !text(&out).starts_with("-NOPERM"),
      "{cmd:?} must pass the read ACL, got {}",
      text(&out)
    );
  }

  let denied_li: &[&[&str]] = &[
    &["JSON.GET", "other:j", "$"],
    &["JSON.SET", "app:j", "$", "1"],
    &["JSON.DEL", "app:j"],
    &["FT.SEARCH", "docidx", "*"],
    &["FT.AGGREGATE", "docidx", "*"],
    &["FT.TAGVALS", "docidx", "color"],
    &["FT.CURSOR", "READ", "docidx", "1"],
    &["FT.SEARCH", "allidx", "*"],
    &["FT.AGGREGATE", "allidx", "*"],
    &[
      "FT.CREATE",
      "newidx",
      "PREFIX",
      "1",
      "x:",
      "SCHEMA",
      "t",
      "TEXT",
    ],
  ];
  for cmd in denied_li {
    let (out, _) = run_str(&server, &mut reader, cmd).await;
    assert!(
      text(&out).starts_with("-NOPERM"),
      "{cmd:?} must be denied, got {}",
      text(&out)
    );
  }
}

#[hio::test]
async fn single_command_rules_cat_dryrun_and_multi_exec_agree() {
  let server = server();
  let mut admin = admin(&server).await;
  seed_indexes(&server, &mut admin).await;
  let mut single = set_user(
    &server,
    &mut admin,
    "single",
    &[
      "reset",
      "on",
      ">pw",
      "allkeys",
      "nocommands",
      "+json.get",
      "-json.set",
      "+ft.search",
      "+ft.cursor|read",
      "-ft.cursor|del",
      "+multi",
      "+exec",
    ],
  )
  .await;

  for cmd in [
    &["JSON.GET", "app:j", "$"][..],
    &["FT.SEARCH", "appidx", "*"][..],
    &["FT.CURSOR", "READ", "appidx", "1"][..],
  ] {
    let (out, _) = run_str(&server, &mut single, cmd).await;
    assert!(
      !text(&out).starts_with("-NOPERM"),
      "{cmd:?} must be allowed, got {}",
      text(&out)
    );
  }
  for cmd in [
    &["JSON.SET", "app:j", "$", "1"][..],
    &["FT.CURSOR", "DEL", "appidx", "1"][..],
  ] {
    let (out, _) = run_str(&server, &mut single, cmd).await;
    assert!(
      text(&out).starts_with("-NOPERM"),
      "{cmd:?} must be denied, got {}",
      text(&out)
    );
  }

  let (out, _) = run_str(&server, &mut admin, &["ACL", "CAT", "read"]).await;
  let body = text(&out);
  for name in ["JSON.GET", "FT.SEARCH", "FT.CURSOR|READ"] {
    assert!(body.contains(name), "ACL CAT read missing {name}: {body}");
  }
  let (out, _) = run_str(&server, &mut admin, &["ACL", "CAT", "write"]).await;
  let body = text(&out);
  for name in ["JSON.SET", "FT.CREATE", "FT.CURSOR|DEL"] {
    assert!(body.contains(name), "ACL CAT write missing {name}: {body}");
  }

  for (cmd, allow) in [
    (
      &["ACL", "DRYRUN", "single", "JSON.GET", "app:j", "$"][..],
      true,
    ),
    (
      &["ACL", "DRYRUN", "single", "JSON.SET", "app:j", "$", "1"][..],
      false,
    ),
    (
      &["ACL", "DRYRUN", "single", "FT.SEARCH", "appidx", "*"][..],
      true,
    ),
    (
      &[
        "ACL",
        "DRYRUN",
        "single",
        "FT.CURSOR",
        "READ",
        "appidx",
        "1",
      ][..],
      true,
    ),
    (
      &["ACL", "DRYRUN", "single", "FT.CURSOR", "DEL", "appidx", "1"][..],
      false,
    ),
  ] {
    let (out, _) = run_str(&server, &mut admin, cmd).await;
    assert_eq!(
      out == b"+OK\r\n",
      allow,
      "{cmd:?} dryrun verdict mismatch: {}",
      text(&out)
    );
    if !allow {
      assert!(
        text(&out).starts_with('$'),
        "{cmd:?} must report a bulk reason"
      );
    }
  }

  assert_eq!(
    run_str(&server, &mut single, &["MULTI"]).await.0,
    b"+OK\r\n"
  );
  assert_eq!(
    run_str(&server, &mut single, &["JSON.GET", "app:j", "$"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  assert_eq!(
    run_str(&server, &mut single, &["FT.SEARCH", "appidx", "*"])
      .await
      .0,
    b"+QUEUED\r\n"
  );
  let (out, _) = run_str(&server, &mut single, &["EXEC"]).await;
  assert!(
    text(&out).starts_with("*2\r\n") && !text(&out).contains("NOPERM"),
    "queued module reads must replay, got {}",
    text(&out)
  );
  assert_eq!(
    run_str(&server, &mut single, &["MULTI"]).await.0,
    b"+OK\r\n"
  );
  let (out, _) = run_str(&server, &mut single, &["JSON.SET", "app:j", "$", "1"]).await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_str(&server, &mut single, &["EXEC"]).await;
  assert!(text(&out).starts_with("-EXECABORT"), "got {}", text(&out));
}

#[hio::test]
async fn json_key_permissions_follow_read_and_write_bits() {
  let server = server();
  let mut admin = admin(&server).await;
  seed_indexes(&server, &mut admin).await;

  let mut read_key = set_user(
    &server,
    &mut admin,
    "readkey",
    &["reset", "on", ">pw", "%R~app:*", "+@all"],
  )
  .await;
  let (out, _) = run_str(&server, &mut read_key, &["JSON.GET", "app:j", "$"]).await;
  assert!(!text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  for cmd in [
    &["JSON.SET", "app:j", "$", "1"][..],
    &["JSON.NUMINCRBY", "app:j", "$.name", "1"][..],
  ] {
    let (out, _) = run_str(&server, &mut read_key, cmd).await;
    assert!(
      text(&out).starts_with("-NOPERM"),
      "{cmd:?} needs a write key permission, got {}",
      text(&out)
    );
  }

  let mut write_key = set_user(
    &server,
    &mut admin,
    "writekey",
    &["reset", "on", ">pw", "%W~app:*", "+@all"],
  )
  .await;
  let (out, _) = run_str(
    &server,
    &mut write_key,
    &["JSON.SET", "app:j", "$", r#"{"name":"ada"}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "{}", text(&out));
  let (out, _) = run_str(&server, &mut write_key, &["JSON.GET", "app:j", "$"]).await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "a read needs a read key permission, got {}",
    text(&out)
  );
}
