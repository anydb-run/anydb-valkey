use super::{
  directory::{command_li, start_fake_valkey},
  *,
};

fn bulk(value: &str) -> Vec<u8> {
  format!("${}\r\n{value}\r\n", value.len()).into_bytes()
}

fn ok() -> Vec<u8> {
  b"+OK\r\n".to_vec()
}

fn scan_reply(cursor: &str, rows: &[(&str, &str)]) -> Vec<u8> {
  let mut out = format!(
    "*2\r\n${}\r\n{cursor}\r\n*{}\r\n",
    cursor.len(),
    rows.len() * 2
  )
  .into_bytes();
  for (field, value) in rows {
    out.extend_from_slice(format!("${}\r\n{field}\r\n", field.len()).as_bytes());
    out.extend_from_slice(format!("${}\r\n{value}\r\n", value.len()).as_bytes());
  }
  out
}

const USER_ENABLED: &str = r#"{"name":"member","enabled":true,"effective":true}"#;
const USER_DISABLED: &str = r#"{"name":"guest","enabled":false,"effective":false}"#;
const DB_PUBLISHED: &str =
  r#"{"namespace":0,"engine":"valkey","name":"orders","status":"published","default_user":9}"#;
const DB_STUB: &str =
  r#"{"namespace":0,"engine":"","name":"","status":"retired","default_user":null}"#;

async fn connect_fake(path: &Path) -> Client {
  let mut conf = Conf::new();
  conf.unix(path);
  connect(conf, "admin@org-100", b"pw").await.unwrap()
}

#[hio::test]
async fn user_lifecycle_maps_commands_and_returns_user_ids() {
  let (_dir, path, seen, _server) = start_fake_valkey(vec![
    bulk("9"),
    bulk("10"),
    ok(),
    ok(),
    ok(),
    ok(),
    ok(),
    ok(),
  ]);
  let client = connect_fake(&path).await;
  assert_eq!(client.create_user("member", None).await.unwrap(), 9);
  assert_eq!(client.create_user("default", Some(42)).await.unwrap(), 10);
  client.bind_user_role(9, "Valkey", 200).await.unwrap();
  client
    .rotate_user_credential("PG", 200, b"verifier")
    .await
    .unwrap();
  client.grant_db(3, 9).await.unwrap();
  client.revoke_db(3, 9).await.unwrap();
  client.stop_user(9).await.unwrap();
  client.resume_user(9).await.unwrap();
  let sent = command_li(&seen);
  assert_eq!(sent.len(), 8);
  assert_eq!(sent[0], ["ANYDB.USER.CREATE", "member"]);
  assert_eq!(sent[1], ["ANYDB.USER.CREATE", "default", "42"]);
  assert_eq!(sent[2], ["ANYDB.USER.BIND", "9", "valkey", "200"]);
  assert_eq!(sent[3], ["ANYDB.USER.ROTATE", "pg", "200", "verifier"]);
  assert_eq!(sent[4], ["ANYDB.DB.GRANT", "3", "9"]);
  assert_eq!(sent[5], ["ANYDB.DB.REVOKE", "3", "9"]);
  assert_eq!(sent[6], ["ANYDB.USER.STOP", "9"]);
  assert_eq!(sent[7], ["ANYDB.USER.RESUME", "9"]);
}

#[hio::test]
async fn user_lifecycle_rejects_invalid_parameters_before_sending() {
  let (_dir, path, seen, _server) = start_fake_valkey(vec![]);
  let client = connect_fake(&path).await;
  let long_name = "a".repeat(129);
  let long_verifier = vec![b'v'; 1025];
  for result in [
    client.create_user("", None).await,
    client.create_user("bad@name", None).await,
    client.create_user(" padded", None).await,
    client.create_user(&long_name, None).await,
    client.create_user("member", Some(0)).await,
    client.bind_user_role(0, "valkey", 1).await.map(|()| 0),
    client.bind_user_role(1, "mysql", 1).await.map(|()| 0),
    client.bind_user_role(1, "postgres", 1).await.map(|()| 0),
    client.bind_user_role(1, "valkey", 0).await.map(|()| 0),
    client
      .rotate_user_credential("nope", 1, b"v")
      .await
      .map(|()| 0),
    client
      .rotate_user_credential("valkey", 0, b"v")
      .await
      .map(|()| 0),
    client
      .rotate_user_credential("valkey", 1, b"")
      .await
      .map(|()| 0),
    client
      .rotate_user_credential("valkey", 1, &long_verifier)
      .await
      .map(|()| 0),
    client.grant_db(0, 1).await.map(|()| 0),
    client.grant_db(1, 0).await.map(|()| 0),
    client.revoke_db(0, 1).await.map(|()| 0),
    client.stop_user(0).await.map(|()| 0),
    client.resume_user(0).await.map(|()| 0),
    client.db_user_page(0, 0).await.map(|_| 0),
    client.db_user_li(0).await.map(|_| 0),
    client.user_db_page(0, 0).await.map(|_| 0),
    client.user_db_li(0).await.map(|_| 0),
  ] {
    assert!(result.is_err());
  }
  for (err, want) in [
    (client.create_user("", None).await.unwrap_err(), "user name"),
    (
      client.bind_user_role(1, "mysql", 1).await.unwrap_err(),
      "engine",
    ),
    (
      client
        .rotate_user_credential("valkey", 1, b"")
        .await
        .unwrap_err(),
      "verifier",
    ),
    (client.grant_db(0, 1).await.unwrap_err(), "identifier"),
    (client.user_db_page(0, 0).await.unwrap_err(), "identifier"),
  ] {
    assert!(matches!(
      err,
      Error::UserName | Error::Engine | Error::Verifier | Error::Id
    ));
    assert!(err.to_string().contains(want), "{err}");
  }
  assert!(command_li(&seen).is_empty());
}

#[hio::test]
async fn grant_pages_decode_rows_and_preserve_cursor() {
  let (_dir, path, seen, _server) = start_fake_valkey(vec![
    scan_reply("7", &[("9", USER_ENABLED), ("10", USER_DISABLED)]),
    scan_reply("0", &[("11", USER_ENABLED)]),
    scan_reply("0", &[("3", DB_PUBLISHED), ("4", DB_STUB)]),
  ]);
  let client = connect_fake(&path).await;
  let (next, users) = client.db_user_page(3, 0).await.unwrap();
  assert_eq!(next, 7);
  assert_eq!(
    users,
    [
      DbUser {
        user: 9,
        name: "member".into(),
        enabled: true,
        effective: true,
      },
      DbUser {
        user: 10,
        name: "guest".into(),
        enabled: false,
        effective: false,
      },
    ]
  );
  let (next, rest) = client.db_user_page(3, 7).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(rest.len(), 1);
  assert_eq!(rest[0].user, 11);
  let (next, db_li) = client.user_db_page(9, 0).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(
    db_li,
    [
      UserDb {
        db: 3,
        namespace: 0,
        engine: "valkey".into(),
        name: "orders".into(),
        status: DbStatus::Published,
        default_user: Some(9),
      },
      UserDb {
        db: 4,
        namespace: 0,
        engine: String::new(),
        name: String::new(),
        status: DbStatus::Retired,
        default_user: None,
      },
    ]
  );
  let sent = command_li(&seen);
  assert_eq!(sent[0], ["HSCAN", "db:3:user", "0", "COUNT", "64"]);
  assert_eq!(sent[1], ["HSCAN", "db:3:user", "7", "COUNT", "64"]);
  assert_eq!(sent[2], ["HSCAN", "user:9:db", "0", "COUNT", "64"]);
}

#[hio::test]
async fn grant_pages_reject_unexpected_rows() {
  let (_dir, path, _, _server) = start_fake_valkey(vec![
    scan_reply("0", &[("07", USER_ENABLED)]),
    scan_reply("0", &[("0", USER_ENABLED)]),
    scan_reply(
      "0",
      &[(
        "9",
        r#"{"name":"member","enabled":true,"effective":true,"extra":1}"#,
      )],
    ),
    scan_reply(
      "0",
      &[("9", r#"{"name":"member","enabled":false,"effective":true}"#)],
    ),
    scan_reply("0", &[("9", "{")]),
    scan_reply(
      "0",
      &[(
        "3",
        r#"{"namespace":0,"engine":"mysql","name":"orders","status":"published","default_user":9}"#,
      )],
    ),
    scan_reply(
      "0",
      &[(
        "3",
        r#"{"namespace":0,"engine":"valkey","name":"","status":"published","default_user":9}"#,
      )],
    ),
    scan_reply(
      "0",
      &[(
        "3",
        r#"{"namespace":0,"engine":"valkey","name":"orders","status":"unknown","default_user":9}"#,
      )],
    ),
  ]);
  let client = connect_fake(&path).await;
  for _ in 0..5 {
    assert!(matches!(client.db_user_page(3, 0).await, Err(Error::Row)));
  }
  for _ in 0..3 {
    assert!(matches!(client.user_db_page(9, 0).await, Err(Error::Row)));
  }
}

#[hio::test]
async fn grant_lists_deduplicate_pages_and_reject_bad_cursors() {
  let (_dir, path, _, _server) = start_fake_valkey(vec![
    scan_reply("7", &[("9", USER_ENABLED)]),
    scan_reply("0", &[("9", USER_ENABLED), ("10", USER_DISABLED)]),
    scan_reply("7", &[("9", USER_ENABLED)]),
    scan_reply("0", &[("9", USER_DISABLED)]),
    scan_reply("5", &[("9", USER_ENABLED)]),
    scan_reply("5", &[("10", USER_DISABLED)]),
  ]);
  let client = connect_fake(&path).await;
  let users = client.db_user_li(3).await.unwrap();
  assert_eq!(users.len(), 2);
  assert_eq!((users[0].user, users[1].user), (9, 10));
  assert!(matches!(
    client.db_user_li(3).await,
    Err(Error::RowConflict)
  ));
  assert!(matches!(client.db_user_li(3).await, Err(Error::Row)));
}

#[hio::test]
async fn grant_listing_round_trips_through_standard_valkey() {
  let server = Server::start().await;
  let admin = server.admin().await;
  admin.hset("db:3:user", "9", USER_ENABLED).await.unwrap();
  admin.hset("db:3:user", "10", USER_DISABLED).await.unwrap();
  admin.hset("user:9:db", "3", DB_PUBLISHED).await.unwrap();
  admin.hset("user:9:db", "4", DB_STUB).await.unwrap();
  let (next, page) = admin.db_user_page(3, 0).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(page.len(), 2);
  let users = admin.db_user_li(3).await.unwrap();
  assert_eq!(
    users.iter().map(|user| user.user).collect::<Vec<_>>(),
    [9, 10]
  );
  let (next, page) = admin.user_db_page(9, 0).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(page.len(), 2);
  let db_li = admin.user_db_li(9).await.unwrap();
  assert_eq!(db_li.iter().map(|db| db.db).collect::<Vec<_>>(), [3, 4]);
  assert_eq!(db_li[0].status, DbStatus::Published);
  assert_eq!(db_li[1].status, DbStatus::Retired);
}

#[hio::test]
async fn org_pages_decode_rows_and_preserve_cursor() {
  let (_dir, path, seen, _server) = start_fake_valkey(vec![
    scan_reply("0", &[]),
    scan_reply("0", &[]),
    scan_reply("7", &[("9", USER_ENABLED)]),
    scan_reply("0", &[("11", USER_DISABLED)]),
    scan_reply("7", &[("3", DB_PUBLISHED)]),
    scan_reply("0", &[("4", DB_STUB)]),
  ]);
  let client = connect_fake(&path).await;
  let (next, empty_users) = client.org_user_page(0).await.unwrap();
  assert_eq!((next, empty_users), (0, vec![]));
  let (next, empty_dbs) = client.org_db_page(0).await.unwrap();
  assert_eq!((next, empty_dbs), (0, vec![]));
  let (next, users) = client.org_user_page(0).await.unwrap();
  assert_eq!(next, 7);
  assert_eq!(
    users,
    [DbUser {
      user: 9,
      name: "member".into(),
      enabled: true,
      effective: true,
    }]
  );
  let (next, rest) = client.org_user_page(7).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(rest[0].user, 11);
  assert_eq!(rest[0].name, "guest");
  let (next, db_li) = client.org_db_page(0).await.unwrap();
  assert_eq!(next, 7);
  assert_eq!(
    db_li,
    [UserDb {
      db: 3,
      namespace: 0,
      engine: "valkey".into(),
      name: "orders".into(),
      status: DbStatus::Published,
      default_user: Some(9),
    }]
  );
  let (next, rest) = client.org_db_page(7).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(rest[0].db, 4);
  assert_eq!(rest[0].status, DbStatus::Retired);
  let sent = command_li(&seen);
  assert_eq!(sent[0], ["HSCAN", "user", "0", "COUNT", "64"]);
  assert_eq!(sent[1], ["HSCAN", "db", "0", "COUNT", "64"]);
  assert_eq!(sent[2], ["HSCAN", "user", "0", "COUNT", "64"]);
  assert_eq!(sent[3], ["HSCAN", "user", "7", "COUNT", "64"]);
  assert_eq!(sent[4], ["HSCAN", "db", "0", "COUNT", "64"]);
  assert_eq!(sent[5], ["HSCAN", "db", "7", "COUNT", "64"]);
}

#[hio::test]
async fn org_lists_deduplicate_pages_and_reject_bad_cursors() {
  let (_dir, path, _seen, _server) = start_fake_valkey(vec![
    scan_reply("7", &[("9", USER_ENABLED)]),
    scan_reply("0", &[("9", USER_ENABLED), ("10", USER_DISABLED)]),
    scan_reply("7", &[("9", USER_ENABLED)]),
    scan_reply("0", &[("9", USER_DISABLED)]),
    scan_reply("5", &[("9", USER_ENABLED)]),
    scan_reply("5", &[("10", USER_DISABLED)]),
    scan_reply("garbage", &[("9", USER_ENABLED)]),
    scan_reply("7", &[("3", DB_PUBLISHED)]),
    scan_reply("0", &[("3", DB_PUBLISHED), ("4", DB_STUB)]),
    scan_reply("7", &[("3", DB_PUBLISHED)]),
    scan_reply(
      "0",
      &[(
        "3",
        r#"{"namespace":0,"engine":"valkey","name":"renamed","status":"published","default_user":9}"#,
      )],
    ),
    scan_reply("5", &[("3", DB_PUBLISHED)]),
    scan_reply("5", &[("4", DB_STUB)]),
    scan_reply("garbage", &[("3", DB_PUBLISHED)]),
  ]);
  let client = connect_fake(&path).await;
  let users = client.org_user_li().await.unwrap();
  assert_eq!(
    users.iter().map(|user| user.user).collect::<Vec<_>>(),
    [9, 10]
  );
  assert!(matches!(
    client.org_user_li().await,
    Err(Error::RowConflict)
  ));
  assert!(matches!(client.org_user_li().await, Err(Error::Row)));
  assert!(matches!(
    client.org_user_page(0).await,
    Err(Error::Valkey(_))
  ));

  let db_li = client.org_db_li().await.unwrap();
  assert_eq!(db_li.iter().map(|db| db.db).collect::<Vec<_>>(), [3, 4]);
  assert!(matches!(client.org_db_li().await, Err(Error::RowConflict)));
  assert!(matches!(client.org_db_li().await, Err(Error::Row)));
  assert!(matches!(client.org_db_page(0).await, Err(Error::Valkey(_))));
}

#[hio::test]
async fn org_views_reject_malformed_and_foreign_rows() {
  let (_dir, path, _seen, _server) = start_fake_valkey(vec![
    scan_reply("0", &[("07", USER_ENABLED)]),
    scan_reply("0", &[("0", USER_ENABLED)]),
    scan_reply(
      "0",
      &[(
        "9",
        r#"{"name":"member","enabled":true,"effective":true,"org":43}"#,
      )],
    ),
    scan_reply(
      "0",
      &[("9", r#"{"name":"member","enabled":false,"effective":true}"#)],
    ),
    scan_reply("0", &[("9", "{")]),
    scan_reply("0", &[("03", DB_PUBLISHED)]),
    scan_reply(
      "0",
      &[(
        "3",
        r#"{"namespace":0,"engine":"valkey","name":"orders","status":"published","default_user":9,"org":43}"#,
      )],
    ),
    scan_reply(
      "0",
      &[(
        "3",
        r#"{"namespace":0,"engine":"mysql","name":"orders","status":"published","default_user":9}"#,
      )],
    ),
    scan_reply(
      "0",
      &[(
        "3",
        r#"{"namespace":0,"engine":"valkey","name":"","status":"published","default_user":9}"#,
      )],
    ),
    scan_reply(
      "0",
      &[(
        "3",
        r#"{"namespace":0,"engine":"valkey","name":"orders","status":"unknown","default_user":9}"#,
      )],
    ),
  ]);
  let client = connect_fake(&path).await;
  for _ in 0..5 {
    assert!(matches!(client.org_user_page(0).await, Err(Error::Row)));
  }
  for _ in 0..5 {
    assert!(matches!(client.org_db_page(0).await, Err(Error::Row)));
  }
}

#[hio::test]
async fn org_listing_round_trips_through_standard_valkey() {
  let server = Server::start().await;
  let admin = server.admin().await;
  admin.hset("user", "9", USER_ENABLED).await.unwrap();
  admin.hset("user", "10", USER_DISABLED).await.unwrap();
  admin.hset("db", "3", DB_PUBLISHED).await.unwrap();
  admin.hset("db", "4", DB_STUB).await.unwrap();
  let (next, page) = admin.org_user_page(0).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(page.len(), 2);
  let users = admin.org_user_li().await.unwrap();
  assert_eq!(
    users.iter().map(|user| user.user).collect::<Vec<_>>(),
    [9, 10]
  );
  let (next, page) = admin.org_db_page(0).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(page.len(), 2);
  let db_li = admin.org_db_li().await.unwrap();
  assert_eq!(db_li.iter().map(|db| db.db).collect::<Vec<_>>(), [3, 4]);
  assert_eq!(db_li[0].status, DbStatus::Published);
  assert_eq!(db_li[1].status, DbStatus::Retired);
}
