use anydb_admin::usage::GapStatus;
use hio::tcp::TcpListener;

use super::*;

async fn start_tikv(
  prefix: &str,
  plane: Option<&str>,
) -> Result<(Server, Conf, Client, u16), Error> {
  let dir = tempdir_in("/tmp").unwrap();
  let bin = env::var_os("ANYDBD_BIN").expect("set ANYDBD_BIN to anydbd");
  let pd = env::var("ANYDB_TEST_PD").expect("set ANYDB_TEST_PD to a disposable PD endpoint");
  let listener = TcpListener::bind(current_net_core(), "127.0.0.1:0").unwrap();
  let addr = listener.local_addr().unwrap();
  let bind = addr.to_string();
  let arg_li = [
    "--pd-endpoint-li",
    &pd,
    "--keyspace-prefix",
    prefix,
    "--auto-create-keyspace",
    "true",
    "--worker-core-cnt",
    "1",
    "--admin-listen",
    "127.0.0.1:0",
    // A full-width compute ID must also work on the PostgreSQL listener.
    "--node-id",
    match plane {
      Some("management") => "65580",
      _ => "65579",
    },
    "--pg-enabled",
    "true",
    "--pg-plain-listen",
    "127.0.0.1:0",
    "--mariadb-enabled",
    "false",
    "--oracle-enabled",
    "false",
    "--valkey-enabled",
    "true",
    "--valkey-plain-listen",
    &bind,
  ]
  .map(|arg| PathView::from(Path::new(arg)));
  let mut vars = Vec::from(
    ["ANYDB_VALKEY_PASSWORD", "ANYDB_POSTGRESQL_PASSWORD"].map(|name| {
      (
        PathView::from(Path::new(name)),
        PathView::from(Path::new("fixture")),
      )
    }),
  );
  if let Some(plane) = plane {
    vars.push((
      PathView::from(Path::new("ANYDB_VALKEY_PLANE")),
      PathView::from(Path::new(plane)),
    ));
  }
  let opt = SpawnOpt::new()
    .with_arg_li(&arg_li)
    .with_env_li(&vars)
    .with_cwd(Some(PathView::from(dir.path())));
  drop(listener);
  let child = current_driver()
    .proc_spawn(PathView::from(Path::new(&bin)), &opt, &[])
    .unwrap();
  let server = Server {
    pid: child.pid,
    dir,
    proxy: None,
    binding: Rc::new(RefCell::new(ProxyState::default())),
  };
  let mut conf = Conf::new();
  conf.addr("127.0.0.1", addr.port());
  // Startup can resolve three keyspaces sequentially, each with a 15 s budget.
  let mut remaining = 1000;
  loop {
    match connect(conf.clone(), "default", b"fixture").await {
      Ok(client) => return Ok((server, conf, client, addr.port())),
      Err(err) if remaining == 0 => return Err(err),
      Err(_) => {
        remaining -= 1;
        sleep(Duration::from_millis(50)).await;
      }
    }
  }
}

#[hio::test]
#[ignore = "requires valkey-cli, anydbd and a disposable PD/TiKV cluster"]
async fn management_anydb_tikv() {
  let dir = Builder::new().prefix("sys_").tempdir_in("/tmp").unwrap();
  let prefix = dir.path().file_name().unwrap().to_str().unwrap();
  let (server, conf, sys, port) = start_tikv(prefix, Some("management")).await.unwrap();
  assert_eq!(sys.get_org(1, 42).await.unwrap(), None);
  let id = sys.ensure_org(1, 42).await.unwrap();
  assert_ne!(sys.ensure_org(2, 42).await.unwrap(), id);
  assert_eq!(
    valkey_cli(port, "default", "fixture", &["ANYDB.ORG.ENSURE", "1", "42"]).await,
    id.to_string()
  );
  assert_eq!(
    valkey_cli(port, "default", "fixture", &["ANYDB.ORG.GET", "1", "42"]).await,
    id.to_string()
  );
  assert!(matches!(
    sys
      .exec::<Val>(Cmd::new("ANYDB.ORG.LOOKUP").arg(1).arg(42))
      .await,
    Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm
  ));
  assert_eq!(sys.get_db(1, 42, 0, 7).await.unwrap(), None);
  assert!(matches!(
    sys
      .exec::<Val>(
        Cmd::new("ANYDB.DB.LOOKUP")
          .arg(1)
          .arg(42)
          .arg(0)
          .arg(7)
      )
      .await,
    Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm
  ));
  let peer = connect(conf, "default", b"fixture").await.unwrap();
  let request = DbRequest {
    source: 1,
    namespace: 0,
    binding: 42,
    ticket: 7,
    engine: "pg",
    name: "orders",
  };
  // PostgreSQL SCRAM verifier for the test-only password "db-fixture".
  let verifier = b"SCRAM-SHA-256$4096:YW55ZGItbGl2ZS1wcm9iZQ==$Z7IyVHuEmTwBJ1738e6S5/LumYqyyi/VPOgOV8R5UFc=:Wu3wBsbNYIa4qPha/Bj82YVi6fbMO6LW/kQTZpEpxrs=";
  assert!(sys.create_db(request, b"not-a-verifier").await.is_err());
  let (left, right) = hio::join(
    sys.create_db(request, verifier),
    peer.create_db(request, verifier),
  )
  .await;
  let created = left.unwrap();
  assert_eq!(created, right.unwrap());
  drop(peer);
  assert_eq!(created.org, id);
  assert_eq!(sys.stop_org(1, 42).await.unwrap(), id);
  assert_eq!(sys.get_org(1, 42).await.unwrap(), Some(id));
  assert_eq!(sys.ensure_org(1, 42).await.unwrap(), id);
  assert!(sys.create_db(request, verifier).await.is_err());
  assert!(matches!(
    sys.get_db(1, 42, 0, 7).await,
    Err(Error::Valkey(ValkeyError::Server(e))) if e.kind == ErrKind::NoPerm
  ));
  assert_eq!(
    valkey_cli(port, "default", "fixture", &["ANYDB.ORG.RESUME", "1", "42"]).await,
    id.to_string()
  );
  assert_eq!(
    sys.get_db(1, 42, 0, 7).await.unwrap(),
    Some(created.clone())
  );
  assert_eq!(
    valkey_cli(port, "default", "fixture", &["ANYDB.ORG.STOP", "1", "42"]).await,
    id.to_string()
  );
  assert_eq!(sys.get_org(1, 42).await.unwrap(), Some(id));
  assert!(matches!(
    sys.get_db(1, 42, 0, 7).await,
    Err(Error::Valkey(ValkeyError::Server(e))) if e.kind == ErrKind::NoPerm
  ));
  assert_eq!(sys.resume_org(1, 42).await.unwrap(), id);
  assert_eq!(created.pg_database().unwrap(), format!("db_{}", created.db));
  assert_eq!(sys.get_db(2, 42, 0, 7).await.unwrap(), None);
  assert_eq!(sys.get_db(1, 42, 9, 7).await.unwrap(), None);
  assert!(
    sys
      .create_db(
        DbRequest {
          ticket: 12,
          ..request
        },
        verifier
      )
      .await
      .is_err()
  );
  assert!(
    sys
      .create_db(
        DbRequest {
          name: "other",
          ..request
        },
        verifier
      )
      .await
      .is_err()
  );
  let reply = valkey_cli(
    port,
    "default",
    "fixture",
    &["ANYDB.DB.GET", "1", "42", "0", "7"],
  )
  .await;
  assert_eq!(reply.lines().nth(5), Some(created.db.to_string().as_str()));
  assert_eq!(
    sys.get_db(1, 42, 0, 7).await.unwrap(),
    Some(created.clone())
  );
  assert_eq!(
    valkey_cli(port, "default", "fixture", &["ANYDB.ORG.GET", "2", "42"]).await,
    sys.get_org(2, 42).await.unwrap().unwrap().to_string()
  );
  assert_eq!(created, sys.create_db(request, verifier).await.unwrap());
  let second = sys
    .create_db(
      DbRequest {
        namespace: u64::MAX,
        ..request
      },
      verifier,
    )
    .await
    .unwrap();
  assert_ne!(second.user, created.user);
  assert_ne!(second.db, created.db);
  assert!(sys.create_db(request, b"SCRAM-SHA-256$4096:YW55ZGItbGl2ZS1wcm9iZQ==$Os2q5h82QWV/zi9FwKrtuTMCKcTbRgwQQWLKZevqRhQ=:8wp7YVNLQzmislwwtodo7RB/SOFoTWXn7VjA9uRafZs=").await.is_err());
  let vk = sys
    .create_db(
      DbRequest {
        ticket: 8,
        engine: "valkey",
        ..request
      },
      valkey_verifier(b"cache-pass").unwrap().as_bytes(),
    )
    .await
    .unwrap();
  assert_eq!(vk.org, created.org);
  assert_ne!(vk.db, created.db);
  drop((sys, server));
  let (_server, _, sys, _) = start_tikv(prefix, Some("management")).await.unwrap();
  assert_eq!(sys.get_org(1, 42).await.unwrap(), Some(id));
  assert_eq!(sys.create_db(request, verifier).await.unwrap(), created);
  assert_eq!(sys.get_db(1, 42, 0, 7).await.unwrap(), Some(created));
  assert_eq!(sys.get_db(1, 42, u64::MAX, 7).await.unwrap(), Some(second));
  assert_eq!(sys.get_db(1, 42, 0, 8).await.unwrap(), Some(vk));

  let dir = Builder::new().prefix("usage_").tempdir_in("/tmp").unwrap();
  let prefix = dir.path().file_name().unwrap().to_str().unwrap();
  let (_billing, _conf, admin, port) = start_tikv(prefix, Some("management")).await.unwrap();
  let (_business, _business_conf, publisher, _) = start_tikv(prefix, None).await.unwrap();
  let (_, org_page): HscanPage = admin.hscan("org", 0, ScanOpt::new()).await.unwrap();
  let usage_org = org_page
    .iter()
    .find_map(|(field, value)| {
      value
        .contains("\"name\":\"anydb\"")
        .then(|| field.parse::<u64>().unwrap())
    })
    .unwrap();
  let test_dir = TestDirectory::default();
  let month = 202612;
  let total_key = format!("usage:{usage_org}:{month}");
  let user_key = format!("{total_key}:user:7");
  assert_eq!(
    admin.hget::<String>(&total_key, "pg:1").await.unwrap(),
    None
  );
  let receipt = usage_receipt(usage_org, "pg", 1, "orders");
  assert!(
    pending(&publisher, &test_dir, &receipt, month)
      .await
      .unwrap()
  );
  let pending_row = admin
    .hget::<String>(&total_key, "pg:1")
    .await
    .unwrap()
    .unwrap();
  assert!(pending_row.contains("orders"), "{pending_row}");
  assert!(pending_row.contains("\"usage\":null"), "{pending_row}");
  let pending_user = admin
    .hget::<String>(&user_key, "pg:1")
    .await
    .unwrap()
    .unwrap();
  assert!(pending_user.contains("orders"), "{pending_user}");
  let usage = Usage {
    as_of_ms: 1_797_000_000_000,
    cpu_us: 100,
    storage_byte: 0,
    storage_byte_day: 0,
    gap: GapStatus::Confirmed,
  };
  assert!(
    publish(
      &publisher,
      &test_dir,
      &receipt,
      month,
      &[(0, usage), (7, usage)]
    )
    .await
    .unwrap()
  );
  assert!(
    !publish(
      &publisher,
      &test_dir,
      &receipt,
      month,
      &[(0, usage), (7, usage)]
    )
    .await
    .unwrap()
  );
  assert!(
    !pending(&publisher, &test_dir, &receipt, month)
      .await
      .unwrap()
  );
  let expected_row = valkey_cli(port, "default", "fixture", &["HGET", &total_key, "pg:1"]).await;
  assert!(expected_row.contains("orders"), "{expected_row}");
  assert!(expected_row.contains("\"source\":1"), "{expected_row}");
  drop(admin);
  drop(_billing);
  let (_billing, _conf, admin, port) = start_tikv(prefix, Some("management")).await.unwrap();
  let row = valkey_cli(port, "default", "fixture", &["HGET", &total_key, "pg:1"]).await;
  assert_eq!(row, expected_row);
  let scanned = valkey_cli(port, "default", "fixture", &["HSCAN", &total_key, "0"]).await;
  assert!(scanned.contains("pg:1"), "{scanned}");
  let detail = publisher
    .hget::<String>(&user_key, "pg:1")
    .await
    .unwrap()
    .unwrap();
  assert!(detail.contains("\"usage\""), "{detail}");
  assert!(!detail.contains("\"name\""), "{detail}");
  let (code, reply) = valkey_cli_run(
    port,
    "default",
    "fixture",
    &["HGET", &format!("usage:{month}"), "pg:1"],
  )
  .await;
  assert_ne!(
    code, 0,
    "platform shorthand unexpectedly succeeded: {reply}"
  );
  assert!(reply.contains("NOPERM"), "{reply}");
  let ahead = Usage {
    as_of_ms: usage.as_of_ms + 1000,
    cpu_us: 200,
    gap: GapStatus::Confirmed,
    ..usage
  };
  put_detail(&publisher, &user_key, "pg:1", &ahead)
    .await
    .unwrap();
  for args in [
    ["HGET", user_key.as_str(), "pg:1"].as_slice(),
    ["HMGET", user_key.as_str(), "pg:1"].as_slice(),
    ["HSCAN", user_key.as_str(), "0"].as_slice(),
  ] {
    let (code, reply) = valkey_cli_run(port, "default", "fixture", args).await;
    assert_ne!(code, 0, "{args:?} unexpectedly succeeded: {reply}");
    assert!(
      reply.contains("CONFLICT") || reply.contains("ECORRUPT"),
      "{args:?} returned {reply}"
    );
  }
  let total = valkey_cli(port, "default", "fixture", &["HGET", &total_key, "pg:1"]).await;
  assert!(total.contains("orders"), "{total}");
  assert!(
    admin
      .exec::<i64>(Cmd::new("DEL").arg(&total_key))
      .await
      .is_err()
  );

  let user_dir = Builder::new().prefix("user_").tempdir_in("/tmp").unwrap();
  let user_prefix = user_dir.path().file_name().unwrap().to_str().unwrap();
  let (_user_daemon, user_conf, admin, _) =
    start_tikv(user_prefix, Some("management")).await.unwrap();
  let (_, db_page): HscanPage = admin.hscan("db", 0, ScanOpt::new()).await.unwrap();
  assert!(db_page.is_empty(), "{db_page:?}");
  let missing_db = 1;
  let user = admin.create_user("member", None).await.unwrap();
  assert_eq!(admin.create_user("member", None).await.unwrap(), user);
  assert!(admin.create_user("member", Some(missing_db)).await.is_err());
  assert!(admin.grant_db(missing_db, user).await.is_err());
  admin.revoke_db(missing_db, user).await.unwrap();
  assert!(admin.user_db_li(user).await.unwrap().is_empty());
  assert_eq!(admin.create_user("member", None).await.unwrap(), user);
  assert!(admin.user_db_li(user).await.unwrap().is_empty());
  let bind_admin = connect(user_conf.clone(), "default", b"fixture")
    .await
    .unwrap();
  bind_admin.bind_user_role(user, "valkey", 1).await.unwrap();
  drop(bind_admin);
  let admin = connect(user_conf.clone(), "default", b"fixture")
    .await
    .unwrap();
  let user_li = admin.org_user_li().await.unwrap();
  assert!(
    user_li
      .iter()
      .any(|row| row.user == user && row.name == "member" && row.enabled && row.effective),
    "{user_li:?}"
  );
  let old = connect(user_conf.clone(), "default", b"fixture")
    .await
    .unwrap();
  admin.stop_user(user).await.unwrap();
  let mut closed = false;
  for _ in 0..200 {
    if old.exec::<String>(Cmd::new("PING")).await.is_err() {
      closed = true;
      break;
    }
    sleep(Duration::from_millis(25)).await;
  }
  assert!(closed, "stopped user's old session stayed usable");
  assert!(connect(user_conf, "default", b"fixture").await.is_err());
}

#[test]
fn reject_malformed_receipt_fields() {
  for (org, db, engine, name) in [
    (0, 1, "pg", "orders"),
    (1, 0, "pg", "orders"),
    (1, 1, "unknown", "orders"),
    (1, 2, "pg", "wrong login"),
    (
      1,
      1,
      "pg",
      "0123456789012345678901234567890123456789012345678901234567890123",
    ),
    (1, 1, "pg", ""),
    (1, 1, "valkey", " cache"),
    (1, 1, "pg", "bad\nname"),
  ] {
    let reply = Val::Array(vec![
      Val::Int(1),
      Val::Int(42),
      Val::Int(0),
      Val::Int(7),
      Val::Int(org),
      Val::Int(db),
      Val::Int(2),
      Val::Int(3),
      Val::Bulk(LocalBuf::from_static(engine.as_bytes())),
      Val::Bulk(LocalBuf::from_static(name.as_bytes())),
      Val::Bulk(LocalBuf::from_static(b"org")),
      Val::Bulk(LocalBuf::from_static(b"db_1")),
    ]);
    assert!(DbReceipt::from_val(reply).is_err());
  }
}

#[hio::test]
#[ignore = "requires valkey-cli, anydbd and a disposable PD/TiKV cluster"]
async fn system_failure_anydb_tikv() {
  let dir = Builder::new().prefix("fail_").tempdir_in("/tmp").unwrap();
  let prefix = dir.path().file_name().unwrap().to_str().unwrap();
  let request = DbRequest {
    source: 1,
    namespace: 0,
    binding: 42,
    ticket: 7,
    engine: "valkey",
    name: "orders",
  };
  let pass = b"db-fixture";
  let verifier = valkey_verifier(pass).unwrap();
  // A business plane has no system entry, so directory commands fail explicitly.
  let (server, _, client, _) = start_tikv(prefix, None).await.unwrap();
  assert_eq!(
    client
      .exec::<i64>(Cmd::new("EXISTS").arg("db:allocation:v1"))
      .await
      .unwrap(),
    0
  );
  for err in [
    client.ensure_org(1, 42).await.unwrap_err(),
    client
      .create_db(request, verifier.as_bytes())
      .await
      .unwrap_err(),
    client.get_db(1, 42, 0, 7).await.unwrap_err(),
  ] {
    assert!(
      matches!(err, Error::Valkey(ValkeyError::Server(ref e)) if e.msg.contains("unknown command")),
      "{err:?}"
    );
  }
  drop((client, server));
  // Reopen the same keyspace on the system plane: the failed entry created no
  // organization, logical database, temporary password or user permission.
  let (server, _, sys, _) = start_tikv(prefix, Some("management")).await.unwrap();
  assert_eq!(sys.get_org(1, 42).await.unwrap(), None);
  assert!(matches!(
    sys.get_db(1, 42, 0, 7).await,
    Err(Error::Valkey(ValkeyError::Server(e))) if e.msg.contains("NOORG")
  ));
  let org = sys.ensure_org(1, 42).await.unwrap();
  // An unavailable engine fails before reserving the ticket or publishing a receipt.
  assert!(matches!(
    sys
      .create_db(
        DbRequest {
          engine: "mariadb",
          ..request
        },
        verifier.as_bytes(),
      )
      .await,
    Err(Error::Valkey(ValkeyError::Server(e))) if e.msg.contains("engine unavailable")
  ));
  assert_eq!(sys.get_db(1, 42, 0, 7).await.unwrap(), None);
  // The same ticket and name remain available only to a successful request.
  let created = sys.create_db(request, verifier.as_bytes()).await.unwrap();
  assert_eq!(created.org, org);
  assert_eq!(sys.get_db(1, 42, 0, 7).await.unwrap(), Some(created));
  drop((sys, server));
}

#[hio::test]
#[ignore = "requires valkey-cli, anydbd and a disposable PD/TiKV cluster"]
async fn named_valkey_anydb_tikv() {
  let dir = Builder::new().prefix("named_").tempdir_in("/tmp").unwrap();
  let prefix = dir.path().file_name().unwrap().to_str().unwrap();
  let (_system, sys_conf, sys, _) = start_tikv(prefix, Some("management")).await.unwrap();
  sys.ensure_org(1, 42).await.unwrap();
  sys.ensure_org(2, 42).await.unwrap();
  let req = DbRequest {
    source: 1,
    namespace: 0,
    binding: 42,
    ticket: 8,
    engine: "valkey",
    name: "orders",
  };
  let pass = b"db-fixture";
  let digest = valkey_verifier(pass).unwrap();
  let hash = digest.as_bytes();
  assert!(sys.create_db(req, pass).await.is_err());
  let left = sys.create_db(req, hash).await.unwrap();
  assert_eq!(left, sys.create_db(req, hash).await.unwrap());
  assert!(sys.create_db(req, &[b'0'; 64]).await.is_err());
  assert!(left.connect_valkey(sys_conf, pass).await.is_err());
  let (server, conf, data, port) = start_tikv(prefix, None).await.unwrap();
  assert_eq!(
    data
      .exec::<i64>(Cmd::new("EXISTS").arg("db:allocation:v1"))
      .await
      .unwrap(),
    0
  );
  assert!(left.connect_valkey(conf.clone(), b"wrong").await.is_err());
  let a = left.connect_valkey(conf.clone(), pass).await.unwrap();
  a.set("key", "zero").await.unwrap();
  a.select_db(7).await.unwrap();
  a.set("key", "left").await.unwrap();
  let right = sys
    .create_db(
      DbRequest {
        namespace: 9,
        ..req
      },
      hash,
    )
    .await
    .unwrap();
  let other = sys
    .create_db(DbRequest { source: 2, ..req }, hash)
    .await
    .unwrap();
  assert_eq!(left.org, right.org);
  assert_ne!(left.org, other.org);
  assert_eq!(sys.get_org(1, 42).await.unwrap(), Some(left.org));
  assert_eq!(sys.get_org(2, 42).await.unwrap(), Some(other.org));
  assert_eq!(sys.get_db(1, 42, 0, 8).await.unwrap(), Some(left.clone()));
  assert_eq!(sys.get_db(1, 42, 9, 8).await.unwrap(), Some(right.clone()));
  assert_eq!(sys.get_db(2, 42, 0, 8).await.unwrap(), Some(other.clone()));
  assert_ne!(left.user, right.user);
  assert_ne!(left.db, right.db);
  let b = right.connect_valkey(conf.clone(), pass).await.unwrap();
  let c = other.connect_valkey(conf.clone(), pass).await.unwrap();
  for (client, label) in [(&b, "right"), (&c, "other")] {
    assert_eq!(client.get::<String>("key").await.unwrap(), None);
    client.select_db(7).await.unwrap();
    assert_eq!(client.get::<String>("key").await.unwrap(), None);
    client.set("key", label).await.unwrap();
  }
  let login = format!("{}@{}", left.login, left.org_name);
  assert_eq!(
    valkey_cli(port, &login, "db-fixture", &["-n", "7", "GET", "key"]).await,
    "left"
  );
  for cmd in [
    Cmd::new("ACL").arg("LIST"),
    Cmd::new("CONFIG").arg("GET").arg("*"),
    Cmd::new("CLIENT").arg("LIST"),
    Cmd::new("REPLICAOF").arg("NO").arg("ONE"),
  ] {
    assert!(a.exec::<Val>(cmd).await.is_err());
  }
  let read = Cmd::new("EVAL")
    .arg("return redis.call('get',KEYS[1])")
    .arg(1)
    .arg("key");
  assert_eq!(a.exec::<String>(read).await.unwrap(), "left");
  let run = async |args: &[&str]| valkey_cli(port, &login, "db-fixture", args).await;
  assert_eq!(
    run(&["-n", "7", "COPY", "key", "copy", "DB", "8"]).await,
    "1"
  );
  assert_eq!(run(&["-n", "8", "MOVE", "copy", "9"]).await, "1");
  assert_eq!(run(&["SWAPDB", "8", "9"]).await, "OK");
  assert_eq!(run(&["-n", "8", "GET", "copy"]).await, "left");
  let peer = format!("{}@{}", right.login, right.org_name);
  assert_eq!(
    valkey_cli(port, &peer, "db-fixture", &["-n", "8", "EXISTS", "copy"]).await,
    "0"
  );
  let sha = run(&["SCRIPT", "LOAD", "return 'private'"]).await;
  assert_eq!(
    valkey_cli(port, &peer, "db-fixture", &["SCRIPT", "EXISTS", &sha]).await,
    "0"
  );
  assert_eq!(run(&["SCRIPT", "EXISTS", &sha]).await, "1");
  a.exec::<()>(Cmd::new("FLUSHALL")).await.unwrap();
  assert_eq!(a.get::<String>("key").await.unwrap(), None);
  a.select_db(0).await.unwrap();
  assert_eq!(a.get::<String>("key").await.unwrap(), None);
  assert_eq!(
    b.get::<String>("key").await.unwrap().as_deref(),
    Some("right")
  );
  assert_eq!(
    c.get::<String>("key").await.unwrap().as_deref(),
    Some("other")
  );
  assert_eq!(left, sys.create_db(req, hash).await.unwrap());
  assert_eq!(sys.stop_org(1, 42).await.unwrap(), left.org);
  assert!(left.connect_valkey(conf.clone(), pass).await.is_err());
  assert!(right.connect_valkey(conf.clone(), pass).await.is_err());
  assert_eq!(
    c.get::<String>("key").await.unwrap().as_deref(),
    Some("other")
  );
  assert_eq!(sys.resume_org(1, 42).await.unwrap(), left.org);
  assert!(right.connect_valkey(conf.clone(), pass).await.is_ok());
  drop((a, b, c, server));
  let (_server, conf, ..) = start_tikv(prefix, None).await.unwrap();
  let reconnected = right.connect_valkey(conf, pass).await.unwrap();
  reconnected.select_db(7).await.unwrap();
  assert_eq!(
    reconnected.get::<String>("key").await.unwrap().as_deref(),
    Some("right")
  );
  drop((reconnected, _server));
  let usage_dir = Builder::new().prefix("usage_").tempdir_in("/tmp").unwrap();
  let usage_prefix = usage_dir.path().file_name().unwrap().to_str().unwrap();
  let (_usage_view, _usage_view_conf, view, _) =
    start_tikv(usage_prefix, Some("management")).await.unwrap();
  let (_usage, _usage_conf, publisher, _) =
    start_tikv(usage_prefix, Some("management")).await.unwrap();
  let (_biz, _biz_conf, biz, _) = start_tikv(usage_prefix, None).await.unwrap();
  let month = 202612;
  let left_usage = Usage {
    as_of_ms: 1_797_000_000_000,
    cpu_us: 11_000,
    storage_byte: 1 << 20,
    storage_byte_day: 5,
    gap: GapStatus::Confirmed,
  };
  let right_usage = Usage {
    cpu_us: 22_000,
    ..left_usage
  };
  assert!(
    try_publish(&publisher, &sys, &left, month, &[(left.user, left_usage)])
      .await
      .unwrap()
  );
  assert!(
    !try_publish(&publisher, &sys, &left, month, &[(left.user, left_usage)])
      .await
      .unwrap()
  );
  assert!(
    try_publish(
      &publisher,
      &sys,
      &right,
      month,
      &[(right.user, right_usage)]
    )
    .await
    .unwrap()
  );
  let left_total = format!("usage:{}:{month}", left.org);
  let right_total = format!("usage:{}:{month}", right.org);
  let left_field = format!("valkey:{}", left.db);
  let right_field = format!("valkey:{}", right.db);
  for (key, field, usage) in [
    (&left_total, &left_field, left_usage),
    (&right_total, &right_field, right_usage),
  ] {
    let row = publisher.hget::<String>(key, field).await.unwrap().unwrap();
    assert!(row.contains("\"source\":1"), "{row}");
    assert!(
      row.contains(&format!("\"cpu_us\":{}", usage.cpu_us)),
      "{row}"
    );
  }
  for (key, field, user, usage) in [
    (&left_total, &left_field, left.user, left_usage),
    (&right_total, &right_field, right.user, right_usage),
  ] {
    let detail_key = format!("{key}:user:{user}");
    let detail = publisher
      .hget::<String>(&detail_key, field)
      .await
      .unwrap()
      .unwrap();
    assert!(
      detail.contains(&format!("\"cpu_us\":{}", usage.cpu_us)),
      "{detail}"
    );
  }
  for (key, field, user) in [
    (&left_total, &left_field, right.user),
    (&right_total, &right_field, left.user),
  ] {
    let cross = publisher
      .hget::<String>(&format!("{key}:user:{user}"), field)
      .await
      .unwrap();
    assert!(cross.is_none());
  }
  assert!(
    view
      .exec::<String>(Cmd::new("HGET").arg("usage:202612").arg("valkey:1"))
      .await
      .is_err()
  );
  let viewed_left = view
    .hget::<String>(&left_total, &left_field)
    .await
    .unwrap()
    .unwrap();
  assert!(viewed_left.contains("\"source\":1"), "{viewed_left}");
  let (cursor, scan_keys): (u64, Vec<String>) = biz.exec(Cmd::new("SCAN").arg("0")).await.unwrap();
  assert_eq!(cursor, 0);
  assert!(scan_keys.is_empty(), "{scan_keys:?}");
  assert!(
    biz
      .hget::<String>(&left_total, &left_field)
      .await
      .unwrap()
      .is_none()
  );
}
