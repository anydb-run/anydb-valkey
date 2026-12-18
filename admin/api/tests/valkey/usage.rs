use anydb_admin::usage::GapStatus;

use super::*;

#[hio::test]
async fn usage_by_database_and_user() {
  let server = Server::start().await;
  let setup = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  bind_org(&server, &setup, ORG_LOGIN, 42, b"read-only").await;
  check_usage(server.conf(), setup, publisher).await;
}

async fn check_usage(mut conf: Conf, setup: Client, publisher: Client) {
  let dir = TestDirectory::default();
  let org = org_connect(conf.clone(), ORG_LOGIN, 42, b"read-only")
    .await
    .unwrap();
  let raw = conf
    .user(ORG_LOGIN)
    .passwd(b"read-only")
    .connect()
    .await
    .unwrap();
  assert!(
    matches!(raw.hset("usage:42:202612", "pg:1", "fake").await, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(
    matches!(raw.hget::<String>("usage:420:202612", "pg:1").await, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(
    matches!(raw.hget::<String>("usage:42:202612", "pg:1").await, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(
    matches!(raw.hmget::<String, _>("usage:420:202612", &["pg:1", "valkey:1"]).await,
    Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(raw.sadd("cpu:user:42:7", 2).await.is_err());
  for result in [
    raw
      .hscan::<String, String>("usage:420:202612", 0, ScanOpt::new())
      .await
      .map(|_| ()),
    raw
      .hscan::<String, String>("usage:42:202612", 0, ScanOpt::new())
      .await
      .map(|_| ()),
    raw.hget::<String>("group", "1").await.map(|_| ()),
    raw.hget::<String>("cpu:org:42", "1").await.map(|_| ()),
    raw.smember_li::<String>("cpu:org:42").await.map(|_| ()),
  ] {
    assert!(
      matches!(result, Err(ValkeyError::Server(ref e)) if e.kind == ErrKind::NoPerm),
      "{result:?}"
    );
  }
  let (org_cursor, org_page): HscanPage = raw.hscan("org", 0, ScanOpt::new()).await.unwrap();
  assert_eq!(org_cursor, 0);
  assert_eq!(org_page.len(), 1);
  assert_eq!(org_page[0].0, "42");
  // Forged organization ids never map to another login's view.
  for result in [
    raw.hget::<String>("org", "420").await.map(|_| ()),
    raw.hget::<String>("org", "0").await.map(|_| ()),
    raw
      .hmget::<String, _>("org", &["42", "43"])
      .await
      .map(|_| ()),
  ] {
    assert!(
      matches!(result, Err(ValkeyError::Server(ref e)) if e.kind == ErrKind::NoPerm),
      "{result:?}"
    );
  }
  assert!(
    org_connect(conf.clone(), ORG_LOGIN, 43, b"read-only")
      .await
      .is_err()
  );
  assert!(
    org_connect(conf.clone(), "platform", 42, b"local-only")
      .await
      .is_err()
  );
  assert!(raw.del("usage:42:202612").await.is_err());
  assert!(raw.select_db(1).await.is_err());
  let scope = Scope {
    month: 202612,
    user: None,
  };
  let user = Scope {
    user: Some(7),
    ..scope
  };
  let pg = Usage {
    as_of_ms: 1_797_000_000_000,
    cpu_us: 12_000,
    storage_byte: 1 << 30,
    storage_byte_day: 1 << 70,
    gap: GapStatus::Confirmed,
  };
  let vk = Usage {
    cpu_us: 6_000,
    storage_byte: 0,
    ..pg
  };
  let snapshot = |usage| Database {
    name: "shop".into(),
    usage,
  };
  let pending_row = snapshot(None);
  assert_eq!(org.usage(scope.query("pg", 1)).await.unwrap(), None);
  let pg_receipt = usage_receipt(42, "pg", 1, "shop");
  assert!(
    pending(&publisher, &dir, &pg_receipt, scope.month)
      .await
      .unwrap()
  );
  assert_eq!(
    org.usage(scope.query("pg", 1)).await.unwrap(),
    Some(pending_row.clone())
  );
  assert_eq!(
    org.usage(user.query("pg", 1)).await.unwrap(),
    Some(pending_row.clone())
  );
  assert!(
    publish(&publisher, &dir, &pg_receipt, scope.month, &[(7, pg)])
      .await
      .unwrap()
  );
  let epoch = Scope {
    month: 197001,
    user: None,
  };
  assert!(matches!(
    publish(
      &publisher,
      &dir,
      &pg_receipt,
      epoch.month,
      &[(
        7,
        Usage {
          gap: GapStatus::Confirmed,
          as_of_ms: 0,
          ..pg
        }
      )]
    )
    .await,
    Err(Error::Snapshot)
  ));
  assert!(
    !pending(&publisher, &dir, &pg_receipt, scope.month)
      .await
      .unwrap()
  );
  assert!(matches!(
    publish(
      &publisher,
      &dir,
      &pg_receipt,
      scope.month,
      &[(0, vk), (7, vk)]
    )
    .await,
    Err(Error::Conflict)
  ));
  assert!(
    !publish(&publisher, &dir, &pg_receipt, scope.month, &[(7, pg)])
      .await
      .unwrap()
  );
  assert!(matches!(
    publish(
      &publisher,
      &dir,
      &pg_receipt,
      scope.month,
      &[(
        7,
        Usage {
          as_of_ms: pg.as_of_ms + 1,
          cpu_us: pg.cpu_us - 1,
          gap: GapStatus::Confirmed,
          ..pg
        }
      )]
    )
    .await,
    Err(Error::Regression)
  ));
  let vk_receipt = usage_receipt(42, "valkey", 1, "shop");
  publish(&publisher, &dir, &vk_receipt, scope.month, &[(7, vk)])
    .await
    .unwrap();
  let other_receipt = DbReceipt {
    source: 2,
    ..usage_receipt(420, "pg", 1, "shop")
  };
  publish(&publisher, &dir, &other_receipt, scope.month, &[(7, vk)])
    .await
    .unwrap();
  assert_eq!(
    org.usage(scope.query("pg", 1)).await.unwrap(),
    Some(snapshot(Some(pg)))
  );
  assert_eq!(
    org.usage(user.query("pg", 1)).await.unwrap(),
    Some(snapshot(Some(pg)))
  );
  assert_eq!(
    org.usage(scope.query("valkey", 1)).await.unwrap(),
    Some(snapshot(Some(vk)))
  );
  let total_view: Option<String> = raw.hget("usage:202612", "pg:1").await.unwrap();
  assert!(total_view.unwrap().contains("shop"));
  let detail_view: Option<String> = raw.hget("usage:202612:user:7", "pg:1").await.unwrap();
  let detail_view = detail_view.unwrap();
  assert!(!detail_view.contains("shop"), "{detail_view}");
  assert!(!detail_view.contains("\"name\""), "{detail_view}");
  assert!(detail_view.contains("\"usage\""), "{detail_view}");
  let (view_cursor, view_page): HscanPage =
    raw.hscan("usage:202612", 0, ScanOpt::new()).await.unwrap();
  assert_eq!(view_cursor, 0);
  assert!(
    view_page
      .iter()
      .any(|(field, value)| field == "pg:1" && value.contains("shop"))
  );
  let idle = Database {
    name: "idle".into(),
    usage: Some(Usage {
      cpu_us: 0,
      storage_byte: 0,
      storage_byte_day: 0,
      gap: GapStatus::Confirmed,
      ..pg
    }),
  };
  let idle_receipt = usage_receipt(42, "pg", 2, "idle");
  publish(
    &publisher,
    &dir,
    &idle_receipt,
    scope.month,
    &[(7, idle.usage.unwrap())],
  )
  .await
  .unwrap();
  let batch = org
    .database_li(scope, &[("pg", 2), ("valkey", 2), ("valkey", 1)])
    .await
    .unwrap();
  assert_eq!(batch.len(), 3);
  assert_eq!(batch[0].as_ref(), Some(&idle));
  assert_eq!(batch[1], None);
  assert_eq!(batch[2], Some(snapshot(Some(vk))));
  let (cursor, row_li) = org.usage_page(scope, 0).await.unwrap();
  assert_eq!(cursor, 0);
  assert_eq!(row_li.len(), 3);
  assert!(row_li.contains(&("pg:2".into(), idle)));
  assert!(
    org
      .usage(
        Scope {
          month: 202613,
          ..scope
        }
        .query("pg", 1)
      )
      .await
      .is_err()
  );
  check_database_publication(&setup, &publisher, &org, scope, pg, vk).await;
}

async fn check_database_publication(
  setup: &Client,
  publisher: &Client,
  org: &Reader,
  scope: Scope,
  pg: Usage,
  vk: Usage,
) {
  let dir = &TestDirectory::default();
  let receipt = DbReceipt {
    source: 1,
    namespace: 0,
    binding: 2,
    ticket: 3,
    org: 42,
    db: 9,
    user: 7,
    role: 1,
    engine: "pg".into(),
    name: "shop".into(),
    org_name: "org".into(),
    login: "db_9".into(),
  };
  let query = Scope {
    user: Some(7),
    ..scope
  }
  .query("pg", 9);
  let unknown = Scope {
    user: Some(0),
    ..scope
  }
  .query("pg", 9);
  let batch = [(0, vk), (7, pg)];
  assert!(
    publish(publisher, dir, &receipt, scope.month, &batch)
      .await
      .unwrap()
  );
  assert!(
    !publish(publisher, dir, &receipt, scope.month, &batch)
      .await
      .unwrap()
  );
  assert!(matches!(
    publish(publisher, dir, &receipt, scope.month, &[(7, pg), (7, pg)]).await,
    Err(Error::Snapshot)
  ));
  assert!(matches!(
    publish(publisher, dir, &receipt, scope.month, &[(0, pg), (7, vk)]).await,
    Err(Error::Conflict)
  ));
  let next = Usage {
    as_of_ms: pg.as_of_ms + 1000,
    cpu_us: pg.cpu_us + 1,
    gap: GapStatus::Confirmed,
    ..pg
  };
  let idle = Usage {
    as_of_ms: next.as_of_ms,
    gap: GapStatus::Confirmed,
    ..vk
  };
  let incomplete = Usage {
    cpu_us: pg.cpu_us + vk.cpu_us + 1,
    storage_byte_day: pg.storage_byte_day + vk.storage_byte_day,
    gap: GapStatus::Confirmed,
    ..next
  };
  assert!(matches!(
    publish(publisher, dir, &receipt, scope.month, &[(7, incomplete)]).await,
    Err(Error::Conflict)
  ));
  // A failed publisher may have written one detail but not the total.
  put_detail(setup, "usage:42:202612:user:7", "pg:9", &next)
    .await
    .unwrap();
  let unlisted = Scope {
    user: Some(8),
    ..scope
  }
  .query("pg", 9);
  put_detail(setup, "usage:42:202612:user:8", "pg:9", &next)
    .await
    .unwrap();
  assert_eq!(org.usage(unlisted).await.unwrap(), None);
  assert_eq!(org.usage_li([unlisted]).await.unwrap(), [None]);
  assert!(matches!(
    org.confirmed_user(query).await,
    Err(Error::Conflict)
  ));
  assert!(matches!(org.usage(query).await, Err(Error::Conflict)));
  assert!(matches!(org.usage_li([query]).await, Err(Error::Conflict)));
  assert!(matches!(
    org
      .database_li(
        Scope {
          user: Some(7),
          ..scope
        },
        &[("pg", 9)]
      )
      .await,
    Err(Error::Conflict)
  ));
  assert!(matches!(
    org
      .usage_page(
        Scope {
          user: Some(7),
          ..scope
        },
        0
      )
      .await,
    Err(Error::Conflict)
  ));
  assert_eq!(org.usage_page(scope, 0).await.unwrap().1.len(), 4);
  assert_eq!(
    org.usage(scope.query("pg", 9)).await.unwrap(),
    Some(Database {
      name: "shop".into(),
      usage: Some(Usage::from_shares(&[vk, pg]).unwrap()),
    })
  );
  assert!(
    publish(
      publisher,
      dir,
      &receipt,
      scope.month,
      &[(0, idle), (7, next)]
    )
    .await
    .unwrap()
  );
  assert!(
    !publish(publisher, dir, &receipt, scope.month, &batch)
      .await
      .unwrap()
  );
  assert_eq!(
    org.confirmed_user(query).await.unwrap().unwrap().usage,
    Some(next)
  );
  assert_eq!(org.usage(unknown).await.unwrap().unwrap().usage, Some(idle));
  assert_eq!(
    org.confirmed_user(unknown).await.unwrap().unwrap().usage,
    Some(idle)
  );
  assert_eq!(
    org
      .usage(scope.query("pg", 9))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(Usage::from_shares(&[idle, next]).unwrap())
  );
}

#[test]
fn exclusive_month_boundary() {
  assert!(Scope::through_hour(0).is_err());
  assert!(Scope::through_hour(u64::MAX).is_err());
  let jan = 1_798_761_600 / 3600;
  let (dec, begin) = Scope::through_hour(jan).unwrap();
  assert_eq!(dec.month, 202612);
  assert_eq!(begin, jan - 31 * 24);
  let (next, begin) = Scope::through_hour(jan + 1).unwrap();
  assert_eq!(next.month, 202701);
  assert_eq!(begin, jan);
}

#[hio::test]
async fn daemon_can_only_read_granted_cpu_limits() {
  use anydb_admin::connect_policy;
  let server = Server::start().await;
  let admin = server.admin().await;
  admin.set_policy_password(b"policy-only").await.unwrap();
  let reader = connect_policy(&server.socket(), b"policy-only")
    .await
    .unwrap();
  assert!(
    org_connect(server.conf(), "policy", 42, b"policy-only")
      .await
      .is_err()
  );
  admin.set_group(1, 11).await.unwrap();
  admin.init().await.unwrap();
  assert_eq!(reader.cpu_ms(None).await.unwrap(), 11);
  let owner = Some((42, 7));
  admin.grant_group(42, 2).await.unwrap();
  admin.add_user_group(42, 7, 2).await.unwrap();
  assert_eq!(reader.cpu_ms(owner).await.unwrap(), 30_000);
  assert_eq!(reader.cpu_ms(Some((43, 7))).await.unwrap(), 11);
  admin.set_group(3, 500).await.unwrap();
  admin.grant_group(42, 3).await.unwrap();
  admin.add_user_group(42, 7, 3).await.unwrap();
  admin.set_group(2, 100).await.unwrap();
  assert_eq!(reader.cpu_ms(owner).await.unwrap(), 500);
  admin.revoke_group(42, 3).await.unwrap();
  assert_eq!(reader.cpu_ms(owner).await.unwrap(), 100);
  admin.revoke_group(42, 2).await.unwrap();
  assert_eq!(reader.cpu_ms(owner).await.unwrap(), 11);

  let raw = server
    .conf()
    .user("policy")
    .passwd(b"policy-only")
    .connect()
    .await
    .unwrap();
  for denied in [
    raw.hset("group", 2, 1).await.map(|_| ()),
    raw.sadd("cpu:org:42", 2).await.map(|_| ()),
    raw.sadd("cpu:user:42:7", 2).await.map(|_| ()),
    raw.hget::<String>("org", "42").await.map(|_| ()),
    raw.hget::<String>("usage:202612", "pg:1").await.map(|_| ()),
    raw
      .hscan::<String, String>("usage:202612", 0, ScanOpt::new())
      .await
      .map(|_| ()),
  ] {
    assert!(matches!(denied, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm));
  }
  assert!(
    matches!(raw.hget::<String>("usage:42:202612", "pg:1").await, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  for script in [
    "return redis.call('HGET','usage:42:202612','pg:1')",
    "return redis.call('HSET','group','1',999)",
  ] {
    let cmd = Cmd::new("EVAL_RO").arg(script).arg(0);
    assert!(matches!(
      raw.exec::<Option<u32>>(cmd).await,
      Err(ValkeyError::Server(_))
    ));
  }
  assert_eq!(reader.cpu_ms(None).await.unwrap(), 11);
}

#[hio::test]
async fn management_acl_is_minimal_and_read_only() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"org-pass").await;
  admin.set_policy_password(b"policy-pass").await.unwrap();
  let org_allowed: [(&str, &[&str]); 12] = [
    ("hget", &["org", "42"]),
    ("hget", &["db", "3"]),
    ("hget", &["user", "9"]),
    ("hscan", &["db", "0"]),
    ("hscan", &["user", "0"]),
    ("hscan", &["db:3:user", "0"]),
    ("hscan", &["user:9:db", "0"]),
    ("hget", &["usage:202612", "pg:1"]),
    ("hmget", &["usage:202612:user:7", "pg:1"]),
    ("hscan", &["usage:202612", "0"]),
    ("hget", &["bill:202612", "pg:1"]),
    ("hget", &["payment:202612", "tx-1"]),
  ];
  for (cmd, args) in org_allowed {
    assert_eq!(
      admin.acl_dryrun(ORG_LOGIN, cmd, args).await.unwrap(),
      AclDryRun::Allowed,
      "{cmd} {args:?}"
    );
  }
  let org_denied: [(&str, &[&str]); 14] = [
    ("hget", &["usage:42:202612", "pg:1"]),
    ("hget", &["usage:42:202612:user:7", "pg:1"]),
    ("hget", &["usage:420:202612", "pg:1"]),
    ("hget", &["bill:42:202612", "pg:1"]),
    ("hget", &["payment:42:202612", "tx-1"]),
    ("hget", &["group", "1"]),
    ("hget", &["cpu:org:42", "2"]),
    ("hget", &["cpu:user:42:7", "2"]),
    ("hset", &["usage:202612", "pg:1", "{}"]),
    ("hdel", &["usage:202612", "pg:1"]),
    ("sadd", &["cpu:org:42", "2"]),
    ("eval_ro", &["return 1", "0"]),
    ("hgetall", &["usage:202612"]),
    ("select", &["1"]),
  ];
  for (cmd, args) in org_denied {
    assert!(
      matches!(
        admin.acl_dryrun(ORG_LOGIN, cmd, args).await.unwrap(),
        AclDryRun::Denied(_)
      ),
      "{cmd} {args:?}"
    );
  }
  for (cmd, args) in [
    ("hget", &["group", "1"][..]),
    ("hget", &["cpu:org:42", "2"]),
    ("hget", &["cpu:user:42:7", "2"]),
    ("sinter", &["cpu:org:42", "cpu:user:42:7"]),
  ] {
    assert_eq!(
      admin.acl_dryrun("policy", cmd, args).await.unwrap(),
      AclDryRun::Allowed,
      "{cmd} {args:?}"
    );
  }
  for (cmd, args) in [
    ("hget", &["org", "42"][..]),
    ("hget", &["usage:202612", "pg:1"]),
    ("hscan", &["usage:202612", "0"]),
    ("hset", &["group", "2", "1"]),
    ("sadd", &["cpu:org:42", "2"]),
  ] {
    assert!(
      matches!(
        admin.acl_dryrun("policy", cmd, args).await.unwrap(),
        AclDryRun::Denied(_)
      ),
      "{cmd} {args:?}"
    );
  }
}

#[hio::test]
async fn usage_batch_is_bounded_and_ordered() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"read-only").await;
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let reader = org_connect(server.conf(), ORG_LOGIN, 42, b"read-only")
    .await
    .unwrap();
  let dir = TestDirectory::default();
  let scope = Scope {
    month: 202612,
    user: None,
  };
  let total = BATCH + 1;
  let count = u64::try_from(total).unwrap();
  for db in 1..=count {
    let usage = Usage {
      as_of_ms: 1_797_000_000_000,
      cpu_us: u128::from(db),
      storage_byte: db,
      storage_byte_day: u128::from(db) * 3600,
      gap: GapStatus::Confirmed,
    };
    let receipt = usage_receipt(42, "pg", db, "orders");
    publish(&publisher, &dir, &receipt, scope.month, &[(7, usage)])
      .await
      .unwrap();
  }
  assert!(reader.usage_li([]).await.unwrap().is_empty());
  let query_li = (1..=count)
    .chain([count + 1, 1])
    .map(|db| scope.query("pg", db));
  let row_li = reader.usage_li(query_li).await.unwrap();
  let db_li = (1..=count)
    .chain([count + 1, 1])
    .map(|id| ("pg", id))
    .collect::<Vec<_>>();
  assert_eq!(reader.database_li(scope, &db_li).await.unwrap(), row_li);
  assert!(reader.database_li(scope, &[]).await.unwrap().is_empty());
  assert!(reader.database_li(scope, &[("pg:1", 1)]).await.is_err());
  assert_eq!(
    reader.database_li(scope, &[("valkey", 1)]).await.unwrap(),
    [None]
  );
  assert_eq!(row_li.len(), total + 2);
  for (db, row) in (1..=count).zip(&row_li) {
    assert_eq!(row.as_ref().unwrap().usage.unwrap().cpu_us, u128::from(db));
  }
  assert!(row_li[total].is_none());
  assert_eq!(row_li[total + 1], row_li[0]);

  let mut step = [Some(scope.query("pg", 1)), None, Some(scope.query("pg", 2))].into_iter();
  let once = from_fn(|| step.next().flatten());
  assert_eq!(reader.usage_li(once).await.unwrap(), row_li[..1]);
  let invalid = Scope {
    month: 202613,
    ..scope
  };
  for query in [invalid.query("pg", 1), scope.query("pg:1", 1)] {
    assert!(matches!(
      reader.usage_li([query]).await,
      Err(Error::Snapshot)
    ));
  }
}

#[hio::test]
async fn corrupt_snapshot_is_never_overwritten() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"read-only").await;
  let client = server
    .conf()
    .user("platform")
    .passwd(b"local-only")
    .connect()
    .await
    .unwrap();
  let reader = org_connect(server.conf(), ORG_LOGIN, 42, b"read-only")
    .await
    .unwrap();
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let dir = TestDirectory::default();
  let receipt = usage_receipt(42, "pg", 1, "orders");
  let scope = Scope {
    month: 202612,
    user: None,
  };
  let query = scope.query("pg", 1);
  let key = "usage:42:202612";
  client.hset(key, "pg:1", "{").await.unwrap();
  for err in [
    reader.usage(query).await.unwrap_err(),
    reader.usage_li([query]).await.unwrap_err(),
    reader.usage_page(scope, 0).await.unwrap_err(),
    pending(&publisher, &dir, &receipt, scope.month)
      .await
      .unwrap_err(),
  ] {
    assert!(matches!(err, Error::Valkey(ValkeyError::Json(_))));
  }
  assert_eq!(
    client.hget::<String>(key, "pg:1").await.unwrap().as_deref(),
    Some("{")
  );
}
