use super::*;

#[test]
fn management_reauth_failures_clear_previous_identity() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    seed_role(&fx.store, org, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    let account = format!("admin@{name}");
    let org_view = org.get().to_string();
    let attempts = [
      vec!["AUTH"],
      vec!["AUTH", &account, "pw1", "extra"],
      vec!["AUTH", "bad\u{1}name", "pw1"],
      vec!["AUTH", "bad\u{1}org:pw1"],
      vec!["AUTH", &account, "wrong"],
      vec!["HELLO", "3", "AUTH", &account],
      vec!["HELLO", "3", "AUTH", "bad\u{1}name", "pw1"],
      vec!["HELLO", "3", "AUTH", &account, "wrong"],
      vec![
        "HELLO",
        "3",
        "AUTH",
        &account,
        "pw1",
        "SETNAME",
        "bad\u{1}name",
      ],
    ];
    for attempt in attempts {
      let mut session = login(&fx.server, 2, &account, "pw1").await;
      let before = run_ok(&fx.server, &mut session, &["HGET", "org", &org_view]).await;
      assert!(before.starts_with(b"$"), "{attempt:?}: {before:?}");
      let reply = run_ok(&fx.server, &mut session, &attempt).await;
      assert!(reply.starts_with(b"-"), "{attempt:?}: {reply:?}");
      let after = run_ok(&fx.server, &mut session, &["HGET", "org", &org_view]).await;
      assert_eq!(
        after, b"-NOAUTH Authentication required.\r\n",
        "{attempt:?} left the old identity usable"
      );
    }
  });
}

#[hio::test]
async fn management_non_platform_whitelist_narrows_control_commands() {
  let fx = fixture(AdminPlane::Management, Some("pw")).await;
  let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
  seed_role(&fx.store, org, "admin", "pw1", RoleScope::OrgAdmin, None).await;
  let mut member = login(&fx.server, 2, &format!("admin@{name}"), "pw1").await;
  let listener = TcpListener::bind("127.0.0.1:0").unwrap();
  let port = listener.local_addr().unwrap().port().to_string();

  for cmd in [
    vec!["REPLICAOF", "127.0.0.1", &port],
    vec!["SLAVEOF", "127.0.0.1", &port],
    vec!["CLIENT", "PAUSE", "1000"],
    vec!["CLIENT", "UNPAUSE"],
    vec!["CLIENT", "KILL", "123"],
    vec!["CLIENT", "LIST"],
  ] {
    let reply = run_ok(&fx.server, &mut member, &cmd).await;
    assert!(
      reply.starts_with(b"-NOPERM"),
      "{cmd:?}: {}",
      reply_text(&reply)
    );
  }

  // Connection-safe introspection and the organization's own views stay open.
  assert_eq!(
    run_ok(&fx.server, &mut member, &["PING"]).await,
    b"+PONG\r\n"
  );
  assert!(
    run_ok(&fx.server, &mut member, &["COMMAND", "COUNT"])
      .await
      .starts_with(b":")
  );
  assert!(
    run_ok(&fx.server, &mut member, &["CLIENT", "ID"])
      .await
      .starts_with(b":")
  );
  assert_eq!(
    run_ok(&fx.server, &mut member, &["CLIENT", "SETNAME", "mgmt"]).await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_ok(&fx.server, &mut member, &["CLIENT", "GETNAME"]).await,
    b"$4\r\nmgmt\r\n"
  );
  assert_eq!(
    run_ok(
      &fx.server,
      &mut member,
      &["CLIENT", "SETINFO", "LIB-NAME", "x"]
    )
    .await,
    b"+OK\r\n"
  );
  assert!(
    run_ok(&fx.server, &mut member, &["CLIENT", "TRACKINGINFO"])
      .await
      .starts_with(b"*")
  );
  assert_eq!(
    run_ok(&fx.server, &mut member, &["CLIENT", "GETREDIR"]).await,
    b":-1\r\n"
  );
  let org_view = org.get().to_string();
  assert!(
    run_ok(&fx.server, &mut member, &["HGET", "org", &org_view])
      .await
      .starts_with(b"$")
  );

  // Platform replication control still passes through the ACL policy.
  let mut platform = login(&fx.server, 1, "default", "pw").await;
  write_then_deny(&mut platform, "-replicaof");
  let denied = run_ok(
    &fx.server,
    &mut platform,
    &["REPLICAOF", "127.0.0.1", &port],
  )
  .await;
  assert!(denied.starts_with(b"-NOPERM"), "{}", reply_text(&denied));
  platform.policy.apply_clause(b"+@all").unwrap();
  assert_eq!(
    run_ok(
      &fx.server,
      &mut platform,
      &["REPLICAOF", "127.0.0.1", &port]
    )
    .await,
    b"+OK\r\n"
  );
  assert_eq!(
    run_ok(&fx.server, &mut platform, &["REPLICAOF", "NO", "ONE"]).await,
    b"+OK\r\n"
  );
}

#[test]
fn org_management_create_and_get_follow_trusted_binding() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org1, name1) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    let (org2, name2) = seed_org(&fx.store, fx.keyspace, 2, 42).await;
    seed_role(&fx.store, org1, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    seed_role(&fx.store, org2, "admin", "pw2", RoleScope::OrgAdmin, None).await;
    let mut s1 = login(&fx.server, 2, &format!("admin@{name1}"), "pw1").await;
    let mut s2 = login(&fx.server, 3, &format!("admin@{name2}"), "pw2").await;

    let create = [DB_CREATE, "0", "1", "valkey", "orders", HASH];
    let row = run_ok(&fx.server, &mut s1, &create).await;
    assert!(row.starts_with(b"*12\r\n"), "{}", reply_text(&row));
    let fields = reply_li(&row);
    assert_eq!(fields[0], "1");
    assert_eq!(fields[1], "42");
    assert_eq!(fields[2], "0");
    assert_eq!(fields[3], "1");
    assert_eq!(fields[4], org1.get().to_string());
    assert_eq!(fields[8], "valkey");
    assert_eq!(fields[9], "orders");
    assert_eq!(fields[10], name1);
    assert_eq!(run_ok(&fx.server, &mut s1, &create).await, row);
    assert_eq!(run_ok(&fx.server, &mut s1, &[DB_GET, "0", "1"]).await, row);

    // Same namespace and engine cannot reuse the display name.
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &[DB_CREATE, "0", "2", "valkey", "orders", HASH]
      )
      .await
      .starts_with(b"-NAMEINUSE")
    );
    // One ticket keeps its original engine, namespace and name.
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &[DB_CREATE, "0", "1", "valkey", "other", HASH]
      )
      .await
      .starts_with(b"-REQUESTCONFLICT")
    );
    // A different namespace may reuse the display name.
    let other_space = run_ok(
      &fx.server,
      &mut s1,
      &[DB_CREATE, "5", "1", "valkey", "orders", HASH],
    )
    .await;
    assert!(
      other_space.starts_with(b"*12\r\n"),
      "{}",
      reply_text(&other_space)
    );
    assert_eq!(reply_li(&other_space)[2], "5");
    assert_ne!(other_space, row);
    assert_eq!(
      run_ok(&fx.server, &mut s1, &[DB_GET, "0", "9"]).await,
      b"$-1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut s1, &[DB_GET, "6", "1"]).await,
      b"$-1\r\n"
    );

    // The same binding number under another source is a different organization.
    let row2 = run_ok(&fx.server, &mut s2, &create).await;
    assert!(row2.starts_with(b"*12\r\n"), "{}", reply_text(&row2));
    let fields2 = reply_li(&row2);
    assert_eq!(fields2[0], "2");
    assert_eq!(fields2[1], "42");
    assert_eq!(fields2[4], org2.get().to_string());
    assert_eq!(fields2[10], name2);
    assert_ne!(fields2[5], fields[5]);
    assert_eq!(run_ok(&fx.server, &mut s1, &[DB_GET, "0", "1"]).await, row);
    assert_eq!(run_ok(&fx.server, &mut s2, &[DB_GET, "0", "1"]).await, row2);

    // Only registered engines are accepted.
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &[DB_CREATE, "0", "3", "pg", "pgdb", HASH]
      )
      .await
      .starts_with(b"-NOENGINE")
    );

    // Organization logins never receive platform org commands.
    for cmd in [
      [ORG_ENSURE, "1", "42"].as_slice(),
      [ORG_GET, "1", "42"].as_slice(),
      [ORG_STOP, "1", "42"].as_slice(),
      [ORG_RESUME, "1", "42"].as_slice(),
    ] {
      assert!(
        run_ok(&fx.server, &mut s1, cmd)
          .await
          .starts_with(b"-NOPERM"),
        "{cmd:?}"
      );
    }
    // Platform parameter forms are rejected, not inferred from argument count.
    for cmd in [
      [DB_CREATE, "1", "42", "0", "4", "valkey", "orders", HASH].as_slice(),
      [DB_GET, "1", "42", "0", "1"].as_slice(),
    ] {
      let reply = run_ok(&fx.server, &mut s1, cmd).await;
      assert!(reply.starts_with(b"-"), "{cmd:?}: {}", reply_text(&reply));
    }
    // Platform logins cannot use the organization parameter form either.
    let mut platform = login(&fx.server, 1, "default", "pw").await;
    assert!(
      run_ok(
        &fx.server,
        &mut platform,
        &[DB_CREATE, "0", "1", "valkey", "platform", HASH]
      )
      .await
      .starts_with(b"-")
    );
    assert!(
      run_ok(&fx.server, &mut platform, &[DB_GET, "0", "1"])
        .await
        .starts_with(b"-")
    );
  });
}

#[hio::test]
async fn org_management_enforces_scope_and_rejects_bypasses() {
  let fx = fixture(AdminPlane::Management, Some("pw")).await;
  let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
  seed_role(&fx.store, org, "admin", "pw1", RoleScope::OrgAdmin, None).await;
  seed_role(
    &fx.store,
    org,
    "reader",
    "pw2",
    RoleScope::DatabaseScoped,
    None,
  )
  .await;
  let mut admin = login(&fx.server, 2, &format!("admin@{name}"), "pw1").await;
  let row = run_ok(
    &fx.server,
    &mut admin,
    &[DB_CREATE, "0", "1", "valkey", "orders", HASH],
  )
  .await;
  assert!(row.starts_with(b"*12\r\n"), "{}", reply_text(&row));

  // A read-only organization account can read receipts but not create.
  let mut reader = login(&fx.server, 3, &format!("reader@{name}"), "pw2").await;
  assert!(
    run_ok(
      &fx.server,
      &mut reader,
      &[DB_CREATE, "0", "2", "valkey", "cache", HASH]
    )
    .await
    .starts_with(b"-NOPERM")
  );
  assert_eq!(
    run_ok(&fx.server, &mut reader, &[DB_GET, "0", "1"]).await,
    row
  );
  write_then_deny(&mut reader, "-@write");
  assert!(
    run_ok(
      &fx.server,
      &mut reader,
      &[DB_CREATE, "0", "3", "valkey", "cache", HASH]
    )
    .await
    .starts_with(b"-NOPERM")
  );

  // Command ACL categories and explicit names gate both organization commands.
  for deny in [
    b"-@write".as_slice(),
    b"-@admin",
    b"-@dangerous",
    b"-anydb.db.create",
  ] {
    admin.policy.apply_clause(b"+@all").unwrap();
    admin.policy.apply_clause(deny).unwrap();
    let reply = run_ok(
      &fx.server,
      &mut admin,
      &[DB_CREATE, "0", "4", "valkey", "blocked", HASH],
    )
    .await;
    assert!(
      reply.starts_with(b"-NOPERM"),
      "{deny:?}: {}",
      reply_text(&reply)
    );
  }
  admin.policy.apply_clause(b"+@all").unwrap();
  for deny in [b"-@admin".as_slice(), b"-@read", b"-anydb.db.get"] {
    admin.policy.apply_clause(b"+@all").unwrap();
    admin.policy.apply_clause(deny).unwrap();
    assert!(
      run_ok(&fx.server, &mut admin, &[DB_GET, "0", "1"])
        .await
        .starts_with(b"-NOPERM"),
      "{deny:?}"
    );
  }
  admin.policy.apply_clause(b"+@all").unwrap();

  // Scripts, transactions, subscriptions, direct keys and SELECT stay closed.
  for script in [
    "return redis.call('ANYDB.DB.CREATE', '0', '9', 'valkey', 'x', 'verifier')",
    "return redis.call('ANYDB.DB.GET', '0', '1')",
  ] {
    let reply = run_ok(&fx.server, &mut admin, &["EVAL", script, "0"]).await;
    assert!(reply.starts_with(b"-"), "{script}: {}", reply_text(&reply));
  }
  let physical_usage = format!("usage:{}:202612", org.get());
  for cmd in [
    vec!["MULTI"],
    vec!["EXEC"],
    vec!["SELECT", "1"],
    vec!["SUBSCRIBE", "x"],
    vec!["SET", "k", "v"],
    vec!["HGET", physical_usage.as_str(), "pg:1"],
  ] {
    let cmd_li: Vec<&str> = cmd.clone();
    assert!(
      run_ok(&fx.server, &mut admin, &cmd_li)
        .await
        .starts_with(b"-"),
      "{cmd:?}"
    );
  }

  // A business listener never exposes management commands to the same login.
  let auth = MockAuthPlane::with_tikv_node(8, fx.store.clone(), 1, 0).unwrap();
  let business = server_data(auth, fx.data_client.clone(), fx.space.clone())
    .with_control_client(fx.control_client.clone());
  let mut business_admin = login(&business, 4, &format!("admin@{name}"), "pw1").await;
  for cmd in [
    [DB_CREATE, "0", "5", "valkey", "orders", HASH].as_slice(),
    [DB_GET, "0", "1"].as_slice(),
    [ORG_GET, "1", "42"].as_slice(),
  ] {
    assert!(
      run_ok(&business, &mut business_admin, cmd)
        .await
        .starts_with(b"-ERR unknown command"),
      "{cmd:?}"
    );
  }

  // Organization logins cannot control replication on the shared node.
  let listener = TcpListener::bind("127.0.0.1:0").unwrap();
  let port = listener.local_addr().unwrap().port().to_string();
  assert!(
    run_ok(&fx.server, &mut admin, &["REPLICAOF", "127.0.0.1", &port])
      .await
      .starts_with(b"-NOPERM")
  );
  assert_eq!(
    run_ok(&fx.server, &mut admin, &[DB_GET, "0", "1"]).await,
    row
  );
}

#[test]
fn org_management_recovers_pending_and_never_revives_login() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    seed_role(&fx.store, org, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    let mut admin = login(&fx.server, 2, &format!("admin@{name}"), "pw1").await;
    let budget = TimeoutBudget::empty();

    let pending = DbRequest {
      source: 1,
      binding: 42,
      namespace: 0,
      ticket: 7,
    };
    let flaky = FlakyValkey {
      failed: Cell::new(false),
      keyspace: fx.keyspace,
    };
    assert!(matches!(
      fx.store
        .create_db(pending, &flaky, "pending", HASH.as_bytes(), budget)
        .await,
      Err(OrgError::InvalidReservation)
    ));
    assert!(
      run_ok(&fx.server, &mut admin, &[DB_GET, "0", "7"])
        .await
        .starts_with(b"-TRYAGAIN")
    );
    let row = run_ok(
      &fx.server,
      &mut admin,
      &[DB_CREATE, "0", "7", "valkey", "pending", HASH],
    )
    .await;
    assert!(row.starts_with(b"*12\r\n"), "{}", reply_text(&row));
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[DB_GET, "0", "7"]).await,
      row
    );

    // Changing the verifier under the same ticket must not overwrite the job.
    let other = "0".repeat(64);
    let conflict = run_ok(
      &fx.server,
      &mut admin,
      &[DB_CREATE, "0", "7", "valkey", "pending", &other],
    )
    .await;
    assert!(
      conflict.starts_with(b"-REQUESTCONFLICT"),
      "{}",
      reply_text(&conflict)
    );
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[DB_GET, "0", "7"]).await,
      row
    );

    // Disabling the published login keeps it disabled; the historical receipt
    // stays queryable and same-ticket delivery is rejected.
    let fields = reply_li(&row);
    let role_id = RoleId::new(fields[7].parse().expect("role id"));
    let mut role = fx
      .store
      .get_role(org, EngineKind::Valkey, role_id, budget)
      .await
      .unwrap()
      .expect("default login");
    role.can_login = false;
    fx.store.alter_role(&role, budget).await.unwrap();
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[DB_GET, "0", "7"]).await,
      row
    );
    assert!(
      run_ok(
        &fx.server,
        &mut admin,
        &[DB_CREATE, "0", "7", "valkey", "pending", HASH]
      )
      .await
      .starts_with(b"-RETIRED")
    );
    assert!(
      !fx
        .store
        .get_role(org, EngineKind::Valkey, role_id, budget)
        .await
        .unwrap()
        .unwrap()
        .can_login
    );

    // Suspending the organization denies both reads and creates.
    fx.store
      .set_org_suspended(1, 42, true, budget)
      .await
      .unwrap();
    assert!(
      run_ok(&fx.server, &mut admin, &[DB_GET, "0", "7"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut admin,
        &[DB_CREATE, "0", "8", "valkey", "blocked", HASH]
      )
      .await
      .starts_with(b"-NOPERM")
    );
    fx.store
      .set_org_suspended(1, 42, false, budget)
      .await
      .unwrap();
  });
}

#[test]
fn org_management_rejects_platform_style_account_names() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    // A role literally named default inside an organization stays an organization login.
    seed_role(&fx.store, org, "default", "pw1", RoleScope::OrgAdmin, None).await;
    let mut login_default = login(&fx.server, 2, &format!("default@{name}"), "pw1").await;
    assert!(
      run_ok(&fx.server, &mut login_default, &[ORG_ENSURE, "9", "9"])
        .await
        .starts_with(b"-NOPERM")
    );
    let row = run_ok(
      &fx.server,
      &mut login_default,
      &[DB_CREATE, "0", "1", "valkey", "orders", HASH],
    )
    .await;
    assert!(row.starts_with(b"*12\r\n"), "{}", reply_text(&row));
    let fields = reply_li(&row);
    assert_eq!(fields[0], "1");
    assert_eq!(fields[1], "42");
    assert_eq!(fields[4], org.get().to_string());
  });
}
