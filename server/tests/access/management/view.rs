use super::*;

#[test]
fn management_views_enforce_trusted_org_and_bind_cursors() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let platform = login(&fx.server, 1, "default", "pw").await;
    let (_org1, name1) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    let (_org2, name2) = seed_org(&fx.store, fx.keyspace, 2, 42).await;
    let (org1, _) = (OrgId::new(_org1.get()), ());
    let (org2, _) = (OrgId::new(_org2.get()), ());
    let a = create_named_db(
      &fx.store,
      &fx.data_client,
      &fx.space,
      DbRequest {
        source: 1,
        binding: 42,
        namespace: 0,
        ticket: 1,
      },
      "orders",
    )
    .await;
    let b = create_named_db(
      &fx.store,
      &fx.data_client,
      &fx.space,
      DbRequest {
        source: 2,
        binding: 42,
        namespace: 0,
        ticket: 1,
      },
      "orders",
    )
    .await;
    let alice = seed_role(
      &fx.store,
      org1,
      "alice",
      "alice-pw",
      RoleScope::DatabaseScoped,
      Some(a.resource.db_id),
    )
    .await;
    let uid_alice = alice.1.unwrap().get();
    let (..) = seed_role(&fx.store, org1, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    let (..) = seed_role(&fx.store, org2, "admin", "pw2", RoleScope::OrgAdmin, None).await;
    let (org3, name3) = seed_org(&fx.store, fx.keyspace, 3, 42).await;
    let (..) = seed_role(&fx.store, org3, "admin", "pw3", RoleScope::OrgAdmin, None).await;

    let org1_login = format!("admin@{name1}");
    let org2_login = format!("admin@{name2}");
    let org3_login = format!("admin@{name3}");
    let mut s1 = login(&fx.server, 2, &org1_login, "pw1").await;

    let org_view = reply_text(
      &run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "org", &org1.get().to_string()],
      )
      .await,
    );
    assert!(org_view.contains(&name1), "{org_view}");
    assert!(org_view.contains("\"status\":\"active\""), "{org_view}");
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "org", &org2.get().to_string()]
      )
      .await
      .starts_with(b"-NOPERM")
    );

    let db_view = reply_text(
      &run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "db", &a.resource.db_id.get().to_string()],
      )
      .await,
    );
    assert!(db_view.contains("\"name\":\"orders\""), "{db_view}");
    assert!(db_view.contains("\"status\":\"published\""), "{db_view}");
    assert!(
      db_view.contains(&format!("\"default_user\":{}", a.resource.user_id.get())),
      "{db_view}"
    );
    assert!(!db_view.contains("password"), "{db_view}");
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "db", &b.resource.db_id.get().to_string()]
      )
      .await
      .starts_with(b"-NOPERM")
    );

    let user_view = reply_text(
      &run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "user", &uid_alice.to_string()],
      )
      .await,
    );
    assert!(user_view.contains("\"name\":\"alice\""), "{user_view}");
    assert!(user_view.contains("\"enabled\":true"), "{user_view}");
    assert!(user_view.contains("\"effective\":true"), "{user_view}");
    assert!(!user_view.contains("verifier"), "{user_view}");
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "user", &b.resource.user_id.get().to_string()]
      )
      .await
      .starts_with(b"-NOPERM")
    );

    let db_users_key = format!("db:{}:user", a.resource.db_id.get());
    let page = run_ok(
      &fx.server,
      &mut s1,
      &["HSCAN", &db_users_key, "0", "COUNT", "1"],
    )
    .await;
    let page_text = reply_text(&page);
    assert!(page.starts_with(b"*2\r\n"), "{page_text}");
    assert!(
      page_text.contains(&a.resource.user_id.get().to_string()),
      "{page_text}"
    );
    let first = page_text
      .lines()
      .nth(1)
      .unwrap()
      .trim_start_matches('$')
      .parse::<usize>()
      .unwrap();
    let cursor = page_text.split("\r\n").nth(2).unwrap().to_owned();
    assert_ne!(cursor, "0", "{page_text}");
    // Reusing a cursor with another identity, query or version must fail.
    let mut s2 = login(&fx.server, 3, &org2_login, "pw2").await;
    assert!(
      run_ok(
        &fx.server,
        &mut s2,
        &[
          "HSCAN",
          &format!("db:{}:user", b.resource.db_id.get()),
          &cursor,
          "COUNT",
          "1"
        ]
      )
      .await
      .starts_with(b"-ERR")
    );
    let mut platform2 = resume(platform);
    assert!(
      run_ok(
        &fx.server,
        &mut platform2,
        &["HSCAN", &db_users_key, &cursor, "COUNT", "1"]
      )
      .await
      .starts_with(b"-ERR")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &[
          "HSCAN",
          &format!("user:{uid_alice}:db"),
          &cursor,
          "COUNT",
          "1"
        ]
      )
      .await
      .starts_with(b"-ERR")
    );
    let rest = run_ok(
      &fx.server,
      &mut s1,
      &["HSCAN", &db_users_key, &cursor, "COUNT", "1"],
    )
    .await;
    let rest_text = reply_text(&rest);
    assert!(
      rest_text.contains(&a.resource.user_id.get().to_string())
        || rest_text.contains(&uid_alice.to_string()),
      "{rest_text}"
    );
    let _ = first;

    let user_db = run_ok(
      &fx.server,
      &mut s1,
      &["HSCAN", &format!("user:{uid_alice}:db"), "0"],
    )
    .await;
    assert!(reply_text(&user_db).contains(&a.resource.db_id.get().to_string()));
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HSCAN", &format!("db:{}:user", b.resource.db_id.get()), "0"]
      )
      .await
      .starts_with(b"-NOPERM")
    );

    // Empty organization views still answer for the authenticated organization.
    let mut s3 = login(&fx.server, 4, &org3_login, "pw3").await;
    let orgs = run_ok(&fx.server, &mut s3, &["HSCAN", "org", "0"]).await;
    assert!(
      reply_text(&orgs).contains(&org3.get().to_string()),
      "{:?}",
      reply_text(&orgs)
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s3,
        &["HGET", "db", &a.resource.db_id.get().to_string()]
      )
      .await
      .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s3,
        &["HSCAN", &format!("db:{}:user", a.resource.db_id.get()), "0"]
      )
      .await
      .starts_with(b"-NOPERM")
    );

    // A stopped organization remains visible only to the platform.
    fx.store
      .set_org_suspended(1, 42, true, TimeoutBudget::empty())
      .await
      .unwrap();
    let mut platform3 = resume(platform2);
    let stopped = reply_text(
      &run_ok(
        &fx.server,
        &mut platform3,
        &["HGET", "org", &org1.get().to_string()],
      )
      .await,
    );
    assert!(stopped.contains("\"status\":\"suspended\""), "{stopped}");
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "org", &org1.get().to_string()]
      )
      .await
      .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "db", &a.resource.db_id.get().to_string()]
      )
      .await
      .starts_with(b"-NOPERM")
    );
    let db_stopped = reply_text(
      &run_ok(
        &fx.server,
        &mut platform3,
        &["HGET", "db", &a.resource.db_id.get().to_string()],
      )
      .await,
    );
    assert!(
      db_stopped.contains("\"status\":\"unavailable\""),
      "{db_stopped}"
    );
  });
}

#[test]
fn management_rejects_escapes_and_clears_on_failed_reauth() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org1, name1) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    let (_org2, name2) = seed_org(&fx.store, fx.keyspace, 2, 42).await;
    let a = create_named_db(
      &fx.store,
      &fx.data_client,
      &fx.space,
      DbRequest {
        source: 1,
        binding: 42,
        namespace: 0,
        ticket: 1,
      },
      "orders",
    )
    .await;
    seed_role(&fx.store, org1, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    seed_role(
      &fx.store,
      OrgId::new(_org2.get()),
      "admin",
      "pw2",
      RoleScope::OrgAdmin,
      None,
    )
    .await;
    let login1 = format!("admin@{name1}");
    let login2 = format!("admin@{name2}");
    let mut s = login(&fx.server, 2, &login1, "pw1").await;
    for cmd in [
      vec!["SELECT", "1"],
      vec!["MULTI"],
      vec!["EVAL", "return 1", "0"],
      vec!["EVALSHA", "abc", "0"],
      vec!["SUBSCRIBE", "x"],
      vec!["PSUBSCRIBE", "x*"],
      vec!["DEBUG", "SLEEP", "0"],
      vec!["KEYS", "*"],
      vec!["SCAN", "0"],
      vec!["RANDOMKEY"],
      vec!["SET", "k", "v"],
      vec!["HSET", "usage:202612", "pg:1", "{}"],
      vec!["HDEL", &format!("usage:{}:202612", org1.get()), "pg:1"],
      vec!["HGET", &format!("usage:{}:202612", org1.get()), "pg:1"],
      vec![ORG_ENSURE, "1", "42"],
      vec![DB_GET, "1", "42", "0", "1"],
      vec!["HGETALL", "usage:202612"],
      vec!["HKEYS", "org"],
      vec!["HSCAN", "db:1:user", "0", "MATCH", "*"],
    ] {
      let reply = run_ok(&fx.server, &mut s, &cmd).await;
      assert!(
        reply.starts_with(b"-"),
        "{cmd:?} must be denied: {:?}",
        reply_text(&reply)
      );
    }
    // Wrong reauthentication must drop the previous identity.
    let wrong = run_ok(&fx.server, &mut s, &["AUTH", &login1, "bad"]).await;
    assert!(wrong.starts_with(b"-WRONGPASS"), "{}", reply_text(&wrong));
    let after = run_ok(
      &fx.server,
      &mut s,
      &["HGET", "org", &org1.get().to_string()],
    )
    .await;
    assert_eq!(after, b"-NOAUTH Authentication required.\r\n");
    // Successful reauthentication as another organization cannot see org1.
    assert_eq!(
      run_ok(&fx.server, &mut s, &["AUTH", &login2, "pw2"]).await,
      b"+OK\r\n"
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s,
        &["HGET", "db", &a.resource.db_id.get().to_string()]
      )
      .await
      .starts_with(b"-NOPERM")
    );
  });
}

#[test]
fn management_usage_view_reads_only_authenticated_org() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org1, name1) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    let (org2, name2) = seed_org(&fx.store, fx.keyspace, 2, 42).await;
    seed_role(&fx.store, org1, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    seed_role(&fx.store, org2, "admin", "pw2", RoleScope::OrgAdmin, None).await;
    let manifest = usage_manifest("orders", DEC_AS_OF_MS, 100, "7");
    let detail = usage_detail(DEC_AS_OF_MS, 100);
    let mut platform = login(&fx.server, 7, "default", "pw").await;
    for org in [org1, org2] {
      assert_eq!(
        run_ok(
          &fx.server,
          &mut platform,
          &[
            "HSET",
            &format!("usage:{}:202612", org.get()),
            "pg:1",
            &manifest,
          ],
        )
        .await,
        b":1\r\n"
      );
      assert_eq!(
        run_ok(
          &fx.server,
          &mut platform,
          &[
            "HSET",
            &format!("usage:{}:202612:user:7", org.get()),
            "pg:1",
            &detail,
          ],
        )
        .await,
        b":1\r\n"
      );
    }
    let mut s1 = login(&fx.server, 2, &format!("admin@{name1}"), "pw1").await;
    assert_eq!(
      run_ok(&fx.server, &mut s1, &["HGET", "usage:202612", "pg:1"]).await,
      bulk_reply(&manifest)
    );
    let detail_reply = reply_text(
      &run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "usage:202612:user:7", "pg:1"],
      )
      .await,
    );
    assert!(!detail_reply.contains("\"name\""), "{detail_reply}");
    assert!(detail_reply.contains("\"usage\":{"), "{detail_reply}");
    assert!(detail_reply.contains("\"cpu_us\":100"), "{detail_reply}");
    assert!(
      detail_reply.contains(&format!("\"as_of_ms\":{DEC_AS_OF_MS}")),
      "{detail_reply}"
    );
    let detail_scan = run_ok(&fx.server, &mut s1, &["HSCAN", "usage:202612:user:7", "0"]).await;
    assert!(reply_text(&detail_scan).contains("pg:1"));
    assert!(reply_text(&detail_scan).contains("\"cpu_us\":100"));
    let legacy_detail = format!(
      r#"{{"name":"orders","usage":{{"as_of_ms":{DEC_AS_OF_MS},"cpu_us":100,"storage_byte":0,"storage_byte_day":0}}}}"#
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &[
          "HSET",
          &format!("usage:{}:202612:user:7", org1.get()),
          "pg:1",
          &legacy_detail,
        ],
      )
      .await,
      b":0\r\n"
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "usage:202612:user:7", "pg:1"],
      )
      .await
      .starts_with(b"-ECORRUPT")
    );
    // Physical keys containing an organization id are never accepted.
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HGET", &format!("usage:{}:202612", org2.get()), "pg:1"]
      )
      .await
      .starts_with(b"-NOPERM")
    );
    // Noncanonical organization view aliases are rejected.
    for alias in ["usage:0202612", "usage:202612:user:07"] {
      assert!(
        run_ok(&fx.server, &mut s1, &["HGET", alias, "pg:1"])
          .await
          .starts_with(b"-NOPERM"),
        "{alias}"
      );
    }
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HGET", "usage:202612", "pg:1", "extra"]
      )
      .await
      .starts_with(b"-ERR")
    );
    let scan = run_ok(&fx.server, &mut s1, &["HSCAN", "usage:202612", "0"]).await;
    assert!(
      reply_text(&scan).contains("pg:1"),
      "{:?}",
      reply_text(&scan)
    );
    let mut s2 = login(&fx.server, 3, &format!("admin@{name2}"), "pw2").await;
    let scan2 = run_ok(&fx.server, &mut s2, &["HSCAN", "usage:202612", "0"]).await;
    assert!(reply_text(&scan2).contains("pg:1"));
    // Platform must explicitly name the target organization for usage views.
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HGET", &format!("usage:{}:202612", org1.get()), "pg:1"]
      )
      .await,
      bulk_reply(&manifest)
    );
    assert!(
      run_ok(&fx.server, &mut platform, &["HGET", "usage:202612", "pg:1"])
        .await
        .starts_with(b"-NOPERM")
    );
    for alias in [
      format!("usage:0{}:202612", org1.get()),
      format!("usage:{}:0202612", org1.get()),
      format!("usage:{}:202612:user:07", org1.get()),
    ] {
      assert!(
        run_ok(&fx.server, &mut platform, &["HGET", &alias, "pg:1"])
          .await
          .starts_with(b"-NOPERM"),
        "{alias}"
      );
    }
  });
}

#[test]
fn management_usage_rejects_missing_source_and_cross_month_manifest() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    seed_role(&fx.store, org, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    let mut platform = login(&fx.server, 7, "default", "pw").await;
    let mut reader = login(&fx.server, 2, &format!("admin@{name}"), "pw1").await;
    let total_key = format!("usage:{}:202612", org.get());

    // A legacy manifest without an explicit source is rejected on read and scan.
    let legacy = usage_manifest_without_source("orders", DEC_AS_OF_MS, 100, "7");
    hset_manifest(&fx.server, &mut platform, &total_key, &legacy).await;
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "usage:202612", "pg:1"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut reader,
        &["HGET", "usage:202612:user:7", "pg:1"]
      )
      .await
      .starts_with(b"-ECORRUPT")
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HSCAN", "usage:202612", "0"])
        .await
        .starts_with(b"-ECORRUPT")
    );

    // A confirmed snapshot from another UTC month is rejected.
    for as_of in [NOV_END_MS, JAN_PAST_MS] {
      let manifest = usage_manifest("orders", as_of, 100, "7");
      hset_manifest(&fx.server, &mut platform, &total_key, &manifest).await;
      assert!(
        run_ok(&fx.server, &mut reader, &["HGET", "usage:202612", "pg:1"])
          .await
          .starts_with(b"-ECORRUPT"),
        "as_of={as_of}"
      );
      assert!(
        run_ok(&fx.server, &mut reader, &["HSCAN", "usage:202612", "0"])
          .await
          .starts_with(b"-ECORRUPT"),
        "as_of={as_of}"
      );
    }

    // The next-month midnight boundary closes the requested month.
    let boundary = usage_manifest("orders", JAN_MIDNIGHT_MS, 100, "7");
    hset_manifest(&fx.server, &mut platform, &total_key, &boundary).await;
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "usage:202612", "pg:1"]).await,
      bulk_reply(&boundary)
    );
    let scan = run_ok(&fx.server, &mut reader, &["HSCAN", "usage:202612", "0"]).await;
    assert!(
      reply_text(&scan).contains("pg:1"),
      "{:?}",
      reply_text(&scan)
    );

    // A manifest with an explicit nonzero source in the requested month reads normally.
    let same_month = usage_manifest("orders", DEC_AS_OF_MS, 100, "7");
    hset_manifest(&fx.server, &mut platform, &total_key, &same_month).await;
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "usage:202612", "pg:1"]).await,
      bulk_reply(&same_month)
    );
    let scan = run_ok(&fx.server, &mut reader, &["HSCAN", "usage:202612", "0"]).await;
    assert!(
      reply_text(&scan).contains("pg:1"),
      "{:?}",
      reply_text(&scan)
    );
  });
}
