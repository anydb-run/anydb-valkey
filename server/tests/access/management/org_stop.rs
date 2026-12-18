use super::*;

#[test]
fn management_rejections_leave_directory_and_data_untouched() {
  block_on(async {
    let sys = fixture(AdminPlane::Management, Some("pw")).await;
    let mut admin = login(&sys.server, 1, "default", "pw").await;
    assert!(
      run_ok(&sys.server, &mut admin, &[ORG_ENSURE, "17", "42"])
        .await
        .starts_with(b"$")
    );
    let control_before = key_set(&sys.control);
    let data_before = key_set(&sys.data);

    for cmd in [
      [ORG_ENSURE, "17"].as_slice(),
      [ORG_ENSURE, "0", "42"].as_slice(),
      [ORG_ENSURE, "abc", "42"].as_slice(),
      [ORG_STOP, "17", "42", "0"].as_slice(),
      [ORG_STOP, "17", "42", "1"].as_slice(),
      [ORG_STOP, "17", "42", "2"].as_slice(),
      [ORG_STOP, "17"].as_slice(),
      [ORG_STOP, "0", "42"].as_slice(),
      [ORG_STOP, "17", "0"].as_slice(),
      [ORG_STOP, "17", "999"].as_slice(),
      [ORG_RESUME, "17", "42", "0"].as_slice(),
      [ORG_RESUME, "17", "42", "1"].as_slice(),
      [ORG_RESUME, "17", "42", "2"].as_slice(),
      [ORG_RESUME, "17"].as_slice(),
      [ORG_RESUME, "0", "42"].as_slice(),
      [ORG_RESUME, "17", "0"].as_slice(),
      [ORG_RESUME, "17", "999"].as_slice(),
      ["ANYDB.ORG.SUSPEND", "17", "42", "1"].as_slice(),
      ["ANYDB.ORG.SUSPEND", "17", "42", "0"].as_slice(),
      ["ANYDB.ORG.LOOKUP", "17", "42"].as_slice(),
      ["ANYDB.DB.LOOKUP", "17", "42", "0", "1"].as_slice(),
      [ORG_GET, "17"].as_slice(),
      [ORG_GET, "-1", "42"].as_slice(),
      [ORG_GET, "0", "42"].as_slice(),
      [ORG_GET, "17", "0"].as_slice(),
      [DB_CREATE, "17", "42", "0", "1", "valkey", "orders"].as_slice(),
      [DB_CREATE, "17", "42", "x", "1", "valkey", "orders", HASH].as_slice(),
      [DB_CREATE, "17", "42", "0", "1", "missing", "orders", HASH].as_slice(),
      [DB_GET, "17", "42", "0"].as_slice(),
      [DB_GET, "17", "42", "0", "x"].as_slice(),
      [DB_GET, "0", "42", "0", "1"].as_slice(),
      [DB_GET, "17", "0", "0", "1"].as_slice(),
      [DB_GET, "17", "42", "-1", "1"].as_slice(),
      [DB_GET, "17", "42", "0", "0"].as_slice(),
      ["ANYDB.USAGE.DB", "202612", "pg", "1"].as_slice(),
      ["ANYDB.USAGE.USER", "202612", "pg", "1"].as_slice(),
      ["ANYDB.UNKNOWN"].as_slice(),
      ["ANYDB.ORG.ENSURE.EXTRA", "17", "42"].as_slice(),
    ] {
      let reply = run_ok(&sys.server, &mut admin, cmd).await;
      assert!(reply.starts_with(b"-"), "{cmd:?} must fail, got {reply:?}");
    }

    write_then_deny(&mut admin, "-@admin");
    for cmd in [
      [ORG_ENSURE, "17", "42"].as_slice(),
      [ORG_STOP, "17", "42"].as_slice(),
      [ORG_RESUME, "17", "42"].as_slice(),
      [DB_CREATE, "17", "42", "0", "1", "valkey", "orders", HASH].as_slice(),
    ] {
      assert!(
        run_ok(&sys.server, &mut admin, cmd)
          .await
          .starts_with(b"-NOPERM")
      );
    }
    admin.policy.apply_clause(b"+@all").expect("allow");

    let queued = [
      [ORG_ENSURE, "17", "42"].as_slice(),
      [ORG_STOP, "17", "42"].as_slice(),
      [ORG_RESUME, "17", "42"].as_slice(),
      [ORG_GET, "17", "42"].as_slice(),
      [DB_CREATE, "17", "42", "0", "1", "valkey", "orders", HASH].as_slice(),
      [DB_GET, "17", "42", "0", "1"].as_slice(),
      ["ANYDB.USAGE.DB", "202612", "pg", "1"].as_slice(),
      ["ANYDB.USAGE.USER", "202612", "pg", "1", "7"].as_slice(),
    ];
    let _ = queued;
    assert!(
      run_ok(&sys.server, &mut admin, &["MULTI"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(&sys.server, &mut admin, &["EXEC"])
        .await
        .starts_with(b"-NOPERM")
    );

    for script in [
      "return redis.call('ANYDB.ORG.ENSURE', '17', '42')",
      "return redis.call('ANYDB.ORG.STOP', '17', '42')",
      "return redis.call('ANYDB.ORG.RESUME', '17', '42')",
      "return redis.call('ANYDB.ORG.GET', '17', '42')",
      "return redis.call('ANYDB.DB.CREATE', '17', '42', '0', '1', 'valkey', 'orders', 'verifier')",
      "return redis.call('ANYDB.DB.GET', '17', '42', '0', '1')",
      "return redis.call('ANYDB.ORG.LOOKUP', '17', '42')",
      "return redis.call('ANYDB.DB.LOOKUP', '17', '42', '0', '1')",
      "return redis.call('ANYDB.USAGE.DB', '202612', 'pg', '1')",
    ] {
      let reply = run_ok(&sys.server, &mut admin, &["EVAL", script, "0"]).await;
      assert!(
        reply.starts_with(b"-"),
        "script must not run management command: {script}"
      );
    }

    assert_eq!(key_set(&sys.control), control_before);
    assert_eq!(key_set(&sys.data), data_before);
  });
}
#[test]
fn org_stop_and_resume_denials_leave_state_and_reject_old_forms() {
  block_on(async {
    let sys = fixture(AdminPlane::Management, Some("pw")).await;
    let mut admin = login(&sys.server, 1, "default", "pw").await;
    assert!(
      run_ok(&sys.server, &mut admin, &[ORG_ENSURE, "17", "42"])
        .await
        .starts_with(b"$")
    );
    let create = [DB_CREATE, "17", "42", "0", "1", "valkey", "orders", HASH];
    let lookup = [DB_GET, "17", "42", "0", "1"];
    let row = run_ok(&sys.server, &mut admin, &create).await;
    assert!(row.starts_with(b"*12\r\n"));
    assert_eq!(run_ok(&sys.server, &mut admin, &lookup).await, row);
    let org = run_ok(&sys.server, &mut admin, &[ORG_GET, "17", "42"]).await;
    assert!(org.starts_with(b"$"));

    let active = key_set(&sys.control);
    for cmd in [
      ["ANYDB.ORG.SUSPEND", "17", "42", "0"].as_slice(),
      ["ANYDB.ORG.SUSPEND", "17", "42", "1"].as_slice(),
      [ORG_STOP, "17", "42", "0"].as_slice(),
      [ORG_STOP, "17", "42", "1"].as_slice(),
      [ORG_RESUME, "17", "42", "0"].as_slice(),
      [ORG_RESUME, "17", "42", "1"].as_slice(),
    ] {
      let reply = run_ok(&sys.server, &mut admin, cmd).await;
      assert!(reply.starts_with(b"-"), "{cmd:?} must fail, got {reply:?}");
      assert_eq!(run_ok(&sys.server, &mut admin, &lookup).await, row);
      assert_eq!(key_set(&sys.control), active);
    }

    // Denying one direction must not change the organization state.
    write_then_deny(&mut admin, "-anydb.org.stop");
    assert!(
      run_ok(&sys.server, &mut admin, &[ORG_STOP, "17", "42"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert_eq!(run_ok(&sys.server, &mut admin, &lookup).await, row);
    assert_eq!(key_set(&sys.control), active);

    admin.policy.apply_clause(b"+@all").expect("allow");
    assert!(
      run_ok(&sys.server, &mut admin, &[ORG_STOP, "17", "42"])
        .await
        .starts_with(b"$")
    );
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[ORG_GET, "17", "42"]).await,
      org
    );
    assert!(
      run_ok(&sys.server, &mut admin, &lookup)
        .await
        .starts_with(b"-NOPERM")
    );
    let stopped = key_set(&sys.control);

    write_then_deny(&mut admin, "-anydb.org.resume");
    assert!(
      run_ok(&sys.server, &mut admin, &[ORG_RESUME, "17", "42"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(&sys.server, &mut admin, &lookup)
        .await
        .starts_with(b"-NOPERM")
    );
    assert_eq!(key_set(&sys.control), stopped);

    admin.policy.apply_clause(b"+@all").expect("allow");
    assert!(
      run_ok(&sys.server, &mut admin, &[ORG_RESUME, "17", "42"])
        .await
        .starts_with(b"$")
    );
    assert_eq!(run_ok(&sys.server, &mut admin, &lookup).await, row);
  });
}

#[test]
fn directory_get_isolates_sources_namespaces_and_stays_read_only() {
  block_on(async {
    let sys = fixture(AdminPlane::Management, Some("pw")).await;
    let mut admin = login(&sys.server, 1, "default", "pw").await;
    let budget = TimeoutBudget::empty();

    let untouched_control = key_set(&sys.control);
    let untouched_data = key_set(&sys.data);
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[ORG_GET, "17", "42"]).await,
      b"$-1\r\n"
    );
    assert!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "0", "1"])
        .await
        .starts_with(b"-NOORG")
    );
    assert_eq!(key_set(&sys.control), untouched_control);
    assert_eq!(key_set(&sys.data), untouched_data);

    // A read miss does not reserve anything; the first create uses the same parameters.
    let ensure = run_ok(&sys.server, &mut admin, &[ORG_ENSURE, "17", "42"]).await;
    assert!(ensure.starts_with(b"$"));
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[ORG_GET, "17", "42"]).await,
      ensure
    );
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "0", "1"]).await,
      b"$-1\r\n"
    );
    let create = [DB_CREATE, "17", "42", "0", "1", "valkey", "orders", HASH];
    let row = run_ok(&sys.server, &mut admin, &create).await;
    assert!(row.starts_with(b"*12\r\n"));
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "0", "1"]).await,
      row
    );

    // An interrupted handoff is retryable and never becomes a receipt on its own.
    let pending = DbRequest {
      source: 17,
      namespace: 5,
      binding: 42,
      ticket: 77,
    };
    let flaky = FlakyValkey {
      failed: Cell::new(false),
      keyspace: sys.keyspace,
    };
    assert!(matches!(
      sys
        .store
        .create_db(pending, &flaky, "pending", b"fixture", budget)
        .await,
      Err(OrgError::InvalidReservation)
    ));
    let before_pending = key_set(&sys.control);
    let retry = run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "5", "77"]).await;
    assert!(retry.starts_with(b"-TRYAGAIN"), "{retry:?}");
    assert_eq!(key_set(&sys.control), before_pending);
    let receipt = sys
      .store
      .create_db(pending, &flaky, "pending", b"fixture", budget)
      .await
      .unwrap();
    let published = run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "5", "77"]).await;
    assert!(published.starts_with(b"*12\r\n"), "{published:?}");
    assert!(
      published
        .windows(receipt.resource.db_id.get().to_string().len())
        .any(|window| window == receipt.resource.db_id.get().to_string().as_bytes())
    );

    // The same binding number under another source is a different organization.
    let other = run_ok(&sys.server, &mut admin, &[ORG_ENSURE, "2", "42"]).await;
    assert!(other.starts_with(b"$"));
    assert_ne!(other, ensure);
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[ORG_GET, "2", "42"]).await,
      other
    );
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "2", "42", "0", "1"]).await,
      b"$-1\r\n"
    );
    let other_row = run_ok(
      &sys.server,
      &mut admin,
      &[DB_CREATE, "2", "42", "0", "1", "valkey", "orders", HASH],
    )
    .await;
    assert!(other_row.starts_with(b"*12\r\n"));
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "2", "42", "0", "1"]).await,
      other_row
    );
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "0", "1"]).await,
      row
    );

    // The same ticket under different namespaces, including the largest namespace.
    let namespace = run_ok(
      &sys.server,
      &mut admin,
      &[DB_CREATE, "17", "42", "9", "1", "valkey", "orders", HASH],
    )
    .await;
    let max = run_ok(
      &sys.server,
      &mut admin,
      &[
        DB_CREATE,
        "17",
        "42",
        "18446744073709551615",
        "1",
        "valkey",
        "orders",
        HASH,
      ],
    )
    .await;
    assert!(namespace.starts_with(b"*12\r\n"));
    assert!(max.starts_with(b"*12\r\n"));
    assert_ne!(namespace, row);
    assert_ne!(max, namespace);
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "9", "1"]).await,
      namespace
    );
    assert_eq!(
      run_ok(
        &sys.server,
        &mut admin,
        &[DB_GET, "17", "42", "18446744073709551615", "1"],
      )
      .await,
      max
    );
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "0", "1"]).await,
      row
    );

    // Revoking a login keeps it revoked; GET only reads the historical receipt.
    let org = sys
      .store
      .lookup_bound_org(17, 42, budget)
      .await
      .unwrap()
      .unwrap();
    let roles = sys.store.list_role_li(org, budget).await.unwrap();
    let revoked = roles
      .iter()
      .find(|role| role.can_login)
      .cloned()
      .expect("an active login");
    let mut disabled = revoked.clone();
    disabled.can_login = false;
    sys.store.alter_role(&disabled, budget).await.unwrap();
    let before_control = key_set(&sys.control);
    let before_data = key_set(&sys.data);
    let before_roles = sys.store.list_role_li(org, budget).await.unwrap();
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "0", "1"]).await,
      row
    );
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[ORG_GET, "17", "42"]).await,
      ensure
    );
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[ORG_GET, "99", "42"]).await,
      b"$-1\r\n"
    );
    assert!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "99", "42", "0", "1"])
        .await
        .starts_with(b"-NOORG")
    );
    assert_eq!(key_set(&sys.control), before_control);
    assert_eq!(key_set(&sys.data), before_data);
    assert_eq!(
      sys.store.list_role_li(org, budget).await.unwrap(),
      before_roles
    );
    assert!(
      before_roles
        .iter()
        .any(|role| role.role_id == revoked.role_id && !role.can_login)
    );

    // Stopping denies database reads but keeps the organization identifier queryable.
    assert!(
      run_ok(&sys.server, &mut admin, &[ORG_STOP, "17", "42"])
        .await
        .starts_with(b"$")
    );
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[ORG_GET, "17", "42"]).await,
      ensure
    );
    assert!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "0", "1"])
        .await
        .starts_with(b"-NOPERM")
    );
    for old in [
      ["ANYDB.ORG.LOOKUP", "17", "42"].as_slice(),
      ["ANYDB.DB.LOOKUP", "17", "42", "0", "1"].as_slice(),
    ] {
      let reply = run_ok(&sys.server, &mut admin, old).await;
      assert!(
        reply.starts_with(b"-NOPERM"),
        "{old:?} must be rejected, got {reply:?}"
      );
    }

    // A disabled engine denies its tickets while the organization id stays readable.
    assert!(
      run_ok(&sys.server, &mut admin, &[ORG_RESUME, "17", "42"])
        .await
        .starts_with(b"$")
    );
    let mut meta = sys.store.get_org(org, budget).await.unwrap().unwrap();
    meta.enabled_engine_set = EnabledEngineSet::NONE;
    sys.store.upsert_org(&meta, budget).await.unwrap();
    assert_eq!(
      run_ok(&sys.server, &mut admin, &[ORG_GET, "17", "42"]).await,
      ensure
    );
    assert!(
      run_ok(&sys.server, &mut admin, &[DB_GET, "17", "42", "0", "1"])
        .await
        .starts_with(b"-NOPERM")
    );
  });
}
