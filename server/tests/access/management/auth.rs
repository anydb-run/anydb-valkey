use super::*;

#[test]
fn directory_requires_dedicated_authenticated_session() {
  block_on(async {
    let ensure = [ORG_ENSURE, "99", "42"];
    let lookup = [ORG_GET, "99", "42"];
    for (plane, password) in [
      (AdminPlane::Business, Some("pw")),
      (AdminPlane::Management, None),
    ] {
      let srv = server(plane, password).await;
      let mut user = resume(login(&srv, 1, "default", password.unwrap_or_default()).await);
      assert!(run_ok(&srv, &mut user, &ensure).await.starts_with(b"-"));
    }
    let srv = server(AdminPlane::Management, Some("pw")).await;
    let mut admin = login(&srv, 1, "default", "pw").await;
    assert_eq!(run_ok(&srv, &mut admin, &lookup).await, b"$-1\r\n");
    assert!(
      run_ok(&srv, &mut admin, &["MULTI"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(&srv, &mut admin, &["EXEC"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert_eq!(run_ok(&srv, &mut admin, &lookup).await, b"$-1\r\n");
    let id = run_ok(&srv, &mut admin, &ensure).await;
    assert!(id.starts_with(b"$") && id != b"$-1\r\n", "{id:?}");
    let mut admin = resume(admin);
    assert_eq!(run_ok(&srv, &mut admin, &ensure).await, id);
    assert_eq!(run_ok(&srv, &mut admin, &lookup).await, id);
    assert!(
      run_ok(&srv, &mut admin, &["SELECT", "1"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert_eq!(run_ok(&srv, &mut admin, &lookup).await, id);
  });
}
#[test]
fn directory_validates_bootstrapped_identity_and_acl_categories() {
  block_on(async {
    let ensure = [ORG_ENSURE, "88", "99"];
    let lookup = [ORG_GET, "88", "99"];
    // A different organization with the same routing name and admin role.
    let auth = seeded_auth(8, org_store(), DEFAULT_ORG, Some("pw"), 1, 0);
    let foreign = server_from(auth.with_admin_plane(AdminPlane::Management));
    let mut user = login(&foreign, 1, "default", "pw").await;
    assert!(
      run_ok(&foreign, &mut user, &ensure)
        .await
        .starts_with(b"-NOPERM")
    );

    let srv = server(AdminPlane::Management, Some("pw")).await;
    let mut user = login(&srv, 1, "default", "pw").await;
    for (deny, cmd) in [
      ("-@write", &ensure),
      ("-@admin", &ensure),
      ("-@dangerous", &ensure),
      ("-@admin", &lookup),
      ("-@read", &lookup),
      ("-anydb.org.ensure", &ensure),
    ] {
      user.policy.apply_clause(b"+@all").expect("allow");
      user.policy.apply_clause(deny.as_bytes()).expect("deny");
      assert!(
        run_ok(&srv, &mut user, cmd).await.starts_with(b"-NOPERM"),
        "{deny} {cmd:?}"
      );
    }
    assert_eq!(run_ok(&srv, &mut user, &lookup).await, b"$-1\r\n");
  });
}

#[test]
fn create_checks_binding_and_acl_before_claiming_name() {
  block_on(async {
    let srv = server(AdminPlane::Management, Some("pw")).await;
    let mut admin = login(&srv, 1, "default", "pw").await;
    let create = [DB_CREATE, "17", "42", "0", "1", "valkey", "orders", HASH];
    let lookup = [DB_GET, "17", "42", "0", "1"];
    assert!(
      run_ok(&srv, &mut admin, &create)
        .await
        .starts_with(b"-NOORG")
    );
    assert!(
      run_ok(&srv, &mut admin, &[ORG_ENSURE, "17", "42"])
        .await
        .starts_with(b"$")
    );
    for deny in [b"-@write".as_slice(), b"-@admin", b"-anydb.db.create"] {
      admin.policy.apply_clause(b"+@all").unwrap();
      admin.policy.apply_clause(deny).unwrap();
      assert!(
        run_ok(&srv, &mut admin, &create)
          .await
          .starts_with(b"-NOPERM")
      );
    }
    assert_eq!(run_ok(&srv, &mut admin, &lookup).await, b"$-1\r\n");
    admin.policy.apply_clause(b"+@all").unwrap();
    for invalid in [
      [DB_CREATE, "17", "42", "0", "0", "valkey", "orders", HASH],
      [DB_CREATE, "17", "42", "-1", "1", "valkey", "orders", HASH],
      [DB_CREATE, "17", "42", "0", "1", "valkey", " ", HASH],
    ] {
      assert!(
        run_ok(&srv, &mut admin, &invalid)
          .await
          .starts_with(b"-ERR")
      );
    }
    let row = run_ok(&srv, &mut admin, &create).await;
    assert!(row.starts_with(b"*12\r\n"));
    let stop = [ORG_STOP, "17", "42"];
    assert!(
      run_ok(&srv, &mut admin, &[ORG_STOP, "17", "42", "2"])
        .await
        .starts_with(b"-ERR")
    );
    admin.policy.apply_clause(b"-@write").unwrap();
    assert!(
      run_ok(&srv, &mut admin, &stop)
        .await
        .starts_with(b"-NOPERM")
    );
    admin.policy.apply_clause(b"+@all").unwrap();
    assert!(run_ok(&srv, &mut admin, &stop).await.starts_with(b"$"));
    assert!(
      run_ok(&srv, &mut admin, &create)
        .await
        .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(&srv, &mut admin, &lookup)
        .await
        .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(&srv, &mut admin, &[ORG_RESUME, "17", "42"])
        .await
        .starts_with(b"$")
    );
    assert_eq!(run_ok(&srv, &mut admin, &lookup).await, row);
    assert!(
      run_ok(
        &srv,
        &mut admin,
        &[DB_CREATE, "17", "42", "0", "1", "valkey", "other", HASH]
      )
      .await
      .starts_with(b"-REQUESTCONFLICT")
    );
    assert!(
      run_ok(
        &srv,
        &mut admin,
        &[DB_CREATE, "17", "42", "0", "2", "valkey", "orders", HASH]
      )
      .await
      .starts_with(b"-NAMEINUSE")
    );
    admin.policy.apply_clause(b"-@read").unwrap();
    assert!(
      run_ok(&srv, &mut admin, &lookup)
        .await
        .starts_with(b"-NOPERM")
    );
  });
}

#[hio::test]
async fn replica_can_read_but_cannot_create_a_database() {
  let srv = server(AdminPlane::Management, Some("pw")).await;
  let mut admin = login(&srv, 1, "default", "pw").await;
  assert!(
    run_ok(&srv, &mut admin, &[ORG_ENSURE, "17", "42"])
      .await
      .starts_with(b"$")
  );
  let create = [DB_CREATE, "17", "42", "0", "1", "valkey", "orders", HASH];
  let lookup = [DB_GET, "17", "42", "0", "1"];
  let row = run_ok(&srv, &mut admin, &create).await;
  assert!(row.starts_with(b"*12\r\n"));
  let listener = TcpListener::bind("127.0.0.1:0").unwrap();
  let port = listener.local_addr().unwrap().port().to_string();
  assert_eq!(
    run_ok(&srv, &mut admin, &["REPLICAOF", "127.0.0.1", &port]).await,
    b"+OK\r\n"
  );
  assert!(
    run_ok(&srv, &mut admin, &create)
      .await
      .starts_with(b"-READONLY")
  );
  for cmd in [
    [ORG_STOP, "17", "42"].as_slice(),
    [ORG_RESUME, "17", "42"].as_slice(),
  ] {
    assert!(
      run_ok(&srv, &mut admin, cmd)
        .await
        .starts_with(b"-READONLY"),
      "{cmd:?}"
    );
  }
  assert!(
    run_ok(&srv, &mut admin, &[ORG_ENSURE, "17", "42"])
      .await
      .starts_with(b"-READONLY")
  );
  assert!(
    run_ok(&srv, &mut admin, &[ORG_GET, "17", "42"])
      .await
      .starts_with(b"$")
  );
  assert_eq!(run_ok(&srv, &mut admin, &lookup).await, row);
  assert_eq!(
    run_ok(&srv, &mut admin, &["REPLICAOF", "NO", "ONE"]).await,
    b"+OK\r\n"
  );
}

#[test]
fn directory_login_keeps_billing_and_transaction_scope() {
  block_on(async {
    let (control, _) = data_backend("sys");
    let (data, space) = data_backend("valkey");
    let store = TiKvOrgStore::new(control.clone());
    let budget = TimeoutBudget::empty();
    let org = store.ensure_bound_org(1, 42, budget).await.unwrap();
    let adapter = ValkeyProvision::new(data.clone(), space.codec().id());
    let req = DbRequest {
      source: 1,
      namespace: 0,
      binding: 42,
      ticket: 1,
    };
    let hash = b"825b4a049e948e85c2c8926295216d295f05adfd65c90e6f9eb3f71d4517d7b0";
    let a = store
      .create_db(req, &adapter, "orders", hash, budget)
      .await
      .unwrap();
    let b = store
      .create_db(
        DbRequest {
          namespace: 2,
          ..req
        },
        &adapter,
        "orders",
        hash,
        budget,
      )
      .await
      .unwrap();
    let auth = MockAuthPlane::with_tikv_node(8, store, 1, 0).unwrap();
    let cluster = data.cluster().clone();
    let map_prefix = space.pack(SYS_VALKEY_DB_MAP);
    let map_cnt = || {
      cluster
        .key_li()
        .iter()
        .filter(|key| key.starts_with(&map_prefix))
        .count()
    };
    let srv = server_data(auth, data, space).with_control_client(control);
    let user = format!("{}@{}", a.login, a.org_name);
    let other = format!("{}@{}", b.login, b.org_name);
    let mut s = login(&srv, 1, &user, "db-fixture").await;
    let before = map_cnt();
    let select = ["EVAL_RO", "redis.call('select',7); return 1", "0"];
    assert_eq!(run_ok(&srv, &mut s, &select).await, b":1\r\n");
    assert_eq!(map_cnt(), before);
    assert_eq!(s.db_id.get(), 0);
    assert_eq!(run_ok(&srv, &mut s, &["SELECT", "7"]).await, b"+OK\r\n");
    assert_eq!(map_cnt(), before + 1);
    let mut s = resume(s);
    assert_eq!(s.db_id.get(), 7);
    assert_eq!(s.database_id(), Some(a.resource.db_id));
    assert_eq!(
      s.identity.as_ref().unwrap().db_name,
      a.resource.physical_name().as_str()
    );
    assert_eq!(run_ok(&srv, &mut s, &select).await, b":1\r\n");
    s.add_usage(0, 0, 0, 7);
    s.select(8);
    let slice = s.take_usage_slice(9).unwrap();
    assert_eq!(slice.org_id, org.get());
    assert_eq!(slice.db_id, a.resource.db_id.get());
    assert_eq!(slice.role_id, a.resource.role_id.get());
    assert_eq!(slice.user_id, a.resource.user_id.get());
    assert!(slice.cpu_ns > 0);
    assert!(slice.sql_cpu_us >= 7);
    assert_eq!(run_ok(&srv, &mut s, &["MULTI"]).await, b"+OK\r\n");
    let switch = ["AUTH", &other, "db-fixture"];
    assert!(run_ok(&srv, &mut s, &switch).await.starts_with(b"-"));
    assert!(
      run_ok(&srv, &mut s, &["EXEC"])
        .await
        .starts_with(b"-EXECABORT")
    );
    assert_eq!(s.database_id(), Some(a.resource.db_id));
    assert_eq!(run_ok(&srv, &mut s, &["WATCH", "key"]).await, b"+OK\r\n");
    assert_eq!(run_ok(&srv, &mut s, &switch).await, b"+OK\r\n");
    assert_eq!(s.database_id(), Some(b.resource.db_id));
    assert_eq!(s.db_id.get(), 0);
    assert!(s.is_clean_idle());
    assert!(
      run_ok(&srv, &mut s, &["ACL", "SETUSER", "bob", "on", "nopass"])
        .await
        .starts_with(b"-NOPERM")
    );
  });
}
