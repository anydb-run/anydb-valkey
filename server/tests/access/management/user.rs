use super::*;

#[test]
fn user_lifecycle_bind_rotate_stop_and_db_grants() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 7, 42).await;
    let budget = TimeoutBudget::empty();
    let (admin_role, admin_uid) = seed_role(
      &fx.store,
      org,
      "admin",
      "adminpw",
      RoleScope::OrgAdmin,
      None,
    )
    .await;
    let admin_login = format!("admin@{name}");
    let mut admin = login(&fx.server, 1, &admin_login, "adminpw").await;

    let created = run_ok(&fx.server, &mut admin, &[USER_CREATE, "member"]).await;
    let member_id = {
      let text = reply_text(&created);
      let id = text.split("\r\n").nth(1).expect("bulk user id").to_owned();
      id.parse::<u64>().expect("numeric user id")
    };
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[USER_CREATE, "member"]).await,
      created
    );
    let member_id_text = member_id.to_string();

    let mut member_role = admin_role.clone();
    member_role.role_id = RoleId::new(200);
    member_role.name = "member".into();
    member_role.scope = RoleScope::DatabaseScoped;
    member_role.allowed_db_id = None;
    member_role.user_id = None;
    member_role.credential = AuthCredential::ValkeySha256(anydb_valkey_server::sha256(b"memberpw"));
    fx.store
      .create_role(&member_role, budget)
      .await
      .expect("role");
    assert_eq!(
      run_ok(
        &fx.server,
        &mut admin,
        &[USER_BIND, &member_id_text, "valkey", "200"]
      )
      .await,
      b"+OK\r\n"
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut admin,
        &[USER_BIND, &member_id_text, "valkey", "200"]
      )
      .await,
      b"+OK\r\n"
    );
    let loaded = fx
      .store
      .load_identity(&name, EngineKind::Valkey, "member", budget)
      .await
      .expect("org")
      .expect("snapshot");
    assert_eq!(loaded.role_li[0].user_id, Some(UserId::new(member_id)));

    // Credential rotation keeps the stable user id and replaces the verifier.
    assert_eq!(
      run_ok(
        &fx.server,
        &mut admin,
        &[USER_ROTATE, "valkey", "200", HASH]
      )
      .await,
      b"+OK\r\n"
    );
    let member_login = format!("member@{name}");
    let mut probe = ValkeySession::new(RespVersion::Resp2, 2, [1; 16], 0);
    assert!(
      run_ok(&fx.server, &mut probe, &["AUTH", &member_login, "memberpw"])
        .await
        .starts_with(b"-")
    );
    let _member_check = login(&fx.server, 3, &member_login, "db-fixture").await;

    // Disabling the last effective administrator is rejected.
    assert!(
      run_ok(
        &fx.server,
        &mut admin,
        &[USER_STOP, &admin_uid.unwrap().get().to_string()]
      )
      .await
      .starts_with(b"-NOPERM")
    );

    // Provision a named database through the organization view.
    let receipt = run_ok(
      &fx.server,
      &mut admin,
      &[DB_CREATE, "0", "1", "valkey", "orders", HASH],
    )
    .await;
    assert!(receipt.starts_with(b"*12\r\n"), "{receipt:?}");
    let db = fx
      .store
      .lookup_db(
        DbRequest {
          source: 7,
          namespace: 0,
          binding: 42,
          ticket: 1,
        },
        budget,
      )
      .await
      .expect("lookup")
      .expect("receipt");
    let db_id = db.resource.db_id.get().to_string();

    assert_eq!(
      run_ok(&fx.server, &mut admin, &[DB_GRANT, &db_id, &member_id_text]).await,
      b"+OK\r\n"
    );
    let db_users = reply_text(
      &run_ok(
        &fx.server,
        &mut admin,
        &["HSCAN", &format!("db:{db_id}:user"), "0"],
      )
      .await,
    );
    assert!(db_users.contains(&member_id_text), "{db_users}");
    let user_dbs = reply_text(
      &run_ok(
        &fx.server,
        &mut admin,
        &["HSCAN", &format!("user:{member_id_text}:db"), "0"],
      )
      .await,
    );
    assert!(user_dbs.contains(&db_id), "{user_dbs}");

    let lookup = fx
      .store
      .load_identity(&name, EngineKind::Valkey, "member", budget)
      .await
      .expect("org")
      .expect("snapshot");
    assert_eq!(lookup.grant_li.len(), 1);
    assert_eq!(lookup.grant_li[0].db_id, db.resource.db_id);

    // Revocation removes both management indexes and the target admission.
    assert_eq!(
      run_ok(
        &fx.server,
        &mut admin,
        &[DB_REVOKE, &db_id, &member_id_text]
      )
      .await,
      b"+OK\r\n"
    );
    let db_users = reply_text(
      &run_ok(
        &fx.server,
        &mut admin,
        &["HSCAN", &format!("db:{db_id}:user"), "0"],
      )
      .await,
    );
    assert!(!db_users.contains(&member_id_text), "{db_users}");
    let user_dbs = reply_text(
      &run_ok(
        &fx.server,
        &mut admin,
        &["HSCAN", &format!("user:{member_id_text}:db"), "0"],
      )
      .await,
    );
    assert!(!user_dbs.contains(&format!("{db_id}\r\n")), "{user_dbs}");
    let lookup = fx
      .store
      .load_identity(&name, EngineKind::Valkey, "member", budget)
      .await
      .expect("org")
      .expect("snapshot");
    assert!(lookup.grant_li.is_empty());

    // Per-user stop updates only this user and leaves the admin session usable.
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[USER_STOP, &member_id_text]).await,
      b"+OK\r\n"
    );
    let stopped_view =
      reply_text(&run_ok(&fx.server, &mut admin, &["HGET", "user", &member_id_text]).await);
    assert!(stopped_view.contains("\"enabled\":false"), "{stopped_view}");
    assert!(
      stopped_view.contains("\"effective\":false"),
      "{stopped_view}"
    );
    assert!(matches!(
      run_ok(&fx.server, &mut admin, &["PING"]).await.as_slice(),
      b"+PONG\r\n" | b"-NOPERM this user has no permissions to run the 'PING' command\r\n"
    ));
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[USER_RESUME, &member_id_text]).await,
      b"+OK\r\n"
    );
    let resumed_view =
      reply_text(&run_ok(&fx.server, &mut admin, &["HGET", "user", &member_id_text]).await);
    assert!(resumed_view.contains("\"enabled\":true"), "{resumed_view}");
    assert_eq!(org, OrgId::new(org.get()));
  });
}

#[test]
fn last_admin_guard_rejects_expired_role_disabled_engine_and_disabled_user() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 9, 42).await;
    let budget = TimeoutBudget::empty();
    let (admin_role, admin_uid) = seed_role(
      &fx.store,
      org,
      "admin",
      "adminpw",
      RoleScope::OrgAdmin,
      None,
    )
    .await;
    let admin_uid = admin_uid.expect("admin user");

    // Backup administrator on PostgreSQL, initially live and enabled.
    let mut backup_role = admin_role.clone();
    backup_role.role_id = RoleId::new(300);
    backup_role.name = "backup".into();
    backup_role.engine = EngineKind::Pg;
    backup_role.user_id = None;
    backup_role.credential = AuthCredential::ValkeySha256(anydb_valkey_server::sha256(b"backuppw"));
    fx.store
      .create_role(&backup_role, budget)
      .await
      .expect("role");
    let (backup_user, _) = fx
      .store
      .create_user(org, "backup", None, budget)
      .await
      .expect("user");
    backup_role.user_id = Some(backup_user.user_id);
    fx.store
      .bind_login(
        org,
        backup_user.user_id,
        EngineKind::Pg,
        backup_role.role_id,
        budget,
      )
      .await
      .expect("bind");

    let admin_login = format!("admin@{name}");
    let mut admin = login(&fx.server, 1, &admin_login, "adminpw").await;
    let admin_id = admin_uid.get().to_string();
    let expect_last_admin = |reply: &[u8]| {
      assert!(
        reply.starts_with(b"-NOPERM")
          && String::from_utf8_lossy(reply).contains("last effective administrator"),
        "{}",
        reply_text(reply)
      );
    };

    // An expired backup role must not count as an effective administrator.
    backup_role.valid_until_us = Some(1);
    fx.store
      .alter_role(&backup_role, budget)
      .await
      .expect("expire");
    expect_last_admin(&run_ok(&fx.server, &mut admin, &[USER_STOP, &admin_id]).await);
    assert!(
      !fx
        .store
        .get_user(org, admin_uid, budget)
        .await
        .unwrap()
        .unwrap()
        .disabled
    );

    // Disabling every engine the backup role uses removes it as well.
    backup_role.valid_until_us = None;
    fx.store
      .alter_role(&backup_role, budget)
      .await
      .expect("restore");
    let mut meta = fx.store.get_org(org, budget).await.unwrap().unwrap();
    let enabled = meta.enabled_engine_set;
    meta.enabled_engine_set = EnabledEngineSet::NONE;
    meta.enabled_engine_set.insert(EngineKind::Valkey);
    fx.store.upsert_org(&meta, budget).await.unwrap();
    expect_last_admin(&run_ok(&fx.server, &mut admin, &[USER_STOP, &admin_id]).await);
    assert!(
      !fx
        .store
        .get_user(org, admin_uid, budget)
        .await
        .unwrap()
        .unwrap()
        .disabled
    );
    meta.enabled_engine_set = enabled;
    fx.store.upsert_org(&meta, budget).await.unwrap();

    // A disabled user bound to the backup role is not an effective administrator.
    fx.store
      .set_user_disabled(org, backup_user.user_id, true, budget)
      .await
      .unwrap();
    expect_last_admin(&run_ok(&fx.server, &mut admin, &[USER_STOP, &admin_id]).await);
    assert!(
      !fx
        .store
        .get_user(org, admin_uid, budget)
        .await
        .unwrap()
        .unwrap()
        .disabled
    );
    fx.store
      .set_user_disabled(org, backup_user.user_id, false, budget)
      .await
      .unwrap();

    // Positive control: a live backup administrator allows the stop.
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[USER_STOP, &admin_id]).await,
      b"+OK\r\n"
    );
    assert!(
      fx.store
        .get_user(org, admin_uid, budget)
        .await
        .unwrap()
        .unwrap()
        .disabled
    );
  });
}

#[test]
fn user_create_and_delete_cdc_keeps_existing_session() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 7, 42).await;
    let _ = seed_role(
      &fx.store,
      org,
      "admin",
      "adminpw",
      RoleScope::OrgAdmin,
      None,
    )
    .await;
    let admin_login = format!("admin@{name}");
    let mut admin = login(&fx.server, 1, &admin_login, "adminpw").await;

    let created = run_ok(&fx.server, &mut admin, &[USER_CREATE, "member"]).await;
    let member_id = reply_text(&created)
      .split("\r\n")
      .nth(1)
      .expect("bulk user id")
      .parse::<u64>()
      .expect("numeric user id");
    let budget = TimeoutBudget::empty();
    let user = fx
      .store
      .get_user(org, UserId::new(member_id), budget)
      .await
      .unwrap()
      .expect("created user");
    let cdc = fx.server.cdc_handle();
    for change in [
      CdcChange::put(
        user_name_key(org, "member"),
        member_id.to_be_bytes().to_vec(),
        Tso::ZERO,
        Tso::new(10),
      ),
      CdcChange::put(
        user_key(org, user.user_id),
        user.encode().unwrap(),
        Tso::ZERO,
        Tso::new(10),
      ),
    ] {
      assert_eq!(cdc.apply_cdc_change(&change).unwrap(), 1);
    }
    assert_eq!(cdc.acl_resync_tso(org), None);
    assert_eq!(cdc.revoke_status(org).committed_ts, Tso::ZERO);
    assert_eq!(
      run_ok(&fx.server, &mut admin, &["PING"]).await,
      b"+PONG\r\n"
    );

    assert!(
      fx.store
        .delete_user(org, user.user_id, budget)
        .await
        .unwrap()
        .is_some()
    );
    for change in [
      CdcChange::delete(user_name_key(org, "member"), Tso::ZERO, Tso::new(20)),
      CdcChange::delete(user_key(org, user.user_id), Tso::ZERO, Tso::new(20)),
    ] {
      assert_eq!(cdc.apply_cdc_change(&change).unwrap(), 1);
    }
    assert_eq!(cdc.acl_resync_tso(org), None);
    assert_eq!(cdc.revoke_status(org).committed_ts, Tso::ZERO);
    assert_eq!(
      run_ok(&fx.server, &mut admin, &["PING"]).await,
      b"+PONG\r\n"
    );
  });
}

#[test]
fn acl_setuser_cannot_bypass_directory_bound_login() {
  block_on(async {
    let fx = fixture(AdminPlane::Business, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 8, 42).await;
    let budget = TimeoutBudget::empty();
    let (admin_role, _) = seed_role(
      &fx.store,
      org,
      "admin",
      "adminpw",
      RoleScope::OrgAdmin,
      None,
    )
    .await;
    let mut member_role = admin_role.clone();
    member_role.role_id = RoleId::new(210);
    member_role.name = "member".into();
    member_role.scope = RoleScope::DatabaseScoped;
    member_role.user_id = None;
    member_role.credential = AuthCredential::ValkeySha256(anydb_valkey_server::sha256(b"memberpw"));
    fx.store
      .create_role(&member_role, budget)
      .await
      .expect("role");
    let (member, _) = fx
      .store
      .create_user(org, "member", None, budget)
      .await
      .expect("user");
    fx.store
      .bind_login(
        org,
        member.user_id,
        EngineKind::Valkey,
        member_role.role_id,
        budget,
      )
      .await
      .expect("bind");
    let admin_login = format!("admin@{name}");
    let mut admin = login(&fx.server, 1, &admin_login, "adminpw").await;
    admin.policy.apply_clause(b"+@all").expect("allow ACL");
    let reply = run_ok(&fx.server, &mut admin, &["ACL", "SETUSER", "member", "on"]).await;
    assert!(
      reply.starts_with(b"-ERR user is managed by the organization directory"),
      "{}",
      reply_text(&reply)
    );
  });
}

#[test]
fn concurrent_user_stop_never_disables_last_two_admins_and_suspended_org_rejects_user_writes() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 11, 42).await;
    let budget = TimeoutBudget::empty();
    let (admin_role, admin_uid) = seed_role(
      &fx.store,
      org,
      "admin",
      "adminpw",
      RoleScope::OrgAdmin,
      None,
    )
    .await;
    let admin_uid = admin_uid.expect("admin user");

    let mut backup_role = admin_role.clone();
    backup_role.role_id = RoleId::new(301);
    backup_role.name = "backup".into();
    backup_role.user_id = None;
    backup_role.credential = AuthCredential::ValkeySha256(anydb_valkey_server::sha256(b"backuppw"));
    fx.store
      .create_role(&backup_role, budget)
      .await
      .expect("role");
    let (backup_user, _) = fx
      .store
      .create_user(org, "backup", None, budget)
      .await
      .expect("user");
    fx.store
      .bind_login(
        org,
        backup_user.user_id,
        EngineKind::Valkey,
        backup_role.role_id,
        budget,
      )
      .await
      .expect("bind");

    let (member, _) = fx
      .store
      .create_user(org, "member", None, budget)
      .await
      .expect("member");

    // Concurrent disables on the only two active admins serialize atomically:
    // exactly one succeeds and the loser is rejected with LastAdmin.
    let (res_a, res_b) = hio::join(
      fx.store.set_user_disabled(org, admin_uid, true, budget),
      fx.store
        .set_user_disabled(org, backup_user.user_id, true, budget),
    )
    .await;
    let err = match (res_a, res_b) {
      (Ok(_), Err(err)) | (Err(err), Ok(_)) => err,
      other => panic!("expected exactly one disable to succeed, got {other:?}"),
    };
    assert!(matches!(err, anydb_org::Error::LastAdmin), "{err:?}");
    let admin_disabled = fx
      .store
      .get_user(org, admin_uid, budget)
      .await
      .unwrap()
      .unwrap()
      .disabled;
    let backup_disabled = fx
      .store
      .get_user(org, backup_user.user_id, budget)
      .await
      .unwrap()
      .unwrap()
      .disabled;
    assert_ne!(admin_disabled, backup_disabled);

    // Re-enable both before testing suspension gate on every user write command.
    if admin_disabled {
      fx.store
        .set_user_disabled(org, admin_uid, false, budget)
        .await
        .unwrap();
    }
    if backup_disabled {
      fx.store
        .set_user_disabled(org, backup_user.user_id, false, budget)
        .await
        .unwrap();
    }

    let admin_login = format!("admin@{name}");
    let mut admin = login(&fx.server, 2, &admin_login, "adminpw").await;
    let mut platform = login(&fx.server, 3, "default", "pw").await;
    let created = run_ok(
      &fx.server,
      &mut admin,
      &[DB_CREATE, "0", "1", "valkey", "orders", HASH],
    )
    .await;
    assert!(created.starts_with(b"*12\r\n"), "{}", reply_text(&created));
    let db_id = reply_li(&created)[5].clone();

    let stopped = run_ok(&fx.server, &mut platform, &[ORG_STOP, "11", "42"]).await;
    assert_eq!(
      reply_text(&stopped),
      format!("${}\r\n{}\r\n", org.get().to_string().len(), org.get())
    );

    // Bypass session ACL cache to prove the management command + TiKV store transaction reject suspended org writes.
    let member_id_text = member.user_id.get().to_string();
    let role_id_text = backup_role.role_id.get().to_string();
    for cmd in [
      [USER_CREATE, "ghost"].as_slice(),
      [USER_BIND, &member_id_text, "valkey", &role_id_text].as_slice(),
      [USER_ROTATE, "valkey", &role_id_text, HASH].as_slice(),
      [USER_STOP, &member_id_text].as_slice(),
      [USER_RESUME, &member_id_text].as_slice(),
      [DB_GRANT, &db_id, &member_id_text].as_slice(),
      [DB_REVOKE, &db_id, &member_id_text].as_slice(),
    ] {
      let err = run_ok(&fx.server, &mut admin, cmd).await;
      assert!(
        reply_text(&err).contains("organization is suspended"),
        "expected suspended error for {cmd:?}, got {}",
        reply_text(&err)
      );
    }
    assert!(
      fx.store
        .get_user_by_name(org, "ghost", budget)
        .await
        .unwrap()
        .is_none()
    );
  });
}
