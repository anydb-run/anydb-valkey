use super::*;

#[test]
fn group_membership_rejects_escalation_unknown_users_and_invalid_ids() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    let (org2, _) = seed_org(&fx.store, fx.keyspace, 2, 42).await;
    seed_role(
      &fx.store,
      org,
      "admin",
      "adminpw",
      RoleScope::OrgAdmin,
      None,
    )
    .await;
    let (_, member_uid) = seed_role(
      &fx.store,
      org,
      "member",
      "memberpw",
      RoleScope::DatabaseScoped,
      None,
    )
    .await;
    let (_, foreign_uid) = seed_role(
      &fx.store,
      org2,
      "foreign",
      "foreignpw",
      RoleScope::DatabaseScoped,
      None,
    )
    .await;
    let member_id = member_uid.expect("member user").get();
    let member = member_id.to_string();
    let meta = metadata_store(&fx);
    let grant = set_key("cpu:org:", org.get());
    let user_key = format!("cpu:user:{}:{member}", org.get());
    meta
      .sadd(grant.as_bytes(), &[b"2".to_vec()])
      .await
      .expect("grant");

    let mut admin = login(&fx.server, 2, &format!("admin@{name}"), "adminpw").await;
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]).await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]).await,
      b":0\r\n"
    );
    assert!(
      meta
        .sismember(user_key.as_bytes(), b"2")
        .await
        .expect("membership")
    );
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_REMOVE, "2", &member]).await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_REMOVE, "2", &member]).await,
      b":0\r\n"
    );
    assert!(
      !meta
        .sismember(user_key.as_bytes(), b"2")
        .await
        .expect("membership")
    );

    // A guessed user ID from another organization or an unknown user is never created.
    for guessed in [
      foreign_uid.expect("foreign user").get().to_string(),
      "999999".into(),
    ] {
      let reply = run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &guessed]).await;
      assert!(reply.starts_with(b"-NOUSER"), "{}", reply_text(&reply));
      let foreign_key = format!("cpu:user:{}:{guessed}", org.get());
      assert!(
        !meta
          .sismember(foreign_key.as_bytes(), b"2")
          .await
          .expect("foreign membership")
      );
    }

    // A database-scoped login cannot change group membership.
    let mut readonly = login(&fx.server, 3, &format!("member@{name}"), "memberpw").await;
    for cmd in [
      vec![GROUP_ADD, "2", &member],
      vec![GROUP_REMOVE, "2", &member],
    ] {
      let reply = run_ok(&fx.server, &mut readonly, &cmd).await;
      assert!(
        reply.starts_with(b"-NOPERM"),
        "{cmd:?}: {}",
        reply_text(&reply)
      );
    }

    // ACL categories and exact names cannot be bypassed by an organization admin.
    for (deny, command) in [
      ("-@write", GROUP_ADD),
      ("-@write", GROUP_REMOVE),
      ("-@admin", GROUP_ADD),
      ("-@admin", GROUP_REMOVE),
      ("-@dangerous", GROUP_ADD),
      ("-@dangerous", GROUP_REMOVE),
      ("-anydb.group.add", GROUP_ADD),
      ("-anydb.group.remove", GROUP_REMOVE),
    ] {
      admin.policy.apply_clause(b"+@all").unwrap();
      admin.policy.apply_clause(deny.as_bytes()).unwrap();
      let cmd = vec![command, "2", &member];
      let reply = run_ok(&fx.server, &mut admin, &cmd).await;
      assert!(
        reply.starts_with(b"-NOPERM"),
        "{deny} {cmd:?}: {}",
        reply_text(&reply)
      );
    }
    admin.policy.apply_clause(b"+@all").unwrap();

    // Non-canonical, zero, out-of-range and arity errors never touch storage.
    for cmd in [
      vec![GROUP_ADD, "0", &member],
      vec![GROUP_ADD, "02", &member],
      vec![GROUP_ADD, "4294967296", &member],
      vec![GROUP_ADD, "2", "0"],
      vec![GROUP_ADD, "2", "007"],
      vec![GROUP_ADD, "2"],
      vec![GROUP_ADD, "2", &member, "extra"],
      vec![GROUP_REMOVE, "2"],
    ] {
      let reply = run_ok(&fx.server, &mut admin, &cmd).await;
      assert!(
        reply.starts_with(b"-ERR"),
        "{cmd:?}: {}",
        reply_text(&reply)
      );
    }
    assert!(
      !meta
        .sismember(user_key.as_bytes(), b"2")
        .await
        .expect("membership")
    );

    // The organization grant is platform-owned: an ungranted add fails and writes nothing.
    meta
      .srem(grant.as_bytes(), &[b"2".to_vec()])
      .await
      .expect("revoke grant");
    let reply = run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]).await;
    assert!(reply.starts_with(b"-NOPERM"), "{}", reply_text(&reply));
    assert!(
      !meta
        .sismember(user_key.as_bytes(), b"2")
        .await
        .expect("membership")
    );

    // A suspended organization rejects both directions and leaves selections intact.
    meta
      .sadd(grant.as_bytes(), &[b"2".to_vec()])
      .await
      .expect("restore grant");
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]).await,
      b":1\r\n"
    );
    let budget = TimeoutBudget::empty();
    fx.store
      .set_org_suspended(1, 42, true, budget)
      .await
      .expect("suspend");
    for cmd in [
      vec![GROUP_ADD, "2", &member],
      vec![GROUP_REMOVE, "2", &member],
    ] {
      let reply = run_ok(&fx.server, &mut admin, &cmd).await;
      assert!(
        reply.starts_with(b"-NOPERM"),
        "{cmd:?}: {}",
        reply_text(&reply)
      );
    }
    assert!(
      meta
        .sismember(user_key.as_bytes(), b"2")
        .await
        .expect("membership")
    );
    fx.store
      .set_org_suspended(1, 42, false, budget)
      .await
      .expect("resume");

    // A disabled user cannot be granted a group; existing selections can still be cleared.
    fx.store
      .set_user_disabled(org, UserId::new(member_id), true, budget)
      .await
      .expect("disable");
    let reply = run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]).await;
    assert!(reply.starts_with(b"-NOPERM"), "{}", reply_text(&reply));
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_REMOVE, "2", &member]).await,
      b":1\r\n"
    );
    fx.store
      .set_user_disabled(org, UserId::new(member_id), false, budget)
      .await
      .expect("enable");
  });
}

#[test]
fn group_membership_uses_effective_intersection_order_and_survives_races() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    seed_role(
      &fx.store,
      org,
      "admin",
      "adminpw",
      RoleScope::OrgAdmin,
      None,
    )
    .await;
    let (_, member_uid) = seed_role(
      &fx.store,
      org,
      "member",
      "memberpw",
      RoleScope::DatabaseScoped,
      None,
    )
    .await;
    let member = member_uid.expect("member user").get().to_string();
    let meta = metadata_store(&fx);
    let grant = set_key("cpu:org:", org.get());
    let user_key = format!("cpu:user:{}:{member}", org.get());
    let grant_key = grant.as_bytes().to_vec();
    let user_key_bytes = user_key.as_bytes().to_vec();
    meta
      .sadd(&grant_key, &[b"2".to_vec()])
      .await
      .expect("grant");
    let mut admin = login(&fx.server, 2, &format!("admin@{name}"), "adminpw").await;

    // Legal add commits first; revoking the grant hides it immediately, and
    // re-granting restores the original selection.
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]).await,
      b":1\r\n"
    );
    assert_eq!(
      meta
        .sinter(&[grant_key.clone(), user_key_bytes.clone()])
        .await
        .expect("intersection")
        .iter()
        .map(Vec::as_slice)
        .collect::<Vec<_>>(),
      [b"2".as_slice()]
    );
    meta
      .srem(&grant_key, &[b"2".to_vec()])
      .await
      .expect("revoke first");
    assert!(
      meta
        .sinter(&[grant_key.clone(), user_key_bytes.clone()])
        .await
        .expect("intersection")
        .is_empty()
    );
    meta
      .sadd(&grant_key, &[b"2".to_vec()])
      .await
      .expect("re-grant");
    assert_eq!(
      meta
        .sinter(&[grant_key.clone(), user_key_bytes.clone()])
        .await
        .expect("intersection")
        .len(),
      1
    );

    // Revocation first: the later add must fail and leave no hidden selection
    // that would become effective after re-granting.
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_REMOVE, "2", &member]).await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_REMOVE, "2", &member]).await,
      b":0\r\n"
    );
    meta
      .srem(&grant_key, &[b"2".to_vec()])
      .await
      .expect("revoke first");
    let reply = run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]).await;
    assert!(reply.starts_with(b"-NOPERM"), "{}", reply_text(&reply));
    assert!(
      !meta
        .sismember(&user_key_bytes, b"2")
        .await
        .expect("membership")
    );
    meta
      .sadd(&grant_key, &[b"2".to_vec()])
      .await
      .expect("re-grant");
    assert!(
      !meta
        .sismember(&user_key_bytes, b"2")
        .await
        .expect("membership")
    );
    assert!(
      meta
        .sinter(&[grant_key.clone(), user_key_bytes.clone()])
        .await
        .expect("intersection")
        .is_empty()
    );

    // Clearing a selection is allowed after the grant was revoked.
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]).await,
      b":1\r\n"
    );
    meta
      .srem(&grant_key, &[b"2".to_vec()])
      .await
      .expect("revoke");
    assert_eq!(
      run_ok(&fx.server, &mut admin, &[GROUP_REMOVE, "2", &member]).await,
      b":1\r\n"
    );
    meta
      .sadd(&grant_key, &[b"2".to_vec()])
      .await
      .expect("re-grant");
    assert!(
      meta
        .sinter(&[grant_key.clone(), user_key_bytes.clone()])
        .await
        .expect("intersection")
        .is_empty()
    );

    // Concurrent add and remove for one user must both linearize without errors.
    let mut second = login(&fx.server, 3, &format!("admin@{name}"), "adminpw").await;
    let (added, removed) = hio::join(
      run_str(&fx.server, &mut admin, &[GROUP_ADD, "2", &member]),
      run_str(&fx.server, &mut second, &[GROUP_REMOVE, "2", &member]),
    )
    .await;
    assert_eq!(added.1, anydb_valkey_server::SessionControl::Continue);
    assert_eq!(removed.1, anydb_valkey_server::SessionControl::Continue);
    let added = reply_integer(&added.0);
    let removed = reply_integer(&removed.0);
    assert!(
      matches!(added, Some(0 | 1)) && matches!(removed, Some(0 | 1)),
      "add={added:?} remove={removed:?}"
    );
    assert_eq!(
      meta
        .sismember(&user_key_bytes, b"2")
        .await
        .expect("membership"),
      added == Some(1) && removed == Some(0)
    );
  });
}

#[test]
fn group_commands_are_unavailable_on_the_business_plane() {
  block_on(async {
    let fx = fixture(AdminPlane::Business, Some("pw")).await;
    let mut admin = login(&fx.server, 1, "default", "pw").await;
    for cmd in [vec![GROUP_ADD, "2", "7"], vec![GROUP_REMOVE, "2", "7"]] {
      let reply = run_ok(&fx.server, &mut admin, &cmd).await;
      assert!(reply.starts_with(b"-"), "{cmd:?}: {}", reply_text(&reply));
    }
  });
}

#[test]
fn management_gap_recovery_requires_platform_operator_and_is_idempotent() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    seed_role(&fx.store, org, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new().token();
    let store = TiKvUsageStore::new(fx.control_client.clone())
      .with_engine(EngineKind::Valkey, fx.data_client.clone());
    let hour = 1_798_761_600 / 3600;
    let clock = |hour: u64| try_set_wall_clock_us(hour * HOUR_MS * 1000).expect("clock");
    clock(hour - 1);
    let (_tx, rx) = channel_pair(8);
    let mut writer = rx.into_metered(
      store
        .register_writer(EngineKind::Valkey, 1, budget, &abort)
        .await
        .expect("register"),
    );
    let mut slice = UsageSlice::new(
      EngineKind::Valkey,
      1,
      OrgId::new(42),
      DatabaseId::new(9),
      RoleId::new(1),
    );
    slice.user_id = 7;
    slice.cpu_ns = 4_000;
    slice.window_start_ms = (hour - 1) * HOUR_MS;
    writer.ingest(slice);
    clock(hour);
    writer
      .flush_metered(&store, budget, &abort, |_| {})
      .await
      .expect("flush");

    // A takeover turns the completed writer state into an interrupted gap.
    clock(hour + 1);
    let (_new_tx, _new_rx) = channel_pair(8);
    let _replacement = store
      .register_writer(EngineKind::Valkey, 1, budget, &abort)
      .await
      .expect("takeover");
    let source_li = store
      .source_progress(EngineKind::Valkey, budget, &abort)
      .await
      .expect("source");
    let source = source_li
      .iter()
      .find(|source| source.node_id == 1)
      .expect("source");
    assert_eq!(source.progress, Progress::Gap(hour));
    let interrupted = source.interrupted.as_ref().expect("interrupted batch");
    let target = UsageTarget::Engine(EngineKind::Valkey);
    let mut rows = store
      .scan_range(
        target,
        &table_range(SYS_USAGE_ENGINE_HOURLY),
        budget,
        &abort,
      )
      .await
      .expect("engine rows");
    rows.extend(
      store
        .scan_range(target, &table_range(SYS_USAGE_CPU_HOURLY), budget, &abort)
        .await
        .expect("cpu rows"),
    );
    assert!(!rows.is_empty());
    let expected_chunks = i64::try_from(rows.len().div_ceil(16)).expect("chunks");
    let args_for = |operator: u64| -> Vec<Vec<u8>> {
      let mut cmd = vec![
        b"ANYDB.USAGE.GAP.RECOVER".to_vec(),
        b"valkey".to_vec(),
        b"1".to_vec(),
        interrupted.boot_epoch.to_string().into_bytes(),
        interrupted.seq.to_string().into_bytes(),
        hour.to_string().into_bytes(),
        operator.to_string().into_bytes(),
        rows.len().to_string().into_bytes(),
      ];
      for row in &rows {
        cmd.push(row.key.to_vec());
        cmd.push(row.value.to_vec());
      }
      cmd
    };
    // An organization administrator cannot call the platform recovery entry.
    let mut org_admin = login(&fx.server, 2, &format!("admin@{name}"), "pw1").await;
    let org_cmd = args_for(1);
    let org_refs: Vec<&[u8]> = org_cmd.iter().map(Vec::as_slice).collect();
    let (denied, _) = run_cmd(&fx.server, &mut org_admin, &org_refs).await;
    assert!(denied.starts_with(b"-NOPERM"), "{}", reply_text(&denied));

    let mut platform = login(&fx.server, 1, "default", "pw").await;
    let identity = platform.identity.as_ref().expect("platform identity");
    let expected_operator = OperatorIdentity::new(
      identity.org_id.get(),
      identity.org_name.as_str(),
      identity.role_id.get(),
      identity.role_name.as_str(),
      identity.user_id.map(UserId::get),
      identity.scope,
    )
    .authorize_platform(seed_org_id(DEFAULT_ORG).get(), DEFAULT_ORG)
    .expect("platform operator")
    .get();

    // A mismatched operator claim is rejected without touching the gap.
    let wrong = args_for(expected_operator + 1);
    let wrong_refs: Vec<&[u8]> = wrong.iter().map(Vec::as_slice).collect();
    let (wrong_reply, _) = run_cmd(&fx.server, &mut platform, &wrong_refs).await;
    assert!(
      wrong_reply.starts_with(b"-NOPERM"),
      "{}",
      reply_text(&wrong_reply)
    );
    let still = store
      .source_progress(EngineKind::Valkey, budget, &abort)
      .await
      .expect("source");
    assert_eq!(
      still
        .iter()
        .find(|source| source.node_id == 1)
        .expect("source")
        .progress,
      Progress::Gap(hour)
    );
    assert!(matches!(
      store
        .publishable_hour(EngineKind::Valkey, budget, &abort)
        .await,
      Err(anydb_usage::Error::InvalidUsage)
    ));

    let cpu_before = store
      .scan_range(target, &table_range(SYS_USAGE_CPU_HOURLY), budget, &abort)
      .await
      .expect("cpu rows")
      .len();
    let valid = args_for(expected_operator);
    let valid_refs: Vec<&[u8]> = valid.iter().map(Vec::as_slice).collect();
    let (reply, _) = run_cmd(&fx.server, &mut platform, &valid_refs).await;
    assert_eq!(
      reply,
      format!("*3\r\n:0\r\n:{expected_chunks}\r\n:0\r\n").into_bytes(),
      "{}",
      reply_text(&reply)
    );
    assert_eq!(
      store
        .publishable_hour(EngineKind::Valkey, budget, &abort)
        .await
        .expect("publish"),
      Some(hour)
    );
    let rows_after = store
      .scan_range(target, &table_range(SYS_USAGE_CPU_HOURLY), budget, &abort)
      .await
      .expect("cpu rows");
    assert_eq!(rows_after.len(), cpu_before);

    // Replaying the same evidence is idempotent and reports already confirmed.
    let (duplicate, _) = run_cmd(&fx.server, &mut platform, &valid_refs).await;
    assert_eq!(
      duplicate,
      format!("*3\r\n:0\r\n:{expected_chunks}\r\n:1\r\n").into_bytes(),
      "{}",
      reply_text(&duplicate)
    );
    let rows_duplicate = store
      .scan_range(target, &table_range(SYS_USAGE_CPU_HOURLY), budget, &abort)
      .await
      .expect("cpu rows");
    assert_eq!(rows_duplicate.len(), rows_after.len());
  });
}
