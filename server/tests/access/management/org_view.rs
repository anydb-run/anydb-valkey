use anydb_valkey_proto::RespFrame;

use super::*;
use crate::support::peer::decode_one;

type ScanRow = (String, String);
type ScanPage = (String, Vec<ScanRow>);

fn parse_scan_page(reply: &[u8]) -> ScanPage {
  let RespFrame::Array(Some(items)) = decode_one(reply) else {
    panic!("scan reply is not an array: {}", reply_text(reply));
  };
  assert_eq!(items.len(), 2, "{}", reply_text(reply));
  let cursor = match &items[0] {
    RespFrame::Bulk(Some(raw)) => String::from_utf8(raw.to_vec()).expect("cursor text"),
    _ => panic!("scan cursor is not a bulk string: {}", reply_text(reply)),
  };
  let RespFrame::Array(Some(flat)) = &items[1] else {
    panic!("scan rows are not an array: {}", reply_text(reply));
  };
  let (pairs, rest) = flat.as_chunks::<2>();
  assert!(rest.is_empty(), "{}", reply_text(reply));
  let mut rows = Vec::with_capacity(pairs.len());
  for pair in pairs {
    let field = match &pair[0] {
      RespFrame::Bulk(Some(raw)) => String::from_utf8(raw.to_vec()).expect("field text"),
      _ => panic!("scan field is not a bulk string: {}", reply_text(reply)),
    };
    let value = match &pair[1] {
      RespFrame::Bulk(Some(raw)) => String::from_utf8(raw.to_vec()).expect("value text"),
      _ => panic!("scan value is not a bulk string: {}", reply_text(reply)),
    };
    rows.push((field, value));
  }
  (cursor, rows)
}

#[test]
fn management_org_enumerates_users_and_dbs_with_bounded_cursors() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let budget = TimeoutBudget::empty();
    let (org1, name1) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    let (org2, name2) = seed_org(&fx.store, fx.keyspace, 2, 42).await;
    let (org3, name3) = seed_org(&fx.store, fx.keyspace, 3, 42).await;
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
        source: 1,
        binding: 42,
        namespace: 0,
        ticket: 2,
      },
      "cache",
    )
    .await;
    let c = create_named_db(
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
    seed_role(&fx.store, org1, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    let (_, alice) = seed_role(
      &fx.store,
      org1,
      "alice",
      "pw2",
      RoleScope::DatabaseScoped,
      None,
    )
    .await;
    let alice = alice.expect("alice user");
    seed_role(
      &fx.store,
      org1,
      "bob",
      "pw3",
      RoleScope::DatabaseScoped,
      None,
    )
    .await;
    seed_role(&fx.store, org2, "admin", "pw4", RoleScope::OrgAdmin, None).await;
    seed_role(
      &fx.store,
      org2,
      "mallory",
      "pw5",
      RoleScope::DatabaseScoped,
      None,
    )
    .await;
    let role = OrgRole {
      org_id: org3,
      role_id: RoleId::new(100),
      user_id: None,
      engine: EngineKind::Valkey,
      pg_oid: 10,
      name: "admin".to_owned().into(),
      credential: AuthCredential::ValkeySha256(anydb_valkey_server::sha256(b"pw6")),
      scope: RoleScope::OrgAdmin,
      allowed_db_id: None,
      can_login: true,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    fx.store
      .create_role(&role, budget)
      .await
      .expect("empty org admin role");

    let mut want_org1_users: Vec<u64> = fx
      .store
      .list_user_li(org1, budget)
      .await
      .expect("org1 users")
      .into_iter()
      .map(|user| user.user_id.get())
      .collect();
    want_org1_users.sort_unstable();
    let mut want_org2_users: Vec<u64> = fx
      .store
      .list_user_li(org2, budget)
      .await
      .expect("org2 users")
      .into_iter()
      .map(|user| user.user_id.get())
      .collect();
    want_org2_users.sort_unstable();

    let mut s1 = login(&fx.server, 1, &format!("admin@{name1}"), "pw1").await;
    let mut s2 = login(&fx.server, 2, &format!("admin@{name2}"), "pw4").await;
    let mut s3 = login(&fx.server, 3, &format!("admin@{name3}"), "pw6").await;
    let mut platform = login(&fx.server, 4, "default", "pw").await;

    let mut seen_users: Vec<(u64, String)> = Vec::new();
    let mut cursor = String::from("0");
    let mut first_user_cursor = None;
    loop {
      let reply = run_ok(
        &fx.server,
        &mut s1,
        &["HSCAN", "user", &cursor, "COUNT", "1"],
      )
      .await;
      let (next, rows) = parse_scan_page(&reply);
      for (field, value) in rows {
        let user = field.parse::<u64>().expect("numeric user field");
        assert!(
          seen_users.iter().all(|(seen, _)| *seen != user),
          "duplicate user row {user}"
        );
        seen_users.push((user, value));
      }
      assert!(
        seen_users.len() <= want_org1_users.len(),
        "org1 must enumerate only its users"
      );
      if next == "0" {
        break;
      }
      first_user_cursor.get_or_insert_with(|| next.clone());
      cursor = next;
    }
    assert_eq!(seen_users.len(), want_org1_users.len());
    for pair in seen_users.windows(2) {
      assert!(pair[0].0 < pair[1].0, "user fields must be ascending");
    }
    let seen_ids: Vec<u64> = seen_users.iter().map(|(user, _)| *user).collect();
    assert_eq!(seen_ids, want_org1_users);
    for name in ["admin", "alice", "bob"] {
      assert!(
        seen_users
          .iter()
          .any(|(_, row)| row.contains(&format!("\"name\":\"{name}\""))),
        "missing user {name}"
      );
    }
    assert!(seen_users.iter().any(|(user, _)| *user == alice.get()));
    assert!(seen_users.iter().all(|(_, row)| !row.contains("mallory")));
    assert!(
      seen_users
        .iter()
        .all(|(user, _)| !want_org2_users.contains(user))
    );
    let cursor = first_user_cursor.expect("non-empty first user page");
    let tampered = format!("{cursor}x");
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HSCAN", "user", &tampered, "COUNT", "1"]
      )
      .await
      .starts_with(b"-ERR")
    );
    assert!(
      run_ok(&fx.server, &mut s1, &["HSCAN", "db", &cursor, "COUNT", "1"])
        .await
        .starts_with(b"-ERR")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s2,
        &["HSCAN", "user", &cursor, "COUNT", "1"]
      )
      .await
      .starts_with(b"-ERR")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSCAN", "user", &cursor, "COUNT", "1"]
      )
      .await
      .starts_with(b"-ERR")
    );

    let mut seen_dbs: Vec<(u64, String)> = Vec::new();
    let mut db_cursor = String::from("0");
    let mut first_db_cursor = None;
    loop {
      let reply = run_ok(
        &fx.server,
        &mut s1,
        &["HSCAN", "db", &db_cursor, "COUNT", "1"],
      )
      .await;
      let (next, rows) = parse_scan_page(&reply);
      for (field, value) in rows {
        let db = field.parse::<u64>().expect("numeric db field");
        assert!(
          seen_dbs.iter().all(|(seen, _)| *seen != db),
          "duplicate database row {db}"
        );
        seen_dbs.push((db, value));
      }
      assert!(
        seen_dbs.len() <= 2,
        "org1 must enumerate only its databases"
      );
      if next == "0" {
        break;
      }
      first_db_cursor.get_or_insert_with(|| next.clone());
      db_cursor = next;
    }
    assert_eq!(seen_dbs.len(), 2);
    for pair in seen_dbs.windows(2) {
      assert!(pair[0].0 < pair[1].0, "database fields must be ascending");
    }
    let mut db_ids: Vec<u64> = seen_dbs.iter().map(|(id, _)| *id).collect();
    db_ids.sort_unstable();
    let mut want_ids = [a.resource.db_id.get(), b.resource.db_id.get()];
    want_ids.sort_unstable();
    assert_eq!(db_ids, want_ids);
    assert!(
      seen_dbs
        .iter()
        .any(|(_, row)| row.contains("\"name\":\"orders\""))
    );
    assert!(
      seen_dbs
        .iter()
        .any(|(_, row)| row.contains("\"name\":\"cache\""))
    );
    assert!(
      seen_dbs
        .iter()
        .all(|(_, row)| row.contains("\"status\":\"published\""))
    );
    let db_cursor = first_db_cursor.expect("non-empty first database page");
    let tampered = format!("{db_cursor}x");
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HSCAN", "db", &tampered, "COUNT", "1"]
      )
      .await
      .starts_with(b"-ERR")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s1,
        &["HSCAN", "user", &db_cursor, "COUNT", "1"]
      )
      .await
      .starts_with(b"-ERR")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut s2,
        &["HSCAN", "db", &db_cursor, "COUNT", "1"]
      )
      .await
      .starts_with(b"-ERR")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSCAN", "db", &db_cursor, "COUNT", "1"]
      )
      .await
      .starts_with(b"-ERR")
    );

    let org2_users = parse_scan_page(&run_ok(&fx.server, &mut s2, &["HSCAN", "user", "0"]).await);
    let mut org2_ids: Vec<u64> = org2_users
      .1
      .iter()
      .map(|(field, _)| field.parse::<u64>().expect("numeric org2 user field"))
      .collect();
    org2_ids.sort_unstable();
    assert_eq!(org2_ids, want_org2_users);
    for name in ["admin", "mallory"] {
      assert!(
        org2_users
          .1
          .iter()
          .any(|(_, row)| row.contains(&format!("\"name\":\"{name}\""))),
        "missing org2 user {name}"
      );
    }
    assert!(org2_users.1.iter().all(|(_, row)| !row.contains("alice")));
    assert!(org2_ids.iter().all(|user| !want_org1_users.contains(user)));
    let org2_dbs = parse_scan_page(&run_ok(&fx.server, &mut s2, &["HSCAN", "db", "0"]).await);
    assert_eq!(org2_dbs.1.len(), 1);
    assert_eq!(org2_dbs.1[0].0, c.resource.db_id.get().to_string());

    let empty_users = parse_scan_page(&run_ok(&fx.server, &mut s3, &["HSCAN", "user", "0"]).await);
    assert_eq!(empty_users.0, "0");
    assert!(empty_users.1.is_empty());
    let empty_dbs = parse_scan_page(&run_ok(&fx.server, &mut s3, &["HSCAN", "db", "0"]).await);
    assert_eq!(empty_dbs.0, "0");
    assert!(empty_dbs.1.is_empty());

    let platform_users =
      parse_scan_page(&run_ok(&fx.server, &mut platform, &["HSCAN", "user", "0"]).await);
    assert!(
      platform_users.1.iter().all(
        |(field, row)| field.parse::<u64>().ok() != Some(alice.get())
          && !row.contains("\"name\":\"alice\"")
      )
    );
    let platform_dbs =
      parse_scan_page(&run_ok(&fx.server, &mut platform, &["HSCAN", "db", "0"]).await);
    assert!(platform_dbs.1.iter().all(|(field, _)| {
      let id = field.parse::<u64>().ok();
      id != Some(a.resource.db_id.get()) && id != Some(b.resource.db_id.get())
    }));

    fx.store
      .set_org_suspended(1, 42, true, budget)
      .await
      .expect("suspend org1");
    assert!(
      run_ok(&fx.server, &mut s1, &["HSCAN", "user", "0"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(&fx.server, &mut s1, &["HSCAN", "db", "0"])
        .await
        .starts_with(b"-NOPERM")
    );
  });
}

#[test]
fn management_lookup_uses_reverse_index_and_propagates_directory_errors() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let budget = TimeoutBudget::empty();
    let (org1, name1) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    let (org2, _name2) = seed_org(&fx.store, fx.keyspace, 2, 42).await;
    seed_role(&fx.store, org1, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    seed_role(&fx.store, org2, "admin", "pw2", RoleScope::OrgAdmin, None).await;
    let mut s1 = login(&fx.server, 2, &format!("admin@{name1}"), "pw1").await;
    let mut platform = login(&fx.server, 1, "default", "pw").await;

    let admin2 = fx
      .store
      .get_user_by_name(org2, "admin", budget)
      .await
      .unwrap()
      .expect("org2 admin");
    let db_b = fx
      .store
      .create_db(
        DbRequest {
          source: 2,
          namespace: 0,
          binding: 42,
          ticket: 11,
        },
        &ValkeyProvision::new(
          fx.data_client.clone(),
          KeyspaceId::new(fx.keyspace).unwrap(),
        ),
        "metrics",
        HASH.as_bytes(),
        budget,
      )
      .await
      .unwrap();
    let (alice, _) = fx
      .store
      .create_user(org1, "alice", None, budget)
      .await
      .unwrap();
    let db_a = fx
      .store
      .create_db(
        DbRequest {
          source: 1,
          namespace: 0,
          binding: 42,
          ticket: 12,
        },
        &ValkeyProvision::new(
          fx.data_client.clone(),
          KeyspaceId::new(fx.keyspace).unwrap(),
        ),
        "orders",
        HASH.as_bytes(),
        budget,
      )
      .await
      .unwrap();
    fx.store
      .grant_db(org1, db_a.resource.db_id, alice.user_id, budget)
      .await
      .unwrap();

    // Platform resolves cross-org db/user point lookups & grant scans via O(1) reverse index.
    let db_b_id = db_b.resource.db_id.get().to_string();
    let db_b_row = reply_text(&run_ok(&fx.server, &mut platform, &["HGET", "db", &db_b_id]).await);
    assert!(db_b_row.contains("\"name\":\"metrics\""), "{db_b_row}");
    let uid2 = admin2.user_id.get().to_string();
    let user_row = reply_text(&run_ok(&fx.server, &mut platform, &["HGET", "user", &uid2]).await);
    assert!(user_row.contains("\"name\":\"admin\""), "{user_row}");
    let (_, db_users) = parse_scan_page(
      &run_ok(
        &fx.server,
        &mut platform,
        &["HSCAN", &format!("db:{db_b_id}:user"), "0"],
      )
      .await,
    );
    assert_eq!(db_users.len(), 1);
    let (_, alice_dbs) = parse_scan_page(
      &run_ok(
        &fx.server,
        &mut platform,
        &["HSCAN", &format!("user:{}:db", alice.user_id.get()), "0"],
      )
      .await,
    );
    assert_eq!(alice_dbs.len(), 1);

    // Deleting the resource row directly leaves a stale grant; HSCAN must omit it
    // instead of fabricating a stub `"status":"retired"` entry.
    let phys_res = fx
      .control_client
      .keyspace()
      .pack_key(&anydb_org::db_resource_key(org1, db_a.resource.db_id));
    let ts = fx.control.tso_one();
    fx.control.commit_write(vec![(phys_res, None)], ts, ts, 0);
    let (_, after_missing) = parse_scan_page(
      &run_ok(
        &fx.server,
        &mut s1,
        &["HSCAN", &format!("user:{}:db", alice.user_id.get()), "0"],
      )
      .await,
    );
    assert!(after_missing.is_empty(), "{after_missing:?}");

    // Directory corruption fails loudly on HGET/HSCAN instead of returning empty/stub.
    let corrupt_res = fx
      .control_client
      .keyspace()
      .pack_key(&anydb_org::db_resource_key(org2, db_b.resource.db_id));
    let ts = fx.control.tso_one();
    fx.control
      .commit_write(vec![(corrupt_res, Some(vec![1, 2]))], ts, ts, 0);
    let err_hget = run_ok(&fx.server, &mut platform, &["HGET", "db", &db_b_id]).await;
    assert!(err_hget.starts_with(b"-ERR"), "{}", reply_text(&err_hget));
    let corrupt_user = fx
      .control_client
      .keyspace()
      .pack_key(&anydb_org::user_key(org2, admin2.user_id));
    let ts = fx.control.tso_one();
    fx.control
      .commit_write(vec![(corrupt_user, Some(vec![1, 2]))], ts, ts, 0);
    let err_scan = run_ok(
      &fx.server,
      &mut platform,
      &["HSCAN", &format!("user:{uid2}:db"), "0"],
    )
    .await;
    assert!(err_scan.starts_with(b"-ERR"), "{}", reply_text(&err_scan));
  });
}
