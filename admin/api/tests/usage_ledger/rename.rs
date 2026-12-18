use anydb_admin::usage::GapStatus;

use super::*;

#[hio::test]
async fn rename_updates_only_manifest_for_small_and_large_user_sets() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"platform")
    .await
    .unwrap();
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let reader = Reader::connect(server.conf(), OrgIdentity::new(42, ORG_LOGIN), b"org-pass")
    .await
    .unwrap();
  let directory = Directory::default();
  let month = 202612;
  let stamp = 1_797_000_000_000;
  let small = receipt(42, "pg", 1, "shop");
  let small_share = Usage {
    as_of_ms: stamp,
    cpu_us: 10,
    storage_byte: 2,
    storage_byte_day: 3,
    gap: GapStatus::Confirmed,
  };
  assert!(
    publish(&publisher, &directory, &small, month, &[(7, small_share)])
      .await
      .unwrap()
  );
  let large = receipt(42, "pg", 2, "bulk");
  let large_share_li: Vec<_> = (0..1000_u64)
    .map(|user| {
      (
        user,
        Usage {
          as_of_ms: stamp,
          cpu_us: u128::from(user) + 1,
          storage_byte: user,
          storage_byte_day: u128::from(user),
          gap: GapStatus::Confirmed,
        },
      )
    })
    .collect();
  assert!(
    publish(&publisher, &directory, &large, month, &large_share_li)
      .await
      .unwrap()
  );
  let large_total = Usage::from_shares(large_share_li.iter().map(|(_, usage)| usage)).unwrap();
  let users: Vec<u64> = [7].into_iter().chain(0..1000).collect();

  // Pure rename updates only one manifest row and writes no user detail.
  for (renamed, share_li) in [
    (receipt(42, "pg", 1, "market"), vec![(7, small_share)]),
    (receipt(42, "pg", 2, "warehouse"), large_share_li.clone()),
  ] {
    let before = all_dump(&admin, month, &users).await;
    assert!(
      publish(&publisher, &directory, &renamed, month, &share_li)
        .await
        .unwrap()
    );
    let after = all_dump(&admin, month, &users).await;
    let changed: Vec<_> = before
      .iter()
      .filter(|(key, rows)| after.get(*key) != Some(*rows))
      .map(|(key, _)| key.clone())
      .collect();
    assert_eq!(changed, [format!("usage:42:{month}")]);
    // Repeating the same rename performs no write at all.
    assert!(
      !publish(&publisher, &directory, &renamed, month, &share_li)
        .await
        .unwrap()
    );
    assert_eq!(after, all_dump(&admin, month, &users).await);
    let row = reader.usage(Scope { month, user: None }.query("pg", renamed.db));
    let row = row.await.unwrap().unwrap();
    assert_eq!(row.name, renamed.name);
    let want_total = Usage::from_shares(share_li.iter().map(|(_, usage)| usage)).unwrap();
    assert_eq!(row.usage.unwrap().cpu_us, want_total.cpu_us);
  }
  let row = reader.listing(Scope { month, user: None }).await.unwrap();
  let listed = row.entry("pg", 2).unwrap();
  assert_eq!(listed.database.name, "warehouse");
  assert_eq!(listed.database.usage, Some(large_total));

  // A later batch that changes one user writes only that detail and manifest.
  let next_stamp = stamp + 1_000;
  let mut next_share_li = large_share_li.clone();
  for (user, usage) in &mut next_share_li {
    usage.as_of_ms = next_stamp;
    if *user == 500 {
      usage.cpu_us += 1;
    }
  }
  let before_change = all_dump(&admin, month, &users).await;
  assert!(
    publish(&publisher, &directory, &large, month, &next_share_li)
      .await
      .unwrap()
  );
  let after_change = all_dump(&admin, month, &users).await;
  let changed: Vec<_> = before_change
    .keys()
    .filter(|key| after_change.get(*key) != before_change.get(*key))
    .cloned()
    .collect();
  let mut want = vec![
    format!("usage:42:{month}"),
    format!("usage:42:{month}:user:500"),
  ];
  want.sort();
  assert_eq!(changed, want);
  let next_total = Usage::from_shares(next_share_li.iter().map(|(_, usage)| usage)).unwrap();
  let listing = reader
    .listing(Scope {
      month,
      user: Some(500),
    })
    .await
    .unwrap();
  assert_eq!(
    listing
      .entry("pg", 2)
      .unwrap()
      .database
      .usage
      .unwrap()
      .cpu_us,
    next_total.cpu_us - large_total.cpu_us + 501
  );
  assert_eq!(
    reader
      .usage(Scope { month, user: None }.query("pg", 2))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(next_total)
  );
}

#[hio::test]
async fn rename_reads_agree_and_commit_failures_preserve_names() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"platform")
    .await
    .unwrap();
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let publisher_ro = connect(server.conf(), "publisher_ro", b"publisher_ro")
    .await
    .unwrap();
  let reader = Reader::connect(server.conf(), OrgIdentity::new(42, ORG_LOGIN), b"org-pass")
    .await
    .unwrap();
  let directory = Directory::default();
  let month = 202612;
  let stamp = 1_797_000_000_000;
  let shop = receipt(42, "pg", 9, "shop");
  let share0 = Usage {
    as_of_ms: stamp,
    cpu_us: 100,
    storage_byte: 2,
    storage_byte_day: 10,
    gap: GapStatus::Confirmed,
  };
  let share7 = Usage {
    cpu_us: 200,
    storage_byte: 4,
    storage_byte_day: 20,
    gap: GapStatus::Confirmed,
    ..share0
  };
  let share_li = [(0, share0), (7, share7)];
  assert!(
    publish(&publisher, &directory, &shop, month, &share_li)
      .await
      .unwrap()
  );
  let scope = Scope { month, user: None };
  let user_scope = Scope {
    month,
    user: Some(7),
  };
  let before = reader.listing(scope).await.unwrap();
  let market = receipt(42, "pg", 9, "market");
  assert!(
    publish(&publisher, &directory, &market, month, &share_li)
      .await
      .unwrap()
  );
  let total = reader.usage(scope.query("pg", 9)).await.unwrap().unwrap();
  let user = reader
    .usage(user_scope.query("pg", 9))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(
    (total.name.as_str(), user.name.as_str()),
    ("market", "market")
  );
  assert_eq!(
    reader.usage_li([scope.query("pg", 9)]).await.unwrap()[0]
      .as_ref()
      .unwrap()
      .name,
    "market"
  );
  assert_eq!(
    reader.database_li(scope, &[("pg", 9)]).await.unwrap()[0]
      .as_ref()
      .unwrap()
      .name,
    "market"
  );
  let page = reader.usage_page(scope, 0).await.unwrap();
  assert_eq!(page.1[0].1.name, "market");
  let user_page = reader.usage_page(user_scope, 0).await.unwrap();
  assert_eq!(user_page.1[0].1.name, "market");
  let after = reader.listing(scope).await.unwrap();
  assert_eq!(after.entry("pg", 9).unwrap().database.name, "market");
  assert_ne!(
    after.entry("pg", 9).unwrap().version,
    before.entry("pg", 9).unwrap().version
  );
  reader.verify_listing(&after).await.unwrap();
  let user_listing = reader.listing(user_scope).await.unwrap();
  assert_eq!(user_listing.entry("pg", 9).unwrap().database.name, "market");

  // Same manifest version with different counters still conflicts.
  let bad = Usage {
    cpu_us: 101,
    ..share0
  };
  assert!(matches!(
    publish(
      &publisher,
      &directory,
      &market,
      month,
      &[(0, bad), (7, share7)]
    )
    .await,
    Err(Error::Conflict)
  ));

  // Reject the old detail shape carrying a duplicate display name.
  let old_detail = admin
    .hget::<String>(&format!("usage:42:{month}:user:7"), "pg:9")
    .await
    .unwrap()
    .unwrap();
  assert!(!old_detail.contains("\"name\""));
  admin
    .hset(
      &format!("usage:42:{month}:user:7"),
      "pg:9",
      r#"{"name":"market","usage":{"as_of_ms":1797000000000,"cpu_us":200,"storage_byte":4,"storage_byte_day":20}}"#,
    )
    .await
    .unwrap();
  assert!(reader.usage(user_scope.query("pg", 9)).await.is_err());
  assert!(reader.listing(user_scope).await.is_err());
  // Restore a valid detail row for the remaining checks.
  admin
    .hset(&format!("usage:42:{month}:user:7"), "pg:9", &old_detail)
    .await
    .unwrap();

  // A failed manifest commit leaves the committed name visible.
  let failed = receipt(42, "pg", 9, "failed");
  directory.put(&failed);
  let manifest_before = admin
    .hget::<String>(&format!("usage:42:{month}"), "pg:9")
    .await
    .unwrap()
    .unwrap();
  assert!(
    try_publish(&publisher_ro, &directory, &failed, month, &share_li)
      .await
      .is_err()
  );
  assert_eq!(
    reader
      .usage(scope.query("pg", 9))
      .await
      .unwrap()
      .unwrap()
      .name,
    "market"
  );
  assert_eq!(
    admin
      .hget::<String>(&format!("usage:42:{month}"), "pg:9")
      .await
      .unwrap()
      .unwrap(),
    manifest_before
  );

  // A committed rename is not reverted by replaying the previous receipt.
  let committed = receipt(42, "pg", 9, "committed");
  assert!(
    publish(&publisher, &directory, &committed, month, &share_li)
      .await
      .unwrap()
  );
  // Replaying the previous ticket resolves the current directory name.
  assert!(
    !try_publish(&publisher, &directory, &market, month, &share_li)
      .await
      .unwrap()
  );
  let committed_manifest = admin
    .hget::<String>(&format!("usage:42:{month}"), "pg:9")
    .await
    .unwrap()
    .unwrap();
  // Replaying an older usage event at an older watermark is a no-op.
  let older = Usage {
    as_of_ms: stamp - 1_000,
    gap: GapStatus::Confirmed,
    ..share0
  };
  assert!(
    !try_publish(
      &publisher,
      &directory,
      &committed,
      month,
      &[(0, older), (7, older)]
    )
    .await
    .unwrap()
  );
  assert_eq!(
    admin
      .hget::<String>(&format!("usage:42:{month}"), "pg:9")
      .await
      .unwrap()
      .unwrap(),
    committed_manifest
  );
  assert_eq!(
    reader
      .usage(scope.query("pg", 9))
      .await
      .unwrap()
      .unwrap()
      .name,
    "committed"
  );
}

#[hio::test]
async fn rename_keeps_rebuilds_other_org_and_closed_month_history() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"platform")
    .await
    .unwrap();
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let reader = Reader::connect(server.conf(), OrgIdentity::new(42, ORG_LOGIN), b"org-pass")
    .await
    .unwrap();
  let directory = Directory::default();
  let nov = 202611;
  let dec = 202612;
  let nov_stamp = 1_793_500_000_000;
  let dec_stamp = 1_797_000_000_000;
  let usage_nov = Usage {
    as_of_ms: nov_stamp,
    cpu_us: 50,
    storage_byte: 1,
    storage_byte_day: 2,
    gap: GapStatus::Confirmed,
  };
  let usage_dec = Usage {
    as_of_ms: dec_stamp,
    cpu_us: 60,
    storage_byte: 1,
    storage_byte_day: 2,
    gap: GapStatus::Confirmed,
  };
  let shop = receipt(42, "pg", 10, "shop");
  assert!(
    publish(&publisher, &directory, &shop, nov, &[(7, usage_nov)])
      .await
      .unwrap()
  );
  assert!(
    publish(&publisher, &directory, &shop, dec, &[(7, usage_dec)])
      .await
      .unwrap()
  );
  let nov_before = admin
    .hget::<String>(&format!("usage:42:{nov}"), "pg:10")
    .await
    .unwrap();
  let other_org = DbReceipt {
    source: 2,
    ..receipt(43, "pg", 10, "shop")
  };
  assert!(
    publish(&publisher, &directory, &other_org, dec, &[(7, usage_dec)])
      .await
      .unwrap()
  );
  let other_before = admin
    .hget::<String>(&format!("usage:43:{dec}"), "pg:10")
    .await
    .unwrap();

  let renamed = receipt(42, "pg", 10, "market");
  assert!(
    publish(&publisher, &directory, &renamed, dec, &[(7, usage_dec)])
      .await
      .unwrap()
  );
  assert_eq!(
    admin
      .hget::<String>(&format!("usage:42:{nov}"), "pg:10")
      .await
      .unwrap(),
    nov_before
  );
  assert_eq!(
    admin
      .hget::<String>(&format!("usage:43:{dec}"), "pg:10")
      .await
      .unwrap(),
    other_before
  );
  let closed = reader
    .usage(
      Scope {
        month: nov,
        user: None,
      }
      .query("pg", 10),
    )
    .await
    .unwrap()
    .unwrap();
  assert_eq!(
    (closed.name.as_str(), closed.usage),
    ("shop", Some(usage_nov))
  );

  // Same-name rebuild with a new database id stays a separate manifest.
  let rebuilt = DbReceipt {
    ticket: 111,
    ..receipt(42, "pg", 11, "shop")
  };
  assert!(
    publish(&publisher, &directory, &rebuilt, dec, &[(7, usage_dec)])
      .await
      .unwrap()
  );
  let listing = reader
    .listing(Scope {
      month: dec,
      user: None,
    })
    .await
    .unwrap();
  assert_eq!(listing.entry("pg", 10).unwrap().database.name, "market");
  assert_eq!(listing.entry("pg", 11).unwrap().database.name, "shop");
  assert_eq!(listing.entries.len(), 2);

  // A month stamped at its closing boundary keeps the closing name.
  let closing = 1_798_761_600_000;
  let closing_usage = Usage {
    as_of_ms: closing,
    gap: GapStatus::Confirmed,
    ..usage_dec
  };
  assert!(
    publish(&publisher, &directory, &renamed, dec, &[(7, closing_usage)])
      .await
      .unwrap()
  );
  let after_close = receipt(42, "pg", 10, "afterclose");
  assert!(
    !publish(
      &publisher,
      &directory,
      &after_close,
      dec,
      &[(7, closing_usage)]
    )
    .await
    .unwrap()
  );
  assert_eq!(
    reader
      .usage(
        Scope {
          month: dec,
          user: None,
        }
        .query("pg", 10)
      )
      .await
      .unwrap()
      .unwrap()
      .name,
    "market"
  );
}

#[hio::test]
async fn listing_retries_across_concurrent_rename_versions() {
  let server = Server::start().await;
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let reader = Reader::connect(server.conf(), OrgIdentity::new(42, ORG_LOGIN), b"org-pass")
    .await
    .unwrap();
  let directory = Directory::default();
  let month = 202612;
  let stamp = 1_797_000_000_000;
  let count = BATCH * 2 + 5;
  for db in 1..=count as u64 {
    let usage = Usage {
      as_of_ms: stamp,
      cpu_us: u128::from(db),
      storage_byte: 0,
      storage_byte_day: 0,
      gap: GapStatus::Confirmed,
    };
    let receipt = receipt(42, "pg", db, &format!("db{db}"));
    publish(&publisher, &directory, &receipt, month, &[(7, usage)])
      .await
      .unwrap();
  }
  let dir = Directory::default();
  for db in 1..=count as u64 {
    dir.put(&receipt(42, "pg", db, &format!("db{db}")));
  }
  let writer = hio::spawn_local(async move {
    for step in 1..=8_u64 {
      let db = step % 8 + 2;
      let receipt = receipt(42, "pg", db, &format!("renamed{step}"));
      dir.put(&receipt);
      let usage = Usage {
        as_of_ms: stamp,
        cpu_us: u128::from(db),
        storage_byte: 0,
        storage_byte_day: 0,
        gap: GapStatus::Confirmed,
      };
      let db_verified = VerifiedDb::resolve(&dir, &receipt).await.unwrap();
      publisher
        .publish_database(&db_verified, month, &[(7, usage)])
        .await
        .unwrap();
    }
  });
  let concurrent = reader.listing(Scope { month, user: None }).await.unwrap();
  writer.await.unwrap();
  assert_eq!(concurrent.entries.len(), count);
  for entry in &concurrent.entries {
    assert_eq!(
      entry.database.usage.unwrap().cpu_us,
      u128::from(entry.resource.db)
    );
  }
  for pair in concurrent.entries.windows(2) {
    assert!(pair[0].resource < pair[1].resource);
  }
}
