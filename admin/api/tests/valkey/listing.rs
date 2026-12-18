use anydb_admin::usage::GapStatus;

use super::*;

#[hio::test]
async fn usage_listing_versions_and_reconciles() {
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
  let share0 = Usage {
    as_of_ms: 1_797_000_000_000,
    cpu_us: 1_000,
    storage_byte: 4,
    storage_byte_day: 100,
    gap: GapStatus::Confirmed,
  };
  let share7 = Usage {
    cpu_us: 2_000,
    storage_byte: 8,
    storage_byte_day: 200,
    gap: GapStatus::Confirmed,
    ..share0
  };
  let total = Usage::from_shares(&[share0, share7]).unwrap();
  let pg_receipt = usage_receipt(42, "pg", 1, "shop");
  assert!(
    publish(
      &publisher,
      &dir,
      &pg_receipt,
      scope.month,
      &[(0, share0), (7, share7)]
    )
    .await
    .unwrap()
  );
  let vk_receipt = usage_receipt(42, "valkey", 1, "cache");
  assert!(
    publish(
      &publisher,
      &dir,
      &vk_receipt,
      scope.month,
      &[(0, share0), (7, share7)]
    )
    .await
    .unwrap()
  );
  let pending_receipt = usage_receipt(42, "pg", 2, "pending");
  assert!(
    pending(&publisher, &dir, &pending_receipt, scope.month)
      .await
      .unwrap()
  );
  let zero = Usage {
    as_of_ms: share0.as_of_ms,
    cpu_us: 0,
    storage_byte: 0,
    storage_byte_day: 0,
    gap: GapStatus::Confirmed,
  };
  let zero_receipt = usage_receipt(42, "pg", 3, "zero");
  assert!(
    publish(
      &publisher,
      &dir,
      &zero_receipt,
      scope.month,
      &[(0, zero), (7, zero)]
    )
    .await
    .unwrap()
  );
  let extra = BATCH * 2 + 3;
  for db in 10..10 + extra as u64 {
    let usage = Usage {
      cpu_us: db as u128,
      ..share0
    };
    let receipt = usage_receipt(42, "pg", db, "bulk");
    publish(&publisher, &dir, &receipt, scope.month, &[(7, usage)])
      .await
      .unwrap();
  }
  let listing = reader.listing(scope).await.unwrap();
  assert_eq!(listing.org, 42);
  assert_eq!(listing.version.org, 42);
  assert_eq!(listing.version.month, scope.month);
  assert_eq!(listing.version.source, ListingSource::Single(1));
  assert_eq!(listing.entries.len(), 4 + extra);
  for pair in listing.entries.windows(2) {
    assert!(pair[0].resource < pair[1].resource);
  }
  let pg = listing.entry("pg", 1).unwrap();
  assert_eq!(
    pg.version,
    Version::new(pg_receipt.source, 42, scope.month, share0.as_of_ms)
  );
  assert_eq!(pg.database.usage, Some(total));
  assert_eq!(pg.status(), Status::Confirmed);
  let vk = listing.entry("valkey", 1).unwrap();
  assert_eq!(vk.database.usage, Some(total));
  assert_ne!(pg.resource, vk.resource);
  let pending = listing.entry("pg", 2).unwrap();
  assert_eq!(pending.status(), Status::Pending);
  assert_eq!(pending.database.usage, None);
  assert_eq!(pending.version.as_of_ms, 0);
  let zero_entry = listing.entry("pg", 3).unwrap();
  assert_eq!(zero_entry.status(), Status::Confirmed);
  assert_eq!(zero_entry.database.usage, Some(zero));
  assert_eq!(zero_entry.version.source, zero_receipt.source);
  assert!(listing.entry("pg", 5).is_none());
  reader.verify_listing(&listing).await.unwrap();
  reader
    .verify_snapshot(scope, listing.version)
    .await
    .unwrap();
  let mut identities = listing
    .entries
    .iter()
    .map(|entry| entry.resource.clone())
    .collect::<Vec<_>>();
  identities.sort();
  identities.dedup();
  assert_eq!(identities.len(), listing.entries.len());

  let user_scope = Scope {
    user: Some(7),
    ..scope
  };
  let detail = reader.listing(user_scope).await.unwrap();
  let detail_pg = detail.entry("pg", 1).unwrap();
  assert_eq!(detail_pg.version, pg.version);
  let share = detail_pg.database.usage.unwrap();
  assert_eq!(share.cpu_us, share7.cpu_us);
  assert_eq!(share.as_of_ms, share0.as_of_ms);
  assert_ne!(share.cpu_us, total.cpu_us);
  assert_eq!(share.cpu_us + share0.cpu_us, total.cpu_us);
  let unknown = reader
    .listing(Scope {
      user: Some(0),
      ..scope
    })
    .await
    .unwrap();
  assert_eq!(
    unknown
      .entry("pg", 1)
      .unwrap()
      .database
      .usage
      .unwrap()
      .cpu_us,
    share0.cpu_us
  );
  assert!(
    reader
      .usage(scope.query("pg", 2))
      .await
      .unwrap()
      .unwrap()
      .usage
      .is_none()
  );
  assert_eq!(
    reader
      .usage(scope.query("pg", 3))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(zero)
  );

  let clean_scope = Scope {
    month: 202701,
    user: None,
  };
  let source_receipt = DbReceipt {
    source: 5,
    ..usage_receipt(42, "pg", 4, "alpha")
  };
  let unit = Usage {
    as_of_ms: 1_798_761_600_000,
    cpu_us: 5,
    storage_byte: 1,
    storage_byte_day: 2,
    gap: GapStatus::Confirmed,
  };
  assert!(
    publish(
      &publisher,
      &dir,
      &source_receipt,
      clean_scope.month,
      &[(0, unit), (7, unit)]
    )
    .await
    .unwrap()
  );
  let bound = reader.listing(clean_scope).await.unwrap();
  assert_eq!(bound.version.source, ListingSource::Single(5));
  let source_entry = bound.entry("pg", 4).unwrap();
  assert_eq!(source_entry.version.source, 5);
  source_entry.version.check(42, clean_scope.month).unwrap();
  assert!(matches!(
    source_entry.version.check(43, clean_scope.month),
    Err(Error::Conflict)
  ));
  assert!(matches!(
    source_entry.version.check(42, 202612),
    Err(Error::Conflict)
  ));
  let mut wrong = bound.version;
  wrong.source = ListingSource::Single(6);
  assert!(matches!(
    reader.verify_snapshot(clean_scope, wrong).await,
    Err(Error::Conflict)
  ));
}

#[hio::test]
async fn usage_listing_rejects_same_version_and_stale_reads() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"read-only").await;
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let platform = connect(server.conf(), "platform", b"local-only")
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
  let stamp = 1_797_000_000_000;
  let receipt = usage_receipt(42, "pg", 9, "shop");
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
  assert!(
    publish(
      &publisher,
      &dir,
      &receipt,
      scope.month,
      &[(0, share0), (7, share7)]
    )
    .await
    .unwrap()
  );
  let listing = reader.listing(scope).await.unwrap();
  let raw = platform
    .hget::<String>("usage:42:202612", "pg:9")
    .await
    .unwrap()
    .unwrap();
  let changed = raw.replace("\"shop\"", "\"renamed\"");
  assert_ne!(raw, changed);
  platform
    .hset("usage:42:202612", "pg:9", &changed)
    .await
    .unwrap();
  assert!(matches!(
    reader.verify_listing(&listing).await,
    Err(Error::Conflict)
  ));
  assert!(matches!(
    reader.verify_snapshot(scope, listing.version).await,
    Err(Error::Conflict)
  ));
  let fresh = reader.listing(scope).await.unwrap();
  assert_eq!(fresh.entry("pg", 9).unwrap().database.name, "renamed");
  assert_ne!(fresh.version, listing.version);

  let wrong_source = DbReceipt {
    source: 2,
    ..receipt.clone()
  };
  assert!(matches!(
    publish(
      &publisher,
      &dir,
      &wrong_source,
      scope.month,
      &[(0, share0), (7, share7)]
    )
    .await,
    Err(Error::Conflict)
  ));
  let next = Usage {
    as_of_ms: stamp + 1000,
    cpu_us: 150,
    storage_byte: 2,
    storage_byte_day: 11,
    gap: GapStatus::Confirmed,
  };
  let next7 = Usage {
    cpu_us: 300,
    storage_byte: 4,
    storage_byte_day: 22,
    gap: GapStatus::Confirmed,
    ..next
  };
  assert!(
    publish(
      &publisher,
      &dir,
      &receipt,
      scope.month,
      &[(0, next), (7, next7)]
    )
    .await
    .unwrap()
  );
  assert!(matches!(
    reader.verify_listing(&fresh).await,
    Err(Error::Snapshot)
  ));
  let newer = reader.listing(scope).await.unwrap();
  let newer_entry = newer.entry("pg", 9).unwrap();
  assert_eq!(newer_entry.version.as_of_ms, stamp + 1000);
  assert_eq!(newer_entry.database.usage.unwrap().cpu_us, 450);

  let user_scope = Scope {
    user: Some(7),
    ..scope
  };
  let user_raw = platform
    .hget::<String>("usage:42:202612:user:7", "pg:9")
    .await
    .unwrap()
    .unwrap();
  let user_changed = user_raw.replace("\"as_of_ms\":1797000001000", "\"as_of_ms\":1797000002000");
  assert_ne!(user_raw, user_changed);
  platform
    .hset("usage:42:202612:user:7", "pg:9", &user_changed)
    .await
    .unwrap();
  assert!(matches!(
    reader.listing(user_scope).await,
    Err(Error::Conflict)
  ));
}

#[hio::test]
async fn usage_listing_rejects_cross_org_and_rotation() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"only-42").await;
  bind_org(&server, &admin, ORG_B_LOGIN, 43, b"only-43").await;
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let reader42 = org_connect(server.conf(), ORG_LOGIN, 42, b"only-42")
    .await
    .unwrap();
  let reader43 = org_connect(server.conf(), ORG_B_LOGIN, 43, b"only-43")
    .await
    .unwrap();
  let dir = TestDirectory::default();
  let scope = Scope {
    month: 202612,
    user: None,
  };
  let usage = Usage {
    as_of_ms: 1_797_000_000_000,
    cpu_us: 7,
    storage_byte: 1,
    storage_byte_day: 2,
    gap: GapStatus::Confirmed,
  };
  let receipt42 = usage_receipt(42, "pg", 1, "a");
  publish(&publisher, &dir, &receipt42, scope.month, &[(7, usage)])
    .await
    .unwrap();
  let receipt43 = DbReceipt {
    source: 2,
    ..usage_receipt(43, "pg", 1, "b")
  };
  publish(&publisher, &dir, &receipt43, scope.month, &[(7, usage)])
    .await
    .unwrap();
  let first = reader42.listing(scope).await.unwrap();
  assert_eq!(first.entry("pg", 1).unwrap().database.name, "a");
  let other = reader43.listing(scope).await.unwrap();
  assert_eq!(other.entry("pg", 1).unwrap().database.name, "b");
  assert!(matches!(
    reader43.verify_snapshot(scope, first.version).await,
    Err(Error::Conflict)
  ));
  let mut wrong_month = first.version;
  wrong_month.month = 202613;
  assert!(matches!(
    reader42.verify_snapshot(scope, wrong_month).await,
    Err(Error::Conflict)
  ));
  admin
    .rotate_org_account(&OrgIdentity::new(42, ORG_LOGIN), b"rotated")
    .await
    .unwrap();
  assert!(reader42.listing(scope).await.is_err());
  assert!(reader42.usage(scope.query("pg", 1)).await.is_err());
  let rotated = org_connect(server.conf(), ORG_LOGIN, 42, b"rotated")
    .await
    .unwrap();
  let after = rotated.listing(scope).await.unwrap();
  assert_eq!(after.version, first.version);
}

#[hio::test]
async fn usage_listing_retires_and_handles_concurrent_publish() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"read-only").await;
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let platform = connect(server.conf(), "platform", b"local-only")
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
  let stamp = 1_797_000_000_000;
  let count = BATCH * 2 + 5;
  for db in 1..=count as u64 {
    let receipt = usage_receipt(42, "pg", db, &format!("db{db}"));
    publish(
      &publisher,
      &dir,
      &receipt,
      scope.month,
      &[(
        7,
        Usage {
          as_of_ms: stamp,
          cpu_us: u128::from(db),
          storage_byte: 0,
          storage_byte_day: 0,
          gap: GapStatus::Confirmed,
        },
      )],
    )
    .await
    .unwrap();
  }
  let first = reader.listing(scope).await.unwrap();
  assert_eq!(first.entries.len(), count);
  platform
    .exec::<i64>(Cmd::new("HDEL").arg("usage:42:202612").arg("pg:1"))
    .await
    .unwrap();
  assert!(matches!(
    reader.verify_listing(&first).await,
    Err(Error::Snapshot)
  ));
  let retired = reader.listing(scope).await.unwrap();
  assert_eq!(retired.entries.len(), count - 1);
  assert!(retired.entry("pg", 1).is_none());

  let writer = hio::spawn_local(async move {
    for step in 1..=8_u64 {
      let db = step % 8 + 2;
      let usage = Usage {
        as_of_ms: stamp + step * 1000,
        cpu_us: 1_000 + u128::from(step),
        storage_byte: 0,
        storage_byte_day: 0,
        gap: GapStatus::Confirmed,
      };
      let receipt = usage_receipt(42, "pg", db, &format!("renamed{step}"));
      publish(&publisher, &dir, &receipt, scope.month, &[(7, usage)])
        .await
        .unwrap();
    }
  });
  let concurrent = reader.listing(scope).await;
  writer.await.unwrap();
  let concurrent = concurrent.unwrap();
  assert_eq!(concurrent.entries.len(), count - 1);
  for pair in concurrent.entries.windows(2) {
    assert!(pair[0].resource < pair[1].resource);
  }
  for entry in &concurrent.entries {
    let usage = entry.database.usage.unwrap();
    assert_eq!(entry.version.as_of_ms, usage.as_of_ms);
  }
}

#[hio::test]
async fn usage_listing_allows_single_check_on_rollback() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"read-only").await;
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let platform = connect(server.conf(), "platform", b"local-only")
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
  let user_scope = Scope {
    user: Some(7),
    ..scope
  };
  let stamp = 1_797_000_000_000;
  let receipt = usage_receipt(42, "pg", 9, "shop");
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
  assert!(
    publish(
      &publisher,
      &dir,
      &receipt,
      scope.month,
      &[(0, share0), (7, share7)]
    )
    .await
    .unwrap()
  );
  let before_total = reader.usage(scope.query("pg", 9)).await.unwrap().unwrap();
  assert_eq!(
    reader
      .confirmed_user(user_scope.query("pg", 9))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(share7)
  );
  let listing = reader.listing(scope).await.unwrap();
  assert!(listing.entry("pg", 9).is_some());
  let next = Usage {
    as_of_ms: stamp + 1000,
    cpu_us: 400,
    storage_byte: 4,
    storage_byte_day: 22,
    gap: GapStatus::Confirmed,
  };
  put_detail(&platform, "usage:42:202612:user:7", "pg:9", &next)
    .await
    .unwrap();
  assert!(matches!(
    reader.listing(user_scope).await,
    Err(Error::Conflict)
  ));
  assert!(matches!(
    reader.confirmed_user(user_scope.query("pg", 9)).await,
    Err(Error::Conflict)
  ));
  assert_eq!(
    reader.usage(scope.query("pg", 9)).await.unwrap(),
    Some(before_total)
  );
  assert!(matches!(
    reader.usage(user_scope.query("pg", 9)).await,
    Err(Error::Conflict)
  ));
  let s0 = Usage {
    as_of_ms: stamp + 2000,
    cpu_us: 100,
    storage_byte: 2,
    storage_byte_day: 10,
    gap: GapStatus::Confirmed,
  };
  let s7 = Usage {
    cpu_us: 500,
    storage_byte: 4,
    storage_byte_day: 30,
    gap: GapStatus::Confirmed,
    ..s0
  };
  assert!(
    publish(&publisher, &dir, &receipt, scope.month, &[(0, s0), (7, s7)])
      .await
      .unwrap()
  );
  let fixed = reader.listing(user_scope).await.unwrap();
  assert_eq!(
    fixed
      .entry("pg", 9)
      .unwrap()
      .database
      .usage
      .unwrap()
      .as_of_ms,
    stamp + 2000
  );
  assert_eq!(
    reader
      .confirmed_user(user_scope.query("pg", 9))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(s7)
  );
  assert_eq!(
    reader
      .usage(scope.query("pg", 9))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(Usage::from_shares(&[s0, s7]).unwrap())
  );
}
