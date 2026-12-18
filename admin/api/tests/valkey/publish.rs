use anydb_admin::usage::GapStatus;

use super::*;

#[test]
fn cumulative_units_and_reconciliation() {
  let early = Usage::from_cumulative(1, 800, 1, 86_399_999);
  assert_eq!((early.cpu_us, early.storage_byte_day), (0, 0));
  let later = Usage::from_cumulative(2, 1_600, 1, 86_400_000);
  assert_eq!((later.cpu_us, later.storage_byte_day), (1, 1));
  let other = Usage::from_cumulative(2, 2_900, 3, 172_800_000);
  let total = Usage::from_shares(&[later, other]).unwrap();
  assert_eq!(
    (total.cpu_us, total.storage_byte, total.storage_byte_day),
    (3, 4, 3)
  );
  assert!(Usage::from_shares(&[]).is_err());
  assert!(Usage::from_shares(&[early, later]).is_err());
  for max in [
    Usage {
      cpu_us: u128::MAX,
      ..later
    },
    Usage {
      storage_byte: u64::MAX,
      ..later
    },
    Usage {
      storage_byte_day: u128::MAX,
      gap: GapStatus::Confirmed,
      ..later
    },
  ] {
    assert!(Usage::from_shares(&[later, max]).is_err());
  }
}

#[hio::test]
async fn usage_publish_source_must_match_directory() {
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
  let share0 = Usage {
    as_of_ms: 1_797_000_000_000,
    cpu_us: 100,
    storage_byte: 1,
    storage_byte_day: 2,
    gap: GapStatus::Confirmed,
  };
  let share7 = Usage {
    cpu_us: 200,
    ..share0
  };
  let receipt = usage_receipt(42, "pg", 1, "shop");
  dir.put(&receipt);
  // Another source with the same external binding resolves to a different org.
  let other_dir = DbReceipt {
    source: 2,
    org: 43,
    ..receipt.clone()
  };
  dir.put(&other_dir);
  let zero = DbReceipt {
    source: 0,
    ..receipt.clone()
  };
  let other = DbReceipt {
    source: 2,
    ..receipt.clone()
  };
  let batch = [(0, share0), (7, share7)];
  let before = usage_dump(&platform, 42, scope.month, &[0, 7]).await;
  for bad in [&zero, &other] {
    assert!(matches!(
      try_pending(&publisher, &dir, bad, scope.month).await,
      Err(Error::Order)
    ));
    assert!(matches!(
      try_publish(&publisher, &dir, bad, scope.month, &batch).await,
      Err(Error::Order)
    ));
  }
  assert_eq!(
    usage_dump(&platform, 42, scope.month, &[0, 7]).await,
    before
  );

  // Pending state: wrong receipts fail before any detail or manifest write.
  assert!(
    pending(&publisher, &dir, &receipt, scope.month)
      .await
      .unwrap()
  );
  let pending_bytes = usage_dump(&platform, 42, scope.month, &[0, 7]).await;
  for bad in [&zero, &other] {
    assert!(matches!(
      try_pending(&publisher, &dir, bad, scope.month).await,
      Err(Error::Order)
    ));
    assert!(matches!(
      try_publish(&publisher, &dir, bad, scope.month, &batch).await,
      Err(Error::Order)
    ));
  }
  assert_eq!(
    usage_dump(&platform, 42, scope.month, &[0, 7]).await,
    pending_bytes
  );

  // Confirmed state: wrong receipts still leave bytes unchanged.
  assert!(
    publish(&publisher, &dir, &receipt, scope.month, &batch)
      .await
      .unwrap()
  );
  let confirmed_bytes = usage_dump(&platform, 42, scope.month, &[0, 7]).await;
  for bad in [&zero, &other] {
    assert!(matches!(
      try_pending(&publisher, &dir, bad, scope.month).await,
      Err(Error::Order)
    ));
    assert!(matches!(
      try_publish(&publisher, &dir, bad, scope.month, &batch).await,
      Err(Error::Order)
    ));
  }
  assert_eq!(
    usage_dump(&platform, 42, scope.month, &[0, 7]).await,
    confirmed_bytes
  );
  // Correct repeats are idempotent and keep the manifest, details and progress.
  assert!(
    !publish(&publisher, &dir, &receipt, scope.month, &batch)
      .await
      .unwrap()
  );
  assert!(
    !pending(&publisher, &dir, &receipt, scope.month)
      .await
      .unwrap()
  );
  assert_eq!(
    usage_dump(&platform, 42, scope.month, &[0, 7]).await,
    confirmed_bytes
  );
  assert_eq!(
    reader
      .usage(scope.query("pg", 1))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(Usage::from_shares(&[share0, share7]).unwrap())
  );
}

#[hio::test]
async fn usage_listing_source_scope_and_binding() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"only-42").await;
  bind_org(&server, &admin, ORG_B_LOGIN, 43, b"only-43").await;
  bind_org(&server, &admin, ORG_C_LOGIN, 44, b"only-44").await;
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let platform = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  let reader42 = org_connect(server.conf(), ORG_LOGIN, 42, b"only-42")
    .await
    .unwrap();
  let reader43 = org_connect(server.conf(), ORG_B_LOGIN, 43, b"only-43")
    .await
    .unwrap();
  let reader44 = org_connect(server.conf(), ORG_C_LOGIN, 44, b"only-44")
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
  let left = usage_receipt(42, "pg", 1, "left");
  let right = DbReceipt {
    source: 2,
    ..usage_receipt(43, "pg", 1, "right")
  };
  dir.put(&left);
  dir.put(&right);
  assert_eq!(left.binding, right.binding);
  assert!(
    publish(&publisher, &dir, &left, scope.month, &[(7, usage)])
      .await
      .unwrap()
  );
  assert!(
    publish(&publisher, &dir, &right, scope.month, &[(7, usage)])
      .await
      .unwrap()
  );
  let before42 = usage_dump(&platform, 42, scope.month, &[7]).await;
  let forged = DbReceipt {
    source: 2,
    org: 42,
    ..left.clone()
  };
  assert!(matches!(
    try_publish(&publisher, &dir, &forged, scope.month, &[(7, usage)]).await,
    Err(Error::Order)
  ));
  assert_eq!(usage_dump(&platform, 42, scope.month, &[7]).await, before42);

  // Same database id with another engine stays a distinct resource.
  let vk = usage_receipt(42, "valkey", 1, "cache");
  let vk_usage = Usage {
    as_of_ms: usage.as_of_ms + 1,
    cpu_us: 9,
    gap: GapStatus::Confirmed,
    ..usage
  };
  assert!(
    publish(&publisher, &dir, &vk, scope.month, &[(7, vk_usage)])
      .await
      .unwrap()
  );
  let l42 = reader42.listing(scope).await.unwrap();
  assert_eq!(l42.version.source, ListingSource::Single(1));
  assert_eq!(l42.entry("pg", 1).unwrap().version.source, 1);
  assert_eq!(l42.entry("valkey", 1).unwrap().version.source, 1);
  let l43 = reader43.listing(scope).await.unwrap();
  assert_eq!(l43.version.source, ListingSource::Single(2));
  assert_eq!(l43.entry("pg", 1).unwrap().database.name, "right");
  assert!(matches!(
    reader42.verify_snapshot(scope, l43.version).await,
    Err(Error::Conflict)
  ));
  assert!(matches!(
    reader43.verify_snapshot(scope, l42.version).await,
    Err(Error::Conflict)
  ));

  // Empty listings use a distinct source scope, never a zero source id.
  let empty = reader44.listing(scope).await.unwrap();
  assert!(empty.entries.is_empty());
  assert_eq!(empty.version.source, ListingSource::Empty);
  reader44.verify_listing(&empty).await.unwrap();
  reader44
    .verify_snapshot(scope, empty.version)
    .await
    .unwrap();
  let mut bogus_zero = empty.version;
  bogus_zero.source = ListingSource::Single(0);
  assert!(matches!(
    bogus_zero.check(44, scope.month),
    Err(Error::Conflict)
  ));
  assert!(matches!(
    reader44.verify_snapshot(scope, bogus_zero).await,
    Err(Error::Conflict)
  ));

  // Swapping versions between entries invalidates the listing token.
  let mut swapped = l42.clone();
  let pg_version = swapped.entry("pg", 1).unwrap().version;
  let vk_version = swapped.entry("valkey", 1).unwrap().version;
  for entry in &mut swapped.entries {
    if entry.resource.engine == "pg" {
      entry.version = vk_version;
    } else {
      entry.version = pg_version;
    }
  }
  assert!(matches!(
    reader42.verify_listing(&swapped).await,
    Err(Error::Conflict)
  ));
  assert!(matches!(
    Version::new(0, 42, scope.month, usage.as_of_ms).check(42, scope.month),
    Err(Error::Conflict)
  ));

  // Changing one manifest source turns the listing into a verified mixed scope.
  let raw = platform
    .hget::<String>("usage:42:202612", "pg:1")
    .await
    .unwrap()
    .unwrap();
  platform
    .hset("usage:42:202612", "pg:1", &rewrite_source(&raw, 2))
    .await
    .unwrap();
  assert!(reader42.verify_listing(&l42).await.is_err());
  assert!(matches!(
    reader42.verify_snapshot(scope, l42.version).await,
    Err(Error::Conflict)
  ));
  let mixed = reader42.listing(scope).await.unwrap();
  assert_eq!(mixed.version.source, ListingSource::Mixed);
  assert_eq!(mixed.entry("pg", 1).unwrap().version.source, 2);
  assert_eq!(mixed.entry("valkey", 1).unwrap().version.source, 1);
  reader42.verify_listing(&mixed).await.unwrap();

  // Dropping the source field rejects reads and writes without auto-claiming.
  platform
    .hset("usage:42:202612", "pg:1", strip_source(&raw))
    .await
    .unwrap();
  let legacy_bytes = usage_dump(&platform, 42, scope.month, &[7]).await;
  let next = Usage {
    as_of_ms: usage.as_of_ms + 1000,
    cpu_us: 8,
    gap: GapStatus::Confirmed,
    ..usage
  };
  assert!(reader42.listing(scope).await.is_err());
  assert!(reader42.usage(scope.query("pg", 1)).await.is_err());
  assert!(reader42.usage_li([scope.query("pg", 1)]).await.is_err());
  assert!(reader42.database_li(scope, &[("pg", 1)]).await.is_err());
  assert!(reader42.usage_page(scope, 0).await.is_err());
  assert!(matches!(
    publish(&publisher, &dir, &left, scope.month, &[(7, next)]).await,
    Err(Error::Snapshot)
  ));
  assert!(matches!(
    pending(&publisher, &dir, &left, scope.month).await,
    Err(Error::Snapshot)
  ));
  assert_eq!(
    usage_dump(&platform, 42, scope.month, &[7]).await,
    legacy_bytes
  );
  // Deleting the unverifiable legacy row allows a trusted directory rebuild.
  platform
    .exec::<i64>(Cmd::new("HDEL").arg("usage:42:202612").arg("pg:1"))
    .await
    .unwrap();
  assert!(
    publish(&publisher, &dir, &left, scope.month, &[(7, next)])
      .await
      .unwrap()
  );
  let rebuilt = reader42.listing(scope).await.unwrap();
  assert_eq!(rebuilt.entry("pg", 1).unwrap().version.source, 1);
  assert_eq!(
    reader42
      .usage(scope.query("pg", 1))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(next)
  );

  // A directory that lost the binding or receipt rejects publication.
  let stable = usage_dump(&platform, 42, scope.month, &[7]).await;
  dir.remove_db(&left);
  assert!(matches!(
    try_publish(&publisher, &dir, &left, scope.month, &[(7, usage)]).await,
    Err(Error::Order)
  ));
  assert!(matches!(
    try_pending(&publisher, &dir, &left, scope.month).await,
    Err(Error::Order)
  ));
  dir.put(&left);
  dir.remove_org(left.source, left.binding);
  assert!(matches!(
    try_publish(&publisher, &dir, &left, scope.month, &[(7, usage)]).await,
    Err(Error::Order)
  ));
  assert_eq!(usage_dump(&platform, 42, scope.month, &[7]).await, stable);
}

#[hio::test]
async fn usage_pending_legacy_manifest_is_rejected() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"read-only").await;
  let platform = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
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
  let receipt = usage_receipt(42, "pg", 2, "pending");
  dir.put(&receipt);
  platform
    .hset(
      "usage:42:202612",
      "pg:2",
      "{\"name\":\"pending\",\"usage\":null}",
    )
    .await
    .unwrap();
  let legacy = usage_dump(&platform, 42, scope.month, &[7]).await;
  assert!(reader.usage(scope.query("pg", 2)).await.is_err());
  assert!(reader.usage_page(scope, 0).await.is_err());
  assert!(reader.listing(scope).await.is_err());
  assert!(matches!(
    pending(&publisher, &dir, &receipt, scope.month).await,
    Err(Error::Snapshot)
  ));
  let usage = Usage {
    as_of_ms: 1_797_000_000_000,
    cpu_us: 1,
    storage_byte: 0,
    storage_byte_day: 0,
    gap: GapStatus::Confirmed,
  };
  assert!(matches!(
    publish(&publisher, &dir, &receipt, scope.month, &[(7, usage)]).await,
    Err(Error::Snapshot)
  ));
  assert_eq!(usage_dump(&platform, 42, scope.month, &[7]).await, legacy);
  platform
    .exec::<i64>(Cmd::new("HDEL").arg("usage:42:202612").arg("pg:2"))
    .await
    .unwrap();
  assert!(
    pending(&publisher, &dir, &receipt, scope.month)
      .await
      .unwrap()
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
}
