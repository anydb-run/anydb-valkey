use anydb_admin::usage::GapStatus;

use super::*;

fn sample_bill(
  usage_version: Version,
  settlement_version: u64,
  status: BillStatus,
  currency: Option<&str>,
  amount: Option<&str>,
) -> Bill {
  Bill {
    status,
    usage_as_of_ms: usage_version.as_of_ms,
    usage_version,
    settlement_version,
    currency: currency.map(str::to_owned),
    amount: amount.map(|raw| Decimal::new(raw).unwrap()),
    user_detail: Vec::new(),
    upstream: None,
    downstream: None,
  }
}

#[hio::test]
async fn bill_projection_publishes_changes_and_separates_payments() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"read-only").await;
  let publisher = connect(server.conf(), "publisher", b"publish")
    .await
    .unwrap();
  let biller = connect(server.conf(), "biller", b"bill").await.unwrap();
  let reader = org_connect(server.conf(), ORG_LOGIN, 42, b"read-only")
    .await
    .unwrap();
  let raw_org = server
    .conf()
    .user(ORG_LOGIN)
    .passwd(b"read-only")
    .connect()
    .await
    .unwrap();
  let dir = TestDirectory::default();
  let month = 202612;
  let scope = Scope { month, user: None };
  let stamp = 1_797_000_000_000;
  let share = Usage {
    as_of_ms: stamp,
    cpu_us: 10,
    storage_byte: 2,
    storage_byte_day: 3,
    gap: GapStatus::Confirmed,
  };
  let pg1 = usage_receipt(42, "pg", 1, "shop");
  assert!(
    publish(&publisher, &dir, &pg1, month, &[(7, share)])
      .await
      .unwrap()
  );
  let v1 = reader
    .listing(scope)
    .await
    .unwrap()
    .entry("pg", 1)
    .unwrap()
    .version;

  // No settlement result yet: only confirmed usage is visible.
  assert_eq!(reader.bill(scope, "pg", 1).await.unwrap(), None);
  assert_eq!(
    reader
      .usage(scope.query("pg", 1))
      .await
      .unwrap()
      .unwrap()
      .usage,
    Some(share)
  );
  let res1 = ResourceId::new("pg", 1).unwrap();

  // Explicit pending quote, idempotent replay and conflict at one version.
  let pending_bill = sample_bill(v1, 1, BillStatus::Pending, None, None);
  assert!(
    biller
      .publish_bill(42, month, &res1, &pending_bill)
      .await
      .unwrap()
  );
  assert!(
    !biller
      .publish_bill(42, month, &res1, &pending_bill)
      .await
      .unwrap()
  );
  assert_eq!(
    reader.bill(scope, "pg", 1).await.unwrap(),
    Some(pending_bill)
  );
  let conflict = sample_bill(v1, 1, BillStatus::Zero, Some("USD"), Some("0"));
  assert!(matches!(
    biller.publish_bill(42, month, &res1, &conflict).await,
    Err(Error::Conflict)
  ));

  // Confirmed zero fee, then positive fee, correction and refund reductions.
  let zero = sample_bill(v1, 2, BillStatus::Zero, Some("USD"), Some("0.00"));
  assert!(biller.publish_bill(42, month, &res1, &zero).await.unwrap());
  let loaded = reader.bill(scope, "pg", 1).await.unwrap().unwrap();
  assert_eq!(loaded.status, BillStatus::Zero);
  assert_eq!(loaded.amount.as_ref().unwrap().as_str(), "0");
  let priced = sample_bill(v1, 3, BillStatus::Priced, Some("USD"), Some("12.3400"));
  assert!(
    biller
      .publish_bill(42, month, &res1, &priced)
      .await
      .unwrap()
  );
  assert!(
    !biller
      .publish_bill(42, month, &res1, &priced)
      .await
      .unwrap()
  );
  let same_version = sample_bill(v1, 3, BillStatus::Priced, Some("USD"), Some("12.35"));
  assert!(matches!(
    biller.publish_bill(42, month, &res1, &same_version).await,
    Err(Error::Conflict)
  ));
  let old_version = sample_bill(v1, 2, BillStatus::Priced, Some("USD"), Some("11"));
  assert!(matches!(
    biller.publish_bill(42, month, &res1, &old_version).await,
    Err(Error::Conflict)
  ));
  let corrected = sample_bill(v1, 4, BillStatus::Priced, Some("USD"), Some("10.00"));
  assert!(
    biller
      .publish_bill(42, month, &res1, &corrected)
      .await
      .unwrap()
  );
  let mut refund = sample_bill(v1, 5, BillStatus::Priced, Some("USD"), Some("0.50"));
  refund.user_detail = vec![
    UserBill {
      user: 7,
      currency: "USD".into(),
      amount: Decimal::new("100").unwrap(),
    },
    UserBill {
      user: 8,
      currency: "EUR".into(),
      amount: Decimal::new("5").unwrap(),
    },
  ];
  refund.upstream = Some(Money {
    currency: "EUR".into(),
    amount: Decimal::new("4").unwrap(),
  });
  refund.downstream = Some(Money {
    currency: "USD".into(),
    amount: Decimal::new("99").unwrap(),
  });
  assert!(
    biller
      .publish_bill(42, month, &res1, &refund)
      .await
      .unwrap()
  );
  let loaded = reader.bill(scope, "pg", 1).await.unwrap().unwrap();
  assert_eq!(loaded.amount.as_ref().unwrap().as_str(), "0.5");
  assert_eq!(loaded.user_detail.len(), 2);

  // Cross-currency totals include only whole-database base amounts.
  let pg2 = usage_receipt(42, "pg", 2, "warehouse");
  let vk1 = usage_receipt(42, "valkey", 1, "cache");
  publish(&publisher, &dir, &pg2, month, &[(7, share)])
    .await
    .unwrap();
  publish(&publisher, &dir, &vk1, month, &[(7, share)])
    .await
    .unwrap();
  let v2 = reader
    .listing(scope)
    .await
    .unwrap()
    .entry("pg", 2)
    .unwrap()
    .version;
  let vk = reader
    .listing(scope)
    .await
    .unwrap()
    .entry("valkey", 1)
    .unwrap()
    .version;
  let res2 = ResourceId::new("pg", 2).unwrap();
  let res_vk = ResourceId::new("valkey", 1).unwrap();
  assert!(
    biller
      .publish_bill(
        42,
        month,
        &res2,
        &sample_bill(v2, 1, BillStatus::Priced, Some("USD"), Some("7.66"))
      )
      .await
      .unwrap()
  );
  assert!(
    biller
      .publish_bill(
        42,
        month,
        &res_vk,
        &sample_bill(vk, 1, BillStatus::Priced, Some("EUR"), Some("3.00"))
      )
      .await
      .unwrap()
  );
  let totals = reader.bill_total(scope).await.unwrap();
  assert_eq!(totals.get("USD").unwrap().as_str(), "8.16");
  assert_eq!(totals.get("EUR").unwrap().as_str(), "3");
  assert_eq!(totals.len(), 2);

  // Same-name rebuild keeps separate historical database ids.
  let rebuilt = usage_receipt(42, "pg", 11, "shop");
  publish(&publisher, &dir, &rebuilt, month, &[(7, share)])
    .await
    .unwrap();
  let v11 = reader
    .listing(scope)
    .await
    .unwrap()
    .entry("pg", 11)
    .unwrap()
    .version;
  let res11 = ResourceId::new("pg", 11).unwrap();
  assert!(
    biller
      .publish_bill(
        42,
        month,
        &res11,
        &sample_bill(v11, 1, BillStatus::Priced, Some("USD"), Some("1.00"))
      )
      .await
      .unwrap()
  );
  assert!(reader.bill(scope, "pg", 1).await.unwrap().is_some());
  assert!(reader.bill(scope, "pg", 11).await.unwrap().is_some());
  assert_eq!(
    reader
      .bill_total(scope)
      .await
      .unwrap()
      .get("USD")
      .unwrap()
      .as_str(),
    "9.16"
  );

  // Partial failure leaves the previously confirmed bill row untouched.
  let stale_version = Version::new(1, 42, month, stamp + 123);
  let stale = sample_bill(
    stale_version,
    6,
    BillStatus::Priced,
    Some("USD"),
    Some("9.99"),
  );
  assert!(matches!(
    biller.publish_bill(42, month, &res2, &stale).await,
    Err(Error::Conflict)
  ));
  assert_eq!(
    reader
      .bill(scope, "pg", 2)
      .await
      .unwrap()
      .unwrap()
      .amount
      .unwrap()
      .as_str(),
    "7.66"
  );

  // Usage advancement requires a bill referencing the newly confirmed version.
  let newer = Usage {
    as_of_ms: stamp + 1_000,
    cpu_us: 20,
    gap: GapStatus::Confirmed,
    ..share
  };
  publish(&publisher, &dir, &pg1, month, &[(7, newer)])
    .await
    .unwrap();
  let v1_new = reader
    .listing(scope)
    .await
    .unwrap()
    .entry("pg", 1)
    .unwrap()
    .version;
  assert_ne!(v1_new, v1);
  let stale_update = sample_bill(v1, 6, BillStatus::Priced, Some("USD"), Some("9.99"));
  assert!(matches!(
    biller.publish_bill(42, month, &res1, &stale_update).await,
    Err(Error::Conflict)
  ));
  let updated = sample_bill(v1_new, 6, BillStatus::Priced, Some("USD"), Some("9.99"));
  assert!(
    biller
      .publish_bill(42, month, &res1, &updated)
      .await
      .unwrap()
  );
  assert_eq!(reader.bill(scope, "pg", 1).await.unwrap(), Some(updated));

  // Corrections after usage rename reference the current manifest version.
  let renamed = usage_receipt(42, "pg", 1, "market");
  publish(&publisher, &dir, &renamed, month, &[(7, newer)])
    .await
    .unwrap();
  let v1_renamed = reader
    .listing(scope)
    .await
    .unwrap()
    .entry("pg", 1)
    .unwrap()
    .version;
  assert!(v1_renamed.revision > v1_new.revision);
  let renamed_bill = sample_bill(v1_renamed, 7, BillStatus::Priced, Some("USD"), Some("0"));
  assert!(matches!(
    biller.publish_bill(42, month, &res1, &renamed_bill).await,
    Err(Error::Snapshot)
  ));
  let renamed_bill = sample_bill(v1_renamed, 7, BillStatus::Zero, Some("USD"), Some("0"));
  assert!(
    biller
      .publish_bill(42, month, &res1, &renamed_bill)
      .await
      .unwrap()
  );
  // Historical id stays pg:1 after rename; name is not part of the field.
  assert_eq!(
    reader.bill(scope, "pg", 1).await.unwrap().unwrap().status,
    BillStatus::Zero
  );

  // Unconfirmed/missing usage references are rejected.
  let pending_usage = usage_receipt(42, "pg", 9, "pending");
  pending(&publisher, &dir, &pending_usage, month)
    .await
    .unwrap();
  let res9 = ResourceId::new("pg", 9).unwrap();
  let bogus = sample_bill(v1, 1, BillStatus::Priced, Some("USD"), Some("1"));
  assert!(matches!(
    biller.publish_bill(42, month, &res9, &bogus).await,
    Err(Error::Snapshot)
  ));

  // Actual payments are stored once per transaction and never copied per database.
  let payment = Payment {
    transaction: "tx-1".to_owned(),
    currency: "USD".into(),
    amount: Decimal::new("9.00").unwrap(),
  };
  assert!(biller.publish_payment(42, month, &payment).await.unwrap());
  assert!(!biller.publish_payment(42, month, &payment).await.unwrap());
  let conflict_payment = Payment {
    amount: Decimal::new("9.01").unwrap(),
    ..payment.clone()
  };
  assert!(matches!(
    biller.publish_payment(42, month, &conflict_payment).await,
    Err(Error::Conflict)
  ));
  assert_eq!(
    reader.payment(scope, "tx-1").await.unwrap(),
    Some(payment.clone())
  );
  let (next, payments) = reader.payment_page(scope, 0).await.unwrap();
  assert_eq!(next, 0);
  assert_eq!(payments.len(), 1);
  assert_eq!(payments[0].0, "tx-1");
  let bill_raw: String = admin
    .hget(&format!("bill:42:{month}"), "pg:1")
    .await
    .unwrap()
    .unwrap();
  assert!(!bill_raw.contains("tx-1"));
  let payment_raw: String = admin
    .hget(&format!("payment:42:{month}"), "tx-1")
    .await
    .unwrap()
    .unwrap();
  assert!(payment_raw.contains("\"currency\":\"USD\""));

  // Role separation: bill publisher cannot modify usage; usage publisher cannot
  // touch bills; organization credentials cannot write either view.
  for result in [
    biller.hset("usage:42:202612", "pg:1", "{}").await,
    publisher.hset("bill:42:202612", "pg:1", "{}").await,
    publisher.hset("payment:42:202612", "tx-1", "{}").await,
  ] {
    assert!(
      matches!(&result, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm),
      "{result:?}"
    );
  }
  for result in [
    raw_org.hset("bill:202612", "pg:1", "{}").await,
    raw_org.hset("bill:42:202612", "pg:1", "{}").await,
    raw_org.hset("payment:202612", "tx-1", "{}").await,
  ] {
    assert!(
      matches!(&result, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm),
      "{result:?}"
    );
  }
  for result in [
    raw_org.hget::<String>("bill:42:202612", "pg:1").await,
    raw_org.hget::<String>("payment:42:202612", "tx-1").await,
  ] {
    assert!(
      matches!(&result, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm),
      "{result:?}"
    );
  }
  let view: Option<String> = raw_org.hget("bill:202612", "pg:1").await.unwrap();
  assert!(view.unwrap().contains("\"status\":\"zero\""));
  let payment_view: Option<String> = raw_org.hget("payment:202612", "tx-1").await.unwrap();
  assert!(payment_view.unwrap().contains("tx-1"));
}

#[test]
fn bill_total_ignores_separate_detail_maps() {
  let version = Version::new(1, 42, 202612, 1_797_000_000_000);
  let mut a = sample_bill(version, 1, BillStatus::Priced, Some("USD"), Some("1.10"));
  a.user_detail = vec![UserBill {
    user: 7,
    currency: "USD".into(),
    amount: Decimal::new("99").unwrap(),
  }];
  a.upstream = Some(Money {
    currency: "USD".into(),
    amount: Decimal::new("50").unwrap(),
  });
  a.downstream = Some(Money {
    currency: "USD".into(),
    amount: Decimal::new("120").unwrap(),
  });
  let b = sample_bill(version, 1, BillStatus::Priced, Some("USD"), Some("2.20"));
  let pending = sample_bill(version, 1, BillStatus::Pending, None, None);
  let totals = total_by_currency(&[a, b, pending]).unwrap();
  assert_eq!(totals.get("USD").unwrap().as_str(), "3.3");
}
