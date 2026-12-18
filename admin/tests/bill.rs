use anydb_admin_proto::bill::{
  BillAddr, BillRow, MoneyView, UserBillView, bill_key, canonical_decimal, check_bill,
  check_payment, parse_bill_key, parse_payment_key, parse_view_key, payment_key, valid_currency,
};

#[test]
fn canonical_decimal_is_strict_and_lossless() {
  assert_eq!(canonical_decimal("0012.3400").as_deref(), Some("12.34"));
  assert_eq!(canonical_decimal("0.00").as_deref(), Some("0"));
  assert_eq!(canonical_decimal("100").as_deref(), Some("100"));
  assert_eq!(
    canonical_decimal("0.00000000000000000001").as_deref(),
    Some("0.00000000000000000001")
  );
  for bad in ["", ".", "1.", ".5", "-1", "+1", "1e3", "1.2.3", " 1", "1 "] {
    assert_eq!(canonical_decimal(bad), None, "{bad:?}");
  }
}

#[test]
fn keys_and_views_are_canonical() {
  assert_eq!(bill_key(42, 202612).as_deref(), Some("bill:42:202612"));
  assert_eq!(
    payment_key(42, 202612).as_deref(),
    Some("payment:42:202612")
  );
  assert!(bill_key(0, 202612).is_none());
  assert!(bill_key(42, 202613).is_none());
  assert_eq!(
    parse_bill_key("bill:42:202612"),
    Some(BillAddr {
      org: 42,
      month: 202612
    })
  );
  assert!(parse_bill_key("bill:042:202612").is_none());
  assert!(parse_bill_key("usage:42:202612").is_none());
  assert_eq!(
    parse_payment_key("payment:42:202612"),
    Some(BillAddr {
      org: 42,
      month: 202612
    })
  );
  assert_eq!(
    parse_view_key("bill", "bill:202612", Some(42)),
    Some(BillAddr {
      org: 42,
      month: 202612
    })
  );
  assert_eq!(
    parse_view_key("bill", "bill:42:202612", None),
    Some(BillAddr {
      org: 42,
      month: 202612
    })
  );
  assert!(parse_view_key("bill", "bill:42:202612", Some(42)).is_none());
  assert!(parse_view_key("bill", "bill:0202612", Some(42)).is_none());
  assert!(parse_view_key("bill", "bill:42:0202612", None).is_none());
  assert!(parse_view_key("bill", "bill:042:202612", None).is_none());
  assert!(parse_view_key("payment", "payment:202612", Some(42)).is_some());
  assert!(parse_view_key("payment", "payment:0202612", Some(42)).is_none());
  assert!(parse_view_key("payment", "payment:42:202612", None).is_some());
  assert!(parse_view_key("payment", "payment:42:0202612", None).is_none());
  assert!(valid_currency("USD"));
  assert!(!valid_currency("usd"));
  assert!(!valid_currency("US"));
}

fn bill_row<'a>(detail: &'a [UserBillView<'a>]) -> BillRow<'a> {
  BillRow {
    status: "priced",
    usage_as_of_ms: 1_797_292_800_000,
    usage_source: 1,
    usage_org: 42,
    usage_month: 202612,
    usage_version_as_of_ms: 1_797_292_800_000,
    usage_revision: 0,
    settlement_version: 1,
    currency: Some("USD"),
    amount: Some("12.34"),
    user_detail: detail,
    upstream: None,
    downstream: None,
  }
}

#[test]
fn bill_and_payment_projection_schema_is_strict() {
  let empty: [UserBillView<'_>; 0] = [];
  assert!(check_bill(&bill_row(&empty)));

  let mut pending = bill_row(&empty);
  pending.status = "pending";
  pending.currency = None;
  pending.amount = None;
  assert!(check_bill(&pending));
  let pending_detail = [UserBillView {
    user: 7,
    currency: "USD",
    amount: "1",
  }];
  pending.user_detail = &pending_detail;
  assert!(!check_bill(&pending));

  let duplicate = [
    UserBillView {
      user: 7,
      currency: "USD",
      amount: "1",
    },
    UserBillView {
      user: 7,
      currency: "USD",
      amount: "2",
    },
  ];
  let mut row = bill_row(&duplicate);
  assert!(!check_bill(&row));
  let descending = [
    UserBillView {
      user: 8,
      currency: "USD",
      amount: "1",
    },
    UserBillView {
      user: 7,
      currency: "USD",
      amount: "2",
    },
  ];
  row.user_detail = &descending;
  assert!(!check_bill(&row));
  let bad_detail = [UserBillView {
    user: 7,
    currency: "usd",
    amount: "1",
  }];
  row.user_detail = &bad_detail;
  assert!(!check_bill(&row));
  let noncanonical_detail = [UserBillView {
    user: 7,
    currency: "USD",
    amount: "1.00",
  }];
  row.user_detail = &noncanonical_detail;
  assert!(!check_bill(&row));

  let mut row = bill_row(&empty);
  row.upstream = Some(MoneyView {
    currency: "usd",
    amount: "1",
  });
  assert!(!check_bill(&row));
  row.upstream = Some(MoneyView {
    currency: "USD",
    amount: "1.00",
  });
  assert!(!check_bill(&row));
  row.upstream = None;
  row.downstream = Some(MoneyView {
    currency: "EUR",
    amount: "1",
  });
  assert!(check_bill(&row));
  row.amount = Some("12.340");
  assert!(!check_bill(&row));
  row.amount = Some("0");
  row.status = "priced";
  assert!(!check_bill(&row));
  row.status = "zero";
  assert!(check_bill(&row));

  assert!(check_payment("tx-1", "USD", "9.5"));
  assert!(!check_payment("", "USD", "9.5"));
  assert!(!check_payment("tx-1", "usd", "9.5"));
  assert!(!check_payment("tx-1", "USD", "9.50"));
}
