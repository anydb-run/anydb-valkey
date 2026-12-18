use super::*;

#[test]
fn management_bill_view_requires_confirmed_usage_and_is_read_only() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    seed_role(&fx.store, org, "admin", "pw1", RoleScope::OrgAdmin, None).await;
    let mut reader = login(&fx.server, 2, &format!("admin@{name}"), "pw1").await;
    let mut platform = login(&fx.server, 3, "default", "pw").await;
    let month = 202612_u32;
    let usage_key = format!("usage:{}:{month}", org.get());
    let bill_key = format!("bill:{}:{month}", org.get());
    let payment_key = format!("payment:{}:{month}", org.get());
    let usage = usage_manifest("orders", DEC_AS_OF_MS, 100, "7");
    hset_manifest(&fx.server, &mut platform, &usage_key, &usage).await;
    let bill = format!(
      r#"{{"status":"priced","usage_as_of_ms":{DEC_AS_OF_MS},"usage_version":{{"source":1,"org":{},"month":{month},"as_of_ms":{DEC_AS_OF_MS},"revision":0}},"settlement_version":1,"currency":"CNY","amount":"12.34"}}"#,
      org.get()
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &bill_key, "pg:1", &bill]
      )
      .await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"]).await,
      bulk_reply(&bill)
    );
    let scan = run_ok(&fx.server, &mut reader, &["HSCAN", "bill:202612", "0"]).await;
    let scan_text = reply_text(&scan);
    assert!(scan_text.contains("pg:1"), "{scan_text}");
    assert!(scan_text.contains("12.34"), "{scan_text}");
    // Organization view never accepts the physical organization id or writes.
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", &bill_key, "pg:1"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut reader,
        &["HSET", "bill:202612", "pg:1", &bill]
      )
      .await
      .starts_with(b"-NOPERM")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut reader,
        &["HSET", "payment:202612", "tx-1", "{}"]
      )
      .await
      .starts_with(b"-NOPERM")
    );
    // Platform names the target organization explicitly.
    assert!(
      run_ok(&fx.server, &mut platform, &["HGET", "bill:202612", "pg:1"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HGET", &format!("bill:{}:202612", org.get()), "pg:1"]
      )
      .await,
      bulk_reply(&bill)
    );

    // Payment record is keyed by transaction and validated against its field.
    let payment = r#"{"transaction":"tx-1","currency":"USD","amount":"9.5"}"#;
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &payment_key, "tx-1", payment]
      )
      .await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "payment:202612", "tx-1"]).await,
      bulk_reply(payment)
    );
    let page = run_ok(&fx.server, &mut reader, &["HSCAN", "payment:202612", "0"]).await;
    assert!(reply_text(&page).contains("tx-1"));
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "payment:202612", "tx-2"])
        .await
        .starts_with(b"$-1")
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &[
          "HSET",
          &payment_key,
          "tx-1",
          r#"{"transaction":"tx-2","currency":"USD","amount":"9.5"}"#
        ]
      )
      .await,
      b":0\r\n"
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "payment:202612", "tx-1"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    assert!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &payment_key, "tx-1", payment]
      )
      .await
      .starts_with(b":0")
    );

    // A bill referencing a cutoff newer than confirmed usage is rejected.
    let bad_bill = format!(
      r#"{{"status":"priced","usage_as_of_ms":{},"usage_version":{{"source":1,"org":{},"month":{month},"as_of_ms":{},"revision":0}},"settlement_version":1,"currency":"CNY","amount":"12.34"}}"#,
      DEC_AS_OF_MS + 1_000,
      org.get(),
      DEC_AS_OF_MS + 1_000
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &bill_key, "pg:1", &bad_bill]
      )
      .await,
      b":0\r\n"
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HSCAN", "bill:202612", "0"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    // Noncanonical amounts and missing usage confirmation are rejected too.
    let noncanonical = bill.replace("12.34", "12.340");
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &bill_key, "pg:1", &noncanonical]
      )
      .await,
      b":0\r\n"
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &bill_key, "pg:1", &bill]
      )
      .await,
      b":0\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"]).await,
      bulk_reply(&bill)
    );
    assert_eq!(
      run_ok(&fx.server, &mut platform, &["HDEL", &usage_key, "pg:1"]).await,
      b":1\r\n"
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    hset_manifest(&fx.server, &mut platform, &usage_key, &usage).await;

    // Noncanonical view aliases are rejected for both organization and platform.
    for alias in ["bill:0202612", "payment:0202612"] {
      assert!(
        run_ok(&fx.server, &mut reader, &["HGET", alias, "pg:1"])
          .await
          .starts_with(b"-NOPERM"),
        "{alias}"
      );
    }
    for alias in [
      format!("bill:0{}:{month}", org.get()),
      format!("bill:{}:0{month}", org.get()),
      format!("payment:0{}:{month}", org.get()),
    ] {
      assert!(
        run_ok(&fx.server, &mut platform, &["HGET", &alias, "tx-1"])
          .await
          .starts_with(b"-NOPERM"),
        "{alias}"
      );
    }

    // A historical cutoff still cannot cite a revision beyond the current manifest.
    let revised_usage = usage_manifest_with_revision("orders", DEC_AS_OF_MS, 100, "7", 2);
    hset_manifest(&fx.server, &mut platform, &usage_key, &revised_usage).await;
    let early_as_of = DEC_AS_OF_MS - 86_400_000;
    let early_bill = format!(
      r#"{{"status":"priced","usage_as_of_ms":{early_as_of},"usage_version":{{"source":1,"org":{},"month":{month},"as_of_ms":{early_as_of},"revision":3}},"settlement_version":1,"currency":"CNY","amount":"12.34"}}"#,
      org.get()
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &bill_key, "pg:1", &early_bill]
      )
      .await,
      b":0\r\n"
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HSCAN", "bill:202612", "0"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    hset_manifest(&fx.server, &mut platform, &usage_key, &usage).await;
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &bill_key, "pg:1", &bill]
      )
      .await,
      b":0\r\n"
    );

    // Pending rows cannot carry fee details, and payments reject unknown fields.
    let pending_detail_bill = format!(
      r#"{{"status":"pending","usage_as_of_ms":{DEC_AS_OF_MS},"usage_version":{{"source":1,"org":{},"month":{month},"as_of_ms":{DEC_AS_OF_MS},"revision":0}},"settlement_version":2,"user_detail":[{{"user":7,"currency":"CNY","amount":"1.2"}}]}}"#,
      org.get()
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &bill_key, "pg:1", &pending_detail_bill]
      )
      .await,
      b":0\r\n"
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HSCAN", "bill:202612", "0"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &bill_key, "pg:1", &bill]
      )
      .await,
      b":0\r\n"
    );
    let unknown_payment = r#"{"transaction":"tx-2","currency":"USD","amount":"9.5","extra":true}"#;
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &payment_key, "tx-2", unknown_payment]
      )
      .await,
      b":1\r\n"
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "payment:202612", "tx-2"])
        .await
        .starts_with(b"-ECORRUPT")
    );
    assert!(
      run_ok(&fx.server, &mut reader, &["HSCAN", "payment:202612", "0"])
        .await
        .starts_with(b"-ECORRUPT")
    );

    // A suspended organization is hidden from its login; platform still reads.
    fx.store
      .set_org_suspended(1, 42, true, TimeoutBudget::empty())
      .await
      .unwrap();
    assert!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"])
        .await
        .starts_with(b"-NOPERM")
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HGET", &format!("bill:{}:202612", org.get()), "pg:1"]
      )
      .await,
      bulk_reply(&bill)
    );
  });
}
