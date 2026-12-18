use super::*;

#[test]
fn management_admin_space_is_isolated_from_business_plane_and_tenant_writes() {
  block_on(async {
    let fx = fixture(AdminPlane::Management, Some("pw")).await;
    let (org, name) = seed_org(&fx.store, fx.keyspace, 1, 42).await;
    let user = seed_role(&fx.store, org, "admin", "pw1", RoleScope::OrgAdmin, None)
      .await
      .1
      .expect("bound user");
    let business_auth = MockAuthPlane::with_tikv_node(8, fx.store.clone(), 1, 0)
      .unwrap()
      .with_default_org(DEFAULT_ORG);
    let business = server_data(business_auth, fx.data_client.clone(), fx.space.clone());

    let mut platform = login(&fx.server, 1, "default", "pw").await;
    let mut reader = login(&fx.server, 2, &format!("admin@{name}"), "pw1").await;
    let mut biz_default = login(&business, 3, "default", "pw").await;
    let mut biz_org = login(&business, 4, &format!("admin@{name}"), "pw1").await;

    let month = 202612_u32;
    let u_key = format!("usage:{}:{month}", org.get());
    let u_user_key = format!("usage:{}:{month}:user:{}", org.get(), user.get());
    let b_key = format!("bill:{}:{month}", org.get());
    let p_key = format!("payment:{}:{month}", org.get());
    let g_grant_key = format!("cpu:org:{}", org.get());
    let g_user_key = format!("cpu:user:{}:{}", org.get(), user.get());

    let manifest = usage_manifest("orders", DEC_AS_OF_MS, 250, &user.get().to_string());
    let detail = usage_detail(DEC_AS_OF_MS, 250);
    let bill = format!(
      r#"{{"status":"priced","usage_as_of_ms":{DEC_AS_OF_MS},"usage_version":{{"source":1,"org":{},"month":{month},"as_of_ms":{DEC_AS_OF_MS},"revision":0}},"settlement_version":1,"currency":"CNY","amount":"12.34"}}"#,
      org.get()
    );
    let payment = r#"{"transaction":"tx-1","currency":"USD","amount":"9.5"}"#;

    // 1. Platform publishes usage (via Lua CAS EVAL), bill, payment, and CPU groups on Management.
    let cas_lua = "local old = redis.call('HGET', KEYS[1], ARGV[1]); if old ~= false then return 0 end; redis.call('HSET', KEYS[1], ARGV[1], ARGV[2]); return 1";
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["EVAL", cas_lua, "1", &u_key, "pg:1", &manifest]
      )
      .await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &u_user_key, "pg:1", &detail]
      )
      .await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut platform, &["HSET", &b_key, "pg:1", &bill]).await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &["HSET", &p_key, "tx-1", payment]
      )
      .await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut platform, &["HSET", "group", "2", "30000"]).await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut platform, &["SADD", &g_grant_key, "2"]).await,
      b":1\r\n"
    );
    assert_eq!(
      run_ok(&fx.server, &mut platform, &["SADD", &g_user_key, "2"]).await,
      b":1\r\n"
    );

    let policy_lua =
      "local g = redis.call('SINTER', KEYS[2], KEYS[3]); return redis.call('HGET', KEYS[1], g[1])";
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &[
          "EVAL_RO",
          policy_lua,
          "3",
          "group",
          &g_grant_key,
          &g_user_key
        ]
      )
      .await,
      bulk_reply("30000")
    );

    // 2. Both platform and the non-default tenant org read the published views on Management.
    assert_eq!(
      run_ok(&fx.server, &mut platform, &["HGET", &u_key, "pg:1"]).await,
      bulk_reply(&manifest)
    );
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "usage:202612", "pg:1"]).await,
      bulk_reply(&manifest)
    );
    let user_detail_reply = reply_text(
      &run_ok(
        &fx.server,
        &mut reader,
        &["HGET", &format!("usage:202612:user:{}", user.get()), "pg:1"],
      )
      .await,
    );
    assert!(
      user_detail_reply.contains("\"cpu_us\":250"),
      "{user_detail_reply}"
    );
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"]).await,
      bulk_reply(&bill)
    );
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "payment:202612", "tx-1"]).await,
      bulk_reply(payment)
    );

    // 3. Business plane sees zero admin keys and cannot tamper with or flush them.
    for client in [&mut biz_default, &mut biz_org] {
      assert_eq!(run_ok(&business, client, &["KEYS", "*"]).await, b"*0\r\n");
      assert_eq!(
        run_ok(&business, client, &["SCAN", "0"]).await,
        b"*2\r\n$1\r\n0\r\n*0\r\n"
      );
      for key in [
        u_key.as_str(),
        u_user_key.as_str(),
        b_key.as_str(),
        p_key.as_str(),
        "group",
      ] {
        assert_eq!(
          run_ok(&business, client, &["HGET", key, "pg:1"]).await,
          b"$-1\r\n"
        );
      }
      assert_eq!(
        run_ok(&business, client, &["SMEMBERS", &g_grant_key]).await,
        b"*0\r\n"
      );
      // Poison/delete/flush attempts on business plane stay strictly in business space.
      assert_eq!(
        run_ok(
          &business,
          client,
          &["HSET", &b_key, "pg:1", r#"{"tamper":true}"#]
        )
        .await,
        b":1\r\n"
      );
      assert_eq!(
        run_ok(&business, client, &["HSET", "group", "2", "1"]).await,
        b":1\r\n"
      );
      assert_eq!(
        run_ok(&business, client, &["DEL", &u_key, &b_key, &p_key, "group"]).await,
        b":2\r\n"
      );
      assert_eq!(run_ok(&business, client, &["FLUSHDB"]).await, b"+OK\r\n");
      assert_eq!(run_ok(&business, client, &["FLUSHALL"]).await, b"+OK\r\n");
    }

    // Management data remains completely intact after business writes and flushes.
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "usage:202612", "pg:1"]).await,
      bulk_reply(&manifest)
    );
    assert_eq!(
      run_ok(&fx.server, &mut reader, &["HGET", "bill:202612", "pg:1"]).await,
      bulk_reply(&bill)
    );
    assert_eq!(
      run_ok(
        &fx.server,
        &mut platform,
        &[
          "EVAL_RO",
          policy_lua,
          "3",
          "group",
          &g_grant_key,
          &g_user_key
        ]
      )
      .await,
      bulk_reply("30000")
    );

    // 4. Tenant org on Management plane cannot execute admin writes or scripts,
    // and platform cannot access arbitrary keys outside the admin schema.
    for cmd in [
      vec!["HSET", &u_key, "pg:1", "{}"],
      vec!["HSETNX", "group", "9", "99"],
      vec!["HDEL", &u_key, "pg:1"],
      vec!["SADD", &g_grant_key, "9"],
      vec!["SREM", &g_grant_key, "2"],
      vec!["EVAL", "return 1", "1", &u_key],
      vec!["EVAL_RO", "return 1", "1", "group"],
      vec!["SCRIPT", "LOAD", "return 1"],
    ] {
      assert!(
        run_ok(&fx.server, &mut reader, &cmd)
          .await
          .starts_with(b"-NOPERM"),
        "tenant cmd {cmd:?} must be denied"
      );
    }
    for cmd in [
      vec!["HSET", "arbitrary_key", "f", "v"],
      vec!["EVAL", "return 1", "1", "arbitrary_key"],
      vec!["SADD", "cpu:org:bad", "2"],
    ] {
      assert!(
        run_ok(&fx.server, &mut platform, &cmd)
          .await
          .starts_with(b"-NOPERM"),
        "non-admin key {cmd:?} must be denied"
      );
    }
  });
}
