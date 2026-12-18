use super::*;

async fn raw_org_session(server: &Server, login: &str, password: &[u8]) -> Client {
  server
    .conf()
    .user(login)
    .passwd(password)
    .connect()
    .await
    .unwrap()
}

async fn frozen_marker(admin: &Client, login: &str) -> Option<String> {
  admin.hget::<String>("account:frozen", login).await.unwrap()
}

#[hio::test]
async fn account_lifecycle_disconnects_and_keeps_history() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  server.bind(ORG_LOGIN, 42);
  let identity = OrgIdentity::new(42, ORG_LOGIN);
  admin.open_org_account(&identity, b"first").await.unwrap();
  let reader = org_connect(server.conf(), ORG_LOGIN, 42, b"first")
    .await
    .unwrap();
  let old = raw_org_session(&server, ORG_LOGIN, b"first").await;
  assert!(old.hget::<String>("org", "42").await.unwrap().is_some());

  admin
    .rotate_org_account(&identity, b"second")
    .await
    .unwrap();
  assert!(old.hget::<String>("org", "42").await.is_err());
  assert!(
    reader
      .listing(Scope {
        month: 202612,
        user: None
      })
      .await
      .is_err()
  );
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"first")
      .await
      .is_err()
  );
  let current = raw_org_session(&server, ORG_LOGIN, b"second").await;
  assert!(current.hget::<String>("org", "42").await.unwrap().is_some());

  // Rotation retries are idempotent and keep the new credential usable.
  admin
    .rotate_org_account(&identity, b"second")
    .await
    .unwrap();
  let current = raw_org_session(&server, ORG_LOGIN, b"second").await;
  assert!(current.hget::<String>("org", "42").await.unwrap().is_some());

  admin.hset("usage:42:202612", "pg:1", "{}").await.unwrap();
  admin.hset("bill:42:202612", "pg:1", "{}").await.unwrap();
  admin.hset("payment:42:202612", "tx-1", "{}").await.unwrap();

  admin.revoke_org_account(&identity).await.unwrap();
  assert!(current.hget::<String>("org", "42").await.is_err());
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"second")
      .await
      .is_err()
  );
  admin.revoke_org_account(&identity).await.unwrap();

  admin.delete_org_account(&identity).await.unwrap();
  admin.delete_org_account(&identity).await.unwrap();
  assert!(admin.acl_get_user(ORG_LOGIN).await.unwrap().is_none());
  assert_eq!(
    admin
      .hget::<String>("usage:42:202612", "pg:1")
      .await
      .unwrap()
      .as_deref(),
    Some("{}")
  );
  assert_eq!(
    admin
      .hget::<String>("bill:42:202612", "pg:1")
      .await
      .unwrap()
      .as_deref(),
    Some("{}")
  );
  assert_eq!(
    admin
      .hget::<String>("payment:42:202612", "tx-1")
      .await
      .unwrap()
      .as_deref(),
    Some("{}")
  );
}

#[hio::test]
async fn account_rejects_wrong_org_reserved_and_unknown_logins() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  server.bind(ORG_LOGIN, 42);
  server.register_org(43, "org-43");
  let identity = OrgIdentity::new(42, ORG_LOGIN);
  admin.open_org_account(&identity, b"first").await.unwrap();
  assert!(matches!(
    admin
      .open_org_account(&OrgIdentity::new(999, ORG_LOGIN), b"first")
      .await,
    Err(Error::Org)
  ));
  assert!(matches!(
    admin
      .open_org_account(&OrgIdentity::new(0, ORG_LOGIN), b"first")
      .await,
    Err(Error::Id)
  ));
  assert!(matches!(
    admin
      .open_org_account(&OrgIdentity::new(42, "platform"), b"first")
      .await,
    Err(Error::Account)
  ));
  assert!(matches!(
    admin
      .rotate_org_account(&OrgIdentity::new(42, "missing"), b"next")
      .await,
    Err(Error::Account)
  ));
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 43, b"first")
      .await
      .is_err()
  );
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"wrong")
      .await
      .is_err()
  );
  admin
    .delete_org_account(&OrgIdentity::new(42, "missing"))
    .await
    .unwrap();
  admin
    .revoke_org_account(&OrgIdentity::new(42, "missing"))
    .await
    .unwrap();
}

#[hio::test]
async fn same_name_rebuild_does_not_inherit_auth_or_usage() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  server.register_org(42, "shared");
  server.bind(ORG_LOGIN, 42);
  admin
    .open_org_account(&OrgIdentity::new(42, ORG_LOGIN), b"old-pass")
    .await
    .unwrap();
  admin.hset("usage:42:202612", "pg:1", "{}").await.unwrap();
  admin.hset("bill:42:202612", "pg:1", "{}").await.unwrap();
  admin
    .delete_org_account(&OrgIdentity::new(42, ORG_LOGIN))
    .await
    .unwrap();

  server.register_org(43, "shared");
  server.rebind(ORG_LOGIN, 43);
  let rebuilt = OrgIdentity::new(43, ORG_LOGIN);
  admin.open_org_account(&rebuilt, b"new-pass").await.unwrap();
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 43, b"old-pass")
      .await
      .is_err()
  );
  let reader = org_connect(server.conf(), ORG_LOGIN, 43, b"new-pass")
    .await
    .unwrap();
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"new-pass")
      .await
      .is_err()
  );
  let scope = Scope {
    month: 202612,
    user: None,
  };
  assert!(reader.usage(scope.query("pg", 1)).await.unwrap().is_none());
  assert_eq!(
    admin
      .hget::<String>("usage:42:202612", "pg:1")
      .await
      .unwrap()
      .as_deref(),
    Some("{}")
  );
  assert_eq!(
    admin
      .hget::<String>("bill:42:202612", "pg:1")
      .await
      .unwrap()
      .as_deref(),
    Some("{}")
  );
}

#[hio::test]
async fn stop_freezes_and_resume_never_unbans_disabled_accounts() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  server.bind_dir(17, 42, 42);
  server.bind(ORG_LOGIN, 42);
  let identity = OrgIdentity::new(42, ORG_LOGIN);
  admin.open_org_account(&identity, b"pass").await.unwrap();
  admin.hset("usage:42:202612", "pg:1", "{}").await.unwrap();
  let old = raw_org_session(&server, ORG_LOGIN, b"pass").await;
  assert!(old.hget::<String>("org", "42").await.unwrap().is_some());

  assert_eq!(admin.stop_org_account(17, 42, &identity).await.unwrap(), 42);
  assert!(old.hget::<String>("org", "42").await.is_err());
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"pass")
      .await
      .is_err()
  );
  // Restore refuses while the organization is suspended.
  assert!(matches!(
    admin.restore_org_account(&identity).await,
    Err(Error::Org)
  ));
  assert!(matches!(
    admin
      .stop_org_account(17, 42, &OrgIdentity::new(43, ORG_LOGIN))
      .await,
    Err(Error::Org)
  ));

  assert_eq!(
    admin.resume_org_account(17, 42, &identity).await.unwrap(),
    42
  );
  let restored = raw_org_session(&server, ORG_LOGIN, b"pass").await;
  assert!(
    restored
      .hget::<String>("org", "42")
      .await
      .unwrap()
      .is_some()
  );
  assert_eq!(
    admin
      .hget::<String>("usage:42:202612", "pg:1")
      .await
      .unwrap()
      .as_deref(),
    Some("{}")
  );

  // A personally revoked account stays disabled across stop and resume.
  admin.revoke_org_account(&identity).await.unwrap();
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"pass")
      .await
      .is_err()
  );
  assert_eq!(admin.stop_org_account(17, 42, &identity).await.unwrap(), 42);
  assert_eq!(
    admin.resume_org_account(17, 42, &identity).await.unwrap(),
    42
  );
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"pass")
      .await
      .is_err()
  );
  assert!(matches!(
    admin
      .stop_org_account(17, 42, &OrgIdentity::new(0, ORG_LOGIN))
      .await,
    Err(Error::Id)
  ));
  assert!(matches!(
    admin.stop_org_account(0, 42, &identity).await,
    Err(Error::Id)
  ));
}

#[hio::test]
async fn personally_disabled_account_stays_disabled_and_marker_not_inherited() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  server.register_org(42, "shared");
  server.bind_dir(17, 42, 42);
  server.bind(ORG_LOGIN, 42);
  let identity = OrgIdentity::new(42, ORG_LOGIN);
  admin.open_org_account(&identity, b"pass").await.unwrap();

  // A personal ACL off keeps the password but is not a freeze marker.
  admin.acl_set_user_raw(ORG_LOGIN, &["off"]).await.unwrap();
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"pass")
      .await
      .is_err()
  );
  assert_eq!(admin.stop_org_account(17, 42, &identity).await.unwrap(), 42);
  assert_eq!(frozen_marker(&admin, ORG_LOGIN).await, None);
  assert_eq!(
    admin.resume_org_account(17, 42, &identity).await.unwrap(),
    42
  );
  assert!(frozen_marker(&admin, ORG_LOGIN).await.is_none());
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"pass")
      .await
      .is_err()
  );

  admin.open_org_account(&identity, b"pass").await.unwrap();
  admin.freeze_org_account(&identity).await.unwrap();
  assert_eq!(
    frozen_marker(&admin, ORG_LOGIN).await.as_deref(),
    Some("42")
  );
  admin.delete_org_account(&identity).await.unwrap();
  assert!(frozen_marker(&admin, ORG_LOGIN).await.is_none());

  server.register_org(43, "shared");
  server.rebind(ORG_LOGIN, 43);
  // A stale marker from the deleted organization must not survive reopening.
  admin.hset("account:frozen", ORG_LOGIN, "42").await.unwrap();
  let rebuilt = OrgIdentity::new(43, ORG_LOGIN);
  admin.open_org_account(&rebuilt, b"new-pass").await.unwrap();
  assert!(frozen_marker(&admin, ORG_LOGIN).await.is_none());
  admin.acl_set_user_raw(ORG_LOGIN, &["off"]).await.unwrap();
  server.bind_dir(18, 1, 43);
  admin.stop_org_account(18, 1, &rebuilt).await.unwrap();
  admin.resume_org_account(18, 1, &rebuilt).await.unwrap();
  assert!(frozen_marker(&admin, ORG_LOGIN).await.is_none());
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 43, b"new-pass")
      .await
      .is_err()
  );
}

#[hio::test]
async fn freeze_rotate_and_restore_with_marker_are_idempotent() {
  let server = Server::start().await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  server.bind(ORG_LOGIN, 42);
  let identity = OrgIdentity::new(42, ORG_LOGIN);
  admin.open_org_account(&identity, b"first").await.unwrap();

  admin.freeze_org_account(&identity).await.unwrap();
  assert_eq!(
    frozen_marker(&admin, ORG_LOGIN).await.as_deref(),
    Some("42")
  );
  admin.freeze_org_account(&identity).await.unwrap();
  assert_eq!(
    frozen_marker(&admin, ORG_LOGIN).await.as_deref(),
    Some("42")
  );
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"first")
      .await
      .is_err()
  );

  admin
    .rotate_org_account(&identity, b"second")
    .await
    .unwrap();
  assert_eq!(
    frozen_marker(&admin, ORG_LOGIN).await.as_deref(),
    Some("42")
  );
  assert!(
    org_connect(server.conf(), ORG_LOGIN, 42, b"second")
      .await
      .is_err()
  );

  admin.restore_org_account(&identity).await.unwrap();
  assert!(frozen_marker(&admin, ORG_LOGIN).await.is_none());
  admin.restore_org_account(&identity).await.unwrap();
  assert!(frozen_marker(&admin, ORG_LOGIN).await.is_none());
  let restored = raw_org_session(&server, ORG_LOGIN, b"second").await;
  assert!(
    restored
      .hget::<String>("org", "42")
      .await
      .unwrap()
      .is_some()
  );
}
