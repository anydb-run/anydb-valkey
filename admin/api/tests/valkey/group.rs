use super::*;

#[hio::test]
async fn group_policy() {
  let server = Server::start().await;
  let admin = server.admin().await;
  assert!(matches!(admin.set_group(0, 1000).await, Err(Error::Group)));
  assert_eq!(admin.cpu_ms(Some((42, 7))).await.unwrap(), 1_000);
  assert!(matches!(admin.set_group(4, 0).await, Err(Error::Budget)));
  assert!(matches!(
    admin.grant_group(42, 999).await,
    Err(Error::Group)
  ));
  assert!(matches!(
    admin.add_user_group(42, 7, 2).await,
    Err(Error::NotGranted)
  ));
  assert!(admin.grant_group(42, 2).await.unwrap());
  assert_eq!(admin.smember_li::<u32>("cpu:org:42").await.unwrap(), [2]);
  admin.grant_group(42, 1).await.unwrap();
  assert!(admin.add_user_group(42, 7, 1).await.unwrap());
  assert!(admin.add_user_group(42, 7, 2).await.unwrap());
  assert!(!admin.add_user_group(42, 7, 2).await.unwrap());
  assert_eq!(admin.cpu_ms(Some((42, 7))).await.unwrap(), 30_000);
  assert_eq!(admin.cpu_ms(Some((42, 8))).await.unwrap(), 1_000);
  admin.set_group(2, 500).await.unwrap();
  admin.init().await.unwrap();
  assert_eq!(admin.hget::<u32>("group", 2).await.unwrap(), Some(500));
  assert_eq!(admin.cpu_ms(Some((42, 7))).await.unwrap(), 1_000);
  assert!(admin.revoke_group(42, 2).await.unwrap());
  assert_eq!(admin.cpu_ms(Some((42, 7))).await.unwrap(), 1_000);
  assert!(admin.remove_user_group(42, 7, 2).await.unwrap());
  admin.grant_group(42, 2).await.unwrap();
  let groups: Vec<u32> = admin
    .sinter(&["cpu:org:42", "cpu:user:42:7"])
    .await
    .unwrap();
  assert_eq!(groups, [1]);
  admin.set_group(1, 100).await.unwrap();
  admin.init().await.unwrap();
  assert_eq!(admin.cpu_ms(Some((42, 7))).await.unwrap(), 100);
  assert_eq!(admin.cpu_ms(Some((42, 8))).await.unwrap(), 100);
}

#[hio::test]
async fn group_membership_add_is_atomic_with_grant_revocation() {
  let server = Server::start_with_race(true).await;
  let admin = connect(server.conf(), "platform", b"local-only")
    .await
    .unwrap();
  admin.init().await.unwrap();
  bind_org(&server, &admin, ORG_LOGIN, 42, b"only-42").await;
  admin.grant_group(42, 2).await.unwrap();
  admin.grant_group(42, 1).await.unwrap();

  // Revocation commits first: the add must fail and leave no hidden selection.
  assert!(matches!(
    admin.add_user_group(42, 7, 2).await,
    Err(Error::NotGranted)
  ));
  assert!(
    !admin
      .smember_li::<u32>("cpu:user:42:7")
      .await
      .unwrap()
      .contains(&2)
  );
  admin.grant_group(42, 2).await.unwrap();
  assert!(
    admin
      .sinter::<u32, _>(&["cpu:org:42", "cpu:user:42:7"])
      .await
      .unwrap()
      .is_empty()
  );

  // A legal add that committed first stays effective, disappears when the
  // grant is revoked, and returns after the grant is restored.
  assert!(admin.add_user_group(42, 7, 2).await.unwrap());
  assert!(!admin.add_user_group(42, 7, 2).await.unwrap());
  assert_eq!(
    admin
      .sinter::<u32, _>(&["cpu:org:42", "cpu:user:42:7"])
      .await
      .unwrap(),
    [2]
  );
  assert!(admin.revoke_group(42, 2).await.unwrap());
  assert!(
    admin
      .sinter::<u32, _>(&["cpu:org:42", "cpu:user:42:7"])
      .await
      .unwrap()
      .is_empty()
  );
  admin.grant_group(42, 2).await.unwrap();
  assert_eq!(
    admin
      .sinter::<u32, _>(&["cpu:org:42", "cpu:user:42:7"])
      .await
      .unwrap(),
    [2]
  );
}

#[hio::test]
async fn enforce_acl_without_sdk() {
  let server = Server::start().await;
  let admin = server.admin().await;
  assert!(matches!(
    connect(server.conf(), ORG_LOGIN, b"").await,
    Err(Error::Credential)
  ));
  assert!(connect(server.conf(), ORG_LOGIN, b"wrong").await.is_err());
  let raw = server
    .conf()
    .user(ORG_LOGIN)
    .passwd(b"only-42")
    .connect()
    .await
    .unwrap();
  for result in [
    raw.hset("group", 2, 100).await,
    raw.sadd("cpu:org:42", 2).await,
    raw.sadd("cpu:user:42:7", 2).await,
    raw.srem("cpu:user:42:7", 2).await,
    raw.sadd("cpu:user:420:7", 2).await,
    raw.hset("usage:42:202612", "pg:1", "fake").await,
    raw.sadd("usage:42:202612", "fake").await,
  ] {
    assert!(matches!(result, Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm));
  }
  assert!(
    matches!(raw.hget::<String>("usage:420:202612", "pg:1").await,
    Err(ValkeyError::Server(e)) if e.kind == ErrKind::NoPerm)
  );
  assert!(raw.select_db(1).await.is_err());
  assert!(raw.hget::<String>("usage:42:202612", "pg:1").await.is_err());
  for denied in [
    raw.hget::<String>("group", "1").await.map(|_| ()),
    raw.smember_li::<String>("cpu:org:42").await.map(|_| ()),
    raw.sismember("cpu:org:42", "2").await.map(|_| ()),
    raw
      .sinter::<u32, _>(&["cpu:org:42", "cpu:user:42:7"])
      .await
      .map(|_| ()),
  ] {
    assert!(
      matches!(denied, Err(ValkeyError::Server(ref e)) if e.kind == ErrKind::NoPerm),
      "{denied:?}"
    );
  }
  assert!(raw.hget::<String>("org", "42").await.unwrap().is_some());
  admin
    .rotate_org_account(&OrgIdentity::new(42, ORG_LOGIN), b"rotated")
    .await
    .unwrap();
  // The old connection is dropped after rotating the credential.
  assert!(raw.hget::<String>("org", "42").await.is_err());
  assert!(raw.smember_li::<String>("cpu:org:42").await.is_err());
  assert!(connect(server.conf(), ORG_LOGIN, b"only-42").await.is_err());
  connect(server.conf(), ORG_LOGIN, b"rotated").await.unwrap();
}
