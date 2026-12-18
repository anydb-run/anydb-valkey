use anydb_admin::usage::GapStatus;

use super::*;

#[hio::test]
async fn gap_status_rejects_zero_and_survives_publication() {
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
  let shop = receipt(42, "pg", 9, "shop");

  for gap in [GapStatus::Missing, GapStatus::Unconfirmed] {
    let zero = Usage {
      as_of_ms: stamp,
      cpu_us: 0,
      storage_byte: 0,
      storage_byte_day: 0,
      gap,
    };
    assert!(matches!(
      publish(&publisher, &directory, &shop, month, &[(7, zero)]).await,
      Err(Error::Snapshot)
    ));
    assert!(
      admin
        .hget::<String>(&format!("usage:42:{month}"), "pg:9")
        .await
        .unwrap()
        .is_none()
    );
  }

  // A missing interval with confirmed non-zero storage keeps its status.
  let missing = Usage {
    as_of_ms: stamp,
    cpu_us: 10,
    storage_byte: 5,
    storage_byte_day: 100,
    gap: GapStatus::Missing,
  };
  assert!(
    publish(&publisher, &directory, &shop, month, &[(7, missing)])
      .await
      .unwrap()
  );
  let row = reader
    .usage(Scope { month, user: None }.query("pg", 9))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(row.usage.expect("confirmed row").gap, GapStatus::Missing);
  let raw = admin
    .hget::<String>(&format!("usage:42:{month}"), "pg:9")
    .await
    .unwrap()
    .unwrap();
  assert!(raw.contains("\"gap\":\"missing\""), "{raw}");
  let detail = admin
    .hget::<String>(&format!("usage:42:{month}:user:7"), "pg:9")
    .await
    .unwrap()
    .unwrap();
  assert!(detail.contains("\"gap\":\"missing\""), "{detail}");

  let other = receipt(42, "pg", 10, "free");
  let confirmed_zero = Usage {
    as_of_ms: stamp,
    cpu_us: 0,
    storage_byte: 0,
    storage_byte_day: 0,
    gap: GapStatus::Confirmed,
  };
  assert!(
    publish(
      &publisher,
      &directory,
      &other,
      month,
      &[(7, confirmed_zero)]
    )
    .await
    .unwrap()
  );
}
