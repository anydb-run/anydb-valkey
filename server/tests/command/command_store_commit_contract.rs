//! Lazy expiry of indexed hash documents through the server store.

use anydb_base::{DatabaseId, OrgId};
use anydb_kv_mock::MockCluster;

use crate::support::{
  cluster::{attach, new_cluster},
  command::{default_session, run_cmd, run_str, text},
  snapshot::{MockServer, ORG_ID, cluster_auth_nopass},
};

fn server_with_cluster() -> (MockServer, MockCluster) {
  let cluster = new_cluster();
  let auth = cluster_auth_nopass(&cluster, 1, 0);
  let server = attach(&cluster, auth, "valkey");
  (server, cluster)
}

fn raw_vector() -> Vec<u8> {
  let mut raw = Vec::with_capacity(8);
  for value in [1.0_f32, 2.0] {
    raw.extend_from_slice(&value.to_le_bytes());
  }
  raw
}

#[hio::test]
async fn lazy_expiry_clears_hash_and_vector_index_rows() {
  let (server, cluster) = server_with_cluster();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "hidx",
      "PREFIX",
      "1",
      "doc:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE hidx: {}", text(&out));
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"FT.CREATE",
      b"vidx",
      b"PREFIX",
      b"1",
      b"doc:",
      b"SCHEMA",
      b"vec",
      b"VECTOR",
      b"HNSW",
      b"6",
      b"TYPE",
      b"FLOAT32",
      b"DIM",
      b"2",
      b"DISTANCE_METRIC",
      b"L2",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE vidx: {}", text(&out));

  let raw = raw_vector();
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"HSET",
      b"doc:1",
      b"title",
      b"expireme",
      b"vec",
      raw.as_slice(),
    ],
  )
  .await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_str(&server, &mut session, &["PEXPIRE", "doc:1", "1000"]).await;
  assert_eq!(out, b":1\r\n");

  cluster.advance_physical_ms(2_000);
  let (out, _) = run_str(&server, &mut session, &["HGET", "doc:1", "title"]).await;
  assert_eq!(out, b"$-1\r\n", "expired hash must read as missing");

  // The read only deferred the cleanup; the GC drain must delete the metadata
  // and every index row in one transaction.
  let drained = server
    .drain_store_gc(OrgId::new(ORG_ID), DatabaseId::new(0), 16)
    .await;
  assert!(drained, "deferred expiry drain failed");

  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "expireme"]).await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "lazy expiry must remove the text index document, got {}",
    text(&out)
  );
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"FT.SEARCH",
      b"vidx",
      b"*=>[KNN 1 @vec $blob AS score]",
      b"PARAMS",
      b"2",
      b"blob",
      raw.as_slice(),
    ],
  )
  .await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "lazy expiry must remove the vector index document, got {}",
    text(&out)
  );
}

#[hio::test]
async fn lazy_expiry_clears_json_index_rows() {
  let (server, cluster) = server_with_cluster();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "jidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "jd:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE jidx: {}", text(&out));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "jd:1", "$", r#"{"title":"expirejson"}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["PEXPIRE", "jd:1", "1000"]).await;
  assert_eq!(out, b":1\r\n");

  cluster.advance_physical_ms(2_000);
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "jd:1", "$"]).await;
  assert_eq!(
    out, b"$-1\r\n",
    "expired JSON document must read as missing"
  );

  let drained = server
    .drain_store_gc(OrgId::new(ORG_ID), DatabaseId::new(0), 16)
    .await;
  assert!(drained, "deferred JSON expiry drain failed");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jidx", "expirejson"]).await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "lazy expiry must remove the JSON index document, got {}",
    text(&out)
  );
}
