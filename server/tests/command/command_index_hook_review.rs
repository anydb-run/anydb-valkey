//! Search-hook, cross-database COPY, ACL and FLUSHDB regressions.

use anydb_base::{DatabaseId, KeyspaceId, OrgId};
use anydb_kv::KeyspaceCodec;
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_server::AclPolicy;
use anydb_valkey_store::{ValkeyKeyspace, ValkeyStore};

use crate::support::{
  command::{default_session, run_cmd, run_str, text},
  snapshot::{MockServer, ORG_ID, auth_default_nopass, mock_server, server_data},
};

/// Builds a server together with the cluster and keyspace behind it.
fn mock_server_with_cluster() -> (MockServer, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let keyspace_id = KeyspaceId::new(1).expect("ks");
  let client = MockTiKvClient::new(cluster.clone(), KeyspaceCodec::new(keyspace_id, "valkey"));
  let keyspace = ValkeyKeyspace::new(keyspace_id, "valkey");
  let server = server_data(auth_default_nopass(), client, keyspace.clone());
  (server, cluster, keyspace)
}

fn policy(clause_li: &[&[u8]]) -> AclPolicy {
  let mut policy = AclPolicy::default();
  for clause in clause_li {
    policy.apply_clause(clause).expect("clause");
  }
  policy
}

fn vector<'a>(name: &'a str, field: &'a str) -> Vec<&'a [u8]> {
  vec![
    b"FT.CREATE".as_slice(),
    name.as_bytes(),
    b"ON".as_slice(),
    b"HASH",
    b"PREFIX",
    b"1",
    b"doc:",
    b"SCHEMA",
    field.as_bytes(),
    b"VECTOR",
    b"HNSW",
    b"6",
    b"TYPE",
    b"FLOAT32",
    b"DIM",
    b"2",
    b"DISTANCE_METRIC",
    b"L2",
  ]
}

fn raw_vector() -> Vec<u8> {
  let mut raw = Vec::with_capacity(8);
  for value in [1.0_f32, 2.0] {
    raw.extend_from_slice(&value.to_le_bytes());
  }
  raw
}

#[hio::test]
async fn copy_into_another_database_refreshes_the_target_index() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "kidx",
      "PREFIX",
      "1",
      "k:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["HSET", "k:1", "title", "move me"]).await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_str(&server, &mut session, &["SELECT", "1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "didx",
      "PREFIX",
      "1",
      "k:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["SELECT", "0"]).await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_str(&server, &mut session, &["COPY", "k:1", "k:2", "DB", "1"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "kidx", "move"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("k:1") && !reply.contains("k:2"),
    "a cross-database copy must not leak into the source index, got {reply}"
  );

  let (out, _) = run_str(&server, &mut session, &["SELECT", "1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "didx", "move"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("k:2"),
    "the copied destination must be indexed in its own database, got {reply}"
  );
}

#[hio::test]
async fn copy_db_is_denied_when_the_destination_database_is_out_of_scope() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(&server, &mut session, &["SET", "k:1", "v"]).await;
  assert_eq!(out, b"+OK\r\n");
  session.policy = policy(&[b"db=0"]);
  let (out, _) = run_str(&server, &mut session, &["COPY", "k:1", "k:2", "DB", "1"]).await;
  assert!(
    text(&out).starts_with("-NOPERM"),
    "a cross-database copy outside the ACL db scope must be denied, got {}",
    text(&out)
  );
  let (out, _) = run_str(&server, &mut session, &["COPY", "k:1", "k:2"]).await;
  assert_eq!(out, b":1\r\n");
}

#[hio::test]
async fn json_commands_check_every_key_position() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  session.policy = policy(&[b"~allowed:*"]);
  let (out, _) = run_str(&server, &mut session, &["JSON.SET", "denied", "$", "1"]).await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "allowed:j", "$", r#"{"a":1}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "denied", "$"]).await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.MGET", "denied", "allowed:j", "$"],
  )
  .await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.MSET", "allowed:j", "$.a", "2", "denied", "$.a", "3"],
  )
  .await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.DEBUG", "MEMORY", "allowed:j"],
  )
  .await;
  assert!(text(&out).starts_with(':'), "got {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["JSON.DEBUG", "MEMORY", "denied"]).await;
  assert!(text(&out).starts_with("-NOPERM"), "got {}", text(&out));
}

#[hio::test]
async fn every_vector_index_is_flushed_and_binary_params_roundtrip() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  for name in ["v1", "v2"] {
    let cmd = vector(name, "vec");
    let (out, _) = run_cmd(&server, &mut session, &cmd).await;
    assert_eq!(out, b"+OK\r\n", "FT.CREATE {name}: {}", text(&out));
  }
  let raw = raw_vector();
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"HSET", b"doc:1", b"vec", raw.as_slice()],
  )
  .await;
  assert_eq!(out, b":1\r\n");

  for name in ["v1", "v2"] {
    let query = b"*=>[KNN 1 @vec $blob AS score]";
    let (out, _) = run_cmd(
      &server,
      &mut session,
      &[
        b"FT.SEARCH",
        name.as_bytes(),
        query,
        b"PARAMS",
        b"2",
        b"blob",
        raw.as_slice(),
      ],
    )
    .await;
    let reply = text(&out);
    assert!(
      reply.starts_with("*3\r\n:1\r\n") && reply.contains("doc:1"),
      "index {name} must return the binary-vector document, got {reply}"
    );
  }

  let (out, _) = run_str(&server, &mut session, &["FLUSHDB"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT._LIST"]).await;
  assert_eq!(out, b"*0\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "v1", "*"]).await;
  assert!(
    text(&out).starts_with("-ERR"),
    "a flushed index must be gone, got {}",
    text(&out)
  );
}

/// Asserts one `FT.SEARCH` reply reports `total` hits and contains every key.
fn assert_search(out: &[u8], total: usize, key_li: &[&str]) {
  let reply = text(out);
  // Each hit contributes its key and its field array.
  assert!(
    reply.starts_with(&format!("*{}\r\n:{total}\r\n", total * 2 + 1)),
    "expected {total} hits, got {reply}"
  );
  for key in key_li {
    assert!(reply.contains(key), "missing {key} in {reply}");
  }
}

/// Builds one `HSET` argument list with more fields than an inline hash holds.
fn external_hash_arg(key: &str, title: &str) -> Vec<Vec<u8>> {
  let mut arg = vec![
    b"HSET".to_vec(),
    key.as_bytes().to_vec(),
    b"title".to_vec(),
    title.as_bytes().to_vec(),
    b"note".to_vec(),
    b"deepnote".to_vec(),
  ];
  for idx in 0..180 {
    arg.push(format!("f{idx:03}").into_bytes());
    arg.push(b"v".to_vec());
  }
  arg
}

#[hio::test]
async fn external_hash_copy_is_immediately_searchable() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "hidx",
      "PREFIX",
      "1",
      "h:",
      "SCHEMA",
      "title",
      "TEXT",
      "note",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE: {}", text(&out));
  let arg = external_hash_arg("h:1", "hashcopy");
  let arg_ref_li: Vec<&[u8]> = arg.iter().map(Vec::as_slice).collect();
  let (out, _) = run_cmd(&server, &mut session, &arg_ref_li).await;
  assert!(out.starts_with(b":"), "HSET failed: {}", text(&out));

  let (out, _) = run_str(&server, &mut session, &["COPY", "h:1", "h:2"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "hashcopy"]).await;
  assert_search(&out, 2, &["h:1", "h:2"]);

  // The same external hash copied across databases must index its destination.
  let (out, _) = run_str(&server, &mut session, &["SELECT", "1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "didx",
      "PREFIX",
      "1",
      "h:",
      "SCHEMA",
      "title",
      "TEXT",
      "note",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["SELECT", "0"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["COPY", "h:1", "h:2", "DB", "1"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["SELECT", "1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "didx", "hashcopy"]).await;
  assert_search(&out, 1, &["h:2"]);
}

#[hio::test]
async fn chunked_json_copy_is_immediately_searchable() {
  let server = mock_server();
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
      "j:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
      "$.body",
      "AS",
      "body",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE: {}", text(&out));
  // A document above the inline bound spans several chunk rows. Separators
  // keep every indexed token short enough for the full-text row codec.
  let mut body = "p ".repeat(35_000);
  body.push_str("chunkedtail");
  let doc = format!(r#"{{"title":"jsoncopy","body":"{body}"}}"#);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[b"JSON.SET", b"j:1", b"$", doc.as_bytes()],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "JSON.SET: {}", text(&out));

  let (out, _) = run_str(&server, &mut session, &["COPY", "j:1", "j:2"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jidx", "chunkedtail"]).await;
  assert_search(&out, 2, &["j:1", "j:2"]);

  let (out, _) = run_str(&server, &mut session, &["SELECT", "1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "qidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "j:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
      "$.body",
      "AS",
      "body",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["SELECT", "0"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["COPY", "j:1", "j:2", "DB", "1"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["SELECT", "1"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "qidx", "chunkedtail"]).await;
  assert_search(&out, 1, &["j:2"]);
}

#[hio::test]
async fn setnx_replaces_an_expired_indexed_hash() {
  let (server, cluster, keyspace) = mock_server_with_cluster();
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
  assert_eq!(out, b"+OK\r\n", "FT.CREATE: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["HSET", "doc:1", "title", "stale"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "stale"]).await;
  assert_search(&out, 1, &["doc:1"]);

  // The store clock starts at zero, so this absolute deadline is still in the
  // future for the writer but already past for the server's TSO clock.
  let client = MockTiKvClient::new(cluster, keyspace.codec().clone());
  let store = ValkeyStore::new(client, keyspace, OrgId::new(ORG_ID), DatabaseId::new(0))
    .expect("store")
    .with_clock(|| 0);
  assert!(store.pexpire(b"doc:1", 1_000).await.unwrap());

  let (out, _) = run_str(&server, &mut session, &["SETNX", "doc:1", "fresh"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["GET", "doc:1"]).await;
  assert_eq!(out, b"$5\r\nfresh\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "stale"]).await;
  assert_eq!(
    text(&out),
    "*1\r\n:0\r\n",
    "SETNX must clear the index of the expired key, got {}",
    text(&out)
  );
}

#[hio::test]
async fn chunked_json_partial_update_refreshes_search_index() {
  let server = mock_server();
  let mut session = default_session(&server, 12).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "jpidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "jp:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
      "$.body",
      "AS",
      "body",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE: {}", text(&out));
  let mut body = "word ".repeat(14_000);
  body.push_str("tailtoken");
  let doc = format!(
    r#"{{"title":"oldtoken","body":"{body}","pad":"{}"}}"#,
    "z".repeat(70_000)
  );
  let (out, _) = run_str(&server, &mut session, &["JSON.SET", "jp:1", "$", &doc]).await;
  assert_eq!(out, b"+OK\r\n", "JSON.SET: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jpidx", "oldtoken"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "initial document must be indexed: {}",
    text(&out)
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jpidx", "tailtoken"]).await;
  assert!(text(&out).starts_with("*3\r\n:1\r\n"));

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "jp:1", "$.title", r#""newtoken""#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jpidx", "oldtoken"]).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "replaced title must drop old token: {}",
    text(&out)
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jpidx", "newtoken"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "partial title update must be indexed: {}",
    text(&out)
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jpidx", "tailtoken"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "unchanged large body must stay indexed: {}",
    text(&out)
  );

  let (out, _) = run_str(&server, &mut session, &["JSON.DEL", "jp:1", "$.body"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jpidx", "tailtoken"]).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "deleted member must leave the index: {}",
    text(&out)
  );
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "jp:1", "$.title"]).await;
  assert!(text(&out).contains("newtoken"));
}
