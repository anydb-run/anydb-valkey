//! Raw `FT.AGGREGATE` option parsing: `PARAMS`, `DIALECT`, `SCORER`,
//! `ADDSCORES`, KNN aggregation and cursor parameter persistence.

use anydb_valkey_server::ValkeySession;

use crate::support::{
  command::{default_session, run_cmd, run_str, text},
  snapshot::{MockServer, mock_server},
};

fn blob(value_li: &[f32]) -> Vec<u8> {
  value_li
    .iter()
    .flat_map(|value| value.to_le_bytes())
    .collect()
}

async fn create_vector_index(server: &MockServer, session: &mut ValkeySession) {
  let (out, _) = run_str(
    server,
    session,
    &[
      "FT.CREATE",
      "vidx",
      "ON",
      "HASH",
      "PREFIX",
      "1",
      "doc:",
      "SCHEMA",
      "title",
      "TEXT",
      "price",
      "NUMERIC",
      "vec",
      "VECTOR",
      "HNSW",
      "6",
      "TYPE",
      "FLOAT32",
      "DIM",
      "2",
      "DISTANCE_METRIC",
      "L2",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  for (id, title, price, vec) in [
    (1, "alpha", "10", [1.0_f32, 0.0]),
    (2, "beta", "20", [5.0, 0.0]),
    (3, "gamma", "30", [9.0, 0.0]),
  ] {
    let raw = blob(&vec);
    let (out, _) = run_cmd(
      server,
      session,
      &[
        b"HSET",
        format!("doc:{id}").as_bytes(),
        b"title",
        title.as_bytes(),
        b"price",
        price.as_bytes(),
        b"vec",
        raw.as_slice(),
      ],
    )
    .await;
    assert_eq!(out, b":3\r\n");
  }
}

#[hio::test]
async fn aggregate_binds_binary_params_and_query_options() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  create_vector_index(&server, &mut session).await;

  let raw = blob(&[10.0, 0.0]);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"FT.AGGREGATE",
      b"vidx",
      b"*=>[KNN 2 @vec $blob AS dist]",
      b"PARAMS",
      b"2",
      b"blob",
      raw.as_slice(),
      b"LOAD",
      b"2",
      b"@title",
      b"@dist",
      b"DIALECT",
      b"4",
      b"SCORER",
      b"BM25STD",
      b"ADDSCORES",
    ],
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:2\r\n"),
    "expected two KNN rows, got {reply}"
  );
  assert!(reply.contains("dist"), "distance field missing: {reply}");
  assert!(
    reply.contains("__score"),
    "ADDSCORES field missing: {reply}"
  );
  let gamma = reply.find("gamma").expect("gamma row expected");
  let beta = reply.find("beta").expect("beta row expected");
  assert!(gamma < beta, "KNN rows must follow distance order: {reply}");

  // Numeric query parameters survive the raw option splitter.
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.AGGREGATE",
      "vidx",
      "@price:[$min $max]",
      "PARAMS",
      "4",
      "min",
      "15",
      "max",
      "35",
      "SORTBY",
      "2",
      "@price",
      "ASC",
      "LOAD",
      "1",
      "@title",
    ],
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:2\r\n"),
    "expected two numeric range rows, got {reply}"
  );
  let beta = reply.find("beta").expect("beta row expected");
  let gamma = reply.find("gamma").expect("gamma row expected");
  assert!(beta < gamma, "rows must follow SORTBY price: {reply}");

  // Text parameters substitute into query terms.
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.AGGREGATE",
      "vidx",
      "@title:$term",
      "PARAMS",
      "2",
      "term",
      "beta",
      "LOAD",
      "1",
      "@title",
    ],
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*2\r\n:1\r\n") && reply.contains("beta"),
    "text parameter must bind the query term: {reply}"
  );

  for (args, needle) in [
    (vec!["FT.AGGREGATE", "vidx", "*", "DIALECT", "1"], "DIALECT"),
    (
      vec!["FT.AGGREGATE", "vidx", "*", "SCORER", "BOGUS"],
      "SCORER",
    ),
    (
      vec!["FT.AGGREGATE", "vidx", "*", "UNKNOWN"],
      "unknown stage",
    ),
    (
      vec!["FT.AGGREGATE", "vidx", "*", "PARAMS", "3", "a", "1", "b"],
      "ERR",
    ),
    (vec!["FT.AGGREGATE", "vidx", "*", "PARAMS", "2", "a"], "ERR"),
  ] {
    let (out, _) = run_str(&server, &mut session, &args).await;
    let reply = text(&out);
    assert!(
      reply.starts_with("-ERR") && reply.contains(needle),
      "expected error containing `{needle}`, got {reply}"
    );
  }

  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.AGGREGATE", "vidx", "*=>[KNN 1 @vec $missing AS dist]"],
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("-ERR") && reply.contains("missing"),
    "missing KNN parameter must fail clearly: {reply}"
  );

  // A pipeline field literally named `PARAMS` is a payload, not the clause.
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.AGGREGATE",
      "vidx",
      "*",
      "GROUPBY",
      "1",
      "PARAMS",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
    ],
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*2\r\n:1\r\n") && reply.contains("cnt"),
    "GROUPBY field named PARAMS must not be swallowed: {reply}"
  );
}

#[hio::test]
async fn aggregate_withcursor_keeps_params_across_pages() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "pidx",
      "ON",
      "HASH",
      "PREFIX",
      "1",
      "p:",
      "SCHEMA",
      "title",
      "TEXT",
      "price",
      "NUMERIC",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  for (id, title, price) in [(1, "one", "10"), (2, "two", "20"), (3, "three", "30")] {
    let (out, _) = run_str(
      &server,
      &mut session,
      &["HSET", &format!("p:{id}"), "title", title, "price", price],
    )
    .await;
    assert_eq!(out, b":2\r\n");
  }

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.AGGREGATE",
      "pidx",
      "@price:[$min $max]",
      "PARAMS",
      "4",
      "min",
      "5",
      "max",
      "35",
      "SORTBY",
      "2",
      "@price",
      "ASC",
      "WITHCURSOR",
      "COUNT",
      "1",
    ],
  )
  .await;
  let first = text(&out);
  assert!(
    first.starts_with("*3\r\n:1\r\n") && first.contains("one"),
    "first cursor page missing expected row: {first}"
  );
  let cursor = first
    .trim_end()
    .rsplit(':')
    .next()
    .and_then(|raw| raw.parse::<u64>().ok())
    .expect("cursor id in reply");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CURSOR",
      "READ",
      "pidx",
      &cursor.to_string(),
      "COUNT",
      "2",
    ],
  )
  .await;
  let second = text(&out);
  assert!(
    second.starts_with("*3\r\n:2\r\n") && second.contains("two") && second.contains("three"),
    "cursor read must retain numeric params: {second}"
  );
}

#[hio::test]
async fn aggregate_knn_withcursor_keeps_binary_param_across_pages() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  create_vector_index(&server, &mut session).await;

  let raw = blob(&[10.0, 0.0]);
  let (out, _) = run_cmd(
    &server,
    &mut session,
    &[
      b"FT.AGGREGATE",
      b"vidx",
      b"*=>[KNN 3 @vec $blob AS dist]",
      b"PARAMS",
      b"2",
      b"blob",
      raw.as_slice(),
      b"LOAD",
      b"2",
      b"@title",
      b"@dist",
      b"WITHCURSOR",
      b"COUNT",
      b"1",
    ],
  )
  .await;
  let first = text(&out);
  assert!(
    first.starts_with("*3\r\n:1\r\n") && first.contains("gamma"),
    "first KNN cursor page must hold the nearest row: {first}"
  );
  let cursor = first
    .trim_end()
    .rsplit(':')
    .next()
    .and_then(|raw| raw.parse::<u64>().ok())
    .expect("cursor id in reply");
  let cursor_arg = cursor.to_string();
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.CURSOR", "READ", "vidx", &cursor_arg, "COUNT", "1"],
  )
  .await;
  let middle = text(&out);
  assert!(
    middle.starts_with("*3\r\n:1\r\n") && middle.contains("beta"),
    "second KNN cursor page must follow the binary param order: {middle}"
  );
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.CURSOR", "READ", "vidx", &cursor_arg, "COUNT", "1"],
  )
  .await;
  let last = text(&out);
  assert!(
    last.starts_with("*2\r\n:1\r\n") && last.contains("alpha"),
    "final KNN cursor page must be exhausted after alpha: {last}"
  );
}
