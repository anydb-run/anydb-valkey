//! End-to-end RESP suites for the `JSON.*` and `FT.*` command families.

use crate::support::{
  command::{default_session, run_str, text},
  snapshot::mock_server,
};

/// Returns the net exact storage byte change recorded by one command.
fn take_net_byte(session: &mut anydb_valkey_server::ValkeySession) -> i128 {
  session
    .take_storage_transition_li()
    .iter()
    .map(|transition| {
      let before = transition
        .before
        .map_or(0, |object| i128::from(object.byte));
      let after = transition.after.map_or(0, |object| i128::from(object.byte));
      after - before
    })
    .sum()
}

#[hio::test]
async fn json_document_family_and_storage_bytes() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  let _ = session.take_storage_transition_li();
  let doc = r#"{"name":"ada","age":30,"ok":true,"tags":["a","b"],"nested":{"x":1}}"#;
  let (out, _) = run_str(&server, &mut session, &["JSON.SET", "j", "$", doc]).await;
  assert_eq!(out, b"+OK\r\n");
  assert!(
    take_net_byte(&mut session) > 0,
    "JSON.SET must report created storage bytes"
  );

  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "j", "$.name"]).await;
  assert_eq!(text(&out), "$5\r\n\"ada\"\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.TYPE", "j", "$.name"]).await;
  assert_eq!(text(&out), "*1\r\n$6\r\nstring\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.STRLEN", "j", "$.name"]).await;
  assert_eq!(text(&out), "*1\r\n:3\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.STRAPPEND", "j", "$.name", "!"],
  )
  .await;
  assert_eq!(out, b":4\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.NUMINCRBY", "j", "$.age", "2"],
  )
  .await;
  assert_eq!(text(&out), "$2\r\n32\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.NUMMULTBY", "j", "$.age", "2"],
  )
  .await;
  assert_eq!(text(&out), "$2\r\n64\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.TOGGLE", "j", "$.ok"]).await;
  assert_eq!(out, b":0\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.ARRAPPEND", "j", "$.tags", "\"c\""],
  )
  .await;
  assert_eq!(out, b":3\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.ARRINDEX", "j", "$.tags", "\"b\""],
  )
  .await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.ARRLEN", "j", "$.tags"]).await;
  assert_eq!(text(&out), "*1\r\n:3\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.ARRINSERT", "j", "$.tags", "1", "\"z\""],
  )
  .await;
  assert_eq!(out, b":4\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.ARRPOP", "j", "$.tags", "0"]).await;
  assert_eq!(text(&out), "$3\r\n\"a\"\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.ARRTRIM", "j", "$.tags", "0", "1"],
  )
  .await;
  assert_eq!(out, b":2\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.OBJKEYS", "j", "$.nested"]).await;
  assert_eq!(text(&out), "*1\r\n*1\r\n$1\r\nx\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.OBJLEN", "j", "$"]).await;
  assert_eq!(text(&out), "*1\r\n:5\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.RESP", "j", "$.ok"]).await;
  assert_eq!(text(&out), "*1\r\n+false\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.DEBUG", "MEMORY", "j", "$"]).await;
  let memory = text(&out);
  assert!(
    memory.starts_with(':') && memory != ":0\r\n",
    "JSON.DEBUG MEMORY must report a positive size, got {memory}"
  );

  let (out, _) = run_str(&server, &mut session, &["JSON.DEBUG", "DEPTH", "j", "$"]).await;
  assert_eq!(out, b":2\r\n");

  let (out, _) = run_str(&server, &mut session, &["JSON.DEBUG", "FIELDS", "j", "$"]).await;
  let fields = text(&out);
  assert!(
    fields.starts_with(':') && fields != ":0\r\n",
    "JSON.DEBUG FIELDS must report fields, got {fields}"
  );

  let (out, _) = run_str(&server, &mut session, &["JSON.CLEAR", "j", "$.tags"]).await;
  assert_eq!(out, b":1\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.MERGE", "j", "$", r#"{"extra":true}"#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.MSET", "m1", "$", r#"{"a":1}"#, "m1", "$.b", "2"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.MGET", "m1", "missing", "$.b"],
  )
  .await;
  assert_eq!(text(&out), "*2\r\n$1\r\n2\r\n$-1\r\n");

  let _ = session.take_storage_transition_li();
  let (out, _) = run_str(&server, &mut session, &["JSON.DEL", "j"]).await;
  assert_eq!(out, b":1\r\n");
  assert!(
    take_net_byte(&mut session) < 0,
    "JSON.DEL must report removed storage bytes"
  );

  let (out, _) = run_str(&server, &mut session, &["JSON.FORGET", "m1", "$.a"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["EXISTS", "j"]).await;
  assert_eq!(out, b":0\r\n");
}

#[hio::test]
async fn search_hash_index_tracks_protocol_writes() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "hidx",
      "ON",
      "HASH",
      "PREFIX",
      "1",
      "doc:",
      "SCHEMA",
      "title",
      "TEXT",
      "year",
      "NUMERIC",
      "color",
      "TAG",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "HSET",
      "doc:1",
      "title",
      "hello world",
      "year",
      "2027",
      "color",
      "red",
    ],
  )
  .await;
  assert_eq!(out, b":3\r\n");

  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "hello"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n"),
    "indexed hash must be searchable, got {reply}"
  );
  assert!(reply.contains("doc:1"), "hit key expected, got {reply}");
  assert!(
    reply.contains("title"),
    "projected field expected, got {reply}"
  );

  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.SEARCH", "hidx", "*", "LIMIT", "0", "10"],
  )
  .await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "star query must return the document"
  );

  let (out, _) = run_str(
    &server,
    &mut session,
    &["HSET", "doc:1", "title", "updated value"],
  )
  .await;
  assert_eq!(out, b":0\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "hello"]).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "updated title must leave the old term unindexed"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "updated"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "updated title must be searchable"
  );

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.AGGREGATE",
      "hidx",
      "*",
      "GROUPBY",
      "1",
      "@color",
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
    reply.starts_with("*2\r\n:1\r\n"),
    "aggregate must return one group, got {reply}"
  );
  assert!(reply.contains("red"), "group key expected, got {reply}");
  assert!(reply.contains("cnt"), "reducer alias expected, got {reply}");

  let (out, _) = run_str(&server, &mut session, &["FT.INFO", "hidx"]).await;
  let info = text(&out);
  assert!(info.contains("index_name"), "FT.INFO lacks index_name");
  assert!(info.contains("hidx"), "FT.INFO lacks the index name");
  assert!(info.contains("num_docs"), "FT.INFO lacks num_docs");

  let (out, _) = run_str(&server, &mut session, &["FT._LIST"]).await;
  assert_eq!(text(&out), "*1\r\n$4\r\nhidx\r\n");

  let (out, _) = run_str(&server, &mut session, &["FT.EXPLAIN", "hidx", "updated"]).await;
  assert!(
    out.starts_with(b"$"),
    "FT.EXPLAIN must return a bulk string"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.EXPLAINCLI", "hidx", "updated"]).await;
  assert!(out.starts_with(b"*"), "FT.EXPLAINCLI must return an array");

  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.ALTER", "hidx", "SCHEMA", "ADD", "body", "TEXT"],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_str(&server, &mut session, &["FT.ALIASADD", "halias", "hidx"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "halias", "updated"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "alias must resolve to the index"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.ALIASUPDATE", "halias", "hidx"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.ALIASDEL", "halias"]).await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_str(&server, &mut session, &["FT.TAGVALS", "hidx", "color"]).await;
  assert_eq!(text(&out), "*1\r\n$3\r\nred\r\n");

  let (out, _) = run_str(&server, &mut session, &["HDEL", "doc:1", "title"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "updated"]).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "deleted field must leave the index"
  );

  let (out, _) = run_str(&server, &mut session, &["HDEL", "doc:1", "year", "color"]).await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "hidx", "*"]).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "removing the hash must remove its document"
  );

  let (out, _) = run_str(&server, &mut session, &["FT.DROPINDEX", "hidx"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT._LIST"]).await;
  assert_eq!(text(&out), "*0\r\n");
}

#[hio::test]
async fn search_json_index_tracks_protocol_writes() {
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
      "jd:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
      "$.year",
      "AS",
      "year",
      "NUMERIC",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "JSON.SET",
      "jd:1",
      "$",
      r#"{"title":"document body","year":2020}"#,
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");

  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jidx", "document"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n"),
    "indexed JSON document must be searchable, got {reply}"
  );
  assert!(reply.contains("jd:1"), "hit key expected, got {reply}");

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "JSON.MSET",
      "jd:2",
      "$",
      r#"{"title":"second document","year":2021}"#,
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.SEARCH", "jidx", "document", "LIMIT", "0", "10"],
  )
  .await;
  assert!(
    text(&out).starts_with("*5\r\n:2\r\n"),
    "JSON.MSET must index the second document"
  );

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "jd:1", "$.title", r#""rewritten title""#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jidx", "document"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "rewritten title must drop the old term"
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jidx", "rewritten"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "rewritten title must be searchable"
  );

  let (out, _) = run_str(&server, &mut session, &["JSON.DEL", "jd:2"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jidx", "second"]).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "deleted JSON document must leave the index"
  );

  let (out, _) = run_str(&server, &mut session, &["FT.DROPINDEX", "jidx"]).await;
  assert_eq!(out, b"+OK\r\n");
}

#[hio::test]
async fn search_cursor_pages_and_deletes() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "cidx",
      "PREFIX",
      "1",
      "c:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  for key in ["c:1", "c:2"] {
    let (out, _) = run_str(&server, &mut session, &["HSET", key, "title", "alpha beta"]).await;
    assert_eq!(out, b":1\r\n");
  }

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.SEARCH",
      "cidx",
      "alpha",
      "LIMIT",
      "0",
      "1",
      "WITHCURSOR",
      "COUNT",
      "1",
    ],
  )
  .await;
  let cursor = last_integer(&out);
  assert!(
    cursor > 0,
    "first page must open a cursor, got {}",
    text(&out)
  );
  assert!(
    text(&out).starts_with("*4\r\n:2\r\n"),
    "first cursor page must report the full total, got {}",
    text(&out)
  );

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CURSOR",
      "READ",
      "cidx",
      &cursor.to_string(),
      "COUNT",
      "1",
    ],
  )
  .await;
  assert_eq!(
    last_integer(&out),
    0,
    "last cursor page must close the cursor, got {}",
    text(&out)
  );

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.SEARCH",
      "cidx",
      "alpha",
      "LIMIT",
      "0",
      "1",
      "WITHCURSOR",
      "COUNT",
      "1",
    ],
  )
  .await;
  let cursor = last_integer(&out);
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.CURSOR", "DEL", "cidx", &cursor.to_string()],
  )
  .await;
  assert_eq!(out, b":1\r\n");
}

fn last_integer(raw: &[u8]) -> i64 {
  let reply = text(raw);
  let trimmed = reply.trim_end();
  let start = trimmed.rfind(':').expect("integer prefix");
  trimmed[start + 1..].parse().expect("integer reply")
}

#[hio::test]
async fn json_numeric_increment_updates_search_projection() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "jnidx",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "jn:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
      "$.tags",
      "AS",
      "tags",
      "TAG",
      "$.price",
      "AS",
      "price",
      "NUMERIC",
      "$.vec",
      "AS",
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
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "JSON.SET",
      "jn:1",
      "$",
      r#"{"title":"alpha beta","tags":["red","blue"],"price":10,"vec":[1.0,0.0]}"#,
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.NUMINCRBY", "jn:1", "$.price", "5"],
  )
  .await;
  assert_eq!(text(&out), "$2\r\n15\r\n");

  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.SEARCH",
      "jnidx",
      "@price:[15 15]",
      "RETURN",
      "2",
      "title",
      "price",
    ],
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("jn:1") && reply.contains("15"),
    "increment must update the numeric index and projection: {reply}"
  );
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.SEARCH", "jnidx", "@price:[10 10]"],
  )
  .await;
  assert!(text(&out).starts_with("*1\r\n:0\r\n"));

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "jn:1", "$.title", r#""gamma delta""#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jnidx", "alpha"]).await;
  assert!(text(&out).starts_with("*1\r\n:0\r\n"));
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jnidx", "gamma"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("jn:1"),
    "title update must refresh the text index: {reply}"
  );
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.SEARCH", "jnidx", "@tags:{blue}", "RETURN", "1", "title"],
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("gamma delta"),
    "unchanged tag and RETURN projection must stay valid: {reply}"
  );
}

#[hio::test]
async fn json_shared_lexeme_update_keeps_live_hits() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "jsh",
      "ON",
      "JSON",
      "PREFIX",
      "1",
      "jsh:",
      "SCHEMA",
      "$.title",
      "AS",
      "title",
      "TEXT",
      "$.price",
      "AS",
      "price",
      "NUMERIC",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "JSON.SET",
      "jsh:1",
      "$",
      r#"{"title":"alpha beta","price":10}"#,
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "jsh:1", "$.title", r#""alpha gamma""#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jsh", "alpha"]).await;
  assert!(
    text(&out).starts_with("*3\r\n:1\r\n"),
    "a shared lexeme must stay live after replacement: {}",
    text(&out)
  );
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jsh", "beta"]).await;
  assert!(text(&out).starts_with("*1\r\n:0\r\n"));
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jsh", "gamma"]).await;
  assert!(text(&out).starts_with("*3\r\n:1\r\n"));

  let (out, _) = run_str(&server, &mut session, &["JSON.DEL", "jsh:1", "$.title"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jsh", "alpha"]).await;
  assert!(text(&out).starts_with("*1\r\n:0\r\n"));
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "jsh:1", "$.title", r#""alpha beta""#],
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "jsh", "alpha"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("jsh:1"),
    "a re-added lexeme must outrank the old tombstone: {reply}"
  );

  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.NUMINCRBY", "jsh:1", "$.price", "5"],
  )
  .await;
  assert_eq!(text(&out), "$2\r\n15\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["FT.SEARCH", "jsh", "alpha", "RETURN", "2", "title", "price"],
  )
  .await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("alpha beta") && reply.contains("15"),
    "numeric increment must keep the text posting and projection: {reply}"
  );
}

mod large_json;
