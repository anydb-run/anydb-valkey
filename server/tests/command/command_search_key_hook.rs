//! Key-command suites proving that `DEL`, `RENAME` and `COPY` maintain the
//! persisted search index.

use crate::support::{
  command::{default_session, run_str, text},
  snapshot::mock_server,
};

#[hio::test]
async fn search_key_commands_track_index() {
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

  let (out, _) = run_str(&server, &mut session, &["RENAME", "k:1", "k:2"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "kidx", "move"]).await;
  let reply = text(&out);
  assert!(
    reply.starts_with("*3\r\n:1\r\n") && reply.contains("k:2"),
    "rename must move the indexed document, got {reply}"
  );

  let (out, _) = run_str(&server, &mut session, &["COPY", "k:2", "k:3"]).await;
  assert_eq!(out, b":1\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "kidx", "move"]).await;
  assert!(
    text(&out).starts_with("*5\r\n:2\r\n"),
    "copy must index the destination document"
  );

  let (out, _) = run_str(&server, &mut session, &["DEL", "k:2", "k:3"]).await;
  assert_eq!(out, b":2\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "kidx", "*"]).await;
  assert!(
    text(&out).starts_with("*1\r\n:0\r\n"),
    "deleted keys must leave the index"
  );
}
