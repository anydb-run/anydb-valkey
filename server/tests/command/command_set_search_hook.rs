//! Streamed set commands exercising the cold-cache search hook registry scan.

use crate::support::{
  command::{default_session, run_cmd, run_str, text},
  snapshot::mock_server,
};

/// Builds one `SADD` command with all supplied members.
fn sadd_arg(key: &str, member_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
  let mut arg = vec![b"SADD".to_vec(), key.as_bytes().to_vec()];
  arg.extend(member_li.iter().cloned());
  arg
}

#[hio::test]
async fn streamed_set_store_scans_cold_search_hook() {
  let server = mock_server();
  let mut session = default_session(&server, 1).await;
  let (out, _) = run_str(
    &server,
    &mut session,
    &[
      "FT.CREATE",
      "setidx",
      "PREFIX",
      "1",
      "dst:",
      "SCHEMA",
      "title",
      "TEXT",
    ],
  )
  .await;
  assert_eq!(out, b"+OK\r\n", "FT.CREATE failed: {}", text(&out));
  let a_li: Vec<Vec<u8>> = (0..90)
    .map(|idx| format!("a{idx:03}").into_bytes())
    .collect();
  let b_li: Vec<Vec<u8>> = (0..90)
    .map(|idx| format!("b{idx:03}").into_bytes())
    .collect();
  for (key, member_li) in [("src_a", &a_li), ("src_b", &b_li)] {
    let arg = sadd_arg(key, member_li);
    let arg_ref: Vec<&[u8]> = arg.iter().map(Vec::as_slice).collect();
    let (out, _) = run_cmd(&server, &mut session, &arg_ref).await;
    assert_eq!(out, b":90\r\n", "SADD failed: {}", text(&out));
  }
  // The target prefix matches the index, so the hook scans the empty index
  // cache through the already flushed streaming transaction.
  let (out, _) = run_str(
    &server,
    &mut session,
    &["SUNIONSTORE", "dst:out", "src_a", "src_b"],
  )
  .await;
  assert_eq!(out, b":180\r\n", "SUNIONSTORE failed: {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["SCARD", "dst:out"]).await;
  assert_eq!(out, b":180\r\n");
  let (out, _) = run_str(&server, &mut session, &["FT.SEARCH", "setidx", "*"]).await;
  assert_eq!(
    out,
    b"*1\r\n:0\r\n",
    "a set destination must not add search rows: {}",
    text(&out)
  );
}
