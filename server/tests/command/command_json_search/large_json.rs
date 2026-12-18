use super::*;

#[hio::test]
async fn large_json_partial_edits_multi_exec_and_memory_usage() {
  let server = mock_server();
  let mut session = default_session(&server, 11).await;
  let body = "x".repeat(70_000);
  let doc =
    format!(r#"{{"body":"{body}","counter":1,"items":[1,2,3],"nested":{{"value":"中文"}}}}"#);
  let (out, _) = run_str(&server, &mut session, &["JSON.SET", "j", "$", &doc]).await;
  assert_eq!(out, b"+OK\r\n", "JSON.SET: {}", text(&out));

  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "j", "$.counter"]).await;
  assert_eq!(text(&out), "$1\r\n1\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "j", "$.items[1]"]).await;
  assert_eq!(text(&out), "$1\r\n2\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "j", "$.nested.value"]).await;
  assert!(text(&out).contains("中文"), "got {}", text(&out));
  let (out, _) = run_str(&server, &mut session, &["JSON.STRLEN", "j", "$.body"]).await;
  assert_eq!(text(&out), "*1\r\n:70000\r\n");

  let (out, _) = run_str(&server, &mut session, &["MEMORY", "USAGE", "j"]).await;
  let usage_text = text(&out);
  let usage: usize = usage_text
    .trim_start_matches(':')
    .trim()
    .parse()
    .unwrap_or_else(|_| panic!("MEMORY USAGE replied {usage_text}"));
  assert!(
    usage >= doc.len(),
    "memory usage must cover the external member rows: {usage} < {}",
    doc.len()
  );

  let (out, _) = run_str(&server, &mut session, &["MULTI"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.SET", "j", "$.counter", "5"]).await;
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.NUMINCRBY", "j", "$.counter", "3"],
  )
  .await;
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run_str(
    &server,
    &mut session,
    &["JSON.SET", "j", "$.items[2]", "30"],
  )
  .await;
  assert_eq!(out, b"+QUEUED\r\n");
  let (out, _) = run_str(&server, &mut session, &["EXEC"]).await;
  let exec_text = text(&out);
  assert!(exec_text.starts_with("*3\r\n"), "EXEC: {exec_text}");
  assert!(exec_text.contains("$1\r\n8\r\n"), "EXEC: {exec_text}");

  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "j", "$.counter"]).await;
  assert_eq!(text(&out), "$1\r\n8\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.GET", "j", "$.items[2]"]).await;
  assert_eq!(text(&out), "$2\r\n30\r\n");
  let (out, _) = run_str(&server, &mut session, &["JSON.STRLEN", "j", "$.body"]).await;
  assert_eq!(text(&out), "*1\r\n:70000\r\n");
}
