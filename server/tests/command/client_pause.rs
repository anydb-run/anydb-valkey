//! `CLIENT PAUSE` and `CLIENT UNPAUSE` per-core gating semantics.

use core::time::Duration;

use anydb_base::Error as BaseError;
use anydb_valkey_server::Error as ServerError;
use hio::{
  join,
  time::{now_ms, sleep},
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

use crate::support::{
  command::{default_session, run_str, text},
  snapshot::mock_server,
};

#[hio::test]
async fn pause_write_delays_writes_and_keeps_reads() {
  let server = mock_server();
  let mut admin = default_session(&server, 20).await;
  let mut writer = default_session(&server, 21).await;
  let mut reader = default_session(&server, 22).await;
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "PAUSE", "50", "WRITE"]).await;
  assert_eq!(out, b"+OK\r\n");

  let read_start = now_ms();
  let (out, _) = run_str(&server, &mut reader, &["GET", "pause:key"]).await;
  assert_eq!(out, b"$-1\r\n");
  assert_eq!(
    now_ms(),
    read_start,
    "a read must not wait for a write pause"
  );

  let write_start = now_ms();
  let (out, _) = run_str(&server, &mut writer, &["SET", "pause:key", "v"]).await;
  assert_eq!(out, b"+OK\r\n");
  assert!(
    now_ms().saturating_sub(write_start) >= 50,
    "a write must wait until the pause expires"
  );
  let (out, _) = run_str(&server, &mut reader, &["GET", "pause:key"]).await;
  assert_eq!(out, b"$1\r\nv\r\n");
}

#[hio::test]
async fn pause_all_blocks_reads_until_unpause() {
  let server = mock_server();
  let mut admin = default_session(&server, 23).await;
  let mut reader = default_session(&server, 24).await;
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "PAUSE", "60000", "ALL"]).await;
  assert_eq!(out, b"+OK\r\n");

  let start = now_ms();
  let ((), (out, _)) = join(
    async {
      sleep(Duration::from_millis(20)).await;
      let (out, _) = run_str(&server, &mut admin, &["CLIENT", "UNPAUSE"]).await;
      assert_eq!(out, b"+OK\r\n");
    },
    run_str(&server, &mut reader, &["GET", "pause:missing"]),
  )
  .await;
  assert_eq!(out, b"$-1\r\n");
  let elapsed = now_ms().saturating_sub(start);
  assert!(elapsed >= 20, "the read must wait for the all pause");
  assert!(elapsed < 1000, "unpause must release the read at once");
}

#[hio::test]
async fn pause_write_releases_blocked_write_on_unpause() {
  let server = mock_server();
  let mut admin = default_session(&server, 25).await;
  let mut reader = default_session(&server, 26).await;
  let mut writer = default_session(&server, 27).await;
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "PAUSE", "60000", "WRITE"]).await;
  assert_eq!(out, b"+OK\r\n");

  let start = now_ms();
  let ((), (out, _)) = join(
    async {
      sleep(Duration::from_millis(15)).await;
      let (out, _) = run_str(&server, &mut admin, &["CLIENT", "UNPAUSE"]).await;
      assert_eq!(out, b"+OK\r\n");
    },
    run_str(&server, &mut writer, &["SET", "pause:key", "v"]),
  )
  .await;
  assert_eq!(out, b"+OK\r\n");
  let elapsed = now_ms().saturating_sub(start);
  assert!(elapsed >= 15, "the write must wait for unpause");
  assert!(elapsed < 1000, "unpause must release the write at once");
  let (out, _) = run_str(&server, &mut reader, &["GET", "pause:key"]).await;
  assert_eq!(out, b"$1\r\nv\r\n");
}

#[hio::test]
async fn pause_keeps_more_restrictive_mode_and_longer_deadline() {
  let server = mock_server();
  let mut admin = default_session(&server, 28).await;
  let mut reader = default_session(&server, 29).await;
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "PAUSE", "80", "ALL"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "PAUSE", "10", "WRITE"]).await;
  assert_eq!(out, b"+OK\r\n");

  let start = now_ms();
  let (out, _) = run_str(&server, &mut reader, &["GET", "pause:missing"]).await;
  assert_eq!(out, b"$-1\r\n");
  assert!(
    now_ms().saturating_sub(start) >= 60,
    "the earlier all pause must survive a shorter write pause"
  );
}

#[hio::test]
async fn pause_gates_write_transaction_exec_only() {
  let server = mock_server();
  let mut admin = default_session(&server, 30).await;
  let mut read_tx = default_session(&server, 31).await;
  let mut write_tx = default_session(&server, 32).await;

  for cmd in [&["MULTI"][..], &["SET", "pause:tx", "v"][..]] {
    let (out, _) = run_str(&server, &mut write_tx, cmd).await;
    let body = text(&out);
    assert!(
      body.starts_with("+OK") || body.starts_with("+QUEUED"),
      "unexpected {body}"
    );
  }
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "PAUSE", "60000", "WRITE"]).await;
  assert_eq!(out, b"+OK\r\n");

  let _read_multi = run_str(&server, &mut read_tx, &["MULTI"]).await;
  let _read_ping = run_str(&server, &mut read_tx, &["PING"]).await;
  let _read_get = run_str(&server, &mut read_tx, &["GET", "pause:missing"]).await;
  let read_start = now_ms();
  let (out, _) = run_str(&server, &mut read_tx, &["EXEC"]).await;
  assert!(text(&out).starts_with("*2\r\n"), "unexpected {out:?}");
  assert_eq!(now_ms(), read_start, "a read-only EXEC must not wait");

  let start = now_ms();
  let ((), (out, _)) = join(
    async {
      sleep(Duration::from_millis(10)).await;
      let (out, _) = run_str(&server, &mut admin, &["CLIENT", "UNPAUSE"]).await;
      assert_eq!(out, b"+OK\r\n");
    },
    run_str(&server, &mut write_tx, &["EXEC"]),
  )
  .await;
  assert_eq!(out, b"*1\r\n+OK\r\n");
  assert!(now_ms().saturating_sub(start) >= 10, "write EXEC must wait");
}

#[hio::test]
async fn pause_rejects_bad_arguments() {
  let server = mock_server();
  let mut session = default_session(&server, 33).await;
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "PAUSE", "10", "bogus"]).await;
  assert_eq!(
    text(&out),
    "-ERR CLIENT PAUSE mode must be WRITE or ALL\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "PAUSE", "abc"]).await;
  assert_eq!(
    text(&out),
    "-ERR timeout is not an integer or out of range\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "PAUSE", "-1"]).await;
  assert_eq!(text(&out), "-ERR timeout is negative\r\n");
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "PAUSE"]).await;
  assert_eq!(
    text(&out),
    "-ERR wrong number of arguments for 'client|pause' command\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "UNPAUSE", "x"]).await;
  assert_eq!(
    text(&out),
    "-ERR wrong number of arguments for 'client|unpause' command\r\n"
  );
  let (out, _) = run_str(&server, &mut session, &["CLIENT", "PAUSE", "0", "WRITE"]).await;
  assert_eq!(out, b"+OK\r\n");
  let (out, _) = run_str(&server, &mut session, &["SET", "pause:key", "v"]).await;
  assert_eq!(out, b"+OK\r\n");
}

#[hio::test]
async fn pause_wait_honors_statement_timeout() {
  let server = mock_server();
  let mut admin = default_session(&server, 34).await;
  let mut writer = default_session(&server, 35).await;
  writer.effective.statement_ms = 5;
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "PAUSE", "60000", "ALL"]).await;
  assert_eq!(out, b"+OK\r\n");
  let start = now_ms();
  let (out, _) = run_str(&server, &mut writer, &["SET", "pause:key", "v"]).await;
  assert_eq!(text(&out), "-ERR statement timeout\r\n");
  let elapsed = now_ms().saturating_sub(start);
  assert!((5..1000).contains(&elapsed), "elapsed {elapsed}");
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "UNPAUSE"]).await;
  assert_eq!(out, b"+OK\r\n");
}

#[hio::test]
async fn pause_wait_cancels_on_abort_token() {
  let server = mock_server();
  let mut admin = default_session(&server, 36).await;
  let mut reader = default_session(&server, 37).await;
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "PAUSE", "60000", "ALL"]).await;
  assert_eq!(out, b"+OK\r\n");
  let source = AbortSource::new();
  let token = source.token();
  let start = now_ms();
  let ((), result) = join(
    async {
      sleep(Duration::from_millis(5)).await;
      source.abort();
    },
    async {
      let arg_li = vec![b"GET".to_vec(), b"pause:missing".to_vec()];
      let mut out = LocalBufMut::new();
      server.execute(&mut reader, &arg_li, &mut out, &token).await
    },
  )
  .await;
  assert!(
    matches!(result, Err(ServerError::Base(BaseError::Canceled))),
    "unexpected {result:?}"
  );
  assert!(now_ms().saturating_sub(start) < 1000);
  let (out, _) = run_str(&server, &mut admin, &["CLIENT", "UNPAUSE"]).await;
  assert_eq!(out, b"+OK\r\n");
}
