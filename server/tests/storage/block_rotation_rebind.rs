//! A blocked list command must rebind its queue engine after a rotation.
//!
//! `FLUSHDB` rotates the physical range and drops the pinned engine while the
//! consumer still holds that engine's `Rc`. The command has to observe the
//! invalidated binding, reopen the fresh engine and serve the element the
//! producer wrote to the new range instead of timing out on the retired one.

use hio::join;

use crate::support::{
  block_on,
  command::{default_session, run_str},
  snapshot::mock_server,
};

#[hio::test]
async fn blocked_move_rebinds_after_flush_rotation() {
  let server = mock_server();
  let mut consumer = default_session(&server, 1).await;
  let mut admin = default_session(&server, 2).await;

  let (moved, ()) = block_on(join(
    run_str(
      &server,
      &mut consumer,
      &["BLMOVE", "src", "dst", "LEFT", "RIGHT", "5"],
    ),
    async {
      // The consumer registers its waiter before this future runs, so the
      // flush reaches a live blocked queue and invalidates its binding.
      let (out, _) = run_str(&server, &mut admin, &["FLUSHDB"]).await;
      assert_eq!(out, b"+OK\r\n");
      let (out, _) = run_str(&server, &mut admin, &["LPUSH", "src", "item"]).await;
      assert_eq!(out, b":1\r\n");
    },
  ));

  assert_eq!(moved.0, b"$4\r\nitem\r\n");
  let (out, _) = run_str(&server, &mut admin, &["LRANGE", "dst", "0", "-1"]).await;
  assert_eq!(out, b"*1\r\n$4\r\nitem\r\n");
}

#[hio::test]
async fn blocked_pop_rebinds_after_flush_rotation() {
  let server = mock_server();
  let mut consumer = default_session(&server, 1).await;
  let mut admin = default_session(&server, 2).await;

  let (popped, ()) = block_on(join(
    run_str(&server, &mut consumer, &["BLPOP", "wait", "5"]),
    async {
      let (out, _) = run_str(&server, &mut admin, &["FLUSHDB"]).await;
      assert_eq!(out, b"+OK\r\n");
      let (out, _) = run_str(&server, &mut admin, &["RPUSH", "wait", "item"]).await;
      assert_eq!(out, b":1\r\n");
    },
  ));

  assert_eq!(popped.0, b"*2\r\n$4\r\nwait\r\n$4\r\nitem\r\n");
}
