//! Cancellation behavior of a streamed `BITOP` mid-flush.
//!
//! Dropping the command future drops its transaction, whose `Drop` rolls back
//! every pipelined-flush key. The test proves the unpublished version leaves no
//! committed row, no visible metadata and no phantom GC task.

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};

use anydb_valkey_store::{BitOp, STRING_CHUNK_BYTES, SetCfg};
use hio::MockRuntime;

use super::{
  fixture::block_on,
  probe_support::{ProbeClient, probe_fixture, raw_meta, version_key_li},
};

/// Polls one command future until a pipelined flush reached the client, then
/// reports cancellation without polling the command again.
struct CancelAtFlush<'a, F> {
  fut: Pin<&'a mut F>,
  client: &'a ProbeClient,
  flush_cnt: u64,
}

impl<F: Future> Future for CancelAtFlush<'_, F> {
  type Output = ();

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let reached = {
      let state = self.client.state.borrow();
      state.flush_req_cnt >= self.flush_cnt
    };
    if reached {
      return Poll::Ready(());
    }
    match self.fut.as_mut().poll(cx) {
      Poll::Ready(_) => panic!("bitmap operation completed before cancellation"),
      Poll::Pending => Poll::Pending,
    }
  }
}

#[test]
fn cancelled_bitop_stream_rolls_back_and_leaves_no_rows() {
  let f = probe_fixture();
  let total_len = 20 * STRING_CHUNK_BYTES + 97;
  let value = vec![0x5A_u8; total_len];
  block_on(f.store.set(b"a", &value, SetCfg::default())).unwrap();
  let before_row_li = version_key_li(&f);
  f.client.reset();
  let src_li = vec![b"a".to_vec()];
  let rt = MockRuntime::new().expect("mock runtime");
  rt.block_on(async {
    let mut fut = Box::pin(f.store.bit_op(BitOp::Or, b"dst", &src_li));
    CancelAtFlush {
      fut: fut.as_mut(),
      client: &f.client,
      flush_cnt: 1,
    }
    .await;
    drop(fut);
    for _ in 0..16 {
      hio::yield_now().await;
    }
    let (flush_cnt, commit_cnt, rollback_cnt) = {
      let state = f.client.state.borrow();
      (
        state.flush_req_cnt,
        state.commit_req_cnt,
        state.rollback_req_cnt,
      )
    };
    assert!(
      flush_cnt >= 1,
      "cancellation did not interrupt a flushed chunk"
    );
    assert_eq!(commit_cnt, 0, "cancelled bitmap committed metadata");
    assert!(
      rollback_cnt >= 1,
      "cancelled bitmap transaction did not roll back"
    );
    assert!(
      raw_meta(&f, b"dst").is_none(),
      "cancelled bitmap published metadata"
    );
    assert!(
      f.store.get(b"dst").await.unwrap().is_none(),
      "cancelled bitmap left a visible value"
    );
    let drain = f.store.drain_gc(16).await.unwrap();
    assert_eq!(
      drain.task_cnt, 0,
      "cancelled unpublished stream queued a phantom GC task"
    );
    assert_eq!(
      version_key_li(&f),
      before_row_li,
      "unpublished stream rows survived cancellation"
    );
  });
}
