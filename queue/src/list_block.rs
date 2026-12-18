//! Blocking list commands built on the per-core FIFO waiter registry.
//!
//! A consumer first tries every key in argument order. When they are empty it
//! registers one waiter per key, re-checks once to close the lost-wake window,
//! then awaits the one-shot wake raced against its absolute client deadline.

use std::time::Duration;

use anydb_kv::KvClient;
use hio::r#trait::RemoteWake;

use crate::{
  block::deadline_of,
  engine::ValkeyQueue,
  error::{Error, Result},
  list::{ListPop, ListSide},
};

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `BLPOP`: blocks until an element is available or the deadline elapses.
  pub async fn blpop(
    &self,
    key_li: &[Vec<u8>],
    timeout: Option<Duration>,
  ) -> Result<Option<ListPop>> {
    self.list_block_pop(key_li, ListSide::Left, timeout).await
  }

  /// `BRPOP`: blocks until an element is available or the deadline elapses.
  pub async fn brpop(
    &self,
    key_li: &[Vec<u8>],
    timeout: Option<Duration>,
  ) -> Result<Option<ListPop>> {
    self.list_block_pop(key_li, ListSide::Right, timeout).await
  }

  /// `BLMPOP`: blocks on several keys and pops from the first available one.
  pub async fn blmpop(
    &self,
    key_li: &[Vec<u8>],
    from_left: bool,
    count: u64,
    timeout: Option<Duration>,
  ) -> Result<Option<ListPop>> {
    if count == 0 {
      return Err(Error::BadOption);
    }
    let side = if from_left {
      ListSide::Left
    } else {
      ListSide::Right
    };
    let deadline = deadline_of(timeout);
    self
      .wait_for_key_change(key_li, deadline, async || {
        self.list_pop_any(key_li, side, count).await
      })
      .await
  }

  /// `BLMOVE`: blocks on the source list, then moves one element.
  pub async fn blmove(
    &self,
    src: &[u8],
    dst: &[u8],
    from_left: bool,
    to_left: bool,
    timeout: Option<Duration>,
  ) -> Result<Option<Vec<u8>>> {
    let deadline = deadline_of(timeout);
    let key_li = [src.to_vec()];
    self
      .wait_for_key_change(&key_li, deadline, async || {
        self.lmove(src, dst, from_left, to_left).await
      })
      .await
  }

  async fn list_block_pop(
    &self,
    key_li: &[Vec<u8>],
    side: ListSide,
    timeout: Option<Duration>,
  ) -> Result<Option<ListPop>> {
    let deadline = deadline_of(timeout);
    self
      .wait_for_key_change(key_li, deadline, async || {
        self.list_pop_any(key_li, side, 1).await
      })
      .await
  }
}
