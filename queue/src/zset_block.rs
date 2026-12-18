//! Sorted-set storage backing the blocking `BZPOP*` family.
//!
//! Every sorted-set mutation and pop is delegated to [`ValkeyStore`], so the
//! blocking queue shares one inline payload, one external row layout, one
//! score normalization and one adaptive bucket-count tree with the rest of the
//! Valkey engine. A sorted set populated through any `ValkeyStore` path can be
//! popped here without a format conversion.

use std::time::Duration;

use anydb_base::cpu;
use anydb_kv::KvClient;
use anydb_valkey_store::{ZAddCfg, ZItem, zset_sortable_decode, zset_sortable_encode};
use hio::r#trait::RemoteWake;

use crate::{
  block::deadline_of,
  engine::ValkeyQueue,
  error::{Error, Result},
};

/// One `(score, member)` pair of a sorted set.
pub type ZPair = (f64, Vec<u8>);

/// One sorted-set population result.
#[derive(Debug, Clone, PartialEq)]
pub struct ZSetPop {
  /// Key that produced the members.
  pub key: Vec<u8>,
  /// Popped pairs in pop order.
  pub pair_li: Vec<ZPair>,
}

/// Order-preserving big-endian encoding of one finite score.
#[inline]
#[must_use]
pub fn encode_score(score: f64) -> [u8; 8] {
  zset_sortable_encode(score).to_be_bytes()
}

/// Decodes a score produced by [`encode_score`].
#[inline]
#[must_use]
pub fn decode_score(raw: &[u8]) -> Option<f64> {
  let arr: [u8; 8] = raw.try_into().ok()?;
  Some(zset_sortable_decode(u64::from_be_bytes(arr)))
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `ZADD`: adds or updates members and returns the newly added count.
  pub async fn zadd(&self, key: &[u8], pair_li: &[ZPair]) -> Result<u64> {
    let item_li: Vec<ZItem> = pair_li
      .iter()
      .map(|(score, member)| ZItem::new(*score, member.clone()))
      .collect();
    let outcome = self.store.zadd(key, &item_li, ZAddCfg::default()).await?;
    if outcome.added > 0 {
      self.dispatch_key(key, usize::try_from(outcome.added).unwrap_or(usize::MAX))?;
    }
    Ok(outcome.added)
  }

  /// `ZCARD`: number of live members.
  pub async fn zcard(&self, key: &[u8]) -> Result<u64> {
    Ok(self.store.zcard(key).await?)
  }

  /// `ZPOPMIN`: removes and returns the lowest-scored members.
  pub async fn zpopmin(&self, key: &[u8], count: u64) -> Result<Vec<ZPair>> {
    self.zset_pop(key, count, true).await
  }

  /// `ZPOPMAX`: removes and returns the highest-scored members.
  pub async fn zpopmax(&self, key: &[u8], count: u64) -> Result<Vec<ZPair>> {
    self.zset_pop(key, count, false).await
  }

  /// `BZPOPMIN`: blocks until a member is available or the deadline elapses.
  pub async fn bzpopmin(
    &self,
    key_li: &[Vec<u8>],
    timeout: Option<Duration>,
  ) -> Result<Option<ZSetPop>> {
    self.zset_block_pop(key_li, true, 1, timeout).await
  }

  /// `BZPOPMAX`: blocks until a member is available or the deadline elapses.
  pub async fn bzpopmax(
    &self,
    key_li: &[Vec<u8>],
    timeout: Option<Duration>,
  ) -> Result<Option<ZSetPop>> {
    self.zset_block_pop(key_li, false, 1, timeout).await
  }

  /// `BZMPOP`: blocks on several keys and pops from the first available one.
  pub async fn bzmpop(
    &self,
    key_li: &[Vec<u8>],
    min: bool,
    count: u64,
    timeout: Option<Duration>,
  ) -> Result<Option<ZSetPop>> {
    if count == 0 {
      return Err(Error::BadOption);
    }
    self.zset_block_pop(key_li, min, count, timeout).await
  }

  async fn zset_block_pop(
    &self,
    key_li: &[Vec<u8>],
    min: bool,
    count: u64,
    timeout: Option<Duration>,
  ) -> Result<Option<ZSetPop>> {
    let deadline = deadline_of(timeout);
    self
      .wait_for_key_change(key_li, deadline, async || {
        self.zset_pop_any(key_li, min, count).await
      })
      .await
  }

  async fn zset_pop_any(
    &self,
    key_li: &[Vec<u8>],
    min: bool,
    count: u64,
  ) -> Result<Option<ZSetPop>> {
    for key in key_li {
      cpu::checkpoint()?;
      let pair_li = self.zset_pop(key, count, min).await?;
      if !pair_li.is_empty() {
        return Ok(Some(ZSetPop {
          key: key.clone(),
          pair_li,
        }));
      }
    }
    Ok(None)
  }

  async fn zset_pop(&self, key: &[u8], count: u64, min: bool) -> Result<Vec<ZPair>> {
    if count == 0 {
      return Ok(Vec::new());
    }
    let cnt = i64::try_from(count).unwrap_or(i64::MAX);
    let item_li = if min {
      self.store.zpopmin(key, Some(cnt)).await?
    } else {
      self.store.zpopmax(key, Some(cnt)).await?
    };
    Ok(
      item_li
        .into_iter()
        .map(|item| (item.score, item.member))
        .collect(),
    )
  }
}
