//! Sorted-set algebra: union, intersection, difference and their store forms.
//!
//! Union and difference stream one source at a time and keep only the
//! accumulated result. Intersection starts from the first source and drops
//! members missing from any later one, so the working map is bounded by that
//! source. The `*STORE` forms compute the result inside the same transaction
//! that replaces the destination, so a reader never observes a partial result.

use core::{mem::take, result::Result as CoreResult};

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashSet};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  zset::{
    ZAggregate, ZItem, ZSET_ENC_EXTERNAL, zset_data_end, zset_data_start, zset_inline_decode,
    zset_is_inline, zset_item_sort, zset_meta_empty, zset_score_encode, zset_sortable_encode,
  },
};

/// Largest member batch submitted to one membership probe.
const ZSET_BATCH_MAX: usize = 1_024;
/// Result rows merged per page transaction of a streaming store pass.
const ZSET_ALGEBRA_PAGE_ROWS: usize = 512;
/// Smallest summed source cardinality that streams a store pass instead of
/// materializing the whole result.
const ZSET_ALGEBRA_STREAM_MIN: u64 = 4_096;
/// Attempts of one best-effort reclaim transaction.
const ZSET_ALGEBRA_RECLAIM_RETRY: usize = 3;

mod merge;

use self::merge::ZMergeStream;

/// Algebra operation selected by one command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ZSetOp {
  /// Members present in any source.
  Union,
  /// Members present in every source.
  Intersect,
  /// Members of the first source missing from every later source.
  Diff,
}

use crate::store_ctx::MetaDst;
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZUNION`: weighted union of the source sets.
  pub async fn zunion(
    &self,
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
  ) -> Result<Vec<ZItem>> {
    zset_weight_check(key_li.len(), weight_li)?;
    self
      .zset_algebra_read(key_li, weight_li, aggregate, ZSetOp::Union)
      .await
  }

  /// `ZINTER`: weighted intersection of the source sets.
  pub async fn zinter(
    &self,
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
  ) -> Result<Vec<ZItem>> {
    zset_weight_check(key_li.len(), weight_li)?;
    self
      .zset_algebra_read(key_li, weight_li, aggregate, ZSetOp::Intersect)
      .await
  }

  /// `ZDIFF`: members of the first source missing from every later one.
  pub async fn zdiff(&self, key_li: &[Vec<u8>]) -> Result<Vec<ZItem>> {
    self
      .zset_algebra_read(key_li, &[], ZAggregate::Sum, ZSetOp::Diff)
      .await
  }

  /// `ZINTERCARD`: intersection cardinality, capped by `limit` when non-zero.
  ///
  /// The smallest source is streamed in bounded batches and the count stops as
  /// soon as the requested limit is reached.
  pub async fn zintercard(&self, key_li: &[Vec<u8>], limit: usize) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta_li = self
      .zset_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let cnt = self.zset_intersect_card(&view, &meta_li, limit).await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  async fn zset_intersect_card(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
    limit: usize,
  ) -> Result<u64> {
    let mut live_li = Vec::with_capacity(meta_li.len());
    for slot in meta_li {
      let Some(meta) = slot else {
        return Ok(0);
      };
      live_li.push(meta);
    }
    if live_li.is_empty() {
      return Ok(0);
    }
    let mut best = 0_usize;
    let mut best_card = u64::MAX;
    for (idx, meta) in live_li.iter().enumerate() {
      let card = self.zset_card_view(view, meta).await?;
      if card == 0 {
        return Ok(0);
      }
      if card < best_card {
        best = idx;
        best_card = card;
      }
    }
    let cap = if limit == 0 {
      u64::MAX
    } else {
      u64::try_from(limit).unwrap_or(u64::MAX)
    };
    let base = live_li[best];
    let other_li: Vec<&ValkeyMeta> = live_li
      .iter()
      .enumerate()
      .filter(|(idx, _)| *idx != best)
      .map(|(_, meta)| *meta)
      .collect();
    let mut cnt = 0_u64;
    if zset_is_inline(base) {
      let member_li: Vec<Vec<u8>> = zset_inline_decode(&base.ext_header)?
        .into_iter()
        .map(|item| item.member)
        .collect();
      for batch in member_li.chunks(ZSET_BATCH_MAX) {
        cnt = cnt.saturating_add(
          self
            .zset_count_member_batch(view, &other_li, batch.to_vec())
            .await?,
        );
        if cnt >= cap {
          return Ok(cap);
        }
      }
      return Ok(cnt);
    }
    let (start, end) = (
      zset_data_start(self.org_id, self.phys_db.get(), base.version),
      zset_data_end(self.org_id, self.phys_db.get(), base.version),
    );
    let prefix = start.clone();
    let mut cursor = start;
    while cursor.as_slice() < end.as_slice() {
      let pair_li = self
        .view_scan(view, &cursor, &end, ZSET_BATCH_MAX as u32)
        .await?;
      if pair_li.is_empty() {
        return Ok(cnt);
      }
      let page_len = pair_li.len();
      let mut batch_li = Vec::with_capacity(page_len);
      for (row_key, _) in pair_li {
        batch_li.push(
          row_key
            .strip_prefix(prefix.as_slice())
            .ok_or(Error::CorruptZSet)?
            .to_vec(),
        );
        cursor = row_key;
        cursor.push(0);
      }
      cnt = cnt.saturating_add(
        self
          .zset_count_member_batch(view, &other_li, batch_li)
          .await?,
      );
      if cnt >= cap {
        return Ok(cap);
      }
      if page_len < ZSET_BATCH_MAX {
        return Ok(cnt);
      }
    }
    Ok(cnt)
  }

  async fn zset_count_member_batch(
    &self,
    view: &View<'_, B>,
    other_li: &[&ValkeyMeta],
    mut member_li: Vec<Vec<u8>>,
  ) -> Result<u64> {
    for meta in other_li {
      if member_li.is_empty() {
        break;
      }
      if zset_is_inline(meta) {
        // An inline sorted set owns no data rows, so probing its version would
        // report every member missing. Decode the inline body once and keep the
        // members it actually carries.
        let live = zset_inline_decode(&meta.ext_header)?;
        let live_set: HashSet<&[u8]> = live.iter().map(|item| item.member.as_slice()).collect();
        member_li.retain(|member| live_set.contains(member.as_slice()));
        continue;
      }
      let exists_li = self
        .zset_member_exists_li(view, meta.version, &member_li)
        .await?;
      member_li = member_li
        .into_iter()
        .zip(exists_li)
        .filter(|(_, exists)| *exists)
        .map(|(member, _)| member)
        .collect();
    }
    u64::try_from(member_li.len()).map_err(|_| Error::TooLarge)
  }

  /// `ZUNIONSTORE`: replaces `dst` with the weighted union and returns its size.
  pub async fn zunionstore(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
  ) -> Result<u64> {
    self
      .zunionstore_with_hook(dst, key_li, weight_li, aggregate, &NoHook)
      .await
  }

  /// `ZUNIONSTORE` with a secondary-index hook running in the same transaction.
  pub async fn zunionstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    zset_weight_check(key_li.len(), weight_li)?;
    self
      .zset_algebra_store(dst, key_li, (weight_li, aggregate, ZSetOp::Union), hook)
      .await
  }

  /// `ZINTERSTORE`: replaces `dst` with the weighted intersection.
  pub async fn zinterstore(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
  ) -> Result<u64> {
    self
      .zinterstore_with_hook(dst, key_li, weight_li, aggregate, &NoHook)
      .await
  }

  /// `ZINTERSTORE` with a secondary-index hook running in the same transaction.
  pub async fn zinterstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    zset_weight_check(key_li.len(), weight_li)?;
    self
      .zset_algebra_store(dst, key_li, (weight_li, aggregate, ZSetOp::Intersect), hook)
      .await
  }

  /// `ZDIFFSTORE`: replaces `dst` with the difference and returns its size.
  pub async fn zdiffstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.zdiffstore_with_hook(dst, key_li, &NoHook).await
  }

  /// `ZDIFFSTORE` with a secondary-index hook running in the same transaction.
  pub async fn zdiffstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    self
      .zset_algebra_store(dst, key_li, (&[], ZAggregate::Sum, ZSetOp::Diff), hook)
      .await
  }

  async fn zset_algebra_read(
    &self,
    key_li: &[Vec<u8>],
    weight_li: &[f64],
    aggregate: ZAggregate,
    op: ZSetOp,
  ) -> Result<Vec<ZItem>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let source_li = self.zset_source_li(&view, key_li, &mut mutation_li).await?;
    let item_li = zset_compute(source_li, weight_li, aggregate, op);
    self.finish_txn(txn, mutation_li).await?;
    Ok(item_li)
  }

  async fn zset_algebra_store<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    (weight_li, aggregate, op): (&[f64], ZAggregate, ZSetOp),
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    zset_weight_check(key_li.len(), weight_li)?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta_li = self
      .zset_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let mut card_sum = 0_u64;
    for meta in meta_li.iter().flatten() {
      card_sum = card_sum.saturating_add(self.zset_card_view(&view, meta).await?);
    }
    if card_sum < ZSET_ALGEBRA_STREAM_MIN {
      let source_li = self.zset_source_li(&view, key_li, &mut mutation_li).await?;
      let item_li = zset_compute(source_li, weight_li, aggregate, op);
      let cnt = u64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
      let dst_meta = self
        .zset_load_dst_view(&view, dst, &mut mutation_li)
        .await?;
      self
        .zset_store(
          &txn,
          dst,
          MetaDst {
            old: dst_meta.as_ref(),
            expire_at_ms: 0,
          },
          item_li,
          &mut mutation_li,
        )
        .await?;
      self
        .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
        .await?;
      return Ok(cnt);
    }
    // Large sources stream through one fixed snapshot: the merge writes the
    // result into a fresh version page by page and the metadata pointer flips
    // in one conflict-checked transaction, so a reader never observes a
    // partial result and the working set stays bounded by one page per source.
    let dst_snapshot = self
      .zset_load_dst_view(&view, dst, &mut mutation_li)
      .await?;
    let version = self.next_version(&txn, dst_snapshot.as_ref()).await?;
    let merge = self
      .zset_algebra_merge(&view, &meta_li, version, (weight_li, aggregate, op))
      .await;
    let cnt = match merge {
      Ok(cnt) => cnt,
      Err(err) => {
        self.zset_algebra_reclaim(version).await;
        return Err(err.into());
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let dst_meta = self
      .zset_load_dst_view(&view, dst, &mut mutation_li)
      .await?;
    if dst_meta
      .as_ref()
      .is_some_and(|meta| meta.version >= version)
    {
      self.finish_txn(txn, mutation_li).await?;
      self.zset_algebra_reclaim(version).await;
      return Err(Error::VersionReuse.into());
    }
    if cnt == 0 {
      // An empty streamed result matches the in-memory store path: the
      // destination is dropped instead of lingering as an empty sorted set.
      if let Some(old) = &dst_meta {
        self.push_drop(dst, old, &mut mutation_li).await?;
      }
    } else {
      let mut meta = ValkeyMeta::new(ValkeyType::ZSet, version);
      meta.encoding = ZSET_ENC_EXTERNAL;
      meta.exact_len = i64::try_from(cnt).map_err(|_| Error::TooLarge)?;
      meta.ext_header = zset_meta_empty();
      self.push_meta(dst, &meta, &mut mutation_li)?;
      if let Some(old) = &dst_meta {
        self.push_gc(old, &mut mutation_li).await?;
      }
    }
    self
      .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
      .await?;
    Ok(cnt)
  }

  /// Streams every source in member order and writes the merged result.
  ///
  /// The merge holds one bounded page of rows per source and flushes one page
  /// transaction per batch of result rows, so the working set never holds the
  /// whole output.
  async fn zset_algebra_merge(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
    version: u64,
    (weight_li, aggregate, op): (&[f64], ZAggregate, ZSetOp),
  ) -> Result<u64> {
    let mut stream_li: Vec<ZMergeStream<'_, B>> = Vec::with_capacity(meta_li.len());
    for meta in meta_li {
      match meta {
        None => stream_li.push(ZMergeStream::empty(self, view)),
        Some(meta) if zset_is_inline(meta) => {
          let mut item_li = zset_inline_decode(&meta.ext_header)?;
          item_li.sort_by(|left, right| left.member.cmp(&right.member));
          stream_li.push(ZMergeStream::inline(self, view, item_li));
        }
        Some(meta) => stream_li.push(ZMergeStream::external(self, view, meta.version)),
      }
    }
    let mut page_li: Vec<MutationEntry> = Vec::new();
    let mut cnt = 0_u64;
    loop {
      // The smallest head member across every stream is the next output.
      let mut min: Option<Vec<u8>> = None;
      for stream in &mut stream_li {
        let Some((member, _)) = stream.head().await? else {
          continue;
        };
        if min
          .as_ref()
          .is_none_or(|cur| member.as_slice() < cur.as_slice())
        {
          min = Some(member.clone());
        }
      }
      let Some(member) = min else {
        break;
      };
      let mut agg: Option<f64> = None;
      let mut seen = 0_usize;
      let mut from_first = false;
      for (idx, stream) in stream_li.iter_mut().enumerate() {
        let matches = match stream.head().await? {
          Some((head_member, _)) => head_member.as_slice() == member.as_slice(),
          None => false,
        };
        if !matches {
          continue;
        }
        let (_, score) = stream.pop().ok_or(Error::CorruptZSet)?;
        seen += 1;
        from_first |= idx == 0;
        match op {
          ZSetOp::Diff => {
            if idx == 0 {
              agg = Some(score);
            }
          }
          ZSetOp::Union | ZSetOp::Intersect => {
            let weight = weight_li.get(idx).copied().unwrap_or(1.0);
            let value = zset_weighted(score, weight);
            agg = Some(match agg {
              None => value,
              Some(cur) => zset_agg(aggregate, cur, value),
            });
          }
        }
      }
      let emit = match op {
        ZSetOp::Union => agg.is_some(),
        ZSetOp::Intersect => seen == stream_li.len(),
        ZSetOp::Diff => seen == 1 && from_first,
      };
      if emit {
        let score = agg.ok_or(Error::CorruptZSet)?;
        let sortable = zset_sortable_encode(score);
        let data_key = self.zset_data_key_of(version, &member);
        page_li.push(MutationEntry::put(&data_key, &zset_score_encode(score)));
        let index_key = self.zset_index_key_of(version, sortable, &member);
        page_li.push(MutationEntry::put(&index_key, &[]));
        cnt = cnt.saturating_add(1);
        if page_li.len() >= ZSET_ALGEBRA_PAGE_ROWS * 2 {
          self.zset_algebra_flush(&mut page_li).await?;
        }
      }
    }
    self.zset_algebra_flush(&mut page_li).await?;
    Ok(cnt)
  }

  /// Commits one page of result rows under the fresh version interval.
  async fn zset_algebra_flush(&self, page_li: &mut Vec<MutationEntry>) -> Result<()> {
    if page_li.is_empty() {
      return Ok(());
    }
    let txn = self.begin_txn().await?;
    self.finish_txn(txn, take(page_li)).await
  }

  /// Queues the partially written version of a failed store pass for GC.
  ///
  /// The reclaim runs on the error path of an already failing command, so its
  /// own failure must never mask the primary error. A retryable conflict is
  /// absorbed by a bounded retry, because losing the task leaks the orphan
  /// version forever; any other failure is real corruption and is reported by
  /// the next operation that touches the damaged keyspace.
  async fn zset_algebra_reclaim(&self, version: u64) {
    for _ in 0..ZSET_ALGEBRA_RECLAIM_RETRY {
      let txn = match self.begin_standalone_txn().await {
        Ok(txn) => txn,
        Err(Error::Kv(err)) if err.is_retryable() => continue,
        Err(_) => return,
      };
      let start_ts = txn.start_ts();
      let mut li = Vec::new();
      if self.push_gc_task(version, start_ts, &mut li).is_err() {
        return;
      }
      match self.finish_txn(txn, li).await {
        Ok(()) => return,
        Err(Error::Kv(err)) if err.is_retryable() => continue,
        Err(_) => return,
      }
    }
  }

  async fn zset_source_li(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<Vec<ZItem>>> {
    let meta_li = self.zset_load_key_li(view, key_li, mutation_li).await?;
    let mut out = Vec::with_capacity(meta_li.len());
    for meta in meta_li {
      match meta {
        Some(meta) => out.push(self.zset_item_li(view, &meta).await?),
        None => out.push(Vec::new()),
      }
    }
    Ok(out)
  }
}

fn zset_compute(
  source_li: Vec<Vec<ZItem>>,
  weight_li: &[f64],
  aggregate: ZAggregate,
  op: ZSetOp,
) -> Vec<ZItem> {
  let acc = match op {
    ZSetOp::Union => zset_union(source_li, weight_li, aggregate),
    ZSetOp::Intersect => zset_intersect(source_li, weight_li, aggregate),
    ZSetOp::Diff => zset_diff(source_li),
  };
  let mut item_li: Vec<ZItem> = acc
    .into_iter()
    .map(|(member, score)| ZItem::new(score, member))
    .collect();
  zset_item_sort(&mut item_li);
  item_li
}

fn zset_union(
  source_li: Vec<Vec<ZItem>>,
  weight_li: &[f64],
  aggregate: ZAggregate,
) -> HashMap<Vec<u8>, f64> {
  let mut acc: HashMap<Vec<u8>, f64> = HashMap::default();
  for (idx, source) in source_li.into_iter().enumerate() {
    let weight = weight_li.get(idx).copied().unwrap_or(1.0);
    for item in source {
      let value = zset_weighted(item.score, weight);
      acc
        .entry(item.member)
        .and_modify(|cur| *cur = zset_agg(aggregate, *cur, value))
        .or_insert(value);
    }
  }
  acc
}

fn zset_intersect(
  source_li: Vec<Vec<ZItem>>,
  weight_li: &[f64],
  aggregate: ZAggregate,
) -> HashMap<Vec<u8>, f64> {
  let mut iter = source_li.into_iter();
  let Some(first) = iter.next() else {
    return HashMap::default();
  };
  let first_weight = weight_li.first().copied().unwrap_or(1.0);
  let mut acc: HashMap<Vec<u8>, f64> = first
    .into_iter()
    .map(|item| (item.member, zset_weighted(item.score, first_weight)))
    .collect();
  for (offset, source) in iter.enumerate() {
    if acc.is_empty() {
      break;
    }
    let weight = weight_li.get(offset + 1).copied().unwrap_or(1.0);
    let mut next: HashMap<Vec<u8>, f64> = source
      .into_iter()
      .map(|item| (item.member, zset_weighted(item.score, weight)))
      .collect();
    acc.retain(|member, cur| match next.remove(member) {
      Some(value) => {
        *cur = zset_agg(aggregate, *cur, value);
        true
      }
      None => false,
    });
  }
  acc
}

fn zset_diff(source_li: Vec<Vec<ZItem>>) -> HashMap<Vec<u8>, f64> {
  let mut iter = source_li.into_iter();
  let Some(first) = iter.next() else {
    return HashMap::default();
  };
  let mut acc: HashMap<Vec<u8>, f64> = first
    .into_iter()
    .map(|item| (item.member, item.score))
    .collect();
  for source in iter {
    if acc.is_empty() {
      break;
    }
    for item in source {
      acc.remove(&item.member);
    }
  }
  acc
}

fn zset_weighted(score: f64, weight: f64) -> f64 {
  let value = score * weight;
  if value.is_nan() || value == 0.0 {
    0.0
  } else {
    value
  }
}

fn zset_agg(aggregate: ZAggregate, left: f64, right: f64) -> f64 {
  match aggregate {
    ZAggregate::Sum => {
      let sum = left + right;
      if sum.is_nan() || sum == 0.0 { 0.0 } else { sum }
    }
    ZAggregate::Min => {
      if right < left {
        right
      } else {
        left
      }
    }
    ZAggregate::Max => {
      if right > left {
        right
      } else {
        left
      }
    }
  }
}

fn zset_weight_check(key_cnt: usize, weight_li: &[f64]) -> Result<()> {
  if !weight_li.is_empty() && weight_li.len() != key_cnt {
    return Err(Error::BadOption);
  }
  for weight in weight_li {
    if weight.is_nan() {
      return Err(Error::BadFloat);
    }
  }
  Ok(())
}
