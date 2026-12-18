//! Valkey Set algebra: intersection, union, difference and their store forms.
//!
//! Every operation streams its inputs in bounded pages. Intersection drives the
//! smallest input and probes the remaining members in byte-bounded batches, so
//! an empty intersection keeps no linear work memory. Difference pages the
//! first input and probes the later sets, and union pages every input while
//! keeping only the distinct result. The `*STORE` forms build the target
//! version page by page inside one transaction and publish the metadata row
//! atomically; a failure rolls the transaction back and queues the unpublished
//! version for `SYS_VALKEY_GC`.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry, ReadMode, TiKvTxn};
use ihash::HashSet;

use crate::{
  Error, INLINE_MAX_ITEMS, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  encode_meta,
  key::{COUNTER_SHARD_CNT, PROBE_BYTE_MAX, PROBE_ROW_MAX},
  set::{
    SET_ENC_EXTERNAL, SET_INLINE_ITEM_OVERHEAD, SET_INLINE_LIST_OVERHEAD, SetMemberCursor, SetProbe,
  },
  store::View,
  store_ctx::MetaDst,
};

/// Number of hash slots of one external set.
const SHARD_CNT: usize = COUNTER_SHARD_CNT as usize;

/// Set operation selected by one algebra command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SetOp {
  /// Members present in every input.
  Intersect,
  /// Members present in any input.
  Union,
  /// Members of the first input missing from every later input.
  Diff,
}

/// Paged source of one algebra result.
struct AlgebraSource {
  /// Operation selecting the page derivation.
  op: SetOp,
  /// Cursor over the driving set of intersection or difference.
  base_cursor: Option<SetMemberCursor>,
  /// Prepared probes of the remaining sets.
  probe_li: Vec<SetProbe>,
  /// Cursors over the union inputs.
  union_cursor_li: Vec<SetMemberCursor>,
  /// Next union cursor to read.
  union_idx: usize,
}

impl AlgebraSource {
  /// Produces the next non-empty result page, or an empty page at the end.
  async fn next_page<B: KvClient + 'static>(
    &mut self,
    store: &ValkeyStore<B>,
    view: &View<'_, B>,
  ) -> Result<Vec<Vec<u8>>> {
    match self.op {
      SetOp::Intersect | SetOp::Diff => {
        let keep = self.op == SetOp::Intersect;
        loop {
          let page = match self.base_cursor.as_mut() {
            Some(cursor) => {
              store
                .set_cursor_page(view, cursor, PROBE_ROW_MAX, PROBE_BYTE_MAX)
                .await?
            }
            None => return Ok(Vec::new()),
          };
          if page.is_empty() {
            return Ok(Vec::new());
          }
          let kept = store
            .set_filter_probes(view, &self.probe_li, page, keep)
            .await?;
          if !kept.is_empty() {
            return Ok(kept);
          }
        }
      }
      SetOp::Union => loop {
        let page = match self.union_cursor_li.get_mut(self.union_idx) {
          Some(cursor) => {
            store
              .set_cursor_page(view, cursor, PROBE_ROW_MAX, PROBE_BYTE_MAX)
              .await?
          }
          None => return Ok(Vec::new()),
        };
        if page.is_empty() {
          self.union_idx = self.union_idx.saturating_add(1);
          continue;
        }
        return Ok(page);
      },
    }
  }
}

/// Target version state of one streaming `*STORE`.
struct StoreStream {
  /// New container version owning the staged rows.
  version: u64,
  /// Member count per hash slot of the new version.
  slot_len_li: [u64; SHARD_CNT],
  /// Members written so far.
  count: u64,
  /// Logical metadata key of the destination.
  meta_key: Vec<u8>,
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SINTER`: members present in every input set.
  pub async fn sinter(&self, key_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
    self.set_read(key_li, SetOp::Intersect).await
  }

  /// `SINTERCARD`: intersection cardinality, capped by `limit` when non-zero.
  ///
  /// The smallest input is streamed in bounded pages and every page stops as
  /// soon as the requested limit is reached, so a huge intersection never
  /// materializes.
  pub async fn sintercard(&self, key_li: &[Vec<u8>], limit: usize) -> Result<u64> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta_li = self
      .set_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let cnt = self.set_intersect_card(&view, &meta_li, limit).await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(cnt)
  }

  async fn set_intersect_card(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
    limit: usize,
  ) -> Result<u64> {
    let mut source = self
      .set_prepare_source(view, meta_li, SetOp::Intersect)
      .await?;
    let mut cnt = 0_usize;
    loop {
      let page = source.next_page(self, view).await?;
      if page.is_empty() {
        return u64::try_from(cnt).map_err(|_| Error::TooLarge);
      }
      cnt = cnt.saturating_add(page.len());
      if limit != 0 && cnt >= limit {
        return u64::try_from(limit).map_err(|_| Error::TooLarge);
      }
    }
  }

  /// Keeps or drops the members present in every probe of `probe_li`.
  async fn set_filter_probes(
    &self,
    view: &View<'_, B>,
    probe_li: &[SetProbe],
    mut member_li: Vec<Vec<u8>>,
    keep: bool,
  ) -> Result<Vec<Vec<u8>>> {
    for probe in probe_li {
      if member_li.is_empty() {
        break;
      }
      let flag_li = self.set_probe_contains_li(view, probe, &member_li).await?;
      member_li = apply_keep(member_li, flag_li, keep);
    }
    Ok(member_li)
  }

  /// `SUNION`: members present in any input set.
  pub async fn sunion(&self, key_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
    self.set_read(key_li, SetOp::Union).await
  }

  /// `SDIFF`: members of the first input missing from every later input.
  pub async fn sdiff(&self, key_li: &[Vec<u8>]) -> Result<Vec<Vec<u8>>> {
    self.set_read(key_li, SetOp::Diff).await
  }

  /// `SINTERSTORE`: replaces `dst` with the intersection and returns its size.
  pub async fn sinterstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.sinterstore_with_hook(dst, key_li, &NoHook).await
  }

  /// `SINTERSTORE` with a secondary-index hook running in the same transaction.
  pub async fn sinterstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error> + Into<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.set_store_op(dst, key_li, SetOp::Intersect, hook).await
  }

  /// `SUNIONSTORE`: replaces `dst` with the union and returns its size.
  pub async fn sunionstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.sunionstore_with_hook(dst, key_li, &NoHook).await
  }

  /// `SUNIONSTORE` with a secondary-index hook running in the same transaction.
  pub async fn sunionstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error> + Into<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.set_store_op(dst, key_li, SetOp::Union, hook).await
  }

  /// `SDIFFSTORE`: replaces `dst` with the difference and returns its size.
  pub async fn sdiffstore(&self, dst: &[u8], key_li: &[Vec<u8>]) -> Result<u64> {
    self.sdiffstore_with_hook(dst, key_li, &NoHook).await
  }

  /// `SDIFFSTORE` with a secondary-index hook running in the same transaction.
  pub async fn sdiffstore_with_hook<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error> + Into<Error>,
    E: From<Error> + From<H::Error>,
  {
    self.set_store_op(dst, key_li, SetOp::Diff, hook).await
  }

  /// Computes one algebra result in a read transaction.
  async fn set_read(&self, key_li: &[Vec<u8>], op: SetOp) -> Result<Vec<Vec<u8>>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta_li = self
      .set_load_key_li(&view, key_li, &mut mutation_li)
      .await?;
    let member_li = match op {
      SetOp::Intersect => self.set_intersect_read(&view, &meta_li).await?,
      SetOp::Union => self.set_union_read(&view, &meta_li).await?,
      SetOp::Diff => self.set_diff_read(&view, &meta_li).await?,
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(member_li)
  }

  async fn set_intersect_read(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
  ) -> Result<Vec<Vec<u8>>> {
    let mut source = self
      .set_prepare_source(view, meta_li, SetOp::Intersect)
      .await?;
    let mut out = Vec::new();
    loop {
      let page = source.next_page(self, view).await?;
      if page.is_empty() {
        return Ok(out);
      }
      out.extend(page);
    }
  }

  async fn set_diff_read(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
  ) -> Result<Vec<Vec<u8>>> {
    let mut source = self.set_prepare_source(view, meta_li, SetOp::Diff).await?;
    let mut out = Vec::new();
    loop {
      let page = source.next_page(self, view).await?;
      if page.is_empty() {
        return Ok(out);
      }
      out.extend(page);
    }
  }

  async fn set_union_read(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
  ) -> Result<Vec<Vec<u8>>> {
    let mut source = self.set_prepare_source(view, meta_li, SetOp::Union).await?;
    let mut union: HashSet<Vec<u8>> = HashSet::default();
    loop {
      let page = source.next_page(self, view).await?;
      if page.is_empty() {
        break;
      }
      for member in page {
        union.insert(member);
      }
    }
    Ok(union.into_iter().collect())
  }

  /// Builds the paged result source of one algebra operation.
  async fn set_prepare_source(
    &self,
    view: &View<'_, B>,
    meta_li: &[Option<ValkeyMeta>],
    op: SetOp,
  ) -> Result<AlgebraSource> {
    let mut source = AlgebraSource {
      op,
      base_cursor: None,
      probe_li: Vec::new(),
      union_cursor_li: Vec::new(),
      union_idx: 0,
    };
    match op {
      SetOp::Intersect => {
        let mut live_li: Vec<&ValkeyMeta> = Vec::with_capacity(meta_li.len());
        for slot in meta_li {
          let Some(meta) = slot else {
            return Ok(source);
          };
          live_li.push(meta);
        }
        if live_li.is_empty() {
          return Ok(source);
        }
        let mut best = 0_usize;
        let mut best_card = u64::MAX;
        for (idx, meta) in live_li.iter().enumerate() {
          let card = self.set_card_view(view, meta).await?;
          if card == 0 {
            return Ok(source);
          }
          if card < best_card {
            best = idx;
            best_card = card;
          }
        }
        let base = live_li[best];
        source.base_cursor = Some(self.set_member_cursor(base)?);
        let mut seen: HashSet<u64> = HashSet::default();
        seen.insert(base.version);
        for (idx, meta) in live_li.iter().enumerate() {
          if idx == best || !seen.insert(meta.version) {
            continue;
          }
          source.probe_li.push(self.set_probe(meta)?);
        }
      }
      SetOp::Diff => {
        let Some(first) = meta_li.first().and_then(Option::as_ref) else {
          return Ok(source);
        };
        let mut seen: HashSet<u64> = HashSet::default();
        for meta in meta_li.iter().skip(1).flatten() {
          // A later input equal to the first set subtracts every member.
          if meta.version == first.version {
            return Ok(source);
          }
          if !seen.insert(meta.version) {
            continue;
          }
          source.probe_li.push(self.set_probe(meta)?);
        }
        source.base_cursor = Some(self.set_member_cursor(first)?);
      }
      SetOp::Union => {
        for meta in meta_li.iter().flatten() {
          source.union_cursor_li.push(self.set_member_cursor(meta)?);
        }
      }
    }
    Ok(source)
  }

  /// Computes one algebra result and stores it into `dst` atomically.
  ///
  /// Only the source keys are type checked. The destination may hold any type:
  /// its metadata is deleted and its external rows are queued for GC when the
  /// computed set replaces or empties it. Results that outgrow the inline bound
  /// are flushed page by page into an unpublished version whose metadata row is
  /// visible only at commit.
  async fn set_store_op<H, E>(
    &self,
    dst: &[u8],
    key_li: &[Vec<u8>],
    op: SetOp,
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error> + Into<Error>,
    E: From<Error> + From<H::Error>,
  {
    let mut txn = self.begin_txn().await?;
    let view = View::Snapshot {
      ts: txn.start_ts(),
      mode: ReadMode::Leader,
    };
    let mut cleanup_li = Vec::new();
    let src_meta_li = self
      .set_load_algebra_li(&view, key_li, &mut cleanup_li, dst)
      .await?;
    let (mut dst_meta_li, dst_expired_li) = self.load_meta_view(&view, &[dst.to_vec()]).await?;
    let dst_live = dst_meta_li.pop().flatten();
    let dst_expired = dst_expired_li.into_iter().next().map(|(_, meta)| meta);
    let old_dst_meta = dst_live.as_ref().or(dst_expired.as_ref());
    let inline_max = self.container_inline_max_byte();
    let mut source = self.set_prepare_source(&view, &src_meta_li, op).await?;
    let mut buffer_li: Vec<Vec<u8>> = Vec::new();
    let mut buffer_byte = SET_INLINE_LIST_OVERHEAD;
    let mut stream: Option<StoreStream> = None;
    let dedup = op == SetOp::Union;
    loop {
      let page = source.next_page(self, &view).await?;
      if page.is_empty() {
        break;
      }
      if let Some(state) = stream.as_mut() {
        if let Err(err) = self.set_stream_page(&mut txn, state, page, dedup).await {
          let version = state.version;
          let original = self.abort_unpublished_version(&mut txn, version, err).await;
          return Err(E::from(original));
        }
        continue;
      }
      let mut page_iter = page.into_iter();
      while let Some(member) = page_iter.next() {
        if dedup && buffer_li.iter().any(|item| item == &member) {
          continue;
        }
        let next_byte = buffer_byte
          .saturating_add(SET_INLINE_ITEM_OVERHEAD)
          .saturating_add(member.len());
        let fits = buffer_li.len() < INLINE_MAX_ITEMS && next_byte <= inline_max;
        buffer_byte = next_byte;
        buffer_li.push(member);
        if fits {
          continue;
        }
        let count = u64::try_from(buffer_li.len()).map_err(|_| Error::TooLarge)?;
        let version = self.next_version(&txn, old_dst_meta).await?;
        let slot_len_li = match self
          .set_stream_begin(&mut txn, dst, version, &buffer_li)
          .await
        {
          Ok(out) => out,
          Err(err) => {
            let original = self.abort_unpublished_version(&mut txn, version, err).await;
            return Err(E::from(original));
          }
        };
        buffer_li.clear();
        buffer_byte = SET_INLINE_LIST_OVERHEAD;
        let mut state = StoreStream {
          version,
          slot_len_li,
          count,
          meta_key: self.meta_key_of(dst),
        };
        let rest: Vec<Vec<u8>> = page_iter.by_ref().collect();
        if !rest.is_empty()
          && let Err(err) = self
            .set_stream_page(&mut txn, &mut state, rest, dedup)
            .await
        {
          let original = self.abort_unpublished_version(&mut txn, version, err).await;
          return Err(E::from(original));
        }
        stream = Some(state);
        break;
      }
    }
    if let Some(state) = stream {
      let version = state.version;
      let mut final_li = Vec::new();
      let meta = ValkeyMeta {
        kind: ValkeyType::Set,
        version,
        expire_at_ms: 0,
        encoding: SET_ENC_EXTERNAL,
        len_mode: 1,
        exact_len: -1,
        ext_header: Vec::new(),
      };
      let meta_key = self.meta_key_of(dst);
      let meta_value = match encode_meta(&meta) {
        Ok(value) => value,
        Err(err) => {
          let original = self.abort_unpublished_version(&mut txn, version, err).await;
          return Err(E::from(original));
        }
      };
      final_li.push(MutationEntry::put(&meta_key, &meta_value));
      if let Err(err) = self.set_push_external_len(version, &state.slot_len_li, true, &mut final_li)
      {
        let original = self.abort_unpublished_version(&mut txn, version, err).await;
        return Err(E::from(original));
      }
      if let Some(old) = old_dst_meta
        && let Err(err) = self.push_gc(old, &mut final_li).await
      {
        let original = self.abort_unpublished_version(&mut txn, version, err).await;
        return Err(E::from(original));
      }
      final_li.extend(cleanup_li);
      self
        .commit_published_version::<H, E>(txn, final_li, &[dst], version, hook)
        .await?;
      return Ok(state.count);
    }
    if buffer_li.is_empty() {
      let mut mutation_li = cleanup_li;
      if let Some(old) = old_dst_meta {
        self.push_drop(dst, old, &mut mutation_li).await?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
        .await?;
      return Ok(0);
    }
    let cnt = u64::try_from(buffer_li.len()).map_err(|_| Error::TooLarge)?;
    let mut mutation_li = cleanup_li;
    if dst_live.is_none()
      && let Some(expired) = dst_expired.as_ref()
    {
      self.push_drop(dst, expired, &mut mutation_li).await?;
    }
    self
      .set_store(
        &txn,
        dst,
        MetaDst {
          old: dst_live.as_ref(),
          expire_at_ms: 0,
        },
        buffer_li,
        &mut mutation_li,
      )
      .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[dst], hook)
      .await?;
    Ok(cnt)
  }

  /// Starts the unpublished target version and stages the first member page.
  async fn set_stream_begin(
    &self,
    txn: &mut TiKvTxn<B>,
    dst: &[u8],
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<[u64; SHARD_CNT]> {
    let meta_key = self.meta_key_of(dst);
    let mut slot_len_li = [0_u64; SHARD_CNT];
    let mut row_li = Vec::with_capacity(member_li.len().saturating_mul(2));
    self.set_push_external_page(version, member_li, &mut slot_len_li, &mut row_li)?;
    self.stream_flush_batch(txn, &meta_key, row_li).await?;
    Ok(slot_len_li)
  }

  /// Stages one result page into an already started target version.
  async fn set_stream_page(
    &self,
    txn: &mut TiKvTxn<B>,
    state: &mut StoreStream,
    member_li: Vec<Vec<u8>>,
    dedup: bool,
  ) -> Result<()> {
    let member_li = if dedup && !member_li.is_empty() {
      let exists_li = {
        let txn_view = View::Txn(&*txn);
        self
          .set_member_exists_li(&txn_view, state.version, &member_li)
          .await?
      };
      member_li
        .into_iter()
        .zip(exists_li)
        .filter_map(|(member, exists)| (!exists).then_some(member))
        .collect()
    } else {
      member_li
    };
    if member_li.is_empty() {
      return Ok(());
    }
    let mut row_li = Vec::with_capacity(member_li.len().saturating_mul(2));
    self.set_push_external_page(
      state.version,
      &member_li,
      &mut state.slot_len_li,
      &mut row_li,
    )?;
    self
      .stream_flush_batch(txn, &state.meta_key, row_li)
      .await?;
    state.count = state
      .count
      .saturating_add(u64::try_from(member_li.len()).map_err(|_| Error::TooLarge)?);
    Ok(())
  }
}

/// Applies one membership flag list to a member list.
fn apply_keep(member_li: Vec<Vec<u8>>, flag_li: Vec<bool>, keep: bool) -> Vec<Vec<u8>> {
  member_li
    .into_iter()
    .zip(flag_li)
    .filter(|(_, flag)| *flag == keep)
    .map(|(member, _)| member)
    .collect()
}
