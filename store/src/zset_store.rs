//! Physical access to sorted-set metadata, rows, counters and rewrites.
//!
//! Reads share one snapshot with the metadata row. Every mutation reads the
//! metadata inside its optimistic transaction, so a concurrent writer of the
//! same container forces a prewrite conflict instead of a lost update. The
//! cardinality stays inline until a writer conflict or the split threshold
//! lazily promotes it to 64 counter shards.

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};

use crate::{
  Error, NoHook, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  store::View,
  store_ctx::{ExpiredLi, MetaDst},
  zset::{
    ZItem, ZSET_ENC_EXTERNAL, ZSET_ENC_INLINE, ZSET_SWEEP_PAGE, zset_check_meta, zset_data_end,
    zset_data_key, zset_data_start, zset_index_decode, zset_index_end, zset_index_key,
    zset_index_start, zset_inline_decode, zset_inline_encode, zset_inline_fits, zset_is_external,
    zset_is_inline, zset_item_sort, zset_meta_empty, zset_score_decode, zset_score_encode,
    zset_sortable_decode, zset_sortable_encode,
  },
};

/// Rows read by one page of a streaming sorted-set rewrite.
const ZSET_TRIM_STREAM_PAGE: u32 = 256;

/// Deleted interval of one large sorted-set trim rebuilt as a fresh version.
pub(crate) enum ZsetTrimSpan {
  /// Inclusive ascending rank interval to drop.
  Rank {
    /// First dropped rank.
    first: u64,
    /// Last dropped rank.
    last: u64,
  },
  /// Half-open score-order index key interval to drop.
  Score {
    /// Inclusive lower index row key.
    start: Vec<u8>,
    /// Exclusive upper index row key.
    end: Vec<u8>,
  },
  /// Half-open member-order primary row key interval to drop.
  Lex {
    /// Inclusive lower primary row key.
    start: Vec<u8>,
    /// Exclusive upper primary row key.
    end: Vec<u8>,
  },
}

/// One large trim rebuild requested from the sorted-set store.
pub(crate) struct ZsetTrimJob<'a> {
  /// Logical user key of the trimmed sorted set.
  pub(crate) key: &'a [u8],
  /// Metadata row of the generation being replaced.
  pub(crate) old_meta: &'a ValkeyMeta,
  /// Exact element count of the old generation.
  pub(crate) card: u64,
  /// Exact number of elements removed by this trim.
  pub(crate) removed: u64,
  /// Deleted interval rebuilt out of the fresh version.
  pub(crate) span: ZsetTrimSpan,
}

/// Borrowed staging state of one streaming sorted-set rewrite.
struct ZsetTrimStream<'a, B: KvClient + 'static> {
  /// Store owning the rewrite transaction.
  store: &'a ValkeyStore<B>,
  /// Optimistic transaction publishing the fresh version.
  txn: &'a mut TiKvTxn<B>,
  /// Old container version scanned for survivors.
  old_version: u64,
  /// Fresh version receiving the survivor rows.
  new_version: u64,
  /// Metadata key used as the primary key of every pipelined chunk.
  meta_key: &'a [u8],
  /// Whether any chunk of the unpublished version may have been written.
  written: &'a mut bool,
}

impl<B: KvClient + 'static> ZsetTrimStream<'_, B> {
  /// Streams the kept elements of one trim span into a fresh version.
  async fn write_span(&mut self, span: &ZsetTrimSpan, kept_expected: u64) -> Result<u64> {
    let kept = match span {
      ZsetTrimSpan::Rank { first, last } => self.write_index_rank((*first, *last)).await?,
      ZsetTrimSpan::Score { start, end } => {
        self
          .write_index_range((start.as_slice(), end.as_slice()))
          .await?
      }
      ZsetTrimSpan::Lex { start, end } => {
        self
          .write_data_range((start.as_slice(), end.as_slice()))
          .await?
      }
    };
    if kept != kept_expected {
      return Err(Error::CorruptZSet);
    }
    Ok(kept)
  }

  /// Streams an index scan and keeps rows outside one inclusive rank interval.
  async fn write_index_rank(&mut self, drop_rank: (u64, u64)) -> Result<u64> {
    let (start, end) = self.store.zset_index_range(self.old_version);
    let mut cursor = start.clone();
    let mut rank = 0_u64;
    let mut kept = 0_u64;
    loop {
      if cursor >= end {
        break;
      }
      let pair_li = {
        let view = View::Txn(self.txn);
        self
          .store
          .view_scan(&view, &cursor, &end, ZSET_TRIM_STREAM_PAGE)
          .await?
      };
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut row_mut = Vec::with_capacity(page_len.saturating_mul(2));
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        if rank < drop_rank.0 || rank > drop_rank.1 {
          let score = zset_sortable_decode(sortable);
          self.push_row(&member, sortable, score, &mut row_mut);
          kept = kept.saturating_add(1);
        }
        rank = rank.saturating_add(1);
        cursor = row_key;
        cursor.push(0);
      }
      self.flush_page(row_mut).await?;
      if page_len < usize::try_from(ZSET_TRIM_STREAM_PAGE).map_err(|_| Error::TooLarge)? {
        break;
      }
    }
    Ok(kept)
  }

  /// Streams an index scan and keeps rows outside one key interval.
  async fn write_index_range(&mut self, drop_range: (&[u8], &[u8])) -> Result<u64> {
    let (start, end) = self.store.zset_index_range(self.old_version);
    let mut cursor = start.clone();
    let mut kept = 0_u64;
    loop {
      if cursor >= end {
        break;
      }
      let pair_li = {
        let view = View::Txn(self.txn);
        self
          .store
          .view_scan(&view, &cursor, &end, ZSET_TRIM_STREAM_PAGE)
          .await?
      };
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut row_mut = Vec::with_capacity(page_len.saturating_mul(2));
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        let dropped = row_key.as_slice() >= drop_range.0 && row_key.as_slice() < drop_range.1;
        if !dropped {
          let score = zset_sortable_decode(sortable);
          self.push_row(&member, sortable, score, &mut row_mut);
          kept = kept.saturating_add(1);
        }
        cursor = row_key;
        cursor.push(0);
      }
      self.flush_page(row_mut).await?;
      if page_len < usize::try_from(ZSET_TRIM_STREAM_PAGE).map_err(|_| Error::TooLarge)? {
        break;
      }
    }
    Ok(kept)
  }

  /// Streams primary rows and keeps members outside one key interval.
  async fn write_data_range(&mut self, drop_range: (&[u8], &[u8])) -> Result<u64> {
    let start = zset_data_start(
      self.store.org_id,
      self.store.phys_db.get(),
      self.old_version,
    );
    let end = zset_data_end(
      self.store.org_id,
      self.store.phys_db.get(),
      self.old_version,
    );
    let mut cursor = start.clone();
    let mut kept = 0_u64;
    loop {
      if cursor >= end {
        break;
      }
      let pair_li = {
        let view = View::Txn(self.txn);
        self
          .store
          .view_scan(&view, &cursor, &end, ZSET_TRIM_STREAM_PAGE)
          .await?
      };
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut row_mut = Vec::with_capacity(page_len.saturating_mul(2));
      for (row_key, value) in pair_li {
        let dropped = row_key.as_slice() >= drop_range.0 && row_key.as_slice() < drop_range.1;
        if !dropped {
          let member = row_key
            .strip_prefix(start.as_slice())
            .ok_or(Error::CorruptZSet)?
            .to_vec();
          let score = zset_score_decode(&value)?;
          let sortable = zset_sortable_encode(score);
          self.push_row(&member, sortable, score, &mut row_mut);
          kept = kept.saturating_add(1);
        }
        cursor = row_key;
        cursor.push(0);
      }
      self.flush_page(row_mut).await?;
      if page_len < usize::try_from(ZSET_TRIM_STREAM_PAGE).map_err(|_| Error::TooLarge)? {
        break;
      }
    }
    Ok(kept)
  }

  /// Appends the primary and index rows of one survivor of the fresh version.
  fn push_row(
    &self,
    member: &[u8],
    sortable: u64,
    score: f64,
    mutation_li: &mut Vec<MutationEntry>,
  ) {
    let data_key = self.store.zset_data_key_of(self.new_version, member);
    mutation_li.push(MutationEntry::put(&data_key, &zset_score_encode(score)));
    let index_key = self
      .store
      .zset_index_key_of(self.new_version, sortable, member);
    mutation_li.push(MutationEntry::put(&index_key, &[]));
  }

  /// Flushes one bounded mutation page of the unpublished version.
  async fn flush_page(&mut self, mutation_li: Vec<MutationEntry>) -> Result<()> {
    self
      .store
      .stream_flush_batch_tracked(self.txn, self.meta_key, mutation_li, self.written)
      .await
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Builds one primary score row of the bound container.
  pub(crate) fn zset_data_key_of(&self, version: u64, member: &[u8]) -> Vec<u8> {
    zset_data_key(self.org_id, self.phys_db.get(), version, member)
  }

  /// Builds one score-order index row of the bound container.
  pub(crate) fn zset_index_key_of(&self, version: u64, sortable: u64, member: &[u8]) -> Vec<u8> {
    zset_index_key(self.org_id, self.phys_db.get(), version, sortable, member)
  }

  /// Half-open score-order range of one version.
  pub(crate) fn zset_index_range(&self, version: u64) -> (Vec<u8>, Vec<u8>) {
    (
      zset_index_start(self.org_id, self.phys_db.get(), version),
      zset_index_end(self.org_id, self.phys_db.get(), version),
    )
  }

  /// Loads the metadata of one sorted set and purges an expired container.
  pub(crate) async fn zset_load_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let meta_li = self
      .zset_load_key_li(view, &[key.to_vec()], mutation_li)
      .await?;
    Ok(meta_li.into_iter().next().flatten())
  }

  /// Loads several sorted sets in one snapshot.
  ///
  /// Expired slots become `None` and are dropped inside the caller's
  /// transaction. Any live slot of another type is a `WRONGTYPE` error.
  pub(crate) async fn zset_load_key_li(
    &self,
    view: &View<'_, B>,
    key_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Vec<Option<ValkeyMeta>>> {
    let (meta_li, expired_li) = self.load_meta_view(view, key_li).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li).await?;
    }
    for meta in meta_li.iter().flatten() {
      if meta.kind != ValkeyType::ZSet {
        return Err(Error::WrongType);
      }
      if !zset_is_inline(meta) && !zset_is_external(meta) {
        return Err(Error::CorruptMeta);
      }
    }
    Ok(meta_li)
  }

  /// Loads an `*STORE` destination without a type check.
  pub(crate) async fn zset_load_dst_view(
    &self,
    view: &View<'_, B>,
    key: &[u8],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    for (expired_key, meta) in &expired_li {
      self.push_drop(expired_key, meta, mutation_li).await?;
    }
    Ok(meta_li.pop().flatten())
  }

  /// Rebuilds one external sorted set without a large deleted interval.
  ///
  /// Survivors are streamed page by page into an unpublished version inside
  /// one optimistic transaction, flushing each bounded page as a pipelined
  /// chunk. The metadata row is published only by the final commit together
  /// with the old version GC, so readers keep the old snapshot and outbound
  /// CDC never observes unpublished sub-rows. A failed or conflicted commit
  /// reclaims the unpublished version through the shared lifecycle helpers.
  pub(crate) async fn zset_trim_rewrite(
    &self,
    mut txn: TiKvTxn<B>,
    job: ZsetTrimJob<'_>,
  ) -> Result<()> {
    let ZsetTrimJob {
      key,
      old_meta,
      card,
      removed,
      span,
    } = job;
    let kept_expected = card.checked_sub(removed).ok_or(Error::CorruptZSet)?;
    if kept_expected == 0 {
      let mut final_li = Vec::new();
      self.push_drop(key, old_meta, &mut final_li).await?;
      return self.finish_txn(txn, final_li).await;
    }
    let new_version = self.next_version(&txn, Some(old_meta)).await?;
    let meta_key = self.meta_key_of(key);
    let mut written = false;
    let stream_out = {
      let mut stream = ZsetTrimStream {
        store: self,
        txn: &mut txn,
        old_version: old_meta.version,
        new_version,
        meta_key: &meta_key,
        written: &mut written,
      };
      stream.write_span(&span, kept_expected).await
    };
    let kept_cnt = match stream_out {
      Ok(cnt) => cnt,
      Err(err) => {
        let original = self
          .abort_unpublished_version_if_written(&mut txn, new_version, written, err)
          .await;
        return Err(original);
      }
    };
    let next_meta = match zset_trim_meta(old_meta, new_version, kept_cnt) {
      Ok(meta) => meta,
      Err(err) => {
        let original = self
          .abort_unpublished_version_if_written(&mut txn, new_version, written, err)
          .await;
        return Err(original);
      }
    };
    let mut final_li = Vec::new();
    if let Err(err) = self.push_meta(key, &next_meta, &mut final_li) {
      let original = self
        .abort_unpublished_version_if_written(&mut txn, new_version, written, err)
        .await;
      return Err(original);
    }
    if let Err(err) = self.push_gc(old_meta, &mut final_li).await {
      let original = self
        .abort_unpublished_version_if_written(&mut txn, new_version, written, err)
        .await;
      return Err(original);
    }
    self
      .commit_published_version::<NoHook, Error>(txn, final_li, &[key], new_version, &NoHook)
      .await
  }

  /// Loads one sorted-set metadata row for a read-only command.
  pub(crate) async fn zset_load_read(
    &self,
    view: &View<'_, B>,
    key: &[u8],
  ) -> Result<(Option<ValkeyMeta>, ExpiredLi)> {
    let (mut meta_li, expired_li) = self.load_meta_view(view, &[key.to_vec()]).await?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      zset_check_meta(meta)?;
    }
    Ok((meta, expired_li))
  }

  /// Reads every element of one sorted set in score order.
  pub(crate) async fn zset_item_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<Vec<ZItem>> {
    if zset_is_inline(meta) {
      let mut item_li = zset_inline_decode(&meta.ext_header)?;
      zset_item_sort(&mut item_li);
      return Ok(item_li);
    }
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor = start.clone();
    let mut out = Vec::new();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, ZSET_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &key)?;
        out.push(ZItem::new(zset_sortable_decode(sortable), member));
        cursor = key;
        cursor.push(0);
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Reads the scores of a batch of members.
  pub(crate) async fn zset_score_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<Option<f64>>> {
    let key_li: Vec<Vec<u8>> = member_li
      .iter()
      .map(|member| self.zset_data_key_of(version, member))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    let mut out = Vec::with_capacity(value_li.len());
    for value in value_li {
      out.push(match value {
        Some(raw) => Some(zset_score_decode(&raw)?),
        None => None,
      });
    }
    Ok(out)
  }

  /// Whether each member owns a primary row in one sorted-set version.
  pub(crate) async fn zset_member_exists_li(
    &self,
    view: &View<'_, B>,
    version: u64,
    member_li: &[Vec<u8>],
  ) -> Result<Vec<bool>> {
    let key_li: Vec<Vec<u8>> = member_li
      .iter()
      .map(|member| self.zset_data_key_of(version, member))
      .collect();
    let value_li = self.view_get_li(view, key_li).await?;
    Ok(value_li.iter().map(Option::is_some).collect())
  }

  /// Cardinality of one live sorted set.
  pub(crate) async fn zset_card_view(&self, view: &View<'_, B>, meta: &ValkeyMeta) -> Result<u64> {
    self.counter_total(view, meta).await
  }

  /// Stores a complete sorted-set body over any previous container.
  ///
  /// A small body stays inline in the metadata row. Any body that no longer
  /// fits, and every rewrite of an already external set, allocates a fresh
  /// version and rewrites every element as an external row. An external sorted
  /// set never demotes back to inline. A destination of another type is
  /// replaced: its metadata row is deleted and its rows are queued for GC.
  pub(crate) async fn zset_store(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    dst: MetaDst<'_>,
    mut item_li: Vec<ZItem>,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    zset_item_sort(&mut item_li);
    if item_li.is_empty() {
      if let Some(meta) = dst.old {
        self.push_drop(key, meta, mutation_li).await?;
      }
      return Ok(());
    }
    let inline = zset_inline_fits(&item_li, self.container_inline_max_byte());
    let keep_external = dst
      .old
      .is_some_and(|meta| meta.kind == ValkeyType::ZSet && zset_is_external(meta));
    if inline && !keep_external {
      if let Some(meta) = dst
        .old
        .filter(|meta| meta.kind == ValkeyType::ZSet && zset_is_inline(meta))
      {
        let mut next = meta.clone();
        next.expire_at_ms = dst.expire_at_ms;
        next.encoding = ZSET_ENC_INLINE;
        next.len_mode = 0;
        next.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
        next.ext_header = zset_inline_encode(&item_li)?;
        return self.push_meta(key, &next, mutation_li);
      }
      let version = self.next_version(txn, dst.old).await?;
      let mut meta = ValkeyMeta::new(ValkeyType::ZSet, version);
      meta.expire_at_ms = dst.expire_at_ms;
      meta.exact_len = i64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?;
      meta.ext_header = zset_inline_encode(&item_li)?;
      self.push_meta(key, &meta, mutation_li)?;
      if let Some(old) = dst.old {
        self.push_gc(old, mutation_li).await?;
      }
      return Ok(());
    }
    self
      .zset_write_external(txn, key, dst, &item_li, mutation_li)
      .await
  }

  /// Writes one external sorted-set version with both indexes and cardinality.
  async fn zset_write_external(
    &self,
    txn: &TiKvTxn<B>,
    key: &[u8],
    dst: MetaDst<'_>,
    item_li: &[ZItem],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    let version = self.next_version(txn, dst.old).await?;
    for item in item_li {
      let sortable = zset_sortable_encode(item.score);
      let data_key = self.zset_data_key_of(version, &item.member);
      mutation_li.push(MutationEntry::put(
        &data_key,
        &zset_score_encode(item.score),
      ));
      let index_key = self.zset_index_key_of(version, sortable, &item.member);
      mutation_li.push(MutationEntry::put(&index_key, &[]));
    }
    let meta = ValkeyMeta {
      kind: ValkeyType::ZSet,
      version,
      expire_at_ms: dst.expire_at_ms,
      encoding: ZSET_ENC_EXTERNAL,
      len_mode: 0,
      exact_len: i64::try_from(item_li.len()).map_err(|_| Error::TooLarge)?,
      ext_header: zset_meta_empty(),
    };
    self.push_meta(key, &meta, mutation_li)?;
    if let Some(old) = dst.old {
      self.push_gc(old, mutation_li).await?;
    }
    Ok(())
  }
}

/// Builds the metadata row of one freshly rewritten external sorted set.
fn zset_trim_meta(old_meta: &ValkeyMeta, version: u64, kept_cnt: u64) -> Result<ValkeyMeta> {
  Ok(ValkeyMeta {
    kind: ValkeyType::ZSet,
    version,
    expire_at_ms: old_meta.expire_at_ms,
    encoding: ZSET_ENC_EXTERNAL,
    len_mode: 0,
    exact_len: i64::try_from(kept_cnt).map_err(|_| Error::TooLarge)?,
    ext_header: zset_meta_empty(),
  })
}
