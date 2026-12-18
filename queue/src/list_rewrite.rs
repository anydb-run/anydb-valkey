//! Unseen-version rewrites of chunked and AutoID lists.
//!
//! A large edit allocates a fresh version and persists an unpublished rewrite
//! marker with the expected content shape in the allocation transaction. Every
//! later batch writes chunk rows and their directory rows, validates the old
//! version, and the publish transaction swaps the metadata row while removing
//! the marker. A failed or cancelled rewrite deletes the marker and queues the
//! version interval for GC so outbound CDC retires its pending projection.

use anydb_autoid::AutoIdKind;
use anydb_base::xxh3_64;
use anydb_kv::{KvClient, KvError, MutationEntry, TiKvTxn};
use anydb_valkey_store::{
  ADAPTIVE_COUNTER_SHARD_CNT, CounterDelta, Error as StoreError, ValkeyMeta, ValkeyType,
};
use hio::r#trait::RemoteWake;

use crate::{
  autoid::auto_slot,
  cfg::{LIST_CHUNK_BYTE_MAX, LIST_ENC_AUTOID, LIST_LEN_MODE_SHARDED, queue_seq_key},
  chunk::ListChunk,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  list_chunk_row::{CHUNK_SCAN_PAGE, ChunkRow, chunk_of, pack_chunk},
  list_ext::{chunk_width, set_chunk_width},
  list_payload::encode_payload,
  list_rewrite_gc::{list_rewrite_global_key, recover_scope_orphan_list_rewrite},
  list_rewrite_marker::{
    ListRewriteMarker, decode_list_rewrite_marker, encode_list_rewrite_marker_lease,
    list_rewrite_marker_key,
  },
};

/// Mutations staged by one rewrite transaction batch.
const REWRITE_BATCH_MUT: usize = 32;
/// Number of AutoID length counter shards as a `usize`.
const SHARD_CNT: usize = ADAPTIVE_COUNTER_SHARD_CNT as usize;

/// Resolution of one publish transaction commit.
enum PublishCommit {
  /// The publish committed and made the new version live.
  Committed {
    /// Whether the commit landed outside the database-map lease window.
    lease_expired: bool,
  },
  /// The publish failed and provably left the old version live.
  NotCommitted(Error),
  /// The publish may have landed and cannot be confirmed yet.
  Unknown(Error),
}

/// Overall outcome of writing one unseen rewrite version.
enum RewriteOutcome {
  /// The metadata publish committed and made the new version live.
  Published,
  /// The publish committed but its database-map lease had already expired.
  PublishedLeaseExpired(Error),
  /// The rewrite failed and definitely left the old version live.
  NotCommitted(Error),
  /// The publish commit outcome cannot be confirmed from its error alone.
  Unknown(Error),
}

/// Borrowed marker identity shared by every staging transaction of a rewrite.
struct RewriteMarkerRef<'a> {
  /// Expected marker shape.
  shape: ListRewriteMarker,
  /// Marker row of this rewrite version.
  marker_key: &'a [u8],
  /// Global orphan discovery row of this rewrite version.
  global_key: &'a [u8],
}

/// Borrowed inputs of one AutoID counter staging pass.
struct RewriteStage<'a> {
  /// User key validated by every staging transaction.
  key: &'a [u8],
  /// Expected metadata row validated by every staging transaction.
  old_meta: &'a ValkeyMeta,
  /// Fresh version receiving the counter shards.
  new_version: u64,
  /// First AutoID sequence reserved for the rewritten chunks.
  chunk_seq: i64,
  /// Ordered chunk rows of the fresh version.
  chunk_li: &'a RewriteRowLi,
  /// Marker identity shared by every staging transaction.
  marker: &'a RewriteMarkerRef<'a>,
}

/// Ordered chunk rows of one rewritten list version.
pub(crate) type RewriteRowLi = Vec<(Vec<u8>, ListChunk)>;

/// Inputs of one chunked list rewrite batch sequence.
struct RewritePlan<'a> {
  /// User key overwritten at publish time.
  key: &'a [u8],
  /// Expected metadata row validated by every batch.
  old_meta: &'a ValkeyMeta,
  /// Digest of the old chunk rows validated at publish time.
  digest: u64,
  /// Fresh version receiving the rewritten chunks.
  new_version: u64,
  /// First AutoID sequence reserved for the rewritten chunks.
  chunk_seq: i64,
  /// Ordered chunk rows of the fresh version.
  chunk_li: RewriteRowLi,
  /// Number of logical elements in the fresh version.
  total: usize,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Rewrites one list from a kept element snapshot.
  pub(crate) async fn list_rewrite_snapshot(
    &self,
    key: &[u8],
    old_meta: &ValkeyMeta,
    digest: u64,
    kept_item_li: &[Vec<u8>],
  ) -> Result<()> {
    if kept_item_li.is_empty() {
      return self.list_publish_drop(key, old_meta, digest).await;
    }
    let width = usize::try_from(chunk_width(old_meta)?).map_err(|_| Error::CorruptList)?;
    let group_li = pack_chunk(kept_item_li, width, LIST_CHUNK_BYTE_MAX);
    self.flush_orphan_rewrite().await?;
    let (new_version, chunk_seq, mut guard) = self
      .list_alloc_rewrite_version(key, old_meta, kept_item_li.len(), group_li.len())
      .await?;
    let chunk_li = self.build_rewrite_chunk(group_li, old_meta.encoding_tag(), chunk_seq)?;
    let outcome = Box::pin(self.list_write_rewrite(RewritePlan {
      key,
      old_meta,
      digest,
      new_version,
      chunk_seq,
      chunk_li,
      total: kept_item_li.len(),
    }))
    .await;
    match outcome {
      RewriteOutcome::Published => {
        guard.disarm();
        Ok(())
      }
      RewriteOutcome::PublishedLeaseExpired(err) => {
        guard.disarm();
        Err(err)
      }
      RewriteOutcome::NotCommitted(err) => {
        self.list_cleanup_orphan(key, new_version).await?;
        guard.disarm();
        Err(err)
      }
      RewriteOutcome::Unknown(err) => {
        if self
          .list_rewrite_confirmed_unpublished(key, new_version)
          .await?
        {
          self.list_cleanup_orphan(key, new_version).await?;
        }
        guard.disarm();
        Err(err)
      }
    }
  }

  /// Builds the ordered chunk rows of a rewritten version.
  fn build_rewrite_chunk(
    &self,
    group_li: Vec<Vec<Vec<u8>>>,
    encoding: u8,
    seq_start: i64,
  ) -> Result<RewriteRowLi> {
    let mut out = Vec::with_capacity(group_li.len());
    for (idx, group) in group_li.into_iter().enumerate() {
      let seq = if encoding == LIST_ENC_AUTOID {
        seq_start
          .checked_add(i64::try_from(idx).map_err(|_| Error::BadCount)?)
          .ok_or(Error::BadCount)?
      } else {
        i64::try_from(idx).map_err(|_| Error::BadCount)?
      };
      out.push((encode_payload(seq, 0)?, chunk_of(group)));
    }
    Ok(out)
  }

  /// Allocates one fresh version, its marker, recovery index and AutoID sequence window.
  async fn list_alloc_rewrite_version(
    &self,
    key: &[u8],
    old_meta: &ValkeyMeta,
    total_item_cnt: usize,
    group_cnt: usize,
  ) -> Result<(u64, i64, RewriteGuard<'_, B, W>)> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let ctx = TxnCtx::new(&txn, &mut mutation_li);
    let new_version = self.alloc_version(&ctx, Some(old_meta)).await?;
    let seq_start = if old_meta.encoding_tag() == LIST_ENC_AUTOID {
      let queue_seq = xxh3_64(key);
      let seq_key = queue_seq_key(self.org_id(), self.phys_db(), queue_seq);
      let budget = ctx.txn.budget();
      let range = self
        .autoid
        .alloc_batch_budget(
          seq_key,
          AutoIdKind::Sequence,
          u64::try_from(group_cnt).map_err(|_| Error::BadCount)?,
          self.store.now_ms(&ctx.view()),
          budget,
        )
        .await?;
      *range.start()
    } else {
      0
    };
    let group_cnt_u64 = u64::try_from(group_cnt).map_err(|_| Error::BadCount)?;
    let marker = ListRewriteMarker::new(
      u64::try_from(total_item_cnt).map_err(|_| Error::BadCount)?,
      group_cnt_u64,
      group_cnt_u64,
    );
    let marker_key = list_rewrite_marker_key(self.org_id(), self.phys_db(), new_version, key);
    let raw = encode_list_rewrite_marker_lease(marker, self.store.now_ms(&ctx.view()));
    let global_key = list_rewrite_global_key(self.org_id(), self.phys_db(), new_version, key);
    ctx.mutation_li.push(MutationEntry::put(&marker_key, &raw));
    ctx.mutation_li.push(MutationEntry::put(&global_key, &raw));
    // The guard is armed before the marker transaction awaits its commit: a
    // future cancelled during that await still records the version for cleanup.
    let guard = RewriteGuard::new(self, new_version, key.to_vec());
    self.store.finish_txn(txn, mutation_li).await?;
    Ok((new_version, seq_start, guard))
  }

  async fn list_write_rewrite(&self, plan: RewritePlan<'_>) -> RewriteOutcome {
    let RewritePlan {
      key,
      old_meta,
      digest,
      new_version,
      chunk_seq,
      chunk_li,
      total,
    } = plan;
    let chunk_cnt = match u64::try_from(chunk_li.len()) {
      Ok(cnt) => cnt,
      Err(_) => return RewriteOutcome::NotCommitted(Error::BadCount),
    };
    let total_cnt = match u64::try_from(total) {
      Ok(cnt) => cnt,
      Err(_) => return RewriteOutcome::NotCommitted(Error::BadCount),
    };
    let marker_key = list_rewrite_marker_key(self.org_id(), self.phys_db(), new_version, key);
    let global_key = list_rewrite_global_key(self.org_id(), self.phys_db(), new_version, key);
    let marker = RewriteMarkerRef {
      shape: ListRewriteMarker::new(total_cnt, chunk_cnt, chunk_cnt),
      marker_key: &marker_key,
      global_key: &global_key,
    };
    if let Err(err) = self
      .list_stage_rewrite_chunk(key, old_meta, new_version, &chunk_li, &marker)
      .await
    {
      return RewriteOutcome::NotCommitted(err);
    }
    if old_meta.encoding_tag() == LIST_ENC_AUTOID
      && let Err(err) = Box::pin(self.list_stage_rewrite_counter(RewriteStage {
        key,
        old_meta,
        new_version,
        chunk_seq,
        chunk_li: &chunk_li,
        marker: &marker,
      }))
      .await
    {
      return RewriteOutcome::NotCommitted(err);
    }
    let txn = match self.store.begin_txn().await {
      Ok(txn) => txn,
      Err(err) => return RewriteOutcome::NotCommitted(err.into()),
    };
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    if let Err(err) = self.list_verify_old(&mut ctx, key, old_meta, digest).await {
      return RewriteOutcome::NotCommitted(err);
    }
    if let Err(err) = self.list_fence_marker(&mut ctx, &marker, false).await {
      return RewriteOutcome::NotCommitted(err);
    }
    let mut meta = ValkeyMeta::new(ValkeyType::List, new_version);
    meta.expire_at_ms = old_meta.expire_at_ms;
    meta.encoding = old_meta.encoding;
    if old_meta.encoding_tag() == LIST_ENC_AUTOID {
      meta.len_mode = LIST_LEN_MODE_SHARDED;
      meta.exact_len = -1;
    } else {
      meta.len_mode = 0;
      meta.exact_len = match i64::try_from(total) {
        Ok(len) => len,
        Err(_) => return RewriteOutcome::NotCommitted(Error::BadCount),
      };
    }
    match chunk_width(old_meta) {
      Ok(width) => {
        if let Err(err) = set_chunk_width(&mut meta, width) {
          return RewriteOutcome::NotCommitted(err);
        }
      }
      Err(err) => return RewriteOutcome::NotCommitted(err),
    }
    if let Err(err) = self.store.push_meta(key, &meta, ctx.mutation_li) {
      return RewriteOutcome::NotCommitted(err.into());
    }
    if let Err(err) = self.push_version_gc(old_meta, self.gc_ts(&ctx), ctx.mutation_li) {
      return RewriteOutcome::NotCommitted(err);
    }
    ctx.mutation_li.push(MutationEntry::delete(&marker_key));
    ctx.mutation_li.push(MutationEntry::delete(&global_key));
    match self.finish_rewrite_publish(txn, mutation_li).await {
      PublishCommit::Committed { lease_expired } => {
        if lease_expired {
          RewriteOutcome::PublishedLeaseExpired(Error::Store(StoreError::CommittedLeaseExpired))
        } else {
          RewriteOutcome::Published
        }
      }
      PublishCommit::NotCommitted(err) => RewriteOutcome::NotCommitted(err),
      PublishCommit::Unknown(err) => RewriteOutcome::Unknown(err),
    }
  }

  /// Stages every rewritten chunk row and directory entry in bounded batches.
  async fn list_stage_rewrite_chunk(
    &self,
    key: &[u8],
    old_meta: &ValkeyMeta,
    new_version: u64,
    chunk_li: &RewriteRowLi,
    marker: &RewriteMarkerRef<'_>,
  ) -> Result<()> {
    for batch in chunk_li.chunks(REWRITE_BATCH_MUT) {
      let txn = self.store.begin_txn().await?;
      let mut mutation_li = Vec::new();
      let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
      self.list_verify_meta(&mut ctx, key, old_meta).await?;
      self.list_fence_marker(&mut ctx, marker, true).await?;
      for (payload, chunk) in batch {
        self.list_chunk_write(&mut ctx, new_version, payload, chunk)?;
        self.list_dir_write_entry(&mut ctx, new_version, payload, chunk.item_li.len())?;
      }
      self.store.finish_txn(txn, mutation_li).await?;
    }
    Ok(())
  }

  /// Stages every AutoID counter shard delta of a rewritten version.
  async fn list_stage_rewrite_counter(&self, stage: RewriteStage<'_>) -> Result<()> {
    let RewriteStage {
      key,
      old_meta,
      new_version,
      chunk_seq,
      chunk_li,
      marker,
    } = stage;
    let mut shard_delta = [0_i64; SHARD_CNT];
    for (idx, (_, chunk)) in chunk_li.iter().enumerate() {
      let seq = chunk_seq
        .checked_add(i64::try_from(idx).map_err(|_| Error::BadCount)?)
        .ok_or(Error::BadCount)?;
      let slot = auto_slot(seq)?;
      shard_delta[slot] = shard_delta[slot]
        .saturating_add(i64::try_from(chunk.item_li.len()).map_err(|_| Error::CorruptList)?);
    }
    let slot_li: Vec<(u8, i64)> = shard_delta
      .iter()
      .enumerate()
      .filter_map(|(slot, count)| (*count != 0).then_some((slot as u8, *count)))
      .collect();
    for batch in slot_li.chunks(REWRITE_BATCH_MUT) {
      let txn = self.store.begin_txn().await?;
      let mut mutation_li = Vec::new();
      let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
      self.list_verify_meta(&mut ctx, key, old_meta).await?;
      self.list_fence_marker(&mut ctx, marker, true).await?;
      for (slot, count) in batch {
        let counter_key = self.counter_key(new_version, *slot);
        let raw = CounterDelta::encode(*count);
        ctx.mutation_li.push(MutationEntry::put(&counter_key, &raw));
      }
      self.store.finish_txn(txn, mutation_li).await?;
    }
    Ok(())
  }

  /// Commits the metadata publish transaction with an explicit resolution state.
  async fn finish_rewrite_publish(
    &self,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
  ) -> PublishCommit {
    match self.store.finish_txn_resolved(txn, mutation_li).await {
      Ok(lease_expired) => PublishCommit::Committed { lease_expired },
      Err((err, false)) => PublishCommit::NotCommitted(Error::from(err)),
      Err((err, true)) => PublishCommit::Unknown(Error::from(err)),
    }
  }

  /// Validates the persisted marker shape and optionally renews its lease.
  async fn list_fence_marker(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    marker: &RewriteMarkerRef<'_>,
    renew: bool,
  ) -> Result<()> {
    let mut value_li = self
      .store
      .view_get_li(&ctx.view(), vec![marker.marker_key.to_vec()])
      .await?;
    let raw = value_li
      .pop()
      .flatten()
      .ok_or(Error::Kv(KvError::Conflict))?;
    let shape = decode_list_rewrite_marker(&raw)?;
    if shape != marker.shape {
      return Err(Error::CorruptList);
    }
    if renew {
      let next = encode_list_rewrite_marker_lease(marker.shape, self.store.now_ms(&ctx.view()));
      ctx
        .mutation_li
        .push(MutationEntry::put(marker.marker_key, &next));
      ctx
        .mutation_li
        .push(MutationEntry::put(marker.global_key, &next));
    }
    Ok(())
  }

  /// Drops one list once a snapshot proved it lost every element.
  pub(crate) async fn list_publish_drop(
    &self,
    key: &[u8],
    expected: &ValkeyMeta,
    digest: u64,
  ) -> Result<()> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    if let Err(err) = self.list_verify_old(&mut ctx, key, expected, digest).await {
      drop(txn);
      return Err(err);
    }
    self.store.push_drop(key, expected, ctx.mutation_li).await?;
    self.forget_append(key);
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// Deletes the rewrite marker and schedules every row of a failed version
  /// for cleanup. The marker delete is an explicit CDC lifecycle event that
  /// retires the pending projection before the range destroy sweeps rows.
  pub(crate) async fn list_cleanup_orphan(&self, key: &[u8], version: u64) -> Result<()> {
    let marker_key = list_rewrite_marker_key(self.org_id(), self.phys_db(), version, key);
    let global_key = list_rewrite_global_key(self.org_id(), self.phys_db(), version, key);
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta_li = self
      .store
      .fetch_meta_view(&ctx.view(), &[key.to_vec()])
      .await?;
    let live = meta_li
      .into_iter()
      .next()
      .flatten()
      .is_some_and(|meta| meta.kind == ValkeyType::List && meta.version == version);
    ctx.mutation_li.push(MutationEntry::delete(&marker_key));
    ctx.mutation_li.push(MutationEntry::delete(&global_key));
    if !live {
      self
        .store
        .push_gc_task(version, self.gc_ts(&ctx), ctx.mutation_li)?;
    }
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// Whether an in-doubt publish definitely left the new version unpublished.
  ///
  /// The publish deletes the marker in the same transaction that swaps the
  /// metadata row, so an old live version plus a present marker proves the
  /// publish did not land. A live new version or a missing marker refuses
  /// reclaim because an in-doubt commit may still resolve as published.
  async fn list_rewrite_confirmed_unpublished(&self, key: &[u8], version: u64) -> Result<bool> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta_li = self
      .store
      .fetch_meta_view(&ctx.view(), &[key.to_vec()])
      .await?;
    let live = meta_li
      .into_iter()
      .next()
      .flatten()
      .is_some_and(|meta| meta.kind == ValkeyType::List && meta.version == version);
    let marker_key = list_rewrite_marker_key(self.org_id(), self.phys_db(), version, key);
    let marker_li = self
      .store
      .view_get_li(&ctx.view(), vec![marker_key])
      .await?;
    let marker_present = marker_li.into_iter().next().flatten().is_some();
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(!live && marker_present)
  }

  /// Reclaims rewrite markers recorded by cancelled futures on this engine.
  pub(crate) async fn flush_orphan_rewrite(&self) -> Result<()> {
    loop {
      let next = self.orphan_rewrite.borrow_mut().pop_first();
      let Some((version, user_key)) = next else {
        return Ok(());
      };
      self.list_cleanup_orphan(&user_key, version).await?;
    }
  }

  /// Reclaims persisted rewrite versions no metadata owns.
  ///
  /// This is the restart recovery path: cancelled local guards flush first,
  /// then the store walks the recovery index of this database, skipping
  /// markers whose lease is still fresh and deleting expired or absent
  /// markers while queuing their whole version interval for GC.
  ///
  /// # Errors
  ///
  /// Forwards the index scan, marker read or cleanup commit failure.
  pub async fn recover_orphan_list_version(&self) -> Result<usize> {
    self.flush_orphan_rewrite().await?;
    Ok(recover_scope_orphan_list_rewrite(&self.store).await?)
  }

  async fn list_verify_meta(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    expected: &ValkeyMeta,
  ) -> Result<()> {
    let mut meta_li = self
      .store
      .fetch_meta_view(&ctx.view(), &[key.to_vec()])
      .await?;
    let Some(meta) = meta_li.pop().flatten() else {
      return Err(Error::Kv(KvError::Conflict));
    };
    if meta != *expected {
      return Err(Error::Kv(KvError::Conflict));
    }
    Ok(())
  }

  async fn list_verify_old(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    expected: &ValkeyMeta,
    digest: u64,
  ) -> Result<()> {
    self.list_verify_meta(ctx, key, expected).await?;
    if self.list_chunk_digest(ctx, expected.version).await? != digest {
      return Err(Error::Kv(KvError::Conflict));
    }
    Ok(())
  }

  async fn list_chunk_digest(&self, ctx: &mut TxnCtx<'_, B>, version: u64) -> Result<u64> {
    let mut cursor = self.list_chunk_begin(version);
    let mut digest = xxh3_64(b"valkey-list-chunk");
    loop {
      let row_li = self
        .list_chunk_page(ctx, version, true, &mut cursor, CHUNK_SCAN_PAGE)
        .await?;
      let page_len = row_li.len();
      for row in row_li {
        digest = fold_row_digest(digest, &row);
      }
      if page_len < CHUNK_SCAN_PAGE as usize {
        break;
      }
    }
    Ok(digest)
  }

  /// Scans every chunk row of one version and folds its logical content digest.
  pub(crate) async fn list_chunk_snapshot(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
  ) -> Result<(Vec<Vec<u8>>, u64)> {
    let mut cursor = self.list_chunk_begin(version);
    let mut digest = xxh3_64(b"valkey-list-chunk");
    let mut out = Vec::new();
    loop {
      let row_li = self
        .list_chunk_page(ctx, version, true, &mut cursor, CHUNK_SCAN_PAGE)
        .await?;
      let page_len = row_li.len();
      for row in row_li {
        digest = fold_row_digest(digest, &row);
        out.extend(row.chunk.item_li);
      }
      if page_len < CHUNK_SCAN_PAGE as usize {
        break;
      }
    }
    Ok((out, digest))
  }
}

/// Folds one chunk row into the content digest of a list version.
fn fold_row_digest(mut digest: u64, row: &ChunkRow) -> u64 {
  let mut part = xxh3_64(&row.payload) ^ (row.base_seq as u64);
  for item in &row.chunk.item_li {
    part = part.rotate_left(7) ^ xxh3_64(item);
  }
  part ^= (row.chunk.item_li.len() as u64).rotate_left(13);
  digest = digest.rotate_left(5) ^ part;
  digest
}

/// Drop guard recording the marker of a rewrite whose future was cancelled.
struct RewriteGuard<'a, B: KvClient + 'static, W: RemoteWake> {
  queue: &'a ValkeyQueue<B, W>,
  version: u64,
  user_key: Vec<u8>,
  armed: bool,
}

impl<'a, B: KvClient + 'static, W: RemoteWake> RewriteGuard<'a, B, W> {
  /// Arms the guard before the marker allocation transaction commits.
  fn new(queue: &'a ValkeyQueue<B, W>, version: u64, user_key: Vec<u8>) -> Self {
    Self {
      queue,
      version,
      user_key,
      armed: true,
    }
  }

  /// Marks the rewrite as published or explicitly cleaned up.
  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<B: KvClient + 'static, W: RemoteWake> Drop for RewriteGuard<'_, B, W> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    self
      .queue
      .orphan_rewrite
      .borrow_mut()
      .insert(self.version, self.user_key.clone());
  }
}
