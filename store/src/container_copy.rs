//! Cross-key and cross-database container copies.
//!
//! Both forms read the source metadata and its version rows through one
//! transaction. The copied rows are pre-committed page by page into the target
//! version interval, so a large container never builds one unbounded write
//! set; only the target metadata and the deletion of a replaced target are
//! committed atomically at the end. A commit failure or a conflicting metadata
//! commit queues the copied interval for the target database's GC drain, while
//! a post-commit hook failure leaves the committed interval live.

use core::result::Result as CoreResult;

use anydb_base::{DatabaseId, Error as BaseError};
use anydb_kv::{KvClient, MutationEntry};

use crate::{
  DbFence, DbMapEntry, Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  container_stream::RowRemap,
  db_map_decode_gen, db_map_key, decode_meta, encode_meta,
  hash_meta::hash_all_expired,
  key::meta_key,
  store::{View, is_expired},
  store_mutation::{CommitResolution, CommitScope},
  system_key::{org_gen_decode, org_gen_key},
};

/// Metadata deletes of expired containers plus the keys actually dropped.
type ExpiredDrop<'a> = (Vec<MutationEntry>, Vec<&'a [u8]>);

/// Live and expired forms of one destination metadata row.
pub(crate) type DstMetaPair = (Option<ValkeyMeta>, Option<ValkeyMeta>);

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `COPY`: duplicates one container, optionally replacing the target.
  pub async fn copy(&self, src: &[u8], dst: &[u8], replace: bool) -> Result<bool> {
    self.copy_with_hook(src, dst, replace, &NoHook).await
  }

  /// `COPY` with a secondary-index hook running in the same transaction.
  pub async fn copy_with_hook<H, E>(
    &self,
    src: &[u8],
    dst: &[u8],
    replace: bool,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error> + Into<Error>,
    E: From<Error> + From<H::Error>,
  {
    if src == dst {
      return Err(Error::SameObject.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let key_li = vec![src.to_vec(), dst.to_vec()];
    let (mut meta_li, expired_li) = self.load_meta_view(&view, &key_li).await?;
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      // Only the containers actually dropped may reach the hook: reporting an
      // untouched destination would reindex a key this command never changed.
      let (mut mutation_li, expired_key_li) = self.drop_expired_li(&expired_li).await?;
      for (_, meta) in &expired_li {
        self
          .push_stream_gc_of(&view, self.phys_db.get(), meta, &mut mutation_li)
          .await?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &expired_key_li, hook)
        .await?;
      return Ok(false);
    };
    if dst_meta.is_some() && !replace {
      let (mut mutation_li, expired_key_li) = self.drop_expired_li(&expired_li).await?;
      for (_, meta) in &expired_li {
        self
          .push_stream_gc_of(&view, self.phys_db.get(), meta, &mut mutation_li)
          .await?;
      }
      self
        .finish_txn_with_hook(txn, mutation_li, &expired_key_li, hook)
        .await?;
      return Ok(false);
    }
    let version = self.next_version(&txn, Some(&src_meta)).await?;
    if dst_meta
      .as_ref()
      .is_some_and(|meta| version <= meta.version)
    {
      return Err(Error::VersionReuse.into());
    }
    let mut copied = src_meta.clone();
    copied.version = version;
    // Inline containers own no version rows, so the copy scan would always be
    // empty and only cost one `SCAN` round trip. An external container is
    // copied page by page in bounded transactions; the target metadata row is
    // written last, so no reader ever observes a half-copied container.
    if src_meta.owns_external_rows() {
      let src_slots_before = self.sharded_counter_snapshot(&view, &src_meta).await?;
      let stream_plan = if src_meta.kind == ValkeyType::Stream {
        Some(
          self
            .stream_version_plan(&view, self.phys_db.get(), src_meta.version)
            .await?,
        )
      } else {
        None
      };
      let remap = stream_plan
        .as_ref()
        .map_or(RowRemap::Plain, RowRemap::StreamMain);
      let copy_result = match self
        .copy_version_row_li(&view, src_meta.version, self.bound_fence(), version, remap)
        .await
      {
        Ok(()) => match &stream_plan {
          Some(plan) => {
            self
              .copy_stream_versions(&view, self.bound_fence(), plan)
              .await
          }
          None => Ok(()),
        },
        Err(err) => Err(err),
      };
      if let Err(err) = copy_result {
        // Rows already pre-committed by earlier pages must not leak, and a
        // partially relocated stream must reclaim every group and consumer
        // interval in the same GC batch.
        self
          .reclaim_relocated(self.phys_db.get(), version, stream_plan.as_ref())
          .await?;
        return Err(err.into());
      }
      // Every copied page committed after the source snapshot started, so the
      // original transaction cannot see them. A fresh transaction starts after
      // those commits and makes each copied row visible to the hook.
      self.finish_txn(txn, Vec::new()).await?;
      let commit_txn = self.begin_txn().await?;
      let commit_view = View::Txn(&commit_txn);
      let (mut check_li, check_expired) = self.load_meta_view(&commit_view, &key_li).await?;
      let mut mutation_li = Vec::new();
      let mut hook_key_li = Vec::with_capacity(check_expired.len() + 1);
      for (expired_key, meta) in &check_expired {
        // Every expired key, whether the source or the destination, was
        // dropped by this transaction, so a stream must reclaim its group and
        // consumer intervals as well.
        self
          .push_stream_gc_of(&commit_view, self.phys_db.get(), meta, &mut mutation_li)
          .await?;
        self.push_drop(expired_key, meta, &mut mutation_li).await?;
        hook_key_li.push(expired_key.as_slice());
      }
      let check_dst = check_li.pop().flatten();
      let check_src = check_li.pop().flatten();
      // The copied rows belong to the exact source metadata read above; any
      // change to its version, length, TTL, sharded counter slots or inline
      // header makes the copy a stale snapshot and must be rejected.
      let mut source_changed = check_src.as_ref() != Some(&src_meta);
      if !source_changed && src_slots_before.is_some() {
        let src_slots_after = self
          .sharded_counter_snapshot(&commit_view, &src_meta)
          .await?;
        source_changed = src_slots_after != src_slots_before;
      }
      if check_dst.is_some() && !replace {
        self
          .reclaim_relocated(self.phys_db.get(), version, stream_plan.as_ref())
          .await?;
        self
          .finish_txn_with_hook(commit_txn, mutation_li, &hook_key_li, hook)
          .await?;
        return Ok(false);
      }
      if source_changed
        || check_dst
          .as_ref()
          .is_some_and(|meta| version <= meta.version)
      {
        self
          .reclaim_relocated(self.phys_db.get(), version, stream_plan.as_ref())
          .await?;
        self
          .finish_txn_with_hook(commit_txn, mutation_li, &hook_key_li, hook)
          .await?;
        return Err(Error::VersionReuse.into());
      }
      if let Some(meta) = &check_dst {
        self
          .push_stream_gc_of(&commit_view, self.phys_db.get(), meta, &mut mutation_li)
          .await?;
        self.push_drop(dst, meta, &mut mutation_li).await?;
      }
      self.push_meta(dst, &copied, &mut mutation_li)?;
      // An expired destination is already in the list from `check_expired`.
      if !hook_key_li.contains(&dst) {
        hook_key_li.push(dst);
      }
      // Only a commit failure leaves the pre-committed rows unreachable. A
      // successful commit makes the new version live, so a later post-commit
      // hook failure must never send it to GC.
      let outcome = match self
        .commit_txn_fenced_with_hook_state(
          &[self.bound_fence()],
          commit_txn,
          mutation_li,
          &hook_key_li,
          hook,
        )
        .await
      {
        CommitResolution::Committed(outcome) => outcome,
        CommitResolution::NotCommitted(err) => {
          let original: Error = err.into();
          let error = match self
            .reclaim_relocated(self.phys_db.get(), version, stream_plan.as_ref())
            .await
          {
            Ok(()) => original,
            Err(cleanup) => Error::Cleanup {
              original: Box::new(original),
              cleanup: Box::new(cleanup),
            },
          };
          return Err(error.into());
        }
        CommitResolution::Unknown(err) => {
          let error: Error = err.into();
          return Err(error.into());
        }
      };
      self.finish_published_commit(hook, outcome).await?;
      return Ok(true);
    }
    let mut mutation_li = Vec::new();
    // The destination is expired rather than live, so no metadata delete is
    // staged for it; its external version still owns rows that only a GC task
    // can reclaim.
    for (_, meta) in &expired_li {
      self
        .push_stream_gc_of(&view, self.phys_db.get(), meta, &mut mutation_li)
        .await?;
      self.push_gc(meta, &mut mutation_li).await?;
    }
    if let Some(meta) = &dst_meta {
      self
        .push_stream_gc_of(&view, self.phys_db.get(), meta, &mut mutation_li)
        .await?;
      self.push_drop(dst, meta, &mut mutation_li).await?;
    }
    self.push_meta(dst, &copied, &mut mutation_li)?;
    // An inline copy owns no external rows, so a failed commit leaves nothing
    // to reclaim.
    let outcome = self
      .commit_txn_fenced_with_hook(&[self.bound_fence()], txn, mutation_li, &[dst], hook)
      .await?;
    self.finish_published_commit(hook, outcome).await?;
    Ok(true)
  }

  /// `COPY ... DB`: duplicates one container into another database atomically.
  ///
  /// The source metadata and the target metadata are read through one
  /// transaction, while the copied rows are pre-committed into the target
  /// database's new version interval page by page. Only the target metadata
  /// write and the deletion of the replaced target commit at the end, so a
  /// large container never materialises its whole payload in one write set.
  pub async fn copy_to_db(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    replace: bool,
  ) -> Result<bool> {
    self
      .copy_to_db_with_hook(src, dst_db, dst, replace, &NoHook)
      .await
  }

  /// `COPY ... DB` with a secondary-index hook bound to the target database.
  pub async fn copy_to_db_with_hook<H, E>(
    &self,
    src: &[u8],
    dst_db: DatabaseId,
    dst: &[u8],
    replace: bool,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error> + Into<Error>,
    E: From<Error> + From<H::Error>,
  {
    if dst_db == self.db_id && src == dst {
      return Err(Error::SameObject.into());
    }
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let dst_entry = self.db_entry_in_view(&view, dst_db.get()).await?;
    let dst_fence = DbFence {
      logical_db_id: dst_db.get(),
      entry: dst_entry,
    };
    let dst_phys = dst_entry.phys;
    let src_fence = self.bound_fence();
    let (mut src_meta_li, expired_src) = self.load_meta_view(&view, &[src.to_vec()]).await?;
    let Some(src_meta) = src_meta_li.pop().flatten() else {
      // A missing or expired source answers `0`; the expired row is still
      // dropped in the source database so it does not resurrect later.
      let mut mutation_li = Vec::new();
      for (key, meta) in &expired_src {
        self
          .push_stream_gc_of(&view, self.phys_db.get(), meta, &mut mutation_li)
          .await?;
        self.push_drop(key, meta, &mut mutation_li).await?;
      }
      self
        .finish_txn_fenced(&[src_fence], txn, mutation_li)
        .await?;
      return Ok(false);
    };
    let dst_meta_key = meta_key(self.org_id, dst_phys, dst);
    self
      .keyspace
      .guard_user_key(self.org_id, dst_phys, &dst_meta_key)?;
    let raw = self
      .view_get_raw(&view, vec![dst_meta_key])
      .await?
      .pop()
      .flatten();
    let now = self.now_ms(&view);
    let (dst_meta, expired_dst) = live_dst_meta(raw, now)?;
    if dst_meta.is_some() && !replace {
      // The target is left untouched, but an expired source was still dropped
      // by this read and must not resurrect later.
      let mut mutation_li = Vec::new();
      for (key, meta) in &expired_src {
        self
          .push_stream_gc_of(&view, self.phys_db.get(), meta, &mut mutation_li)
          .await?;
        self.push_drop(key, meta, &mut mutation_li).await?;
      }
      self
        .finish_txn_fenced(&[src_fence], txn, mutation_li)
        .await?;
      return Ok(false);
    }
    let version_anchor = match (dst_meta.as_ref(), expired_dst.as_ref()) {
      (Some(dst), Some(expired)) => Some(if dst.version >= expired.version {
        dst
      } else {
        expired
      }),
      (Some(dst), None) => Some(dst),
      (None, Some(expired)) => Some(expired),
      (None, None) => None,
    };
    let anchor = match version_anchor {
      Some(meta) if meta.version >= src_meta.version => meta,
      _ => &src_meta,
    };
    let version = self.next_version(&txn, Some(anchor)).await?;
    let mut copied = src_meta.clone();
    copied.version = version;
    if src_meta.owns_external_rows() {
      let src_slots_before = self.sharded_counter_snapshot(&view, &src_meta).await?;
      let stream_plan = if src_meta.kind == ValkeyType::Stream {
        Some(
          self
            .stream_version_plan(&view, self.phys_db.get(), src_meta.version)
            .await?,
        )
      } else {
        None
      };
      let remap = stream_plan
        .as_ref()
        .map_or(RowRemap::Plain, RowRemap::StreamMain);
      let copy_result = match self
        .copy_version_row_li(&view, src_meta.version, dst_fence, version, remap)
        .await
      {
        Ok(()) => match &stream_plan {
          Some(plan) => self.copy_stream_versions(&view, dst_fence, plan).await,
          None => Ok(()),
        },
        Err(err) => Err(err),
      };
      if let Err(err) = copy_result {
        self
          .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
          .await?;
        return Err(err.into());
      }
      // The copied pages committed after this snapshot started; the hook can
      // only read them through a transaction opened after those commits. The
      // map row is read again here so a concurrent rotation aborts the commit
      // instead of publishing rows under a physical range nobody references.
      self.finish_txn(txn, Vec::new()).await?;
      let commit_txn = self.begin_txn().await?;
      let commit_view = View::Txn(&commit_txn);
      if self.db_entry_in_view(&commit_view, dst_db.get()).await? != dst_entry {
        self
          .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
          .await?;
        return Err(Error::Base(BaseError::Conflict).into());
      }
      let (mut check_src_li, _) = self.load_meta_view(&commit_view, &[src.to_vec()]).await?;
      let check_src = check_src_li.pop().flatten();
      let dst_meta_key = meta_key(self.org_id, dst_phys, dst);
      self
        .keyspace
        .guard_user_key(self.org_id, dst_phys, &dst_meta_key)?;
      let raw = self
        .view_get_raw(&commit_view, vec![dst_meta_key])
        .await?
        .pop()
        .flatten();
      let now = self.now_ms(&commit_view);
      let (check_dst, expired_check_dst) = live_dst_meta(raw, now)?;
      let mut mutation_li = Vec::new();
      if let Some(meta) = &expired_check_dst {
        self
          .push_stream_gc_of(&commit_view, dst_phys, meta, &mut mutation_li)
          .await?;
        self
          .push_drop_db(dst_phys, dst, meta, &mut mutation_li)
          .await?;
      }
      let mut source_changed = check_src.as_ref() != Some(&src_meta);
      if !source_changed && src_slots_before.is_some() {
        let src_slots_after = self
          .sharded_counter_snapshot(&commit_view, &src_meta)
          .await?;
        source_changed = src_slots_after != src_slots_before;
      }
      if check_dst.is_some() && !replace {
        self
          .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
          .await?;
        self
          .finish_txn_fenced_with_hook(
            &[src_fence, dst_fence],
            commit_txn,
            mutation_li,
            &[dst],
            hook,
          )
          .await?;
        return Ok(false);
      }
      if source_changed
        || check_dst
          .as_ref()
          .is_some_and(|meta| version <= meta.version)
      {
        self
          .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
          .await?;
        self
          .finish_txn_fenced_with_hook(
            &[src_fence, dst_fence],
            commit_txn,
            mutation_li,
            &[dst],
            hook,
          )
          .await?;
        return Err(Error::VersionReuse.into());
      }
      if let Some(meta) = &check_dst {
        self
          .push_stream_gc_of(&commit_view, dst_phys, meta, &mut mutation_li)
          .await?;
        self
          .push_drop_db(dst_phys, dst, meta, &mut mutation_li)
          .await?;
      }
      let dst_meta_key = meta_key(self.org_id, dst_phys, dst);
      mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&copied)?));
      // Only a commit failure leaves the pre-committed rows unreachable.
      let fence_li = [src_fence, dst_fence];
      let write_db_li = [dst_db];
      let outcome = match self
        .commit_txn_fenced_for_db_state(
          CommitScope {
            fence_li: &fence_li,
            write_db_li: &write_db_li,
          },
          commit_txn,
          mutation_li,
          &[dst],
          hook,
        )
        .await
      {
        CommitResolution::Committed(outcome) => outcome,
        CommitResolution::NotCommitted(err) => {
          let original: Error = err.into();
          let error = match self
            .reclaim_relocated(dst_phys, version, stream_plan.as_ref())
            .await
          {
            Ok(()) => original,
            Err(cleanup) => Error::Cleanup {
              original: Box::new(original),
              cleanup: Box::new(cleanup),
            },
          };
          return Err(error.into());
        }
        CommitResolution::Unknown(err) => {
          let error: Error = err.into();
          return Err(error.into());
        }
      };
      self.finish_published_commit(hook, outcome).await?;
      return Ok(true);
    }
    let mut mutation_li = Vec::new();
    if let Some(meta) = &expired_dst {
      self
        .push_stream_gc_of(&view, dst_phys, meta, &mut mutation_li)
        .await?;
      self
        .push_drop_db(dst_phys, dst, meta, &mut mutation_li)
        .await?;
    }
    if let Some(meta) = &dst_meta {
      self
        .push_stream_gc_of(&view, dst_phys, meta, &mut mutation_li)
        .await?;
      self
        .push_drop_db(dst_phys, dst, meta, &mut mutation_li)
        .await?;
    }
    let dst_meta_key = meta_key(self.org_id, dst_phys, dst);
    mutation_li.push(MutationEntry::put(&dst_meta_key, &encode_meta(&copied)?));
    // An inline source owns no external rows, so a failed commit leaves
    // nothing to reclaim.
    let fence_li = [src_fence, dst_fence];
    let write_db_li = [dst_db];
    let outcome = self
      .commit_txn_fenced_for_db(
        CommitScope {
          fence_li: &fence_li,
          write_db_li: &write_db_li,
        },
        txn,
        mutation_li,
        &[dst],
        hook,
      )
      .await?;
    self.finish_published_commit(hook, outcome).await?;
    Ok(true)
  }

  /// Reads one database map entry through an open transaction.
  pub(crate) async fn db_entry_in_view(
    &self,
    view: &View<'_, B>,
    logical_db_id: u64,
  ) -> Result<DbMapEntry> {
    let key = db_map_key(self.org_id, logical_db_id);
    self.keyspace.guard_db_map_key(self.org_id, &key)?;
    let gen_key = org_gen_key(self.org_id);
    self.keyspace.guard_system_key(self.org_id, &gen_key)?;
    let raw_li = self.view_get_raw(view, vec![key, gen_key]).await?;
    let org_gen = org_gen_decode(raw_li.get(1).and_then(Option::as_deref))?;
    db_map_decode_gen(
      logical_db_id,
      raw_li.first().and_then(Option::as_deref),
      org_gen,
    )
  }

  /// Queues the metadata deletes of `expired_li` and returns the keys dropped.
  async fn drop_expired_li<'a>(
    &self,
    expired_li: &'a [(Vec<u8>, ValkeyMeta)],
  ) -> Result<ExpiredDrop<'a>> {
    let mut mutation_li = Vec::with_capacity(expired_li.len());
    let mut expired_key_li = Vec::with_capacity(expired_li.len());
    for (key, meta) in expired_li {
      self.push_drop(key, meta, &mut mutation_li).await?;
      expired_key_li.push(key.as_slice());
    }
    Ok((mutation_li, expired_key_li))
  }
}

/// Splits one destination metadata row into its live and expired forms.
pub(crate) fn live_dst_meta(raw: Option<Vec<u8>>, now: u64) -> Result<DstMetaPair> {
  match raw {
    Some(raw) => {
      let meta = decode_meta(&raw)?;
      if is_expired(&meta, now) || hash_all_expired(&meta, now)? {
        Ok((None, Some(meta)))
      } else {
        Ok((Some(meta), None))
      }
    }
    None => Ok((None, None)),
  }
}
