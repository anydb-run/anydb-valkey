//! Stream metadata and entry row access and bounded trimming helpers.
//!
//! Every stream mutation runs inside one optimistic transaction that first
//! reads the metadata row, so two writers of the same stream conflict instead
//! of losing an append. Entries live in independent segment versions; trimming
//! retires whole prefix segments through the shared GC queue and only rewrites
//! the boundary segment page by page.

use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::{ValkeyMeta, ValkeyType};
use hio::r#trait::RemoteWake;

use crate::{
  chunk::encode_chunk,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{GroupMeta, IdBound, PendingMeta, StreamEntry, StreamId, StreamState},
  stream_group_store::pending_owner_version,
  stream_key::{BucketRef, GROUP_META_TAG, bucket_find, entry_key, id_of_pending_key, pel_range},
  stream_segment::EntryRangeCfg,
};

/// Rows read by one page of an unbounded row sweep.
pub(crate) const STREAM_SWEEP_PAGE: u32 = 1_024;
/// Rows read by the first pending-edge probe.
const PEL_EDGE_PROBE_PAGE: u32 = 8;
/// [`STREAM_SWEEP_PAGE`] as a native-width count.
pub(crate) const STREAM_SWEEP_PAGE_USIZE: usize = STREAM_SWEEP_PAGE as usize;

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Loads one stream metadata row and drops it when it already expired.
  pub(crate) async fn stream_load_meta(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
  ) -> Result<Option<ValkeyMeta>> {
    let (mut meta_li, expired_li) = self
      .store
      .load_meta_view(&ctx.view(), &[key.to_vec()])
      .await?;
    self.drop_expired(ctx, &expired_li).await?;
    let meta = meta_li.pop().flatten();
    if let Some(meta) = &meta {
      stream_check(meta)?;
    }
    Ok(meta)
  }

  /// Decodes the stream extension of one metadata row.
  pub(crate) fn stream_state(&self, meta: &ValkeyMeta) -> Result<StreamState> {
    StreamState::decode(&meta.ext_header)
  }

  /// Writes the stream extension back into one metadata row.
  pub(crate) fn stream_set_state(&self, meta: &mut ValkeyMeta, state: &StreamState) {
    meta.ext_header.clear();
    meta.ext_header.extend_from_slice(&state.encode());
  }

  /// Creates one metadata row for an empty stream.
  pub(crate) fn stream_new_meta(&self, version: u64) -> ValkeyMeta {
    let mut meta = ValkeyMeta::new(ValkeyType::Stream, version);
    meta.ext_header = StreamState::new().encode().to_vec();
    meta
  }

  /// Reads entries after one identifier in ascending order across segments.
  pub(crate) async fn stream_read_after(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    after: StreamId,
    count: usize,
  ) -> Result<Vec<StreamEntry>> {
    let state = self.stream_state(meta)?;
    let cfg = EntryRangeCfg {
      low: IdBound::Excluded(after),
      high: IdBound::Plus,
      count,
      reverse: false,
    };
    self
      .stream_entry_range(ctx, meta.version, &state, &cfg)
      .await
  }

  /// Reads the oldest live entry of one stream.
  pub(crate) async fn stream_first_entry(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    state: &StreamState,
  ) -> Result<Option<StreamEntry>> {
    let cfg = EntryRangeCfg {
      low: IdBound::Minus,
      high: IdBound::Plus,
      count: 1,
      reverse: false,
    };
    let mut entry_li = self
      .stream_entry_range(ctx, meta.version, state, &cfg)
      .await?;
    Ok(entry_li.pop())
  }

  /// Reads the newest live entry of one stream.
  pub(crate) async fn stream_last_entry(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    meta: &ValkeyMeta,
    state: &StreamState,
  ) -> Result<Option<StreamEntry>> {
    let cfg = EntryRangeCfg {
      low: IdBound::Minus,
      high: IdBound::Plus,
      count: 1,
      reverse: true,
    };
    let mut entry_li = self
      .stream_entry_range(ctx, meta.version, state, &cfg)
      .await?;
    Ok(entry_li.pop())
  }

  /// Appends one entry row into a segment version.
  pub(crate) fn stream_add_entry(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    id: StreamId,
    field_li: &[Vec<u8>],
  ) -> Result<()> {
    let key = entry_key(self.org_id(), self.phys_db(), version, id);
    let raw = encode_chunk(field_li)?;
    ctx.mutation_li.push(MutationEntry::put(&key, &raw));
    Ok(())
  }

  /// Deletes one entry row from a segment version.
  pub(crate) fn stream_delete_entry(&self, ctx: &mut TxnCtx<'_, B>, version: u64, id: StreamId) {
    let key = entry_key(self.org_id(), self.phys_db(), version, id);
    ctx.mutation_li.push(MutationEntry::delete(&key));
  }

  /// Reads the smallest or largest live pending identifier of one group.
  ///
  /// A pending row left behind by a deleted consumer is skipped and removed, so
  /// the reported edge always belongs to a consumer that still exists. The first
  /// probe reads only a small window; the sweep widens to one full page only
  /// when the whole window consisted of tombstones, so a healthy summary never
  /// reads thousands of rows.
  pub(crate) async fn stream_pel_edge(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    version: u64,
    reverse: bool,
  ) -> Result<Option<StreamId>> {
    let (begin, end) = pel_range(self.org_id(), self.phys_db(), version);
    let mut forward = begin.clone();
    let mut backward = end.clone();
    let mut limit = PEL_EDGE_PROBE_PAGE;
    let mut swept = false;
    loop {
      let pair_li = if reverse {
        self
          .store
          .view_scan_reverse(&ctx.view(), &begin, &backward, limit)
          .await?
      } else {
        self
          .store
          .view_scan(&ctx.view(), &forward, &end, limit)
          .await?
      };
      let page_len = pair_li.len();
      if page_len == 0 {
        return Ok(None);
      }
      let next_cursor = if reverse {
        pair_li.last().map(|(row_key, _)| row_key.clone())
      } else {
        let mut row_key = pair_li.last().map(|(row_key, _)| row_key.clone());
        if let Some(row_key) = row_key.as_mut() {
          row_key.push(0);
        }
        row_key
      };
      let mut row_li = Vec::with_capacity(page_len);
      let mut owner_li = Vec::with_capacity(page_len);
      for (row_key, raw) in pair_li {
        let pending = PendingMeta::decode(&raw)?;
        owner_li.push(pending.consumer.clone());
        row_li.push((id_of_pending_key(&row_key)?, row_key, pending));
      }
      let version_by_owner = self.consumer_version_map(ctx, version, &owner_li).await?;
      for (id, row_key, pending) in &row_li {
        if pending_owner_version(&version_by_owner, pending).is_some() {
          return Ok(Some(*id));
        }
        if !swept {
          // The tombstone removal has to conflict with a concurrent `DEL`.
          self.store.share_meta(key, ctx.mutation_li);
          swept = true;
        }
        ctx.mutation_li.push(MutationEntry::delete(row_key));
      }
      if page_len < usize::try_from(limit).map_err(|_| Error::BadCount)? {
        return Ok(None);
      }
      let Some(next_cursor) = next_cursor else {
        return Ok(None);
      };
      if reverse {
        backward = next_cursor;
      } else {
        forward = next_cursor;
      }
      // The probe window was entirely stale, so continue with a full page.
      limit = STREAM_SWEEP_PAGE;
    }
  }

  /// Reads one group metadata row.
  pub(crate) async fn stream_group_get(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    group: &[u8],
  ) -> Result<Option<GroupMeta>> {
    let found = {
      let view = ctx.view();
      bucket_find(
        &self.store,
        &view,
        BucketRef {
          org_id: self.org_id(),
          phys: self.phys_db(),
          version,
          tag: GROUP_META_TAG,
          name: group,
        },
        GroupMeta::decode,
      )
      .await?
    };
    Ok(found.map(|(page, extra, mut meta)| {
      meta.page = page;
      meta.bucket_cnt = extra;
      meta
    }))
  }
}

/// Rejects a metadata row that is not a stream.
pub(crate) fn stream_check(meta: &ValkeyMeta) -> Result<()> {
  if meta.kind != ValkeyType::Stream {
    return Err(Error::WrongType);
  }
  Ok(())
}
