//! Consumer-group lifecycle, acknowledgement and `XPENDING` commands.

use anydb_kv::{KvClient, MutationEntry, TiKvTxn};
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{
    CONSUMER_INACTIVE_NONE, ConsumerMeta, ConsumerPending, GroupMeta, GroupStart, PendingEntry,
    PendingMeta, PendingRangeCfg, PendingSummary, StreamId, add_consumer_delta, saturate_i64,
    unique_id_li_bounded,
  },
  stream_group_store::{ConsumerRef, GroupRef, PEL_BATCH_BYTE, PelBatch, pending_owner_version},
  stream_key::{consumer_pel_key, consumer_pel_range, id_of_pending_key, pel_bound_range},
  stream_meta::{STREAM_SWEEP_PAGE, STREAM_SWEEP_PAGE_USIZE},
};

/// First probe page size when scanning a consumer index with an `IDLE` filter
/// or after skipping mismatched group rows.
const PEL_PROBE_ROW: usize = 64;

/// Index scan window sizing across pages of a consumer-scoped `XPENDING`.
enum ScanPageMode {
  Exact,
  Probe,
  Full,
}

/// Shared parameters for verifying one page of consumer-scoped pending rows.
struct ConsumerPendingArg<'a> {
  group_version: u64,
  consumer: &'a [u8],
  consumer_version: u64,
  now_ms: u64,
  idle_ms: Option<u64>,
  count: usize,
}

/// Arguments of one group creation inside an already started transaction.
struct GroupCreateArg<'a> {
  /// Stream key.
  key: &'a [u8],
  /// Group name.
  group: &'a [u8],
  /// Initial last-delivered identifier.
  start: GroupStart,
  /// Explicit entries-read counter.
  entries_read: Option<u64>,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `XGROUP CREATE`: creates one consumer group, optionally creating the key.
  ///
  /// The stream and the group are written by one transaction, so a failed group
  /// creation can never leave an empty stream behind.
  pub async fn xgroup_create(
    &self,
    key: &[u8],
    group: &[u8],
    start: GroupStart,
    mkstream: bool,
    entries_read: Option<u64>,
  ) -> Result<bool> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let (meta, stream_created) = match self.stream_load_meta(&mut ctx, key).await? {
      Some(meta) => (meta, false),
      None => {
        if !mkstream {
          return Err(Error::NoStream);
        }
        let version = self.alloc_version(&ctx, None).await?;
        (self.stream_new_meta(version), true)
      }
    };
    let arg = GroupCreateArg {
      key,
      group,
      start,
      entries_read,
    };
    self
      .xgroup_create_commit(txn, mutation_li, meta, arg, stream_created)
      .await
  }

  /// Creates one group whose child rows are owned by a fresh data version.
  async fn xgroup_create_commit(
    &self,
    txn: TiKvTxn<B>,
    mut mutation_li: Vec<MutationEntry>,
    mut meta: ValkeyMeta,
    arg: GroupCreateArg<'_>,
    stream_created: bool,
  ) -> Result<bool> {
    let GroupCreateArg {
      key,
      group,
      start,
      entries_read,
    } = arg;
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    // The stream version was already allocated by this command when the key had
    // to be created, so the group must take the next distinct version.
    ctx.version_used.set(stream_created);
    if self
      .stream_group_get(&mut ctx, meta.version, group)
      .await?
      .is_some()
    {
      return Err(Error::BusyGroup);
    }
    let group_version = self.alloc_version(&ctx, Some(&meta)).await?;
    let mut state = self.stream_state(&meta)?;
    let last_id = match start {
      GroupStart::Last => state.last_id,
      GroupStart::Id(id) => id,
    };
    let default_read = match start {
      GroupStart::Last => saturate_i64(state.entries_added),
      GroupStart::Id(_) => 0,
    };
    let page = self.group_alloc_page(&mut ctx, meta.version, group).await?;
    let group_meta = GroupMeta {
      version: group_version,
      last_id,
      entries_read: entries_read.map_or(default_read, saturate_i64),
      pel_cnt: 0,
      consumer_cnt: 0,
      consumer_version_li: Vec::new(),
      page,
      bucket_cnt: 0,
    };
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    state.group_cnt = state.group_cnt.saturating_add(1);
    self.stream_set_state(&mut meta, &state);
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `XGROUP DESTROY`: drops the group and reclaims every owned version.
  ///
  /// The group row already lists the independent PEL index version of every
  /// consumer, so destroying a group only reads two rows and never sweeps the
  /// pending list or the consumer rows.
  pub async fn xgroup_destroy(&self, key: &[u8], group: &[u8]) -> Result<bool> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    let Some(group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    let enqueued_ts = self.gc_ts(&ctx);
    self
      .store
      .push_gc_task(group_meta.version, enqueued_ts, ctx.mutation_li)?;
    for consumer_version in &group_meta.consumer_version_li {
      self
        .store
        .push_gc_task(*consumer_version, enqueued_ts, ctx.mutation_li)?;
    }
    self
      .group_delete(&mut ctx, meta.version, group, &group_meta)
      .await?;
    let mut state = self.stream_state(&meta)?;
    state.group_cnt = state.group_cnt.saturating_sub(1);
    self.stream_set_state(&mut meta, &state);
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `XGROUP SETID`: overrides one group last-delivered identifier.
  pub async fn xgroup_setid(
    &self,
    key: &[u8],
    group: &[u8],
    start: GroupStart,
    entries_read: Option<u64>,
  ) -> Result<bool> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    let state = self.stream_state(&meta)?;
    group_meta.last_id = match start {
      GroupStart::Last => {
        group_meta.entries_read = saturate_i64(state.entries_added);
        state.last_id
      }
      GroupStart::Id(id) => id,
    };
    if let Some(entries_read) = entries_read {
      group_meta.entries_read = saturate_i64(entries_read);
    }
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `XGROUP CREATECONSUMER`: registers one consumer and returns `true` when new.
  pub async fn xgroup_createconsumer(
    &self,
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
  ) -> Result<bool> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    if self
      .consumer_get(&mut ctx, group_meta.version, consumer)
      .await?
      .is_some()
    {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    let now = self.store.now_ms(&ctx.view());
    let version = self.alloc_version(&ctx, None).await?;
    let page = self
      .consumer_alloc_page(&mut ctx, group_meta.version, consumer)
      .await?;
    let consumer_meta = ConsumerMeta {
      version,
      seen_ms: now,
      active_ms: CONSUMER_INACTIVE_NONE,
      pel_cnt: 0,
      page,
      bucket_cnt: 0,
    };
    self.consumer_store(&mut ctx, group_meta.version, consumer, &consumer_meta)?;
    group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
    group_meta.consumer_version_li.push(version);
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// `XGROUP DELCONSUMER`: removes one consumer and returns its pending count.
  ///
  /// The consumer PEL index owns an independent version, so one transaction
  /// deletes the metadata row, decrements the counters and hands that version
  /// to the GC queue without ever scanning the pending list.
  pub async fn xgroup_delconsumer(&self, key: &[u8], group: &[u8], consumer: &[u8]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    let Some(consumer_meta) = self
      .consumer_get(&mut ctx, group_meta.version, consumer)
      .await?
    else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self
      .store
      .push_gc_task(consumer_meta.version, self.gc_ts(&ctx), ctx.mutation_li)?;
    self
      .consumer_delete(&mut ctx, group_meta.version, consumer, &consumer_meta)
      .await?;
    group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_sub(1);
    group_meta.pel_cnt = group_meta.pel_cnt.saturating_sub(consumer_meta.pel_cnt);
    group_meta
      .consumer_version_li
      .retain(|version| *version != consumer_meta.version);
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(consumer_meta.pel_cnt)
  }

  /// `XACK`: removes identifiers from one group pending list.
  pub async fn xack(&self, key: &[u8], group: &[u8], id_li: &[StreamId]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.stream_load_meta(&mut ctx, key).await?;
    let id_li = unique_id_li_bounded(id_li, self.cfg.max_item_cnt)?;
    let Some(meta) = meta else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    self.store.share_meta(key, ctx.mutation_li);
    let pending_li = self.pel_li(&mut ctx, group_meta.version, &id_li).await?;
    let owner_li: Vec<Vec<u8>> = pending_li
      .iter()
      .flatten()
      .map(|pending| pending.consumer.clone())
      .collect();
    let version_by_owner = self
      .consumer_version_map(&mut ctx, group_meta.version, &owner_li)
      .await?;
    let mut delta_by_consumer: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut removed = 0_u64;
    for (id, pending) in id_li.into_iter().zip(pending_li) {
      let Some(pending) = pending else {
        continue;
      };
      match pending_owner_version(&version_by_owner, &pending) {
        Some(consumer_version) => {
          self.pel_delete(
            &mut ctx,
            GroupRef {
              version: group_meta.version,
            },
            ConsumerRef {
              version: consumer_version,
            },
            id,
          )?;
          add_consumer_delta(&mut delta_by_consumer, pending.consumer.as_slice(), -1);
          group_meta.pel_cnt = group_meta.pel_cnt.saturating_sub(1);
          removed = removed.saturating_add(1);
        }
        None => {
          // The consumer was already deleted, so its index rows are owned by a
          // version the GC queue will reclaim; only the stale group row is left.
          // The tombstone was already deducted from every counter, so it must
          // not be reported as acknowledged.
          self.pel_delete_group(&mut ctx, group_meta.version, id)?;
        }
      }
    }
    let delta_li: Vec<(Vec<u8>, i64)> = delta_by_consumer.into_iter().collect();
    self
      .consumer_adjust_li(&mut ctx, group_meta.version, &delta_li)
      .await?;
    if removed > 0 || ctx.mutation_li.len() > 1 {
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
    }
    self.group_store(&mut ctx, meta.version, group, &group_meta)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(removed)
  }

  /// `XPENDING`: summary of one group pending list.
  pub async fn xpending(&self, key: &[u8], group: &[u8]) -> Result<PendingSummary> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    if group_meta.pel_cnt == 0 {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(PendingSummary {
        cnt: 0,
        min_id: None,
        max_id: None,
        consumer_pending_li: Vec::new(),
      });
    }
    let min_id = self
      .stream_pel_edge(&mut ctx, key, group_meta.version, false)
      .await?;
    let max_id = self
      .stream_pel_edge(&mut ctx, key, group_meta.version, true)
      .await?;
    let consumer_li = self.consumer_scan(&mut ctx, group_meta.version).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    let consumer_pending_li = consumer_li
      .into_iter()
      .filter(|(_, consumer)| consumer.pel_cnt > 0)
      .map(|(name, consumer)| ConsumerPending {
        name,
        cnt: consumer.pel_cnt,
      })
      .collect();
    Ok(PendingSummary {
      cnt: group_meta.pel_cnt,
      min_id,
      max_id,
      consumer_pending_li,
    })
  }

  /// Extended `XPENDING`: pending rows under one identifier range and filters.
  pub async fn xpending_range(
    &self,
    key: &[u8],
    group: &[u8],
    cfg: &PendingRangeCfg,
  ) -> Result<Vec<PendingEntry>> {
    if cfg.count > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    if cfg.count == 0 {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    }
    let out = match cfg.consumer.as_deref() {
      Some(consumer) => {
        self
          .xpending_range_consumer(&mut ctx, &group_meta, consumer, cfg)
          .await?
      }
      None => {
        self
          .xpending_range_group(&mut ctx, key, &group_meta, cfg)
          .await?
      }
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Reads extended `XPENDING` rows for one named consumer using its own
  /// pending index, then verifies ownership, version and idle time in
  /// row-and-byte bounded batches against the group pending rows.
  async fn xpending_range_consumer(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_meta: &GroupMeta,
    consumer: &[u8],
    cfg: &PendingRangeCfg,
  ) -> Result<Vec<PendingEntry>> {
    let Some(consumer_meta) = self.consumer_get(ctx, group_meta.version, consumer).await? else {
      return Ok(Vec::new());
    };
    if consumer_meta.pel_cnt == 0 {
      return Ok(Vec::new());
    }
    let (begin, end) = consumer_pel_range(
      self.org_id(),
      self.phys_db(),
      consumer_meta.version,
      (cfg.start, cfg.end),
    );
    if begin >= end {
      return Ok(Vec::new());
    }
    let now = self.store.now_ms(&ctx.view());
    let key_probe = consumer_pel_key(
      self.org_id(),
      self.phys_db(),
      consumer_meta.version,
      StreamId::ZERO,
    );
    let scan_byte_cap = (PEL_BATCH_BYTE / key_probe.len().max(1)).clamp(1, STREAM_SWEEP_PAGE_USIZE);
    let mut out = Vec::new();
    let mut cursor = begin;
    let mut mode = if cfg.idle_ms.is_some_and(|min_idle| min_idle > 0) {
      ScanPageMode::Probe
    } else {
      ScanPageMode::Exact
    };
    while out.len() < cfg.count && cursor < end {
      let remaining = cfg.count - out.len();
      let want = match mode {
        ScanPageMode::Exact => remaining,
        ScanPageMode::Probe => remaining.max(PEL_PROBE_ROW),
        ScanPageMode::Full => STREAM_SWEEP_PAGE_USIZE,
      }
      .min(scan_byte_cap);
      let limit = u32::try_from(want).map_err(|_| Error::BadCount)?;
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end, limit)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let last_key = pair_li.last().map(|(row_key, _)| row_key.clone());
      let mut id_li = Vec::with_capacity(page_len);
      for (row_key, _) in pair_li {
        id_li.push(id_of_pending_key(&row_key)?);
      }
      let skipped = self
        .collect_consumer_pending(
          ctx,
          ConsumerPendingArg {
            group_version: group_meta.version,
            consumer,
            consumer_version: consumer_meta.version,
            now_ms: now,
            idle_ms: cfg.idle_ms,
            count: cfg.count,
          },
          &id_li,
          &mut out,
        )
        .await?;
      if out.len() >= cfg.count || page_len < want {
        break;
      }
      if skipped {
        mode = match mode {
          ScanPageMode::Exact => ScanPageMode::Probe,
          ScanPageMode::Probe | ScanPageMode::Full => ScanPageMode::Full,
        };
      }
      let Some(mut last_key) = last_key else {
        break;
      };
      last_key.push(0);
      cursor = last_key;
    }
    Ok(out)
  }

  /// Verifies one scanned page of consumer pending identifiers against the
  /// group pending rows in row-and-byte bounded batches.
  async fn collect_consumer_pending(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    arg: ConsumerPendingArg<'_>,
    id_li: &[StreamId],
    out: &mut Vec<PendingEntry>,
  ) -> Result<bool> {
    // Expected group-row value size: 4-byte name length + name + 24-byte delivery header.
    let val_hint = 28_usize.saturating_add(arg.consumer.len());
    let mut batch = PelBatch::new(arg.group_version, id_li, val_hint);
    let mut skipped = false;
    while out.len() < arg.count {
      let Some((id_chunk, value_li)) = self.pel_batch_next(ctx, &mut batch).await? else {
        break;
      };
      for (id, raw) in id_chunk.into_iter().zip(value_li) {
        let Some(raw) = raw else {
          // Concurrent XACK already removed the group row; skip and continue.
          skipped = true;
          continue;
        };
        let pending = PendingMeta::decode(&raw)?;
        if pending.consumer.as_slice() != arg.consumer
          || pending.consumer_version != arg.consumer_version
        {
          // Concurrent XCLAIM or consumer recreate changed ownership or version.
          skipped = true;
          continue;
        }
        let idle_ms = arg.now_ms.saturating_sub(pending.delivery_ms);
        if arg.idle_ms.is_some_and(|min_idle| idle_ms < min_idle) {
          skipped = true;
          continue;
        }
        out.push(PendingEntry {
          id,
          consumer: pending.consumer,
          idle_ms,
          delivery_cnt: pending.delivery_cnt,
        });
        if out.len() >= arg.count {
          break;
        }
      }
    }
    Ok(skipped)
  }

  /// Group-wide `XPENDING` path when no consumer filter is supplied; sweeps and
  /// deletes stale tombstones of deleted consumers under metadata lock protection.
  async fn xpending_range_group(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    group_meta: &GroupMeta,
    cfg: &PendingRangeCfg,
  ) -> Result<Vec<PendingEntry>> {
    let (begin, end) = pel_bound_range(
      self.org_id(),
      self.phys_db(),
      group_meta.version,
      (cfg.start, cfg.end),
    );
    let now = self.store.now_ms(&ctx.view());
    let mut out = Vec::new();
    let mut cursor = begin;
    let mut swept = false;
    while out.len() < cfg.count && cursor < end {
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let mut last = None;
      let mut row_li = Vec::with_capacity(pair_li.len());
      for (row_key, raw) in pair_li {
        let id = id_of_pending_key(&row_key)?;
        let pending = PendingMeta::decode(&raw)?;
        last = Some(row_key);
        row_li.push((id, pending));
      }
      let owner_li: Vec<Vec<u8>> = row_li
        .iter()
        .map(|(_, pending)| pending.consumer.clone())
        .collect();
      let version_by_owner = self
        .consumer_version_map(ctx, group_meta.version, &owner_li)
        .await?;
      for (id, pending) in row_li {
        if pending_owner_version(&version_by_owner, &pending).is_none() {
          // The tombstone row belongs to a deleted consumer, so its removal has
          // to conflict with a concurrent `DEL` of the stream metadata.
          if !swept {
            self.store.share_meta(key, ctx.mutation_li);
            swept = true;
          }
          self.pel_delete_group(ctx, group_meta.version, id)?;
          continue;
        }
        let idle_ms = now.saturating_sub(pending.delivery_ms);
        if cfg.idle_ms.is_some_and(|min_idle| idle_ms < min_idle) {
          continue;
        }
        out.push(PendingEntry {
          id,
          consumer: pending.consumer,
          idle_ms,
          delivery_cnt: pending.delivery_cnt,
        });
        if out.len() >= cfg.count {
          break;
        }
      }
      let Some(mut last) = last else {
        break;
      };
      last.push(0);
      cursor = last;
    }
    Ok(out)
  }
}
