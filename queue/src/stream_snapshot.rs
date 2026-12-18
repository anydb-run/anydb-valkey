//! Snapshot-bound stream export and restore with full PEL and consumer timestamps.

use core::result::Result as CoreResult;

use anydb_base::cpu;
use anydb_kv::{KvClient, MutationEntry};
use anydb_valkey_store::{Error as StoreError, RestoreCfg, TxnHook, ValkeyMeta, ValkeyType, View};
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt, HashSet};

use crate::{
  chunk::encode_chunk,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{
    CONSUMER_INACTIVE_NONE, ConsumerMeta, GroupMeta, PendingMeta, StreamEntry, StreamId,
    StreamState,
  },
  stream_group_store::{ConsumerRef, GroupRef, pending_owner_version},
  stream_key::{
    GROUP_CONSUMER_TAG, GROUP_META_TAG, bucket_key_is_extra, bucket_key_page, bucket_record_head,
    consumer_range, entry_high, entry_key, entry_low, group_meta_range, id_of_pending_key,
    pel_range, segment_anchor_of_key, segment_range,
  },
  stream_meta::STREAM_SWEEP_PAGE,
  stream_segment::{STREAM_SEGMENT_ITEM_MAX, SegmentMeta},
};

/// Maximum entries staged inside one segment restore transaction.
const STREAM_RESTORE_BATCH: usize = 256;

/// Pending entry snapshot read strictly at one store view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSnapshotPending {
  /// Pending entry identifier.
  pub id: StreamId,
  /// Delivery timestamp in Unix milliseconds.
  pub delivery_time_ms: u64,
  /// Number of deliveries.
  pub delivery_count: u64,
}

/// Consumer snapshot read strictly at one store view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSnapshotConsumer {
  /// Consumer name.
  pub name: Vec<u8>,
  /// Last attempted interaction timestamp in Unix milliseconds.
  pub seen_time_ms: u64,
  /// Last active interaction timestamp in Unix milliseconds, or `0` when never active.
  pub active_time_ms: u64,
  /// Pending identifiers owned by this consumer.
  pub pel_id_li: Vec<StreamId>,
}

/// Consumer-group snapshot read strictly at one store view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSnapshotGroup {
  /// Group name.
  pub name: Vec<u8>,
  /// Last delivered identifier.
  pub last_id: StreamId,
  /// Cumulative entries read counter.
  pub entries_read: i64,
  /// Live group pending entries.
  pub pending_li: Vec<StreamSnapshotPending>,
  /// Live consumers of this group.
  pub consumer_li: Vec<StreamSnapshotConsumer>,
}

/// Full stream snapshot read strictly at one store view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamSnapshot {
  /// Decoded live stream entries in identifier order.
  pub entry_li: Vec<StreamEntry>,
  /// Number of live entries.
  pub length: u64,
  /// First live entry identifier, or `StreamId::ZERO` when empty.
  pub first_id: StreamId,
  /// Last generated entry identifier.
  pub last_id: StreamId,
  /// Maximum deleted identifier.
  pub max_deleted_id: StreamId,
  /// Cumulative entries added counter.
  pub entries_added: u64,
  /// Consumer groups with their consumers and PEL rows.
  pub group_li: Vec<StreamSnapshotGroup>,
}

/// Pending entry payload supplied by inbound RDB snapshot restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRestorePending {
  /// Pending entry identifier.
  pub id: StreamId,
  /// Delivery timestamp in Unix milliseconds.
  pub delivery_time_ms: u64,
  /// Number of deliveries.
  pub delivery_count: u64,
}

/// Consumer payload supplied by inbound RDB snapshot restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRestoreConsumer {
  /// Consumer name.
  pub name: Vec<u8>,
  /// Last attempted interaction timestamp in Unix milliseconds.
  pub seen_time_ms: u64,
  /// Last active interaction timestamp in Unix milliseconds, or `0` when never active.
  pub active_time_ms: u64,
  /// Pending identifiers owned by this consumer.
  pub pel_id_li: Vec<StreamId>,
}

/// Consumer-group payload supplied by inbound RDB snapshot restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRestoreGroup {
  /// Group name.
  pub name: Vec<u8>,
  /// Last delivered identifier.
  pub last_id: StreamId,
  /// Cumulative entries read counter.
  pub entries_read: u64,
  /// Group pending entries.
  pub pending_li: Vec<StreamRestorePending>,
  /// Group consumers.
  pub consumer_li: Vec<StreamRestoreConsumer>,
}

/// Full stream state supplied by inbound RDB snapshot restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRestore {
  /// Live stream entries in identifier order.
  pub entry_li: Vec<StreamEntry>,
  /// Expected live entry count.
  pub length: u64,
  /// Last generated entry identifier.
  pub last_id: StreamId,
  /// Maximum deleted identifier.
  pub max_deleted_id: StreamId,
  /// Cumulative entries added counter.
  pub entries_added: u64,
  /// Consumer groups with their consumers and PEL state.
  pub group_li: Vec<StreamRestoreGroup>,
}

impl StreamRestore {
  /// Validates one stream restore payload before any key mutation.
  ///
  /// # Errors
  ///
  /// Rejects a length that disagrees with the entry list, deleted or malformed
  /// entries, out-of-order identifiers, duplicate names and a consumer pending
  /// list that disagrees with the group pending list.
  pub fn validate(&self) -> Result<()> {
    if u64::try_from(self.entry_li.len()).map_err(|_| Error::CorruptStream)? != self.length {
      return Err(Error::CorruptStream);
    }
    let mut prev = None;
    for entry in &self.entry_li {
      if entry.deleted || entry.field_li.is_empty() || !entry.field_li.len().is_multiple_of(2) {
        return Err(Error::CorruptStream);
      }
      if prev.is_some_and(|prev| prev >= entry.id) {
        return Err(Error::CorruptStream);
      }
      prev = Some(entry.id);
    }
    let mut group_name_set: HashSet<&[u8]> = HashSet::default();
    for group in &self.group_li {
      if !group_name_set.insert(group.name.as_slice()) {
        return Err(Error::CorruptStream);
      }
      let mut pending_set: HashSet<StreamId> = HashSet::default();
      for pending in &group.pending_li {
        if !pending_set.insert(pending.id) {
          return Err(Error::CorruptStream);
        }
      }
      let mut consumer_name_set: HashSet<&[u8]> = HashSet::default();
      for consumer in &group.consumer_li {
        if !consumer_name_set.insert(consumer.name.as_slice()) {
          return Err(Error::CorruptStream);
        }
        let mut pel_set: HashSet<StreamId> = HashSet::default();
        for id in &consumer.pel_id_li {
          if !pel_set.insert(*id) || !pending_set.contains(id) {
            return Err(Error::CorruptStream);
          }
        }
      }
    }
    Ok(())
  }
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Reads the full snapshot of one live stream key, or `None` when absent.
  pub async fn stream_snapshot_key(&self, key: &[u8]) -> Result<Option<StreamSnapshot>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let out = {
      let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
      let (mut meta_li, expired_li) = self
        .store
        .load_meta_view(&ctx.view(), &[key.to_vec()])
        .await?;
      self.drop_expired(&mut ctx, &expired_li).await?;
      match meta_li.pop().flatten() {
        Some(meta) => Some(self.stream_snapshot_at(&ctx.view(), &meta).await?),
        None => None,
      }
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Reads a full stream snapshot strictly at `view` without mutating tombstones.
  pub async fn stream_snapshot_at(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
  ) -> Result<StreamSnapshot> {
    if meta.kind != ValkeyType::Stream {
      return Err(Error::WrongType);
    }
    let state = self.stream_state(meta)?;
    let length = u64::try_from(meta.exact_len).map_err(|_| Error::CorruptStream)?;
    let entry_li = self
      .stream_entry_li_at(view, meta.version, state.trim_floor)
      .await?;
    let first_id = entry_li.first().map_or(StreamId::ZERO, |entry| entry.id);
    let raw_group_li = self.stream_group_li_at(view, meta.version).await?;
    let mut group_li = Vec::with_capacity(raw_group_li.len());
    for (name, group_meta) in raw_group_li {
      let (pending_li, consumer_li) = self.stream_group_state_at(view, &group_meta).await?;
      group_li.push(StreamSnapshotGroup {
        name,
        last_id: group_meta.last_id,
        entries_read: group_meta.entries_read,
        pending_li,
        consumer_li,
      });
    }
    Ok(StreamSnapshot {
      entry_li,
      length,
      first_id,
      last_id: state.last_id,
      max_deleted_id: state.max_deleted_id,
      entries_added: state.entries_added,
      group_li,
    })
  }

  /// Restores an entire stream snapshot including empty streams, groups, consumers and PEL state.
  pub async fn stream_restore_snapshot(&self, key: &[u8], snap: StreamRestore) -> Result<()> {
    snap.validate()?;
    self.store.del(&[key.to_vec()]).await?;
    if snap.entry_li.is_empty()
      && snap.group_li.is_empty()
      && snap.last_id == StreamId::ZERO
      && snap.entries_added == 0
      && snap.max_deleted_id == StreamId::ZERO
    {
      return Ok(());
    }

    let mut target_state = StreamState::new();
    target_state.last_id = snap.last_id;
    target_state.max_deleted_id = snap.max_deleted_id;
    target_state.entries_added = snap.entries_added;
    target_state.group_cnt = u64::try_from(snap.group_li.len()).map_err(|_| Error::BadCount)?;

    {
      let txn = self.store.begin_txn().await?;
      let mut mutation_li = Vec::new();
      let ctx = TxnCtx::new(&txn, &mut mutation_li);
      let version = self.alloc_version(&ctx, None).await?;
      let mut meta = self.stream_new_meta(version);
      meta.exact_len = 0;
      self.stream_set_state(&mut meta, &target_state);
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
      self.store.finish_txn(txn, mutation_li).await?;
    }

    let mut restored_cnt = 0_i64;
    for seg_chunk in snap.entry_li.chunks(STREAM_SEGMENT_ITEM_MAX as usize) {
      cpu::checkpoint()?;
      let txn = self.store.begin_txn().await?;
      let mut mutation_li = Vec::new();
      let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
      let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
        return Err(Error::NoStream);
      };
      let seg_version = self.alloc_version(&ctx, Some(&meta)).await?;
      let first = seg_chunk.first().ok_or(Error::CorruptStream)?;
      let last = seg_chunk.last().ok_or(Error::CorruptStream)?;
      let seg = SegmentMeta {
        version: seg_version,
        count: u64::try_from(seg_chunk.len()).map_err(|_| Error::BadCount)?,
        max_id: last.id,
      };
      self.segment_put(&mut ctx, meta.version, first.id, &seg);
      let mut added = 0_i64;
      for sub in seg_chunk.chunks(STREAM_RESTORE_BATCH) {
        cpu::checkpoint()?;
        for entry in sub {
          let row_key = entry_key(self.org_id(), self.phys_db(), seg_version, entry.id);
          ctx.mutation_li.push(MutationEntry::put(
            &row_key,
            &encode_chunk(&entry.field_li)?,
          ));
          added = added.saturating_add(1);
        }
      }
      restored_cnt = restored_cnt.saturating_add(added);
      meta.exact_len = restored_cnt;
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
      self.store.finish_txn(txn, mutation_li).await?;
    }

    for group in snap.group_li {
      cpu::checkpoint()?;
      self.restore_one_group(key, &group).await?;
    }
    Ok(())
  }

  /// Atomically restores one stream payload with `RESTORE` options and a hook.
  ///
  /// Returns `Ok(false)` when a live key exists and `replace` is false
  /// (`BUSYKEY`), without mutating the target.
  pub async fn restore_stream_with_hook<H, E>(
    &self,
    key: &[u8],
    snap: StreamRestore,
    cfg: RestoreCfg,
    hook: &H,
  ) -> CoreResult<bool, E>
  where
    H: TxnHook<B>,
    H::Error: From<StoreError>,
    E: From<Error> + From<H::Error>,
  {
    snap.validate()?;
    if cfg.ttl_ms < 0 {
      return Err(Error::Store(StoreError::Overflow).into());
    }
    let txn = self.store.begin_txn().await.map_err(Error::from)?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let expire_at_ms = if cfg.ttl_ms == 0 {
      0
    } else {
      let raw_ttl = u64::try_from(cfg.ttl_ms).map_err(|_| Error::Store(StoreError::Overflow))?;
      if cfg.absttl {
        raw_ttl
      } else {
        now
          .checked_add(raw_ttl)
          .ok_or(Error::Store(StoreError::Overflow))?
      }
    };
    let (mut meta_li, expired_li) = self
      .store
      .load_meta_view(&ctx.view(), &[key.to_vec()])
      .await
      .map_err(Error::from)?;
    let existing = meta_li.pop().flatten();
    if existing.is_some() && !cfg.replace {
      self.drop_expired(&mut ctx, &expired_li).await?;
      self
        .store
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(false);
    }
    let old = existing
      .as_ref()
      .or_else(|| expired_li.first().map(|(_, meta)| meta));
    if let Some(old_meta) = old {
      self.drop_container(&mut ctx, key, old_meta).await?;
    }
    if expire_at_ms != 0 && expire_at_ms <= now {
      self
        .store
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(true);
    }
    let version = self.alloc_version(&ctx, old).await?;
    let mut meta = self.stream_new_meta(version);
    meta.expire_at_ms = expire_at_ms;
    meta.exact_len = 0;
    let mut target_state = StreamState::new();
    target_state.last_id = snap.last_id;
    target_state.max_deleted_id = snap.max_deleted_id;
    target_state.entries_added = snap.entries_added;
    target_state.group_cnt = u64::try_from(snap.group_li.len()).map_err(|_| Error::BadCount)?;
    self.stream_set_state(&mut meta, &target_state);
    self
      .store
      .push_meta(key, &meta, ctx.mutation_li)
      .map_err(Error::from)?;

    let mut restored_cnt = 0_i64;
    for seg_chunk in snap.entry_li.chunks(STREAM_SEGMENT_ITEM_MAX as usize) {
      cpu::checkpoint().map_err(Error::from)?;
      let seg_version = self.alloc_version(&ctx, Some(&meta)).await?;
      let first = seg_chunk.first().ok_or(Error::CorruptStream)?;
      let last = seg_chunk.last().ok_or(Error::CorruptStream)?;
      let seg = SegmentMeta {
        version: seg_version,
        count: u64::try_from(seg_chunk.len()).map_err(|_| Error::BadCount)?,
        max_id: last.id,
      };
      self.segment_put(&mut ctx, meta.version, first.id, &seg);
      for entry in seg_chunk {
        cpu::checkpoint().map_err(Error::from)?;
        let row_key = entry_key(self.org_id(), self.phys_db(), seg_version, entry.id);
        ctx.mutation_li.push(MutationEntry::put(
          &row_key,
          &encode_chunk(&entry.field_li)?,
        ));
        restored_cnt = restored_cnt.saturating_add(1);
      }
      meta.exact_len = restored_cnt;
      self
        .store
        .push_meta(key, &meta, ctx.mutation_li)
        .map_err(Error::from)?;
    }

    for group in &snap.group_li {
      cpu::checkpoint().map_err(Error::from)?;
      let group_version = self.alloc_version(&ctx, Some(&meta)).await?;
      let group_page = self
        .group_alloc_page(&mut ctx, meta.version, &group.name)
        .await?;
      let group_ref = GroupRef {
        version: group_version,
      };
      type OwnerMap<'a> = HashMap<StreamId, (&'a [u8], u64)>;
      let mut owner_by_id: OwnerMap<'_> = HashMap::with_capacity(group.pending_li.len());
      let mut consumer_version_li = Vec::with_capacity(group.consumer_li.len());
      for consumer in &group.consumer_li {
        cpu::checkpoint().map_err(Error::from)?;
        let consumer_version = self.alloc_version(&ctx, Some(&meta)).await?;
        let consumer_page = self
          .consumer_alloc_page(&mut ctx, group_version, &consumer.name)
          .await?;
        let consumer_meta = ConsumerMeta {
          version: consumer_version,
          seen_ms: consumer.seen_time_ms,
          active_ms: if consumer.active_time_ms == 0 {
            CONSUMER_INACTIVE_NONE
          } else {
            consumer.active_time_ms
          },
          pel_cnt: u64::try_from(consumer.pel_id_li.len()).map_err(|_| Error::BadCount)?,
          page: consumer_page,
          bucket_cnt: 0,
        };
        self.consumer_store(&mut ctx, group_version, &consumer.name, &consumer_meta)?;
        consumer_version_li.push(consumer_version);
        for id in &consumer.pel_id_li {
          owner_by_id.insert(*id, (&consumer.name, consumer_version));
        }
      }
      let mut restored_pel = 0_u64;
      for pending in &group.pending_li {
        let Some((consumer_name, consumer_version)) = owner_by_id.get(&pending.id).copied() else {
          continue;
        };
        let pending_meta = PendingMeta {
          consumer: consumer_name.to_vec(),
          consumer_version,
          delivery_ms: pending.delivery_time_ms,
          delivery_cnt: pending.delivery_count,
        };
        self.pel_store(
          &mut ctx,
          group_ref,
          ConsumerRef {
            version: consumer_version,
          },
          pending.id,
          &pending_meta,
        )?;
        restored_pel = restored_pel.saturating_add(1);
      }
      let group_meta = GroupMeta {
        version: group_version,
        last_id: group.last_id,
        entries_read: i64::try_from(group.entries_read).unwrap_or(i64::MAX),
        pel_cnt: restored_pel,
        consumer_cnt: u64::try_from(group.consumer_li.len()).map_err(|_| Error::BadCount)?,
        consumer_version_li,
        page: group_page,
        bucket_cnt: 0,
      };
      self.group_store(&mut ctx, meta.version, &group.name, &group_meta)?;
    }
    self
      .store
      .push_meta(key, &meta, ctx.mutation_li)
      .map_err(Error::from)?;
    self
      .store
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(true)
  }

  /// Restores one consumer group with its consumers and pending entries.
  async fn restore_one_group(&self, key: &[u8], group: &StreamRestoreGroup) -> Result<()> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    let group_version = self.alloc_version(&ctx, Some(&meta)).await?;
    let group_page = self
      .group_alloc_page(&mut ctx, meta.version, &group.name)
      .await?;
    let group_ref = GroupRef {
      version: group_version,
    };

    type OwnerMap<'a> = HashMap<StreamId, (&'a [u8], u64)>;
    let mut owner_by_id: OwnerMap<'_> = HashMap::with_capacity(group.pending_li.len());
    let mut consumer_version_li = Vec::with_capacity(group.consumer_li.len());
    for consumer in &group.consumer_li {
      cpu::checkpoint()?;
      let consumer_version = self.alloc_version(&ctx, Some(&meta)).await?;
      let consumer_page = self
        .consumer_alloc_page(&mut ctx, group_version, &consumer.name)
        .await?;
      let consumer_meta = ConsumerMeta {
        version: consumer_version,
        seen_ms: consumer.seen_time_ms,
        active_ms: if consumer.active_time_ms == 0 {
          CONSUMER_INACTIVE_NONE
        } else {
          consumer.active_time_ms
        },
        pel_cnt: u64::try_from(consumer.pel_id_li.len()).map_err(|_| Error::BadCount)?,
        page: consumer_page,
        bucket_cnt: 0,
      };
      self.consumer_store(&mut ctx, group_version, &consumer.name, &consumer_meta)?;
      consumer_version_li.push(consumer_version);
      for id in &consumer.pel_id_li {
        owner_by_id.insert(*id, (&consumer.name, consumer_version));
      }
    }

    let mut restored_pel = 0_u64;
    for pending in &group.pending_li {
      let Some((consumer_name, consumer_version)) = owner_by_id.get(&pending.id).copied() else {
        continue;
      };
      let pending_meta = PendingMeta {
        consumer: consumer_name.to_vec(),
        consumer_version,
        delivery_ms: pending.delivery_time_ms,
        delivery_cnt: pending.delivery_count,
      };
      self.pel_store(
        &mut ctx,
        group_ref,
        ConsumerRef {
          version: consumer_version,
        },
        pending.id,
        &pending_meta,
      )?;
      restored_pel = restored_pel.saturating_add(1);
    }
    let group_meta = GroupMeta {
      version: group_version,
      last_id: group.last_id,
      entries_read: i64::try_from(group.entries_read).unwrap_or(i64::MAX),
      pel_cnt: restored_pel,
      consumer_cnt: u64::try_from(group.consumer_li.len()).map_err(|_| Error::BadCount)?,
      consumer_version_li,
      page: group_page,
      bucket_cnt: 0,
    };
    self.group_store(&mut ctx, meta.version, &group.name, &group_meta)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// Scans all live stream entries strictly through `view`.
  async fn stream_entry_li_at(
    &self,
    view: &View<'_, B>,
    main_version: u64,
    trim_floor: StreamId,
  ) -> Result<Vec<StreamEntry>> {
    let org = self.org_id();
    let phys = self.phys_db();
    let (seg_prefix, seg_end) = segment_range(org, phys, main_version);
    let seg_prefix_len = seg_prefix.len();
    let mut seg_cursor = seg_prefix;
    let mut seg_li = Vec::new();
    loop {
      if seg_cursor >= seg_end {
        break;
      }
      let pair_li = self
        .store
        .view_scan(view, &seg_cursor, &seg_end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        let _anchor = segment_anchor_of_key(&row_key, seg_prefix_len)?;
        seg_li.push(SegmentMeta::decode(&raw)?);
        seg_cursor = row_key;
        seg_cursor.push(0);
      }
      if page_len < STREAM_SWEEP_PAGE as usize {
        break;
      }
    }

    let mut out = Vec::new();
    for seg in seg_li {
      if seg.max_id < trim_floor {
        continue;
      }
      let begin = if trim_floor == StreamId::ZERO {
        entry_low(org, phys, seg.version)
      } else {
        entry_key(org, phys, seg.version, trim_floor)
      };
      let end = entry_high(org, phys, seg.version);
      let prefix_len = entry_low(org, phys, seg.version).len();
      let mut cursor = begin;
      while cursor < end {
        let pair_li = self
          .store
          .view_scan(view, &cursor, &end, STREAM_SWEEP_PAGE)
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let page_len = pair_li.len();
        for (row_key, raw) in pair_li {
          let payload = row_key.get(prefix_len..).ok_or(Error::CorruptStream)?;
          let id = StreamId::decode(payload)?;
          out.push(self.entry_decode(id, &raw)?);
          cursor = row_key;
          cursor.push(0);
        }
        if page_len < STREAM_SWEEP_PAGE as usize {
          break;
        }
      }
    }
    Ok(out)
  }

  /// Scans all consumer groups of one stream version strictly through `view`.
  async fn stream_group_li_at(
    &self,
    view: &View<'_, B>,
    version: u64,
  ) -> Result<Vec<(Vec<u8>, GroupMeta)>> {
    let (begin, end) = group_meta_range(self.org_id(), self.phys_db(), version);
    let payload_start = begin.len().checked_sub(1).ok_or(Error::CorruptStream)?;
    let mut cursor = begin;
    let mut out = Vec::new();
    loop {
      let pair_li = self
        .store
        .view_scan(view, &cursor, &end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, raw) in pair_li {
        cursor = key.clone();
        cursor.push(0);
        if bucket_key_is_extra(&key, payload_start, GROUP_META_TAG)? {
          continue;
        }
        let page = bucket_key_page(&key, payload_start, GROUP_META_TAG)?;
        let record = bucket_record_head(&raw)?;
        let mut meta = GroupMeta::decode(record.body)?;
        meta.page = page;
        out.push((record.name.to_vec(), meta));
      }
      if page_len < STREAM_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(out)
  }

  /// Scans consumers and live pending entries of one group strictly through `view`.
  async fn stream_group_state_at(
    &self,
    view: &View<'_, B>,
    group_meta: &GroupMeta,
  ) -> Result<(Vec<StreamSnapshotPending>, Vec<StreamSnapshotConsumer>)> {
    let (c_begin, c_end) = consumer_range(self.org_id(), self.phys_db(), group_meta.version);
    let payload_start = c_begin.len().checked_sub(1).ok_or(Error::CorruptStream)?;
    let mut cursor = c_begin;
    let mut consumer_li = Vec::new();
    let mut version_by_owner: HashMap<Vec<u8>, u64> = HashMap::new();
    let mut index_by_owner: HashMap<Vec<u8>, usize> = HashMap::new();
    loop {
      let pair_li = self
        .store
        .view_scan(view, &cursor, &c_end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (key, raw) in pair_li {
        cursor = key.clone();
        cursor.push(0);
        if bucket_key_is_extra(&key, payload_start, GROUP_CONSUMER_TAG)? {
          continue;
        }
        let _page = bucket_key_page(&key, payload_start, GROUP_CONSUMER_TAG)?;
        let record = bucket_record_head(&raw)?;
        let meta = ConsumerMeta::decode(record.body)?;
        let idx = consumer_li.len();
        version_by_owner.insert(record.name.to_vec(), meta.version);
        index_by_owner.insert(record.name.to_vec(), idx);
        consumer_li.push(StreamSnapshotConsumer {
          name: record.name.to_vec(),
          seen_time_ms: meta.seen_ms,
          active_time_ms: if meta.active_ms == CONSUMER_INACTIVE_NONE {
            0
          } else {
            meta.active_ms
          },
          pel_id_li: Vec::new(),
        });
      }
      if page_len < STREAM_SWEEP_PAGE as usize {
        break;
      }
    }

    let (p_begin, p_end) = pel_range(self.org_id(), self.phys_db(), group_meta.version);
    let mut p_cursor = p_begin;
    let mut pending_li = Vec::new();
    while p_cursor < p_end {
      let pair_li = self
        .store
        .view_scan(view, &p_cursor, &p_end, STREAM_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, raw) in pair_li {
        p_cursor = row_key.clone();
        p_cursor.push(0);
        let id = id_of_pending_key(&row_key)?;
        let pending = PendingMeta::decode(&raw)?;
        if pending_owner_version(&version_by_owner, &pending).is_none() {
          continue;
        }
        if let Some(&idx) = index_by_owner.get(&pending.consumer)
          && let Some(consumer) = consumer_li.get_mut(idx)
        {
          consumer.pel_id_li.push(id);
        }
        pending_li.push(StreamSnapshotPending {
          id,
          delivery_time_ms: pending.delivery_ms,
          delivery_count: pending.delivery_cnt,
        });
      }
      if page_len < STREAM_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok((pending_li, consumer_li))
  }
}
