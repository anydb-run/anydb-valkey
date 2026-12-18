//! Version-interval relocation shared by cross-database copy and move.
//!
//! A large container is copied page by page into its target version interval
//! without building one unbounded write set. Streams additionally relocate the
//! independent pending-list and consumer-index versions so a moved or copied
//! consumer group keeps delivering and acknowledging entries.

use anydb_kv::{KvClient, MutationEntry};

use crate::{
  DbFence, Error, Result, ValkeyMeta, ValkeyStore, ValkeyType,
  key::{SubTag, parse_version_key, version_end, version_start},
  phys_db::PhysDb,
  store::View,
  stream_version::{
    StreamVersionPlan, consumer_meta_relocate, consumer_meta_version, group_meta_relocate,
    group_meta_version_li, is_bucket_extra_row, is_consumer_meta_row, is_group_meta_row,
    is_segment_row, pending_relocate, scan_group_family, segment_row_relocate, segment_row_version,
  },
  usage::usage_owner_version_range,
};

/// Rows examined per page while relocating one version interval.
const COPY_SCAN_BATCH: u32 = 256;
/// Group payload tag of one group-wide pending entry row.
const GROUP_PEL_TAG: u8 = b'P';

/// Row rewriting applied while one version interval is relocated.
#[derive(Clone, Copy)]
pub(crate) enum RowRemap<'a> {
  /// Copy every byte unchanged.
  Plain,
  /// Rewrite the group and consumer version references of a stream interval.
  StreamMain(&'a StreamVersionPlan),
  /// Rewrite the owning consumer version of a group pending list.
  Pending(&'a StreamVersionPlan),
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Copies one source version interval into `dst_db` in bounded pages.
  ///
  /// Every page commits on its own, so a large string or a container with
  /// millions of rows never builds one unbounded write set.
  pub(crate) async fn copy_version_row_li(
    &self,
    view: &View<'_, B>,
    src_version: u64,
    dst_fence: DbFence,
    dst_version: u64,
    remap: RowRemap<'_>,
  ) -> Result<()> {
    let dst_db = dst_fence.entry.phys;
    let old_prefix = version_start(self.org_id, self.phys_db.get(), src_version);
    let new_prefix = version_start(self.org_id, dst_db, dst_version);
    let end = version_end(self.org_id, self.phys_db.get(), src_version);
    let mut cursor = old_prefix.clone();
    loop {
      let pair_li = self.view_scan(view, &cursor, &end, COPY_SCAN_BATCH).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut mutation_li = Vec::with_capacity(page_len);
      for (key, value) in pair_li {
        let tail = key.get(old_prefix.len()..).ok_or(Error::CorruptMeta)?;
        let mapped = relocate_value(tail, &value, remap)?;
        let mut dst_key = Vec::with_capacity(new_prefix.len() + tail.len());
        dst_key.extend_from_slice(&new_prefix);
        dst_key.extend_from_slice(tail);
        mutation_li.push(MutationEntry::put(&dst_key, &mapped));
        cursor = key;
        cursor.push(0);
      }
      let txn = self.begin_txn().await?;
      self
        .finish_txn_fenced_precommit(&[dst_fence], txn, mutation_li)
        .await?;
      if page_len < COPY_SCAN_BATCH as usize {
        break;
      }
    }
    Ok(())
  }

  /// Reads every independent version owned by one stream version.
  pub(crate) async fn stream_version_plan(
    &self,
    view: &View<'_, B>,
    phys: PhysDb,
    version: u64,
  ) -> Result<StreamVersionPlan> {
    let mut old_group_li = Vec::new();
    let mut old_consumer_li = Vec::new();
    let mut old_segment_li = Vec::new();
    for (key, raw) in scan_group_family(self, view, phys, version).await? {
      let parsed = parse_version_key(&key).ok_or(Error::CorruptMeta)?;
      if parsed.sub_tag != SubTag::Group {
        continue;
      }
      if is_group_meta_row(parsed.payload) {
        let (group_version, consumer_version_li) = group_meta_version_li(&raw)?;
        old_group_li.push((group_version, consumer_version_li));
      } else if is_consumer_meta_row(parsed.payload) {
        old_consumer_li.push(consumer_meta_version(&raw)?);
      } else if is_segment_row(parsed.payload) {
        old_segment_li.push(segment_row_version(&raw)?);
      }
    }
    let mut plan = StreamVersionPlan::default();
    old_segment_li.sort_unstable();
    old_segment_li.dedup();
    for old_segment in old_segment_li {
      let new_segment = self.fresh_version().await?;
      plan.segment_map.insert(old_segment, new_segment);
    }
    for (group_version, consumer_version_li) in old_group_li {
      let new_group = self.fresh_version().await?;
      plan.group_map.insert(group_version, new_group);
      for consumer_version in consumer_version_li {
        if consumer_version != 0 && !plan.consumer_map.contains_key(&consumer_version) {
          let new_consumer = self.fresh_version().await?;
          plan.consumer_map.insert(consumer_version, new_consumer);
        }
      }
    }
    for consumer_version in old_consumer_li {
      if consumer_version != 0 && !plan.consumer_map.contains_key(&consumer_version) {
        let new_consumer = self.fresh_version().await?;
        plan.consumer_map.insert(consumer_version, new_consumer);
      }
    }
    Ok(plan)
  }

  /// Reads every independent version owned by one stream version but does not
  /// relocate it, for reclaiming a replaced destination.
  pub(crate) async fn stream_owned_version_li(
    &self,
    view: &View<'_, B>,
    phys: PhysDb,
    version: u64,
  ) -> Result<Vec<u64>> {
    let mut out = Vec::new();
    for (key, raw) in scan_group_family(self, view, phys, version).await? {
      let parsed = parse_version_key(&key).ok_or(Error::CorruptMeta)?;
      if parsed.sub_tag != SubTag::Group {
        continue;
      }
      if is_group_meta_row(parsed.payload) {
        let (group_version, consumer_version_li) = group_meta_version_li(&raw)?;
        out.push(group_version);
        out.extend(consumer_version_li);
      } else if is_consumer_meta_row(parsed.payload) {
        out.push(consumer_meta_version(&raw)?);
      } else if is_segment_row(parsed.payload) {
        out.push(segment_row_version(&raw)?);
      }
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
  }

  /// Copies every relocated group pending list and consumer pending index.
  pub(crate) async fn copy_stream_versions(
    &self,
    view: &View<'_, B>,
    dst_fence: DbFence,
    plan: &StreamVersionPlan,
  ) -> Result<()> {
    for (old_segment, new_segment) in &plan.segment_map {
      self
        .copy_version_row_li(view, *old_segment, dst_fence, *new_segment, RowRemap::Plain)
        .await?;
    }
    for (old_group, new_group) in &plan.group_map {
      self
        .copy_version_row_li(
          view,
          *old_group,
          dst_fence,
          *new_group,
          RowRemap::Pending(plan),
        )
        .await?;
    }
    for (old_consumer, new_consumer) in &plan.consumer_map {
      self
        .copy_version_row_li(
          view,
          *old_consumer,
          dst_fence,
          *new_consumer,
          RowRemap::Plain,
        )
        .await?;
    }
    Ok(())
  }

  /// Reclaims the target version and every relocated stream interval of one
  /// aborted copy or move in a single GC batch.
  ///
  /// One transaction carries every queued task, so a stream with many groups
  /// and consumers costs one round trip instead of one per version.
  pub(crate) async fn reclaim_relocated(
    &self,
    dst_phys: PhysDb,
    version: u64,
    plan: Option<&StreamVersionPlan>,
  ) -> Result<()> {
    let mut version_li = Vec::new();
    version_li.push(version);
    if let Some(plan) = plan {
      version_li.extend(plan.relocated_li());
    }
    version_li.sort_unstable();
    version_li.dedup();
    let txn = self.begin_standalone_txn().await?;
    let enqueued_ts = self.gc_enqueue_ts();
    let mut mutation_li = Vec::with_capacity(version_li.len());
    for &version in &version_li {
      self.push_gc_task_db(dst_phys, version, enqueued_ts, &mut mutation_li)?;
      let (begin, end) = usage_owner_version_range(self.org_id, dst_phys, version);
      self
        .keyspace
        .guard_user_range(self.org_id, dst_phys, &begin, &end)?;
      let mut cursor = begin;
      loop {
        let pair_li = self
          .view_scan_phys(&View::Txn(&txn), dst_phys, &cursor, &end, 1_024)
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let full = pair_li.len() == 1_024;
        for (owner_key, _) in pair_li {
          cursor = owner_key.clone();
          cursor.push(0);
          mutation_li.push(MutationEntry::delete(&owner_key));
        }
        if !full {
          break;
        }
      }
    }
    self.commit_raw(txn, mutation_li).await
  }

  /// Allocates one fresh container version from the PD TSO stream.
  async fn fresh_version(&self) -> Result<u64> {
    let version = self.backend.tso().await?;
    if version == 0 {
      return Err(Error::VersionReuse);
    }
    Ok(version)
  }

  /// Queues every independent version of one dropped stream for GC.
  pub(crate) async fn push_stream_gc_of(
    &self,
    view: &View<'_, B>,
    phys: PhysDb,
    meta: &ValkeyMeta,
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<()> {
    if meta.kind != ValkeyType::Stream {
      return Ok(());
    }
    let version_li = self
      .stream_owned_version_li(view, phys, meta.version)
      .await?;
    for version in version_li {
      self.push_gc_task_db(phys, version, self.gc_enqueue_ts(), mutation_li)?;
    }
    Ok(())
  }
}

/// Rewrites one relocated value according to `remap`.
fn relocate_value(tail: &[u8], value: &[u8], remap: RowRemap<'_>) -> Result<Vec<u8>> {
  match remap {
    RowRemap::Plain => Ok(value.to_vec()),
    RowRemap::StreamMain(plan) => {
      let (tag, payload) = tail.split_first().ok_or(Error::CorruptMeta)?;
      if *tag != SubTag::Group.tag() {
        return Ok(value.to_vec());
      }
      if is_group_meta_row(payload) {
        let (old_group, _) = group_meta_version_li(value)?;
        let new_group = plan
          .group_map
          .get(&old_group)
          .copied()
          .ok_or(Error::CorruptMeta)?;
        return group_meta_relocate(value, new_group, plan);
      }
      if is_consumer_meta_row(payload) {
        let old = consumer_meta_version(value)?;
        // A consumer that never owned a pending index keeps version zero,
        // exactly like the group metadata version list.
        if old == 0 {
          return Ok(value.to_vec());
        }
        let new = plan
          .consumer_map
          .get(&old)
          .copied()
          .ok_or(Error::CorruptMeta)?;
        return consumer_meta_relocate(value, new);
      }
      if is_segment_row(payload) {
        let old = segment_row_version(value)?;
        let new = plan.segment_version(old).ok_or(Error::CorruptMeta)?;
        return segment_row_relocate(value, new);
      }
      Ok(value.to_vec())
    }
    RowRemap::Pending(plan) => {
      let (tag, payload) = tail.split_first().ok_or(Error::CorruptMeta)?;
      if *tag != SubTag::Group.tag() {
        return Ok(value.to_vec());
      }
      // A group version interval owns its consumer metadata rows and its
      // group-wide pending rows, so both reference a relocated version.
      if is_bucket_extra_row(payload) {
        return Ok(value.to_vec());
      }
      if is_consumer_meta_row(payload) {
        let old = consumer_meta_version(value)?;
        if old == 0 {
          return Ok(value.to_vec());
        }
        let new = plan
          .consumer_map
          .get(&old)
          .copied()
          .ok_or(Error::CorruptMeta)?;
        return consumer_meta_relocate(value, new);
      }
      if payload.first() != Some(&GROUP_PEL_TAG) {
        return Err(Error::CorruptMeta);
      }
      pending_relocate(value, plan)
    }
  }
}
