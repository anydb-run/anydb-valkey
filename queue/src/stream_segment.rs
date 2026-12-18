//! Stream segment descriptors, cross-segment entry scans and batched entry lookup.
//!
//! Every stream keeps its live entries in ordered segments. A segment owns an
//! independent version interval so retiring a whole prefix only enqueues one
//! `SYS_VALKEY_GC` task on that version, while the boundary segment is trimmed
//! page by page. Descriptor rows live under the stream metadata version in the
//! group family, keyed by the segment's anchor identifier so the rows order in
//! identifier order without scanning the entry rows themselves.

use anydb_kv::{KvClient, MutOp, MutationEntry};
use anydb_valkey_store::{STREAM_SEGMENT_ROW_LEN, segment_row_version};
use hio::r#trait::RemoteWake;
use zerocopy::{
  FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned, byteorder::big_endian::U64,
};

use crate::{
  chunk::decode_chunk,
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{IdBound, StreamEntry, StreamId, StreamState},
  stream_key::{
    bound_high, bound_low, entry_high, entry_key, entry_low, segment_anchor_of_key, segment_key,
    segment_range,
  },
};

/// Largest number of live entries one segment holds before a fresh segment opens.
pub(crate) const STREAM_SEGMENT_ITEM_MAX: u64 = 1 << 10;
/// Descriptor rows read by one page of a segment sweep.
pub(crate) const SEGMENT_SCAN_PAGE: u32 = 64;

/// One segment descriptor decoded from the stream group family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SegmentMeta {
  /// Independent version owning this segment's entry rows.
  pub version: u64,
  /// Number of live entries currently stored in the segment.
  pub count: u64,
  /// Largest identifier ever appended to the segment.
  ///
  /// The value is monotonic and only used as an upper bound for full-segment
  /// decisions; deleting the tail row never needs to rewrite it.
  pub max_id: StreamId,
}

/// Fixed big-endian segment descriptor value.
#[repr(C)]
#[derive(FromBytes, Immutable, IntoBytes, KnownLayout, Unaligned)]
struct SegmentWire {
  version: U64,
  count: U64,
  max_ms: U64,
  max_seq: U64,
}

impl SegmentMeta {
  /// Encodes one descriptor into its fixed value bytes.
  pub(crate) fn encode(&self) -> [u8; STREAM_SEGMENT_ROW_LEN] {
    let wire = SegmentWire {
      version: U64::new(self.version),
      count: U64::new(self.count),
      max_ms: U64::new(self.max_id.ms),
      max_seq: U64::new(self.max_id.seq),
    };
    let mut out = [0_u8; STREAM_SEGMENT_ROW_LEN];
    out.copy_from_slice(wire.as_bytes());
    out
  }

  /// Decodes one descriptor value.
  pub(crate) fn decode(raw: &[u8]) -> Result<Self> {
    if raw.len() != STREAM_SEGMENT_ROW_LEN {
      return Err(Error::CorruptStream);
    }
    let wire = SegmentWire::read_from_bytes(raw).map_err(|_| Error::CorruptStream)?;
    Ok(Self {
      version: wire.version.get(),
      count: wire.count.get(),
      max_id: StreamId::new(wire.max_ms.get(), wire.max_seq.get()),
    })
  }
}

/// Reads the owning version out of one segment descriptor value.
#[must_use]
pub fn decode_stream_segment_version(raw: &[u8]) -> Option<u64> {
  segment_row_version(raw).ok()
}

/// Bounds and ordering of one cross-segment entry scan.
#[derive(Clone, Copy)]
pub(crate) struct EntryRangeCfg {
  /// Inclusive or exclusive lower identifier bound.
  pub low: IdBound,
  /// Inclusive or exclusive upper identifier bound.
  pub high: IdBound,
  /// Maximum returned rows.
  pub count: usize,
  /// Whether rows are returned in descending identifier order.
  pub reverse: bool,
}

/// One live entry together with the segment that owns its row.
pub(crate) struct EntryHit {
  /// Decoded entry payload.
  pub entry: StreamEntry,
  /// Anchor identifier of the owning segment.
  pub anchor: StreamId,
  /// Version owning the entry row.
  pub version: u64,
  /// Descriptor snapshot of the owning segment.
  pub meta: SegmentMeta,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Decodes one descriptor page row.
  fn segment_decode_row(
    &self,
    key: &[u8],
    raw: &[u8],
    prefix_len: usize,
  ) -> Result<(StreamId, SegmentMeta)> {
    let anchor = segment_anchor_of_key(key, prefix_len)?;
    let meta = SegmentMeta::decode(raw)?;
    Ok((anchor, meta))
  }

  /// Reads one descriptor page strictly after `after` in anchor order.
  pub(crate) async fn segment_page_after(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    after: Option<StreamId>,
    limit: u32,
  ) -> Result<Vec<(StreamId, SegmentMeta)>> {
    let (prefix, end) = segment_range(self.org_id(), self.phys_db(), main_version);
    let prefix_len = prefix.len();
    let begin = match after {
      Some(anchor) => {
        let mut key = segment_key(self.org_id(), self.phys_db(), main_version, anchor);
        key.push(0);
        key
      }
      None => prefix,
    };
    if begin >= end {
      return Ok(Vec::new());
    }
    let pair_li = self
      .store
      .view_scan(&ctx.view(), &begin, &end, limit)
      .await?;
    pair_li
      .into_iter()
      .map(|(key, raw)| self.segment_decode_row(&key, &raw, prefix_len))
      .collect()
  }

  /// Reads one descriptor page strictly before `before` in reverse anchor order.
  pub(crate) async fn segment_page_before(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    before: Option<StreamId>,
    limit: u32,
  ) -> Result<Vec<(StreamId, SegmentMeta)>> {
    let (prefix, end) = segment_range(self.org_id(), self.phys_db(), main_version);
    let prefix_len = prefix.len();
    let high = match before {
      Some(anchor) => segment_key(self.org_id(), self.phys_db(), main_version, anchor),
      None => end,
    };
    if prefix >= high {
      return Ok(Vec::new());
    }
    let pair_li = self
      .store
      .view_scan_reverse(&ctx.view(), &prefix, &high, limit)
      .await?;
    pair_li
      .into_iter()
      .map(|(key, raw)| self.segment_decode_row(&key, &raw, prefix_len))
      .collect()
  }

  /// Reads the newest descriptor of one stream.
  pub(crate) async fn segment_last(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
  ) -> Result<Option<(StreamId, SegmentMeta)>> {
    let mut page = self.segment_page_before(ctx, main_version, None, 1).await?;
    Ok(page.pop())
  }

  /// Reads the newest descriptor whose anchor is at most `id`.
  pub(crate) async fn segment_predecessor(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    id: StreamId,
  ) -> Result<Option<(StreamId, SegmentMeta)>> {
    let (prefix, end) = segment_range(self.org_id(), self.phys_db(), main_version);
    let prefix_len = prefix.len();
    let mut high = segment_key(self.org_id(), self.phys_db(), main_version, id);
    high.push(0);
    if high > end {
      high = end;
    }
    if prefix >= high {
      return Ok(None);
    }
    let mut pair_li = self
      .store
      .view_scan_reverse(&ctx.view(), &prefix, &high, 1)
      .await?;
    match pair_li.pop() {
      Some((key, raw)) => Ok(Some(self.segment_decode_row(&key, &raw, prefix_len)?)),
      None => Ok(None),
    }
  }

  /// Writes one descriptor, replacing an earlier buffered write of the same key.
  pub(crate) fn segment_put(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    anchor: StreamId,
    meta: &SegmentMeta,
  ) {
    let key = segment_key(self.org_id(), self.phys_db(), main_version, anchor);
    let value = meta.encode();
    if let Some(entry) = ctx
      .mutation_li
      .iter_mut()
      .rev()
      .find(|entry| entry.key == key)
    {
      entry.op = MutOp::Put;
      entry.value = value.to_vec();
      return;
    }
    ctx.mutation_li.push(MutationEntry::put(&key, &value));
  }

  /// Deletes one descriptor row in the running transaction.
  pub(crate) fn segment_delete(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    anchor: StreamId,
  ) {
    let key = segment_key(self.org_id(), self.phys_db(), main_version, anchor);
    if let Some(entry) = ctx
      .mutation_li
      .iter_mut()
      .rev()
      .find(|entry| entry.key == key)
    {
      entry.op = MutOp::Delete;
      entry.value.clear();
      return;
    }
    ctx.mutation_li.push(MutationEntry::delete(&key));
  }

  /// Enqueues one retired segment version on the shared GC queue.
  pub(crate) fn segment_gc(&self, ctx: &mut TxnCtx<'_, B>, version: u64) -> Result<()> {
    self
      .store
      .push_gc_task(version, ctx.txn.start_ts(), ctx.mutation_li)?;
    Ok(())
  }

  /// Deletes one segment descriptor and queues its version for GC.
  pub(crate) fn segment_retire(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    anchor: StreamId,
    version: u64,
  ) -> Result<()> {
    self.segment_delete(ctx, main_version, anchor);
    self.segment_gc(ctx, version)?;
    Ok(())
  }

  /// Reads the first live identifiers of one segment starting at `floor`.
  pub(crate) async fn segment_id_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    version: u64,
    floor: StreamId,
    limit: usize,
  ) -> Result<Vec<StreamId>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let begin = if floor == StreamId::ZERO {
      entry_low(self.org_id(), self.phys_db(), version)
    } else {
      entry_key(self.org_id(), self.phys_db(), version, floor)
    };
    let end = entry_high(self.org_id(), self.phys_db(), version);
    if begin >= end {
      return Ok(Vec::new());
    }
    let scan_limit = u32::try_from(limit).map_err(|_| Error::BadCount)?;
    let pair_li = self
      .store
      .view_scan(&ctx.view(), &begin, &end, scan_limit)
      .await?;
    let prefix_len = entry_low(self.org_id(), self.phys_db(), version).len();
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, _) in pair_li {
      let payload = key.get(prefix_len..).ok_or(Error::CorruptStream)?;
      out.push(StreamId::decode(payload)?);
    }
    Ok(out)
  }

  /// Decodes one entry row read from a segment version.
  pub(crate) fn entry_decode(&self, id: StreamId, raw: &[u8]) -> Result<StreamEntry> {
    Ok(StreamEntry {
      id,
      field_li: decode_chunk(raw)?,
      deleted: false,
    })
  }

  /// Reads one segment page of entries in key order.
  async fn segment_entry_page(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    seg: SegmentMeta,
    cfg: &EntryRangeCfg,
    floor: StreamId,
    limit: usize,
  ) -> Result<Vec<StreamEntry>> {
    if limit == 0 {
      return Ok(Vec::new());
    }
    let org = self.org_id();
    let phys = self.phys_db();
    let mut begin = bound_low(org, phys, seg.version, cfg.low);
    if floor != StreamId::ZERO {
      let floor_key = entry_key(org, phys, seg.version, floor);
      if begin < floor_key {
        begin = floor_key;
      }
    }
    let end = bound_high(org, phys, seg.version, cfg.high);
    if begin >= end {
      return Ok(Vec::new());
    }
    let scan_limit = u32::try_from(limit).map_err(|_| Error::BadCount)?;
    let pair_li = if cfg.reverse {
      self
        .store
        .view_scan_reverse(&ctx.view(), &begin, &end, scan_limit)
        .await?
    } else {
      self
        .store
        .view_scan(&ctx.view(), &begin, &end, scan_limit)
        .await?
    };
    let prefix_len = entry_low(org, phys, seg.version).len();
    let mut out = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let payload = key.get(prefix_len..).ok_or(Error::CorruptStream)?;
      let id = StreamId::decode(payload)?;
      out.push(self.entry_decode(id, &raw)?);
    }
    Ok(out)
  }

  /// Reads one identifier range across every segment of a stream.
  pub(crate) async fn stream_entry_range(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    state: &StreamState,
    cfg: &EntryRangeCfg,
  ) -> Result<Vec<StreamEntry>> {
    if cfg.count == 0
      || (cfg.reverse && (cfg.high == IdBound::Minus || cfg.low == IdBound::Plus))
      || (!cfg.reverse && (cfg.low == IdBound::Plus || cfg.high == IdBound::Minus))
    {
      return Ok(Vec::new());
    }
    let floor = state.trim_floor;
    let high_before_floor = match cfg.high {
      IdBound::Included(id) => id < floor,
      IdBound::Excluded(id) => id <= floor,
      _ => false,
    };
    if high_before_floor {
      return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut seg_idx = 0_usize;
    let mut seg_cursor = None;
    let mut seed_li = Vec::new();
    if cfg.reverse {
      if cfg.high == IdBound::Plus {
        if let Some(last) = self.segment_last(ctx, main_version).await? {
          seed_li.push(last);
        }
      } else {
        let probe = match cfg.high {
          IdBound::Included(id) | IdBound::Excluded(id) => id,
          IdBound::Minus | IdBound::Plus => return Ok(Vec::new()),
        };
        match self.segment_predecessor(ctx, main_version, probe).await? {
          Some(hit) => seed_li.push(hit),
          // The upper bound lies below the first segment anchor.
          None => return Ok(Vec::new()),
        }
      }
    } else {
      let probe = match cfg.low {
        IdBound::Minus => None,
        IdBound::Included(id) => Some(id.max(floor)),
        IdBound::Excluded(id) => match id.succ() {
          Some(next) => Some(next.max(floor)),
          None => return Ok(Vec::new()),
        },
        IdBound::Plus => return Ok(Vec::new()),
      };
      if let Some(id) = probe
        && let Some(hit) = self.segment_predecessor(ctx, main_version, id).await?
      {
        seed_li.push(hit);
      }
    }
    if let Some((anchor, _)) = seed_li.first().copied() {
      seg_cursor = Some(anchor);
    }
    let mut seg_page = seed_li;
    loop {
      if seg_idx >= seg_page.len() {
        let page = if cfg.reverse {
          self
            .segment_page_before(ctx, main_version, seg_cursor, SEGMENT_SCAN_PAGE)
            .await?
        } else {
          self
            .segment_page_after(ctx, main_version, seg_cursor, SEGMENT_SCAN_PAGE)
            .await?
        };
        if page.is_empty() {
          break;
        }
        seg_cursor = page.last().map(|(anchor, _)| *anchor);
        seg_page = page;
        seg_idx = 0;
      }
      let Some((_, seg)) = seg_page.get(seg_idx) else {
        break;
      };
      let seg = *seg;
      seg_idx += 1;
      let remaining = cfg.count.saturating_sub(out.len());
      if remaining == 0 {
        break;
      }
      let page = self
        .segment_entry_page(ctx, seg, cfg, floor, remaining)
        .await?;
      out.extend(page);
      if out.len() >= cfg.count {
        break;
      }
    }
    Ok(out)
  }

  /// Reads one batch of entries, mapping each identifier to its owning segment.
  pub(crate) async fn stream_entry_hit_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    id_li: &[StreamId],
  ) -> Result<Vec<Option<EntryHit>>> {
    if id_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut order: Vec<(StreamId, usize)> = id_li
      .iter()
      .copied()
      .enumerate()
      .map(|(idx, id)| (id, idx))
      .collect();
    order.sort_unstable_by_key(|(id, _)| *id);
    let mut seg_page: Vec<(StreamId, SegmentMeta)> = Vec::new();
    let mut seg_idx = 0_usize;
    let mut seg_cursor = None;
    let mut hit_li: Vec<(usize, StreamId, StreamId, SegmentMeta)> = Vec::new();
    for (id, idx) in order {
      loop {
        if seg_idx >= seg_page.len() {
          let page = self
            .segment_page_after(ctx, main_version, seg_cursor, SEGMENT_SCAN_PAGE)
            .await?;
          if page.is_empty() {
            break;
          }
          seg_cursor = page.last().map(|(anchor, _)| *anchor);
          seg_page = page;
          seg_idx = 0;
        }
        let Some((anchor, meta)) = seg_page.get(seg_idx).copied() else {
          break;
        };
        if meta.max_id < id {
          seg_idx += 1;
          continue;
        }
        if anchor <= id {
          hit_li.push((idx, id, anchor, meta));
        }
        break;
      }
    }
    if hit_li.is_empty() {
      let slots: Vec<Option<EntryHit>> = (0..id_li.len()).map(|_| None).collect();
      return Ok(slots);
    }
    let key_li: Vec<Vec<u8>> = hit_li
      .iter()
      .map(|(_, id, _, meta)| entry_key(self.org_id(), self.phys_db(), meta.version, *id))
      .collect();
    let value_li = self.store.view_get_li(&ctx.view(), key_li).await?;
    let mut slots: Vec<Option<EntryHit>> = (0..id_li.len()).map(|_| None).collect();
    for ((idx, id, anchor, meta), raw) in hit_li.into_iter().zip(value_li) {
      if let Some(raw) = raw {
        let entry = self.entry_decode(id, &raw)?;
        if let Some(slot) = slots.get_mut(idx) {
          *slot = Some(EntryHit {
            entry,
            anchor,
            version: meta.version,
            meta,
          });
        }
      }
    }
    Ok(slots)
  }

  /// Reads one batch of entries, dropping identifiers whose segment or row is gone.
  pub(crate) async fn stream_entry_li(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    main_version: u64,
    id_li: &[StreamId],
  ) -> Result<Vec<Option<StreamEntry>>> {
    let hit_li = self.stream_entry_hit_li(ctx, main_version, id_li).await?;
    Ok(
      hit_li
        .into_iter()
        .map(|hit| hit.map(|hit| hit.entry))
        .collect(),
    )
  }
}
