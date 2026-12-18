//! Segmented precise stream trimming.
//!
//! Whole prefix segments are retired by enqueueing their version interval on
//! `SYS_VALKEY_GC`; only the boundary segment is rewritten page by page. An
//! exact `XTRIM` repeats bounded passes until its criterion is met, so one
//! foreground transaction never grows with the number of deleted entries.

use anydb_kv::KvClient;
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{StreamId, StreamState, TrimBy, TrimCfg},
  stream_segment::{SEGMENT_SCAN_PAGE, SegmentMeta},
};

/// Largest number of entry rows one approximate trimming call may delete.
pub(crate) const STREAM_TRIM_WORK_MAX: usize = 1 << 14;
/// Segments one trimming transaction may retire or rewrite.
///
/// A fixed small batch keeps each pass's descriptor, GC task, GC stamp and
/// sharded memory-accounting rows bounded regardless of the stream length,
/// while still amortising the per-transaction scan and GC finalisation cost.
const STREAM_TRIM_SEGMENT_BATCH: usize = 23;
/// Entry rows one trimming transaction may delete.
///
/// Together with the bounded sharded memory-accounting rows staged by the
/// store, this keeps one foreground prewrite under the transaction budget.
const STREAM_TRIM_DELETE_PAGE: usize = 256;

/// Outcome of one bounded trimming pass.
pub(crate) struct TrimPass {
  /// Entries removed by this pass.
  pub removed: u64,
  /// Approximate work window stopped before the criterion was met.
  pub exhausted: bool,
  /// Exact criterion still has work left for another bounded pass.
  pub pending: bool,
  /// Surviving newest segment descriptor after the pass.
  pub tail: Option<(StreamId, SegmentMeta)>,
}

/// Mutable state shared by the bounded trimming passes.
pub(crate) struct TrimWork<'a, 'b, B: KvClient + 'static> {
  /// Transaction accumulating one bounded pass.
  pub(crate) ctx: &'a mut TxnCtx<'b, B>,
  /// Main stream metadata version.
  pub(crate) main_version: u64,
  /// Stream metadata row being rewritten.
  pub(crate) meta: &'a mut ValkeyMeta,
  /// Decoded stream extension being updated.
  pub(crate) state: &'a mut StreamState,
  /// Current tail descriptor, loaded only when the caller needs it.
  pub(crate) tail: Option<(StreamId, SegmentMeta)>,
  /// Whether the pass loads the newest segment descriptor.
  pub(crate) need_tail: bool,
}

impl<'a, 'b, B: KvClient + 'static> TrimWork<'a, 'b, B> {
  /// Builds one trimming context around a loaded stream.
  pub(crate) fn new(
    ctx: &'a mut TxnCtx<'b, B>,
    meta: &'a mut ValkeyMeta,
    state: &'a mut StreamState,
    need_tail: bool,
  ) -> Self {
    let main_version = meta.version;
    Self {
      ctx,
      main_version,
      meta,
      state,
      tail: None,
      need_tail,
    }
  }
}

/// Advances a logical trim floor past one deleted identifier.
fn floor_after(id: StreamId) -> StreamId {
  match id.succ() {
    Some(next) => next,
    None => StreamId::MAX,
  }
}

fn tail_update(
  tail: &mut Option<(StreamId, SegmentMeta)>,
  anchor: StreamId,
  value: Option<SegmentMeta>,
) {
  if tail.as_ref().is_some_and(|(current, _)| *current == anchor) {
    *tail = value.map(|meta| (anchor, meta));
  }
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// Subtracts a removed count from the exact metadata length.
  fn trim_dec_len(&self, meta: &mut ValkeyMeta, cnt: u64) -> Result<()> {
    let dec = i64::try_from(cnt).map_err(|_| Error::BadCount)?;
    meta.exact_len = meta.exact_len.saturating_sub(dec);
    Ok(())
  }

  /// Records one retired segment as removed from the stream.
  fn trim_retire_count(&self, work: &mut TrimWork<'_, '_, B>, seg: SegmentMeta) -> Result<u64> {
    self.trim_dec_len(work.meta, seg.count)?;
    work.state.max_deleted_id = work.state.max_deleted_id.max(seg.max_id);
    work.state.trim_floor = work.state.trim_floor.max(floor_after(seg.max_id));
    Ok(seg.count)
  }

  /// Deletes one ordered identifier slice from a segment and updates counters.
  fn trim_delete_id_slice(
    &self,
    work: &mut TrimWork<'_, '_, B>,
    id_li: &[StreamId],
    seg: &mut SegmentMeta,
  ) -> Result<u64> {
    for id in id_li {
      self.stream_delete_entry(work.ctx, seg.version, *id);
      seg.count = seg.count.saturating_sub(1);
      work.state.max_deleted_id = work.state.max_deleted_id.max(*id);
      work.state.trim_floor = work.state.trim_floor.max(floor_after(*id));
    }
    let cnt = u64::try_from(id_li.len()).map_err(|_| Error::BadCount)?;
    self.trim_dec_len(work.meta, cnt)?;
    Ok(cnt)
  }

  /// Deletes up to `take` oldest live rows of one segment.
  async fn trim_delete_page(
    &self,
    work: &mut TrimWork<'_, '_, B>,
    take: usize,
    seg: &mut SegmentMeta,
  ) -> Result<u64> {
    if take == 0 {
      return Ok(0);
    }
    let floor = work.state.trim_floor;
    let id_li = self
      .segment_id_li(work.ctx, seg.version, floor, take)
      .await?;
    self.trim_delete_id_slice(work, &id_li, seg)
  }

  /// Runs one bounded trimming pass under `cfg`.
  pub(crate) async fn stream_trim_pass(
    &self,
    work: &mut TrimWork<'_, '_, B>,
    cfg: &TrimCfg,
  ) -> Result<TrimPass> {
    if !cfg.approx && cfg.limit.is_some() {
      return Err(Error::BadOption);
    }
    let tail = if work.need_tail {
      self.segment_last(work.ctx, work.main_version).await?
    } else {
      None
    };
    work.tail = tail;
    let budget_opt = if cfg.approx {
      let limit = match cfg.limit {
        Some(0) | None => STREAM_TRIM_WORK_MAX,
        Some(limit) => limit.min(STREAM_TRIM_WORK_MAX),
      };
      Some(limit)
    } else {
      None
    };
    match cfg.by {
      TrimBy::MaxLen(max) => self.trim_maxlen_pass(work, max, budget_opt).await,
      TrimBy::MinId(min) => self.trim_minid_pass(work, min, budget_opt).await,
    }
  }

  async fn trim_maxlen_pass(
    &self,
    work: &mut TrimWork<'_, '_, B>,
    max: u64,
    budget_opt: Option<usize>,
  ) -> Result<TrimPass> {
    let live = u64::try_from(work.meta.exact_len).map_err(|_| Error::CorruptStream)?;
    let target = live.saturating_sub(max);
    if target == 0 {
      return Ok(TrimPass {
        removed: 0,
        exhausted: false,
        pending: false,
        tail: work.tail,
      });
    }
    let mut budget = match budget_opt {
      Some(limit) => limit,
      None => usize::MAX,
    };
    let mut removed = 0_u64;
    let mut exhausted = false;
    let mut pending = false;
    let mut touched = 0_usize;
    let mut seg_page: Vec<(StreamId, SegmentMeta)> = Vec::new();
    let mut seg_idx = 0_usize;
    let mut seg_cursor = None;
    loop {
      if seg_idx >= seg_page.len() {
        let page = self
          .segment_page_after(work.ctx, work.main_version, seg_cursor, SEGMENT_SCAN_PAGE)
          .await?;
        if page.is_empty() {
          break;
        }
        seg_cursor = page.last().map(|(anchor, _)| *anchor);
        seg_page = page;
        seg_idx = 0;
      }
      let Some((anchor, mut seg)) = seg_page.get(seg_idx).copied() else {
        break;
      };
      seg_idx += 1;
      if seg.count == 0 {
        self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
        tail_update(&mut work.tail, anchor, None);
        touched = touched.saturating_add(1);
        if touched >= STREAM_TRIM_SEGMENT_BATCH {
          if removed < target {
            if budget_opt.is_some() && budget == 0 {
              exhausted = true;
            } else {
              pending = true;
            }
          }
          break;
        }
        continue;
      }
      let remaining_target = target.saturating_sub(removed);
      if remaining_target == 0 {
        break;
      }
      let can_retire = seg.count <= remaining_target
        && budget_opt.is_none_or(|_| u64::try_from(budget).is_ok_and(|b| seg.count <= b));
      if can_retire {
        self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
        let cnt = self.trim_retire_count(work, seg)?;
        removed = removed.saturating_add(cnt);
        tail_update(&mut work.tail, anchor, None);
        touched = touched.saturating_add(1);
        if budget_opt.is_some() {
          budget = budget.saturating_sub(usize::try_from(cnt).map_err(|_| Error::BadCount)?);
          if removed >= target {
            break;
          }
          if budget == 0 {
            exhausted = true;
            break;
          }
          if touched >= STREAM_TRIM_SEGMENT_BATCH {
            pending = true;
            break;
          }
          continue;
        }
        if removed >= target {
          break;
        }
        if touched >= STREAM_TRIM_SEGMENT_BATCH {
          pending = true;
          break;
        }
        continue;
      }
      let remaining_target = target.saturating_sub(removed);
      if touched > 0 {
        if removed < target {
          pending = true;
        }
        break;
      }
      let mut take =
        usize::try_from(remaining_target.min(seg.count)).map_err(|_| Error::BadCount)?;
      take = match budget_opt {
        Some(_) => take.min(budget),
        None => take,
      };
      take = take.min(STREAM_TRIM_DELETE_PAGE);
      if take == 0 {
        exhausted = budget_opt.is_some();
        break;
      }
      let actual = self.trim_delete_page(work, take, &mut seg).await?;
      if actual == 0 {
        break;
      }
      removed = removed.saturating_add(actual);
      if seg.count > 0 {
        self.segment_put(work.ctx, work.main_version, anchor, &seg);
        tail_update(&mut work.tail, anchor, Some(seg));
      } else {
        self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
        tail_update(&mut work.tail, anchor, None);
      }
      touched = touched.saturating_add(1);
      if budget_opt.is_some() {
        let used = usize::try_from(actual).map_err(|_| Error::BadCount)?;
        budget = budget.saturating_sub(used);
        if removed >= target {
          break;
        }
        if budget == 0 {
          exhausted = true;
          break;
        }
        if touched >= STREAM_TRIM_SEGMENT_BATCH || take == STREAM_TRIM_DELETE_PAGE {
          pending = true;
          break;
        }
        continue;
      }
      if removed >= target {
        break;
      }
      if usize::try_from(actual).map_err(|_| Error::BadCount)? < take {
        break;
      }
      if touched >= STREAM_TRIM_SEGMENT_BATCH || take == STREAM_TRIM_DELETE_PAGE {
        pending = true;
        break;
      }
    }
    Ok(TrimPass {
      removed,
      exhausted,
      pending,
      tail: work.tail,
    })
  }

  async fn trim_minid_pass(
    &self,
    work: &mut TrimWork<'_, '_, B>,
    min: StreamId,
    budget_opt: Option<usize>,
  ) -> Result<TrimPass> {
    if work.state.trim_floor >= min {
      return Ok(TrimPass {
        removed: 0,
        exhausted: false,
        pending: false,
        tail: work.tail,
      });
    }
    let mut budget = match budget_opt {
      Some(limit) => limit,
      None => usize::MAX,
    };
    let mut removed = 0_u64;
    let mut exhausted = false;
    let mut pending = false;
    let mut touched = 0_usize;
    let mut seg_page: Vec<(StreamId, SegmentMeta)> = Vec::new();
    let mut seg_idx = 0_usize;
    let mut seg_cursor = None;
    loop {
      if seg_idx >= seg_page.len() {
        let page = self
          .segment_page_after(work.ctx, work.main_version, seg_cursor, SEGMENT_SCAN_PAGE)
          .await?;
        if page.is_empty() {
          break;
        }
        seg_cursor = page.last().map(|(anchor, _)| *anchor);
        seg_page = page;
        seg_idx = 0;
      }
      let Some((anchor, mut seg)) = seg_page.get(seg_idx).copied() else {
        break;
      };
      seg_idx += 1;
      if seg.count == 0 {
        self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
        tail_update(&mut work.tail, anchor, None);
        touched = touched.saturating_add(1);
        if touched >= STREAM_TRIM_SEGMENT_BATCH {
          if budget_opt.is_some() && budget == 0 {
            exhausted = true;
          } else {
            pending = true;
          }
          break;
        }
        continue;
      }
      if seg.max_id < min {
        let fits =
          budget_opt.is_none_or(|_| u64::try_from(budget).is_ok_and(|budget| seg.count <= budget));
        if fits {
          self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
          let cnt = self.trim_retire_count(work, seg)?;
          removed = removed.saturating_add(cnt);
          tail_update(&mut work.tail, anchor, None);
          touched = touched.saturating_add(1);
          if budget_opt.is_some() {
            budget = budget.saturating_sub(usize::try_from(cnt).map_err(|_| Error::BadCount)?);
            if budget == 0 {
              exhausted = true;
              break;
            }
            if touched >= STREAM_TRIM_SEGMENT_BATCH {
              pending = true;
              break;
            }
            continue;
          }
          if work.state.trim_floor >= min {
            break;
          }
          if touched >= STREAM_TRIM_SEGMENT_BATCH {
            pending = true;
            break;
          }
          continue;
        }
        if touched > 0 {
          pending = true;
          break;
        }
        let take = budget.min(STREAM_TRIM_DELETE_PAGE);
        if take == 0 {
          exhausted = true;
          break;
        }
        let actual = self.trim_delete_page(work, take, &mut seg).await?;
        if actual == 0 {
          break;
        }
        removed = removed.saturating_add(actual);
        if seg.count > 0 {
          self.segment_put(work.ctx, work.main_version, anchor, &seg);
          tail_update(&mut work.tail, anchor, Some(seg));
        } else {
          self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
          tail_update(&mut work.tail, anchor, None);
        }
        touched = touched.saturating_add(1);
        let used = usize::try_from(actual).map_err(|_| Error::BadCount)?;
        budget = budget.saturating_sub(used);
        if budget == 0 {
          exhausted = true;
          break;
        }
        if touched >= STREAM_TRIM_SEGMENT_BATCH || take == STREAM_TRIM_DELETE_PAGE {
          pending = true;
          break;
        }
        continue;
      }
      if touched > 0 {
        pending = true;
        break;
      }
      let exact_page = budget_opt.is_none();
      let scan_limit = if exact_page {
        usize::try_from(seg.count.min(STREAM_TRIM_DELETE_PAGE as u64))
          .map_err(|_| Error::BadCount)?
      } else {
        let budget_cnt = u64::try_from(budget).map_err(|_| Error::BadCount)?;
        usize::try_from(
          seg
            .count
            .min(budget_cnt)
            .min(STREAM_TRIM_DELETE_PAGE as u64),
        )
        .map_err(|_| Error::BadCount)?
      };
      let floor = work.state.trim_floor;
      let id_li = self
        .segment_id_li(work.ctx, seg.version, floor, scan_limit)
        .await?;
      if id_li.is_empty() {
        return Err(Error::CorruptStream);
      }
      let removable = id_li.iter().take_while(|id| **id < min).count();
      let scanned_all = u64::try_from(id_li.len()).map_err(|_| Error::BadCount)? == seg.count;
      if budget_opt.is_some() {
        if scanned_all && removable == id_li.len() {
          if u64::try_from(budget).is_ok_and(|budget| seg.count <= budget) {
            self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
            let cnt = self.trim_retire_count(work, seg)?;
            removed = removed.saturating_add(cnt);
            tail_update(&mut work.tail, anchor, None);
            budget = budget.saturating_sub(usize::try_from(cnt).map_err(|_| Error::BadCount)?);
            if budget == 0 {
              exhausted = true;
            } else if work.state.trim_floor < min {
              pending = true;
            }
            break;
          }
          let take = budget.min(removable);
          let actual = self.trim_delete_id_slice(work, &id_li[..take], &mut seg)?;
          removed = removed.saturating_add(actual);
          if seg.count > 0 {
            self.segment_put(work.ctx, work.main_version, anchor, &seg);
            tail_update(&mut work.tail, anchor, Some(seg));
          } else {
            self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
            tail_update(&mut work.tail, anchor, None);
          }
          budget = budget.saturating_sub(usize::try_from(actual).map_err(|_| Error::BadCount)?);
          if budget == 0 {
            exhausted = true;
          } else if work.state.trim_floor < min {
            pending = true;
          }
          break;
        }
        if removable == 0 {
          exhausted = false;
          break;
        }
        let take = removable.min(budget);
        let actual = self.trim_delete_id_slice(work, &id_li[..take], &mut seg)?;
        removed = removed.saturating_add(actual);
        if seg.count > 0 {
          self.segment_put(work.ctx, work.main_version, anchor, &seg);
          tail_update(&mut work.tail, anchor, Some(seg));
        } else {
          self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
          tail_update(&mut work.tail, anchor, None);
        }
        let used = usize::try_from(actual).map_err(|_| Error::BadCount)?;
        budget = budget.saturating_sub(used);
        if budget == 0 {
          exhausted = true;
          break;
        }
        if removable == id_li.len() && (!scanned_all || work.state.trim_floor < min) {
          pending = true;
          break;
        }
        break;
      }
      if scanned_all && removable == id_li.len() {
        self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
        let cnt = self.trim_retire_count(work, seg)?;
        removed = removed.saturating_add(cnt);
        tail_update(&mut work.tail, anchor, None);
        if work.state.trim_floor < min {
          pending = true;
        }
        break;
      }
      if removable == 0 {
        break;
      }
      let actual = self.trim_delete_id_slice(work, &id_li[..removable], &mut seg)?;
      removed = removed.saturating_add(actual);
      if seg.count > 0 {
        self.segment_put(work.ctx, work.main_version, anchor, &seg);
        tail_update(&mut work.tail, anchor, Some(seg));
      } else {
        self.segment_retire(work.ctx, work.main_version, anchor, seg.version)?;
        tail_update(&mut work.tail, anchor, None);
      }
      if removable == id_li.len() {
        if work.state.trim_floor >= min {
          break;
        }
        if !scanned_all || touched >= STREAM_TRIM_SEGMENT_BATCH {
          pending = true;
        }
      }
      break;
    }
    Ok(TrimPass {
      removed,
      exhausted,
      pending,
      tail: work.tail,
    })
  }
}
