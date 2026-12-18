//! `BITOP` over unified string chunks.
//!
//! Because a bitmap is a string, sources may be written by `SET` and a result
//! may be read by `GET`. Source metadata rows are loaded in byte-bounded
//! batches and source chunks are fetched through byte-bounded windows that
//! merge consecutive chunks, so a round trip covers many rows without unbounded
//! probe buffers. Results larger than one chunk are written into an invisible
//! new version in bounded transaction flushes and published by the final
//! metadata commit; the final output chunk is always written even when zero so
//! CDC `SETRANGE` replay reaches `exact_len`. A failed publication queues the
//! unpublished version for lazy `SYS_VALKEY_GC`. Sources are read before the
//! destination is replaced, so `BITOP ... dst dst other` keeps working.

use core::{mem::take, result::Result as CoreResult};

use anydb_kv::{KvClient, MutationEntry, ReadMode, TiKvTxn};
use ihash::{HashMap, HashMapExt};

use crate::{
  Error, HLL_DENSE_BYTES, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore, ValkeyType,
  bitmap::BitOp,
  encode_meta,
  key::{PROBE_BYTE_MAX, PROBE_ROW_MAX, STRING_CHUNK_BYTES, STRING_MAX_BYTES, chunk_key},
  meta::{META_HEADER_LEN, STRING_ENC_CHUNKED, STRING_ENC_INLINE},
  store::View,
};

/// Maximum chunk rows fetched by one chunk probe request.
const BITMAP_PROBE_CHUNK_MAX: usize = PROBE_BYTE_MAX / STRING_CHUNK_BYTES;
/// Worst-case frame overhead added to one metadata row before its payload.
const META_FRAME_OVERHEAD: usize = 32;
/// Maximum output bytes computed by one streaming window.
const BITMAP_WINDOW_BYTE_MAX: usize = 1 << 20;
/// Maximum staged mutation bytes before one transaction flush.
const BITMAP_FLUSH_BYTE_MAX: usize = 1 << 20;

/// Storage form of one decoded `BITOP` source.
#[derive(Clone, Copy)]
enum SourceBody {
  /// Missing key, contributing zero bytes.
  Missing,
  /// Index of the inline payload in [`BitOpPlan::inline_li`].
  Inline(usize),
  /// Chunked source version and its stored chunk count.
  Chunked {
    /// Container version owning the chunk rows.
    version: u64,
    /// Number of chunk rows derived from the logical length.
    chunk_cnt: usize,
  },
}

/// One source of a `BITOP` combination.
#[derive(Clone, Copy)]
struct Source {
  /// Logical byte length.
  len: usize,
  /// Source storage form.
  body: SourceBody,
}

/// Borrowed source descriptors and their unique inline payloads.
#[derive(Clone, Copy)]
struct SourceSet<'a> {
  /// Combination applied to every source byte.
  op: BitOp,
  /// Per-source storage descriptors.
  src_plan_li: &'a [Source],
  /// Unique inline payloads indexed by [`SourceBody::Inline`].
  inline_li: &'a [Vec<u8>],
}

/// Loaded metadata plan of one `BITOP` command.
struct BitOpPlan {
  /// Live or expired destination metadata retained for version GC.
  old_dst: Option<ValkeyMeta>,
  /// Source plan in the original `src_li` order.
  src_plan_li: Vec<Source>,
  /// Unique inline payloads indexed by [`SourceBody::Inline`].
  inline_li: Vec<Vec<u8>>,
  /// Maximum logical source length.
  max_len: usize,
}

/// Deduplicated metadata key references and flat per-source position table.
struct BitOpKeyRef<'a> {
  /// Unique key references in first-appearance order.
  key_li: Vec<&'a [u8]>,
  /// Offset in `pos_li` for every unique key, plus the final total.
  key_off_li: Vec<usize>,
  /// Source positions grouped by unique key in source order.
  pos_li: Vec<usize>,
}

/// One fetched source chunk mapped to its slice of the output window.
struct ChunkRow {
  /// Offset of the output chunk inside the current window.
  out_idx: usize,
  /// Expected stored chunk byte length.
  len: usize,
}

/// Consecutive chunk index range of one streaming output window.
struct ChunkWindow {
  /// First output chunk of the window.
  start: usize,
  /// Exclusive end output chunk of the window.
  end: usize,
}

/// Publication target metadata of one streamed bitmap version.
struct BitOpTarget<'a> {
  /// Fresh version that receives the chunk rows.
  version: u64,
  /// Total logical output length in bytes.
  max_len: usize,
  /// Metadata key chosen as the transaction primary.
  meta_key: &'a [u8],
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `BITOP`: combines sources into `dst` and returns its byte length.
  pub async fn bit_op(&self, op: BitOp, dst: &[u8], src_li: &[Vec<u8>]) -> Result<u64> {
    self.bit_op_with_hook(op, dst, src_li, &NoHook).await
  }

  /// `BITOP` with a secondary-index hook running in the same transaction.
  ///
  /// The hook error bounds match the streamed set store path; custom hook
  /// error variants are preserved unless reclaiming an unpublished version
  /// must fold the original error into [`Error::Cleanup`].
  pub async fn bit_op_with_hook<H, E>(
    &self,
    op: BitOp,
    dst: &[u8],
    src_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error> + Into<Error>,
    E: From<Error> + From<H::Error>,
  {
    if src_li.is_empty() || (op == BitOp::Not && src_li.len() != 1) {
      return Err(Error::BadOption.into());
    }
    let mut txn = self.begin_txn().await?;
    let view = View::Snapshot {
      ts: txn.start_ts(),
      mode: ReadMode::Leader,
    };
    let key_ref = bit_op_key_ref_li(dst, src_li);
    let mut cleanup_li = Vec::new();
    let BitOpPlan {
      old_dst,
      src_plan_li,
      inline_li,
      max_len,
    } = self
      .bit_op_load_plan(&view, dst, &key_ref, &mut cleanup_li)
      .await?;
    if let Some(meta) = old_dst.as_ref() {
      let meta_key = self.meta_key_of(dst);
      self.record_meta_fact(txn.start_ts(), &meta_key, meta)?;
    }
    if max_len > STRING_MAX_BYTES {
      return Err(Error::TooLarge.into());
    }
    if max_len == 0 {
      let mut final_li = Vec::with_capacity(cleanup_li.len().saturating_add(4));
      match old_dst.as_ref() {
        Some(meta) => self.push_drop(dst, meta, &mut final_li).await?,
        None if !cleanup_li.is_empty() => {
          final_li.push(MutationEntry::delete(&self.meta_key_of(dst)));
        }
        None => {}
      }
      final_li.append(&mut cleanup_li);
      self
        .finish_txn_with_hook(txn, final_li, &[dst], hook)
        .await?;
      return Ok(0);
    }
    let version = self.next_version(&txn, old_dst.as_ref()).await?;
    let total_chunk = max_len.div_ceil(STRING_CHUNK_BYTES);
    let source_set = SourceSet {
      op,
      src_plan_li: &src_plan_li,
      inline_li: &inline_li,
    };
    if total_chunk == 1 {
      let out_li = self
        .bit_op_window(&view, source_set, ChunkWindow { start: 0, end: 1 }, max_len)
        .await?;
      let out = out_li.into_iter().next().ok_or(Error::CorruptChunk)?;
      let next = ValkeyMeta {
        kind: ValkeyType::String,
        version,
        expire_at_ms: 0,
        encoding: STRING_ENC_INLINE,
        len_mode: 0,
        exact_len: i64::try_from(max_len).map_err(|_| Error::TooLarge)?,
        ext_header: out,
      };
      let mut final_li = Vec::with_capacity(cleanup_li.len().saturating_add(4));
      self.push_meta(dst, &next, &mut final_li)?;
      if let Some(old) = old_dst.as_ref() {
        self.push_gc(old, &mut final_li).await?;
      }
      final_li.append(&mut cleanup_li);
      self
        .finish_txn_with_hook(txn, final_li, &[dst], hook)
        .await?;
      return Ok(u64::try_from(max_len).map_err(|_| Error::TooLarge)?);
    }
    let meta_key = self.meta_key_of(dst);
    // A cancelled streaming future drops `txn`; `TiKvTxn::Drop` rolls back
    // every key recorded by the pipelined flushes, and a flushed row is only
    // an uncommitted lock, so no unpublished row survives without a GC task.
    // Explicit reclamation stays on returned errors; cancellation during the
    // final commit must not reclaim because the commit may have landed.
    let mut written = false;
    if let Err(err) = self
      .bit_op_write_chunks(
        &view,
        &mut txn,
        source_set,
        BitOpTarget {
          version,
          max_len,
          meta_key: &meta_key,
        },
        &mut written,
      )
      .await
    {
      let original = self
        .abort_unpublished_version_if_written(&mut txn, version, written, err)
        .await;
      return Err(E::from(original));
    }
    let final_li = match self
      .bit_op_final_li(&meta_key, version, max_len, old_dst.as_ref(), cleanup_li)
      .await
    {
      Ok(final_li) => final_li,
      Err(err) => {
        let original = self
          .abort_unpublished_version_if_written(&mut txn, version, written, err)
          .await;
        return Err(E::from(original));
      }
    };
    self
      .commit_published_version::<H, E>(txn, final_li, &[dst], version, hook)
      .await?;
    Ok(u64::try_from(max_len).map_err(|_| Error::TooLarge)?)
  }

  /// Builds one source from metadata, optionally moving its inline payload.
  async fn bit_op_source(
    &self,
    view: &View<'_, B>,
    meta: &mut ValkeyMeta,
    move_inline: bool,
    inline_li: &mut Vec<Vec<u8>>,
  ) -> Result<Source> {
    if meta.kind != ValkeyType::String {
      return Err(Error::WrongType);
    }
    let len = usize::try_from(meta.exact_len).map_err(|_| Error::CorruptMeta)?;
    let body = if meta.encoding_tag() == STRING_ENC_CHUNKED {
      SourceBody::Chunked {
        version: meta.version,
        chunk_cnt: len.div_ceil(STRING_CHUNK_BYTES),
      }
    } else if meta.encoding_tag() == STRING_ENC_INLINE {
      if len != meta.ext_header.len() {
        return Err(Error::CorruptMeta);
      }
      let bytes = if move_inline {
        take(&mut meta.ext_header)
      } else {
        meta.ext_header.clone()
      };
      push_inline(inline_li, bytes)
    } else {
      let bytes = self.read_value_view(view, meta).await?;
      push_inline(inline_li, bytes)
    };
    Ok(Source { len, body })
  }

  /// Computes one window of consecutive output chunks.
  async fn bit_op_window(
    &self,
    view: &View<'_, B>,
    sources: SourceSet<'_>,
    window: ChunkWindow,
    max_len: usize,
  ) -> Result<Vec<Vec<u8>>> {
    let op = sources.op;
    let mut out_li = Vec::with_capacity(window.end.saturating_sub(window.start));
    for chunk_idx in window.start..window.end {
      let offset = chunk_idx * STRING_CHUNK_BYTES;
      let chunk_len = (max_len - offset).min(STRING_CHUNK_BYTES);
      let init = if op == BitOp::And { 0xFF } else { 0 };
      out_li.push(vec![init; chunk_len]);
    }
    for src in sources.src_plan_li {
      match &src.body {
        SourceBody::Chunked { .. } => {}
        SourceBody::Inline(idx) => {
          let bytes = sources.inline_li.get(*idx).ok_or(Error::CorruptMeta)?;
          for (offset, out) in out_li.iter_mut().enumerate() {
            let chunk_idx = window.start + offset;
            let start = chunk_idx * STRING_CHUNK_BYTES;
            let src_slice: &[u8] = match bytes.get(start..) {
              Some(slice) => slice,
              None => &[],
            };
            apply_source(op, out, src_slice);
          }
        }
        SourceBody::Missing => {
          for out in &mut out_li {
            apply_source(op, out, &[]);
          }
        }
      }
    }
    if !sources
      .src_plan_li
      .iter()
      .any(|src| matches!(&src.body, SourceBody::Chunked { .. }))
    {
      return Ok(out_li);
    }
    let mut key_li: Vec<Vec<u8>> = Vec::new();
    let mut row_li: Vec<ChunkRow> = Vec::new();
    let mut probe_byte = 0_usize;
    let key_head_byte = self.keyspace.codec().prefix().len();
    for chunk_idx in window.start..window.end {
      let chunk_idx_u32 = u32::try_from(chunk_idx).map_err(|_| Error::TooLarge)?;
      let out_idx = chunk_idx - window.start;
      let offset = chunk_idx * STRING_CHUNK_BYTES;
      for src in sources.src_plan_li {
        let SourceBody::Chunked { version, chunk_cnt } = &src.body else {
          continue;
        };
        if chunk_idx >= *chunk_cnt {
          // A chunk past the source length contributes zero bytes, which
          // zeroes the remaining AND output instead of being skipped.
          let out = out_li.get_mut(out_idx).ok_or(Error::CorruptChunk)?;
          apply_source(op, out, &[]);
          continue;
        }
        let expected = src.len.saturating_sub(offset).min(STRING_CHUNK_BYTES);
        let key = chunk_key(self.org_id, self.phys_db.get(), *version, chunk_idx_u32);
        let cost = key_head_byte
          .saturating_add(key.len())
          .saturating_add(STRING_CHUNK_BYTES);
        if !key_li.is_empty()
          && (row_li.len() >= BITMAP_PROBE_CHUNK_MAX
            || probe_byte.saturating_add(cost) > PROBE_BYTE_MAX)
        {
          let batch_key_li = take(&mut key_li);
          let batch_row_li = take(&mut row_li);
          self
            .bit_op_apply_batch(view, op, &mut out_li, batch_key_li, batch_row_li)
            .await?;
          probe_byte = 0;
        }
        probe_byte = probe_byte.saturating_add(cost);
        key_li.push(key);
        row_li.push(ChunkRow {
          out_idx,
          len: expected,
        });
      }
    }
    if !key_li.is_empty() {
      self
        .bit_op_apply_batch(view, op, &mut out_li, key_li, row_li)
        .await?;
    }
    Ok(out_li)
  }

  /// Fetches one bounded row batch and applies each source chunk to its output.
  async fn bit_op_apply_batch(
    &self,
    view: &View<'_, B>,
    op: BitOp,
    out_li: &mut [Vec<u8>],
    key_li: Vec<Vec<u8>>,
    row_li: Vec<ChunkRow>,
  ) -> Result<()> {
    let value_li = self.view_get_li(view, key_li).await?;
    if value_li.len() != row_li.len() {
      return Err(Error::CorruptChunk);
    }
    for (row, value) in row_li.into_iter().zip(value_li) {
      let out = out_li.get_mut(row.out_idx).ok_or(Error::CorruptChunk)?;
      match value {
        Some(raw) => {
          if raw.len() != row.len {
            return Err(Error::CorruptChunk);
          }
          apply_source(op, out, &raw);
        }
        None => apply_source(op, out, &[]),
      }
    }
    Ok(())
  }

  /// Writes every non-zero chunk of the fresh target version in bounded
  /// transaction flushes without publishing its metadata row.
  async fn bit_op_write_chunks(
    &self,
    view: &View<'_, B>,
    txn: &mut TiKvTxn<B>,
    sources: SourceSet<'_>,
    target: BitOpTarget<'_>,
    written: &mut bool,
  ) -> Result<()> {
    let total_chunk = target.max_len.div_ceil(STRING_CHUNK_BYTES);
    let window_chunk_cnt = (BITMAP_WINDOW_BYTE_MAX / STRING_CHUNK_BYTES).max(1);
    let mut pending_li: Vec<MutationEntry> = Vec::new();
    let mut pending_byte = 0_usize;
    let mut win_start = 0_usize;
    while win_start < total_chunk {
      let win_end = (win_start + window_chunk_cnt).min(total_chunk);
      let out_li = self
        .bit_op_window(
          view,
          sources,
          ChunkWindow {
            start: win_start,
            end: win_end,
          },
          target.max_len,
        )
        .await?;
      for (offset, out) in out_li.into_iter().enumerate() {
        let chunk_pos = win_start + offset;
        let is_tail = chunk_pos + 1 == total_chunk;
        if !is_tail && out.iter().all(|byte| *byte == 0) {
          // `next_version` allocates a fresh TSO interval above every old
          // metadata version, so no stale row exists under `version` and an
          // all-zero middle output chunk needs no tombstone. The tail chunk
          // is kept even when zero so CDC replay extends the value to
          // `exact_len`.
          continue;
        }
        let chunk_idx = u32::try_from(chunk_pos).map_err(|_| Error::TooLarge)?;
        let row_key = chunk_key(self.org_id, self.phys_db.get(), target.version, chunk_idx);
        let mutation_byte = row_key.len().saturating_add(out.len());
        if !pending_li.is_empty()
          && pending_byte.saturating_add(mutation_byte) > BITMAP_FLUSH_BYTE_MAX
        {
          self
            .stream_flush_batch_tracked(txn, target.meta_key, take(&mut pending_li), written)
            .await?;
          pending_byte = 0;
        }
        pending_byte = pending_byte.saturating_add(mutation_byte);
        pending_li.push(MutationEntry::put(&row_key, &out));
      }
      win_start = win_end;
    }
    if !pending_li.is_empty() {
      self
        .stream_flush_batch_tracked(txn, target.meta_key, pending_li, written)
        .await?;
    }
    Ok(())
  }

  /// Loads source metadata in byte-bounded batches and builds the source plan.
  ///
  /// Metadata keys are built only for the current batch and that batch is
  /// converted into source-plan slots before the next request, so long keys and
  /// inline metadata values are never held as three full copies at once. Every
  /// unread key keeps reserving the worst-case inline metadata payload plus
  /// frame overhead, so small rows observed early cannot widen a later probe
  /// over large inline rows beyond the byte budget.
  async fn bit_op_load_plan(
    &self,
    view: &View<'_, B>,
    dst: &[u8],
    key_ref: &BitOpKeyRef<'_>,
    cleanup_li: &mut Vec<MutationEntry>,
  ) -> Result<BitOpPlan> {
    let key_li = key_ref.key_li.as_slice();
    let key_off_li = key_ref.key_off_li.as_slice();
    let pos_li = key_ref.pos_li.as_slice();
    let value_bound = META_HEADER_LEN
      .saturating_add(META_FRAME_OVERHEAD)
      .saturating_add(
        self
          .inline_max_byte()
          .max(STRING_CHUNK_BYTES)
          .max(HLL_DENSE_BYTES),
      );
    let key_head_byte = self.keyspace.codec().prefix().len();
    let src_cnt = pos_li.len();
    let mut inline_li = Vec::new();
    let mut src_plan_li = vec![
      Source {
        len: 0,
        body: SourceBody::Missing,
      };
      src_cnt
    ];
    let mut dst_live = None;
    let mut expired_dst = None;
    let mut max_len = 0_usize;
    let mut start = 0_usize;
    while start < key_li.len() {
      let mut end = start;
      let mut byte_cnt = 0_usize;
      let mut meta_key_li = Vec::new();
      while end < key_li.len() && end - start < PROBE_ROW_MAX {
        let meta_key = self.meta_key_of(key_li[end]);
        let cost = key_head_byte
          .saturating_add(meta_key.len())
          .saturating_add(value_bound);
        let next_byte = byte_cnt.saturating_add(cost);
        if end > start && next_byte > PROBE_BYTE_MAX {
          break;
        }
        byte_cnt = next_byte;
        meta_key_li.push(meta_key);
        end += 1;
      }
      let (mut batch_meta, batch_expired) = self
        .load_meta_view_by_meta_key(view, &key_li[start..end], meta_key_li)
        .await?;
      for (expired_key, meta) in batch_expired {
        if expired_key.as_slice() == dst {
          expired_dst = Some(meta);
          continue;
        }
        self.push_drop(&expired_key, &meta, cleanup_li).await?;
      }
      for (offset, slot) in batch_meta.iter_mut().enumerate() {
        let key_idx = start + offset;
        let pos_start = *key_off_li.get(key_idx).ok_or(Error::CorruptMeta)?;
        let pos_end = *key_off_li
          .get(key_idx.saturating_add(1))
          .ok_or(Error::CorruptMeta)?;
        let key_pos_li = pos_li.get(pos_start..pos_end).ok_or(Error::CorruptMeta)?;
        if key_idx == 0 {
          let Some(meta) = slot.as_mut() else {
            continue;
          };
          if key_pos_li.is_empty() {
            dst_live = slot.take();
            continue;
          }
          let source = self
            .bit_op_source(view, meta, false, &mut inline_li)
            .await?;
          dst_live = slot.take();
          max_len = max_len.max(source.len);
          fill_source(&mut src_plan_li, key_pos_li, source)?;
          continue;
        }
        if key_pos_li.is_empty() {
          continue;
        }
        let Some(meta) = slot.as_mut() else {
          continue;
        };
        let source = self.bit_op_source(view, meta, true, &mut inline_li).await?;
        max_len = max_len.max(source.len);
        fill_source(&mut src_plan_li, key_pos_li, source)?;
      }
      start = end;
    }
    Ok(BitOpPlan {
      old_dst: dst_live.or(expired_dst),
      src_plan_li,
      inline_li,
      max_len,
    })
  }

  /// Builds the final publication batch of the streamed target version.
  async fn bit_op_final_li(
    &self,
    meta_key: &[u8],
    version: u64,
    max_len: usize,
    old_dst: Option<&ValkeyMeta>,
    mut cleanup_li: Vec<MutationEntry>,
  ) -> Result<Vec<MutationEntry>> {
    let meta = ValkeyMeta {
      kind: ValkeyType::String,
      version,
      expire_at_ms: 0,
      encoding: STRING_ENC_CHUNKED,
      len_mode: 0,
      exact_len: i64::try_from(max_len).map_err(|_| Error::TooLarge)?,
      ext_header: Vec::new(),
    };
    let meta_value = encode_meta(&meta)?;
    let mut final_li = Vec::with_capacity(cleanup_li.len().saturating_add(2));
    final_li.push(MutationEntry::put(meta_key, &meta_value));
    if let Some(old) = old_dst {
      self.push_gc(old, &mut final_li).await?;
    }
    final_li.append(&mut cleanup_li);
    Ok(final_li)
  }
}

/// Builds the deduplicated metadata key references and flat source position table.
fn bit_op_key_ref_li<'a>(dst: &'a [u8], src_li: &'a [Vec<u8>]) -> BitOpKeyRef<'a> {
  let mut key_pos: HashMap<&'a [u8], usize> =
    HashMap::with_capacity(src_li.len().saturating_add(1));
  let mut key_li = Vec::with_capacity(src_li.len().saturating_add(1));
  key_li.push(dst);
  key_pos.insert(dst, 0);
  let mut src_idx_li = Vec::with_capacity(src_li.len());
  for src in src_li {
    let idx = if let Some(&idx) = key_pos.get(src.as_slice()) {
      idx
    } else {
      let idx = key_li.len();
      key_li.push(src.as_slice());
      key_pos.insert(src.as_slice(), idx);
      idx
    };
    src_idx_li.push(idx);
  }
  let mut key_off_li = vec![0_usize; key_li.len()];
  for &key_idx in &src_idx_li {
    key_off_li[key_idx] = key_off_li[key_idx].saturating_add(1);
  }
  let mut total = 0_usize;
  for off in &mut key_off_li {
    total = total.saturating_add(*off);
    *off = total;
  }
  let mut pos_li = vec![0_usize; total];
  for (pos, &key_idx) in src_idx_li.iter().enumerate().rev() {
    key_off_li[key_idx] = key_off_li[key_idx].saturating_sub(1);
    pos_li[key_off_li[key_idx]] = pos;
  }
  key_off_li.push(total);
  BitOpKeyRef {
    key_li,
    key_off_li,
    pos_li,
  }
}

/// Fills every source-plan slot that references one unique key.
fn fill_source(plan: &mut [Source], pos_li: &[usize], source: Source) -> Result<()> {
  for &pos in pos_li {
    *plan.get_mut(pos).ok_or(Error::CorruptMeta)? = source;
  }
  Ok(())
}

/// Stores one unique inline payload and returns its source body.
fn push_inline(inline_li: &mut Vec<Vec<u8>>, bytes: Vec<u8>) -> SourceBody {
  let idx = inline_li.len();
  inline_li.push(bytes);
  SourceBody::Inline(idx)
}

/// Applies one source byte slice to an output chunk, padding short sources with
/// zero bytes.
fn apply_source(op: BitOp, out: &mut [u8], src: &[u8]) {
  let len = out.len().min(src.len());
  match op {
    BitOp::And => {
      for (dst, val) in out[..len].iter_mut().zip(&src[..len]) {
        *dst &= *val;
      }
      out[len..].fill(0);
    }
    BitOp::Or => {
      for (dst, val) in out[..len].iter_mut().zip(&src[..len]) {
        *dst |= *val;
      }
    }
    BitOp::Xor => {
      for (dst, val) in out[..len].iter_mut().zip(&src[..len]) {
        *dst ^= *val;
      }
    }
    BitOp::Not => {
      for (dst, val) in out[..len].iter_mut().zip(&src[..len]) {
        *dst = !*val;
      }
      out[len..].fill(0xFF);
    }
  }
}
