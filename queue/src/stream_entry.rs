//! Ordered stream append, range, delete, trim, set-id and info commands.

use anydb_kv::KvClient;
use anydb_valkey_store::ValkeyMeta;
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{
    AddId, CONSUMER_INACTIVE_NONE, ConsumerInfo, GroupInfo, IdBound, StreamEntry, StreamId,
    StreamInfo, StreamState, TrimBy, TrimCfg, XAddCfg, check_count, unique_id_li,
    unique_id_li_bounded,
  },
  stream_segment::{EntryRangeCfg, STREAM_SEGMENT_ITEM_MAX, SegmentMeta},
  stream_trim::{STREAM_TRIM_WORK_MAX, TrimWork},
};

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `XADD`: appends one entry and returns its identifier.
  ///
  /// `NOMKSTREAM` leaves a missing key alone. Trimming runs inside the same
  /// transaction after the append and only ever touches one bounded window of
  /// oldest rows.
  pub async fn xadd(
    &self,
    key: &[u8],
    id: AddId,
    field_li: &[Vec<u8>],
    cfg: &XAddCfg,
  ) -> Result<Option<StreamId>> {
    if field_li.is_empty() || field_li.len() % 2 != 0 {
      return Err(Error::BadOption);
    }
    if field_li.len() > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      if cfg.nomkstream {
        self.store.finish_txn(txn, mutation_li).await?;
        return Ok(None);
      }
      let version = self.alloc_version(&ctx, None).await?;
      let mut fresh = self.stream_new_meta(version);
      let id = resolve_add_id(id, StreamState::new().last_id, self.now_ms(&ctx.view()))?;
      let outcome = append_entry(self, &mut ctx, &mut fresh, id, field_li, cfg).await?;
      finish_add(self, &mut fresh, id)?;
      self.store.push_meta(key, &fresh, ctx.mutation_li)?;
      self.store.finish_txn(txn, mutation_li).await?;
      self
        .finish_add_trim(key, cfg, outcome.trim_pending, outcome.trim_removed)
        .await?;
      if outcome.added > 0 {
        self.dispatch_key_all(key)?;
      }
      return Ok(Some(id));
    };
    let state = self.stream_state(&meta)?;
    let id = resolve_add_id(id, state.last_id, self.now_ms(&ctx.view()))?;
    let outcome = append_entry(self, &mut ctx, &mut meta, id, field_li, cfg).await?;
    finish_add(self, &mut meta, id)?;
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.store.finish_txn(txn, mutation_li).await?;
    self
      .finish_add_trim(key, cfg, outcome.trim_pending, outcome.trim_removed)
      .await?;
    if outcome.added > 0 {
      self.dispatch_key_all(key)?;
    }
    Ok(Some(id))
  }

  /// Runs the remaining bounded exact trimming passes of one `XADD`.
  async fn finish_add_trim(
    &self,
    key: &[u8],
    cfg: &XAddCfg,
    pending: bool,
    removed: u64,
  ) -> Result<()> {
    if !pending {
      return Ok(());
    }
    let Some(trim) = &cfg.trim else {
      return Ok(());
    };
    self.trim_loop(key, trim, removed).await?;
    Ok(())
  }

  /// `XLEN`: number of live entries.
  pub async fn xlen(&self, key: &[u8]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.stream_load_meta(&mut ctx, key).await?;
    let len = match &meta {
      Some(meta) => u64::try_from(meta.exact_len).map_err(|_| Error::CorruptStream)?,
      None => 0,
    };
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(len)
  }

  /// `XRANGE`: entries inside one inclusive or exclusive identifier range.
  pub async fn xrange(
    &self,
    key: &[u8],
    start: IdBound,
    end: IdBound,
    count: Option<usize>,
  ) -> Result<Vec<StreamEntry>> {
    self.stream_range(key, start, end, count, false).await
  }

  /// `XREVRANGE`: entries inside one range in descending order.
  pub async fn xrevrange(
    &self,
    key: &[u8],
    start: IdBound,
    end: IdBound,
    count: Option<usize>,
  ) -> Result<Vec<StreamEntry>> {
    self.stream_range(key, end, start, count, true).await
  }

  /// `XDEL`: removes entries and returns the removed count.
  ///
  /// Identifiers are deduplicated once and their entry rows are prefetched in
  /// batches of at most `max_item_cnt` inside one transaction. Every chunk
  /// stages its deletes in the same write set and the metadata row is written
  /// once at the end, so a batch larger than the configured item budget either
  /// commits completely or leaves the stream untouched.
  pub async fn xdel(&self, key: &[u8], id_li: &[StreamId]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let unique_id_li = unique_id_li(id_li);
    let out = self
      .xdel_entries(&mut ctx, key, &mut meta, &unique_id_li)
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `XDEL` variant that rejects batches with more unique identifiers than
  /// the configured item budget.
  ///
  /// The server command path keeps the rejection contract while the queue API
  /// accepts larger batches by chunking inside one transaction.
  pub async fn xdel_bounded(&self, key: &[u8], id_li: &[StreamId]) -> Result<u64> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let meta = self.stream_load_meta(&mut ctx, key).await?;
    let unique_id_li = unique_id_li_bounded(id_li, self.cfg.max_item_cnt)?;
    let Some(mut meta) = meta else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(0);
    };
    let out = self
      .xdel_entries(&mut ctx, key, &mut meta, &unique_id_li)
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Applies deduplicated identifiers to one loaded stream in bounded chunks.
  async fn xdel_entries(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    key: &[u8],
    meta: &mut ValkeyMeta,
    id_li: &[StreamId],
  ) -> Result<u64> {
    let mut state = self.stream_state(meta)?;
    let mut removed = 0_u64;
    let mut seg_map: HashMap<StreamId, SegmentMeta> = HashMap::new();
    for chunk in id_li.chunks(self.cfg.max_item_cnt) {
      let hit_li = self.stream_entry_hit_li(ctx, meta.version, chunk).await?;
      for (id, hit) in chunk.iter().copied().zip(hit_li) {
        let Some(hit) = hit else {
          continue;
        };
        self.stream_delete_entry(ctx, hit.version, id);
        let seg = seg_map.entry(hit.anchor).or_insert(hit.meta);
        seg.count = seg.count.saturating_sub(1);
        if state.max_deleted_id < id {
          state.max_deleted_id = id;
        }
        removed = removed.saturating_add(1);
      }
    }
    for (anchor, seg) in seg_map {
      if seg.count == 0 {
        self.segment_retire(ctx, meta.version, anchor, seg.version)?;
      } else {
        self.segment_put(ctx, meta.version, anchor, &seg);
      }
    }
    if removed > 0 {
      let dec = i64::try_from(removed).map_err(|_| Error::BadCount)?;
      meta.exact_len = meta.exact_len.saturating_sub(dec);
      self.stream_set_state(meta, &state);
      self.store.push_meta(key, meta, ctx.mutation_li)?;
    }
    Ok(removed)
  }

  /// `XTRIM`: trims one stream under a bounded work window.
  pub async fn xtrim(&self, key: &[u8], cfg: &TrimCfg) -> Result<u64> {
    if !cfg.approx && cfg.limit.is_some() {
      return Err(Error::BadOption);
    }
    self.trim_loop(key, cfg, 0).await
  }

  /// Runs bounded trimming passes until the criterion or work budget is met.
  async fn trim_loop(&self, key: &[u8], cfg: &TrimCfg, already_removed: u64) -> Result<u64> {
    let mut total = 0_u64;
    let mut remaining = trim_work_limit(cfg).map(|limit| limit.saturating_sub(already_removed));
    loop {
      if remaining == Some(0) {
        break;
      }
      let txn = self.store.begin_txn().await?;
      let mut mutation_li = Vec::new();
      let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
      let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
        self.store.finish_txn(txn, mutation_li).await?;
        break;
      };
      let mut state = self.stream_state(&meta)?;
      let mut pass_cfg = *cfg;
      if let Some(limit) = remaining {
        pass_cfg.limit = Some(usize::try_from(limit).map_err(|_| Error::BadCount)?);
      }
      let pass = {
        let mut work = TrimWork::new(&mut ctx, &mut meta, &mut state, false);
        self.stream_trim_pass(&mut work, &pass_cfg).await?
      };
      let removed = pass.removed;
      if removed > 0 {
        self.stream_set_state(&mut meta, &state);
        self.store.push_meta(key, &meta, ctx.mutation_li)?;
      }
      self.store.finish_txn(txn, mutation_li).await?;
      total = total.saturating_add(removed);
      match &mut remaining {
        Some(limit) => {
          *limit = limit.saturating_sub(removed);
          if !pass.pending || *limit == 0 {
            break;
          }
        }
        None => {
          if !pass.pending {
            break;
          }
        }
      }
    }
    Ok(total)
  }

  /// `XSETID`: overrides the last generated identifier and its counters.
  pub async fn xsetid(
    &self,
    key: &[u8],
    id: StreamId,
    entries_added: Option<u64>,
    max_deleted_id: Option<StreamId>,
  ) -> Result<()> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(mut meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let mut state = self.stream_state(&meta)?;
    if let Some(max_deleted_id) = max_deleted_id
      && max_deleted_id > id
    {
      return Err(Error::InvalidId);
    }
    if id < state.max_deleted_id {
      return Err(Error::InvalidId);
    }
    if let Some(last) = self.stream_last_entry(&mut ctx, &meta, &state).await?
      && id < last.id
    {
      return Err(Error::InvalidId);
    }
    state.last_id = id;
    let next_id = match id.succ() {
      Some(next) => next,
      None => StreamId::MAX,
    };
    if state.trim_floor > next_id {
      state.trim_floor = next_id;
    }
    if let Some(entries_added) = entries_added {
      state.entries_added = entries_added;
    }
    if let Some(max_deleted_id) = max_deleted_id
      && max_deleted_id != StreamId::ZERO
    {
      state.max_deleted_id = max_deleted_id;
    }
    self.stream_set_state(&mut meta, &state);
    self.store.push_meta(key, &meta, ctx.mutation_li)?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(())
  }

  /// `XINFO STREAM`: metadata, tail state and live boundary entries.
  pub async fn xinfo_stream(&self, key: &[u8]) -> Result<StreamInfo> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let state = self.stream_state(&meta)?;
    let first = self.stream_first_entry(&mut ctx, &meta, &state).await?;
    let last = self.stream_last_entry(&mut ctx, &meta, &state).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(StreamInfo {
      len: u64::try_from(meta.exact_len).map_err(|_| Error::CorruptStream)?,
      first,
      last,
      last_id: state.last_id,
      max_deleted_id: state.max_deleted_id,
      entries_added: state.entries_added,
      group_cnt: state.group_cnt,
    })
  }

  /// `XINFO GROUPS`: every consumer group of one stream.
  pub async fn xinfo_groups(&self, key: &[u8]) -> Result<Vec<GroupInfo>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let state = self.stream_state(&meta)?;
    let group_li = self.group_scan(&mut ctx, meta.version).await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(
      group_li
        .into_iter()
        .map(|(name, group)| GroupInfo {
          name,
          consumer_cnt: group.consumer_cnt,
          pending: group.pel_cnt,
          last_delivered_id: group.last_id,
          entries_read: group.entries_read,
          lag: group_lag(group.entries_read, state.entries_added),
        })
        .collect(),
    )
  }

  /// `XINFO CONSUMERS`: every consumer of one group.
  pub async fn xinfo_consumers(&self, key: &[u8], group: &[u8]) -> Result<Vec<ConsumerInfo>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    let consumer_li = self.consumer_scan(&mut ctx, group_meta.version).await?;
    let now = self.store.now_ms(&ctx.view());
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(
      consumer_li
        .into_iter()
        .map(|(name, consumer)| ConsumerInfo {
          name,
          pending: consumer.pel_cnt,
          idle_ms: now.saturating_sub(consumer.seen_ms),
          inactive_ms: if consumer.active_ms == CONSUMER_INACTIVE_NONE {
            CONSUMER_INACTIVE_NONE
          } else {
            now.saturating_sub(consumer.active_ms)
          },
        })
        .collect(),
    )
  }

  async fn stream_range(
    &self,
    key: &[u8],
    low: IdBound,
    high: IdBound,
    count: Option<usize>,
    reverse: bool,
  ) -> Result<Vec<StreamEntry>> {
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      self.store.finish_txn(txn, mutation_li).await?;
      return Ok(Vec::new());
    };
    let count = check_count(count, self.cfg.max_item_cnt)?;
    let state = self.stream_state(&meta)?;
    let cfg = EntryRangeCfg {
      low,
      high,
      count,
      reverse,
    };
    let entry_li = self
      .stream_entry_range(&mut ctx, meta.version, &state, &cfg)
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(entry_li)
  }
}

/// Validates one `XADD` identifier against the current tail.
fn resolve_add_id(add: AddId, last: StreamId, now_ms: u64) -> Result<StreamId> {
  match add {
    AddId::Auto => {
      let ms = now_ms.max(last.ms);
      let seq = if ms == last.ms {
        last.seq.checked_add(1).ok_or(Error::InvalidId)?
      } else {
        0
      };
      Ok(StreamId::new(ms, seq))
    }
    AddId::AutoSeq(ms) => {
      if ms < last.ms {
        return Err(Error::InvalidId);
      }
      let seq = if ms == last.ms {
        last.seq.checked_add(1).ok_or(Error::InvalidId)?
      } else {
        0
      };
      Ok(StreamId::new(ms, seq))
    }
    AddId::Explicit(id) => {
      if id == StreamId::ZERO || id <= last {
        return Err(Error::InvalidId);
      }
      Ok(id)
    }
  }
}

/// Outcome of one `XADD` append inside its transaction.
struct AppendOutcome {
  /// Whether the appended entry stayed in the stream.
  added: u64,
  /// Exact trimming left bounded passes for a follow-up transaction.
  trim_pending: bool,
  /// Entries removed by the trimming pass of this transaction.
  trim_removed: u64,
}

/// Work window of an approximate trim request.
fn trim_work_limit(cfg: &TrimCfg) -> Option<u64> {
  if !cfg.approx {
    return None;
  }
  let limit = match cfg.limit {
    Some(0) | None => STREAM_TRIM_WORK_MAX,
    Some(limit) => limit.min(STREAM_TRIM_WORK_MAX),
  };
  Some(u64::try_from(limit).unwrap_or(u64::MAX))
}

/// Appends one entry and applies the optional trimming request.
async fn append_entry<B: KvClient + 'static, W: RemoteWake>(
  queue: &ValkeyQueue<B, W>,
  ctx: &mut TxnCtx<'_, B>,
  meta: &mut ValkeyMeta,
  id: StreamId,
  field_li: &[Vec<u8>],
  cfg: &XAddCfg,
) -> Result<AppendOutcome> {
  let mut state = queue.stream_state(meta)?;
  let skip_entry = match &cfg.trim {
    Some(trim) if !trim.approx => match trim.by {
      TrimBy::MaxLen(0) => true,
      TrimBy::MinId(min) => id < min,
      TrimBy::MaxLen(_) => false,
    },
    _ => false,
  };
  let initial_added = if skip_entry {
    0_u64
  } else {
    meta.exact_len = meta.exact_len.saturating_add(1);
    1_u64
  };
  let mut trim_pending = false;
  let mut trim_removed = 0_u64;
  let mut exhausted = false;
  let mut tail_after = None;
  let mut trimmed = false;
  if let Some(trim) = &cfg.trim {
    let pass = {
      let mut work = TrimWork::new(ctx, meta, &mut state, true);
      queue.stream_trim_pass(&mut work, trim).await?
    };
    trim_pending = pass.pending;
    trim_removed = pass.removed;
    exhausted = pass.exhausted || pass.pending;
    tail_after = pass.tail;
    trimmed = true;
  }
  let mut added = initial_added;
  let mut keep_new = added == 1;
  if keep_new
    && let Some(trim) = &cfg.trim
    && trim.approx
  {
    let drop_new = match trim.by {
      TrimBy::MinId(min) => id < min,
      TrimBy::MaxLen(max) => max == 0,
    };
    if drop_new && !exhausted {
      keep_new = false;
    }
  }
  if !keep_new {
    if added == 1 {
      meta.exact_len = meta.exact_len.saturating_sub(1);
      added = 0;
    }
    state.max_deleted_id = state.max_deleted_id.max(id);
  } else {
    let tail = if trimmed {
      tail_after
    } else {
      queue.segment_last(ctx, meta.version).await?
    };
    let (anchor, seg) = match tail {
      Some((anchor, mut seg)) if seg.count < STREAM_SEGMENT_ITEM_MAX => {
        seg.count = seg.count.saturating_add(1);
        seg.max_id = seg.max_id.max(id);
        (anchor, seg)
      }
      _ => {
        let version = queue.alloc_version(ctx, Some(meta)).await?;
        (
          id,
          SegmentMeta {
            version,
            count: 1,
            max_id: id,
          },
        )
      }
    };
    queue.stream_add_entry(ctx, seg.version, id, field_li)?;
    queue.segment_put(ctx, meta.version, anchor, &seg);
  }
  queue.stream_set_state(meta, &state);
  Ok(AppendOutcome {
    added,
    trim_pending,
    trim_removed,
  })
}

/// Records one appended identifier while keeping trimming side effects.
fn finish_add<B: KvClient + 'static, W: RemoteWake>(
  queue: &ValkeyQueue<B, W>,
  meta: &mut ValkeyMeta,
  id: StreamId,
) -> Result<()> {
  let mut state = queue.stream_state(meta)?;
  state.last_id = id;
  state.entries_added = state.entries_added.saturating_add(1);
  queue.stream_set_state(meta, &state);
  Ok(())
}

fn group_lag(entries_read: i64, entries_added: u64) -> u64 {
  if entries_read < 0 {
    return 0;
  }
  entries_added.saturating_sub(entries_read as u64)
}
