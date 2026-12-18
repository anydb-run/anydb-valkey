//! `XCLAIM` and `XAUTOCLAIM` pending-entry ownership transfer.

use anydb_kv::KvClient;
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt};

use crate::{
  engine::{TxnCtx, ValkeyQueue},
  error::{Error, Result},
  stream::{
    ClaimedEntry, GroupMeta, PendingMeta, StreamEntry, StreamId, XAutoClaimCfg, XAutoClaimOutcome,
    XClaimCfg, add_consumer_delta, unique_id_li,
  },
  stream_group_store::{ConsumerRef, ConsumerSlot, GroupRef, pending_owner_version, shift_count},
  stream_key::{NAME_PAGE_NONE, id_of_pending_key, pel_key, pel_range},
  stream_meta::STREAM_SWEEP_PAGE_USIZE,
};

/// Ownership state of the consumer that wrote one group-wide pending row.
#[derive(Debug, Clone, Copy)]
enum OwnerState {
  /// The acting consumer owns the row with its current PEL index version.
  Acting,
  /// Another live consumer owns the row and the recorded version matches.
  Live(u64),
  /// The recorded version belongs to a consumer that was already deleted.
  Tombstone,
}

/// Outcome of claiming one identifier.
enum ClaimOutcome {
  /// Ownership moved and the entry still exists.
  Claimed(ClaimedEntry),
  /// The entry is gone and its pending row was removed.
  Deleted(StreamId),
  /// The idle filter or a missing pending row skipped the identifier.
  Skipped,
}

/// Pending row and entry payload already read for one claim.
struct ClaimRow {
  /// Current pending row, if any.
  pending: Option<PendingMeta>,
  /// Current entry payload, if the entry still exists.
  entry: Option<StreamEntry>,
}

/// Mutable command state shared by every claim of one call.
struct ClaimState<'a, 'b, B: KvClient + 'static> {
  /// Transaction of the running command.
  ctx: &'a mut TxnCtx<'b, B>,
  /// Group row advanced by the command.
  group_meta: &'a mut GroupMeta,
  /// Pending count delta per consumer.
  delta: &'a mut HashMap<Vec<u8>, i64>,
  /// Row of the claiming consumer.
  slot: &'a mut ConsumerSlot,
}

/// Arguments of one ownership transfer.
struct ClaimArg<'a> {
  /// Group data version owning the pending rows.
  group_version: u64,
  /// Liveness of the consumer that wrote the current pending row.
  owner_state: OwnerState,
  /// Command timestamp.
  now_ms: u64,
  /// Claiming consumer.
  consumer: &'a [u8],
  /// Claimed identifier.
  id: StreamId,
  /// Minimum idle time accepted by the caller.
  min_idle_ms: u64,
  /// New last-delivery time.
  delivery_ms: u64,
  /// Explicit delivery counter.
  retry_count: Option<u64>,
  /// Create a pending row that does not exist yet.
  force: bool,
  /// Return identifiers only.
  justid: bool,
}

/// Classifies the writer of one pending row against the live consumer rows.
fn owner_state_of(
  slot: &ConsumerSlot,
  consumer: &[u8],
  pending: &PendingMeta,
  version_by_owner: &HashMap<Vec<u8>, u64>,
) -> OwnerState {
  if pending.consumer.as_slice() == consumer {
    if slot.created || pending.consumer_version != slot.meta.version {
      return OwnerState::Tombstone;
    }
    return OwnerState::Acting;
  }
  match pending_owner_version(version_by_owner, pending) {
    Some(version) => OwnerState::Live(version),
    None => OwnerState::Tombstone,
  }
}

/// Accumulated state of one claim command.
struct ClaimFinish<'a> {
  /// Stream version owning the group metadata row.
  stream_version: u64,
  /// Group name.
  group: &'a [u8],
  /// Acting consumer.
  consumer: &'a [u8],
  /// Command timestamp.
  now_ms: u64,
  /// Consumer row resolved before the pending writes.
  slot: ConsumerSlot,
  /// Pending count delta per consumer.
  delta: HashMap<Vec<u8>, i64>,
  /// Whether the acting consumer delivered an entry.
  active: bool,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyQueue<B, W> {
  /// `XCLAIM`: transfers pending entries to one consumer.
  pub async fn xclaim(
    &self,
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
    id_li: &[StreamId],
    cfg: &XClaimCfg,
  ) -> Result<Vec<ClaimedEntry>> {
    if id_li.len() > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    self.store.share_meta(key, ctx.mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let delivery_ms = claim_time(cfg, now);
    let id_li = unique_id_li(id_li);
    let pending_li = self.pel_li(&mut ctx, group_meta.version, &id_li).await?;
    let entry_li = self.stream_entry_li(&mut ctx, meta.version, &id_li).await?;
    let group_ref = GroupRef {
      version: group_meta.version,
    };
    let mut slot = self
      .consumer_slot(&mut ctx, group_ref, consumer, now, false)
      .await?;
    let owner_li: Vec<Vec<u8>> = pending_li
      .iter()
      .flatten()
      .map(|pending| pending.consumer.clone())
      .filter(|owner| owner.as_slice() != consumer)
      .collect();
    let version_by_owner = self
      .consumer_version_map(&mut ctx, group_meta.version, &owner_li)
      .await?;
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut out = Vec::new();
    for ((id, pending), entry) in id_li.into_iter().zip(pending_li).zip(entry_li) {
      let owner_state = pending.as_ref().map_or(OwnerState::Tombstone, |pending| {
        owner_state_of(&slot, consumer, pending, &version_by_owner)
      });
      let arg = ClaimArg {
        group_version: group_meta.version,
        owner_state,
        now_ms: now,
        consumer,
        id,
        min_idle_ms: cfg.min_idle_ms,
        delivery_ms,
        retry_count: cfg.retry_count,
        force: cfg.force,
        justid: cfg.justid,
      };
      let mut state = ClaimState {
        ctx: &mut ctx,
        group_meta: &mut group_meta,
        delta: &mut delta,
        slot: &mut slot,
      };
      let outcome = self
        .claim_prepared(&mut state, &arg, ClaimRow { pending, entry })
        .await?;
      if let ClaimOutcome::Claimed(entry) = outcome {
        out.push(entry);
      }
    }
    if let Some(last_id) = cfg.last_id
      && last_id > group_meta.last_id
    {
      group_meta.last_id = last_id;
    }
    let active = !out.is_empty();
    if active || cfg.last_id.is_some() {
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
    }
    self
      .finish_claim(
        &mut ctx,
        &mut group_meta,
        ClaimFinish {
          stream_version: meta.version,
          group,
          consumer,
          now_ms: now,
          slot,
          delta,
          active,
        },
      )
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `XAUTOCLAIM`: scans the pending list, clears vanished entries and claims
  /// idle ones.
  ///
  /// One snapshot decides payload existence for a whole page before any
  /// ownership moves. A missing payload is cleared through the owner rows even
  /// when the idle filter would skip the identifier, because the row can never
  /// be delivered again. Every deletion and every successful transfer consume
  /// one unit of `count`, so a deletion never hides a transfer or the reverse.
  /// The returned cursor names the next pending row still to process, and is
  /// `0-0` once the scan reached the end of the pending list.
  pub async fn xautoclaim(
    &self,
    key: &[u8],
    group: &[u8],
    consumer: &[u8],
    start: StreamId,
    cfg: &XAutoClaimCfg,
  ) -> Result<XAutoClaimOutcome> {
    if cfg.count == 0 {
      return Err(Error::BadOption);
    }
    if cfg.count > self.cfg.max_item_cnt {
      return Err(Error::BadCount);
    }
    let txn = self.store.begin_txn().await?;
    let mut mutation_li = Vec::new();
    let mut ctx = TxnCtx::new(&txn, &mut mutation_li);
    let Some(meta) = self.stream_load_meta(&mut ctx, key).await? else {
      return Err(Error::NoStream);
    };
    let Some(mut group_meta) = self.stream_group_get(&mut ctx, meta.version, group).await? else {
      return Err(Error::NoGroup);
    };
    self.store.share_meta(key, ctx.mutation_li);
    let now = self.store.now_ms(&ctx.view());
    let group_ref = GroupRef {
      version: group_meta.version,
    };
    let mut slot = self
      .consumer_slot(&mut ctx, group_ref, consumer, now, false)
      .await?;
    let mut delta: HashMap<Vec<u8>, i64> = HashMap::with_capacity(4);
    let mut entry_li = Vec::new();
    let mut deleted_id_li = Vec::new();
    let budget = cfg
      .count
      .saturating_mul(10)
      .max(1)
      .min(self.cfg.max_item_cnt.max(1));
    let (begin, end) = pel_range(self.org_id(), self.phys_db(), group_meta.version);
    let mut cursor = match start {
      StreamId::ZERO => begin,
      id => pel_key(self.org_id(), self.phys_db(), group_meta.version, id),
    };
    let mut next_start = StreamId::ZERO;
    let mut scanned = 0_usize;
    let mut replied = 0_usize;
    while scanned < budget && replied < cfg.count && cursor < end {
      let limit = u32::try_from((budget - scanned).min(STREAM_SWEEP_PAGE_USIZE))
        .map_err(|_| Error::BadCount)?;
      let page_limit = usize::try_from(limit).map_err(|_| Error::BadCount)?;
      let pair_li = self
        .store
        .view_scan(&ctx.view(), &cursor, &end, limit)
        .await?;
      if pair_li.is_empty() {
        next_start = StreamId::ZERO;
        break;
      }
      let page_len = pair_li.len();
      let page_short = page_len < page_limit;
      let last_key = pair_li.last().map(|(key, _)| key.clone());
      let mut row_li: Vec<(StreamId, PendingMeta)> = Vec::with_capacity(page_len);
      for (row_key, raw) in pair_li {
        row_li.push((id_of_pending_key(&row_key)?, PendingMeta::decode(&raw)?));
      }
      let id_li: Vec<StreamId> = row_li.iter().map(|(id, _)| *id).collect();
      // Existence and ownership are resolved for the whole page in one batch,
      // so the row loop only consumes budgets and writes mutations.
      let entry_page = self.stream_entry_li(&mut ctx, meta.version, &id_li).await?;
      let owner_li: Vec<Vec<u8>> = row_li
        .iter()
        .map(|(_, pending)| pending.consumer.clone())
        .filter(|owner| owner.as_slice() != consumer)
        .collect();
      let version_by_owner = self
        .consumer_version_map(&mut ctx, group_meta.version, &owner_li)
        .await?;
      let mut entry_iter = entry_page.into_iter();
      let mut stop = false;
      for (pos, (id, pending)) in row_li.into_iter().enumerate() {
        scanned = scanned.saturating_add(1);
        let entry = entry_iter.next().ok_or(Error::CorruptStream)?;
        let owner_state = owner_state_of(&slot, consumer, &pending, &version_by_owner);
        let idle_ready = now.saturating_sub(pending.delivery_ms) >= cfg.min_idle_ms;
        // A missing payload is cleared whatever its idle time: the row can no
        // longer be delivered, so keeping it would only leak the owner index.
        if entry.is_none() || idle_ready {
          let arg = ClaimArg {
            group_version: group_meta.version,
            owner_state,
            now_ms: now,
            consumer,
            id,
            min_idle_ms: cfg.min_idle_ms,
            delivery_ms: now,
            retry_count: None,
            force: false,
            justid: cfg.justid,
          };
          let mut state = ClaimState {
            ctx: &mut ctx,
            group_meta: &mut group_meta,
            delta: &mut delta,
            slot: &mut slot,
          };
          let outcome = self
            .claim_prepared(
              &mut state,
              &arg,
              ClaimRow {
                pending: Some(pending),
                entry,
              },
            )
            .await?;
          match outcome {
            ClaimOutcome::Claimed(entry) => {
              entry_li.push(entry);
              replied = replied.saturating_add(1);
            }
            ClaimOutcome::Deleted(deleted) => {
              deleted_id_li.push(deleted);
              replied = replied.saturating_add(1);
            }
            ClaimOutcome::Skipped => {}
          }
        }
        if scanned >= budget || replied >= cfg.count {
          next_start = match id_li.get(pos.saturating_add(1)) {
            Some(next_id) => *next_id,
            None => {
              self
                .pending_start_after(&mut ctx, &end, last_key.as_deref(), page_short)
                .await?
            }
          };
          stop = true;
          break;
        }
      }
      if stop {
        break;
      }
      if page_short {
        next_start = StreamId::ZERO;
        break;
      }
      let Some(mut last_key) = last_key else {
        next_start = StreamId::ZERO;
        break;
      };
      last_key.push(0);
      cursor = last_key;
    }
    if !entry_li.is_empty() || !deleted_id_li.is_empty() {
      self.store.push_meta(key, &meta, ctx.mutation_li)?;
    }
    self
      .finish_claim(
        &mut ctx,
        &mut group_meta,
        ClaimFinish {
          stream_version: meta.version,
          group,
          consumer,
          now_ms: now,
          slot,
          delta,
          active: !entry_li.is_empty(),
        },
      )
      .await?;
    self.store.finish_txn(txn, mutation_li).await?;
    Ok(XAutoClaimOutcome {
      next_start,
      entry_li,
      deleted_id_li,
    })
  }

  /// Resolves the identifier of the next pending row after one scanned page.
  ///
  /// Only the first row of the continuation range is read, so a claim that
  /// stopped at a page boundary reports the next real identifier instead of a
  /// guessed successor or the end of the list.
  async fn pending_start_after(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    end: &[u8],
    last_key: Option<&[u8]>,
    page_short: bool,
  ) -> Result<StreamId> {
    if page_short {
      return Ok(StreamId::ZERO);
    }
    let Some(last_key) = last_key else {
      return Ok(StreamId::ZERO);
    };
    let mut cursor = last_key.to_vec();
    cursor.push(0);
    let pair_li = self.store.view_scan(&ctx.view(), &cursor, end, 1).await?;
    match pair_li.first() {
      Some((key, _)) => id_of_pending_key(key),
      None => Ok(StreamId::ZERO),
    }
  }

  /// Applies one ownership transfer from rows already read in batch.
  async fn claim_prepared(
    &self,
    state: &mut ClaimState<'_, '_, B>,
    arg: &ClaimArg<'_>,
    row: ClaimRow,
  ) -> Result<ClaimOutcome> {
    let ClaimState {
      ctx,
      group_meta,
      delta,
      slot,
    } = state;
    let group_ref = GroupRef {
      version: arg.group_version,
    };
    let mut pending = row.pending;
    if pending.is_some() && matches!(arg.owner_state, OwnerState::Tombstone) {
      // The recorded owner consumer was deleted, so the group-wide row is a
      // tombstone: it is logically absent and is removed before the claim.
      self.pel_delete_group(ctx, arg.group_version, arg.id)?;
      pending = None;
    }
    let Some(pending) = pending else {
      if !arg.force {
        return Ok(ClaimOutcome::Skipped);
      }
      let Some(entry) = row.entry else {
        return Ok(ClaimOutcome::Skipped);
      };
      // The consumer index version is allocated only once a pending row is
      // really written, so a claim that transfers nothing spends no TSO.
      let consumer_version = self.consumer_slot_version(ctx, slot).await?;
      let mut delivery_cnt = 1_u64;
      if let Some(count) = arg.retry_count {
        delivery_cnt = count;
      }
      let next = PendingMeta {
        consumer: arg.consumer.to_vec(),
        consumer_version,
        delivery_ms: arg.delivery_ms,
        delivery_cnt,
      };
      self.pel_store(
        ctx,
        group_ref,
        ConsumerRef {
          version: consumer_version,
        },
        arg.id,
        &next,
      )?;
      group_meta.pel_cnt = group_meta.pel_cnt.saturating_add(1);
      add_consumer_delta(delta, arg.consumer, 1);
      return Ok(ClaimOutcome::Claimed(ClaimedEntry {
        id: arg.id,
        entry: if arg.justid { None } else { Some(entry) },
      }));
    };
    // A live pending row is owned either by the acting consumer or by a live
    // peer; a tombstone was folded into the missing-row path above. The owner
    // version is already proven to match the recorded one, so the index key
    // never needs a fresh allocation.
    let (owner_ref, owner_is_acting) = match arg.owner_state {
      OwnerState::Live(version) => (ConsumerRef { version }, false),
      OwnerState::Acting | OwnerState::Tombstone => (
        ConsumerRef {
          version: pending.consumer_version,
        },
        true,
      ),
    };
    let Some(entry) = row.entry else {
      // The payload row is gone, so the pending row is dropped before the idle
      // filter: the entry can never be delivered again. The owner, either the
      // acting consumer or a live peer, loses its group row, its index row and
      // one pending count together with the group counter.
      self.pel_delete(ctx, group_ref, owner_ref, arg.id)?;
      add_consumer_delta(delta, pending.consumer.as_slice(), -1);
      group_meta.pel_cnt = group_meta.pel_cnt.saturating_sub(1);
      return Ok(ClaimOutcome::Deleted(arg.id));
    };
    let idle = arg.now_ms.saturating_sub(pending.delivery_ms);
    if idle < arg.min_idle_ms {
      return Ok(ClaimOutcome::Skipped);
    }
    let consumer_version = self.consumer_slot_version(ctx, slot).await?;
    if !owner_is_acting {
      self.pel_delete(ctx, group_ref, owner_ref, arg.id)?;
      add_consumer_delta(delta, pending.consumer.as_slice(), -1);
      add_consumer_delta(delta, arg.consumer, 1);
    }
    let next = PendingMeta {
      consumer: arg.consumer.to_vec(),
      consumer_version,
      delivery_ms: arg.delivery_ms,
      delivery_cnt: match arg.retry_count {
        Some(count) => count,
        None if arg.justid => pending.delivery_cnt,
        None => pending.delivery_cnt.saturating_add(1),
      },
    };
    self.pel_store(
      ctx,
      group_ref,
      ConsumerRef {
        version: consumer_version,
      },
      arg.id,
      &next,
    )?;
    Ok(ClaimOutcome::Claimed(ClaimedEntry {
      id: arg.id,
      entry: if arg.justid { None } else { Some(entry) },
    }))
  }

  async fn finish_claim(
    &self,
    ctx: &mut TxnCtx<'_, B>,
    group_meta: &mut GroupMeta,
    finish: ClaimFinish<'_>,
  ) -> Result<()> {
    let ClaimFinish {
      stream_version,
      group,
      consumer,
      now_ms,
      mut slot,
      mut delta,
      active,
    } = finish;
    let acting = delta.remove(consumer);
    if active {
      slot.meta.active_ms = now_ms;
    }
    if active || acting.is_some_and(|value| value != 0) {
      self.consumer_slot_version(ctx, &mut slot).await?;
      if slot.meta.page == NAME_PAGE_NONE {
        self
          .consumer_slot_page(ctx, group_meta.version, consumer, &mut slot)
          .await?;
      }
      slot.meta.seen_ms = now_ms;
      if let Some(acting) = acting {
        slot.meta.pel_cnt = shift_count(slot.meta.pel_cnt, acting);
      }
      self.consumer_store(ctx, group_meta.version, consumer, &slot.meta)?;
      if slot.created {
        group_meta.consumer_cnt = group_meta.consumer_cnt.saturating_add(1);
        group_meta.consumer_version_li.push(slot.meta.version);
      }
    }
    let delta_li: Vec<(Vec<u8>, i64)> = delta.into_iter().collect();
    self
      .consumer_adjust_li(ctx, group_meta.version, &delta_li)
      .await?;
    self.group_store(ctx, stream_version, group, group_meta)
  }
}

fn claim_time(cfg: &XClaimCfg, now_ms: u64) -> u64 {
  if let Some(time_ms) = cfg.time_ms {
    return time_ms;
  }
  match cfg.idle_ms {
    Some(idle_ms) => now_ms.saturating_sub(idle_ms),
    None => now_ms,
  }
}
