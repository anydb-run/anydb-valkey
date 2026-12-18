//! Valkey Set membership commands over inline metadata and versioned rows.
//!
//! Every mutation runs in one optimistic transaction that also reads the
//! metadata row, so a concurrent writer of the same container forces a
//! prewrite conflict instead of losing an update. Reads use one snapshot and
//! defer expired containers to the background GC drain instead of committing
//! a delete.

use core::result::Result as CoreResult;

use anydb_kv::{KvClient, MutationEntry};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  Error, NoHook, Result, TxnHook, ValkeyMeta, ValkeyStore,
  key::{COUNTER_SHARD_CNT, PROBE_ROW_MAX, counter_shard_of},
  set::{set_inline_decode, set_is_inline, set_pos_encode, unique_member_li},
  store::View,
  store_ctx::{MetaDst, TxnCtx},
};
impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `SADD`: adds members and returns the number of newly inserted ones.
  pub async fn sadd(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<u64> {
    self.sadd_with_hook(key, member_li, &NoHook).await
  }

  /// `SADD` with a secondary-index hook running in the same transaction.
  pub async fn sadd_with_hook<H, E>(
    &self,
    key: &[u8],
    member_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let member_li = unique_member_li(member_li);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let meta = self.set_load_view(&view, key, &mut mutation_li).await?;
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    let added = self
      .set_add_member_li(&ctx, key, meta.as_ref(), &member_li, &mut mutation_li)
      .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(added)
  }

  /// `SADD` only when another set contains one required member.
  ///
  /// The condition read and the destination write share one optimistic
  /// transaction, so a concurrent removal of the required member either
  /// commits first and fails the condition or conflicts with this commit.
  /// Returns `None` when the condition is absent and the destination is unchanged.
  pub async fn sadd_if_member(
    &self,
    condition_key: &[u8],
    condition_member: &[u8],
    key: &[u8],
    member: &[u8],
  ) -> Result<Option<u64>> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let key_li = [condition_key.to_vec(), key.to_vec()];
    let mut meta_li = self
      .set_load_key_li(&view, &key_li, &mut mutation_li)
      .await?;
    let dst_meta = meta_li.pop().flatten();
    let Some(condition_meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    };
    let granted = self
      .set_contains_member(&view, &condition_meta, condition_member)
      .await?;
    if !granted {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(None);
    }
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    let member_li = [member.to_vec()];
    let added = self
      .set_add_member_li(&ctx, key, dst_meta.as_ref(), &member_li, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(Some(added))
  }

  /// `SREM`: removes members and returns how many live members were removed.
  pub async fn srem(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<u64> {
    self.srem_with_hook(key, member_li, &NoHook).await
  }

  /// `SREM` with a secondary-index hook running in the same transaction.
  pub async fn srem_with_hook<H, E>(
    &self,
    key: &[u8],
    member_li: &[Vec<u8>],
    hook: &H,
  ) -> CoreResult<u64, E>
  where
    H: TxnHook<B>,
    H::Error: From<Error>,
    E: From<Error> + From<H::Error>,
  {
    let member_li = unique_member_li(member_li);
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.set_load_view(&view, key, &mut mutation_li).await? else {
      self
        .finish_txn_with_hook(txn, mutation_li, &[key], hook)
        .await?;
      return Ok(0);
    };
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    let removed = self
      .set_remove_member_li(&ctx, key, &meta, &member_li, &mut mutation_li)
      .await?;
    self
      .finish_txn_with_hook(txn, mutation_li, &[key], hook)
      .await?;
    Ok(removed)
  }

  /// `SISMEMBER`: whether one member belongs to the set.
  pub async fn sismember(&self, key: &[u8], member: &[u8]) -> Result<bool> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.set_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(false);
    };
    let found = self.set_contains_member(&view, &meta, member).await;
    self.defer_expired(expired_li);
    found
  }

  /// `SMISMEMBER`: membership flags preserving request order.
  pub async fn smismember(&self, key: &[u8], member_li: &[Vec<u8>]) -> Result<Vec<bool>> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.set_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(vec![false; member_li.len()]);
    };
    let found_li = self.set_contains_li(&view, &meta, member_li).await;
    self.defer_expired(expired_li);
    found_li
  }

  /// `SCARD`: number of live members.
  pub async fn scard(&self, key: &[u8]) -> Result<u64> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.set_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(0);
    };
    let card = self.set_card_view(&view, &meta).await;
    self.defer_expired(expired_li);
    card
  }

  /// `SMEMBERS`: every live member.
  pub async fn smembers(&self, key: &[u8]) -> Result<Vec<Vec<u8>>> {
    let view = self.snapshot_view().await?;
    let (meta, expired_li) = self.set_load_read(&view, key).await?;
    let Some(meta) = meta else {
      self.defer_expired(expired_li);
      return Ok(Vec::new());
    };
    let member_li = self.set_member_li(&view, &meta).await;
    self.defer_expired(expired_li);
    member_li
  }

  /// `SMOVE`: moves one member atomically from `src` to `dst`.
  pub async fn smove(&self, src: &[u8], dst: &[u8], member: &[u8]) -> Result<bool> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let key_li = [src.to_vec(), dst.to_vec()];
    let mut meta_li = self
      .set_load_key_li(&view, &key_li, &mut mutation_li)
      .await?;
    let dst_meta = meta_li.pop().flatten();
    let Some(src_meta) = meta_li.pop().flatten() else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    };
    if src == dst {
      let found = self.set_contains_member(&view, &src_meta, member).await?;
      self.finish_txn(txn, mutation_li).await?;
      return Ok(found);
    }
    let found = self.set_contains_member(&view, &src_meta, member).await?;
    if !found {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(false);
    }
    let member_li = [member.to_vec()];
    let ctx = TxnCtx {
      txn: &txn,
      view: &view,
    };
    self
      .set_remove_member_li(&ctx, src, &src_meta, &member_li, &mut mutation_li)
      .await?;
    self
      .set_add_member_li(&ctx, dst, dst_meta.as_ref(), &member_li, &mut mutation_li)
      .await?;
    self.finish_txn(txn, mutation_li).await?;
    Ok(true)
  }

  /// Adds members to one set that is already part of the transaction.
  pub(crate) async fn set_add_member_li(
    &self,
    ctx: &TxnCtx<'_, '_, B>,
    key: &[u8],
    meta: Option<&ValkeyMeta>,
    member_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if member_li.is_empty() {
      return Ok(0);
    }
    match meta {
      None => {
        self
          .set_store(
            ctx.txn,
            key,
            MetaDst {
              old: None,
              expire_at_ms: 0,
            },
            member_li.to_vec(),
            mutation_li,
          )
          .await?;
        u64::try_from(member_li.len()).map_err(|_| Error::TooLarge)
      }
      Some(meta) if set_is_inline(meta) => {
        let mut live = set_inline_decode(&meta.ext_header)?;
        // Borrow the live members once so a batch add costs `O(N + M)` and
        // only the genuinely new members are cloned into the container.
        let mut seen: HashSet<&[u8]> = HashSet::with_capacity(live.len() + member_li.len());
        for member in &live {
          seen.insert(member.as_slice());
        }
        let mut new_li = Vec::new();
        for member in member_li {
          if seen.insert(member.as_slice()) {
            new_li.push(member.clone());
          }
        }
        drop(seen);
        let cnt = u64::try_from(new_li.len()).map_err(|_| Error::TooLarge)?;
        if cnt > 0 {
          live.extend(new_li);
          self
            .set_store(
              ctx.txn,
              key,
              MetaDst {
                old: Some(meta),
                expire_at_ms: meta.expire_at_ms,
              },
              live,
              mutation_li,
            )
            .await?;
        }
        Ok(cnt)
      }
      Some(meta) => {
        let row_li = self
          .set_member_row_li(ctx.view, meta.version, member_li)
          .await?;
        let mut new_member_li: Vec<&[u8]> = Vec::new();
        let mut seen: HashSet<&[u8]> = HashSet::default();
        for (member, exists) in member_li.iter().zip(row_li) {
          if !exists && seen.insert(member.as_slice()) {
            new_member_li.push(member.as_slice());
          }
        }
        if new_member_li.is_empty() {
          return Ok(0);
        }
        let mut slot_li: Vec<u8> = new_member_li
          .iter()
          .map(|member| counter_shard_of(member))
          .collect();
        slot_li.sort_unstable();
        slot_li.dedup();
        let cur_len_li = self
          .set_slot_len_of_li(ctx.view, meta.version, &slot_li)
          .await?;
        let mut slot_len_li = [0_u64; COUNTER_SHARD_CNT as usize];
        for (&slot, len) in slot_li.iter().zip(cur_len_li) {
          let idx = usize::from(slot);
          if let Some(cell) = slot_len_li.get_mut(idx) {
            *cell = len;
          }
        }
        let mut delta_by_slot: HashMap<u8, i64> = HashMap::with_capacity(slot_li.len());
        let mut cnt = 0_u64;
        for member in new_member_li {
          let slot = counter_shard_of(member);
          let idx = usize::from(slot);
          let pos = slot_len_li.get(idx).copied().unwrap_or(0);
          let next_pos = pos.checked_add(1).ok_or(Error::TooLarge)?;
          if let Some(cell) = slot_len_li.get_mut(idx) {
            *cell = next_pos;
          }
          let data_key = self.set_data_key_of(meta.version, member);
          mutation_li.push(MutationEntry::put(&data_key, &set_pos_encode(pos)));
          let index_key = self.set_index_key_of(meta.version, slot, pos);
          mutation_li.push(MutationEntry::put(&index_key, member));
          *delta_by_slot.entry(slot).or_insert(0) += 1;
          cnt += 1;
        }
        for slot in slot_li {
          let len = slot_len_li.get(usize::from(slot)).copied().unwrap_or(0);
          let len_key = self.set_slot_len_key_of(meta.version, slot);
          mutation_li.push(MutationEntry::put(&len_key, &set_pos_encode(len)));
        }
        self
          .counter_apply(ctx.view, key, meta, &delta_by_slot, mutation_li)
          .await?;
        Ok(cnt)
      }
    }
  }

  /// Removes members from one set that is already part of the transaction.
  pub(crate) async fn set_remove_member_li(
    &self,
    ctx: &TxnCtx<'_, '_, B>,
    key: &[u8],
    meta: &ValkeyMeta,
    member_li: &[Vec<u8>],
    mutation_li: &mut Vec<MutationEntry>,
  ) -> Result<u64> {
    if member_li.is_empty() {
      return Ok(0);
    }
    if set_is_inline(meta) {
      let live = set_inline_decode(&meta.ext_header)?;
      let requested: HashSet<&[u8]> = member_li.iter().map(Vec::as_slice).collect();
      let total = live.len();
      let kept: Vec<Vec<u8>> = live
        .into_iter()
        .filter(|member| !requested.contains(member.as_slice()))
        .collect();
      let removed = u64::try_from(total - kept.len()).map_err(|_| Error::TooLarge)?;
      if removed > 0 {
        self
          .set_store(
            ctx.txn,
            key,
            MetaDst {
              old: Some(meta),
              expire_at_ms: meta.expire_at_ms,
            },
            kept,
            mutation_li,
          )
          .await?;
      }
      return Ok(removed);
    }
    let pos_li = self
      .set_data_pos_li(ctx.view, meta.version, member_li)
      .await?;
    let mut by_slot: SlotRemMap<'_> = HashMap::default();
    let mut seen: HashSet<&[u8]> = HashSet::default();
    let mut cnt = 0_u64;
    for (member, pos) in member_li.iter().zip(pos_li) {
      let Some(pos) = pos else {
        continue;
      };
      if !seen.insert(member.as_slice()) {
        continue;
      }
      by_slot
        .entry(counter_shard_of(member))
        .or_default()
        .push((member.as_slice(), pos));
      cnt += 1;
    }
    if by_slot.is_empty() {
      return Ok(0);
    }
    let mut slot_li: Vec<u8> = by_slot.keys().copied().collect();
    slot_li.sort_unstable();
    let cur_len_li = self
      .set_slot_len_of_li(ctx.view, meta.version, &slot_li)
      .await?;
    let mut plan_li: Vec<SlotRemovePlan<'_>> = Vec::with_capacity(slot_li.len());
    let mut tail_fetch_li: Vec<(u8, u64)> = Vec::new();
    for (slot, cur_len) in slot_li.into_iter().zip(cur_len_li) {
      let rem_li = by_slot.remove(&slot).unwrap_or_default();
      let plan = build_slot_remove_plan(slot, cur_len, rem_li)?;
      for &tail_pos in &plan.tail_keep_pos_li {
        tail_fetch_li.push((slot, tail_pos));
      }
      plan_li.push(plan);
    }
    let mut tail_member_li: Vec<Vec<u8>> = Vec::with_capacity(tail_fetch_li.len());
    for chunk in tail_fetch_li.chunks(PROBE_ROW_MAX) {
      let key_li: Vec<Vec<u8>> = chunk
        .iter()
        .map(|&(slot, pos)| self.set_index_key_of(meta.version, slot, pos))
        .collect();
      let raw_li = self.view_get_li(ctx.view, key_li).await?;
      for raw in raw_li {
        tail_member_li.push(raw.ok_or(Error::CorruptSet)?);
      }
    }
    let mut tail_iter = tail_member_li.into_iter();
    let mut delta_by_slot: HashMap<u8, i64> = HashMap::with_capacity(plan_li.len());
    for plan in plan_li {
      let rem_cnt = i64::try_from(plan.rem_li.len()).map_err(|_| Error::TooLarge)?;
      for (member, _) in plan.rem_li {
        let data_key = self.set_data_key_of(meta.version, member);
        mutation_li.push(MutationEntry::delete(&data_key));
      }
      for pos in plan.tail_rem_li {
        let index_key = self.set_index_key_of(meta.version, plan.slot, pos);
        mutation_li.push(MutationEntry::delete(&index_key));
      }
      for (hole, tail_pos) in plan.hole_li.into_iter().zip(plan.tail_keep_pos_li) {
        let tail_member = tail_iter.next().ok_or(Error::CorruptSet)?;
        let tail_data_key = self.set_data_key_of(meta.version, &tail_member);
        mutation_li.push(MutationEntry::put(&tail_data_key, &set_pos_encode(hole)));
        let hole_index_key = self.set_index_key_of(meta.version, plan.slot, hole);
        mutation_li.push(MutationEntry::put(&hole_index_key, &tail_member));
        let tail_index_key = self.set_index_key_of(meta.version, plan.slot, tail_pos);
        mutation_li.push(MutationEntry::delete(&tail_index_key));
      }
      let len_key = self.set_slot_len_key_of(meta.version, plan.slot);
      if plan.new_len == 0 {
        mutation_li.push(MutationEntry::delete(&len_key));
      } else {
        mutation_li.push(MutationEntry::put(&len_key, &set_pos_encode(plan.new_len)));
      }
      delta_by_slot.insert(plan.slot, -rem_cnt);
    }
    self
      .counter_apply(ctx.view, key, meta, &delta_by_slot, mutation_li)
      .await?;
    Ok(cnt)
  }
}

/// Member bytes and slot-local position of one pending removal.
type SlotRemEntry<'a> = (&'a [u8], u64);
/// Pending removals grouped by hash slot.
type SlotRemMap<'a> = HashMap<u8, Vec<SlotRemEntry<'a>>>;

/// Swap-with-tail removal plan for one external set slot.
struct SlotRemovePlan<'a> {
  slot: u8,
  new_len: u64,
  rem_li: Vec<SlotRemEntry<'a>>,
  hole_li: Vec<u64>,
  tail_rem_li: Vec<u64>,
  tail_keep_pos_li: Vec<u64>,
}

/// Computes the swap-with-tail plan for one slot, validating all positions.
fn build_slot_remove_plan<'a>(
  slot: u8,
  cur_len: u64,
  rem_li: Vec<SlotRemEntry<'a>>,
) -> Result<SlotRemovePlan<'a>> {
  let rem_cnt = u64::try_from(rem_li.len()).map_err(|_| Error::TooLarge)?;
  if rem_cnt > cur_len {
    return Err(Error::CorruptSet);
  }
  let new_len = cur_len - rem_cnt;
  let mut hole_li = Vec::new();
  let mut tail_rem_li = Vec::new();
  let mut tail_rem_set: HashSet<u64> = HashSet::default();
  for &(_, pos) in &rem_li {
    if pos >= cur_len {
      return Err(Error::CorruptSet);
    }
    if pos < new_len {
      hole_li.push(pos);
    } else {
      tail_rem_li.push(pos);
      tail_rem_set.insert(pos);
    }
  }
  hole_li.sort_unstable();
  let mut tail_keep_pos_li = Vec::with_capacity(hole_li.len());
  for pos in new_len..cur_len {
    if !tail_rem_set.contains(&pos) {
      tail_keep_pos_li.push(pos);
    }
  }
  if tail_keep_pos_li.len() != hole_li.len() {
    return Err(Error::CorruptSet);
  }
  Ok(SlotRemovePlan {
    slot,
    new_len,
    rem_li,
    hole_li,
    tail_rem_li,
    tail_keep_pos_li,
  })
}
