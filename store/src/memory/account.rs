//! Commit-time memory accounting and bounded eviction.
//!
//! The committing transaction owns its counter updates so a crash or retry can
//! never desynchronise the maintained shards from the user rows.

use core::cmp::Ordering;

use anydb_kv::{KvClient, MutOp, TiKvTxn};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{usage::UsageOwnerFetch, *};
use crate::{
  Error, Result,
  key::{COUNTER_SHARD_CNT, parse_meta_key},
  phys_db::PhysDb,
  system_key::{
    db_mem_key, mem_shard_decode, mem_shard_encode, org_mem_key, version_mem_decode,
    version_mem_encode, version_mem_key,
  },
  usage::usage_owner_key,
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Applies the memory accounting of one committing transaction.
  ///
  /// The transaction buffer and every summarised flushed chunk form the final
  /// mutation set. Old row bytes are read from the transaction snapshot, and
  /// the resulting sharded counter rows join the same transaction so counters
  /// stay consistent with the data across crashes and concurrent retries.
  pub(crate) async fn account_memory_commit(
    &self,
    txn: &mut TiKvTxn<B>,
    mode: MemCommitMode,
  ) -> Result<()> {
    let start_ts = txn.start_ts();
    let pending = self.mem_pending.borrow_mut().remove(&start_ts);
    let mut merged: HashMap<Vec<u8>, MemMut> = HashMap::new();
    if let Some(pending) = pending {
      for entry in pending {
        merged.insert(entry.key.clone(), entry);
      }
    }
    let flushed_key_set: HashSet<Vec<u8>> = txn.state().flushed_key_li().iter().cloned().collect();
    let mut buffer_mut = Vec::new();
    for entry in txn.state().mutation_li() {
      if !matches!(entry.op, MutOp::Put | MutOp::Delete) {
        continue;
      }
      buffer_mut.push(MemMut::of_buffer(entry)?);
    }
    if merged.is_empty() && buffer_mut.is_empty() {
      return Ok(());
    }
    let mut buffer_key_set: HashSet<Vec<u8>> = HashSet::new();
    for entry in &buffer_mut {
      buffer_key_set.insert(entry.key.clone());
    }
    for entry in buffer_mut {
      merged.insert(entry.key.clone(), entry);
    }

    // Keep only rows inside the user keyspace of this org and remember which
    // of them need an old snapshot value.
    let mut row_li: Vec<UsageCommitRow> = Vec::with_capacity(merged.len());
    for (_, entry) in merged {
      let Some((phys, kind)) = row_kind(self.org_id, &entry.key) else {
        continue;
      };
      let fetch_old = buffer_key_set.contains(&entry.key) && !flushed_key_set.contains(&entry.key);
      row_li.push((phys, kind, entry, fetch_old));
    }
    if row_li.is_empty() {
      return Ok(());
    }

    let mut recorded = self
      .txn_read_row
      .borrow_mut()
      .remove(&start_ts)
      .unwrap_or_default();
    // Resolve old row facts from recorded transaction reads. Rows without a
    // recorded read fall back to one batched snapshot request; metadata rows
    // are fetched first because their version feeds the version query.
    let mut old_fact_li: Vec<Option<Option<OldRow>>> = Vec::with_capacity(row_li.len());
    let mut meta_lookup_li: Vec<Vec<u8>> = Vec::new();
    let mut meta_slot_li: Vec<usize> = Vec::new();
    let mut pending_idx_li: Vec<usize> = Vec::new();
    let mut pending_key_li: Vec<Vec<u8>> = Vec::new();
    for (idx, (_, kind, entry, fetch_old)) in row_li.iter().enumerate() {
      match recorded.remove(&entry.key) {
        Some(recorded_slot) => old_fact_li.push(Some(recorded_slot)),
        None if *fetch_old => {
          old_fact_li.push(None);
          if matches!(kind, RowKind::Meta) {
            meta_slot_li.push(idx);
            meta_lookup_li.push(entry.key.clone());
          } else {
            pending_idx_li.push(idx);
            pending_key_li.push(entry.key.clone());
          }
        }
        // A row persisted by a pipelined flush is new to this transaction.
        None => old_fact_li.push(Some(None)),
      }
    }
    if !meta_lookup_li.is_empty() {
      let raw_li = snapshot_get_li(self, start_ts, meta_lookup_li).await?;
      for (slot, raw) in meta_slot_li.into_iter().zip(raw_li) {
        let key = row_li[slot].2.key.as_slice();
        old_fact_li[slot] = Some(decode_old_row(key, raw.as_deref()));
      }
    }

    // Collect every physical database and version touched by metadata and
    // versioned mutations before the combined counter snapshot request.
    let mut phys_li: Vec<PhysDb> = Vec::new();
    let mut seen_phys: HashSet<PhysDb> = HashSet::new();
    let mut ver_li: Vec<(PhysDb, u64)> = Vec::new();
    let mut seen_ver: HashSet<(PhysDb, u64)> = HashSet::new();
    let mut ver_old_ref: HashMap<(PhysDb, u64), i128> = HashMap::new();
    let mut ver_new_ref: HashMap<(PhysDb, u64), i128> = HashMap::new();
    for (idx, (phys, kind, entry, _)) in row_li.iter().enumerate() {
      if seen_phys.insert(*phys) {
        phys_li.push(*phys);
      }
      match kind {
        RowKind::Meta => {
          let old_info = old_fact_li
            .get(idx)
            .and_then(|fact| fact.as_ref())
            .and_then(|slot| *slot);
          if let Some(info) = old_info
            && info.meta_owns_external
            && let Some(version) = info.meta_version
          {
            let slot = (*phys, version);
            *ver_old_ref.entry(slot).or_insert(0) += 1;
            if seen_ver.insert(slot) {
              ver_li.push(slot);
            }
          }
          if entry.meta_owns_external
            && let Some(version) = entry.meta_version
          {
            let slot = (*phys, version);
            *ver_new_ref.entry(slot).or_insert(0) += 1;
            if seen_ver.insert(slot) {
              ver_li.push(slot);
            }
          }
        }
        RowKind::Version(version) => {
          let slot = (*phys, *version);
          if seen_ver.insert(slot) {
            ver_li.push(slot);
          }
        }
        RowKind::Root => {}
      }
    }

    // Build only the counter keys this commit needs and resolve them from the
    // lease-read prefetch first; missing keys join the missing-old-row request.
    let mut db_shards: HashSet<DbShardSlot> = HashSet::new();
    let mut org_shards: HashSet<u8> = HashSet::new();
    let mut ver_shards_need: HashSet<VerShardSlot> = HashSet::new();
    let mut touched_ver: HashSet<VerSlot> = HashSet::new();
    let mut full_ver: HashSet<VerSlot> = HashSet::new();
    for (phys, kind, entry, _) in &row_li {
      let shard = row_shard(&entry.key);
      match kind {
        RowKind::Meta | RowKind::Root => {
          db_shards.insert((*phys, shard));
          org_shards.insert(shard);
        }
        RowKind::Version(version) => {
          let slot = (*phys, *version);
          touched_ver.insert(slot);
          ver_shards_need.insert((slot, shard));
          db_shards.insert((*phys, shard));
          org_shards.insert(shard);
        }
      }
    }
    for (phys, version) in &ver_li {
      let slot = (*phys, *version);
      let old_ref = ver_old_ref.get(&slot).copied().unwrap_or(0);
      let new_ref = ver_new_ref.get(&slot).copied().unwrap_or(0);
      if (old_ref > 0 && new_ref == 0)
        || (old_ref == 0 && new_ref > 0 && !touched_ver.contains(&slot))
      {
        full_ver.insert(slot);
      }
    }
    if self.max_memory.get() > 0 || !full_ver.is_empty() {
      org_shards.extend(0..COUNTER_SHARD_CNT);
    }
    for &(phys, version) in &full_ver {
      for shard in 0..COUNTER_SHARD_CNT {
        db_shards.insert((phys, shard));
        ver_shards_need.insert(((phys, version), shard));
      }
    }
    let org_gen = self.phys_db.get().org_gen();
    let mut org_key_li: Vec<OrgShardKey> = org_shards
      .into_iter()
      .map(|shard| (shard, org_mem_key(self.org_id, org_gen, shard)))
      .collect();
    org_key_li.sort_by_key(|(shard, _)| *shard);
    let mut db_key_li: Vec<DbShardKey> = db_shards
      .into_iter()
      .map(|(phys, shard)| ((phys, shard), db_mem_key(self.org_id, phys, shard)))
      .collect();
    db_key_li.sort_by_key(|(slot, _)| *slot);
    let mut ver_key_li: Vec<VerShardKey> = ver_shards_need
      .into_iter()
      .map(|(slot, shard)| {
        (
          (slot, shard),
          version_mem_key(self.org_id, slot.0, slot.1, shard),
        )
      })
      .collect();
    ver_key_li.sort_by_key(|(slot, _)| *slot);
    let mut owner_key_li = if mode == MemCommitMode::Live {
      row_li
        .iter()
        .map(|(_, _, entry, _)| usage_owner_key(&entry.key))
        .collect::<Vec<_>>()
    } else {
      Vec::new()
    };
    owner_key_li.sort();
    owner_key_li.dedup();
    let mut key_pos: Vec<Vec<u8>> = Vec::new();
    key_pos.extend(org_key_li.iter().map(|(_, key)| key.clone()));
    key_pos.extend(db_key_li.iter().map(|(_, key)| key.clone()));
    key_pos.extend(ver_key_li.iter().map(|(_, key)| key.clone()));
    let mut prefetched = self
      .mem_prefetch
      .borrow_mut()
      .remove(&start_ts)
      .unwrap_or_default();
    let mut old_sys: Vec<Option<Vec<u8>>> = Vec::with_capacity(key_pos.len());
    let mut missing_sys_key: Vec<Vec<u8>> = Vec::new();
    let mut missing_sys_idx: Vec<usize> = Vec::new();
    for (idx, key) in key_pos.iter().enumerate() {
      match prefetched.remove(key) {
        Some(raw) => old_sys.push(raw),
        None => {
          old_sys.push(None);
          missing_sys_idx.push(idx);
          missing_sys_key.push(key.clone());
        }
      }
    }
    let mut owner_raw_li = Vec::with_capacity(owner_key_li.len());
    let mut owner_missing_key: Vec<Vec<u8>> = Vec::new();
    let mut owner_missing_idx: Vec<usize> = Vec::new();
    for (idx, key) in owner_key_li.iter().enumerate() {
      match prefetched.remove(key) {
        Some(raw) => owner_raw_li.push(raw),
        None => {
          owner_raw_li.push(None);
          owner_missing_idx.push(idx);
          owner_missing_key.push(key.clone());
        }
      }
    }
    if !pending_key_li.is_empty() || !missing_sys_key.is_empty() || !owner_missing_key.is_empty() {
      let pending_len = pending_key_li.len();
      let missing_len = missing_sys_key.len();
      let mut query_key_li = pending_key_li;
      query_key_li.extend(missing_sys_key);
      query_key_li.extend(owner_missing_key);
      let mut all_raw = snapshot_get_li(self, start_ts, query_key_li).await?;
      let mut missing_raw = all_raw.split_off(pending_len);
      let owner_missing_raw = missing_raw.split_off(missing_len);
      for (idx, raw) in pending_idx_li.into_iter().zip(all_raw) {
        let key = &row_li[idx].2.key;
        old_fact_li[idx] = Some(decode_old_row(key, raw.as_deref()));
      }
      for (idx, raw) in missing_sys_idx.into_iter().zip(missing_raw) {
        old_sys[idx] = raw;
      }
      for (idx, raw) in owner_missing_idx.into_iter().zip(owner_missing_raw) {
        owner_raw_li[idx] = raw;
      }
    }

    self
      .account_usage_commit(
        txn,
        mode,
        &row_li,
        &old_fact_li,
        UsageOwnerFetch {
          key_li: &owner_key_li,
          raw_li: &owner_raw_li,
        },
      )
      .await?;

    // Decode the old sharded counter values that were requested.
    let mut old_org: [(i64, i64); MEM_SHARD_CNT] = [(0, 0); MEM_SHARD_CNT];
    let mut old_org_present: [bool; MEM_SHARD_CNT] = [false; MEM_SHARD_CNT];
    let org_len = org_key_li.len();
    for (pos, (shard, _)) in org_key_li.iter().enumerate() {
      let raw = old_sys[pos].as_deref();
      old_org[usize::from(*shard)] = mem_shard_decode(raw)?;
      old_org_present[usize::from(*shard)] = raw.is_some();
    }
    let db_base = org_len;
    let mut old_db: HashMap<DbShardSlot, MemShard> = HashMap::new();
    let mut old_db_present: HashSet<DbShardSlot> = HashSet::new();
    for (pos, ((phys, shard), _)) in db_key_li.iter().enumerate() {
      let raw = old_sys[db_base + pos].as_deref();
      old_db.insert((*phys, *shard), mem_shard_decode(raw)?);
      if raw.is_some() {
        old_db_present.insert((*phys, *shard));
      }
    }
    let ver_base = db_base + db_key_li.len();
    let mut old_ver: HashMap<(PhysDb, u64), [i64; MEM_SHARD_CNT]> = HashMap::new();
    for (phys, version) in &ver_li {
      old_ver.insert((*phys, *version), [0; MEM_SHARD_CNT]);
    }
    for (pos, (((phys, version), shard), _)) in ver_key_li.iter().enumerate() {
      let value = version_mem_decode(old_sys[ver_base + pos].as_deref())?;
      if let Some(slot) = old_ver.get_mut(&(*phys, *version)) {
        slot[usize::from(*shard)] = value;
      }
    }

    // Accumulate metadata/root row deltas and version row deltas by shard.
    let mut db_delta: HashMap<(PhysDb, u8), ShardDelta> = HashMap::new();
    let mut org_delta: HashMap<u8, ShardDelta> = HashMap::new();
    let mut ver_row_delta: HashMap<(PhysDb, u64, u8), i128> = HashMap::new();
    for (idx, (phys, kind, entry, _)) in row_li.iter().enumerate() {
      let old_row_info = old_fact_li
        .get(idx)
        .and_then(|fact| fact.as_ref())
        .and_then(|slot| *slot);
      let old_present = old_row_info.is_some();
      let old_row = old_row_info.map_or(0_i128, |info| info.byte as i128);
      let new_present = entry.op == MutOp::Put;
      let new_row = if new_present {
        (entry.key.len() + entry.value_len) as i128
      } else {
        0
      };
      let shard = row_shard(&entry.key);
      match kind {
        RowKind::Meta => {
          let bytes = new_row - old_row;
          let keys = i128::from(new_present) - i128::from(old_present);
          let db_slot = db_delta.entry((*phys, shard)).or_insert((0, 0));
          db_slot.0 += bytes;
          db_slot.1 += keys;
          let org_slot = org_delta.entry(shard).or_insert((0, 0));
          org_slot.0 += bytes;
          org_slot.1 += keys;
        }
        RowKind::Version(version) => {
          *ver_row_delta.entry((*phys, *version, shard)).or_insert(0) += new_row - old_row;
        }
        RowKind::Root => {
          let bytes = new_row - old_row;
          let db_slot = db_delta.entry((*phys, shard)).or_insert((0, 0));
          db_slot.0 += bytes;
          let org_slot = org_delta.entry(shard).or_insert((0, 0));
          org_slot.0 += bytes;
        }
      }
    }

    // Resolve each version's shard totals and the database/org delta caused by
    // the version becoming referenced, changing or retiring.
    let mut version_shards: HashMap<(PhysDb, u64), VersionShards> = HashMap::new();
    let mut retired_ver: HashSet<(PhysDb, u64)> = HashSet::new();
    for (phys, version) in &ver_li {
      let slot = (*phys, *version);
      let old_shards = old_ver.get(&slot).copied().unwrap_or([0; MEM_SHARD_CNT]);
      let mut next_shards = old_shards;
      for shard in 0..COUNTER_SHARD_CNT {
        let delta = ver_row_delta
          .get(&(*phys, *version, shard))
          .copied()
          .unwrap_or(0);
        next_shards[shard as usize] = clamp_i64(i128::from(old_shards[shard as usize]) + delta);
      }
      let old_ref = ver_old_ref.get(&slot).copied().unwrap_or(0);
      let new_ref = ver_new_ref.get(&slot).copied().unwrap_or(0);
      if old_ref > 0 && new_ref == 0 {
        retired_ver.insert(slot);
      }
      for shard in 0..COUNTER_SHARD_CNT {
        let row_delta = ver_row_delta
          .get(&(*phys, *version, shard))
          .copied()
          .unwrap_or(0);
        let counted_delta = if old_ref > 0 && new_ref == 0 {
          -i128::from(next_shards[shard as usize])
        } else if old_ref == 0 && new_ref > 0 {
          i128::from(next_shards[shard as usize])
        } else if mode == MemCommitMode::Live {
          row_delta
        } else {
          0
        };
        if counted_delta != 0 {
          db_delta.entry((*phys, shard)).or_insert((0, 0)).0 += counted_delta;
          org_delta.entry(shard).or_insert((0, 0)).0 += counted_delta;
        }
      }
      version_shards.insert(
        slot,
        VersionShards {
          old: old_shards,
          next: next_shards,
        },
      );
    }

    // Project the org counters for admission and bounded eviction.
    let mut projected_used = 0_i128;
    for (used, _) in old_org {
      projected_used += i128::from(used);
    }
    for (used, _) in org_delta.values() {
      projected_used += *used;
    }
    if mode == MemCommitMode::Live {
      let max_memory = self.max_memory.get();
      if max_memory > 0 && projected_used > i128::from(max_memory) {
        let policy = self.max_memory_policy.get();
        if !policy.evicts() {
          return Err(Error::Oom);
        }
        let mut skip_key: HashSet<Vec<u8>> = row_li
          .iter()
          .filter(|(_, kind, ..)| matches!(kind, RowKind::Meta))
          .map(|(_, _, entry, _)| entry.key.clone())
          .collect();
        let mut active_ver: HashSet<(PhysDb, u64)> = ver_new_ref
          .iter()
          .filter(|(_, count)| **count > 0)
          .map(|(slot, _)| *slot)
          .collect();
        active_ver.extend(ver_li.iter().copied());
        let mut round = 0_u32;
        while projected_used > i128::from(max_memory) && round < EVICT_ROUND_MAX {
          round += 1;
          let mut candidate_li = Vec::new();
          for phys in &phys_li {
            let mut sample = self
              .evict_sample_li(start_ts, *phys, policy, &skip_key, &active_ver)
              .await?;
            candidate_li.append(&mut sample);
          }
          if candidate_li.is_empty() {
            break;
          }
          candidate_li.sort_by(|a, b| match policy {
            MemPolicy::VolatileTtl => a.2.expire_at_ms.cmp(&b.2.expire_at_ms),
            MemPolicy::VolatileLru | MemPolicy::AllKeysLru => a.2.version.cmp(&b.2.version),
            MemPolicy::NoEviction => Ordering::Equal,
          });
          let mut evicted = false;
          for (meta_key, user_key, meta, _, meta_byte, version_byte) in candidate_li {
            if projected_used <= i128::from(max_memory) {
              break;
            }
            if !skip_key.insert(meta_key.clone()) {
              continue;
            }
            let mut extra_li = Vec::new();
            self.push_drop(&user_key, &meta, &mut extra_li).await?;
            if let Some(primary) = extra_li.first().map(|entry| entry.key.clone()) {
              txn
                .record_mutation_li(extra_li, &primary)
                .map_err(Error::from)?;
            }
            let phys = parse_meta_key(&meta_key)
              .map(|parsed| parsed.phys_db)
              .unwrap_or(self.phys_db.get());
            let shard = row_shard(&meta_key);
            let used = meta_byte.saturating_add(version_byte) as i128;
            let db_slot = db_delta.entry((phys, shard)).or_insert((0, 0));
            db_slot.0 -= used;
            db_slot.1 -= 1;
            let org_slot = org_delta.entry(shard).or_insert((0, 0));
            org_slot.0 -= used;
            org_slot.1 -= 1;
            projected_used -= used;
            if meta.owns_external_rows() {
              retired_ver.insert((phys, meta.version));
            }
            evicted = true;
          }
          if !evicted {
            break;
          }
        }
        if projected_used > i128::from(max_memory) {
          return Err(Error::Oom);
        }
      }
    }
    // Eviction may subtract from a database shard outside the touched write
    // set; fetch those old values before staging their new totals.
    let mut missing_db_key: Vec<Vec<u8>> = Vec::new();
    let mut missing_db_slot: Vec<(PhysDb, u8)> = Vec::new();
    for &(phys, shard) in db_delta.keys() {
      if !old_db.contains_key(&(phys, shard)) {
        missing_db_slot.push((phys, shard));
        missing_db_key.push(db_mem_key(self.org_id, phys, shard));
      }
    }
    if !missing_db_key.is_empty() {
      let raw_li = snapshot_get_li(self, start_ts, missing_db_key).await?;
      for (slot, raw) in missing_db_slot.into_iter().zip(raw_li) {
        old_db.insert(slot, mem_shard_decode(raw.as_deref())?);
        if raw.is_some() {
          old_db_present.insert(slot);
        }
      }
    }

    // Stage version shard rows and retired deletions.
    for ((phys, version), shards) in &version_shards {
      let slot = (*phys, *version);
      if retired_ver.contains(&slot) {
        for shard in 0..COUNTER_SHARD_CNT {
          let key = version_mem_key(self.org_id, *phys, *version, shard);
          txn.delete(&key).map_err(Error::from)?;
        }
        continue;
      }
      for shard in 0..COUNTER_SHARD_CNT {
        let index = usize::from(shard);
        if shards.old[index] == shards.next[index] {
          continue;
        }
        let key = version_mem_key(self.org_id, *phys, *version, shard);
        if shards.next[index] == 0 {
          txn.delete(&key).map_err(Error::from)?;
        } else {
          txn
            .put(&key, &version_mem_encode(shards.next[index]))
            .map_err(Error::from)?;
        }
      }
    }

    // Stage database shard rows.
    let mut db_keys: Vec<(PhysDb, u8)> = db_delta.keys().copied().collect();
    db_keys.sort();
    for (phys, shard) in db_keys {
      let (used_delta, key_delta) = db_delta.get(&(phys, shard)).copied().unwrap_or((0, 0));
      if used_delta == 0 && key_delta == 0 {
        continue;
      }
      let old = old_db.get(&(phys, shard)).copied().unwrap_or((0, 0));
      let next = (
        clamp_i64(i128::from(old.0) + used_delta),
        clamp_i64(i128::from(old.1) + key_delta),
      );
      if next == old {
        continue;
      }
      let key = db_mem_key(self.org_id, phys, shard);
      if old_db_present.contains(&(phys, shard)) || next != (0, 0) {
        txn
          .put(&key, &mem_shard_encode(next.0, next.1))
          .map_err(Error::from)?;
      }
    }

    // Stage org shard rows.
    let mut org_shards: Vec<u8> = org_delta.keys().copied().collect();
    org_shards.sort();
    for shard in org_shards {
      let (used_delta, key_delta) = org_delta.get(&shard).copied().unwrap_or((0, 0));
      if used_delta == 0 && key_delta == 0 {
        continue;
      }
      let old = old_org[shard as usize];
      let next = (
        clamp_i64(i128::from(old.0) + used_delta),
        clamp_i64(i128::from(old.1) + key_delta),
      );
      if next == old {
        continue;
      }
      let key = org_mem_key(self.org_id, org_gen, shard);
      if old_org_present[usize::from(shard)] || next != (0, 0) {
        txn
          .put(&key, &mem_shard_encode(next.0, next.1))
          .map_err(Error::from)?;
      }
    }
    Ok(())
  }

  /// Samples bounded eviction candidates of one physical database.
  async fn evict_sample_li(
    &self,
    start_ts: u64,
    phys: PhysDb,
    policy: MemPolicy,
    skip: &HashSet<Vec<u8>>,
    active_ver: &HashSet<(PhysDb, u64)>,
  ) -> Result<Vec<EvictCandidate>> {
    let begin = meta_db_prefix(self.org_id, phys);
    let end = meta_db_end(self.org_id, phys);
    self
      .keyspace
      .guard_user_range(self.org_id, phys, &begin, &end)?;
    // Expand the bounded scan window by already evicted keys so a second
    // round reaches fresh candidates instead of rescanning the same prefix.
    let extra = u32::try_from(skip.len()).unwrap_or(u32::MAX).min(4_096);
    let pair_li = self
      .backend
      .scan(ScanReq {
        begin,
        end,
        limit: EVICT_SAMPLE_MAX.saturating_add(extra),
        ts: start_ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: "valkey".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    let mut raw_candidate_li = Vec::new();
    for (meta_key, raw) in pair_li {
      if skip.contains(&meta_key) {
        continue;
      }
      let meta = decode_meta(&raw)?;
      if policy != MemPolicy::AllKeysLru && meta.expire_at_ms == 0 {
        continue;
      }
      if meta.owns_external_rows() && active_ver.contains(&(phys, meta.version)) {
        continue;
      }
      raw_candidate_li.push((meta_key, raw, meta));
    }
    let mut ver_key_li: Vec<Vec<u8>> = Vec::new();
    let mut ver_slot_li: Vec<usize> = Vec::new();
    for (pos, (_, _, meta)) in raw_candidate_li.iter().enumerate() {
      if !meta.owns_external_rows() {
        continue;
      }
      for shard in 0..COUNTER_SHARD_CNT {
        ver_slot_li.push(pos);
        ver_key_li.push(version_mem_key(self.org_id, phys, meta.version, shard));
      }
    }
    let ver_raw_li = snapshot_get_li(self, start_ts, ver_key_li).await?;
    let mut ver_total_li = vec![0_i128; raw_candidate_li.len()];
    for (pos, raw) in ver_slot_li.into_iter().zip(ver_raw_li) {
      ver_total_li[pos] += i128::from(version_mem_decode(raw.as_deref())?);
    }
    let mut out = Vec::with_capacity(raw_candidate_li.len());
    for (pos, (meta_key, raw, meta)) in raw_candidate_li.into_iter().enumerate() {
      let Some(user_key) = parse_meta_key(&meta_key).map(|parsed| parsed.key.to_vec()) else {
        continue;
      };
      let meta_byte = (meta_key.len() + raw.len()) as u64;
      let version_byte = non_negative(ver_total_li[pos]);
      let version = meta.version;
      out.push((meta_key, user_key, meta, version, meta_byte, version_byte));
    }
    Ok(out)
  }

  /// Drops the org-wide memory delta of a physical database rotation.
  ///
  /// `FLUSHDB` switches the logical database to an empty physical range whose
  /// counters are absent. Every old database shard is subtracted from the org
  /// shard of the same index in the same rotation transaction.
  pub(crate) async fn rotate_memory_total(
    &self,
    txn: &mut TiKvTxn<B>,
    old_phys: PhysDb,
  ) -> Result<()> {
    let start_ts = txn.start_ts();
    let org_gen = old_phys.org_gen();
    let mut key_li = Vec::with_capacity(MEM_SHARD_CNT * 2);
    for shard in 0..COUNTER_SHARD_CNT {
      key_li.push(org_mem_key(self.org_id, org_gen, shard));
    }
    for shard in 0..COUNTER_SHARD_CNT {
      key_li.push(db_mem_key(self.org_id, old_phys, shard));
    }
    let raw_li = snapshot_get_li(self, start_ts, key_li).await?;
    let (org_raw, db_raw) = raw_li.split_at(MEM_SHARD_CNT);
    for shard in 0..COUNTER_SHARD_CNT {
      let index = usize::from(shard);
      let old_org = mem_shard_decode(org_raw[index].as_deref())?;
      let old_db = mem_shard_decode(db_raw[index].as_deref())?;
      let db_key = db_mem_key(self.org_id, old_phys, shard);
      if old_db != (0, 0) {
        txn.delete(&db_key).map_err(Error::from)?;
      }
      let next = (
        clamp_i64(i128::from(old_org.0) - i128::from(old_db.0)),
        clamp_i64(i128::from(old_org.1) - i128::from(old_db.1)),
      );
      if next != old_org {
        let org_key = org_mem_key(self.org_id, org_gen, shard);
        if next == (0, 0) {
          if org_raw[index].is_some() {
            txn.delete(&org_key).map_err(Error::from)?;
          }
        } else {
          txn
            .put(&org_key, &mem_shard_encode(next.0, next.1))
            .map_err(Error::from)?;
        }
      }
    }
    Ok(())
  }
}
