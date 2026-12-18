//! Commit-time exact per-row ownership accounting.

use std::{rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, tso_physical_ms};
use anydb_kv::{KvClient, MutOp, ReadMode, ScanReq, TiKvTxn};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use super::{MemCommitMode, OldRow, RowKind, UsageCommitRow};
use crate::{
  Error, Result, StorageOwnerByte, UsageOwnerRecord, ValkeyStorageTransition, ValkeyStore,
  phys_db::PhysDb,
  store::View,
  usage::{
    current_usage_actor, decode_usage_owner, encode_usage_owner, has_active_usage_log,
    is_usage_owner_key, record_storage_transition_li, usage_owner_key, usage_owner_row_key,
    usage_owner_version_range,
  },
};

/// Ownership records prefetched together with the committing user rows.
pub(super) struct UsageOwnerFetch<'a> {
  pub(super) key_li: &'a [Vec<u8>],
  pub(super) raw_li: &'a [Option<Vec<u8>>],
}

/// Whether one metadata row expired at the command snapshot clock.
fn expired_at(expire_at_ms: u64, now_ms: u64) -> bool {
  expire_at_ms != 0 && expire_at_ms <= now_ms
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Stages durable ownership records and committed transitions of one batch.
  pub(super) async fn account_usage_commit(
    &self,
    txn: &mut TiKvTxn<B>,
    mode: MemCommitMode,
    row_li: &[UsageCommitRow],
    old_fact_li: &[Option<Option<OldRow>>],
    owners: UsageOwnerFetch<'_>,
  ) -> Result<()> {
    let owner_key_li = owners.key_li;
    let owner_raw_li = owners.raw_li;
    if row_li.is_empty() {
      return Ok(());
    }
    let live = mode == MemCommitMode::Live;
    let start_ts = txn.start_ts();
    let now_ms = tso_physical_ms(start_ts);
    let actor = current_usage_actor();

    // The owner records were fetched in the batch snapshot with the old rows.
    let mut old_owner: HashMap<Vec<u8>, UsageOwnerRecord> = HashMap::new();
    for (key, raw) in owner_key_li.iter().zip(owner_raw_li) {
      if let Some(record) = raw.as_deref().and_then(decode_usage_owner) {
        old_owner.insert(key.clone(), record);
      }
    }
    let old_of = |idx: usize| -> Option<OldRow> {
      old_fact_li
        .get(idx)
        .and_then(|fact| fact.as_ref())
        .and_then(|slot| *slot)
    };

    // New metadata versions inherit the previous container holder so an
    // update by another session never transfers a whole rewritten version.
    let mut new_version_owner: HashMap<(PhysDb, u64), Option<u64>> = HashMap::new();
    let mut referenced_version: HashSet<(PhysDb, u64)> = HashSet::new();
    for (idx, (phys, kind, entry, _)) in row_li.iter().enumerate() {
      if !matches!(kind, RowKind::Meta) || entry.op != MutOp::Put {
        continue;
      }
      if entry.meta_owns_external
        && let Some(version) = entry.meta_version
      {
        referenced_version.insert((*phys, version));
      }
      let old = old_of(idx);
      let old_expired = old.is_some_and(|info| expired_at(info.expire_at_ms, now_ms));
      let old_holder = old_owner
        .get(&usage_owner_key(&entry.key))
        .map(|record| record.holder.owner);
      let owner = if old.is_some() && !old_expired {
        old_holder.unwrap_or(actor)
      } else {
        actor
      };
      if entry.meta_owns_external
        && let Some(version) = entry.meta_version
      {
        new_version_owner.insert((*phys, version), owner);
      }
    }

    let mut inherited_by_phys: HashMap<PhysDb, Option<u64>> = HashMap::new();
    for (idx, (phys, kind, entry, _)) in row_li.iter().enumerate() {
      if !matches!(kind, RowKind::Meta) || inherited_by_phys.contains_key(phys) {
        continue;
      }
      let old = old_of(idx);
      if old.is_some_and(|info| !expired_at(info.expire_at_ms, now_ms))
        && let Some(record) = old_owner.get(&usage_owner_key(&entry.key))
      {
        inherited_by_phys.insert(*phys, record.holder.owner);
      }
    }

    let mut expired_meta_ms: Option<u64> = None;
    let mut mixed_expire_ms = false;
    for (idx, (_, kind, ..)) in row_li.iter().enumerate() {
      if !matches!(kind, RowKind::Meta) {
        continue;
      }
      let Some(info) = old_of(idx) else {
        continue;
      };
      if !expired_at(info.expire_at_ms, now_ms) {
        continue;
      }
      match expired_meta_ms {
        None if !mixed_expire_ms => expired_meta_ms = Some(info.expire_at_ms),
        Some(deadline) if deadline == info.expire_at_ms => {}
        _ => {
          mixed_expire_ms = true;
          expired_meta_ms = None;
        }
      }
    }
    let inherited_expire_ms = expired_meta_ms;

    let mut transition_li: Vec<ValkeyStorageTransition> = Vec::new();
    let mut retired_li: Vec<(PhysDb, u64, u64)> = Vec::new();
    if live {
      for (idx, (phys, kind, ..)) in row_li.iter().enumerate() {
        let RowKind::Meta = kind else {
          continue;
        };
        let Some(old) = old_of(idx) else {
          continue;
        };
        if !old.meta_owns_external {
          continue;
        }
        let Some(version) = old.meta_version else {
          continue;
        };
        if referenced_version.contains(&(*phys, version)) {
          continue;
        }
        if !retired_li
          .iter()
          .any(|(slot_phys, slot_ver, _)| slot_phys == phys && *slot_ver == version)
        {
          retired_li.push((*phys, version, old.expire_at_ms));
        }
        if old.meta_stream {
          let owned_li = self
            .stream_owned_version_li(&View::Txn(txn), *phys, version)
            .await?;
          for owned in owned_li {
            if !retired_li
              .iter()
              .any(|(slot_phys, slot_ver, _)| slot_phys == phys && *slot_ver == owned)
            {
              retired_li.push((*phys, owned, old.expire_at_ms));
            }
          }
        }
      }
    }

    // Retire every ownership record of each discarded container version.
    let mut retired_owner_key: HashSet<Vec<u8>> = HashSet::new();
    for (phys, version, expire_at_ms) in retired_li {
      let (begin, end) = usage_owner_version_range(self.org_id, phys, version);
      self
        .keyspace
        .guard_user_range(self.org_id, phys, &begin, &end)?;
      let mut cursor = begin;
      loop {
        let pair_li = self
          .view_scan_phys(&View::Txn(txn), phys, &cursor, &end, 1_024)
          .await?;
        if pair_li.is_empty() {
          break;
        }
        let full = pair_li.len() == 1_024;
        for (owner_key, raw) in pair_li {
          cursor = owner_key.clone();
          cursor.push(0);
          retired_owner_key.insert(owner_key.clone());
          let Some(record) = decode_usage_owner(&raw) else {
            txn.delete(&owner_key).map_err(Error::from)?;
            continue;
          };
          let Some(row_key) = usage_owner_row_key(&owner_key) else {
            continue;
          };
          let at_ms = if expired_at(expire_at_ms, now_ms) {
            expire_at_ms
          } else {
            0
          };
          transition_li.push(ValkeyStorageTransition {
            org_id: self.org_id,
            db_id: record.db_id,
            key: row_key,
            at_ms,
            before: Some(record.holder),
            after: None,
          });
          txn.delete(&owner_key).map_err(Error::from)?;
        }
        if !full {
          break;
        }
      }
    }

    for (idx, (phys, kind, entry, _)) in row_li.iter().enumerate() {
      let old = old_of(idx);
      let old_present = old.is_some();
      let old_expired = old.is_some_and(|info| expired_at(info.expire_at_ms, now_ms));
      let owner_key = usage_owner_key(&entry.key);
      if retired_owner_key.contains(&owner_key) {
        continue;
      }
      let before = if old_present {
        let info = old.ok_or(Error::CorruptMeta)?;
        let owner = match old_owner.get(&owner_key) {
          Some(record) => record.holder.owner,
          None => actor,
        };
        Some(StorageOwnerByte {
          owner,
          byte: u64::try_from(info.byte).unwrap_or(u64::MAX),
        })
      } else {
        None
      };
      let after = match entry.op {
        MutOp::Put => {
          let byte =
            u64::try_from(entry.key.len().saturating_add(entry.value_len)).unwrap_or(u64::MAX);
          let owner = if let Some(before) = before
            && !old_expired
          {
            before.owner
          } else {
            match kind {
              RowKind::Meta => actor,
              RowKind::Version(version) => match new_version_owner.get(&(*phys, *version)) {
                Some(owner) => *owner,
                None => inherited_by_phys.get(phys).copied().flatten().or(actor),
              },
              RowKind::Root => inherited_by_phys.get(phys).copied().flatten().or(actor),
            }
          };
          Some(StorageOwnerByte { owner, byte })
        }
        MutOp::Delete => None,
        _ => continue,
      };
      if let Some(holder) = after
        && holder.owner.is_some()
      {
        txn
          .put(&owner_key, &encode_usage_owner(holder, self.db_id))
          .map_err(Error::from)?;
      } else if old_owner.contains_key(&owner_key) {
        txn.delete(&owner_key).map_err(Error::from)?;
      }
      if live {
        if old_expired {
          let info = old.ok_or(Error::CorruptMeta)?;
          if before.is_some() {
            transition_li.push(ValkeyStorageTransition {
              org_id: self.org_id,
              db_id: self.db_id,
              key: entry.key.clone(),
              at_ms: info.expire_at_ms,
              before,
              after: None,
            });
          }
          if after.is_some() {
            transition_li.push(ValkeyStorageTransition {
              org_id: self.org_id,
              db_id: self.db_id,
              key: entry.key.clone(),
              at_ms: 0,
              before: None,
              after,
            });
          }
        } else if before != after {
          let at_ms = if after.is_none() && before.is_some() {
            inherited_expire_ms.unwrap_or(0)
          } else {
            0
          };
          transition_li.push(ValkeyStorageTransition {
            org_id: self.org_id,
            db_id: self.db_id,
            key: entry.key.clone(),
            at_ms,
            before,
            after,
          });
        }
      }
    }

    if live {
      let mut touched_version: HashSet<(PhysDb, u64)> = HashSet::new();
      for (phys, kind, ..) in row_li {
        if let RowKind::Version(version) = kind {
          touched_version.insert((*phys, *version));
        }
      }
      let mut scanned_version: HashSet<(PhysDb, u64)> = HashSet::new();
      for (idx, (phys, kind, entry, _)) in row_li.iter().enumerate() {
        if !matches!(kind, RowKind::Meta) || entry.op != MutOp::Put || !entry.meta_owns_external {
          continue;
        }
        let Some(version) = entry.meta_version else {
          continue;
        };
        if old_of(idx).and_then(|info| info.meta_version) == Some(version)
          || touched_version.contains(&(*phys, version))
          || !scanned_version.insert((*phys, version))
        {
          continue;
        }
        self
          .collect_owner_transition_li(
            txn,
            *phys,
            version,
            &mut transition_li,
            &mut scanned_version,
          )
          .await?;
        if entry.meta_stream {
          let owned_li = self
            .stream_owned_version_li(&View::Txn(txn), *phys, version)
            .await?;
          for owned in owned_li {
            if !scanned_version.contains(&(*phys, owned)) {
              self
                .collect_owner_transition_li(
                  txn,
                  *phys,
                  owned,
                  &mut transition_li,
                  &mut scanned_version,
                )
                .await?;
            }
          }
        }
      }
    }

    if live && self.txn_source == 0 && !transition_li.is_empty() {
      self
        .usage_txn
        .borrow_mut()
        .entry(start_ts)
        .or_default()
        .extend(transition_li);
    }
    Ok(())
  }

  /// Appends creation transitions for every ownership record of one version.
  async fn collect_owner_transition_li(
    &self,
    txn: &TiKvTxn<B>,
    phys: PhysDb,
    version: u64,
    transition_li: &mut Vec<ValkeyStorageTransition>,
    scanned_version: &mut HashSet<(PhysDb, u64)>,
  ) -> Result<()> {
    scanned_version.insert((phys, version));
    let (begin, end) = usage_owner_version_range(self.org_id, phys, version);
    self
      .keyspace
      .guard_user_range(self.org_id, phys, &begin, &end)?;
    let mut cursor = begin;
    loop {
      let pair_li = self
        .view_scan_phys(&View::Txn(txn), phys, &cursor, &end, 1_024)
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let full = pair_li.len() == 1_024;
      for (owner_key, raw) in pair_li {
        cursor = owner_key.clone();
        cursor.push(0);
        let Some(record) = decode_usage_owner(&raw) else {
          continue;
        };
        let Some(row_key) = usage_owner_row_key(&owner_key) else {
          continue;
        };
        transition_li.push(ValkeyStorageTransition {
          org_id: self.org_id,
          db_id: record.db_id,
          key: row_key,
          at_ms: 0,
          before: None,
          after: Some(record.holder),
        });
      }
      if !full {
        break;
      }
    }
    Ok(())
  }

  /// Publishes staged transitions of a committed transaction.
  pub(crate) fn commit_usage_pending(&self, start_ts: u64, commit_ts: u64) {
    let Some(mut transition_li) = self.usage_txn.borrow_mut().remove(&start_ts) else {
      return;
    };
    let commit_ms = tso_physical_ms(commit_ts);
    for transition in &mut transition_li {
      if transition.at_ms == 0 {
        transition.at_ms = commit_ms;
      }
    }
    if !record_storage_transition_li(&mut transition_li) {
      let sink = self.usage_sink.borrow().clone();
      if let Some(sink) = sink {
        sink(transition_li);
      }
    }
  }

  /// Installs the sink receiving commits made outside a command-scoped log.
  pub fn install_usage_sink<F>(&self, sink: F)
  where
    F: Fn(Vec<ValkeyStorageTransition>) + 'static,
  {
    *self.usage_sink.borrow_mut() = Some(Rc::new(sink));
  }

  /// Drops staged transitions of a transaction that did not commit.
  pub(crate) fn clear_usage_pending(&self, start_ts: u64) {
    self.usage_txn.borrow_mut().remove(&start_ts);
  }

  /// Stages the removal of every ownership record inside one retired range.
  pub(crate) async fn stage_usage_owner_range(
    &self,
    txn: &TiKvTxn<B>,
    begin: &[u8],
    end: &[u8],
  ) -> Result<()> {
    // A rotation without any installed transition log or sink has no consumer
    // for the retired ownership records, so it stays a constant-time metadata
    // switch instead of scanning the retired generation or database range.
    if self.txn_source != 0 || (!has_active_usage_log() && self.usage_sink.borrow().is_none()) {
      return Ok(());
    }
    let start_ts = txn.start_ts();
    let mut cursor = begin.to_vec();
    let mut transition_li = Vec::new();
    loop {
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cursor.clone(),
          end: end.to_vec(),
          limit: 1_024,
          ts: start_ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: "internal_valkey_usage".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?;
      if pair_li.is_empty() {
        break;
      }
      let full = pair_li.len() == 1_024;
      for (owner_key, raw) in pair_li {
        cursor = owner_key.clone();
        cursor.push(0);
        if !is_usage_owner_key(&owner_key) {
          continue;
        }
        let Some(record) = decode_usage_owner(&raw) else {
          continue;
        };
        let Some(row_key) = usage_owner_row_key(&owner_key) else {
          continue;
        };
        transition_li.push(ValkeyStorageTransition {
          org_id: self.org_id,
          db_id: record.db_id,
          key: row_key,
          at_ms: 0,
          before: Some(record.holder),
          after: None,
        });
      }
      if !full {
        break;
      }
    }
    if !transition_li.is_empty() {
      self
        .usage_txn
        .borrow_mut()
        .entry(start_ts)
        .or_default()
        .extend(transition_li);
    }
    Ok(())
  }
}
