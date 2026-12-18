//! System-key scans and pub/sub registry sweeps of the GC module.

use std::time::Instant;

use anydb_base::{OrgId, TimeoutBudget};
use anydb_kv::{KvClient, MutationEntry, ReadMode, ScanReq, TiKvTxn};

use super::*;
use crate::{
  Error, Result, ValkeyStore,
  key::{KeyValue, SYS_VALKEY_PUBSUB, SYS_VALKEY_PUBSUB_END},
  store::View,
  system_key::{
    pubsub_end, pubsub_expired, pubsub_key_ts, pubsub_msg_end, pubsub_msg_prefix, system_key_org,
    wake_signal_prefix,
  },
};

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Reclaims unpublished container rewrites via the installed upper-layer hook.
  pub async fn recover_orphan_list_rewrite(&self) -> Result<usize> {
    let hook = self.orphan_rewrite_hook.borrow().clone();
    match hook {
      Some(recover) => recover(self).await,
      None => Ok(0),
    }
  }

  /// Scans one guarded system-key range at the store snapshot timestamp.
  pub async fn scan_system_range(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> Result<Vec<KeyValue>> {
    self.keyspace.guard_system_key(self.org_id, begin)?;
    self.observe_tso().await?;
    Ok(
      self
        .backend
        .scan(ScanReq {
          begin: begin.to_vec(),
          end: end.to_vec(),
          limit,
          ts: self.last_ts(),
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: "internal_valkey_gc".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?,
    )
  }

  /// Commits system-key mutations on this store without fencing a live DB map row.
  pub async fn commit_system_mutations(
    &self,
    txn: TiKvTxn<B>,
    mutation_li: Vec<MutationEntry>,
  ) -> Result<()> {
    self.commit_raw(txn, mutation_li).await
  }

  /// Reclaims expired `SYS_VALKEY_PUBSUB` registry rows.
  ///
  /// Messages are sorted time-first under `pubsub_msg_prefix`, so the sweep
  /// stops as soon as it reaches the first non-expired timestamp. Wake signals
  /// follow under `wake_signal_prefix` and are swept independently. Each page
  /// is read and deleted in one optimistic transaction, so a row refreshed by a
  /// concurrent publisher conflicts instead of being deleted.
  pub async fn drain_pubsub_gc(&self, max_task: usize) -> Result<usize> {
    let max_task = max_task.min(PUBSUB_DRAIN_TASK_MAX);
    if max_task == 0 {
      return Ok(0);
    }
    let mut done = 0_usize;
    let msg_end = pubsub_msg_end(self.org_id);
    done = self
      .drain_pubsub_span(
        pubsub_msg_prefix(self.org_id),
        &msg_end,
        max_task,
        done,
        true,
      )
      .await?;
    if done < max_task {
      let wake_end = pubsub_end(self.org_id);
      done = self
        .drain_pubsub_span(
          wake_signal_prefix(self.org_id),
          &wake_end,
          max_task,
          done,
          false,
        )
        .await?;
    }
    Ok(done)
  }

  /// Sweeps one pub/sub sub-range, optionally early-stopping on fresh `ts_seq`.
  async fn drain_pubsub_span(
    &self,
    begin: Vec<u8>,
    end: &[u8],
    max_task: usize,
    mut done: usize,
    time_ordered: bool,
  ) -> Result<usize> {
    let mut cursor = begin;
    while done < max_task && cursor.as_slice() < end {
      let txn = self
        .begin_standalone_txn()
        .await?
        .with_request_source("internal_valkey_gc");
      let now = self.now_ms(&View::Txn(&txn));
      let pair_li = txn.scan(&cursor, end, PUBSUB_SWEEP_PAGE).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      let mut mutation_li = Vec::new();
      let mut hit_fresh = false;
      for (key, _) in &pair_li {
        self.keyspace.guard_pubsub_key(self.org_id, key)?;
        let ts_seq = pubsub_key_ts(key).ok_or(Error::CorruptMeta)?;
        if pubsub_expired(ts_seq, now) {
          mutation_li.push(MutationEntry::delete(key));
          done += 1;
        } else if time_ordered {
          hit_fresh = true;
          break;
        }
        cursor = key.clone();
        cursor.push(0);
        if done >= max_task {
          break;
        }
      }
      // The pub/sub registry is an org-level system prefix unrelated to any
      // logical or physical database, so sweeping it must not fence a database
      // map row: a rotated physical store has no matching map row of its own.
      self.commit_raw(txn, mutation_li).await?;
      if hit_fresh || done >= max_task || page_len < PUBSUB_SWEEP_PAGE as usize {
        break;
      }
    }
    Ok(done)
  }

  /// Discovers distinct org ids that currently hold rows under `SYS_VALKEY_PUBSUB`.
  ///
  /// Uses one 1-row scan seek per org and jumps past `pubsub_end(org_id)` so a
  /// pure pub/sub org is swept even when it owns no keys in `SYS_VALKEY_GC`.
  pub async fn scan_pubsub_org_page(
    &self,
    cursor: Option<&[u8]>,
    limit: usize,
  ) -> Result<(Vec<OrgId>, Option<Vec<u8>>)> {
    let limit = limit.clamp(1, PUBSUB_ORG_DISCOVER_MAX);
    self.observe_tso().await?;
    let ts = self.last_ts();
    let mut cur = match cursor {
      Some(pos) if pos >= SYS_VALKEY_PUBSUB && pos < SYS_VALKEY_PUBSUB_END => pos.to_vec(),
      _ => SYS_VALKEY_PUBSUB.to_vec(),
    };
    let mut org_li = Vec::new();
    while org_li.len() < limit && cur.as_slice() < SYS_VALKEY_PUBSUB_END {
      let pair_li = self
        .backend
        .scan(ScanReq {
          begin: cur.clone(),
          end: SYS_VALKEY_PUBSUB_END.to_vec(),
          limit: 1,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: "internal_valkey_gc".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?;
      let Some((key, _)) = pair_li.into_iter().next() else {
        return Ok((org_li, None));
      };
      if let Some(org_id) = system_key_org(SYS_VALKEY_PUBSUB, &key) {
        if !org_li.contains(&org_id) {
          org_li.push(org_id);
        }
        cur = pubsub_end(org_id);
      } else {
        cur = key;
        cur.push(0);
      }
    }
    let next_cursor = (cur.as_slice() < SYS_VALKEY_PUBSUB_END).then_some(cur);
    Ok((org_li, next_cursor))
  }
}
