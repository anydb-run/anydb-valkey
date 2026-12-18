//! Low-level KV snapshot scans, epoch CAS loops, and sparse database directory operations.

use core::str::from_utf8;
use std::time::Instant;

use anydb_base::{
  Error as BaseError, LeaseOwnerId, OrgId, TimeoutBudget, cas_backoff_wait, cpu, strinc,
  tso_physical_ms,
};
use anydb_catalog::{CancelAuth, CancelReason, CancelSignal, cancel_signal_prefix};
use anydb_kv::{
  GcPd, GetReq, KvClient, KvError, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg,
};
use anydb_valkey_store::{
  Error as StoreError, KeyValue, Result as StoreResult, SYS_VALKEY_GC, SYS_VALKEY_GC_END,
  SYS_VALKEY_GC_QUARANTINE, SYS_VALKEY_GC_QUARANTINE_END, parse_org_gen_key,
};
use hio::r#trait::RemoteWake;

use crate::{
  backend::ValkeyCoreBackend,
  error::{Error, Result},
  meta_codec::{
    BROADCAST_NODE_ID, cancel_signal_row_key, client_core_id, db_map_logical_id, db_map_range,
    decode_cancel_signal_tail, decode_epoch, decode_user_kill_signal_tail, encode_epoch,
    user_kill_signal_row_key,
  },
  server::ValkeyServer,
};

pub(crate) const META_SCAN_PAGE: u32 = 1_024;
pub(crate) const META_CAS_MAX_RETRY: u32 = 8;
pub(crate) const SESSION_ACL_COOLDOWN_MS: u64 = 1_000;
/// Lifetime of one cross-node cancel signal row.
const CANCEL_SIGNAL_TTL_MS: u64 = 60_000;

pub(crate) enum CasOutcome {
  Committed { next_epoch: u64 },
  StaleEpoch,
}

/// One epoch row plus the half-open entry range guarded by it.
pub(crate) struct EpochScan {
  pub(crate) epoch_key: Vec<u8>,
  pub(crate) begin: Vec<u8>,
  pub(crate) end: Vec<u8>,
}

/// Whether one sync timestamp is still inside a cooldown window.
pub(crate) fn within_cooldown(last_sync_ms: u64, cooldown_ms: u64, now: u64) -> bool {
  last_sync_ms != 0 && cooldown_ms > 0 && now.saturating_sub(last_sync_ms) < cooldown_ms
}

fn next_scan_key(key: &[u8]) -> Vec<u8> {
  let mut next = Vec::with_capacity(key.len().saturating_add(1));
  next.extend_from_slice(key);
  next.push(0);
  next
}

fn map_kv_err(msg: &'static str, err: KvError) -> Error {
  match BaseError::from(err) {
    BaseError::Canceled => Error::Base(BaseError::Canceled),
    BaseError::Timeout(kind) => Error::Base(BaseError::Timeout(kind)),
    _ => Error::Protocol(msg),
  }
}

async fn kv_scan_at_ts<B: KvClient + 'static>(
  client: &B,
  begin: Vec<u8>,
  end: &[u8],
  ts: u64,
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let mut cursor = begin;
  let mut out = Vec::new();
  while cursor.as_slice() < end {
    cpu::checkpoint()?;
    let page = client
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.to_vec(),
        limit: META_SCAN_PAGE,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: "internal_valkey_meta".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .map_err(|err| map_kv_err("valkey metadata scan failed", err))?;
    let page_len = page.len();
    if page_len == 0 {
      break;
    }
    if let Some((last_key, _)) = page.last() {
      cursor = next_scan_key(last_key);
    }
    out.extend(page);
    if page_len < META_SCAN_PAGE as usize {
      break;
    }
  }
  Ok(out)
}

async fn kv_sync_snapshot<B: KvClient + 'static>(
  client: &B,
  epoch_k: Vec<u8>,
  begin: Vec<u8>,
  end: &[u8],
  local_epoch: u64,
) -> Result<Option<(u64, Vec<(Vec<u8>, Vec<u8>)>)>> {
  let ts = client
    .tso()
    .await
    .map_err(|err| map_kv_err("valkey metadata tso failed", err))?;
  let mut li = client
    .get(GetReq {
      key_li: vec![epoch_k],
      ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await
    .map_err(|err| map_kv_err("valkey metadata epoch read failed", err))?;
  let remote_epoch = decode_epoch(li.pop().flatten().as_deref())?;
  if remote_epoch == local_epoch {
    return Ok(None);
  }
  let pair_li = kv_scan_at_ts(client, begin, end, ts).await?;
  Ok(Some((remote_epoch, pair_li)))
}

enum CasOp<'a> {
  MutationLi(&'a [MutationEntry]),
  DeletePrefix { begin: &'a [u8], end: &'a [u8] },
}

async fn run_cas_epoch_txn<B: KvClient + 'static>(
  client: &B,
  epoch_k: &[u8],
  expected_epoch: Option<u64>,
  op: CasOp<'_>,
) -> Result<CasOutcome> {
  for attempt in 0..META_CAS_MAX_RETRY {
    cpu::checkpoint()?;
    let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .map_err(|err| map_kv_err("valkey metadata txn begin failed", err))?;
    let cur_raw = txn
      .get(epoch_k)
      .await
      .map_err(|err| map_kv_err("valkey metadata epoch read failed", err))?;
    let cur_epoch = decode_epoch(cur_raw.as_deref())?;
    if expected_epoch.is_some_and(|expected| cur_epoch != expected) {
      return Ok(CasOutcome::StaleEpoch);
    }
    let next_epoch = cur_epoch
      .checked_add(1)
      .ok_or(Error::Protocol("valkey metadata epoch overflow"))?;
    let mut mutation_li = match op {
      CasOp::MutationLi(entries) => entries.to_vec(),
      CasOp::DeletePrefix { begin, end } => {
        let pair_li = txn_scan_prefix(&txn, begin, end).await?;
        // The epoch row is the first key of the scan range; clearing the
        // entries must never delete the counter this same transaction writes.
        pair_li
          .into_iter()
          .filter(|(k, _)| k.as_slice() != epoch_k)
          .map(|(k, _)| MutationEntry::delete(&k))
          .collect()
      }
    };
    mutation_li.push(MutationEntry::put(epoch_k, &encode_epoch(next_epoch)));
    txn
      .record_mutation_li(mutation_li, epoch_k)
      .map_err(|err| map_kv_err("valkey metadata record failed", err))?;
    cpu::checkpoint()?;
    match txn.commit_in_place().await {
      Ok(_) => {
        return Ok(CasOutcome::Committed { next_epoch });
      }
      Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
        cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
      }
      Err(err) => return Err(map_kv_err("valkey metadata commit failed", err)),
    }
  }
  Err(Error::Protocol("valkey metadata CAS retry exhausted"))
}

async fn txn_scan_prefix<B: KvClient + 'static>(
  txn: &TiKvTxn<B>,
  begin: &[u8],
  end: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
  let mut cursor = begin.to_vec();
  let mut out = Vec::new();
  while cursor.as_slice() < end {
    cpu::checkpoint()?;
    let page = txn
      .scan(&cursor, end, META_SCAN_PAGE)
      .await
      .map_err(|err| map_kv_err("valkey metadata scan failed", err))?;
    let page_len = page.len();
    if page_len == 0 {
      break;
    }
    if let Some((last_key, _)) = page.last() {
      cursor = next_scan_key(last_key);
    }
    out.extend(page);
    if page_len < META_SCAN_PAGE as usize {
      break;
    }
  }
  Ok(out)
}

impl<B: KvClient + 'static> ValkeyCoreBackend<B> {
  /// Scans every raw row of one org table if `remote_epoch != local_epoch`.
  ///
  /// The caller owns the entry-prefix layout and strips the name from each raw
  /// key, so a function registry and an ACL table share one consistent
  /// snapshot-plus-epoch read.
  pub(crate) async fn sync_org_raw_li(
    &self,
    scan: EpochScan,
    local_epoch: u64,
  ) -> Result<Option<(u64, Vec<(Vec<u8>, Vec<u8>)>)>> {
    kv_sync_snapshot(
      self.client(),
      scan.epoch_key,
      scan.begin,
      &scan.end,
      local_epoch,
    )
    .await
  }

  pub(crate) async fn cas_mutate_epoch(
    &self,
    epoch_key: &[u8],
    expected_epoch: Option<u64>,
    mutation_li: &[MutationEntry],
  ) -> Result<CasOutcome> {
    run_cas_epoch_txn(
      self.client(),
      epoch_key,
      expected_epoch,
      CasOp::MutationLi(mutation_li),
    )
    .await
  }

  pub(crate) async fn cas_clear_entry_li(
    &self,
    epoch_key: &[u8],
    begin: &[u8],
    end: &[u8],
  ) -> Result<u64> {
    let outcome = run_cas_epoch_txn(
      self.client(),
      epoch_key,
      None,
      CasOp::DeletePrefix { begin, end },
    )
    .await?;
    match outcome {
      CasOutcome::Committed { next_epoch, .. } => Ok(next_epoch),
      CasOutcome::StaleEpoch => Err(Error::Protocol("valkey flush encountered unexpected epoch")),
    }
  }

  /// Appends one published message to the shared `SYS_VALKEY_PUBSUB` registry.
  ///
  /// The row carries the publisher node in its value and expires through the
  /// bounded `drain_gc` pass, so no peer-to-peer RPC is needed to reach another
  /// compute node.
  pub(crate) async fn publish_row(
    &self,
    org_id: OrgId,
    is_shard: bool,
    channel: &[u8],
    value: &[u8],
  ) -> Result<(Vec<u8>, u64)> {
    for attempt in 0..META_CAS_MAX_RETRY {
      cpu::checkpoint()?;
      let mut txn = TiKvTxn::begin(
        self.client().clone(),
        TxnCfg::optimistic(),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| map_kv_err("valkey pubsub txn begin failed", err))?;
      // Reuse the transaction start timestamp (PD TSO: physical ms plus
      // 18 logical bits) so publishing costs one TSO instead of two.
      let ts = txn.start_ts();
      let key = anydb_valkey_store::pubsub_key(org_id, is_shard, channel, ts);
      txn
        .record_mutation_li(vec![MutationEntry::put(&key, value)], &key)
        .map_err(|err| map_kv_err("valkey pubsub record failed", err))?;
      cpu::checkpoint()?;
      match txn.commit_in_place().await {
        Ok(_) => return Ok((key, ts)),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        Err(err) => return Err(map_kv_err("valkey pubsub commit failed", err)),
      }
    }
    Err(Error::Protocol("valkey pubsub commit retry exhausted"))
  }

  /// Writes one trusted cross-node `CLIENT KILL` signal for `target_node_id`.
  ///
  /// The signal lives under the catalog cancel table, never the pub/sub
  /// registry, so an ordinary client cannot forge it through `PUBLISH`. The
  /// fixed key tail binds the target org and wire client identifier.
  pub(crate) async fn write_cancel_signal(
    &self,
    control: &B,
    target_node_id: u64,
    org_id: OrgId,
    client_id: u64,
  ) -> Result<()> {
    let ts = control
      .tso()
      .await
      .map_err(|err| map_kv_err("valkey cancel tso failed", err))?;
    let signal = CancelSignal {
      origin_id: LeaseOwnerId::new([0_u8; 16]),
      expire_ts_ms: tso_physical_ms(ts).saturating_add(CANCEL_SIGNAL_TTL_MS),
      pid: (client_id & u64::from(u32::MAX)) as u32,
      reason: CancelReason::Terminate,
      auth: CancelAuth::Trusted,
    };
    let value = signal.encode();
    let key = cancel_signal_row_key(target_node_id, org_id, client_id);
    for attempt in 0..META_CAS_MAX_RETRY {
      cpu::checkpoint()?;
      let mut txn = TiKvTxn::begin(
        control.clone(),
        TxnCfg::optimistic(),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| map_kv_err("valkey cancel txn begin failed", err))?;
      txn
        .record_mutation_li(vec![MutationEntry::put(&key, &value)], &key)
        .map_err(|err| map_kv_err("valkey cancel record failed", err))?;
      cpu::checkpoint()?;
      match txn.commit_in_place().await {
        Ok(_) => return Ok(()),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        Err(err) => return Err(map_kv_err("valkey cancel commit failed", err)),
      }
    }
    Err(Error::Protocol("valkey cancel commit retry exhausted"))
  }

  /// Writes one trusted broadcast `CLIENT KILL USER` signal.
  ///
  /// The row lives in the broadcast scope of the catalog cancel table, and the
  /// creation TSO is encoded in its origin bytes, so every core kills exactly
  /// the sessions that existed when the operator issued the command.
  pub(crate) async fn write_user_kill_signal(
    &self,
    control: &B,
    org_id: OrgId,
    skip_client_id: u64,
    user: &[u8],
  ) -> Result<()> {
    let ts = control
      .tso()
      .await
      .map_err(|err| map_kv_err("valkey user kill tso failed", err))?;
    let mut origin = [0_u8; 16];
    origin[..8].copy_from_slice(&ts.to_be_bytes());
    let signal = CancelSignal {
      origin_id: LeaseOwnerId::new(origin),
      expire_ts_ms: tso_physical_ms(ts).saturating_add(CANCEL_SIGNAL_TTL_MS),
      pid: 0,
      reason: CancelReason::Terminate,
      auth: CancelAuth::Trusted,
    };
    let value = signal.encode();
    let key = user_kill_signal_row_key(org_id, skip_client_id, user);
    for attempt in 0..META_CAS_MAX_RETRY {
      cpu::checkpoint()?;
      let mut txn = TiKvTxn::begin(
        control.clone(),
        TxnCfg::optimistic(),
        TimeoutBudget::empty(),
      )
      .await
      .map_err(|err| map_kv_err("valkey user kill txn begin failed", err))?;
      txn
        .record_mutation_li(vec![MutationEntry::put(&key, &value)], &key)
        .map_err(|err| map_kv_err("valkey user kill record failed", err))?;
      cpu::checkpoint()?;
      match txn.commit_in_place().await {
        Ok(_) => return Ok(()),
        Err(err) if err.is_retryable() && attempt + 1 < META_CAS_MAX_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        Err(err) => return Err(map_kv_err("valkey user kill commit failed", err)),
      }
    }
    Err(Error::Protocol("valkey user kill commit retry exhausted"))
  }

  /// Logical databases of one org recorded in `SYS_VALKEY_DB_MAP`.
  ///
  /// Database zero is always included because an org starts there and its
  /// row is only written once a rotation happens. A database that received data
  /// has an identity row written by [`Self::ensure_db`], so this scan discovers
  /// the active set without touching any user key.
  pub(crate) async fn db_logical_li(&self, org_id: OrgId) -> StoreResult<Vec<u64>> {
    let (begin, end) = db_map_range(org_id);
    let ts = self.client().tso().await?;
    let pair_li = kv_scan_at_ts(self.client(), begin, &end, ts)
      .await
      .map_err(BaseError::from)?;
    let mut db_id_li = Vec::with_capacity(pair_li.len() + 1);
    db_id_li.push(0_u64);
    for (raw_key, _) in pair_li {
      cpu::checkpoint()?;
      if parse_org_gen_key(&raw_key).is_some() {
        continue;
      }
      db_id_li.push(db_map_logical_id(&raw_key).map_err(|_| StoreError::CorruptMeta)?);
    }
    db_id_li.sort_unstable();
    db_id_li.dedup();
    Ok(db_id_li)
  }

  /// Reads one bounded page of the global `SYS_VALKEY_GC` queue at `cursor`.
  ///
  /// The caller owns the resume cursor and consumes a bounded prefix of the
  /// page, so no drain ever materializes the whole queue. The scan stays on the
  /// leader without filling block cache because it is background maintenance.
  pub(crate) async fn gc_queue_scan_page(
    &self,
    cursor: Vec<u8>,
    limit: u32,
    byte_max: usize,
  ) -> StoreResult<Vec<KeyValue>> {
    let end = SYS_VALKEY_GC_END.to_vec();
    if cursor.as_slice() < SYS_VALKEY_GC || cursor.as_slice() >= end.as_slice() {
      return Ok(Vec::new());
    }
    cpu::checkpoint()?;
    let ts = self.client().tso().await?;
    self
      .client()
      .scan_byte(
        ScanReq {
          begin: cursor,
          end,
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: "internal_valkey_gc_queue".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        },
        byte_max,
      )
      .await
      .map_err(BaseError::from)
      .map_err(StoreError::from)
  }

  /// Reads one bounded page of quarantined GC rows at `cursor`.
  pub(crate) async fn gc_quarantine_scan_page(
    &self,
    cursor: Vec<u8>,
    limit: u32,
    byte_max: usize,
  ) -> StoreResult<Vec<KeyValue>> {
    let end = SYS_VALKEY_GC_QUARANTINE_END.to_vec();
    if cursor.as_slice() < SYS_VALKEY_GC_QUARANTINE || cursor.as_slice() >= end.as_slice() {
      return Ok(Vec::new());
    }
    cpu::checkpoint()?;
    let ts = self.client().tso().await?;
    self
      .client()
      .scan_byte(
        ScanReq {
          begin: cursor,
          end,
          limit,
          ts,
          mode: ReadMode::Leader,
          busy_threshold_ms: 0,
          not_fill_cache: true,
          request_source: "internal_valkey_gc_quarantine".into(),
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        },
        byte_max,
      )
      .await
      .map_err(BaseError::from)
      .map_err(StoreError::from)
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Consumes every catalog cancel signal addressed to this node and reclaims
  /// the rows.
  ///
  /// A cross-node `CLIENT KILL` writes one row under
  /// `cancel_signal_prefix(local_node_id)`; this pass aborts the matching local
  /// sessions and deletes the rows in one transaction, so a disconnected peer
  /// never leaves a permanent signal behind.
  ///
  /// # Errors
  ///
  /// Returns the scan or commit failure that ended the pass.
  pub async fn consume_cancel_signal(&self) -> Result<usize> {
    let begin = cancel_signal_prefix(self.node_id());
    let end = strinc(&begin).ok_or(Error::Protocol("valkey cancel signal prefix overflow"))?;
    let client = self.control_client();
    let ts = client
      .tso()
      .await
      .map_err(|err| Error::Base(BaseError::from(err)))?;
    let pair_li = client
      .scan(ScanReq {
        begin,
        end,
        limit: 64,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_valkey_cancel".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .map_err(|err| Error::Base(BaseError::from(err)))?;
    // Expiry is judged on the PD TSO that anchored the scan, so a local wall
    // clock skew can never reclaim a live signal or keep a dead one forever.
    let now_ms = tso_physical_ms(ts);
    let mut killed = 0_usize;
    let mut primary = None;
    let mut delete_li = Vec::with_capacity(pair_li.len());
    for (key, value) in pair_li {
      cpu::checkpoint()?;
      let Ok((org_id, client_id)) = decode_cancel_signal_tail(self.node_id(), &key) else {
        // A malformed row inside this node's prefix can never name a session;
        // reclaim it so it does not starve the bounded scan window.
        primary.get_or_insert(key.clone());
        delete_li.push(MutationEntry::delete(&key));
        continue;
      };
      let owned_here = client_core_id(client_id) == self.core_id();
      let Ok(signal) = CancelSignal::decode(&value) else {
        primary.get_or_insert(key.clone());
        delete_li.push(MutationEntry::delete(&key));
        continue;
      };
      if signal.auth != CancelAuth::Trusted
        || signal.reason != CancelReason::Terminate
        || u64::from(signal.pid) != (client_id & u64::from(u32::MAX))
      {
        // A row that cannot pass the trusted-signal validation is corrupt or
        // forged, so it is reclaimed instead of blocking the next scan.
        primary.get_or_insert(key.clone());
        delete_li.push(MutationEntry::delete(&key));
        continue;
      }
      if !owned_here {
        // A live signal of a sibling core is consumed by that core; deleting it
        // here would silently cancel the kill. Only an expired row is garbage.
        if !signal.is_live(now_ms) {
          primary.get_or_insert(key.clone());
          delete_li.push(MutationEntry::delete(&key));
        }
        continue;
      }
      killed = killed.saturating_add(usize::from(self.active.kill_by_id(org_id, client_id) > 0));
      primary.get_or_insert(key.clone());
      delete_li.push(MutationEntry::delete(&key));
    }
    if let Some(primary) = primary {
      cpu::checkpoint()?;
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
        .await
        .map_err(|err| Error::Base(BaseError::from(err)))?;
      txn
        .record_mutation_li(delete_li, &primary)
        .map_err(|err| Error::Base(BaseError::from(err)))?;
      txn
        .commit()
        .await
        .map_err(|err| Error::Base(BaseError::from(err)))?;
    }
    killed = killed.saturating_add(self.consume_user_kill_signal(now_ms).await?);
    Ok(killed)
  }

  /// Applies the broadcast `CLIENT KILL USER` rows of this drain pass.
  ///
  /// A live row is never deleted here: every core of every node scans the same
  /// broadcast scope, so deleting it after one core acted would starve its
  /// siblings. The row expires through its fixed TTL instead, and the origin
  /// stamp keeps a core from applying it twice.
  async fn consume_user_kill_signal(&self, now_ms: u64) -> Result<usize> {
    let begin = cancel_signal_prefix(BROADCAST_NODE_ID);
    let end = strinc(&begin).ok_or(Error::Protocol("valkey user kill prefix overflow"))?;
    let client = self.control_client();
    let ts = client
      .tso()
      .await
      .map_err(|err| Error::Base(BaseError::from(err)))?;
    let pair_li = client
      .scan(ScanReq {
        begin,
        end,
        limit: 64,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_valkey_user_kill".into(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await
      .map_err(|err| Error::Base(BaseError::from(err)))?;
    let mut killed = 0_usize;
    let mut delete_li = Vec::new();
    for (key, value) in pair_li {
      cpu::checkpoint()?;
      let Ok(signal) = CancelSignal::decode(&value) else {
        delete_li.push(MutationEntry::delete(&key));
        continue;
      };
      if signal.auth != CancelAuth::Trusted
        || signal.reason != CancelReason::Terminate
        || signal.pid != 0
      {
        delete_li.push(MutationEntry::delete(&key));
        continue;
      }
      if !signal.is_live(now_ms) {
        delete_li.push(MutationEntry::delete(&key));
        continue;
      }
      let Ok((org_id, skip_client_id, raw_user)) = decode_user_kill_signal_tail(&key) else {
        delete_li.push(MutationEntry::delete(&key));
        continue;
      };
      let Ok(user) = from_utf8(raw_user) else {
        continue;
      };
      let skip = (skip_client_id != 0).then_some(skip_client_id);
      killed = killed.saturating_add(usize::from(
        self
          .active
          .kill_user_once(signal.origin_id.get(), org_id, user, skip)
          > 0,
      ));
    }
    if let Some(primary) = delete_li.first().map(|entry| entry.key.clone()) {
      cpu::checkpoint()?;
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
        .await
        .map_err(|err| Error::Base(BaseError::from(err)))?;
      txn
        .record_mutation_li(delete_li, &primary)
        .map_err(|err| Error::Base(BaseError::from(err)))?;
      txn
        .commit()
        .await
        .map_err(|err| Error::Base(BaseError::from(err)))?;
    }
    Ok(killed)
  }
}
