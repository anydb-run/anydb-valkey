//! Global discovery of expired orphan list rewrite scopes.

use std::{
  collections::BTreeSet,
  time::{Duration, Instant},
};

use anydb_base::{OrgId, TimeoutBudget, cpu, tso_physical_ms};
use anydb_kv::{KvClient, KvError, MutationEntry, ReadMode, ScanReq, TiKvTxn, TxnCfg};
use anydb_valkey_store::{
  ByteRange, DbSpace, Error as StoreError, GcQuarantineReason, PhysDb, Result as StoreResult,
  SYS_VALKEY_DB_DIR, SYS_VALKEY_DB_DIR_END, SYS_VALKEY_GC_QUARANTINE, SubTag, ValkeyStore,
  ValkeyType, View, encode_gc_quarantine_value,
};

use crate::list_rewrite_marker::{decode_list_rewrite_marker_lease, list_rewrite_marker_key};

/// Page bound of one global orphan discovery scan.
pub const ORPHAN_SCAN_PAGE: u32 = 1_024;
/// Largest number of scan pages read by one discovery round.
pub const ORPHAN_SCAN_PAGE_MAX: usize = 8;
/// Largest number of distinct scopes returned by one discovery round.
pub const ORPHAN_SCOPE_MAX: usize = 32;
/// Wall-clock budget of one discovery round across all its scan pages.
const ORPHAN_SCAN_BUDGET_MS: u64 = 5_000;

/// Decoded global orphan discovery row.
type GlobalKeyPart<'a> = (OrgId, PhysDb, u64, &'a [u8]);

/// Builds one global orphan discovery key sharing the sparse org directory.
#[must_use]
pub(crate) fn list_rewrite_global_key(
  org_id: OrgId,
  phys: PhysDb,
  version: u64,
  key: &[u8],
) -> Vec<u8> {
  let mut out = scope_global_prefix(org_id, phys);
  out.extend_from_slice(&version.to_be_bytes());
  out.extend_from_slice(key);
  out
}

/// Half-open range covering every global orphan discovery row.
#[must_use]
pub(crate) fn list_rewrite_global_range() -> ByteRange {
  (SYS_VALKEY_DB_DIR.to_vec(), SYS_VALKEY_DB_DIR_END.to_vec())
}

/// Inclusive prefix of global orphan discovery rows owned by one physical scope.
fn scope_global_prefix(org_id: OrgId, phys: PhysDb) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DB_DIR.len() + 26);
  out.extend_from_slice(SYS_VALKEY_DB_DIR);
  out.extend_from_slice(&org_id.get().to_be_bytes());
  out.extend_from_slice(&phys.org_gen().to_be_bytes());
  out.push(phys.space().tag());
  out.extend_from_slice(&phys.id().to_be_bytes());
  out.push(SubTag::LIST_REWRITE_INDEX_TAG);
  out
}

/// Exclusive end of global orphan discovery rows owned by one physical scope.
fn scope_global_end(org_id: OrgId, phys: PhysDb) -> Vec<u8> {
  let mut end = scope_global_prefix(org_id, phys);
  if let Some(last) = end.last_mut() {
    *last = last.saturating_add(1);
  }
  end
}

/// Quarantine key preserving `SYS_VALKEY_GC_QUARANTINE || OrgDbHead` ownership.
fn rewrite_quarantine_key(raw_key: &[u8]) -> Option<Vec<u8>> {
  let tail = raw_key.strip_prefix(SYS_VALKEY_DB_DIR)?;
  if tail.len() < 25 {
    return None;
  }
  let mut out = Vec::with_capacity(SYS_VALKEY_GC_QUARANTINE.len() + tail.len());
  out.extend_from_slice(SYS_VALKEY_GC_QUARANTINE);
  out.extend_from_slice(tail);
  Some(out)
}

/// One bounded orphan discovery round with an optional continuation cursor.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct OrphanRewriteScan {
  /// Distinct physical scope owning at least one expired rewrite marker.
  pub scope_li: Vec<(OrgId, PhysDb)>,
  /// Position to resume from when the round hit a page or scope budget, or
  /// when the wall-clock budget ran out or a page scan timed out.
  pub next_cursor: Option<Vec<u8>>,
}

/// Decodes one global orphan discovery key; directory rows return `None`.
fn parse_global_key(raw: &[u8]) -> Option<GlobalKeyPart<'_>> {
  let (prefix, _) = list_rewrite_global_range();
  let rest = raw.strip_prefix(prefix.as_slice())?;
  if rest.len() < 34 || rest[25] != SubTag::LIST_REWRITE_INDEX_TAG {
    return None;
  }
  let org_id = u64::from_be_bytes(rest.get(..8)?.try_into().ok()?);
  if org_id == 0 {
    return None;
  }
  let org_gen = u64::from_be_bytes(rest.get(8..16)?.try_into().ok()?);
  let space = DbSpace::from_tag(*rest.get(16)?)?;
  let db_id = u64::from_be_bytes(rest.get(17..25)?.try_into().ok()?);
  let version = u64::from_be_bytes(rest.get(26..34)?.try_into().ok()?);
  let phys = match space {
    DbSpace::Identity => PhysDb::identity(db_id).with_gen(org_gen),
    DbSpace::Rotation => PhysDb::rotation(db_id).with_gen(org_gen),
    DbSpace::OrgGeneration | DbSpace::Admin => return None,
  };
  Some((OrgId::new(org_id), phys, version, rest.get(34..)?))
}

/// Discovers expired orphan rewrite scopes in one bounded scan round.
///
/// Each round reads at most [`ORPHAN_SCAN_PAGE_MAX`] pages and returns at most
/// [`ORPHAN_SCOPE_MAX`] distinct scopes plus a cursor when more rows remain,
/// so the caller continues on the next GC round instead of unbounded work.
/// Exhausting the wall-clock budget or timing out one page scan also returns
/// the collected scopes with a continuation cursor instead of failing.
pub async fn orphan_rewrite_scan<B: KvClient + 'static>(
  client: &B,
  start: Option<Vec<u8>>,
) -> StoreResult<OrphanRewriteScan> {
  let ts = client.tso().await?;
  let now_ms = tso_physical_ms(ts);
  let (prefix, end) = list_rewrite_global_range();
  let mut cursor = match start {
    Some(cursor) => cursor,
    None => prefix,
  };
  let mut seen: BTreeSet<(OrgId, PhysDb)> = BTreeSet::new();
  let mut page_cnt = 0_usize;
  let deadline = Instant::now() + Duration::from_millis(ORPHAN_SCAN_BUDGET_MS);
  let finish = |seen: &BTreeSet<(OrgId, PhysDb)>, next_cursor: Option<Vec<u8>>| OrphanRewriteScan {
    scope_li: seen.iter().copied().collect(),
    next_cursor,
  };
  loop {
    cpu::checkpoint()?;
    let now = Instant::now();
    if now >= deadline {
      return Ok(finish(&seen, Some(cursor)));
    }
    let page = match client
      .scan(ScanReq {
        begin: cursor.clone(),
        end: end.clone(),
        limit: ORPHAN_SCAN_PAGE,
        ts,
        mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: "internal_valkey_gc_orphan".into(),
        budget: TimeoutBudget::new(Some(deadline), None, None),
        now,
      })
      .await
    {
      Ok(page) => page,
      Err(KvError::Timeout(_)) => return Ok(finish(&seen, Some(cursor))),
      Err(err) => return Err(err.into()),
    };
    let page_len = page.len();
    let Some((last_key, _)) = page.last() else {
      return Ok(finish(&seen, None));
    };
    let mut next_cursor = last_key.clone();
    next_cursor.push(0);
    for (key, value) in page {
      let Some((org_id, phys, ..)) = parse_global_key(&key) else {
        continue;
      };
      let Ok(lease_ms) = decode_list_rewrite_marker_lease(&value) else {
        quarantine_global_row(client, &key, &value, ts).await?;
        continue;
      };
      if seen.contains(&(org_id, phys)) {
        continue;
      }
      if now_ms.saturating_sub(lease_ms) < SubTag::LIST_REWRITE_LEASE_MS {
        continue;
      }
      if seen.len() >= ORPHAN_SCOPE_MAX {
        return Ok(finish(&seen, Some(key)));
      }
      seen.insert((org_id, phys));
    }
    page_cnt = page_cnt.saturating_add(1);
    if page_len < ORPHAN_SCAN_PAGE as usize {
      return Ok(finish(&seen, None));
    }
    if page_cnt >= ORPHAN_SCAN_PAGE_MAX {
      return Ok(finish(&seen, Some(next_cursor)));
    }
    cursor = next_cursor;
  }
}

/// Quarantines a corrupt global rewrite discovery row instead of stalling scans.
async fn quarantine_global_row<B: KvClient + 'static>(
  client: &B,
  key: &[u8],
  value: &[u8],
  now_ts: u64,
) -> StoreResult<()> {
  let Some(qkey) = rewrite_quarantine_key(key) else {
    return Ok(());
  };
  let encoded = encode_gc_quarantine_value(now_ts, GcQuarantineReason::CorruptValue, value);
  let mut txn =
    TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty()).await?;
  txn.record_mutation_li(
    vec![
      MutationEntry::delete(key),
      MutationEntry::put(&qkey, &encoded),
    ],
    key,
  )?;
  match txn.commit_in_place().await {
    Ok(_) => Ok(()),
    Err(err) if err.is_retryable() => Ok(()),
    Err(err) => Err(err.into()),
  }
}

/// Reclaims unpublished list rewrite versions of `store`'s physical scope.
pub(crate) async fn recover_scope_orphan_list_rewrite<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
) -> StoreResult<usize> {
  let org_id = store.org_id();
  let phys = store.phys_db();
  let mut cursor = scope_global_prefix(org_id, phys);
  let end = scope_global_end(org_id, phys);
  let mut cleaned = 0_usize;
  loop {
    let pair_li = store.scan_system_range(&cursor, &end, 64).await?;
    let Some((last_key, _)) = pair_li.last() else {
      return Ok(cleaned);
    };
    let next_cursor = [last_key.as_slice(), &[0]].concat();
    for (global_key, value) in &pair_li {
      let Some((row_org, row_phys, version, user_key)) = parse_global_key(global_key) else {
        quarantine_store_global_row(store, global_key, value, None).await?;
        continue;
      };
      if row_org != org_id || row_phys != phys {
        quarantine_store_global_row(store, global_key, value, None).await?;
        continue;
      }
      if decode_list_rewrite_marker_lease(value).is_err() {
        let marker_key = list_rewrite_marker_key(org_id, phys, version, user_key);
        quarantine_store_global_row(store, global_key, value, Some(&marker_key)).await?;
        continue;
      }
      if recover_one_rewrite(store, global_key, value, version, user_key).await? {
        cleaned = cleaned.saturating_add(1);
      }
    }
    if pair_li.len() < 64 {
      return Ok(cleaned);
    }
    cursor = next_cursor;
  }
}

/// Moves one corrupt scope rewrite row into quarantine without stalling recovery.
async fn quarantine_store_global_row<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  global_key: &[u8],
  value: &[u8],
  marker_key: Option<&[u8]>,
) -> StoreResult<()> {
  let Some(qkey) = rewrite_quarantine_key(global_key) else {
    return Ok(());
  };
  let txn = store.begin_standalone_txn().await?;
  let encoded = encode_gc_quarantine_value(txn.start_ts(), GcQuarantineReason::CorruptValue, value);
  let mut mutation_li = vec![
    MutationEntry::delete(global_key),
    MutationEntry::put(&qkey, &encoded),
  ];
  if let Some(marker) = marker_key {
    mutation_li.push(MutationEntry::delete(marker));
  }
  match store.commit_system_mutations(txn, mutation_li).await {
    Ok(()) => Ok(()),
    Err(StoreError::Kv(KvError::Conflict)) => Ok(()),
    Err(err) => Err(err),
  }
}

async fn recover_one_rewrite<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  global_key: &[u8],
  global_raw: &[u8],
  version: u64,
  user_key: &[u8],
) -> StoreResult<bool> {
  let txn = store.begin_standalone_txn().await?;
  let view = View::Txn(&txn);
  let org_id = store.org_id();
  let phys = store.phys_db();
  let marker_key = list_rewrite_marker_key(org_id, phys, version, user_key);
  let mut row = store.view_get_li(&view, vec![marker_key.clone()]).await?;
  let marker_raw = row.pop().flatten();
  let live = store
    .fetch_meta_view(&view, &[user_key.to_vec()])
    .await?
    .pop()
    .flatten()
    .is_some_and(|meta| meta.kind == ValkeyType::List && meta.version == version);
  let mut mutation_li = vec![MutationEntry::delete(global_key)];
  if live {
    if marker_raw.is_some() {
      mutation_li.push(MutationEntry::delete(&marker_key));
    }
    match store.commit_system_mutations(txn, mutation_li).await {
      Ok(()) | Err(StoreError::Kv(KvError::Conflict)) => return Ok(false),
      Err(err) => return Err(err),
    }
  }
  let raw_for_lease = marker_raw.as_deref().unwrap_or(global_raw);
  let Ok(lease_ms) = decode_list_rewrite_marker_lease(raw_for_lease) else {
    drop(txn);
    quarantine_store_global_row(
      store,
      global_key,
      raw_for_lease,
      marker_raw.as_ref().map(|_| marker_key.as_slice()),
    )
    .await?;
    return Ok(false);
  };
  let now_ms = store.now_ms(&view);
  if now_ms.saturating_sub(lease_ms) < SubTag::LIST_REWRITE_LEASE_MS {
    return Ok(false);
  }
  if marker_raw.is_some() {
    mutation_li.push(MutationEntry::delete(&marker_key));
  }
  store.push_gc_task(version, store.gc_enqueue_ts(), &mut mutation_li)?;
  match store.commit_system_mutations(txn, mutation_li).await {
    Ok(()) => Ok(true),
    Err(StoreError::Kv(KvError::Conflict)) => Ok(false),
    Err(err) => Err(err),
  }
}
