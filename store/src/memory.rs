//! Maintained logical memory accounting for the Valkey keyspace.
//!
//! Every committed user-row mutation updates sharded counters of the touched
//! physical databases, their org generation total and the per-version external
//! byte rows in the same transaction. Shards spread concurrent writers so
//! distinct members of one container do not serialize on a shared counter row.
//! Readers such as `DBSIZE`, `INFO memory`, `MEMORY STATS` and `MEMORY USAGE`
//! sum bounded shard rows instead of scanning the database.
//!
//! Logical bytes are the encoded byte sizes (key plus value) of every live
//! user row: container metadata rows, external version rows, chunks, members,
//! index and search rows. System rows and retired versions are excluded.

use std::time::Instant;

use anydb_base::{OrgId, TimeoutBudget};
use anydb_kv::{GetReq, KvClient, MutOp, MutationEntry, ReadMode, ScanReq};
use ihash::{HashSet, HashSetExt};

use crate::{
  Result, ValkeyMeta, ValkeyStore, ValkeyType, decode_meta, encode_meta,
  key::{
    COUNTER_SHARD_CNT, SubTag, counter_shard_of, meta_db_end, meta_db_prefix, parse_meta_key,
    parse_user_key_scope, parse_version_key,
  },
  phys_db::PhysDb,
  system_key::{
    MemStat, db_mem_key, mem_shard_decode, org_mem_key, version_mem_decode, version_mem_key,
  },
  usage::{is_usage_owner_key, usage_owner_key},
};

mod account;
mod usage;

/// Commit-time accounting mode of one mutation batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MemCommitMode {
  /// Rows become visible to readers through their metadata in this batch.
  Live,
  /// Rows of an unpublished version pre-committed for a later copy commit.
  Precommit,
}

/// Eviction policy applied when the org memory limit is reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum MemPolicy {
  /// Reject over-limit writes with the protocol OOM error.
  #[default]
  NoEviction,
  /// Evict keys carrying a TTL, soonest deadline first.
  VolatileTtl,
  /// Evict keys carrying a TTL, least recently written first.
  VolatileLru,
  /// Evict any key, least recently written first.
  AllKeysLru,
}

impl MemPolicy {
  /// Parses one configuration policy name.
  #[must_use]
  pub fn parse(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("noeviction") {
      Some(Self::NoEviction)
    } else if raw.eq_ignore_ascii_case("volatile-ttl") {
      Some(Self::VolatileTtl)
    } else if raw.eq_ignore_ascii_case("volatile-lru") {
      Some(Self::VolatileLru)
    } else if raw.eq_ignore_ascii_case("allkeys-lru") {
      Some(Self::AllKeysLru)
    } else {
      None
    }
  }

  /// Canonical configuration name of the policy.
  #[inline]
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      Self::NoEviction => "noeviction",
      Self::VolatileTtl => "volatile-ttl",
      Self::VolatileLru => "volatile-lru",
      Self::AllKeysLru => "allkeys-lru",
    }
  }

  /// Whether the policy evicts candidate keys instead of rejecting writes.
  #[inline]
  #[must_use]
  pub const fn evicts(self) -> bool {
    !matches!(self, Self::NoEviction)
  }
}

/// Number of maintained counter shards per org, database and version.
const MEM_SHARD_CNT: usize = COUNTER_SHARD_CNT as usize;
/// Bounded snapshot rows remembered per unfinished transaction.
///
/// Bulk writes resolve ten thousand metadata rows in one batch, so the cap is
/// high enough to cover such batches while still bounding a pathological
/// transaction. Read-only sweeps must avoid retaining non-metadata rows; the
/// scan recorder only keeps metadata rows for that reason.
const TXN_READ_CAP: usize = 65_536;
/// Maximum metadata rows sampled by one bounded eviction round.
const EVICT_SAMPLE_MAX: u32 = 64;
/// Maximum bounded eviction rounds one committed write may run.
const EVICT_ROUND_MAX: u32 = 64;

/// Lightweight summary of one staged row mutation.
#[derive(Debug, Clone)]
pub(crate) struct MemMut {
  /// Mutated logical key.
  pub(crate) key: Vec<u8>,
  /// Mutation operation.
  pub(crate) op: MutOp,
  /// Byte length of the written value (`0` for deletes).
  pub(crate) value_len: usize,
  /// Metadata version carried by a metadata `Put`.
  pub(crate) meta_version: Option<u64>,
  /// Whether the metadata `Put` owns external version rows.
  pub(crate) meta_owns_external: bool,
  /// Whether the metadata `Put` is a stream container.
  pub(crate) meta_stream: bool,
}

impl MemMut {
  /// Summarizes one mutation entry of an already staged transaction buffer.
  fn of_buffer(entry: &MutationEntry) -> Result<Self> {
    let (meta_version, meta_owns_external, meta_stream) =
      if entry.op == MutOp::Put && parse_meta_key(&entry.key).is_some() {
        let meta = decode_meta(&entry.value)?;
        (
          Some(meta.version),
          meta.owns_external_rows(),
          meta.kind == ValkeyType::Stream,
        )
      } else {
        (None, false, false)
      };
    Ok(Self {
      key: entry.key.clone(),
      op: entry.op,
      value_len: entry.value.len(),
      meta_version,
      meta_owns_external,
      meta_stream,
    })
  }
}

/// Snapshot facts of one row observed through a transaction view.
#[derive(Debug, Clone, Copy)]
pub(crate) struct OldRow {
  /// Encoded byte size of the key plus its value.
  pub(crate) byte: usize,
  /// Container version of a metadata row.
  pub(crate) meta_version: Option<u64>,
  /// Whether a metadata row owns external version rows.
  pub(crate) meta_owns_external: bool,
  /// Whether a metadata row is a stream container.
  pub(crate) meta_stream: bool,
  /// Logical expiry deadline of a metadata row; zero when persistent.
  pub(crate) expire_at_ms: u64,
}

/// Decodes one optional snapshot row into its accounting facts.
fn decode_old_row(key: &[u8], raw: Option<&[u8]>) -> Option<OldRow> {
  let raw = raw?;
  let (meta_version, meta_owns_external, meta_stream, expire_at_ms) =
    if parse_meta_key(key).is_some() {
      decode_meta(raw)
        .map(|meta| {
          (
            Some(meta.version),
            meta.owns_external_rows(),
            meta.kind == ValkeyType::Stream,
            meta.expire_at_ms,
          )
        })
        .unwrap_or((None, false, false, 0))
    } else {
      (None, false, false, 0)
    };
  Some(OldRow {
    byte: key.len().saturating_add(raw.len()),
    meta_version,
    meta_owns_external,
    meta_stream,
    expire_at_ms,
  })
}

/// Row classification of one logical user key.
pub(crate) enum RowKind {
  /// Container metadata row.
  Meta,
  /// Versioned external row of one container version.
  Version(u64),
  /// Unversioned user row outside the metadata family.
  Root,
}

/// One committing user row together with the physical database and old fetch flag.
pub(crate) type UsageCommitRow = (PhysDb, RowKind, MemMut, bool);

/// Classifies one user row key of this org.
fn row_kind(org_id: OrgId, key: &[u8]) -> Option<(PhysDb, RowKind)> {
  if is_usage_owner_key(key) {
    return None;
  }
  let (key_org, phys) = parse_user_key_scope(key)?;
  if key_org != org_id {
    return None;
  }
  if parse_meta_key(key).is_some() {
    return Some((phys, RowKind::Meta));
  }
  if let Some(parsed) = parse_version_key(key) {
    return Some((phys, RowKind::Version(parsed.version)));
  }
  Some((phys, RowKind::Root))
}

/// Maps one physical user row key onto one maintained counter shard.
///
/// Metadata rows shard by their logical user key while versioned rows shard by
/// their family payload, so concurrent updates of distinct container members
/// land on the same shards as their container's own member counters.
fn row_shard(key: &[u8]) -> u8 {
  if let Some(parsed) = parse_version_key(key) {
    return counter_shard_of(parsed.payload);
  }
  if let Some(parsed) = parse_meta_key(key) {
    return counter_shard_of(parsed.key);
  }
  counter_shard_of(key)
}

/// Reads one batch of logical keys at `ts` directly from the snapshot.
async fn snapshot_get_li<B: KvClient + 'static>(
  store: &ValkeyStore<B>,
  ts: u64,
  key_li: Vec<Vec<u8>>,
) -> Result<Vec<Option<Vec<u8>>>> {
  if key_li.is_empty() {
    return Ok(Vec::new());
  }
  Ok(
    store
      .backend
      .get(GetReq {
        key_li,
        ts,
        mode: ReadMode::Leader,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?,
  )
}

/// Clamps one signed delta into the stored counter range.
#[inline]
fn clamp_i64(value: i128) -> i64 {
  i64::try_from(value).unwrap_or(if value < 0 { i64::MIN } else { i64::MAX })
}

/// Converts one signed shard sum into a non-negative logical total.
#[inline]
fn non_negative(total: i128) -> u64 {
  u64::try_from(total.max(0)).unwrap_or(u64::MAX)
}

/// Per-shard byte and key count change accumulated by one commit.
type ShardDelta = (i128, i128);
/// Decoded signed memory shard value.
type MemShard = (i64, i64);
/// One physical database and its shard index.
type DbShardSlot = (PhysDb, u8);
/// One physical database version identifier.
type VerSlot = (PhysDb, u64);
/// One shard of a version external-byte counter.
type VerShardSlot = (VerSlot, u8);
/// One org shard key paired with its shard index.
type OrgShardKey = (u8, Vec<u8>);
/// One database shard key paired with its slot.
type DbShardKey = (DbShardSlot, Vec<u8>);
/// One version shard key paired with its slot.
type VerShardKey = (VerShardSlot, Vec<u8>);
/// One scanned physical row pair.
type RowPair = (Vec<u8>, Vec<u8>);
/// One bounded eviction candidate.
type EvictCandidate = (Vec<u8>, Vec<u8>, ValkeyMeta, u64, u64, u64);

/// Final old and new values of one version's 64 external byte shards.
struct VersionShards {
  old: [i64; MEM_SHARD_CNT],
  next: [i64; MEM_SHARD_CNT],
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Builds the memory counter keys one mutation batch will need.
  ///
  /// Only touched shards are prefetched; a metadata transition that retires or
  /// publishes a whole version adds the full 64-shard vectors of that version
  /// and its database and org counters. The keys join the fresh database-map
  /// lease read, so a small write incurs no extra read round trip.
  pub(crate) fn prefetch_mem_key_li(
    &self,
    start_ts: u64,
    mutation_li: &[MutationEntry],
  ) -> Vec<Vec<u8>> {
    let mut db_shards: HashSet<DbShardSlot> = HashSet::new();
    let mut org_shards: HashSet<u8> = HashSet::new();
    let mut ver_shards: HashSet<VerShardSlot> = HashSet::new();
    let mut touched_ver: HashSet<VerSlot> = HashSet::new();
    let mut full_ver: HashSet<VerSlot> = HashSet::new();
    let mut old_external_li: Vec<VerSlot> = Vec::new();
    let mut new_external_li: Vec<VerSlot> = Vec::new();
    let mut owner_key_set: HashSet<Vec<u8>> = HashSet::new();
    let recorded = self.txn_read_row.borrow();
    let recorded_bucket = recorded.get(&start_ts);
    let mut visit = |entry: &MemMut| {
      let Some((phys, kind)) = row_kind(self.org_id, &entry.key) else {
        return;
      };
      owner_key_set.insert(usage_owner_key(&entry.key));
      let shard = row_shard(&entry.key);
      match kind {
        RowKind::Meta => {
          db_shards.insert((phys, shard));
          org_shards.insert(shard);
          if let Some(old) = recorded_bucket
            .and_then(|bucket| bucket.get(&entry.key))
            .and_then(|slot| *slot)
            && old.meta_owns_external
            && let Some(version) = old.meta_version
          {
            old_external_li.push((phys, version));
          }
          if entry.meta_owns_external
            && let Some(version) = entry.meta_version
          {
            new_external_li.push((phys, version));
          }
        }
        RowKind::Version(version) => {
          let slot = (phys, version);
          touched_ver.insert(slot);
          ver_shards.insert((slot, shard));
          db_shards.insert((phys, shard));
          org_shards.insert(shard);
        }
        RowKind::Root => {
          db_shards.insert((phys, shard));
          org_shards.insert(shard);
        }
      }
    };
    for entry in mutation_li {
      if !matches!(entry.op, MutOp::Put | MutOp::Delete) {
        continue;
      }
      if let Ok(summary) = MemMut::of_buffer(entry) {
        visit(&summary);
      }
    }
    if let Some(pending) = self.mem_pending.borrow().get(&start_ts) {
      for entry in pending {
        visit(entry);
      }
    }
    drop(recorded);
    for slot in old_external_li {
      if !new_external_li.contains(&slot) {
        full_ver.insert(slot);
      }
    }
    for slot in new_external_li {
      if !touched_ver.contains(&slot) {
        full_ver.insert(slot);
      }
    }
    if self.max_memory.get() > 0 || !full_ver.is_empty() {
      org_shards.extend(0..COUNTER_SHARD_CNT);
    }
    for &(phys, version) in &full_ver {
      for shard in 0..COUNTER_SHARD_CNT {
        db_shards.insert((phys, shard));
        ver_shards.insert(((phys, version), shard));
      }
    }
    let mut key_li = Vec::new();
    let org_gen = self.phys_db.get().org_gen();
    for shard in org_shards {
      key_li.push(org_mem_key(self.org_id, org_gen, shard));
    }
    for (phys, shard) in db_shards {
      key_li.push(db_mem_key(self.org_id, phys, shard));
    }
    for ((phys, version), shard) in ver_shards {
      key_li.push(version_mem_key(self.org_id, phys, version, shard));
    }
    key_li.extend(owner_key_set);
    key_li.sort();
    key_li.dedup();
    key_li
  }

  /// Remembers memory counter rows fetched together with the lease read.
  pub(crate) fn record_mem_prefetch(
    &self,
    start_ts: u64,
    key_li: &[Vec<u8>],
    raw_li: Vec<Option<Vec<u8>>>,
  ) {
    if key_li.is_empty() {
      return;
    }
    let mut outer = self.mem_prefetch.borrow_mut();
    /// Bounded number of unfinished transactions retained per core.
    const PREFETCH_TXN_CAP: usize = 64;
    if outer.len() >= PREFETCH_TXN_CAP && !outer.contains_key(&start_ts) {
      let stale = outer.keys().next().copied();
      if let Some(stale) = stale {
        outer.remove(&stale);
      }
    }
    let bucket = outer.entry(start_ts).or_default();
    for (key, raw) in key_li.iter().zip(raw_li) {
      bucket.insert(key.clone(), raw);
    }
  }

  /// Drops prefetched counter rows of one finished transaction.
  pub(crate) fn clear_mem_prefetch(&self, start_ts: u64) {
    self.mem_prefetch.borrow_mut().remove(&start_ts);
  }

  /// Remembers the snapshot size and metadata version of rows read through a
  /// transaction view.
  ///
  /// The commit-time accounting looks these rows up instead of issuing a second
  /// read for every mutation. The first observation wins, so a read that sees
  /// an earlier buffered write of the same transaction never overwrites the
  /// pre-transaction snapshot value. Recording is capped so a large read-only
  /// scan does not retain one entry per scanned row.
  pub(crate) fn record_txn_read(
    &self,
    start_ts: u64,
    key_li: &[Vec<u8>],
    value_li: &[Option<Vec<u8>>],
  ) {
    if key_li.len() != value_li.len() {
      return;
    }
    let mut outer = self.txn_read_row.borrow_mut();
    /// Bounded number of unfinished transactions retained per core.
    const READ_TXN_CAP: usize = 64;
    if outer.len() >= READ_TXN_CAP && !outer.contains_key(&start_ts) {
      let stale = outer.keys().next().copied();
      if let Some(stale) = stale {
        outer.remove(&stale);
      }
    }
    let bucket = outer.entry(start_ts).or_default();
    for (key, value) in key_li.iter().zip(value_li) {
      if bucket.len() >= TXN_READ_CAP {
        break;
      }
      if key.len() > 1_024 {
        continue;
      }
      if bucket.contains_key(key) {
        continue;
      }
      let Some((key_org, _)) = parse_user_key_scope(key) else {
        continue;
      };
      if key_org != self.org_id {
        continue;
      }
      let info = match value {
        Some(raw) => {
          let (meta_version, meta_owns_external, meta_stream, expire_at_ms) =
            if parse_meta_key(key).is_some() {
              decode_meta(raw)
                .map(|meta| {
                  (
                    Some(meta.version),
                    meta.owns_external_rows(),
                    meta.kind == ValkeyType::Stream,
                    meta.expire_at_ms,
                  )
                })
                .unwrap_or((None, false, false, 0))
            } else {
              (None, false, false, 0)
            };
          Some(OldRow {
            byte: key.len().saturating_add(raw.len()),
            meta_version,
            meta_owns_external,
            meta_stream,
            expire_at_ms,
          })
        }
        None => None,
      };
      bucket.insert(key.clone(), info);
    }
  }

  /// Whether one metadata row existed before the transaction of `start_ts`.
  ///
  /// Returns `None` when the row was never read through the transaction view,
  /// `Some(false)` for an observed absent row and `Some(true)` for an observed
  /// present row.
  pub(crate) fn observed_meta_present(&self, start_ts: u64, meta_key: &[u8]) -> Option<bool> {
    let outer = self.txn_read_row.borrow();
    let bucket = outer.get(&start_ts)?;
    Some(bucket.get(meta_key)?.is_some())
  }

  /// Remembers the snapshot fact of one metadata row loaded directly from a
  /// leader snapshot instead of a transaction view.
  pub(crate) fn record_meta_fact(
    &self,
    start_ts: u64,
    meta_key: &[u8],
    meta: &ValkeyMeta,
  ) -> Result<()> {
    let encoded = encode_meta(meta)?;
    let mut outer = self.txn_read_row.borrow_mut();
    let bucket = outer.entry(start_ts).or_default();
    if bucket.len() >= TXN_READ_CAP || bucket.contains_key(meta_key) {
      return Ok(());
    }
    bucket.insert(
      meta_key.to_vec(),
      Some(OldRow {
        byte: meta_key.len().saturating_add(encoded.len()),
        meta_version: Some(meta.version),
        meta_owns_external: meta.owns_external_rows(),
        meta_stream: meta.kind == ValkeyType::Stream,
        expire_at_ms: meta.expire_at_ms,
      }),
    );
    Ok(())
  }

  /// Remembers snapshot row facts of one transaction scan.
  pub(crate) fn record_txn_scan(&self, start_ts: u64, pair_li: &[RowPair]) {
    if pair_li.is_empty() {
      return;
    }
    let mut outer = self.txn_read_row.borrow_mut();
    let bucket = outer.entry(start_ts).or_default();
    for (key, raw) in pair_li {
      if bucket.len() >= TXN_READ_CAP {
        break;
      }
      if key.len() > 1_024 {
        continue;
      }
      if bucket.contains_key(key) {
        continue;
      }
      let Some((key_org, _)) = parse_user_key_scope(key) else {
        continue;
      };
      if key_org != self.org_id {
        continue;
      }
      let (meta_version, meta_owns_external, meta_stream, expire_at_ms) =
        if parse_meta_key(key).is_some() {
          decode_meta(raw)
            .map(|decoded| {
              (
                Some(decoded.version),
                decoded.owns_external_rows(),
                decoded.kind == ValkeyType::Stream,
                decoded.expire_at_ms,
              )
            })
            .unwrap_or((None, false, false, 0))
        } else if parse_version_key(key).is_some_and(|parsed| parsed.sub_tag == SubTag::Group) {
          (None, false, false, 0)
        } else {
          // Large read-only sweeps scan member or index rows; retaining them
          // would make a search's heap peak scale with the scanned page.
          continue;
        };
      bucket.insert(
        key.clone(),
        Some(OldRow {
          byte: key.len().saturating_add(raw.len()),
          meta_version,
          meta_owns_external,
          meta_stream,
          expire_at_ms,
        }),
      );
    }
  }

  /// Drops the recorded read rows of one finished transaction.
  pub(crate) fn clear_txn_read(&self, start_ts: u64) {
    self.txn_read_row.borrow_mut().remove(&start_ts);
  }

  /// Records summaries of one flushed streaming chunk for its final commit.
  ///
  /// A pipelined flush removes the chunk from the transaction buffer, so the
  /// summary is retained until the owning transaction commits or aborts.
  pub(crate) fn record_flushed_mem_li(&self, start_ts: u64, entry_li: Vec<MemMut>) {
    if entry_li.is_empty() {
      return;
    }
    let mut pending = self.mem_pending.borrow_mut();
    /// Bounded number of unfinished transactions retained per core.
    const PENDING_TXN_CAP: usize = 64;
    if pending.len() >= PENDING_TXN_CAP && !pending.contains_key(&start_ts) {
      let stale = pending.keys().next().copied();
      if let Some(stale) = stale {
        pending.remove(&stale);
      }
    }
    let slot = pending.entry(start_ts).or_default();
    slot.extend(entry_li);
  }

  /// Drops pending flushed summaries of one finished transaction.
  pub(crate) fn clear_mem_pending(&self, start_ts: u64) {
    self.mem_pending.borrow_mut().remove(&start_ts);
  }

  /// Reads and sums one maintained sharded counter vector.
  async fn sum_shard_key_li(&self, key_li: Vec<Vec<u8>>) -> Result<Vec<Option<Vec<u8>>>> {
    let view = self.snapshot_view().await?;
    self.view_get_raw(&view, key_li).await
  }
}

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Maintained logical bytes and live key count of the bound database.
  pub async fn db_memory_stat(&self) -> Result<MemStat> {
    let phys = self.phys_db.get();
    let key_li = (0..COUNTER_SHARD_CNT)
      .map(|shard| db_mem_key(self.org_id, phys, shard))
      .collect();
    let raw_li = self.sum_shard_key_li(key_li).await?;
    let mut used = 0_i128;
    let mut keys = 0_i128;
    for raw in &raw_li {
      let (used_bytes, key_cnt) = mem_shard_decode(raw.as_deref())?;
      used += i128::from(used_bytes);
      keys += i128::from(key_cnt);
    }
    Ok(MemStat {
      used_bytes: non_negative(used),
      key_cnt: non_negative(keys),
    })
  }

  /// Maintained org-wide logical bytes of the bound org generation.
  pub async fn org_used_memory(&self) -> Result<u64> {
    let org_gen = self.phys_db.get().org_gen();
    let key_li = (0..COUNTER_SHARD_CNT)
      .map(|shard| org_mem_key(self.org_id, org_gen, shard))
      .collect();
    let raw_li = self.sum_shard_key_li(key_li).await?;
    let mut used = 0_i128;
    for raw in &raw_li {
      let (used_bytes, _) = mem_shard_decode(raw.as_deref())?;
      used += i128::from(used_bytes);
    }
    Ok(non_negative(used))
  }

  /// Maintained external-row bytes of one container version.
  pub(crate) async fn version_memory(&self, phys: PhysDb, version: u64) -> Result<u64> {
    let key_li = (0..COUNTER_SHARD_CNT)
      .map(|shard| version_mem_key(self.org_id, phys, version, shard))
      .collect();
    let raw_li = self.sum_shard_key_li(key_li).await?;
    let mut used = 0_i128;
    for raw in &raw_li {
      used += i128::from(version_mem_decode(raw.as_deref())?);
    }
    Ok(non_negative(used))
  }
}
