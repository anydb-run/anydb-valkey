//! Per-database schema generation fencing for the write hooks.
//!
//! The generation row is bumped by every index-definition transaction. A hook
//! reads that single row first: its absence proves the database has no search
//! index at all, while an unchanged value lets the engine reuse its cached
//! index list instead of scanning every record.

use anydb_base::OrgId;
use anydb_kv::{KvClient, TiKvTxn};
use anydb_valkey_store::PhysDb;

use crate::{
  error::{Error, Result},
  key::parse_schema_gen_key,
};

/// Number of lock-free zero-index epoch shards keyed by `(org_id, phys_db)`.
pub const EPOCH_SHARD_CNT: usize = 256;

/// Cross-core epoch provider backing zero-index cache invalidation.
///
/// `FT.CREATE`/`FT.DROPINDEX` and CDC schema events advance one shard so every
/// engine targeting that database drops its cached zero-index state. Callers
/// supply a shared implementation built on a cross-core primitive instead of
/// storing atomics in this crate.
pub trait SchemaEpoch {
  /// Current monotonic epoch of `shard`.
  fn current(&self, shard: usize) -> u64;

  /// Advances the monotonic epoch of `shard`.
  fn bump(&self, shard: usize);
}

/// High bit tagging the zero-index cache epoch in `SearchEngine`'s generation cache.
pub(crate) const ZERO_GEN_BIT: u64 = 1_u64 << 63;

#[inline]
fn shard_idx(org_id: OrgId, phys_db: PhysDb) -> usize {
  let mixed = org_id.get().wrapping_mul(0x9e37_79b9_7f4a_7c15)
    ^ phys_db.id().wrapping_mul(0xbf58_476d_1ce4_e5b9)
    ^ phys_db.org_gen().wrapping_mul(0x94d0_49bb_1331_11eb)
    ^ u64::from(phys_db.space().tag());
  ((mixed >> 32) ^ mixed) as usize & (EPOCH_SHARD_CNT - 1)
}

/// Current local schema-bump epoch for `(org_id, phys_db)` zero-index validation.
#[inline]
pub(crate) fn current_epoch(epoch: &dyn SchemaEpoch, org_id: OrgId, phys_db: PhysDb) -> u64 {
  epoch.current(shard_idx(org_id, phys_db))
}

/// Advances the schema-bump epoch for `(org_id, phys_db)` so every core/engine
/// targeting that database drops cached zero-index state.
#[inline]
pub fn bump_local<E: SchemaEpoch + ?Sized>(epoch: &E, org_id: OrgId, phys_db: PhysDb) {
  epoch.bump(shard_idx(org_id, phys_db));
}

/// Reads the current generation, or `None` when no index was ever created.
pub(crate) async fn read<B: KvClient + Clone + 'static>(
  txn: &TiKvTxn<B>,
  key: &[u8],
) -> Result<Option<u64>> {
  let Some(raw) = txn.get(key).await? else {
    return Ok(None);
  };
  let raw: [u8; 8] = raw
    .as_slice()
    .try_into()
    .map_err(|_| Error::Corrupt(Box::from("schema generation")))?;
  Ok(Some(u64::from_be_bytes(raw)))
}

/// Reads the current generation and fences it with a shared lock only when present.
///
/// Zero-index databases skip `MutOp::SharedLock` completely so single-region
/// mutations stay one-phase commit (`1PC`).
pub(crate) async fn read_fenced<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  key: &[u8],
) -> Result<Option<u64>> {
  let Some(generation) = read(txn, key).await? else {
    return Ok(None);
  };
  txn.shared_lock_key(key)?;
  Ok(Some(generation))
}

/// Atomically increments the generation inside `txn`.
pub(crate) async fn bump<B: KvClient + Clone + 'static, E: SchemaEpoch + ?Sized>(
  txn: &mut TiKvTxn<B>,
  key: &[u8],
  epoch: &E,
) -> Result<u64> {
  let next = read(txn, key)
    .await?
    .map_or(1, |generation| generation.saturating_add(1));
  txn.put(key, &next.to_be_bytes())?;
  if let Some((org_id, phys_db)) = parse_schema_gen_key(key) {
    bump_local(epoch, org_id, phys_db);
  }
  Ok(next)
}
