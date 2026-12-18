//! Logical database map resolution and `SWAPDB` transactions.
//!
//! Both operations bind a logical database to an org generation and a
//! physical namespace, so they live together outside the core engine state.

use anydb_base::{DatabaseId, TimeoutBudget, cas_backoff_wait};
use anydb_kv::{KvClient, MutationEntry};

use crate::{
  DbMapEntry, Error, Result, ValkeyStore, container_rotate::RotationCommit, db_map_decode_gen,
  db_map_encode, db_map_key, org_gen_decode, org_gen_key, store::View,
};

/// Attempts of one database-map CAS swap before reporting a conflict.
const DB_MAP_CAS_RETRY: u32 = 8;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// Resolves the physical database of one logical database.
  ///
  /// A missing map row falls back to the identity mapping with epoch zero, so a
  /// org that never moved a database keeps working without a bootstrap row.
  pub async fn resolve_db_map(&self, logical_db_id: u64) -> Result<DbMapEntry> {
    let view = self.snapshot_view().await?;
    let key = db_map_key(self.org_id, logical_db_id);
    self.keyspace.guard_db_map_key(self.org_id, &key)?;
    let gen_key = org_gen_key(self.org_id);
    self.keyspace.guard_system_key(self.org_id, &gen_key)?;
    let raw_li = self.view_get_raw(&view, vec![key, gen_key]).await?;
    let org_gen = org_gen_decode(raw_li.get(1).and_then(Option::as_deref))?;
    db_map_decode_gen(
      logical_db_id,
      raw_li.first().and_then(Option::as_deref),
      org_gen,
    )
  }

  /// `SWAPDB`: exchanges the physical databases of two logical databases.
  ///
  /// Both map rows are read and rewritten in one optimistic transaction, so a
  /// swap of two databases with billions of keys costs two metadata writes.
  /// Each swapped entry bumps its epoch, which invalidates every `WATCH`
  /// snapshot and every cached engine of the two databases on every peer.
  pub async fn swap_db(&self, db1: DatabaseId, db2: DatabaseId) -> Result<()> {
    if db1 == db2 {
      return Ok(());
    }
    let key1 = db_map_key(self.org_id, db1.get());
    let key2 = db_map_key(self.org_id, db2.get());
    self.keyspace.guard_db_map_key(self.org_id, &key1)?;
    self.keyspace.guard_db_map_key(self.org_id, &key2)?;
    let gen_key = org_gen_key(self.org_id);
    self.keyspace.guard_system_key(self.org_id, &gen_key)?;
    for attempt in 0..DB_MAP_CAS_RETRY {
      let txn = self.begin_standalone_txn().await?;
      let view = View::Txn(&txn);
      let raw_li = self
        .view_get_raw(&view, vec![key1.clone(), key2.clone(), gen_key.clone()])
        .await?;
      let org_gen = org_gen_decode(raw_li.get(2).and_then(Option::as_deref))?;
      let entry1 = db_map_decode_gen(
        db1.get(),
        raw_li.first().and_then(Option::as_deref),
        org_gen,
      )?;
      let entry2 = db_map_decode_gen(db2.get(), raw_li.get(1).and_then(Option::as_deref), org_gen)?;
      let next1 = DbMapEntry {
        phys: entry2.phys.with_gen(org_gen),
        db_epoch: entry1.db_epoch.saturating_add(1),
      };
      let next2 = DbMapEntry {
        phys: entry1.phys.with_gen(org_gen),
        db_epoch: entry2.db_epoch.saturating_add(1),
      };
      let mutation_li = vec![
        MutationEntry::put(&key1, &db_map_encode(next1)),
        MutationEntry::put(&key2, &db_map_encode(next2)),
      ];
      match self.commit_rotation(txn, mutation_li, &[db1, db2]).await {
        RotationCommit::Done(_) => {
          if self.db_id == db1 {
            self.phys_db.set(next1.phys);
            self.db_epoch.set(next1.db_epoch);
          } else if self.db_id == db2 {
            self.phys_db.set(next2.phys);
            self.db_epoch.set(next2.db_epoch);
          }
          return Ok(());
        }
        RotationCommit::Retry if attempt + 1 < DB_MAP_CAS_RETRY => {
          cas_backoff_wait(attempt, TimeoutBudget::empty()).await?;
        }
        RotationCommit::Retry => return Err(Error::DbEpochMismatch),
        RotationCommit::Fatal(err) => return Err(err),
      }
    }
    Err(Error::DbEpochMismatch)
  }
}
