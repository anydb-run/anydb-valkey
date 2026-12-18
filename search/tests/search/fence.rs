//! Database-map fence of the search write path.
//!
//! The fence re-reads `SYS_VALKEY_DB_MAP` at a fresh timestamp instead of
//! staging a shared lock, so the definition transaction stays one-phase while a
//! concurrent `FLUSHDB`/`SWAPDB` still aborts a stale engine binding.

use anydb_base::{DatabaseId, OrgId};
use anydb_fts_core::TsConfig;
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_search::{Error, IndexSchema, SearchEngine};
use anydb_valkey_store::{PhysDb, ValkeyStore};

use crate::common::{Fixture, block_on};

type Engine = SearchEngine<MockTiKvClient>;

fn schema(name: &str) -> IndexSchema {
  let mut schema = IndexSchema::new(name, TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema
}

fn store(fixture: &Fixture, logical_db_id: u64) -> ValkeyStore<MockTiKvClient> {
  ValkeyStore::new(
    fixture.client(),
    fixture.keyspace.clone(),
    OrgId::new(1),
    DatabaseId::new(logical_db_id),
  )
  .unwrap()
}

#[test]
fn search_writes_avoid_the_database_map_shared_lock() {
  let fixture = Fixture::new();
  let engine = fixture.engine_at(OrgId::new(1), 5, PhysDb::identity(5), 1);
  block_on(engine.create_index(schema("idx"))).unwrap();
  // The fence stages no mutation, so the definition transaction keeps the
  // one-phase commit fast path instead of the two-phase commit a lock forces.
  assert_eq!(fixture.cluster.commit_call_cnt(), 0);
}

#[test]
fn stale_engine_write_is_rejected_after_flush_db() {
  let fixture = Fixture::new();
  let engine = fixture.engine_at(OrgId::new(1), 5, PhysDb::identity(5), 1);
  block_on(engine.create_index(schema("idx"))).unwrap();
  block_on(store(&fixture, 5).flush_db()).unwrap();
  assert!(matches!(
    block_on(engine.create_index(schema("idx2"))),
    Err(Error::DbEpochMismatch)
  ));
}

#[test]
fn stale_engine_write_is_rejected_after_swap_db() {
  let fixture = Fixture::new();
  let engine: Engine = fixture.engine_at(OrgId::new(1), 0, PhysDb::identity(0), 1);
  block_on(engine.create_index(schema("idx"))).unwrap();
  block_on(store(&fixture, 0).swap_db(DatabaseId::new(0), DatabaseId::new(1))).unwrap();
  assert!(matches!(
    block_on(engine.create_index(schema("idx2"))),
    Err(Error::DbEpochMismatch)
  ));
}

#[test]
fn stale_engine_write_is_rejected_after_flush_all() {
  let fixture = Fixture::new();
  let engine = fixture.engine_at(OrgId::new(1), 5, PhysDb::identity(5), 1);
  block_on(engine.create_index(schema("idx"))).unwrap();
  block_on(store(&fixture, 5).flush_all_db()).unwrap();
  assert!(matches!(
    block_on(engine.create_index(schema("idx2"))),
    Err(Error::DbEpochMismatch)
  ));
}

#[test]
fn missing_generation_row_matches_generation_zero_only() {
  let fixture = Fixture::new();
  let stale = fixture.engine_at(OrgId::new(1), 5, PhysDb::identity(5).with_gen(1), 1);
  assert!(matches!(
    block_on(stale.create_index(schema("idx"))),
    Err(Error::DbEpochMismatch)
  ));
  let fresh = fixture.engine_at(OrgId::new(1), 5, PhysDb::identity(5).with_gen(0), 1);
  block_on(fresh.create_index(schema("idx"))).unwrap();
}
