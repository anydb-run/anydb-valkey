//! Database-map lease of the fenced search write path.
//!
//! [`SearchEngine::fence`] turns the fresh leader read of `SYS_VALKEY_DB_MAP`
//! into a [`DbMapLease`], and the commit helper rejects a landing outside that
//! lease window, so a write is never acknowledged after the physical range it
//! targeted was retired by a concurrent `FLUSHDB`/`SWAPDB`.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId, TSO_LOGICAL_BIT};
use anydb_fts_core::TsConfig;
use anydb_kv::{KvClient, KvResult};
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_search::{Document, Error, IndexSchema, SearchEngine, SearchEngineScope};
use anydb_valkey_store::{DbMapEntry, GC_GRACE_MS, PhysDb, ValkeyStore, db_end, db_prefix};

use crate::common::{
  Fixture, KvClientHook, ProxyKvClient, TestSchemaEpoch, block_on, db, org, phys,
};

#[derive(Clone, Default)]
struct StaleLeaseHook {
  call_cnt: Rc<Cell<u64>>,
}

type StaleLeaseClient = ProxyKvClient<StaleLeaseHook>;

impl KvClientHook for StaleLeaseHook {
  async fn on_tso(&self, inner: &MockTiKvClient) -> KvResult<u64> {
    let ts = inner.tso().await?;
    let call = self.call_cnt.get().saturating_add(1);
    self.call_cnt.set(call);
    if call == 1 {
      return Ok(ts);
    }
    Ok(ts.saturating_sub((GC_GRACE_MS << TSO_LOGICAL_BIT) * 2))
  }
}

fn schema(name: &str) -> IndexSchema {
  let mut schema = IndexSchema::new(name, TsConfig::Simple).expect("schema");
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).expect("field");
  schema
}

/// Engine bound to one stale-stamp client over the shared fixture cluster.
fn stale_engine(fixture: &Fixture) -> SearchEngine<StaleLeaseClient> {
  SearchEngine::with_scope(
    StaleLeaseClient::new(fixture.client(), StaleLeaseHook::default()),
    fixture.keyspace.clone(),
    SearchEngineScope::new(
      org(),
      db().get(),
      DbMapEntry {
        phys: phys(),
        db_epoch: 0,
      },
      1,
      TestSchemaEpoch,
    ),
  )
}

fn store(fixture: &Fixture, logical_db_id: u64) -> ValkeyStore<MockTiKvClient> {
  ValkeyStore::new(
    fixture.client(),
    fixture.keyspace.clone(),
    OrgId::new(1),
    DatabaseId::new(logical_db_id),
  )
  .expect("store")
}

/// Rows currently held by one physical range of the fixture cluster.
fn range_row_cnt(fixture: &Fixture, phys_db: PhysDb) -> usize {
  let begin = fixture.physical(&db_prefix(org(), phys_db));
  let end = fixture.physical(&db_end(org(), phys_db));
  fixture
    .cluster
    .scan_range(&begin, &end, fixture.cluster.tso_one(), 4_096)
    .len()
}

#[test]
fn a_commit_past_the_lease_window_is_refused() {
  let fixture = Fixture::new();
  let engine = stale_engine(&fixture);
  // The write itself lands (no lock is staged), but the fence names its lease
  // stamp two windows in the past, so the commit provably landed outside the
  // window and must be reported instead of acknowledged.
  assert!(matches!(
    block_on(engine.create_index(schema("idx"))),
    Err(Error::DbEpochMismatch)
  ));
}

#[test]
fn a_flush_db_race_never_lands_rows_in_the_retired_space() {
  let fixture = Fixture::new();
  let engine = fixture.engine_at(org(), 5, PhysDb::identity(5), 1);
  block_on(async {
    engine.create_index(schema("idx")).await.unwrap();
    let doc = Document::new(1, "doc:1").text("title", "lease row");
    engine.add_document("idx", doc).await.unwrap();
  });
  let retired = PhysDb::identity(5);
  block_on(store(&fixture, 5).flush_db()).expect("the rotation retires identity(5)");
  let row_cnt_after_rotation = range_row_cnt(&fixture, retired);

  // A fenced write that still binds identity(5) reads the new map entry and
  // aborts before prewrite, so no row reaches the retired space.
  assert!(matches!(
    block_on(engine.create_index(schema("idx2"))),
    Err(Error::DbEpochMismatch)
  ));
  assert_eq!(
    range_row_cnt(&fixture, retired),
    row_cnt_after_rotation,
    "a fenced write must not land rows in the retired space"
  );

  // The same write re-staged against the new binding answers ok, so the
  // rejection loses no write: the caller retries on the fresh mapping.
  let lease = block_on(store(&fixture, 5).acquire_db_map_lease()).unwrap();
  let engine = SearchEngine::with_scope(
    fixture.client(),
    fixture.keyspace.clone(),
    SearchEngineScope::new(org(), 5, lease.entry, 1, TestSchemaEpoch),
  );
  block_on(engine.create_index(schema("idx3"))).expect("restaged write");
}
