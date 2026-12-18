use anydb_base::TSO_LOGICAL_BIT;
use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_valkey_search::{Document, IndexSchema, ParamBag, VectorAlgo};
use anydb_valkey_store::{
  GcTask, ValkeyStore, gc_queue_end, gc_queue_prefix, version_end, version_start,
};

use crate::common::{Fixture, begin, block_on, db, org, phys};

/// Locates the queued task of one dropped version and reports its stamp.
///
/// The engine names the task with the complete TSO its fence observed, so the
/// test reads the row back from the queue instead of predicting the stamp.
fn queued_task(fixture: &Fixture, version: u64) -> Option<(Vec<u8>, GcTask)> {
  let begin = fixture.physical(&gc_queue_prefix(org(), phys()));
  let end = fixture.physical(&gc_queue_end(org(), phys()));
  fixture
    .cluster
    .scan_range(&begin, &end, fixture.cluster.tso_one(), 64)
    .into_iter()
    .filter_map(|(key, raw)| GcTask::decode(&raw).ok().map(|task| (key, task)))
    .find(|(_, task)| task.phys_db().is_ok() && task.version.get() == version)
}

fn schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema
    .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::Cosine)
    .unwrap();
  schema
}

fn keep_schema() -> IndexSchema {
  let mut schema = IndexSchema::new("keep", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema
}

fn range_cnt(fixture: &Fixture, begin: &[u8], end: &[u8]) -> usize {
  fixture
    .cluster
    .scan_range(begin, end, fixture.cluster.tso_one(), 4_096)
    .len()
}

fn value(fixture: &Fixture, key: &[u8]) -> Option<Vec<u8>> {
  fixture.cluster.get_value(key, fixture.cluster.tso_one())
}

#[test]
fn drop_index_enqueues_one_version_task_and_drain_reclaims_it() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(schema()).await.unwrap();
    engine.create_index(keep_schema()).await.unwrap();
    for doc_id in 1..=6_u64 {
      let doc = Document::new(doc_id, &format!("doc:{doc_id}"))
        .text("title", "gc row")
        .number("year", doc_id as f64)
        .vector("vec", vec![doc_id as f32, 1.0]);
      engine.add_document("idx", doc.clone()).await.unwrap();
      engine.add_document("keep", doc).await.unwrap();
    }
    let index = engine.index("idx").await.unwrap();
    let keep = engine.index("keep").await.unwrap();
    let version = index.index_version();
    let record_key = fixture.physical(&engine.key().record_key("idx").unwrap());
    let keep_record = fixture.physical(&engine.key().record_key("keep").unwrap());
    let schema_gen = fixture.physical(&engine.key().schema_gen_key());
    let drop_begin = fixture.physical(&version_start(org(), phys(), version));
    let drop_end = fixture.physical(&version_end(org(), phys(), version));
    let keep_begin = fixture.physical(&version_start(org(), phys(), keep.index_version()));
    let keep_end = fixture.physical(&version_end(org(), phys(), keep.index_version()));
    assert!(range_cnt(&fixture, &drop_begin, &drop_end) > 0);
    assert!(range_cnt(&fixture, &keep_begin, &keep_end) > 0);

    let scan_before = fixture.cluster.scan_call_cnt();
    engine.ft_dropindex(&["idx"]).await.unwrap();
    // The foreground pass reads only the record and its bounded alias list; it
    // never scans the data rows of the dropped index.
    assert!(fixture.cluster.scan_call_cnt().saturating_sub(scan_before) <= 2);
    assert!(engine.ft_info("idx").await.is_err());
    assert!(value(&fixture, &record_key).is_none());

    // One GC task covers the whole `[version_start, version_end)` interval,
    // named by the complete TSO the fence observed: the stamp shares its
    // physical millisecond with a freshly allocated TSO instead of sitting on
    // the bare millisecond scale the drain would sweep immediately.
    let (_, task) = queued_task(&fixture, version).expect("drop enqueues one task");
    assert_eq!(
      task.enqueued_ts.get() >> TSO_LOGICAL_BIT,
      fixture.cluster.tso_one() >> TSO_LOGICAL_BIT,
      "the GC stamp must be a complete 64-bit TSO: {}",
      task.enqueued_ts.get()
    );
    let task_key = fixture.physical(&task.key().unwrap());
    assert!(value(&fixture, &task_key).is_some());

    let store = ValkeyStore::new(fixture.client(), fixture.keyspace.clone(), org(), db())
      .unwrap()
      .with_clock(|| 0);
    let drain = block_on(store.drain_gc(8)).unwrap();
    // The drain now reports reclaimed versions; the range assertion below
    // proves the whole interval is gone.
    assert!(drain.task_cnt >= 1);
    assert!(value(&fixture, &task_key).is_none());
    assert_eq!(range_cnt(&fixture, &drop_begin, &drop_end), 0);

    // The surviving index, the registry rows and the generation stay intact.
    assert!(range_cnt(&fixture, &keep_begin, &keep_end) > 0);
    assert!(value(&fixture, &keep_record).is_some());
    assert!(value(&fixture, &schema_gen).is_some());
    assert_eq!(engine.ft_info("keep").await.unwrap().doc_cnt, 6);
    assert_eq!(
      engine
        .ft_search("keep", "*", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      6
    );
  });
}

#[test]
fn gc_grace_window_protects_then_reclaims_alias_and_cursor() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(keep_schema()).await.unwrap();
    engine.ft_aliasadd("alias", "keep").await.unwrap();
    for doc_id in 1..=3_u64 {
      let doc = Document::new(doc_id, &format!("doc:{doc_id}")).text("title", "grace row");
      engine.add_document("keep", doc).await.unwrap();
    }
    let index = engine.index("alias").await.unwrap();
    let version = index.index_version();
    let alias_key = fixture.physical(&engine.key().alias_key("alias").unwrap());
    let first = engine
      .ft_search(
        "alias",
        "*",
        &["WITHCURSOR", "COUNT", "1"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    let cursor = first.cursor.unwrap();
    let cursor_key = fixture.physical(&index.key().cursor_key(index.index_id(), cursor));
    assert!(value(&fixture, &cursor_key).is_some());

    engine.ft_dropindex(&["alias"]).await.unwrap();
    // The record and its aliases disappear in the foreground.
    assert!(value(&fixture, &alias_key).is_none());
    // Cursor rows live under the index version and wait for the GC drain.
    assert!(value(&fixture, &cursor_key).is_some());

    let store = ValkeyStore::new(fixture.client(), fixture.keyspace.clone(), org(), db()).unwrap();
    let (_, task) = queued_task(&fixture, version).expect("drop enqueues one task");
    let task_key = fixture.physical(&task.key().unwrap());
    // Inside the real lease window the complete-TSO stamp keeps the version
    // intact: the drain cannot have advanced one whole window past it yet.
    let drain = block_on(store.drain_gc(8)).unwrap();
    assert_eq!(drain.task_cnt, 0);
    assert!(value(&fixture, &task_key).is_some());
    assert!(value(&fixture, &cursor_key).is_some());

    // Age the task past the lease window; the next drain reclaims the version.
    // The aged task moves to the key its own stamp names, so the queue key and
    // the task value keep naming the same stamp.
    let aged = GcTask::new(org(), db(), version, 1);
    let mut txn = begin(&fixture);
    txn.delete(&task.key().unwrap()).unwrap();
    txn.put(&aged.key().unwrap(), &aged.encode()).unwrap();
    txn.commit().await.unwrap();
    let aged_key = fixture.physical(&aged.key().unwrap());
    let drain = block_on(store.drain_gc(8)).unwrap();
    assert!(drain.task_cnt >= 1);
    assert!(value(&fixture, &aged_key).is_none());
    assert!(value(&fixture, &cursor_key).is_none());
  });
}

#[test]
fn flush_db_removes_every_search_row_and_invalidates_the_cache() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(schema()).await.unwrap();
    engine.ft_aliasadd("alias", "idx").await.unwrap();
    for doc_id in 1..=5_u64 {
      let doc = Document::new(doc_id, &format!("doc:{doc_id}"))
        .text("title", "flush row")
        .vector("vec", vec![doc_id as f32, 1.0]);
      engine.add_document("idx", doc).await.unwrap();
    }
    let index = engine.index("idx").await.unwrap();
    let version = index.index_version();
    let data_begin = fixture.physical(&version_start(org(), phys(), version));
    let data_end = fixture.physical(&version_end(org(), phys(), version));
    assert!(range_cnt(&fixture, &data_begin, &data_end) > 0);
    let record_key = fixture.physical(&engine.key().record_key("idx").unwrap());
    let alias_key = fixture.physical(&engine.key().alias_key("alias").unwrap());
    let schema_gen = fixture.physical(&engine.key().schema_gen_key());

    engine.flush_db().await.unwrap();
    assert!(engine.ft_list().await.unwrap().is_empty());
    assert!(engine.ft_info("idx").await.is_err());
    assert!(engine.ft_info("alias").await.is_err());
    assert!(value(&fixture, &record_key).is_none());
    assert!(value(&fixture, &alias_key).is_none());
    assert!(value(&fixture, &schema_gen).is_none());

    // The write hook sees the invalidated cache and short-circuits.
    let mut txn = begin(&fixture);
    assert!(
      engine
        .on_hash_raw_write(&mut txn, b"doc:1", &[])
        .await
        .unwrap()
        .is_empty()
    );
    drop(txn);

    // The queued index version is reclaimed by the shared GC drain.
    let store = ValkeyStore::new(fixture.client(), fixture.keyspace.clone(), org(), db())
      .unwrap()
      .with_clock(|| 0);
    let drain = block_on(store.drain_gc(16)).unwrap();
    assert!(drain.task_cnt >= 1);
    assert_eq!(range_cnt(&fixture, &data_begin, &data_end), 0);
  });
}

#[test]
fn user_container_gc_never_touches_the_search_registry() {
  use anydb_valkey_search::SEARCH_META_ROOT_TAG;
  use anydb_valkey_store::db_prefix;

  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(keep_schema()).await.unwrap();
    let record_key = engine.key().record_key("keep").unwrap();
    let mut meta_prefix = db_prefix(org(), phys());
    meta_prefix.push(SEARCH_META_ROOT_TAG);
    assert!(record_key.starts_with(&meta_prefix));
    let physical_record = fixture.physical(&record_key);
    assert!(value(&fixture, &physical_record).is_some());
    assert_eq!(
      value(&fixture, &physical_record).unwrap()[0],
      anydb_valkey_search::ROW_FORMAT_VER
    );

    // Destroy the whole version-1 interval, the timestamp a low-TSO test
    // cluster hands to its first user container.
    let mut txn = begin(&fixture);
    let task = GcTask::new(org(), db(), 1, 0);
    txn.put(&task.key().unwrap(), &task.encode()).unwrap();
    txn.commit().await.unwrap();
    let store = ValkeyStore::new(fixture.client(), fixture.keyspace.clone(), org(), db())
      .unwrap()
      .with_clock(|| 0);
    let drain = block_on(store.drain_gc(8)).unwrap();
    assert!(drain.task_cnt >= 1);
    assert!(value(&fixture, &physical_record).is_some());
    assert!(engine.ft_info("keep").await.is_ok());
    assert_eq!(
      engine
        .ft_search("keep", "*", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
  });
}
