use anydb_fts_core::TsConfig;
use anydb_valkey_search::{
  CursorKind, CursorReply, CursorSeed, CursorState, Document, Error, IndexSchema, ParamBag,
  SearchIndex,
};

use crate::common::{Fixture, begin, block_on, key_li};

/// Seeds one cursor row directly so a test can control its deadline.
fn seed_cursor(
  fixture: &Fixture,
  index: &SearchIndex,
  cursor_id: u64,
  offset: usize,
  now_ms: u64,
) -> u64 {
  let state = CursorState::open(CursorSeed {
    kind: CursorKind::Search,
    index_version: index.index_version(),
    offset,
    count: 2,
    max_idle_ms: 1,
    query: "*",
    arg_li: &["SORTBY", "year", "ASC"],
    param_bag: ParamBag::new(),
    now_ms,
  });
  let key = index.key().cursor_key(index.index_id(), cursor_id);
  let mut txn = begin(fixture);
  txn.put(&key, &state.encode().unwrap()).unwrap();
  block_on(txn.commit()).unwrap();
  cursor_id
}

fn schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema
}

fn open(fixture: &Fixture) {
  block_on(async {
    let engine = fixture.engine();
    engine.create_index(schema()).await.unwrap();
    for doc_id in 1..=30_u64 {
      engine
        .add_document(
          "idx",
          Document::new(doc_id, &format!("doc:{doc_id}"))
            .text("title", "cursor row")
            .number("year", doc_id as f64),
        )
        .await
        .unwrap();
    }
  });
}

#[test]
fn cursor_pages_are_bounded_and_deleted_when_exhausted() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let first = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "year", "ASC", "WITHCURSOR", "COUNT", "3"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(key_li(&first), vec!["doc:1", "doc:2", "doc:3"]);
    let cursor = first.cursor.unwrap();

    // The stored state is bounded: one compact row independent of the 27
    // remaining hits.
    let index = engine.index("idx").await.unwrap();
    let prefix = fixture.physical(&index.key().cursor_prefix(index.index_id()));
    let row_li: Vec<Vec<u8>> = fixture
      .key_li()
      .into_iter()
      .filter(|key| key.starts_with(&prefix))
      .collect();
    assert_eq!(row_li.len(), 1);
    let raw = fixture
      .cluster
      .get_value(&row_li[0], fixture.cluster.tso_one())
      .unwrap();
    assert!(raw.len() < 512);

    let mut seen = key_li(&first);
    loop {
      let CursorReply::Search(reply) = engine.ft_cursor_read("idx", cursor, 4).await.unwrap()
      else {
        panic!("expected search cursor");
      };
      seen.extend(key_li(&reply));
      if reply.cursor.is_none() {
        break;
      }
    }
    assert_eq!(seen.len(), 30);
    let mut unique = seen.clone();
    unique.sort();
    unique.dedup();
    assert_eq!(unique.len(), 30);
    assert!(!engine.ft_cursor_del("idx", cursor).await.unwrap());
  });
}

#[test]
fn cursor_del_removes_the_state() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let first = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "year", "ASC", "WITHCURSOR", "COUNT", "2"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    let cursor = first.cursor.unwrap();
    assert!(engine.ft_cursor_del("idx", cursor).await.unwrap());
    assert!(matches!(
      engine.ft_cursor_read("idx", cursor, 2).await,
      Err(Error::CursorMissing(_))
    ));
  });
}

#[test]
fn cursor_idle_timeout_removes_the_state() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let index = engine.index("idx").await.unwrap();
    let cursor = seed_cursor(&fixture, &index, 7, 1, 0);
    assert!(matches!(
      engine.ft_cursor_read("idx", cursor, 2).await,
      Err(Error::CursorMissing(_))
    ));
    assert!(!engine.ft_cursor_del("idx", cursor).await.unwrap());
  });
}

#[test]
fn cursor_expiry_follows_the_pd_tso_clock() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let index = engine.index("idx").await.unwrap();
    // A deadline above the mock PD physical clock stays alive, which would be
    // impossible if the local wall clock drove the expiry check.
    let live = seed_cursor(&fixture, &index, 11, 1, 2_000_000);
    let CursorReply::Search(reply) = engine.ft_cursor_read("idx", live, 2).await.unwrap() else {
      panic!("expected search cursor");
    };
    assert_eq!(reply.hit_li.len(), 2);
    // A deadline below the PD physical clock is expired.
    let dead = seed_cursor(&fixture, &index, 12, 1, 0);
    assert!(matches!(
      engine.ft_cursor_read("idx", dead, 2).await,
      Err(Error::CursorMissing(_))
    ));
  });
}

#[test]
fn corrupt_cursor_state_is_rejected() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let index = engine.index("idx").await.unwrap();
    let cursor_id = 9;
    let key = index.key().cursor_key(index.index_id(), cursor_id);
    let mut txn = begin(&fixture);
    txn.put(&key, b"broken").unwrap();
    txn.commit().await.unwrap();
    assert!(matches!(
      engine.ft_cursor_read("idx", cursor_id, 2).await,
      Err(Error::Corrupt(_))
    ));
  });
}

#[test]
fn zero_cursor_count_is_rejected() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    assert!(matches!(
      engine.ft_cursor_read_arg(&["idx", "1", "COUNT", "0"]).await,
      Err(Error::InvalidArg(_))
    ));
    assert!(matches!(
      engine
        .ft_search("idx", "*", &["WITHCURSOR", "COUNT", "0"], &ParamBag::new())
        .await,
      Err(Error::InvalidArg(_))
    ));
    assert!(matches!(
      engine
        .ft_aggregate("idx", "*", &["WITHCURSOR", "COUNT", "0"], &ParamBag::new())
        .await,
      Err(Error::AggregateSyntax(_))
    ));
  });
}

#[test]
fn dropping_the_index_invalidates_open_cursors() {
  let fixture = Fixture::new();
  open(&fixture);
  let engine = fixture.engine();
  block_on(async {
    let first = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "year", "ASC", "WITHCURSOR", "COUNT", "2"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    let cursor = first.cursor.unwrap();
    engine.ft_dropindex(&["idx"]).await.unwrap();
    engine.create_index(schema()).await.unwrap();
    assert!(matches!(
      engine.ft_cursor_read("idx", cursor, 2).await,
      Err(Error::CursorMissing(_))
    ));
  });
}
