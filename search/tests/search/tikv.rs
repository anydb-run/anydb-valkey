use std::collections::BTreeMap;

use anydb_base::TimeoutBudget;
use anydb_fts_core::TsConfig;
use anydb_kv::{TiKvTxn, TxnCfg};
use anydb_valkey_search::{
  CursorReply, Document, Error, FieldValue, IndexSchema, ParamBag, SearchEngine,
};

use crate::common::{Fixture, block_on, key_li};

type Engine = SearchEngine<anydb_kv_mock::MockTiKvClient>;

fn text_schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Auto).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema.add_tag("color", ",", false).unwrap();
  schema
}

fn two_engines() -> (Fixture, Engine, Engine) {
  let fixture = Fixture::new();
  let first = fixture.engine_in(fixture.cluster.clone());
  let second = fixture.engine_in(fixture.cluster.clone());
  (fixture, first, second)
}

#[test]
fn index_and_documents_are_visible_from_another_instance() {
  let (_fixture, first, second) = two_engines();
  block_on(async {
    first.create_index(text_schema()).await.unwrap();
    assert_eq!(second.ft_list().await.unwrap(), vec![Box::from("idx")]);
    assert_eq!(second.ft_info("idx").await.unwrap().doc_cnt, 0);

    first
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "中文搜索引擎 rust")
          .number("year", 2024.0)
          .tag("color", "red,fast"),
      )
      .await
      .unwrap();
    first
      .add_document(
        "idx",
        Document::new(2, "doc:2")
          .text("title", "hello valkey search")
          .number("year", 2025.0)
          .tag("color", "blue"),
      )
      .await
      .unwrap();

    let reply = second
      .ft_search("idx", "搜索", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(key_li(&reply), vec!["doc:1"]);
    let reply = second
      .ft_search("idx", "rust", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(key_li(&reply), vec!["doc:1"]);
    let reply = second
      .ft_search("idx", "@color:{blue}", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(key_li(&reply), vec!["doc:2"]);

    // Replacing the same key on the writer is immediately visible.
    first
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "updated text")
          .number("year", 2026.0)
          .tag("color", "green"),
      )
      .await
      .unwrap();
    assert_eq!(second.ft_info("idx").await.unwrap().doc_cnt, 2);
    let all = second
      .ft_search("idx", "*", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(all.total, 2);
    let mut all_key_li = key_li(&all);
    all_key_li.sort();
    assert_eq!(all_key_li, vec!["doc:1", "doc:2"]);
    let reply = second
      .ft_search("idx", "@color:{green}", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(key_li(&reply), vec!["doc:1"]);
    assert_eq!(
      second
        .ft_search("idx", "搜索引擎", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );

    // Deleting on the writer removes it from the reader.
    assert!(first.remove_document("idx", 1).await.unwrap());
    assert_eq!(second.ft_info("idx").await.unwrap().doc_cnt, 1);
    assert_eq!(
      second
        .ft_search("idx", "*", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      second
        .ft_search("idx", "@color:{green}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
    assert_eq!(
      second.ft_tagval("idx", "color").await.unwrap(),
      vec![Box::from("blue")]
    );
    assert_eq!(
      second
        .ft_search("idx", "updated", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
  });
}

#[test]
fn transactional_hash_hook_updates_every_node() {
  let (fixture, first, second) = two_engines();
  block_on(async {
    first.create_index(text_schema()).await.unwrap();
    let mut field_map: BTreeMap<Box<str>, FieldValue> = BTreeMap::new();
    field_map.insert(
      Box::from("title"),
      FieldValue::Text(Box::from("hook indexed")),
    );
    field_map.insert(Box::from("year"), FieldValue::Number(2027.0));
    field_map.insert(Box::from("color"), FieldValue::Tag(Box::from("red")));
    let mut txn = TiKvTxn::begin(
      fixture.client(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    first
      .on_hash_write(&mut txn, b"doc:hook", &field_map)
      .await
      .unwrap();
    txn.commit().await.unwrap();
    let index = first.index("idx").await.unwrap();
    first.flush_index(&index).await.unwrap();

    let reply = second
      .ft_search("idx", "hook", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(key_li(&reply), vec!["doc:hook"]);

    let mut txn = TiKvTxn::begin(
      fixture.client(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    first.on_key_delete(&mut txn, b"doc:hook").await.unwrap();
    txn.commit().await.unwrap();
    assert_eq!(second.ft_info("idx").await.unwrap().doc_cnt, 0);
  });
}

#[test]
fn on_json_indexes_paths_vectors_and_tags() {
  let fixture = Fixture::new();
  let writer = fixture.engine_in(fixture.cluster.clone());
  let reader = fixture.engine_in(fixture.cluster.clone());
  block_on(async {
    writer
      .ft_create(&[
        "jit",
        "ON",
        "JSON",
        "PREFIX",
        "1",
        "doc:",
        "SCHEMA",
        "$.title",
        "AS",
        "title",
        "TEXT",
        "$.tags",
        "AS",
        "tags",
        "TAG",
        "$.price",
        "AS",
        "price",
        "NUMERIC",
        "$.vec",
        "AS",
        "vec",
        "VECTOR",
        "HNSW",
        "6",
        "TYPE",
        "FLOAT32",
        "DIM",
        "2",
        "DISTANCE_METRIC",
        "COSINE",
      ])
      .await
      .unwrap();
    let raw = br#"{"title":"json full text","tags":["red","fast"],"price":42,"vec":[1.0,0.0]}"#;
    let mut txn = TiKvTxn::begin(
      fixture.client(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    writer.on_json_write(&mut txn, b"doc:1", raw).await.unwrap();
    txn.commit().await.unwrap();
    let index = writer.index("jit").await.unwrap();
    writer.flush_index(&index).await.unwrap();

    assert_eq!(
      reader
        .ft_search("jit", "@tags:{red}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      reader
        .ft_search("jit", "@price:[40 50]", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    let reply = reader
      .ft_search(
        "jit",
        "*=>[KNN 1 @vec $blob AS dist]",
        &[
          "SORTBY", "dist", "ASC", "PARAMS", "2", "blob", "1,0", "DIALECT", "2",
        ],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(key_li(&reply), vec!["doc:1"]);
    assert!((reply.hit_li[0].score).abs() < 1e-6);

    // An array whose length differs from DIM skips only the vector field: the
    // document and its other indexed fields are still written.
    let bad = br#"{"title":"bad vector","vec":[1.0,0.0,2.0]}"#;
    let mut txn = TiKvTxn::begin(
      fixture.client(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    writer
      .on_json_write(&mut txn, b"doc:bad", bad)
      .await
      .unwrap();
    txn.commit().await.unwrap();
    assert_eq!(
      reader
        .ft_search("jit", "bad", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    let knn = reader
      .ft_search(
        "jit",
        "*=>[KNN 2 @vec $blob AS dist]",
        &[
          "SORTBY", "dist", "ASC", "PARAMS", "2", "blob", "1,0", "DIALECT", "2",
        ],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(key_li(&knn), vec!["doc:1"]);
  });
}

#[test]
fn aliases_and_alter_resolve_over_tikv() {
  let (_fixture, first, second) = two_engines();
  block_on(async {
    first.create_index(text_schema()).await.unwrap();
    first.ft_aliasadd("alias", "idx").await.unwrap();
    assert_eq!(
      second
        .ft_search("alias", "*", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
    first
      .add_document("alias", Document::new(1, "doc:1").text("title", "known"))
      .await
      .unwrap();
    assert_eq!(
      second
        .ft_search("idx", "known", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    second
      .ft_alter(&["idx", "SCHEMA", "ADD", "extra", "TEXT"])
      .await
      .unwrap();
    let info = first.ft_info("idx").await.unwrap();
    assert!(info.schema.field("extra").is_some());
    assert!(matches!(
      second.ft_aliasadd("alias", "idx").await,
      Err(Error::IndexExists(_))
    ));
    assert!(matches!(
      second.ft_aliasadd("idx", "idx").await,
      Err(Error::IndexExists(_))
    ));
    second.ft_aliasupdate("alias", "idx").await.unwrap();
    second.ft_aliasdel("alias").await.unwrap();
    assert!(matches!(
      first.ft_info("alias").await,
      Err(Error::IndexMissing(_))
    ));
  });
}

#[test]
fn explain_and_tagvals_read_persisted_rows() {
  let (_fixture, first, second) = two_engines();
  block_on(async {
    first.create_index(text_schema()).await.unwrap();
    first
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "alpha")
          .tag("color", "red,blue")
          .number("year", 1.0),
      )
      .await
      .unwrap();
    let tag_li = second.ft_tagval("idx", "color").await.unwrap();
    assert_eq!(tag_li, vec![Box::from("blue"), Box::from("red")]);
    let plan = second.ft_explain("idx", "@color:{red}").await.unwrap();
    assert!(plan.contains("color"));
  });
}

#[test]
fn search_cursor_reads_the_next_page() {
  let (_fixture, first, second) = two_engines();
  block_on(async {
    first.create_index(text_schema()).await.unwrap();
    for doc_id in 1..=4 {
      first
        .add_document(
          "idx",
          Document::new(doc_id, &format!("doc:{doc_id}"))
            .text("title", "cursor hit")
            .number("year", doc_id as f64)
            .tag("color", "red"),
        )
        .await
        .unwrap();
    }
    let first_page = second
      .ft_search(
        "idx",
        "cursor",
        &["SORTBY", "year", "ASC", "WITHCURSOR", "COUNT", "2"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(first_page.hit_li.len(), 2);
    let cursor = first_page.cursor.unwrap();
    let reply = second.ft_cursor_read("idx", cursor, 1).await.unwrap();
    match reply {
      CursorReply::Search(reply) => {
        assert_eq!(key_li(&reply), vec!["doc:3"]);
      }
      CursorReply::Aggregate(_) => panic!("expected search cursor"),
    }
    assert!(second.ft_cursor_del("idx", cursor).await.unwrap());
  });
}

#[test]
fn cursor_read_clears_the_cursor_on_the_final_page() {
  let (_fixture, first, second) = two_engines();
  block_on(async {
    first.create_index(text_schema()).await.unwrap();
    for doc_id in 1..=3 {
      first
        .add_document(
          "idx",
          Document::new(doc_id, &format!("doc:{doc_id}"))
            .text("title", "cursor hit")
            .number("year", doc_id as f64),
        )
        .await
        .unwrap();
    }
    let first_page = second
      .ft_search(
        "idx",
        "cursor",
        &["SORTBY", "year", "ASC", "WITHCURSOR", "COUNT", "2"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(first_page.hit_li.len(), 2);
    let cursor = first_page.cursor.unwrap();
    let final_page = second.ft_cursor_read("idx", cursor, 5).await.unwrap();
    match final_page {
      CursorReply::Search(reply) => {
        assert_eq!(key_li(&reply), vec!["doc:3"]);
        assert!(reply.cursor.is_none());
      }
      CursorReply::Aggregate(_) => panic!("expected search cursor"),
    }
    // The final page deleted the cursor row.
    assert!(!second.ft_cursor_del("idx", cursor).await.unwrap());
  });
}

#[test]
fn hash_hook_allocates_distinct_numbers_in_one_transaction() {
  let (fixture, first, second) = two_engines();
  block_on(async {
    first.create_index(text_schema()).await.unwrap();
    let mut txn = TiKvTxn::begin(
      fixture.client(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    for key in [b"doc:one".as_slice(), b"doc:two".as_slice()] {
      let mut field_map: BTreeMap<Box<str>, FieldValue> = BTreeMap::new();
      field_map.insert(
        Box::from("title"),
        FieldValue::Text(Box::from("shared hook")),
      );
      field_map.insert(Box::from("year"), FieldValue::Number(2028.0));
      first
        .on_hash_write(&mut txn, key, &field_map)
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();
    let index = first.index("idx").await.unwrap();
    first.flush_index(&index).await.unwrap();
    let reply = second
      .ft_search("idx", "shared", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(reply.total, 2);
    assert_eq!(second.ft_info("idx").await.unwrap().doc_cnt, 2);
  });
}

#[test]
fn search_issues_no_write_or_commit_rpc() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&[
        "idx",
        "SCHEMA",
        "title",
        "TEXT",
        "vec",
        "VECTOR",
        "HNSW",
        "6",
        "TYPE",
        "FLOAT32",
        "DIM",
        "2",
        "DISTANCE_METRIC",
        "COSINE",
      ])
      .await
      .unwrap();
    engine
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "hello")
          .vector("vec", vec![1.0, 0.0]),
      )
      .await
      .unwrap();
    // Leave one pending HNSW merge behind. A read must not drain it.
    let mut txn = TiKvTxn::begin(
      fixture.client(),
      TxnCfg::optimistic(),
      TimeoutBudget::empty(),
    )
    .await
    .unwrap();
    let mut field_map: BTreeMap<Box<str>, FieldValue> = BTreeMap::new();
    field_map.insert(Box::from("title"), FieldValue::Text(Box::from("pending")));
    field_map.insert(
      Box::from("vec"),
      FieldValue::Vector(vec![0.0_f32, 1.0].into_boxed_slice()),
    );
    engine
      .on_hash_write(&mut txn, b"doc:2", &field_map)
      .await
      .unwrap();
    txn.commit().await.unwrap();
    let prewrite = fixture.cluster.prewrite_call_cnt();
    let commit = fixture.cluster.commit_call_cnt();
    let mut param_bag = ParamBag::new();
    param_bag.insert_blob(
      "blob",
      [1.0_f32, 0.0]
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect(),
    );
    let text = engine
      .ft_search("idx", "hello", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(text.total, 1);
    let knn = engine
      .ft_search("idx", "*=>[KNN 1 @vec $blob AS dist]", &[], &param_bag)
      .await
      .unwrap();
    assert_eq!(knn.total, 1);
    // Reads never prewrite or commit, so a query cannot mutate the cluster.
    assert_eq!(fixture.cluster.prewrite_call_cnt(), prewrite);
    assert_eq!(fixture.cluster.commit_call_cnt(), commit);
  });
}
