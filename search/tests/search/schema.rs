use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_valkey_search::{
  Document, Error, FieldKind, FieldSource, IndexSchema, JsonStep, OnKind, ParamBag, SearchEngine,
  VectorAlgo,
};

use crate::common::{Fixture, block_on};

fn engine() -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  Fixture::new().engine()
}

fn create_args() -> Vec<&'static str> {
  vec![
    "idx",
    "ON",
    "HASH",
    "PREFIX",
    "1",
    "doc:",
    "LANGUAGE",
    "english",
    "SCHEMA",
    "title",
    "TEXT",
    "WEIGHT",
    "2.0",
    "tags",
    "TAG",
    "SEPARATOR",
    "|",
    "CASESENSITIVE",
    "year",
    "NUMERIC",
    "vec",
    "VECTOR",
    "HNSW",
    "8",
    "TYPE",
    "FLOAT32",
    "DIM",
    "3",
    "DISTANCE_METRIC",
    "COSINE",
    "EF_RUNTIME",
    "20",
  ]
}

fn simple_schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema
}

#[test]
fn creates_reports_and_lists_schema() {
  let engine = engine();
  block_on(async {
    engine.ft_create(&create_args()).await.unwrap();
    let info = engine.ft_info("idx").await.unwrap();
    assert_eq!(info.schema.tokenizer, TsConfig::English);
    assert_eq!(info.schema.on, OnKind::Hash);
    assert_eq!(
      info.schema.prefix_li,
      vec![Box::<[u8]>::from(b"doc:".as_slice())]
    );
    let (_, title) = info.schema.field("title").unwrap();
    assert_eq!(title.kind.text_weight(), Some(2.0));
    let (_, tag) = info.schema.field("tags").unwrap();
    assert_eq!(tag.kind.tag_cfg(), Some(("|", true)));
    let (_, vector) = info.schema.field("vec").unwrap();
    assert_eq!(vector.kind.vector_dim(), Some(3));
    assert_eq!(vector.kind.vector_metric(), Some(VectorMetric::Cosine));
    assert_eq!(vector.kind.vector_algo(), Some(VectorAlgo::Hnsw));
    assert_eq!(vector.kind.vector_hnsw(), Some((16, 64, 20)));
    assert_eq!(engine.ft_list().await.unwrap(), vec![Box::from("idx")]);
    assert_eq!(info.doc_cnt, 0);
  });
}

#[test]
fn builder_registers_the_same_schema() {
  let engine = engine();
  block_on(async {
    engine.create_index(simple_schema()).await.unwrap();
    let info = engine.ft_info("idx").await.unwrap();
    assert_eq!(info.schema.field_li.len(), 2);
    assert_eq!(info.schema.field("title").unwrap().0, 0);
    assert_eq!(info.schema.field("year").unwrap().0, 1);
  });
}

#[test]
fn rejects_duplicate_and_invalid_schemas() {
  let engine = engine();
  block_on(async {
    engine.create_index(simple_schema()).await.unwrap();
    assert!(matches!(
      engine.create_index(simple_schema()).await,
      Err(Error::IndexExists(_))
    ));

    let mut duplicate = IndexSchema::new("dup", TsConfig::Simple).unwrap();
    duplicate.add_text("title", 1.0).unwrap();
    assert!(matches!(
      duplicate.add_text("title", 1.0),
      Err(Error::Schema(_))
    ));

    let mut bad_vector = IndexSchema::new("bad", TsConfig::Simple).unwrap();
    assert!(matches!(
      bad_vector.add_vector("vec", VectorAlgo::Flat, 0, VectorMetric::L2),
      Err(Error::Schema(_))
    ));
    assert!(matches!(
      bad_vector.add_text("title", -1.0),
      Err(Error::Schema(_))
    ));

    assert!(matches!(
      engine.ft_create(&["empty", "SCHEMA"]).await,
      Err(Error::Schema(_))
    ));
    assert!(matches!(
      engine
        .ft_create(&["broken", "SCHEMA", "field", "UNKNOWN"])
        .await,
      Err(Error::Schema(_))
    ));
    assert!(matches!(
      engine
        .ft_create(&[
          "vec", "SCHEMA", "field", "VECTOR", "FLAT", "2", "TYPE", "FLOAT32", "DIM", "3"
        ])
        .await,
      Err(Error::Schema(_))
    ));
  });
}

#[test]
fn parses_on_json_paths_and_attributes() {
  let schema = IndexSchema::parse_create(&[
    "json_idx", "ON", "JSON", "PREFIX", "2", "doc:", "user:", "SCHEMA", "$.title", "AS", "title",
    "TEXT", "NOSTEM", "SORTABLE", "$.tags", "AS", "tags", "TAG", "$.price", "AS", "price",
    "NUMERIC", "NOINDEX",
  ])
  .unwrap();
  assert_eq!(schema.on, OnKind::Json);
  assert_eq!(schema.prefix_li.len(), 2);
  let (_, title) = schema.field("title").unwrap();
  assert!(title.no_stem);
  assert!(title.sortable);
  assert_eq!(
    title.source,
    FieldSource::Json(vec![JsonStep::Key(Box::from("title"))])
  );
  let (_, price) = schema.field("price").unwrap();
  assert!(price.no_index);
  assert!(matches!(price.kind, FieldKind::Numeric));
}

#[test]
fn indexes_and_removes_documents() {
  let engine = engine();
  block_on(async {
    engine.create_index(simple_schema()).await.unwrap();
    let doc = Document::new(1, "doc:1")
      .text("title", "hello rust")
      .number("year", 2020.0);
    engine.add_document("idx", doc).await.unwrap();
    let second = Document::new(2, "doc:2")
      .text("title", "hello valkey")
      .number("year", 2021.0);
    engine.add_document("idx", second).await.unwrap();
    let info = engine.ft_info("idx").await.unwrap();
    assert_eq!(info.doc_cnt, 2);
    assert_eq!(info.row_cnt, 2);
    assert!(engine.remove_document("idx", 1).await.unwrap());
    assert!(!engine.remove_document("idx", 1).await.unwrap());
    let remaining = engine.ft_info("idx").await.unwrap();
    assert_eq!(remaining.doc_cnt, 1);
    assert_eq!(remaining.row_cnt, 1);
    assert!(matches!(
      engine.ft_dropindex(&["idx", "DD"]).await,
      Err(Error::Unsupported(_))
    ));
    engine.ft_dropindex(&["idx"]).await.unwrap();
    assert!(matches!(
      engine.ft_info("idx").await,
      Err(Error::IndexMissing(_))
    ));
    assert!(engine.ft_list().await.unwrap().is_empty());
    assert!(matches!(
      engine.ft_dropindex(&["missing"]).await,
      Err(Error::IndexMissing(_))
    ));
  });
}

#[test]
fn rejects_extra_dropindex_arguments() {
  let engine = engine();
  block_on(async {
    engine.create_index(simple_schema()).await.unwrap();
    assert!(matches!(
      engine.ft_dropindex(&["idx", "DD", "EXTRA"]).await,
      Err(Error::InvalidArg(_))
    ));
    assert!(matches!(
      engine.ft_dropindex(&["idx", "EXTRA"]).await,
      Err(Error::InvalidArg(_))
    ));
    assert!(engine.ft_info("idx").await.is_ok());
  });
}

#[test]
fn rejects_non_finite_and_mistyped_values() {
  let engine = engine();
  block_on(async {
    engine.create_index(simple_schema()).await.unwrap();
    let nan_doc = Document::new(1, "doc:1").number("year", f64::NAN);
    assert!(matches!(
      engine.add_document("idx", nan_doc).await,
      Err(Error::InvalidNumber(_))
    ));
    let mistyped = Document::new(2, "doc:2").text("year", "not a number");
    assert!(matches!(
      engine.add_document("idx", mistyped).await,
      Err(Error::FieldType { .. })
    ));
    engine
      .add_document(
        "idx",
        Document::new(3, "doc:3")
          .text("title", "ok")
          .number("year", 1.0),
      )
      .await
      .unwrap();
  });
}

#[test]
fn rejects_duplicate_document_numbers_without_destroying_data() {
  let engine = engine();
  block_on(async {
    engine.create_index(simple_schema()).await.unwrap();
    engine
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "alpha")
          .number("year", 1.0),
      )
      .await
      .unwrap();
    let err = engine
      .add_document(
        "idx",
        Document::new(1, "doc:2")
          .text("title", "beta")
          .number("year", 2.0),
      )
      .await
      .unwrap_err();
    assert!(matches!(err, Error::DuplicateDocId(1)));
    // The first key must survive the rejected write untouched.
    assert_eq!(
      engine
        .ft_search("idx", "alpha", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(engine.ft_info("idx").await.unwrap().doc_cnt, 1);
    // A free number indexes the second key without touching the first.
    engine
      .add_document(
        "idx",
        Document::new(2, "doc:2")
          .text("title", "beta")
          .number("year", 2.0),
      )
      .await
      .unwrap();
    assert_eq!(
      engine
        .ft_search("idx", "*", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      2
    );
  });
}

#[test]
fn failed_update_keeps_previous_document() {
  let engine = engine();
  block_on(async {
    engine.create_index(simple_schema()).await.unwrap();
    engine
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "original")
          .number("year", 2020.0),
      )
      .await
      .unwrap();
    let bad = Document::new(1, "doc:1").number("year", f64::NAN);
    assert!(matches!(
      engine.add_document("idx", bad).await,
      Err(Error::InvalidNumber(_))
    ));
    assert_eq!(engine.ft_info("idx").await.unwrap().doc_cnt, 1);
    let reply = engine
      .ft_search("idx", "original", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(reply.total, 1);
  });
}

#[test]
fn enforces_declared_prefixes() {
  let engine = engine();
  block_on(async {
    engine
      .ft_create(&["idx", "PREFIX", "1", "doc:", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    engine
      .add_document("idx", Document::new(1, "doc:1").text("title", "hello"))
      .await
      .unwrap();
    assert!(matches!(
      engine
        .add_document("idx", Document::new(2, "other:2").text("title", "hello"))
        .await,
      Err(Error::PrefixMismatch(_))
    ));
    assert_eq!(engine.ft_info("idx").await.unwrap().doc_cnt, 1);
  });
}

#[test]
fn validates_fields_on_an_empty_index() {
  let engine = engine();
  block_on(async {
    engine.create_index(simple_schema()).await.unwrap();
    let param_bag = ParamBag::new();
    assert!(matches!(
      engine
        .ft_search("idx", "@missing:hello", &[], &param_bag)
        .await,
      Err(Error::UnknownField(_))
    ));
    assert!(matches!(
      engine
        .ft_search("idx", "@title:[1 2]", &[], &param_bag)
        .await,
      Err(Error::FieldType { .. })
    ));
    assert!(matches!(
      engine
        .ft_search("idx", "*", &["SORTBY", "@missing"], &param_bag)
        .await,
      Err(Error::SortField(_))
    ));
  });
}

#[test]
fn keeps_index_rows_isolated() {
  let engine = engine();
  block_on(async {
    engine
      .ft_create(&["first", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    engine
      .ft_create(&["second", "SCHEMA", "title", "TEXT"])
      .await
      .unwrap();
    engine
      .add_document("first", Document::new(1, "doc:1").text("title", "alpha"))
      .await
      .unwrap();
    engine
      .add_document("second", Document::new(1, "doc:1").text("title", "beta"))
      .await
      .unwrap();
    let param_bag = ParamBag::new();
    let first = engine
      .ft_search("first", "alpha", &[], &param_bag)
      .await
      .unwrap();
    let second = engine
      .ft_search("second", "beta", &[], &param_bag)
      .await
      .unwrap();
    assert_eq!(first.total, 1);
    assert_eq!(second.total, 1);
    assert_eq!(
      engine
        .ft_search("first", "beta", &[], &param_bag)
        .await
        .unwrap()
        .total,
      0
    );
    assert_eq!(
      engine
        .ft_search("second", "alpha", &[], &param_bag)
        .await
        .unwrap()
        .total,
      0
    );
  });
}

#[test]
fn unknown_index_is_reported() {
  let engine = engine();
  assert!(matches!(
    block_on(engine.index("nope")),
    Err(Error::IndexMissing(_))
  ));
}
