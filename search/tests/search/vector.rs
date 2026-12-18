use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_valkey_search::{
  Document, Error, IndexSchema, ParamBag, SearchEngine, SearchReply, VectorAlgo,
  parse_vector_metric,
};

use crate::common::{Fixture, blob, block_on, key_li};

fn engine() -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  Fixture::new().engine()
}

fn create(metric: &str) -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  let engine = engine();
  block_on(async {
    engine
      .ft_create(&[
        "idx",
        "SCHEMA",
        "title",
        "TEXT",
        "category",
        "TAG",
        "vec",
        "VECTOR",
        "HNSW",
        "12",
        "TYPE",
        "FLOAT32",
        "DIM",
        "2",
        "DISTANCE_METRIC",
        metric,
        "M",
        "8",
        "EF_CONSTRUCTION",
        "32",
        "EF_RUNTIME",
        "16",
      ])
      .await
      .unwrap();
    for doc in doc_li() {
      engine.add_document("idx", doc).await.unwrap();
    }
  });
  engine
}

fn doc_li() -> Vec<Document> {
  vec![
    Document::new(1, "doc:1")
      .text("title", "one")
      .tag("category", "a")
      .vector("vec", vec![1.0, 0.0]),
    Document::new(2, "doc:2")
      .text("title", "two")
      .tag("category", "b")
      .vector("vec", vec![0.0, 5.0]),
    Document::new(3, "doc:3")
      .text("title", "three")
      .tag("category", "a")
      .vector("vec", vec![2.0, 0.0]),
  ]
}

fn knn(
  engine: &SearchEngine<anydb_kv_mock::MockTiKvClient>,
  raw: &str,
  value: &[f32],
) -> SearchReply {
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(value));
  block_on(engine.ft_search("idx", raw, &["WITHSCORES"], &param_bag)).unwrap()
}

#[test]
fn orders_by_cosine_distance() {
  let engine = create("COSINE");
  let reply = knn(&engine, "*=>[KNN 3 @vec $blob AS score]", &[2.0, 0.0]);
  assert_eq!(key_li(&reply), vec!["doc:1", "doc:3", "doc:2"]);
  assert!((reply.hit_li[0].score - 0.0).abs() < 1e-6);
  assert!((reply.hit_li[1].score - 0.0).abs() < 1e-6);
  assert!((reply.hit_li[2].score - 1.0).abs() < 1e-6);
}

#[test]
fn orders_by_squared_l2_distance() {
  let engine = create("L2");
  let reply = knn(&engine, "*=>[KNN 3 @vec $blob AS score]", &[2.0, 0.0]);
  assert_eq!(key_li(&reply), vec!["doc:3", "doc:1", "doc:2"]);
  assert!((reply.hit_li[0].score - 0.0).abs() < 1e-6);
  assert!((reply.hit_li[1].score - 1.0).abs() < 1e-6);
  assert!((reply.hit_li[2].score - 29.0).abs() < 1e-5);
}

#[test]
fn orders_by_negative_inner_product() {
  let engine = create("IP");
  let reply = knn(&engine, "*=>[KNN 3 @vec $blob AS score]", &[2.0, 0.0]);
  assert_eq!(key_li(&reply), vec!["doc:3", "doc:1", "doc:2"]);
  assert!((reply.hit_li[0].score + 4.0).abs() < 1e-6);
  assert!((reply.hit_li[1].score + 2.0).abs() < 1e-6);
  assert!((reply.hit_li[2].score - 0.0).abs() < 1e-6);
}

#[test]
fn combines_knn_with_a_filter_and_ef_runtime() {
  let engine = create("COSINE");
  let filtered = knn(
    &engine,
    "@category:{a}=>[KNN 2 @vec $blob AS score]",
    &[2.0, 0.0],
  );
  assert_eq!(key_li(&filtered), vec!["doc:1", "doc:3"]);
  let limited = knn(
    &engine,
    "*=>[KNN 1 @vec $blob AS score EF_RUNTIME 32]",
    &[2.0, 0.0],
  );
  assert_eq!(key_li(&limited), vec!["doc:1"]);
}

#[test]
fn accepts_decimal_vector_parameters() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_text("blob", "2.0, 0.0");
  let reply =
    block_on(engine.ft_search("idx", "*=>[KNN 3 @vec $blob AS score]", &[], &param_bag)).unwrap();
  assert_eq!(key_li(&reply), vec!["doc:1", "doc:3", "doc:2"]);
}

#[test]
fn accepts_params_and_dialect_options() {
  let engine = create("COSINE");
  let reply = block_on(engine.ft_search(
    "idx",
    "*=>[KNN 2 @vec $blob]",
    &["PARAMS", "2", "blob", "2,0", "DIALECT", "2"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(key_li(&reply), vec!["doc:1", "doc:3"]);
  // The default distance field is injected into a full projection.
  assert!(
    reply.hit_li[0]
      .field_li
      .iter()
      .any(|(name, _)| name.as_ref() == "__vec_score")
  );
  let explicit = block_on(engine.ft_search(
    "idx",
    "*=>[KNN 1 @vec $blob AS dist]",
    &[
      "RETURN", "1", "dist", "SORTBY", "dist", "ASC", "PARAMS", "2", "blob", "2,0", "DIALECT", "4",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(explicit.hit_li[0].field_li[0].0.as_ref(), "dist");
}

#[test]
fn supports_vector_range_queries() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_text("blob", "2.0, 0.0");
  let reply = block_on(engine.ft_search(
    "idx",
    "@vec:[VECTOR_RANGE 0.5 $blob]",
    &["SORTBY", "title", "ASC"],
    &param_bag,
  ))
  .unwrap();
  assert_eq!(key_li(&reply), vec!["doc:1", "doc:3"]);
}

#[test]
fn rejects_non_finite_and_mismatched_vectors() {
  let engine = engine();
  block_on(async {
    engine
      .ft_create(&[
        "idx",
        "SCHEMA",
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
    let nan_doc = Document::new(1, "doc:1").vector("vec", vec![1.0, f32::NAN]);
    assert!(matches!(
      engine.add_document("idx", nan_doc).await,
      Err(Error::VectorNotFinite(_))
    ));
    let inf_doc = Document::new(2, "doc:2").vector("vec", vec![f32::INFINITY, 1.0]);
    assert!(matches!(
      engine.add_document("idx", inf_doc).await,
      Err(Error::VectorNotFinite(_))
    ));
    let short_doc = Document::new(3, "doc:3").vector("vec", vec![1.0]);
    assert!(matches!(
      engine.add_document("idx", short_doc).await,
      Err(Error::VectorDim { .. })
    ));
    engine
      .add_document(
        "idx",
        Document::new(4, "doc:4").vector("vec", vec![1.0, 0.0]),
      )
      .await
      .unwrap();
    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&[1.0, 0.0, 0.0]));
    assert!(matches!(
      engine
        .ft_search("idx", "*=>[KNN 1 @vec $blob AS score]", &[], &param_bag)
        .await,
      Err(Error::VectorDim { .. })
    ));
    let empty = ParamBag::new();
    assert!(matches!(
      engine
        .ft_search("idx", "*=>[KNN 1 @vec $blob AS score]", &[], &empty)
        .await,
      Err(Error::MissingParam(_))
    ));
  });
}

#[test]
fn rejects_knn_on_non_vector_fields() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(&[2.0, 0.0]));
  let err = block_on(engine.ft_search("idx", "*=>[KNN 1 @title $blob AS score]", &[], &param_bag))
    .unwrap_err();
  assert!(matches!(err, Error::FieldType { .. }));
}

#[test]
fn respects_return_projection_for_knn_scores() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(&[2.0, 0.0]));
  let reply = block_on(engine.ft_search(
    "idx",
    "*=>[KNN 1 @vec $blob AS score]",
    &["RETURN", "1", "title"],
    &param_bag,
  ))
  .unwrap();
  let hit = &reply.hit_li[0];
  assert_eq!(hit.field_li.len(), 1);
  assert_eq!(hit.field_li[0].0.as_ref(), "title");
}

#[test]
fn honors_descending_distance_sort() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(&[2.0, 0.0]));
  let reply = block_on(engine.ft_search(
    "idx",
    "*=>[KNN 3 @vec $blob AS score]",
    &["SORTBY", "score", "DESC"],
    &param_bag,
  ))
  .unwrap();
  assert_eq!(key_li(&reply), vec!["doc:2", "doc:1", "doc:3"]);
  assert!(reply.hit_li[0].score > reply.hit_li[2].score);
}

#[test]
fn knn_applies_inkey_and_filter_before_truncating() {
  let engine = engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_numeric("price").unwrap();
    schema
      .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::L2)
      .unwrap();
    engine.create_index(schema).await.unwrap();
    for doc_id in 1..=6_u64 {
      engine
        .add_document(
          "idx",
          Document::new(doc_id, &format!("doc:{doc_id}"))
            .number("price", (doc_id as f64) * 10.0)
            .vector("vec", vec![doc_id as f32, 0.0]),
        )
        .await
        .unwrap();
    }
    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&[1.0, 0.0]));
    // The two nearest vectors are filtered out by INKEYS and FILTER; the
    // stage must still return the requested two eligible hits.
    let reply = block_on(engine.ft_search(
      "idx",
      "*=>[KNN 2 @vec $blob AS dist]",
      &[
        "FILTER", "price", "40", "+inf", "INKEYS", "2", "doc:5", "doc:6", "SORTBY", "dist", "ASC",
      ],
      &param_bag,
    ))
    .unwrap();
    assert_eq!(key_li(&reply), vec!["doc:5", "doc:6"]);
  });
}

#[test]
fn return_projects_default_and_aliased_distance_fields() {
  let engine = create("COSINE");
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(&[2.0, 0.0]));
  let default = block_on(engine.ft_search(
    "idx",
    "*=>[KNN 1 @vec $blob]",
    &["RETURN", "1", "__vec_score"],
    &param_bag,
  ))
  .unwrap();
  assert_eq!(default.hit_li[0].field_li[0].0.as_ref(), "__vec_score");
  let aliased = block_on(engine.ft_search(
    "idx",
    "*=>[KNN 1 @vec $blob AS dist]",
    &["RETURN", "3", "dist", "AS", "my_dist"],
    &param_bag,
  ))
  .unwrap();
  assert_eq!(aliased.hit_li[0].field_li[0].0.as_ref(), "my_dist");
}

#[test]
fn vector_range_scans_every_document() {
  let engine = engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema
      .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::L2)
      .unwrap();
    engine.create_index(schema).await.unwrap();
    for doc_id in 1..=60_u64 {
      engine
        .add_document(
          "idx",
          Document::new(doc_id, &format!("doc:{doc_id}")).vector("vec", vec![doc_id as f32, 0.0]),
        )
        .await
        .unwrap();
    }
    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&[0.0, 0.0]));
    let reply = block_on(engine.ft_search(
      "idx",
      "@vec:[VECTOR_RANGE 400.0 $blob]",
      &["LIMIT", "0", "100"],
      &param_bag,
    ))
    .unwrap();
    assert_eq!(reply.total, 20);
  });
}

#[test]
fn create_passes_hnsw_build_params_to_the_graph() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&[
        "idx",
        "SCHEMA",
        "vec",
        "VECTOR",
        "HNSW",
        "10",
        "TYPE",
        "FLOAT32",
        "DIM",
        "2",
        "DISTANCE_METRIC",
        "COSINE",
        "M",
        "8",
        "EF_CONSTRUCTION",
        "32",
      ])
      .await
      .unwrap();
    engine
      .add_document(
        "idx",
        Document::new(1, "doc:1").vector("vec", vec![1.0, 0.0]),
      )
      .await
      .unwrap();
    let index = engine.index("idx").await.unwrap();
    let raw = fixture
      .cluster
      .get_value(
        &fixture.physical(&index.graph_meta_key(0)),
        fixture.cluster.tso_one(),
      )
      .unwrap();
    // Config row: version, metric, quant codec, then m/ef_construction as
    // little-endian u32.
    assert_eq!(raw[1], 1);
    assert!(raw[2] > 0);
    let m = u32::from_le_bytes(raw[3..7].try_into().unwrap());
    let ef_construction = u32::from_le_bytes(raw[7..11].try_into().unwrap());
    assert_eq!(m, 8);
    assert_eq!(ef_construction, 32);
  });
}

/// Binds a raw blob parameter and runs one KNN query.
fn knn_blob(
  engine: &SearchEngine<anydb_kv_mock::MockTiKvClient>,
  query: &str,
  raw: &[u8],
) -> SearchReply {
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", raw.to_vec());
  block_on(engine.ft_search("idx", query, &["WITHSCORES"], &param_bag)).unwrap()
}

/// Asserts every hit score against the expected distances in order.
fn assert_score_li(reply: &SearchReply, expected_li: &[f64]) {
  let score_li: Vec<f64> = reply.hit_li.iter().map(|hit| hit.score).collect();
  assert_eq!(score_li.len(), expected_li.len());
  for (score, expected) in score_li.iter().zip(expected_li) {
    assert!(
      (score - expected).abs() < 1e-4,
      "expected {expected}, got {score}"
    );
  }
}

#[test]
fn eight_byte_text_blobs_keep_their_decimal_values() {
  let engine = create("L2");
  let query = "*=>[KNN 3 @vec $blob AS score]";
  // `[10, 20]` is exactly `2 * 4` bytes, so it used to decode as two binary
  // floats instead of the intended [10, 20] vector.
  let bracketed = knn_blob(&engine, query, b"[10, 20]");
  assert_eq!(key_li(&bracketed), vec!["doc:2", "doc:3", "doc:1"]);
  assert_score_li(&bracketed, &[325.0, 464.0, 481.0]);

  let decimal = knn_blob(&engine, query, b"[1.0, 2]");
  assert_eq!(key_li(&decimal), vec!["doc:1", "doc:3", "doc:2"]);
  assert_score_li(&decimal, &[4.0, 5.0, 10.0]);
}

#[test]
fn twelve_byte_text_blob_matches_the_declared_dimension() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema
      .add_vector("vec", VectorAlgo::Hnsw, 3, VectorMetric::L2)
      .unwrap();
    engine.create_index(schema).await.unwrap();
    for (doc_id, value) in [
      (1_u64, vec![1.0_f32, 0.0, 0.0]),
      (2, vec![0.0, 2.0, 0.0]),
      (3, vec![3.0, 0.0, 3.0]),
    ] {
      engine
        .add_document(
          "idx",
          Document::new(doc_id, &format!("doc:{doc_id}")).vector("vec", value),
        )
        .await
        .unwrap();
    }
    // `[1.0, 2, 3]` is exactly `3 * 4` bytes.
    let reply = knn_blob(&engine, "*=>[KNN 3 @vec $blob AS score]", b"[1.0, 2, 3]");
    assert_eq!(key_li(&reply), vec!["doc:3", "doc:2", "doc:1"]);
    assert_score_li(&reply, &[8.0, 10.0, 13.0]);
  });
}

#[test]
fn binary_f32_blobs_still_decode_as_little_endian() {
  let engine = create("L2");
  let reply = knn_blob(
    &engine,
    "*=>[KNN 3 @vec $blob AS score]",
    &blob(&[2.0, 0.0]),
  );
  assert_eq!(key_li(&reply), vec!["doc:3", "doc:1", "doc:2"]);
  assert_score_li(&reply, &[0.0, 1.0, 29.0]);
}

#[test]
fn keeps_metric_names_stable() {
  assert_eq!(parse_vector_metric("cosine"), Some(VectorMetric::Cosine));
  assert_eq!(parse_vector_metric("IP"), Some(VectorMetric::InnerProduct));
  assert_eq!(parse_vector_metric("L2"), Some(VectorMetric::L2));
  assert_eq!(parse_vector_metric("hamming"), None);
}
