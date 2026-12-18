use anydb_fts_core::TsConfig;
use anydb_valkey_search::{
  Document, Error, IndexSchema, ParamBag, SCORE_FIELD, SearchEngine, SearchOption, SearchReply,
};

use crate::common::{Fixture, block_on, key_li};

fn engine() -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  Fixture::new().engine()
}

fn corpus() -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  let engine = engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Auto).unwrap();
    schema.add_text("title", 1.0).unwrap();
    schema.add_text("body", 1.0).unwrap();
    schema.add_numeric("year").unwrap();
    schema.add_tag("color", ",", false).unwrap();
    engine.create_index(schema).await.unwrap();
    let doc_li = [
      Document::new(1, "doc:1")
        .text("title", "hello rust world")
        .text("body", "systems programming")
        .number("year", 2015.0)
        .tag("color", "red,fast"),
      Document::new(2, "doc:2")
        .text("title", "hello valkey search")
        .text("body", "full text search rust")
        .number("year", 2020.0)
        .tag("color", "blue"),
      Document::new(3, "doc:3")
        .text("title", "multilingual 中文搜索")
        .text("body", "搜索引擎 hello")
        .number("year", 2022.0)
        .tag("color", "red"),
    ];
    for doc in doc_li {
      engine.add_document("idx", doc).await.unwrap();
    }
  });
  engine
}

fn run(engine: &SearchEngine<anydb_kv_mock::MockTiKvClient>, raw: &str) -> SearchReply {
  block_on(engine.ft_search("idx", raw, &[], &ParamBag::new())).unwrap()
}

#[test]
fn matches_terms_and_boolean_operators() {
  let engine = corpus();
  assert_eq!(run(&engine, "hello").total, 3);
  assert_eq!(
    key_li(&run(&engine, "hello and rust")),
    vec!["doc:1", "doc:2"]
  );
  let or_reply = run(&engine, "rust or valkey");
  assert_eq!(or_reply.total, 2);
  let not_reply = run(&engine, "hello and not rust");
  assert_eq!(key_li(&not_reply), vec!["doc:3"]);
  let minus_reply = run(&engine, "hello -rust");
  assert_eq!(key_li(&minus_reply), vec!["doc:3"]);
  // Uppercase keywords are ordinary terms in the valkey-search dialect.
  assert_eq!(run(&engine, "hello AND rust").total, 0);
  assert_eq!(run(&engine, "AND").total, 0);
}

#[test]
fn matches_phrases_prefixes_and_fields() {
  let engine = corpus();
  assert_eq!(key_li(&run(&engine, "\"hello rust\"")), vec!["doc:1"]);
  assert_eq!(key_li(&run(&engine, "val*")), vec!["doc:2"]);
  let field_reply = run(&engine, "@title:hello");
  assert_eq!(field_reply.total, 2);
  let body_reply = run(&engine, "@body:hello");
  assert_eq!(key_li(&body_reply), vec!["doc:3"]);
  let prefix_reply = run(&engine, "@title:val*");
  assert_eq!(key_li(&prefix_reply), vec!["doc:2"]);
  let grouped = run(&engine, "@title:(hello or multilingual)");
  assert_eq!(grouped.total, 3);
  let grouped_and = run(&engine, "@title:(hello and rust)");
  assert_eq!(key_li(&grouped_and), vec!["doc:1"]);
}

#[test]
fn matches_numeric_ranges_and_tags() {
  let engine = corpus();
  assert_eq!(key_li(&run(&engine, "@year:[2016 2021]")), vec!["doc:2"]);
  let lower = run(&engine, "@year:[(2015 +inf]");
  assert_eq!(lower.total, 2);
  let upper = run(&engine, "@year:[-inf 2015]");
  assert_eq!(key_li(&upper), vec!["doc:1"]);
  let open_high = run(&engine, "@year:[2015 2020)");
  assert_eq!(key_li(&open_high), vec!["doc:1"]);
  assert_eq!(run(&engine, "@color:{red}").total, 2);
  assert_eq!(run(&engine, "@color:{blue|red}").total, 3);
  assert_eq!(run(&engine, "@color:{re*}").total, 2);
}

#[test]
fn honors_tag_separator_and_case_sensitivity() {
  let engine = engine();
  block_on(async {
    let mut strict = IndexSchema::new("strict", TsConfig::Simple).unwrap();
    strict.add_tag("tags", "|", true).unwrap();
    engine.create_index(strict).await.unwrap();
    engine
      .add_document("strict", Document::new(1, "doc:1").tag("tags", "Red|Blue"))
      .await
      .unwrap();
    assert_eq!(
      engine
        .ft_search("strict", "@tags:{Red}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("strict", "@tags:{red}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );

    let mut relaxed = IndexSchema::new("relaxed", TsConfig::Simple).unwrap();
    relaxed.add_tag("tags", "/", false).unwrap();
    engine.create_index(relaxed).await.unwrap();
    engine
      .add_document("relaxed", Document::new(2, "doc:2").tag("tags", "Red/Blue"))
      .await
      .unwrap();
    assert_eq!(
      engine
        .ft_search("relaxed", "@tags:{red}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
  });
}

#[test]
fn projects_sorts_and_limits_results() {
  let engine = corpus();
  let sorted = block_on(engine.ft_search(
    "idx",
    "hello",
    &["SORTBY", "year", "DESC", "LIMIT", "0", "2"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(sorted.total, 3);
  assert_eq!(key_li(&sorted), vec!["doc:3", "doc:2"]);

  let contentless = block_on(engine.ft_search(
    "idx",
    "hello",
    &["NOCONTENT", "LIMIT", "0", "1"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert!(contentless.hit_li[0].field_li.is_empty());

  let projected = block_on(engine.ft_search(
    "idx",
    "@title:hello",
    &["RETURN", "3", "title", "AS", "name", "WITHSCORES"],
    &ParamBag::new(),
  ))
  .unwrap();
  let hit = &projected.hit_li[0];
  assert_eq!(hit.field_li[0].0.as_ref(), "name");
  assert!(
    hit
      .field_li
      .iter()
      .any(|(name, _)| name.as_ref() == SCORE_FIELD)
  );
  assert!(hit.score > 0.0);

  let loaded = block_on(engine.ft_search(
    "idx",
    "@title:hello",
    &["LOAD", "1", "title"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(loaded.hit_li[0].field_li.len(), 1);
}

#[test]
fn supports_bm25_and_tfidf_scoring() {
  let engine = corpus();
  let bm25 = block_on(engine.ft_search(
    "idx",
    "rust",
    &["SCORER", "BM25STD", "WITHSCORES"],
    &ParamBag::new(),
  ))
  .unwrap();
  let tfidf = block_on(engine.ft_search(
    "idx",
    "rust",
    &["SCORER", "TFIDF", "WITHSCORES"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(bm25.total, 2);
  assert_eq!(tfidf.total, 2);
  assert!(bm25.hit_li.iter().all(|hit| hit.score > 0.0));
  assert!(tfidf.hit_li.iter().all(|hit| hit.score > 0.0));
  assert!((bm25.hit_li[0].score - tfidf.hit_li[0].score).abs() > 1e-9);
  for scorer in ["TFIDF.DOCNORM", "DISMAX", "DOCSCORE"] {
    let reply = block_on(engine.ft_search(
      "idx",
      "rust",
      &["SCORER", scorer, "WITHSCORES"],
      &ParamBag::new(),
    ))
    .unwrap();
    assert_eq!(reply.total, 2, "scorer {scorer}");
    assert!(reply.hit_li.iter().all(|hit| hit.score.is_finite()));
  }
  let upper =
    block_on(engine.ft_search("idx", "Rust*", &["WITHSCORES"], &ParamBag::new())).unwrap();
  assert_eq!(upper.total, 2);
  assert!(upper.hit_li.iter().all(|hit| hit.score > 0.0));
  let opt = SearchOption::parse(&["SCORER", "BM25", "LIMIT", "0", "5"]).unwrap();
  assert_eq!(
    block_on(engine.search("idx", "rust", &opt, &ParamBag::new()))
      .unwrap()
      .total,
    2
  );
}

#[test]
fn scores_prefix_terms_consistently() {
  let engine = engine();
  block_on(async {
    let mut schema = IndexSchema::new("prefix", TsConfig::Auto).unwrap();
    schema.add_text("title", 1.0).unwrap();
    engine.create_index(schema).await.unwrap();
    engine
      .add_document(
        "prefix",
        Document::new(1, "doc:1").text("title", "running theme"),
      )
      .await
      .unwrap();
    for raw in ["running*", "THE*"] {
      let reply = engine
        .ft_search("prefix", raw, &["WITHSCORES"], &ParamBag::new())
        .await
        .unwrap();
      assert_eq!(reply.total, 1, "prefix should match one document: {raw}");
      let score = reply.hit_li[0].score;
      assert!(score.is_finite(), "score should be finite: {raw}");
      assert!(score > 0.0, "score should be positive: {raw}");
    }
  });
}

#[test]
fn return_zero_projects_no_fields() {
  let engine = corpus();
  let reply = block_on(engine.ft_search(
    "idx",
    "hello",
    &["RETURN", "0", "LIMIT", "0", "1"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.hit_li.len(), 1);
  assert!(reply.hit_li[0].field_li.is_empty());
}

#[test]
fn tokenizes_multilingual_documents() {
  let engine = engine();
  block_on(async {
    let mut schema = IndexSchema::new("zh", TsConfig::Chinese).unwrap();
    schema.add_text("title", 1.0).unwrap();
    engine.create_index(schema).await.unwrap();
    engine
      .add_document(
        "zh",
        Document::new(1, "doc:1").text("title", "中文搜索引擎"),
      )
      .await
      .unwrap();
    engine
      .add_document("zh", Document::new(2, "doc:2").text("title", "英文搜索"))
      .await
      .unwrap();
    engine
      .add_document("zh", Document::new(3, "doc:3").text("title", "hello world"))
      .await
      .unwrap();
    let reply = engine
      .ft_search("zh", "搜索", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(reply.total, 2);
    let prefix = engine
      .ft_search("zh", "搜索*", &[], &ParamBag::new())
      .await
      .unwrap();
    assert_eq!(prefix.total, 2);
  });
}

#[test]
fn matches_nostem_fields_with_an_unstemmed_query() {
  let engine = engine();
  block_on(async {
    engine
      .ft_create(&[
        "idx", "LANGUAGE", "english", "SCHEMA", "title", "TEXT", "body", "TEXT", "NOSTEM",
      ])
      .await
      .unwrap();
    engine
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "running")
          .text("body", "running"),
      )
      .await
      .unwrap();
    // The stemmed title stores `run`, so an English query matches it.
    assert_eq!(
      engine
        .ft_search("idx", "@title:running", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    // The NOSTEM body stores `running`; the query must use the simple
    // tokenizer for this field or no term is produced.
    assert_eq!(
      engine
        .ft_search("idx", "@body:running", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("idx", "@body:run", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
  });
}

#[test]
fn rejects_unknown_fields() {
  let engine = corpus();
  let err = block_on(engine.ft_search("idx", "@missing:hello", &[], &ParamBag::new())).unwrap_err();
  assert!(matches!(err, Error::UnknownField(_)));
}
