use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_valkey_search::{
  Error, IndexSchema, MAX_KNN_K, MAX_QUERY_TOKEN, ParamBag, ParsedQuery, QueryExpr, SearchEngine,
  VectorAlgo,
};

use crate::common::{Fixture, block_on};

fn engine() -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  let engine = Fixture::new().engine();
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("year").unwrap();
  schema.add_tag("color", ",", false).unwrap();
  schema
    .add_vector("vec", VectorAlgo::Flat, 2, VectorMetric::Cosine)
    .unwrap();
  block_on(engine.create_index(schema)).unwrap();
  engine
}

#[test]
fn bounds_nesting_depth() {
  let raw = format!("{}a{}", "(".repeat(80), ")".repeat(80));
  assert!(matches!(ParsedQuery::parse(&raw), Err(Error::QueryDepth)));
  assert!(ParsedQuery::parse("((-((hello))))").is_ok());
}

#[test]
fn bounds_token_count() {
  let raw = "a ".repeat(MAX_QUERY_TOKEN + 10);
  assert!(matches!(
    ParsedQuery::parse(&raw),
    Err(Error::QueryTokenLimit)
  ));
}

#[test]
fn knn_count_is_bounded() {
  let parse = |k| ParsedQuery::parse(&format!("*=>[KNN {k} @vec $blob AS score]"));
  assert!(parse(0).is_err());
  assert!(parse(MAX_KNN_K).is_ok());
  assert!(parse(MAX_KNN_K + 1).is_err());
}

#[test]
fn rejects_malformed_queries() {
  for raw in [
    "",
    "   ",
    "\"unterminated",
    "a )",
    "and",
    "hello or",
    "@color:{}",
    "@year:[abc 10]",
    "@year:[10]",
    "*=>[KNN 2 @vec blob AS score]",
    "*=>[KNN 2 @vec $blob BAD 1]",
    "@vec:[VECTOR_RANGE -1 $blob]",
    "@vec:[VECTOR_RANGE 1 blob]",
  ] {
    assert!(ParsedQuery::parse(raw).is_err(), "query should fail: {raw}");
  }
}

fn tag_li(raw: &str) -> Vec<String> {
  match ParsedQuery::parse(raw).unwrap().filter {
    QueryExpr::TagAny { atom_li, .. } => atom_li
      .into_iter()
      .map(|atom| String::from(atom.value))
      .collect(),
    other => panic!("expected a tag query, got {other:?}"),
  }
}

#[test]
fn parses_escaped_and_punctuated_tag_values() {
  assert_eq!(tag_li(r"@color:{a\|b}"), ["a|b"]);
  assert_eq!(tag_li(r"@color:{a\-b}"), ["a-b"]);
  assert_eq!(tag_li(r"@color:{-foo}"), ["-foo"]);
  assert_eq!(tag_li(r"@color:{c++}"), ["c++"]);
  assert_eq!(tag_li(r"@color:{ns:val}"), ["ns:val"]);
  assert_eq!(tag_li(r"@color:{a\|b|plain}"), ["a|b", "plain"]);
  assert_eq!(tag_li(r"@color:{a\}b}"), ["a}b"]);
  assert!(ParsedQuery::parse(r"@color:{a\|b").is_err());
}

#[test]
fn parses_rich_query_shapes() {
  let parsed =
    ParsedQuery::parse("(hello and @year:[2015 +inf])=>[KNN 3 @vec $blob AS score EF_RUNTIME 8]")
      .unwrap();
  assert!(parsed.knn.is_some());
  let knn = parsed.knn.unwrap();
  assert_eq!(knn.k, 3);
  assert_eq!(knn.field.as_ref(), "vec");
  assert_eq!(knn.param.as_ref(), "blob");
  assert_eq!(knn.alias.as_ref().map(AsRef::as_ref), Some("score"));
  assert_eq!(knn.distance_field.as_ref(), "score");
  assert_eq!(knn.ef_runtime, Some(8));
}

#[test]
fn parses_uppercase_keywords_as_terms() {
  let parsed = ParsedQuery::parse("hello AND OR NOT").unwrap();
  match parsed.filter {
    QueryExpr::And(item_li) => {
      assert_eq!(item_li.len(), 4);
      assert!(
        item_li
          .iter()
          .all(|item| matches!(item, QueryExpr::Text { .. }))
      );
    }
    other => panic!("uppercase keywords must stay terms: {other:?}"),
  }
}

#[test]
fn parses_vector_range_and_default_distance_field() {
  let parsed = ParsedQuery::parse("@vec:[VECTOR_RANGE 0.5 $blob]").unwrap();
  assert!(matches!(parsed.filter, QueryExpr::VectorRange { .. }));
  let knn = ParsedQuery::parse("*=>[KNN 2 @vec $blob]")
    .unwrap()
    .knn
    .unwrap();
  assert_eq!(knn.distance_field.as_ref(), "__vec_score");
}

#[test]
fn rejects_unknown_search_options() {
  let engine = engine();
  block_on(async {
    let param_bag = ParamBag::new();
    assert!(matches!(
      engine.ft_search("idx", "*", &["UNKNOWN"], &param_bag).await,
      Err(Error::InvalidArg(_))
    ));
    assert!(matches!(
      engine
        .ft_search("idx", "*", &["LIMIT", "0"], &param_bag)
        .await,
      Err(Error::InvalidArg(_))
    ));
    assert!(matches!(
      engine
        .ft_search("idx", "*", &["SCORER", "UNKNOWN"], &param_bag)
        .await,
      Err(Error::InvalidArg(_))
    ));
    assert!(matches!(
      engine
        .ft_search("idx", "*", &["DIALECT", "1"], &param_bag)
        .await,
      Err(Error::InvalidArg(_))
    ));
  });
}

#[test]
fn rejects_bad_aggregate_pipelines() {
  let engine = engine();
  block_on(async {
    assert!(matches!(
      engine
        .ft_aggregate("idx", "*", &["UNKNOWN"], &ParamBag::new())
        .await,
      Err(Error::AggregateSyntax(_))
    ));
    assert!(matches!(
      engine
        .ft_aggregate("idx", "*", &["REDUCE", "COUNT", "0"], &ParamBag::new())
        .await,
      Err(Error::AggregateSyntax(_))
    ));
    assert!(matches!(
      engine
        .ft_aggregate(
          "idx",
          "*",
          &["APPLY", "@year * 2", "AS", "x", "FILTER", "@x >"],
          &ParamBag::new()
        )
        .await,
      Err(Error::AggregateSyntax(_))
    ));
    assert!(matches!(
      engine
        .ft_aggregate(
          "idx",
          "*=>[KNN 1 @vec $blob AS score]",
          &[],
          &ParamBag::new()
        )
        .await,
      Err(Error::MissingParam(_))
    ));
  });
}

#[test]
fn bounds_aggregate_expression_depth() {
  let engine = engine();
  block_on(async {
    let expr = format!("{}@year > 1{}", "(".repeat(80), ")".repeat(80));
    let raw = format!("FILTER {expr}");
    let arg_li: Vec<&str> = raw.split(' ').collect();
    assert!(matches!(
      engine
        .ft_aggregate("idx", "*", &arg_li, &ParamBag::new())
        .await,
      Err(Error::QueryDepth)
    ));
  });
}
