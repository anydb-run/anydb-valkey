use core::mem::size_of;

use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_valkey_search::{
  AggPipeline, AggRow, AggStage, AggValue, AggregateReply, CursorReply, Document, Error,
  FieldValue, IndexSchema, ParamBag, SCORE_FIELD, SearchEngine, VectorAlgo,
};

use crate::common::{Fixture, blob, block_on, counting_engine};

fn corpus() -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  let engine = Fixture::new().engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_text("title", 1.0).unwrap();
    schema.add_tag("category", ",", false).unwrap();
    schema.add_numeric("price").unwrap();
    schema.add_numeric("qty").unwrap();
    engine.create_index(schema).await.unwrap();
    let doc_li = [
      Document::new(1, "doc:1")
        .text("title", "apple")
        .tag("category", "fruit")
        .number("price", 10.0)
        .number("qty", 2.0),
      Document::new(2, "doc:2")
        .text("title", "banana")
        .tag("category", "fruit")
        .number("price", 20.0)
        .number("qty", 1.0),
      Document::new(3, "doc:3")
        .text("title", "carrot")
        .tag("category", "veg")
        .number("price", 30.0)
        .number("qty", 3.0),
      Document::new(4, "doc:4")
        .text("title", "apple pie")
        .tag("category", "veg")
        .number("price", 40.0)
        .number("qty", 1.0),
    ];
    for doc in doc_li {
      engine.add_document("idx", doc).await.unwrap();
    }
  });
  engine
}

fn number(row: &AggRow, field: &str) -> f64 {
  row
    .value_map
    .get(field)
    .and_then(AggValue::as_number)
    .unwrap()
}

fn text<'a>(row: &'a AggRow, field: &str) -> &'a str {
  row
    .value_map
    .get(field)
    .and_then(AggValue::as_text)
    .unwrap()
}

fn grouped(reply: &AggregateReply) -> Vec<&AggRow> {
  reply
    .row_li
    .iter()
    .filter(|row| row.value_map.contains_key(&Box::from("category")))
    .collect()
}

#[test]
fn groups_and_reduces_every_function() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "GROUPBY",
      "1",
      "@category",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "REDUCE",
      "SUM",
      "1",
      "@price",
      "AS",
      "total",
      "REDUCE",
      "AVG",
      "1",
      "@price",
      "AS",
      "avg_price",
      "REDUCE",
      "MIN",
      "1",
      "@price",
      "AS",
      "lo",
      "REDUCE",
      "MAX",
      "1",
      "@price",
      "AS",
      "hi",
      "REDUCE",
      "STDDEV",
      "1",
      "@price",
      "AS",
      "stddev",
      "REDUCE",
      "VAR",
      "1",
      "@price",
      "AS",
      "var",
      "REDUCE",
      "COUNT_DISTINCT",
      "1",
      "@title",
      "AS",
      "titles",
      "SORTBY",
      "2",
      "@total",
      "DESC",
      "LIMIT",
      "0",
      "10",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  let row_li = grouped(&reply);
  assert_eq!(row_li.len(), 2);
  assert_eq!(text(row_li[0], "category"), "veg");
  assert_eq!(number(row_li[0], "cnt"), 2.0);
  assert_eq!(number(row_li[0], "total"), 70.0);
  assert_eq!(number(row_li[0], "avg_price"), 35.0);
  assert_eq!(number(row_li[0], "lo"), 30.0);
  assert_eq!(number(row_li[0], "hi"), 40.0);
  assert_eq!(number(row_li[0], "stddev"), 5.0);
  assert_eq!(number(row_li[0], "var"), 25.0);
  assert_eq!(number(row_li[0], "titles"), 2.0);
  assert_eq!(text(row_li[1], "category"), "fruit");
  assert_eq!(number(row_li[1], "total"), 30.0);
}

#[test]
fn applies_filters_and_limits() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "APPLY",
      "@price * @qty",
      "AS",
      "line",
      "FILTER",
      "@line >= 20",
      "SORTBY",
      "2",
      "@line",
      "DESC",
      "LIMIT",
      "0",
      "2",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(number(&reply.row_li[0], "line"), 90.0);
  assert_eq!(number(&reply.row_li[1], "line"), 40.0);
}

#[test]
fn reduces_without_grouping() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "REDUCE",
      "SUM",
      "1",
      "@price",
      "AS",
      "total",
      "REDUCE",
      "AVG",
      "1",
      "@price",
      "AS",
      "avg",
      "REDUCE",
      "COUNT_DISTINCT",
      "1",
      "@category",
      "AS",
      "categories",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 1);
  let row = &reply.row_li[0];
  assert_eq!(number(row, "cnt"), 4.0);
  assert_eq!(number(row, "total"), 100.0);
  assert_eq!(number(row, "avg"), 25.0);
  assert_eq!(number(row, "categories"), 2.0);
}

#[test]
fn aggregates_only_query_matches() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "@category:{fruit}",
    &[
      "REDUCE", "COUNT", "0", "AS", "cnt", "REDUCE", "SUM", "1", "@price", "AS", "total",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 1);
  assert_eq!(number(&reply.row_li[0], "cnt"), 2.0);
  assert_eq!(number(&reply.row_li[0], "total"), 30.0);
}

#[test]
fn empty_pipeline_returns_documents() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate("idx", "apple", &[], &ParamBag::new())).unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert!(
    reply
      .row_li
      .iter()
      .all(|row| row.value_map.contains_key(&Box::from("title")))
  );
}

#[test]
fn load_and_limit_stage_parse() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "LOAD", "2", "@title", "@price", "SORTBY", "2", "@price", "ASC", "LIMIT", "1", "2",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(number(&reply.row_li[0], "price"), 20.0);
  assert_eq!(number(&reply.row_li[1], "price"), 30.0);
}

#[test]
fn applies_scalar_functions() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "APPLY",
      "upper(@title)",
      "AS",
      "up",
      "APPLY",
      "sqrt(@price * @price)",
      "AS",
      "root",
      "SORTBY",
      "2",
      "@price",
      "ASC",
      "LIMIT",
      "0",
      "1",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  let row = &reply.row_li[0];
  assert_eq!(text(row, "up"), "APPLE");
  assert_eq!(number(row, "root"), 10.0);
}

#[test]
fn withcursor_defaults_to_ten_rows() {
  let pipeline = AggPipeline::parse(&["WITHCURSOR"]).unwrap();
  assert_eq!(pipeline.cursor_count, 10);
}

#[test]
fn cursor_reads_the_next_page() {
  let engine = corpus();
  let first = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &["SORTBY", "2", "@price", "ASC", "WITHCURSOR", "COUNT", "2"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(first.row_li.len(), 2);
  let cursor = first.cursor.unwrap();
  let reply = block_on(engine.ft_cursor_read("idx", cursor, 1)).unwrap();
  match reply {
    CursorReply::Aggregate(reply) => {
      assert_eq!(reply.row_li.len(), 1);
      assert_eq!(number(&reply.row_li[0], "price"), 30.0);
    }
    CursorReply::Search(_) => panic!("expected aggregate cursor"),
  }
  let final_page = block_on(engine.ft_cursor_read("idx", cursor, 5)).unwrap();
  match final_page {
    CursorReply::Aggregate(reply) => {
      assert_eq!(reply.row_li.len(), 1);
      assert_eq!(number(&reply.row_li[0], "price"), 40.0);
      assert!(reply.cursor.is_none());
    }
    CursorReply::Search(_) => panic!("expected aggregate cursor"),
  }
  // The final page deleted the cursor row.
  assert!(!block_on(engine.ft_cursor_del("idx", cursor)).unwrap());
}

const _: () = assert!(size_of::<AggStage>() == 32);

#[test]
fn cursor_max_idle_keeps_the_strict_shared_numeric_grammar() {
  let parsed = AggPipeline::parse(&["WITHCURSOR", "MAXIDLE", "42"]).unwrap();
  assert_eq!(parsed.max_idle_ms, 42);
  let malformed = AggPipeline::parse(&["WITHCURSOR", "MAXIDLE", "bad"]).unwrap_err();
  assert_eq!(
    malformed.to_string(),
    "aggregate syntax error: invalid MAXIDLE"
  );
  // The strict shared grammar rejects a leading plus sign and redundant
  // leading zeroes instead of silently truncating the value.
  assert!(AggPipeline::parse(&["WITHCURSOR", "MAXIDLE", "+42"]).is_err());
  assert!(AggPipeline::parse(&["WITHCURSOR", "MAXIDLE", "042"]).is_err());
}

fn field_name_li(pipeline: &AggPipeline) -> Option<Vec<String>> {
  pipeline
    .required_field_li()
    .map(|field_li| field_li.iter().map(|field| field.to_string()).collect())
}

fn row_name_li(row: &AggRow) -> Vec<&str> {
  row.value_map.keys().map(|name| name.as_ref()).collect()
}

#[test]
fn required_fields_are_derived_from_pipeline_stages() {
  let group = AggPipeline::parse(&[
    "GROUPBY",
    "1",
    "@category",
    "REDUCE",
    "COUNT",
    "0",
    "AS",
    "cnt",
    "REDUCE",
    "SUM",
    "1",
    "@price",
    "AS",
    "total",
    "SORTBY",
    "2",
    "@total",
    "DESC",
    "LIMIT",
    "0",
    "10",
  ])
  .unwrap();
  assert_eq!(
    field_name_li(&group),
    Some(vec!["category".into(), "price".into()])
  );

  let load = AggPipeline::parse(&[
    "LOAD", "1", "@title", "SORTBY", "2", "@price", "ASC", "LIMIT", "0", "2",
  ])
  .unwrap();
  assert_eq!(
    field_name_li(&load),
    Some(vec!["price".into(), "title".into()])
  );

  let load_group = AggPipeline::parse(&[
    "LOAD",
    "1",
    "@title",
    "GROUPBY",
    "1",
    "@category",
    "REDUCE",
    "COUNT",
    "0",
    "AS",
    "cnt",
  ])
  .unwrap();
  assert_eq!(field_name_li(&load_group), Some(vec!["category".into()]));

  let load_apply =
    AggPipeline::parse(&["LOAD", "1", "@title", "APPLY", "@price * 2", "AS", "line"]).unwrap();
  assert_eq!(
    field_name_li(&load_apply),
    Some(vec!["price".into(), "title".into()])
  );

  let all = AggPipeline::parse(&[
    "APPLY",
    "@price * @qty",
    "AS",
    "line",
    "FILTER",
    "@line >= 20",
  ])
  .unwrap();
  assert_eq!(field_name_li(&all), None);
  assert_eq!(field_name_li(&AggPipeline::default()), None);
}

#[test]
fn load_outputs_declared_fields_and_preserves_missing_fields() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "LOAD", "3", "@title", "@missing", "@price", "SORTBY", "2", "@price", "ASC", "LIMIT", "0",
      "2",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(text(&reply.row_li[0], "title"), "apple");
  assert_eq!(number(&reply.row_li[0], "price"), 10.0);
  assert_eq!(row_name_li(&reply.row_li[0]), vec!["price", "title"]);
  assert_eq!(text(&reply.row_li[1], "title"), "banana");
  assert_eq!(number(&reply.row_li[1], "price"), 20.0);
  assert_eq!(row_name_li(&reply.row_li[1]), vec!["price", "title"]);

  // SORTBY still reads a field that LOAD does not emit.
  let sorted = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "LOAD", "1", "@title", "SORTBY", "2", "@price", "DESC", "LIMIT", "0", "2",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(sorted.row_li.len(), 2);
  assert_eq!(text(&sorted.row_li[0], "title"), "apple pie");
  assert_eq!(text(&sorted.row_li[1], "title"), "carrot");
  assert_eq!(row_name_li(&sorted.row_li[0]), vec!["title"]);
  assert_eq!(row_name_li(&sorted.row_li[1]), vec!["title"]);

  let star = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "LOAD", "*", "SORTBY", "2", "@price", "ASC", "LIMIT", "1", "1",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(star.row_li.len(), 1);
  assert_eq!(
    row_name_li(&star.row_li[0]),
    vec!["category", "price", "qty", "title"]
  );
}

#[test]
fn load_after_group_keeps_computed_columns() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "GROUPBY",
      "1",
      "@category",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "LOAD",
      "1",
      "@title",
      "SORTBY",
      "2",
      "@cnt",
      "DESC",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(row_name_li(&reply.row_li[0]), vec!["category", "cnt"]);
}

#[test]
fn reducer_states_handle_missing_fields_and_multiple_reducers() {
  let engine = Fixture::new().engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_tag("tag", ",", false).unwrap();
    schema.add_numeric("n").unwrap();
    schema.add_text("name", 1.0).unwrap();
    engine.create_index(schema).await.unwrap();
    let doc_li = [
      Document::new(1, "doc:1")
        .tag("tag", "a")
        .number("n", 1.0)
        .text("name", "x"),
      Document::new(2, "doc:2").tag("tag", "a").text("name", "x"),
      Document::new(3, "doc:3").number("n", 3.0).text("name", "y"),
      Document::new(4, "doc:4").tag("tag", "b").number("n", 4.0),
    ];
    for doc in doc_li {
      engine.add_document("idx", doc).await.unwrap();
    }
  });
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "GROUPBY",
      "1",
      "@tag",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "REDUCE",
      "SUM",
      "1",
      "@n",
      "AS",
      "sum",
      "REDUCE",
      "AVG",
      "1",
      "@n",
      "AS",
      "avg",
      "REDUCE",
      "MIN",
      "1",
      "@n",
      "AS",
      "min",
      "REDUCE",
      "MAX",
      "1",
      "@n",
      "AS",
      "max",
      "REDUCE",
      "STDDEV",
      "1",
      "@n",
      "AS",
      "sd",
      "REDUCE",
      "VAR",
      "1",
      "@n",
      "AS",
      "var",
      "REDUCE",
      "COUNT_DISTINCT",
      "1",
      "@name",
      "AS",
      "names",
      "SORTBY",
      "2",
      "@cnt",
      "DESC",
      "LIMIT",
      "0",
      "10",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 3);
  // cnt=2 group sorts first; equal cnt=1 groups keep the stable Null, "b" order.
  let first = &reply.row_li[0];
  assert_eq!(text(first, "tag"), "a");
  assert_eq!(number(first, "cnt"), 2.0);
  assert_eq!(number(first, "sum"), 1.0);
  assert_eq!(number(first, "avg"), 1.0);
  assert_eq!(number(first, "min"), 1.0);
  assert_eq!(number(first, "max"), 1.0);
  assert_eq!(number(first, "sd"), 0.0);
  assert_eq!(number(first, "var"), 0.0);
  assert_eq!(number(first, "names"), 1.0);

  let missing = &reply.row_li[1];
  assert_eq!(missing.value_map.get("tag"), Some(&AggValue::Null));
  assert_eq!(number(missing, "cnt"), 1.0);
  assert_eq!(number(missing, "sum"), 3.0);
  assert_eq!(number(missing, "names"), 1.0);

  let second = &reply.row_li[2];
  assert_eq!(text(second, "tag"), "b");
  assert_eq!(number(second, "cnt"), 1.0);
  assert_eq!(number(second, "sum"), 4.0);
  assert_eq!(number(second, "names"), 0.0);
}

#[test]
fn empty_match_set_keeps_group_and_reduce_all_semantics() {
  let engine = corpus();
  let grouped = block_on(engine.ft_aggregate(
    "idx",
    "@category:{none}",
    &[
      "GROUPBY",
      "1",
      "@category",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "REDUCE",
      "SUM",
      "1",
      "@price",
      "AS",
      "total",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert!(grouped.row_li.is_empty());

  let reduced = block_on(engine.ft_aggregate(
    "idx",
    "@category:{none}",
    &[
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "REDUCE",
      "SUM",
      "1",
      "@price",
      "AS",
      "total",
      "REDUCE",
      "AVG",
      "1",
      "@price",
      "AS",
      "avg",
      "REDUCE",
      "MIN",
      "1",
      "@price",
      "AS",
      "min",
      "REDUCE",
      "MAX",
      "1",
      "@price",
      "AS",
      "max",
      "REDUCE",
      "STDDEV",
      "1",
      "@price",
      "AS",
      "sd",
      "REDUCE",
      "VAR",
      "1",
      "@price",
      "AS",
      "var",
      "REDUCE",
      "COUNT_DISTINCT",
      "1",
      "@category",
      "AS",
      "names",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reduced.row_li.len(), 1);
  let row = &reduced.row_li[0];
  assert_eq!(number(row, "cnt"), 0.0);
  assert_eq!(number(row, "total"), 0.0);
  assert_eq!(number(row, "names"), 0.0);
  for field in ["avg", "min", "max", "sd", "var"] {
    assert_eq!(row.value_map.get(field), Some(&AggValue::Null), "{field}");
  }
}

#[test]
fn nested_apply_filter_sort_and_top_k_keep_stable_order() {
  let engine = corpus();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "APPLY",
      "@price * @qty",
      "AS",
      "line",
      "APPLY",
      "sqrt(@line)",
      "AS",
      "root",
      "FILTER",
      "@line >= 40",
      "SORTBY",
      "4",
      "@category",
      "ASC",
      "@line",
      "DESC",
      "LIMIT",
      "0",
      "2",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  // Filtering keeps doc:3 (line 90) and doc:4 (line 40), both in category veg.
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(number(&reply.row_li[0], "line"), 90.0);
  assert_eq!(number(&reply.row_li[0], "root"), 90.0_f64.sqrt());
  assert_eq!(number(&reply.row_li[1], "line"), 40.0);

  // Stable top-k across tied primary keys preserves input order for LIMIT.
  let tied = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "GROUPBY",
      "1",
      "@category",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "SORTBY",
      "2",
      "@cnt",
      "ASC",
      "LIMIT",
      "0",
      "2",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(text(&tied.row_li[0], "category"), "fruit");
  assert_eq!(text(&tied.row_li[1], "category"), "veg");

  let window = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &["SORTBY", "2", "@category", "ASC", "LIMIT", "1", "2"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(window.row_li.len(), 2);
  assert_eq!(text(&window.row_li[0], "title"), "banana");
  assert_eq!(text(&window.row_li[1], "title"), "carrot");

  let price_window = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &["SORTBY", "2", "@price", "ASC", "LIMIT", "1", "2"],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(number(&price_window.row_li[0], "price"), 20.0);
  assert_eq!(number(&price_window.row_li[1], "price"), 30.0);
}

#[test]
fn cursor_pagination_matches_sort_limit_window() {
  let engine = corpus();
  let first = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "SORTBY",
      "2",
      "@price",
      "ASC",
      "LIMIT",
      "1",
      "3",
      "WITHCURSOR",
      "COUNT",
      "1",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(first.row_li.len(), 1);
  assert_eq!(number(&first.row_li[0], "price"), 20.0);
  let cursor = first.cursor.unwrap();

  let second = block_on(engine.ft_cursor_read("idx", cursor, 1)).unwrap();
  match second {
    CursorReply::Aggregate(reply) => {
      assert_eq!(reply.row_li.len(), 1);
      assert_eq!(number(&reply.row_li[0], "price"), 30.0);
      assert_eq!(reply.cursor, Some(cursor));
    }
    CursorReply::Search(_) => panic!("expected aggregate cursor"),
  }
  let third = block_on(engine.ft_cursor_read("idx", cursor, 1)).unwrap();
  match third {
    CursorReply::Aggregate(reply) => {
      assert_eq!(reply.row_li.len(), 1);
      assert_eq!(number(&reply.row_li[0], "price"), 40.0);
      assert!(reply.cursor.is_none());
    }
    CursorReply::Search(_) => panic!("expected aggregate cursor"),
  }
}

#[test]
fn decode_skips_unneeded_fields_and_preserves_selected_errors() {
  let engine = Fixture::new().engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_text("title", 1.0).unwrap();
    schema.add_tag("category", ",", false).unwrap();
    schema.add_numeric("price").unwrap();
    engine.create_index(schema).await.unwrap();
    engine
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .text("title", "apple")
          .tag("category", "fruit")
          .number("price", 10.0)
          .set(
            "poison",
            FieldValue::Vector(vec![f32::NAN, 1.0].into_boxed_slice()),
          ),
      )
      .await
      .unwrap();
  });

  // Selecting only the grouped field skips decoding the poisoned vector.
  let grouped = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "GROUPBY",
      "1",
      "@category",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(grouped.row_li.len(), 1);
  assert_eq!(text(&grouped.row_li[0], "category"), "fruit");
  assert_eq!(number(&grouped.row_li[0], "cnt"), 1.0);

  let loaded =
    block_on(engine.ft_aggregate("idx", "*", &["LOAD", "1", "@title"], &ParamBag::new())).unwrap();
  assert_eq!(row_name_li(&loaded.row_li[0]), vec!["title"]);

  // The untouched document map still decodes every field and reports the
  // stored vector corruption, matching baseline full-row decoding.
  let err = block_on(engine.ft_aggregate("idx", "*", &[], &ParamBag::new())).unwrap_err();
  assert!(matches!(err, Error::VectorNotFinite(0)), "{err}");
}

#[test]
fn ft_search_still_returns_full_documents() {
  let engine = corpus();
  let reply =
    block_on(engine.ft_search("idx", "*", &["LIMIT", "0", "1"], &ParamBag::new())).unwrap();
  assert_eq!(reply.hit_li.len(), 1);
  let name_li: Vec<&str> = reply.hit_li[0]
    .field_li
    .iter()
    .map(|(name, _)| name.as_ref())
    .collect();
  assert_eq!(name_li, vec!["category", "price", "qty", "title"]);
}

#[test]
fn grouping_reads_each_matched_document_once() {
  let fixture = Fixture::new();
  let (client, engine) = counting_engine(&fixture);
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_tag("category", ",", false).unwrap();
    schema.add_numeric("price").unwrap();
    engine.create_index(schema).await.unwrap();
    for id in 1..=4_u64 {
      engine
        .add_document(
          "idx",
          Document::new(id, &format!("doc:{id}"))
            .tag("category", if id % 2 == 0 { "even" } else { "odd" })
            .number("price", id as f64),
        )
        .await
        .unwrap();
    }
  });
  let doc_prefix = block_on(async {
    let index = engine.index("idx").await.unwrap();
    index.key().doc_prefix(index.index_id())
  });
  client.reset();
  let reply = block_on(engine.ft_aggregate(
    "idx",
    "*",
    &[
      "GROUPBY",
      "1",
      "@category",
      "REDUCE",
      "COUNT",
      "0",
      "AS",
      "cnt",
      "REDUCE",
      "SUM",
      "1",
      "@price",
      "AS",
      "sum",
      "REDUCE",
      "AVG",
      "1",
      "@price",
      "AS",
      "avg",
      "REDUCE",
      "MIN",
      "1",
      "@price",
      "AS",
      "min",
      "REDUCE",
      "MAX",
      "1",
      "@price",
      "AS",
      "max",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(client.get_key_cnt_with_prefix(&doc_prefix), 4);
}

fn vector_corpus() -> SearchEngine<anydb_kv_mock::MockTiKvClient> {
  let engine = Fixture::new().engine();
  block_on(async {
    let mut schema = IndexSchema::new("vidx", TsConfig::Simple).unwrap();
    schema.add_text("title", 1.0).unwrap();
    schema.add_numeric("slot").unwrap();
    schema
      .add_vector("vec", VectorAlgo::Flat, 2, VectorMetric::L2)
      .unwrap();
    engine.create_index(schema).await.unwrap();
    let doc_li = [
      ("doc:1", "one", 1.0_f64, [1.0_f32, 0.0]),
      ("doc:2", "two", 2.0, [0.0, 5.0]),
      ("doc:3", "three", 3.0, [2.0, 0.0]),
    ];
    for (key, title, slot, vec) in doc_li {
      engine
        .add_document(
          "vidx",
          Document::new(slot as u64, key)
            .text("title", title)
            .number("slot", slot)
            .vector("vec", vec.to_vec()),
        )
        .await
        .unwrap();
    }
  });
  engine
}

#[test]
fn binds_text_numeric_and_binary_params() {
  let engine = corpus();
  let mut bag = ParamBag::new();
  bag.insert_blob("min", b"15".to_vec());
  bag.insert_text("max", "35");
  let numeric = block_on(engine.ft_aggregate(
    "idx",
    "@price:[$min $max]",
    &["SORTBY", "2", "@price", "ASC"],
    &bag,
  ))
  .unwrap();
  assert_eq!(numeric.row_li.len(), 2);
  assert_eq!(number(&numeric.row_li[0], "price"), 20.0);
  assert_eq!(number(&numeric.row_li[1], "price"), 30.0);

  let mut text_bag = ParamBag::new();
  text_bag.insert_blob("term", b"apple".to_vec());
  let text_reply = block_on(engine.ft_aggregate(
    "idx",
    "@title:$term",
    &["SORTBY", "2", "@title", "ASC"],
    &text_bag,
  ))
  .unwrap();
  assert_eq!(text_reply.row_li.len(), 2);
  assert_eq!(text(&text_reply.row_li[0], "title"), "apple");
  assert_eq!(text(&text_reply.row_li[1], "title"), "apple pie");

  let mut tag_bag = ParamBag::new();
  tag_bag.insert_text("cat", "veg");
  let tag_reply = block_on(engine.ft_aggregate(
    "idx",
    "@category:{$cat}",
    &["SORTBY", "2", "@price", "ASC"],
    &tag_bag,
  ))
  .unwrap();
  assert_eq!(tag_reply.row_li.len(), 2);
  assert_eq!(number(&tag_reply.row_li[0], "price"), 30.0);
  assert_eq!(number(&tag_reply.row_li[1], "price"), 40.0);

  // Textual PARAMS in the pipeline tail merge over the external bag.
  let inline = block_on(engine.ft_aggregate(
    "idx",
    "@price:[$min $max]",
    &[
      "PARAMS", "4", "min", "15", "max", "35", "SORTBY", "2", "@price", "ASC",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(inline.row_li.len(), 2);
  assert_eq!(number(&inline.row_li[0], "price"), 20.0);
  assert_eq!(number(&inline.row_li[1], "price"), 30.0);

  let missing =
    block_on(engine.ft_aggregate("idx", "@price:[$min $max]", &[], &ParamBag::new())).unwrap_err();
  assert!(matches!(missing, Error::MissingParam(_)), "{missing}");

  let mut bad_bag = ParamBag::new();
  bad_bag.insert_blob("min", b"not-a-number".to_vec());
  bad_bag.insert_text("max", "35");
  let invalid =
    block_on(engine.ft_aggregate("idx", "@price:[$min $max]", &[], &bad_bag)).unwrap_err();
  assert!(matches!(invalid, Error::InvalidParam(_)), "{invalid}");

  let mut binary_text = ParamBag::new();
  binary_text.insert_blob("term", vec![0xff, 0xfe]);
  let invalid_utf8 =
    block_on(engine.ft_aggregate("idx", "@title:$term", &[], &binary_text)).unwrap_err();
  assert!(
    matches!(invalid_utf8, Error::InvalidParam(_)),
    "{invalid_utf8}"
  );
}

fn score_of(reply: &AggregateReply, title: &str) -> f64 {
  reply
    .row_li
    .iter()
    .find(|row| text(row, "title") == title)
    .map(|row| number(row, SCORE_FIELD))
    .unwrap()
}

#[test]
fn add_scores_uses_the_selected_scorer_and_dialect() {
  let engine = corpus();
  let bm25 = block_on(engine.ft_aggregate(
    "idx",
    "apple",
    &[
      "SCORER",
      "BM25STD",
      "ADDSCORES",
      "DIALECT",
      "2",
      "SORTBY",
      "2",
      "@title",
      "ASC",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(bm25.row_li.len(), 2);
  assert!(bm25.row_li.iter().all(|row| number(row, SCORE_FIELD) > 0.0));

  let tfidf = block_on(engine.ft_aggregate(
    "idx",
    "apple",
    &[
      "SCORER",
      "TFIDF",
      "ADDSCORES",
      "DIALECT",
      "4",
      "SORTBY",
      "2",
      "@title",
      "ASC",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert!((score_of(&tfidf, "apple") - score_of(&tfidf, "apple pie")).abs() < 1e-9);

  let docnorm = block_on(engine.ft_aggregate(
    "idx",
    "apple",
    &[
      "SCORER",
      "TFIDF.DOCNORM",
      "ADDSCORES",
      "SORTBY",
      "2",
      "@title",
      "ASC",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert!(score_of(&docnorm, "apple") > score_of(&docnorm, "apple pie"));

  let loaded = block_on(engine.ft_aggregate(
    "idx",
    "apple",
    &[
      "ADDSCORES",
      "LOAD",
      "1",
      "@title",
      "SORTBY",
      "2",
      "@title",
      "ASC",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(row_name_li(&loaded.row_li[0]), vec![SCORE_FIELD, "title"]);

  let grouped = block_on(engine.ft_aggregate(
    "idx",
    "apple",
    &[
      "ADDSCORES",
      "GROUPBY",
      "1",
      "@category",
      "REDUCE",
      "SUM",
      "1",
      "@__score",
      "AS",
      "score_sum",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  assert_eq!(grouped.row_li.len(), 2);
  assert!(
    grouped
      .row_li
      .iter()
      .all(|row| number(row, "score_sum") > 0.0)
  );
}

#[test]
fn knn_candidates_keep_distance_order_and_field() {
  let engine = vector_corpus();
  let mut bag = ParamBag::new();
  bag.insert_blob("blob", blob(&[2.0, 0.0]));
  let reply = block_on(engine.ft_aggregate(
    "vidx",
    "*=>[KNN 3 @vec $blob AS dist]",
    &["LOAD", "2", "@title", "@dist"],
    &bag,
  ))
  .unwrap();
  assert_eq!(reply.row_li.len(), 3);
  let title_li: Vec<&str> = reply.row_li.iter().map(|row| text(row, "title")).collect();
  assert_eq!(title_li, vec!["three", "one", "two"]);
  assert!(number(&reply.row_li[0], "dist").abs() < 1e-6);
  assert!((number(&reply.row_li[1], "dist") - 1.0).abs() < 1e-6);
  assert!((number(&reply.row_li[2], "dist") - 29.0).abs() < 1e-5);

  let default_field =
    block_on(engine.ft_aggregate("vidx", "*=>[KNN 2 @vec $blob]", &[], &bag)).unwrap();
  assert_eq!(text(&default_field.row_li[0], "title"), "three");
  assert!(
    default_field.row_li[0]
      .value_map
      .contains_key("__vec_score")
  );

  let sorted = block_on(engine.ft_aggregate(
    "vidx",
    "*=>[KNN 3 @vec $blob AS dist]",
    &[
      "LOAD", "2", "@title", "@dist", "SORTBY", "2", "@dist", "DESC", "LIMIT", "0", "2",
    ],
    &bag,
  ))
  .unwrap();
  let sorted_title_li: Vec<&str> = sorted.row_li.iter().map(|row| text(row, "title")).collect();
  assert_eq!(sorted_title_li, vec!["two", "one"]);

  let textual = block_on(engine.ft_aggregate(
    "vidx",
    "*=>[KNN $k @vec $blob AS dist]",
    &[
      "PARAMS", "4", "k", "2", "blob", "2,0", "LOAD", "2", "@title", "@dist",
    ],
    &ParamBag::new(),
  ))
  .unwrap();
  let textual_title_li: Vec<&str> = textual
    .row_li
    .iter()
    .map(|row| text(row, "title"))
    .collect();
  assert_eq!(textual_title_li, vec!["three", "one"]);

  let filtered = block_on(engine.ft_aggregate(
    "vidx",
    "@title:two=>[KNN 3 @vec $blob AS dist]",
    &["LOAD", "2", "@title", "@dist"],
    &bag,
  ))
  .unwrap();
  assert_eq!(filtered.row_li.len(), 1);
  assert_eq!(text(&filtered.row_li[0], "title"), "two");
}

#[test]
fn withcursor_preserves_typed_params_across_pages() {
  let engine = corpus();
  let mut bag = ParamBag::new();
  bag.insert_blob("min", b"10".to_vec());
  bag.insert_text("max", "40");
  let first = block_on(engine.ft_aggregate(
    "idx",
    "@price:[$min $max]",
    &["SORTBY", "2", "@price", "ASC", "WITHCURSOR", "COUNT", "2"],
    &bag,
  ))
  .unwrap();
  assert_eq!(first.row_li.len(), 2);
  assert_eq!(number(&first.row_li[0], "price"), 10.0);
  assert_eq!(number(&first.row_li[1], "price"), 20.0);
  let cursor = first.cursor.unwrap();
  let second = block_on(engine.ft_cursor_read("idx", cursor, 2)).unwrap();
  let CursorReply::Aggregate(reply) = second else {
    panic!("expected aggregate cursor");
  };
  assert_eq!(reply.row_li.len(), 2);
  assert_eq!(number(&reply.row_li[0], "price"), 30.0);
  assert_eq!(number(&reply.row_li[1], "price"), 40.0);
  assert!(reply.cursor.is_none());
}

#[test]
fn knn_withcursor_keeps_binary_params_and_order_across_pages() {
  let engine = vector_corpus();
  let mut bag = ParamBag::new();
  bag.insert_blob("blob", blob(&[2.0, 0.0]));
  let first = block_on(engine.ft_aggregate(
    "vidx",
    "*=>[KNN 3 @vec $blob AS dist]",
    &["LOAD", "2", "@title", "@dist", "WITHCURSOR", "COUNT", "1"],
    &bag,
  ))
  .unwrap();
  assert_eq!(first.row_li.len(), 1);
  assert_eq!(text(&first.row_li[0], "title"), "three");
  let cursor = first.cursor.unwrap();
  let mut seen = vec![text(&first.row_li[0], "title").to_string()];
  loop {
    let CursorReply::Aggregate(reply) = block_on(engine.ft_cursor_read("vidx", cursor, 1)).unwrap()
    else {
      panic!("expected aggregate cursor");
    };
    seen.extend(
      reply
        .row_li
        .iter()
        .map(|row| text(row, "title").to_string()),
    );
    if reply.cursor.is_none() {
      break;
    }
  }
  assert_eq!(seen, vec!["three", "one", "two"]);
}

#[test]
fn rejects_invalid_aggregate_options() {
  assert!(matches!(
    AggPipeline::parse(&["PARAMS", "3", "a", "1", "b"]),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(matches!(
    AggPipeline::parse(&["PARAMS", "2", "a"]),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(matches!(
    AggPipeline::parse(&["DIALECT", "1"]),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(matches!(
    AggPipeline::parse(&["DIALECT", "5"]),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(matches!(
    AggPipeline::parse(&["DIALECT", "x"]),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(matches!(
    AggPipeline::parse(&["SCORER", "UNKNOWN"]),
    Err(Error::AggregateSyntax(_))
  ));
  assert!(AggPipeline::parse(&["SCORER", "BM25STD", "DIALECT", "4", "ADDSCORES"]).is_ok());
  let parsed = AggPipeline::parse(&[
    "PARAMS",
    "2",
    "name",
    "value",
    "DIALECT",
    "2",
    "SCORER",
    "TFIDF",
    "ADDSCORES",
  ])
  .unwrap();
  assert_eq!(parsed.dialect, Some(2));
  assert!(parsed.add_scores);
  assert_eq!(parsed.param_li.len(), 1);
}
