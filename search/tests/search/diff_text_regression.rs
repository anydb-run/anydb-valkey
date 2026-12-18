//! Regression coverage for shared-lexeme replacement and unchanged writes.

use anydb_base::{JsonbDoc, TimeoutBudget, WireWriter, strinc};
use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_search::{
  Document, Error, FieldValue, IndexSchema, ParamBag, ROW_FORMAT_VER, SearchEngine, SearchReply,
  VectorAlgo,
};

use crate::common::{Fixture, begin, blob, block_on};

const TITLE_FIELD: u32 = 0;
const BODY_FIELD: u32 = 1;
const TAG_FIELD: u32 = 2;
const PRICE_FIELD: u32 = 3;
const COUNT_FIELD: u32 = 4;
const VEC_FIELD: u32 = 5;

fn schema() -> IndexSchema {
  let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema.add_text("body", 1.0).unwrap();
  schema.add_tag("tags", ",", false).unwrap();
  schema.add_numeric("price").unwrap();
  schema.add_numeric("count").unwrap();
  schema
    .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::L2)
    .unwrap();
  schema
}

fn base_doc() -> Document {
  Document::new(7, "doc:1")
    .text("title", "alpha beta")
    .text("body", "shared body")
    .tag("tags", "red,blue")
    .number("price", 10.0)
    .vector("vec", vec![1.0, 0.0])
}

fn search_doc(engine: &SearchEngine<MockTiKvClient>, query: &str) -> SearchReply {
  block_on(engine.ft_search("idx", query, &[], &ParamBag::new())).unwrap()
}

fn knn_doc(engine: &SearchEngine<MockTiKvClient>, value: &[f32]) -> SearchReply {
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(value));
  block_on(engine.ft_search(
    "idx",
    "*=>[KNN 4 @vec $blob AS score]",
    &["WITHSCORES"],
    &param_bag,
  ))
  .unwrap()
}

fn mutations_under(entry_li: &[anydb_kv::MutationEntry], prefix: &[u8]) -> usize {
  entry_li
    .iter()
    .filter(|entry| entry.key.starts_with(prefix))
    .count()
}

fn assert_matches_rebuild(
  updated: &SearchEngine<MockTiKvClient>,
  rebuilt: &SearchEngine<MockTiKvClient>,
) {
  for query in [
    "alpha",
    "gamma",
    "beta",
    "shared",
    "@tags:{blue}",
    "@price:[10 10]",
  ] {
    assert_eq!(
      search_doc(updated, query),
      search_doc(rebuilt, query),
      "query {query} differs from a rebuild"
    );
  }
  let return_opt = ["RETURN", "3", "title", "body", "tags"];
  let left = block_on(updated.ft_search("idx", "*", &return_opt, &ParamBag::new())).unwrap();
  let right = block_on(rebuilt.ft_search("idx", "*", &return_opt, &ParamBag::new())).unwrap();
  assert_eq!(left, right);
  assert_eq!(knn_doc(updated, &[1.0, 0.0]), knn_doc(rebuilt, &[1.0, 0.0]));
}

#[test]
fn shared_lexeme_text_update_matches_a_rebuild() {
  let updated_fixture = Fixture::new();
  let updated = updated_fixture.engine();
  let rebuilt_fixture = Fixture::new();
  let rebuilt = rebuilt_fixture.engine();
  let final_doc = Document::new(7, "doc:1")
    .text("title", "alpha gamma")
    .text("body", "shared body")
    .tag("tags", "red,blue")
    .number("price", 10.0)
    .vector("vec", vec![1.0, 0.0]);

  block_on(async {
    updated.create_index(schema()).await.unwrap();
    updated.add_document("idx", base_doc()).await.unwrap();
    updated
      .add_document("idx", final_doc.clone())
      .await
      .unwrap();
    rebuilt.create_index(schema()).await.unwrap();
    rebuilt.add_document("idx", final_doc).await.unwrap();
    let index = updated.index("idx").await.unwrap();
    updated.flush_index(&index).await.unwrap();

    assert_eq!(search_doc(&updated, "alpha").total, 1);
    assert_eq!(search_doc(&updated, "gamma").total, 1);
    assert_eq!(search_doc(&updated, "beta").total, 0);
    assert_matches_rebuild(&updated, &rebuilt);
  });
}

#[test]
fn text_field_removal_and_readdition_keeps_lexeme_live() {
  let updated_fixture = Fixture::new();
  let updated = updated_fixture.engine();
  let rebuilt_fixture = Fixture::new();
  let rebuilt = rebuilt_fixture.engine();

  block_on(async {
    updated.create_index(schema()).await.unwrap();
    updated.add_document("idx", base_doc()).await.unwrap();
    let mut removed = base_doc();
    removed.field_map.remove("title");
    updated.add_document("idx", removed).await.unwrap();
    assert_eq!(search_doc(&updated, "alpha").total, 0);

    // A later transaction uses a newer generation, so the resurrected live
    // posting must outrank the older tombstone.
    updated_fixture.cluster.advance_physical_ms(1 << 21);
    updated.add_document("idx", base_doc()).await.unwrap();
    rebuilt.create_index(schema()).await.unwrap();
    rebuilt.add_document("idx", base_doc()).await.unwrap();
    let index = updated.index("idx").await.unwrap();
    updated.flush_index(&index).await.unwrap();

    assert_eq!(search_doc(&updated, "alpha").total, 1);
    assert_eq!(search_doc(&updated, "beta").total, 1);
    assert_matches_rebuild(&updated, &rebuilt);
  });
}

#[test]
fn identical_rewrite_stages_nothing_and_field_addition_only_writes_new_fields() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(schema()).await.unwrap();
    let initial = Document::new(7, "doc:1")
      .text("title", "alpha beta")
      .number("price", 10.0)
      .vector("vec", vec![1.0, 0.0]);
    engine.add_document("idx", initial.clone()).await.unwrap();
    let index = engine.index("idx").await.unwrap();

    let mut txn = begin(&fixture);
    index
      .add_document(&mut txn, &initial, TimeoutBudget::empty())
      .await
      .unwrap();
    let entry_li = txn.state().mutation_li().to_vec();
    let index_id = index.index_id();
    for field_id in [TITLE_FIELD, BODY_FIELD] {
      assert_eq!(
        mutations_under(&entry_li, &index.text_prefix(field_id)),
        0,
        "an identical rewrite must touch no GIN rows for field {field_id}"
      );
    }
    assert_eq!(
      mutations_under(
        &entry_li,
        &index.key().numeric_prefix(index_id, PRICE_FIELD)
      ),
      0
    );
    assert_eq!(
      mutations_under(&entry_li, &index.vector_prefix(VEC_FIELD)),
      0
    );
    txn.commit().await.unwrap();

    let mut added = initial;
    added.field_map.insert(
      Box::from("body"),
      FieldValue::Text(Box::from("gamma delta")),
    );
    added
      .field_map
      .insert(Box::from("tags"), FieldValue::Tag(Box::from("red,blue")));
    added
      .field_map
      .insert(Box::from("count"), FieldValue::Number(5.0));
    let mut txn = begin(&fixture);
    index
      .add_document(&mut txn, &added, TimeoutBudget::empty())
      .await
      .unwrap();
    let entry_li = txn.state().mutation_li().to_vec();
    assert_eq!(
      mutations_under(&entry_li, &index.text_prefix(TITLE_FIELD)),
      0,
      "an unchanged title field must not write GIN rows"
    );
    assert_eq!(
      mutations_under(
        &entry_li,
        &index.key().numeric_prefix(index_id, PRICE_FIELD)
      ),
      0,
      "an unchanged numeric field must not write postings"
    );
    assert_eq!(
      mutations_under(&entry_li, &index.vector_prefix(VEC_FIELD)),
      0,
      "an unchanged vector field must not write graph rows"
    );
    assert!(mutations_under(&entry_li, &index.text_prefix(BODY_FIELD)) > 0);
    assert!(mutations_under(&entry_li, &index.key().tag_prefix(index_id, TAG_FIELD)) > 0);
    assert!(
      mutations_under(
        &entry_li,
        &index.key().numeric_prefix(index_id, COUNT_FIELD)
      ) > 0
    );
    assert_eq!(
      mutations_under(&entry_li, &index.key().doc_prefix(index_id)),
      1
    );
    let body_stat = index.key().field_stat_key(index_id, BODY_FIELD);
    let title_stat = index.key().field_stat_key(index_id, TITLE_FIELD);
    assert!(entry_li.iter().any(|entry| entry.key == body_stat));
    assert!(entry_li.iter().all(|entry| entry.key != title_stat));
    txn.commit().await.unwrap();
    engine.flush_index(&index).await.unwrap();

    assert_eq!(search_doc(&engine, "alpha").total, 1);
    assert_eq!(search_doc(&engine, "gamma").total, 1);
    assert_eq!(search_doc(&engine, "@tags:{blue}").total, 1);
    assert_eq!(search_doc(&engine, "@count:[5 5]").total, 1);
    assert_eq!(knn_doc(&engine, &[1.0, 0.0]).total, 1);
  });
}

#[test]
fn unchanged_mismatched_stored_value_reports_field_type() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(schema()).await.unwrap();
    engine
      .add_document("idx", Document::new(7, "doc:1").text("title", "alpha"))
      .await
      .unwrap();
    let index = engine.index("idx").await.unwrap();
    let logical = index.key().doc_prefix(index.index_id());
    let start = fixture.keyspace.pack(&logical);
    let end = fixture
      .keyspace
      .pack(&strinc(&logical).expect("prefix has an end"));
    let pair_li = fixture
      .cluster
      .scan_range(&start, &end, fixture.cluster.tso_one(), 16);
    assert_eq!(pair_li.len(), 1);
    let doc_key = fixture
      .keyspace
      .strip(&pair_li.first().expect("document row").0)
      .unwrap()
      .to_vec();

    // Rewrite the stored row with a Number value for the declared TEXT field.
    let mut out = WireWriter::with_capacity(64);
    out.u8(ROW_FORMAT_VER);
    out.u64(7);
    out.raw(b"doc:1").unwrap();
    out.u32(1);
    out.text("title").unwrap();
    out.u8(b'N');
    out.u64(42.0_f64.to_bits());
    let mut txn = begin(&fixture);
    txn.put(&doc_key, &out.buf).unwrap();
    txn.commit().await.unwrap();

    let mut doc = Document::new(7, "doc:1");
    doc
      .field_map
      .insert(Box::from("title"), FieldValue::Number(42.0));
    let mut txn = begin(&fixture);
    let err = index
      .add_document(&mut txn, &doc, TimeoutBudget::empty())
      .await
      .unwrap_err();
    assert!(
      matches!(err, Error::FieldType { .. }),
      "expected FieldType for the mismatched stored row, got {err:?}"
    );
  });
}

#[test]
fn json_shared_lexeme_update_matches_a_rebuild() {
  let updated_fixture = Fixture::new();
  let updated = updated_fixture.engine();
  let rebuilt_fixture = Fixture::new();
  let rebuilt = rebuilt_fixture.engine();
  let initial =
    JsonbDoc::from_json_str(r#"{"title":"alpha beta","body":"shared body","vec":[1.0,0.0]}"#)
      .unwrap();
  let next =
    JsonbDoc::from_json_str(r#"{"title":"alpha gamma","body":"shared body","vec":[1.0,0.0]}"#)
      .unwrap();

  block_on(async {
    updated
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
        "$.body",
        "AS",
        "body",
        "TEXT",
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
        "L2",
      ])
      .await
      .unwrap();
    rebuilt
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
        "$.body",
        "AS",
        "body",
        "TEXT",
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
        "L2",
      ])
      .await
      .unwrap();

    let mut txn = begin(&updated_fixture);
    updated
      .on_json_ref_write(&mut txn, b"doc:1", initial.as_ref())
      .await
      .unwrap();
    txn.commit().await.unwrap();
    let mut txn = begin(&updated_fixture);
    updated
      .on_json_ref_write(&mut txn, b"doc:1", next.as_ref())
      .await
      .unwrap();
    txn.commit().await.unwrap();
    let mut txn = begin(&rebuilt_fixture);
    rebuilt
      .on_json_ref_write(&mut txn, b"doc:1", next.as_ref())
      .await
      .unwrap();
    txn.commit().await.unwrap();

    let updated_index = updated.index("jit").await.unwrap();
    updated.flush_index(&updated_index).await.unwrap();
    let rebuilt_index = rebuilt.index("jit").await.unwrap();
    rebuilt.flush_index(&rebuilt_index).await.unwrap();

    for query in ["alpha", "gamma", "beta", "shared"] {
      let left = block_on(updated.ft_search("jit", query, &[], &ParamBag::new())).unwrap();
      let right = block_on(rebuilt.ft_search("jit", query, &[], &ParamBag::new())).unwrap();
      assert_eq!(left, right, "query {query} differs from a rebuild");
    }
    assert_eq!(
      block_on(updated.ft_search("jit", "alpha", &[], &ParamBag::new()))
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      block_on(updated.ft_search("jit", "beta", &[], &ParamBag::new()))
        .unwrap()
        .total,
      0
    );
    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&[1.0, 0.0]));
    let query = "*=>[KNN 4 @vec $blob AS score]";
    let left = block_on(updated.ft_search("jit", query, &["WITHSCORES"], &param_bag)).unwrap();
    let right = block_on(rebuilt.ft_search("jit", query, &["WITHSCORES"], &param_bag)).unwrap();
    assert_eq!(left, right);
  });
}
