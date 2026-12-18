//! Per-field differential search index updates and zero-copy JSON hook writes.

use anydb_base::{JsonbDoc, TimeoutBudget, strinc};
use anydb_fts_core::TsConfig;
use anydb_index::{DELTA_TAG, TOMBSTONE_TAG, VectorMetric};
use anydb_kv::{MutOp, MutationEntry};
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_search::{
  Document, FieldValue, IndexSchema, ParamBag, SearchEngine, SearchIndex, SearchReply, VectorAlgo,
};

use crate::common::{Fixture, begin, blob, block_on};

const TEXT_FIELD: u32 = 0;
const BODY_FIELD: u32 = 1;
const TAG_FIELD: u32 = 2;
const PRICE_FIELD: u32 = 3;
const COUNT_FIELD: u32 = 4;
const VEC_FIELD: u32 = 5;
const FLAT_FIELD: u32 = 6;

#[derive(Default, Debug)]
struct MutStat {
  put_n: usize,
  delete_n: usize,
  byte_n: usize,
}

impl MutStat {
  fn total(&self) -> usize {
    self.put_n + self.delete_n
  }
}

fn stat_under(entry_li: &[MutationEntry], prefix: &[u8]) -> MutStat {
  let mut stat = MutStat::default();
  for entry in entry_li {
    if !entry.key.starts_with(prefix) {
      continue;
    }
    match entry.op {
      MutOp::Put => {
        stat.put_n += 1;
        stat.byte_n += entry.key.len() + entry.value.len();
      }
      MutOp::Delete => {
        stat.delete_n += 1;
        stat.byte_n += entry.key.len();
      }
      _ => {}
    }
  }
  stat
}

fn prefixed(prefix: &[u8], tag: u8) -> Vec<u8> {
  let mut out = prefix.to_vec();
  out.push(tag);
  out
}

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
    .add_vector("vec_flat", VectorAlgo::Flat, 2, VectorMetric::L2)
    .unwrap();
  schema
}

fn base_doc() -> Document {
  Document::new(7, "doc:1")
    .text("title", "alpha beta gamma")
    .text("body", "delta epsilon zeta")
    .tag("tags", "red,blue")
    .number("price", 10.0)
    .number("count", 3.0)
    .vector("vec", vec![1.0, 0.0])
    .vector("vec_flat", vec![0.0, 1.0])
}

fn with_field(doc: &Document, name: &str, value: FieldValue) -> Document {
  let mut next = doc.clone();
  next.field_map.insert(Box::from(name), value);
  next
}

fn scan_n(fixture: &Fixture, logical_prefix: &[u8]) -> usize {
  let start = fixture.keyspace.pack(logical_prefix);
  let end = fixture
    .keyspace
    .pack(&strinc(logical_prefix).expect("prefix has an end"));
  fixture
    .cluster
    .scan_range(&start, &end, fixture.cluster.tso_one(), 1_000)
    .len()
}

fn search(
  engine: &SearchEngine<MockTiKvClient>,
  query: &str,
  opt_li: &[&str],
  param_bag: &ParamBag,
) -> SearchReply {
  block_on(engine.ft_search("idx", query, opt_li, param_bag)).unwrap()
}

fn search_doc(engine: &SearchEngine<MockTiKvClient>, query: &str) -> SearchReply {
  search(engine, query, &[], &ParamBag::new())
}

fn knn_doc(engine: &SearchEngine<MockTiKvClient>, value: &[f32]) -> SearchReply {
  let mut param_bag = ParamBag::new();
  param_bag.insert_blob("blob", blob(value));
  search(
    engine,
    "*=>[KNN 4 @vec $blob AS score]",
    &["WITHSCORES"],
    &param_bag,
  )
}

fn assert_field_stat_absent(entry_li: &[MutationEntry], index: &SearchIndex, field_id: u32) {
  let key = index.key().field_stat_key(index.index_id(), field_id);
  assert!(
    entry_li.iter().all(|entry| entry.key != key),
    "unchanged field {field_id} must not write its statistic row"
  );
}

fn assert_mapping_unchanged(
  entry_li: &[MutationEntry],
  index: &SearchIndex,
  key: &[u8],
  doc_id: u64,
) {
  let index_id = index.index_id();
  let by_key = index.key().by_key_key(index_id, key).unwrap();
  let by_id = index.key().by_id_key(index_id, doc_id);
  assert!(
    entry_li.iter().all(|entry| entry.key != by_key),
    "an in-place update must keep the key mapping row"
  );
  assert!(
    entry_li.iter().all(|entry| entry.key != by_id),
    "an in-place update must keep the id mapping row"
  );
}

#[test]
fn scalar_update_skips_unchanged_field_posting() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(schema()).await.unwrap();
    engine.add_document("idx", base_doc()).await.unwrap();
    engine.add_document("idx", base_doc()).await.unwrap();
    let index = engine.index("idx").await.unwrap();
    let updated = with_field(&base_doc(), "price", FieldValue::Number(20.0));

    let mut txn = begin(&fixture);
    index
      .add_document(&mut txn, &updated, TimeoutBudget::empty())
      .await
      .unwrap();
    let entry_li = txn.state().mutation_li().to_vec();
    let index_id = index.index_id();

    for field_id in [TEXT_FIELD, BODY_FIELD] {
      assert_eq!(
        stat_under(&entry_li, &index.text_prefix(field_id)).total(),
        0,
        "unchanged text field {field_id} must not touch GIN"
      );
    }
    assert_eq!(
      stat_under(&entry_li, &index.key().tag_prefix(index_id, TAG_FIELD)).total(),
      0
    );
    assert_eq!(
      stat_under(
        &entry_li,
        &index.key().numeric_prefix(index_id, COUNT_FIELD)
      )
      .total(),
      0
    );
    for field_id in [VEC_FIELD, FLAT_FIELD] {
      assert_eq!(
        stat_under(&entry_li, &index.vector_prefix(field_id)).total(),
        0,
        "unchanged vector field {field_id} must not touch its vector rows"
      );
    }
    let price = stat_under(
      &entry_li,
      &index.key().numeric_prefix(index_id, PRICE_FIELD),
    );
    assert_eq!(price.delete_n, 1);
    assert_eq!(price.put_n, 1);
    assert_eq!(
      stat_under(&entry_li, &index.key().doc_prefix(index_id)).put_n,
      1
    );
    assert_mapping_unchanged(&entry_li, &index, b"doc:1", 7);
    let stat_key = index.key().stat_key(index_id);
    assert!(entry_li.iter().all(|entry| entry.key != stat_key));
    assert_field_stat_absent(&entry_li, &index, TEXT_FIELD);
    assert_field_stat_absent(&entry_li, &index, BODY_FIELD);
    assert_field_stat_absent(&entry_li, &index, VEC_FIELD);

    txn.commit().await.unwrap();
    engine.flush_index(&index).await.unwrap();
    assert_eq!(search_doc(&engine, "@price:[10 10]").total, 0);
    assert_eq!(search_doc(&engine, "@price:[20 20]").total, 1);
    assert_eq!(search_doc(&engine, "alpha").total, 1);
    assert_eq!(search_doc(&engine, "@tags:{blue}").total, 1);
    assert_eq!(search_doc(&engine, "@count:[3 3]").total, 1);
    assert_eq!(knn_doc(&engine, &[1.0, 0.0]).total, 1);
    assert_eq!(engine.ft_info("idx").await.unwrap().doc_cnt, 1);
  });
}

#[test]
fn vector_update_keeps_scalar_postings_and_stages_no_tombstone_row() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(schema()).await.unwrap();
    engine.add_document("idx", base_doc()).await.unwrap();
    let index = engine.index("idx").await.unwrap();
    let updated = with_field(
      &base_doc(),
      "vec",
      FieldValue::Vector(vec![0.5_f32, 0.5].into_boxed_slice()),
    );
    let vec_prefix = index.vector_prefix(VEC_FIELD);
    let tomb_prefix = prefixed(&vec_prefix, TOMBSTONE_TAG);
    let delta_prefix = prefixed(&vec_prefix, DELTA_TAG);
    let tomb_before = scan_n(&fixture, &tomb_prefix);
    let delta_before = scan_n(&fixture, &delta_prefix);

    let mut txn = begin(&fixture);
    index
      .add_document(&mut txn, &updated, TimeoutBudget::empty())
      .await
      .unwrap();
    let entry_li = txn.state().mutation_li().to_vec();
    let index_id = index.index_id();

    for field_id in [TEXT_FIELD, BODY_FIELD] {
      assert_eq!(
        stat_under(&entry_li, &index.text_prefix(field_id)).total(),
        0
      );
    }
    assert_eq!(
      stat_under(&entry_li, &index.key().tag_prefix(index_id, TAG_FIELD)).total(),
      0
    );
    for field_id in [PRICE_FIELD, COUNT_FIELD] {
      assert_eq!(
        stat_under(&entry_li, &index.key().numeric_prefix(index_id, field_id)).total(),
        0
      );
    }
    assert_eq!(
      stat_under(&entry_li, &index.vector_prefix(FLAT_FIELD)).total(),
      0
    );
    assert_eq!(stat_under(&entry_li, &tomb_prefix).put_n, 0);
    assert_eq!(stat_under(&entry_li, &delta_prefix).put_n, 1);
    assert_eq!(
      stat_under(&entry_li, &index.key().doc_prefix(index_id)).put_n,
      1
    );
    assert_mapping_unchanged(&entry_li, &index, b"doc:1", 7);
    assert_field_stat_absent(&entry_li, &index, TEXT_FIELD);
    assert_field_stat_absent(&entry_li, &index, VEC_FIELD);

    txn.commit().await.unwrap();
    assert_eq!(scan_n(&fixture, &tomb_prefix), tomb_before);
    assert_eq!(scan_n(&fixture, &delta_prefix), delta_before + 1);
    engine.flush_index(&index).await.unwrap();
    assert_eq!(scan_n(&fixture, &tomb_prefix), tomb_before);
    assert_eq!(scan_n(&fixture, &delta_prefix), delta_before);
    assert_eq!(search_doc(&engine, "alpha").total, 1);
    assert_eq!(search_doc(&engine, "@price:[10 10]").total, 1);
    assert_eq!(knn_doc(&engine, &[0.5, 0.5]).total, 1);
  });
}

#[test]
fn removed_field_drops_posting_and_stat_and_matches_rebuild() {
  let updated_fixture = Fixture::new();
  let updated_engine = updated_fixture.engine();
  let rebuilt_fixture = Fixture::new();
  let rebuilt_engine = rebuilt_fixture.engine();
  let updated_engine: &SearchEngine<MockTiKvClient> = &updated_engine;
  let rebuilt_engine: &SearchEngine<MockTiKvClient> = &rebuilt_engine;

  let final_doc = Document::new(7, "doc:1")
    .text("title", "alpha beta gamma")
    .text("body", "omega sigma")
    .tag("tags", "green")
    .number("price", 20.0)
    .vector("vec", vec![0.25, 0.75]);

  block_on(async {
    updated_engine.create_index(schema()).await.unwrap();
    updated_engine
      .add_document("idx", base_doc())
      .await
      .unwrap();
    let index = updated_engine.index("idx").await.unwrap();
    let mut txn = begin(&updated_fixture);
    index
      .add_document(&mut txn, &final_doc, TimeoutBudget::empty())
      .await
      .unwrap();
    let entry_li = txn.state().mutation_li().to_vec();
    let index_id = index.index_id();
    assert_eq!(
      stat_under(&entry_li, &index.text_prefix(TEXT_FIELD)).total(),
      0
    );
    assert!(stat_under(&entry_li, &index.key().tag_prefix(index_id, TAG_FIELD)).delete_n >= 2);
    assert!(stat_under(&entry_li, &index.key().tag_prefix(index_id, TAG_FIELD)).put_n > 0);
    assert!(
      stat_under(
        &entry_li,
        &index.key().numeric_prefix(index_id, COUNT_FIELD)
      )
      .delete_n
        >= 1
    );
    assert_eq!(
      stat_under(&entry_li, &index.vector_prefix(FLAT_FIELD)).delete_n,
      1
    );
    let tomb_prefix = prefixed(&index.vector_prefix(VEC_FIELD), TOMBSTONE_TAG);
    assert_eq!(stat_under(&entry_li, &tomb_prefix).put_n, 0);
    txn.commit().await.unwrap();
    updated_engine.flush_index(&index).await.unwrap();

    rebuilt_engine.create_index(schema()).await.unwrap();
    rebuilt_engine.add_document("idx", final_doc).await.unwrap();

    for query in [
      "alpha",
      "omega",
      "@tags:{green}",
      "@price:[20 20]",
      "@count:[3 3]",
      "delta",
    ] {
      let left = search_doc(updated_engine, query);
      let right = search_doc(rebuilt_engine, query);
      assert_eq!(left, right, "query {query} differs from a rebuild");
    }
    assert_eq!(search_doc(updated_engine, "delta").total, 0);
    assert_eq!(
      knn_doc(updated_engine, &[0.25, 0.75]),
      knn_doc(rebuilt_engine, &[0.25, 0.75])
    );
    let left = search(
      updated_engine,
      "*",
      &["RETURN", "3", "title", "price", "tags"],
      &ParamBag::new(),
    );
    let right = search(
      rebuilt_engine,
      "*",
      &["RETURN", "3", "title", "price", "tags"],
      &ParamBag::new(),
    );
    assert_eq!(left, right);
    assert_eq!(updated_engine.ft_info("idx").await.unwrap().doc_cnt, 1);
  });
}

#[test]
fn vector_update_matches_a_rebuild_with_several_documents() {
  let updated_fixture = Fixture::new();
  let updated_engine = updated_fixture.engine();
  let rebuilt_fixture = Fixture::new();
  let rebuilt_engine = rebuilt_fixture.engine();
  let doc_for = |id: u64, value: f32| {
    Document::new(id, &format!("doc:{id}"))
      .text("title", &format!("entry {id}"))
      .number("price", id as f64)
      .vector("vec", vec![value, 0.0])
  };
  block_on(async {
    updated_engine.create_index(schema()).await.unwrap();
    rebuilt_engine.create_index(schema()).await.unwrap();
    for id in 1..=6_u64 {
      let doc = doc_for(id, id as f32);
      updated_engine
        .add_document("idx", doc.clone())
        .await
        .unwrap();
      rebuilt_engine.add_document("idx", doc).await.unwrap();
    }
    let index = updated_engine.index("idx").await.unwrap();
    let mut txn = begin(&updated_fixture);
    index
      .add_document(&mut txn, &doc_for(4, 0.1), TimeoutBudget::empty())
      .await
      .unwrap();
    let entry_li = txn.state().mutation_li().to_vec();
    assert_eq!(
      stat_under(
        &entry_li,
        &index.key().numeric_prefix(index.index_id(), PRICE_FIELD)
      )
      .total(),
      0
    );
    txn.commit().await.unwrap();
    updated_engine.flush_index(&index).await.unwrap();
    rebuilt_engine
      .add_document("idx", doc_for(4, 0.1))
      .await
      .unwrap();

    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&[0.1, 0.0]));
    let query = "*=>[KNN 6 @vec $blob AS score]";
    let left = block_on(updated_engine.ft_search("idx", query, &[], &param_bag)).unwrap();
    let right = block_on(rebuilt_engine.ft_search("idx", query, &[], &param_bag)).unwrap();
    assert_eq!(left.total, 6);
    assert_eq!(left, right);
    assert_eq!(
      engine_info(&updated_engine).await,
      engine_info(&rebuilt_engine).await
    );
  });
}

async fn engine_info(engine: &SearchEngine<MockTiKvClient>) -> usize {
  engine.ft_info("idx").await.unwrap().doc_cnt
}

#[test]
fn json_type_change_only_rewrites_changed_field() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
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
        "L2",
      ])
      .await
      .unwrap();
    let mut txn = begin(&fixture);
    engine
      .on_json_write(
        &mut txn,
        b"doc:1",
        br#"{"title":"hello world","tags":["a","b"],"price":10,"vec":[1.0,0.0]}"#,
      )
      .await
      .unwrap();
    txn.commit().await.unwrap();
    let index = engine.index("jit").await.unwrap();
    engine.flush_index(&index).await.unwrap();

    let next = JsonbDoc::from_json_str(
      r#"{"title":"hello world","tags":"single","price":"bad","vec":[1.0,0.0]}"#,
    )
    .unwrap();
    let mut txn = begin(&fixture);
    engine
      .on_json_ref_write(&mut txn, b"doc:1", next.as_ref())
      .await
      .unwrap();
    let entry_li = txn.state().mutation_li().to_vec();
    let index_id = index.index_id();
    assert_eq!(
      stat_under(&entry_li, &index.text_prefix(0)).total(),
      0,
      "unchanged title GIN postings must stay untouched"
    );
    assert_eq!(
      stat_under(&entry_li, &index.vector_prefix(3)).total(),
      0,
      "unchanged vector field must stay untouched"
    );
    let tag = stat_under(&entry_li, &index.key().tag_prefix(index_id, 1));
    assert!(tag.delete_n >= 2);
    assert!(tag.put_n >= 1);
    let price = stat_under(&entry_li, &index.key().numeric_prefix(index_id, 2));
    assert_eq!(price.delete_n, 1);
    assert_eq!(price.put_n, 0);
    txn.commit().await.unwrap();
    engine.flush_index(&index).await.unwrap();

    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&[1.0, 0.0]));
    assert_eq!(
      engine
        .ft_search("jit", "hello", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("jit", "@tags:{single}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("jit", "@tags:{a}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
    assert_eq!(
      engine
        .ft_search("jit", "@price:[10 10]", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
    assert_eq!(
      engine
        .ft_search("jit", "*=>[KNN 1 @vec $blob AS score]", &[], &param_bag)
        .await
        .unwrap()
        .total,
      1
    );
  });
}
