//! Regression tests for filtered KNN, `VectorAlgo::Flat` exact evaluation,
//! short-circuiting on empty filters/indexes, and missing vector fields.

use anydb_base::TimeoutBudget;
use anydb_fts_core::TsConfig;
use anydb_index::VectorMetric;
use anydb_kv::{TiKvTxn, TxnCfg};
use anydb_valkey_search::{
  Document, IndexSchema, ParamBag, SearchEngine, VectorAlgo, vector_distance,
};

use crate::common::{CountingClient, Fixture, blob, block_on, counting_engine, key_li};

type OracleDoc = (String, Option<Vec<f32>>, bool);

fn oracle_key_li(
  doc_li: &[OracleDoc],
  query: &[f32],
  metric: VectorMetric,
  k: usize,
) -> Vec<String> {
  let mut scored: Vec<(String, f64)> = doc_li
    .iter()
    .filter_map(|(key, vec, eligible)| {
      if !*eligible {
        return None;
      }
      let vec = vec.as_ref()?;
      let dist = vector_distance(metric, query, vec).unwrap();
      Some((key.clone(), dist))
    })
    .collect();
  scored.sort_by(|left, right| {
    let ld = if left.1.is_nan() {
      f64::INFINITY
    } else {
      left.1
    };
    let rd = if right.1.is_nan() {
      f64::INFINITY
    } else {
      right.1
    };
    ld.total_cmp(&rd).then_with(|| left.0.cmp(&right.0))
  });
  scored.truncate(k);
  scored.into_iter().map(|(key, _)| key).collect()
}

async fn insert_batch(
  client: &CountingClient,
  engine: &SearchEngine<CountingClient>,
  index_name: &str,
  doc_li: &[Document],
) {
  let index = engine.index(index_name).await.unwrap();
  for chunk in doc_li.chunks(500) {
    let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .unwrap();
    for doc in chunk {
      index
        .add_document(&mut txn, doc, TimeoutBudget::empty())
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();
  }
  engine.flush_index(&index).await.unwrap();
}

#[test]
fn empty_filter_and_empty_index_skip_hnsw_reads() {
  let fixture = Fixture::new();
  let (client, engine) = counting_engine(&fixture);
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_tag("category", ",", false).unwrap();
    schema
      .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::L2)
      .unwrap();
    engine.create_index(schema).await.unwrap();

    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&[0.0, 0.0]));

    // Empty index (`doc_cnt == 0`) must short-circuit with zero HNSW reads.
    client.reset();
    let empty_reply = engine
      .ft_search("idx", "*=>[KNN 5 @vec $blob AS score]", &[], &param_bag)
      .await
      .unwrap();
    assert_eq!(empty_reply.total, 0);
    let (hnsw_get, _, hnsw_scan, _) = client.snapshot();
    assert_eq!(hnsw_get, 0);
    assert_eq!(hnsw_scan, 0);

    // Non-empty index with empty filter result (`filter_set.is_empty()`).
    let mut doc_li = Vec::new();
    for id in 1..=20_u64 {
      doc_li.push(
        Document::new(id, &format!("doc:{id}"))
          .tag("category", "a")
          .vector("vec", vec![id as f32, 0.0]),
      );
    }
    insert_batch(&client, &engine, "idx", &doc_li).await;

    client.reset();
    let miss_reply = engine
      .ft_search(
        "idx",
        "@category:{missing}=>[KNN 5 @vec $blob AS score]",
        &[],
        &param_bag,
      )
      .await
      .unwrap();
    assert_eq!(miss_reply.total, 0);
    let (hnsw_get, _, hnsw_scan, _) = client.snapshot();
    assert_eq!(hnsw_get, 0);
    assert_eq!(hnsw_scan, 0);

    // Non-empty index whose documents all lack the target vector field.
    engine
      .ft_create(&[
        "no_vec_idx",
        "SCHEMA",
        "category",
        "TAG",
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
    let no_vec_li: Vec<Document> = (1..=10_u64)
      .map(|id| Document::new(id, &format!("doc:{id}")).tag("category", "a"))
      .collect();
    insert_batch(&client, &engine, "no_vec_idx", &no_vec_li).await;
    client.reset();
    let no_vec_reply = engine
      .ft_search(
        "no_vec_idx",
        "*=>[KNN 5 @vec $blob AS score]",
        &[],
        &param_bag,
      )
      .await
      .unwrap();
    assert_eq!(no_vec_reply.total, 0);
    let (hnsw_get, _, hnsw_scan, _) = client.snapshot();
    assert_eq!(hnsw_get, 0);
    assert_eq!(hnsw_scan, 0);
  });
}

#[test]
fn low_selectivity_filter_uses_prefilter_without_hnsw_amplification() {
  let fixture = Fixture::new();
  let (client, engine) = counting_engine(&fixture);
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_tag("category", ",", false).unwrap();
    schema
      .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::L2)
      .unwrap();
    engine.create_index(schema).await.unwrap();

    let mut doc_li = Vec::new();
    let mut oracle_li = Vec::new();
    for id in 1..=500_u64 {
      let rare = id > 495;
      let tag = if rare { "rare" } else { "common" };
      let vec = vec![id as f32, 0.0];
      oracle_li.push((format!("doc:{id}"), Some(vec.clone()), rare));
      doc_li.push(
        Document::new(id, &format!("doc:{id}"))
          .tag("category", tag)
          .vector("vec", vec),
      );
    }
    insert_batch(&client, &engine, "idx", &doc_li).await;

    let query = [0.0_f32, 0.0];
    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&query));

    client.reset();
    let reply = engine
      .ft_search(
        "idx",
        "@category:{rare}=>[KNN 5 @vec $blob AS score]",
        &[],
        &param_bag,
      )
      .await
      .unwrap();
    let (hnsw_get, hnsw_key_cnt, hnsw_scan, total_get_key_cnt) = client.snapshot();
    assert_eq!(
      key_li(&reply),
      oracle_key_li(&oracle_li, &query, VectorMetric::L2, 5)
    );
    assert_eq!(hnsw_get, 0);
    assert_eq!(hnsw_key_cnt, 0);
    assert_eq!(hnsw_scan, 0);
    // Pre-filter reads only metadata/tag/vector/doc rows proportional to the 5 matches.
    assert!(
      total_get_key_cnt <= 30,
      "unexpected read amplification: {total_get_key_cnt}"
    );
  });
}

#[test]
fn flat_vector_index_achieves_perfect_recall_without_hnsw() {
  let fixture = Fixture::new();
  let (client, engine) = counting_engine(&fixture);
  block_on(async {
    engine
      .ft_create(&[
        "idx",
        "SCHEMA",
        "category",
        "TAG",
        "vec",
        "VECTOR",
        "FLAT",
        "6",
        "TYPE",
        "FLOAT32",
        "DIM",
        "3",
        "DISTANCE_METRIC",
        "L2",
      ])
      .await
      .unwrap();

    // Write via transaction without flush_index first: FLAT must not depend on
    // background HNSW graph merges and must never invoke HNSW reads.
    let mut doc_li = Vec::new();
    let mut oracle_li = Vec::new();
    for id in 1..=120_u64 {
      let angle = (id as f32) * 0.13;
      let vec = vec![
        angle.cos() * (id as f32),
        angle.sin() * (id as f32),
        (id % 7) as f32,
      ];
      let keep = id % 3 == 0;
      let tag = if keep { "a" } else { "b" };
      oracle_li.push((format!("doc:{id}"), Some(vec.clone()), keep));
      doc_li.push(
        Document::new(id, &format!("doc:{id}"))
          .tag("category", tag)
          .vector("vec", vec),
      );
    }
    let index = engine.index("idx").await.unwrap();
    let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .unwrap();
    for doc in &doc_li {
      index
        .add_document(&mut txn, doc, TimeoutBudget::empty())
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();

    let query = [12.5_f32, -4.0, 2.0];
    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&query));

    client.reset();
    let filtered = engine
      .ft_search(
        "idx",
        "@category:{a}=>[KNN 10 @vec $blob AS score]",
        &[],
        &param_bag,
      )
      .await
      .unwrap();
    let (hnsw_get, _, hnsw_scan, _) = client.snapshot();
    assert_eq!(hnsw_get, 0);
    assert_eq!(hnsw_scan, 0);
    assert_eq!(
      key_li(&filtered),
      oracle_key_li(&oracle_li, &query, VectorMetric::L2, 10)
    );

    let all_oracle: Vec<_> = oracle_li
      .into_iter()
      .map(|(k, v, _)| (k, v, true))
      .collect();
    client.reset();
    let unfiltered = engine
      .ft_search("idx", "*=>[KNN 10 @vec $blob AS score]", &[], &param_bag)
      .await
      .unwrap();
    let (hnsw_get, _, hnsw_scan, _) = client.snapshot();
    assert_eq!(hnsw_get, 0);
    assert_eq!(hnsw_scan, 0);
    assert_eq!(
      key_li(&unfiltered),
      oracle_key_li(&all_oracle, &query, VectorMetric::L2, 10)
    );
  });
}

#[test]
fn partial_missing_vector_fields_preserve_full_recall() {
  let fixture = Fixture::new();
  let (client, engine) = counting_engine(&fixture);
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_tag("category", ",", false).unwrap();
    schema
      .add_vector("vec", VectorAlgo::Hnsw, 2, VectorMetric::L2)
      .unwrap();
    engine.create_index(schema).await.unwrap();

    let mut doc_li = Vec::new();
    let mut oracle_li = Vec::new();
    // 100 docs with category "a" lack `@vec`; 20 docs with category "a" carry
    // `@vec` at x = 51..=70; 50 docs with category "b" carry `@vec` at x = 1..=50.
    for id in 1..=50_u64 {
      let vec = vec![id as f32, 0.0];
      oracle_li.push((format!("doc:{id}"), Some(vec.clone()), false));
      doc_li.push(
        Document::new(id, &format!("doc:{id}"))
          .tag("category", "b")
          .vector("vec", vec),
      );
    }
    for id in 51..=70_u64 {
      let vec = vec![id as f32, 0.0];
      oracle_li.push((format!("doc:{id}"), Some(vec.clone()), true));
      doc_li.push(
        Document::new(id, &format!("doc:{id}"))
          .tag("category", "a")
          .vector("vec", vec),
      );
    }
    for id in 71..=170_u64 {
      oracle_li.push((format!("doc:{id}"), None, true));
      doc_li.push(Document::new(id, &format!("doc:{id}")).tag("category", "a"));
    }
    insert_batch(&client, &engine, "idx", &doc_li).await;

    let query = [0.0_f32, 0.0];
    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&query));

    let reply = engine
      .ft_search(
        "idx",
        "@category:{a}=>[KNN 15 @vec $blob AS score]",
        &["LIMIT", "0", "20"],
        &param_bag,
      )
      .await
      .unwrap();
    assert_eq!(reply.total, 15);
    assert_eq!(
      key_li(&reply),
      oracle_key_li(&oracle_li, &query, VectorMetric::L2, 15)
    );

    // Filter matching a set where no document carries the vector field must
    // return zero hits without failing on missing vector rows.
    engine
      .add_document(
        "idx",
        Document::new(171, "doc:171").tag("category", "only_tag"),
      )
      .await
      .unwrap();
    let empty_vec_reply = engine
      .ft_search(
        "idx",
        "@category:{only_tag}=>[KNN 5 @vec $blob AS score]",
        &[],
        &param_bag,
      )
      .await
      .unwrap();
    assert_eq!(empty_vec_reply.total, 0);

    // Flat algorithm with partial missing vector fields must also skip docs
    // without vectors and return exact top-k.
    engine
      .ft_create(&[
        "flat_idx",
        "SCHEMA",
        "category",
        "TAG",
        "vec",
        "VECTOR",
        "FLAT",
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
    insert_batch(&client, &engine, "flat_idx", &doc_li).await;
    let flat_reply = engine
      .ft_search(
        "flat_idx",
        "@category:{a}=>[KNN 15 @vec $blob AS score]",
        &["LIMIT", "0", "20"],
        &param_bag,
      )
      .await
      .unwrap();
    assert_eq!(
      key_li(&flat_reply),
      oracle_key_li(&oracle_li, &query, VectorMetric::L2, 15)
    );
  });
}

#[test]
fn filtered_knn_widens_the_window_and_recovers_distant_matches() {
  let fixture = Fixture::new();
  let (client, engine) = counting_engine(&fixture);
  block_on(async {
    engine
      .ft_create(&[
        "idx",
        "SCHEMA",
        "bucket",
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
        "L2",
        "M",
        "8",
        "EF_CONSTRUCTION",
        "16",
        "EF_RUNTIME",
        "16",
      ])
      .await
      .unwrap();

    // Distances grow with ID. The first query needs a wider graph window;
    // the second has no eligible node in its entire 100-candidate window.
    let doc_li: Vec<_> = (1..=400)
      .map(|id| {
        let bucket = match id {
          1..=100 => "near",
          101..=300 => "mid",
          _ => "far",
        };
        Document::new(id, &format!("doc:{id}"))
          .tag("bucket", bucket)
          .vector("vec", vec![id as f32, 0.0])
      })
      .collect();
    insert_batch(&client, &engine, "idx", &doc_li).await;

    let mut param_bag = ParamBag::new();
    param_bag.insert_blob("blob", blob(&[0.0, 0.0]));
    for (filter, first) in [("mid|far", 101), ("far", 301)] {
      client.reset();
      let query = format!("@bucket:{{{filter}}}=>[KNN 5 @vec $blob AS score]");
      let reply = engine
        .ft_search("idx", &query, &[], &param_bag)
        .await
        .unwrap();
      let expected = (first..first + 5)
        .map(|id| format!("doc:{id}"))
        .collect::<Vec<_>>();
      assert_eq!(key_li(&reply), expected, "{filter}");
      let (get, _, scan, _) = client.snapshot();
      assert!(get + scan > 0, "{filter} bypassed the graph");
    }
  });
}
