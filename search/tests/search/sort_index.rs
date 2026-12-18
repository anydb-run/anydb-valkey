//! Sortable field column index, bounded top-k ordering and read amplification.

use anydb_base::TimeoutBudget;
use anydb_fts_core::TsConfig;
use anydb_kv::{TiKvTxn, TxnCfg};
use anydb_kv_mock::MockTiKvClient;
use anydb_valkey_search::{Document, IndexSchema, ParamBag, SearchEngine, SearchReply};

use crate::common::{CountingClient, Fixture, block_on, counting_engine, key_li};

type Engine = SearchEngine<MockTiKvClient>;

fn search(engine: &Engine, name: &str, raw: &str, opt_li: &[&str]) -> SearchReply {
  block_on(engine.ft_search(name, raw, opt_li, &ParamBag::new())).unwrap()
}

fn sort_schema(name: &str, sortable: bool) -> IndexSchema {
  let mut schema = IndexSchema::new(name, TsConfig::Simple).unwrap();
  schema.prefix_li.push(Box::from(b"doc:".as_slice()));
  schema.add_text("title", 1.0).unwrap();
  schema.add_numeric("price").unwrap();
  schema.add_numeric("bucket").unwrap();
  if sortable {
    for spec in &mut schema.field_li {
      if spec.name.as_ref() == "title" || spec.name.as_ref() == "price" {
        spec.sortable = true;
      }
    }
  }
  schema
}

#[test]
fn sorts_numeric_and_text_fields_with_nulls_last() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(sort_schema("idx", true)).await.unwrap();
    let doc_li = [
      Document::new(1, "doc:1")
        .number("price", 20.0)
        .text("title", "beta"),
      Document::new(2, "doc:2")
        .number("price", 10.0)
        .text("title", "alpha"),
      Document::new(3, "doc:3")
        .number("price", 30.0)
        .text("title", "gamma"),
      Document::new(4, "doc:4").text("title", "delta"),
      Document::new(5, "doc:5").number("price", 15.0),
    ];
    for doc in doc_li {
      engine.add_document("idx", doc).await.unwrap();
    }

    let asc = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "price", "ASC", "LIMIT", "0", "10"],
    );
    assert_eq!(asc.total, 5);
    assert_eq!(
      key_li(&asc),
      vec!["doc:2", "doc:5", "doc:1", "doc:3", "doc:4"]
    );

    let desc = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "price", "DESC", "LIMIT", "0", "10"],
    );
    assert_eq!(desc.total, 5);
    assert_eq!(
      key_li(&desc),
      vec!["doc:3", "doc:1", "doc:5", "doc:2", "doc:4"]
    );

    let text_asc = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "title", "ASC", "LIMIT", "0", "10"],
    );
    assert_eq!(text_asc.total, 5);
    assert_eq!(
      key_li(&text_asc),
      vec!["doc:2", "doc:1", "doc:4", "doc:3", "doc:5"]
    );

    let text_desc = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "title", "DESC", "LIMIT", "0", "10"],
    );
    assert_eq!(
      key_li(&text_desc),
      vec!["doc:3", "doc:4", "doc:1", "doc:2", "doc:5"]
    );

    let page = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "price", "ASC", "LIMIT", "1", "2"],
    );
    assert_eq!(page.total, 5);
    assert_eq!(key_li(&page), vec!["doc:5", "doc:1"]);

    let past_end = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "price", "ASC", "LIMIT", "9", "3"],
    );
    assert_eq!(past_end.total, 5);
    assert!(past_end.hit_li.is_empty());

    let empty_page = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "price", "ASC", "LIMIT", "0", "0"],
    );
    assert_eq!(empty_page.total, 5);
    assert!(empty_page.hit_li.is_empty());
  });
}

#[test]
fn sorts_text_prefix_values_in_byte_order() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.add_text("title", 1.0).unwrap();
    schema.field_li[0].sortable = true;
    engine.create_index(schema).await.unwrap();
    let title_li = ["b", "ab", "a", "a\0", ""];
    for (pos, title) in title_li.iter().enumerate() {
      let id = pos as u64 + 1;
      engine
        .add_document(
          "idx",
          Document::new(id, &format!("doc:{id}")).text("title", title),
        )
        .await
        .unwrap();
    }
    let asc = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "title", "ASC", "LIMIT", "0", "10"],
    );
    assert_eq!(
      key_li(&asc),
      vec!["doc:5", "doc:3", "doc:4", "doc:2", "doc:1"]
    );
    let desc = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "title", "DESC", "LIMIT", "0", "10"],
    );
    assert_eq!(
      key_li(&desc),
      vec!["doc:1", "doc:2", "doc:4", "doc:3", "doc:5"]
    );
  });
}

#[test]
fn sort_with_filter_and_scores_matches_document_baseline() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .create_index(sort_schema("idx_fast", true))
      .await
      .unwrap();
    engine
      .create_index(sort_schema("idx_ref", false))
      .await
      .unwrap();
    let doc_li = [
      Document::new(1, "doc:1")
        .text("title", "rust search")
        .number("price", 10.0)
        .number("bucket", 1.0),
      Document::new(2, "doc:2")
        .text("title", "rust")
        .number("price", 10.0)
        .number("bucket", 1.0),
      Document::new(3, "doc:3")
        .text("title", "rust search engine")
        .number("price", 10.0)
        .number("bucket", 1.0),
      Document::new(4, "doc:4")
        .text("title", "rust")
        .number("price", 5.0)
        .number("bucket", 2.0),
      Document::new(5, "doc:5")
        .text("title", "valkey")
        .number("price", 20.0)
        .number("bucket", 1.0),
      Document::new(6, "doc:6")
        .text("title", "other")
        .number("bucket", 1.0),
    ];
    for doc in &doc_li {
      engine.add_document("idx_fast", doc.clone()).await.unwrap();
      engine.add_document("idx_ref", doc.clone()).await.unwrap();
    }
    let case_li: Vec<(&str, Vec<&str>)> = vec![
      ("*", vec!["SORTBY", "price", "ASC", "LIMIT", "0", "10"]),
      ("*", vec!["SORTBY", "price", "DESC", "LIMIT", "0", "10"]),
      (
        "*",
        vec![
          "SORTBY", "price", "DESC", "FILTER", "bucket", "1", "1", "LIMIT", "1", "3",
        ],
      ),
      (
        "*",
        vec![
          "SORTBY", "price", "ASC", "FILTER", "price", "10", "20", "LIMIT", "0", "10",
        ],
      ),
      ("rust", vec!["SORTBY", "price", "ASC", "LIMIT", "0", "10"]),
      (
        "rust",
        vec![
          "SORTBY", "price", "DESC", "FILTER", "bucket", "1", "1", "LIMIT", "0", "10",
        ],
      ),
    ];
    for (raw, opt_li) in &case_li {
      let fast = search(&engine, "idx_fast", raw, opt_li);
      let reference = search(&engine, "idx_ref", raw, opt_li);
      assert_eq!(fast, reference, "query {raw} options {opt_li:?}");
    }
    let filtered = search(
      &engine,
      "idx_fast",
      "*",
      &[
        "SORTBY", "price", "DESC", "FILTER", "bucket", "1", "1", "LIMIT", "1", "3",
      ],
    );
    assert_eq!(filtered.total, 5);
    assert_eq!(key_li(&filtered), vec!["doc:1", "doc:2", "doc:3"]);
  });
}

#[test]
fn sort_index_syncs_on_update_delete_and_rebuild() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.create_index(sort_schema("idx", true)).await.unwrap();
    for doc in [
      Document::new(1, "doc:1")
        .number("price", 10.0)
        .text("title", "b"),
      Document::new(2, "doc:2")
        .number("price", 20.0)
        .text("title", "a"),
      Document::new(3, "doc:3")
        .number("price", 30.0)
        .text("title", "c"),
    ] {
      engine.add_document("idx", doc).await.unwrap();
    }
    assert_eq!(
      key_li(&search(
        &engine,
        "idx",
        "*",
        &["SORTBY", "price", "ASC", "LIMIT", "0", "10"],
      )),
      vec!["doc:1", "doc:2", "doc:3"]
    );

    // Replacing the same key updates both sortable columns in place.
    engine
      .add_document(
        "idx",
        Document::new(1, "doc:1")
          .number("price", 40.0)
          .text("title", "z"),
      )
      .await
      .unwrap();
    assert_eq!(
      key_li(&search(
        &engine,
        "idx",
        "*",
        &["SORTBY", "price", "ASC", "LIMIT", "0", "10"],
      )),
      vec!["doc:2", "doc:3", "doc:1"]
    );
    assert_eq!(
      key_li(&search(
        &engine,
        "idx",
        "*",
        &["SORTBY", "title", "ASC", "LIMIT", "0", "10"],
      )),
      vec!["doc:2", "doc:3", "doc:1"]
    );

    // Removing one sortable field moves the document to the null tail.
    engine
      .add_document("idx", Document::new(2, "doc:2").text("title", "a"))
      .await
      .unwrap();
    engine
      .add_document("idx", Document::new(3, "doc:3").number("price", 30.0))
      .await
      .unwrap();
    let price_after = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "price", "ASC", "LIMIT", "0", "10"],
    );
    assert_eq!(price_after.total, 3);
    assert_eq!(key_li(&price_after), vec!["doc:3", "doc:1", "doc:2"]);
    let title_after = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "title", "ASC", "LIMIT", "0", "10"],
    );
    assert_eq!(key_li(&title_after), vec!["doc:2", "doc:1", "doc:3"]);

    assert!(engine.remove_document("idx", 1).await.unwrap());
    let price_deleted = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "price", "ASC", "LIMIT", "0", "10"],
    );
    assert_eq!(price_deleted.total, 2);
    assert_eq!(key_li(&price_deleted), vec!["doc:3", "doc:2"]);
    let title_deleted = search(
      &engine,
      "idx",
      "*",
      &["SORTBY", "title", "DESC", "LIMIT", "0", "10"],
    );
    assert_eq!(key_li(&title_deleted), vec!["doc:2", "doc:3"]);

    engine
      .create_index(sort_schema("rebuilt", true))
      .await
      .unwrap();
    engine
      .add_document("rebuilt", Document::new(2, "doc:2").text("title", "a"))
      .await
      .unwrap();
    engine
      .add_document("rebuilt", Document::new(3, "doc:3").number("price", 30.0))
      .await
      .unwrap();
    for opt_li in [
      vec!["SORTBY", "price", "ASC", "LIMIT", "0", "10"],
      vec!["SORTBY", "price", "DESC", "LIMIT", "0", "10"],
      vec!["SORTBY", "title", "ASC", "LIMIT", "0", "10"],
      vec!["SORTBY", "title", "DESC", "LIMIT", "0", "10"],
    ] {
      let updated = search(&engine, "idx", "*", &opt_li);
      let rebuilt = search(&engine, "rebuilt", "*", &opt_li);
      assert_eq!(updated, rebuilt, "options {opt_li:?}");
    }
  });
}

async fn insert_100k(client: &CountingClient, engine: &SearchEngine<CountingClient>, doc_cnt: u64) {
  let index = engine.index("idx").await.unwrap();
  for chunk_start in (0..doc_cnt).step_by(1_000) {
    let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::optimistic(), TimeoutBudget::empty())
      .await
      .unwrap();
    let chunk_end = (chunk_start + 1_000).min(doc_cnt);
    for id in chunk_start + 1..=chunk_end {
      let price = ((id * 7_919) % doc_cnt) as f64;
      let doc = Document::new(id, &format!("doc:{id}")).number("price", price);
      index
        .add_document(&mut txn, &doc, TimeoutBudget::empty())
        .await
        .unwrap();
    }
    txn.commit().await.unwrap();
    client.reset();
  }
}

#[test]
fn sort_limit_reads_only_final_page_documents() {
  const DOC_CNT: u64 = 100_000;
  let fixture = Fixture::new();
  let (client, engine) = counting_engine(&fixture);
  block_on(async {
    let mut schema = IndexSchema::new("idx", TsConfig::Simple).unwrap();
    schema.prefix_li.push(Box::from(b"doc:".as_slice()));
    schema.add_numeric("price").unwrap();
    schema.field_li[0].sortable = true;
    engine.create_index(schema).await.unwrap();
    insert_100k(&client, &engine, DOC_CNT).await;

    let mut expected: Vec<(u64, u64)> = (1..=DOC_CNT)
      .map(|id| ((id * 7_919) % DOC_CNT, id))
      .collect();
    expected.sort_by_key(|(price, _)| *price);
    let doc_prefix = {
      let index = engine.index("idx").await.unwrap();
      index.key().doc_prefix(index.index_id())
    };

    let asc_key_li: Vec<String> = expected
      .iter()
      .take(10)
      .map(|(_, id)| format!("doc:{id}"))
      .collect();
    client.reset();
    let asc = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "price", "ASC", "LIMIT", "0", "10"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(asc.total, DOC_CNT as usize);
    assert_eq!(key_li(&asc), asc_key_li);
    let asc_read = client.get_key_cnt_with_prefix(&doc_prefix);
    assert_eq!(asc_read, 10);
    assert!(asc_read <= 10);

    let desc_key_li: Vec<String> = expected
      .iter()
      .rev()
      .take(10)
      .map(|(_, id)| format!("doc:{id}"))
      .collect();
    client.reset();
    let desc = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "price", "DESC", "LIMIT", "0", "10"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(desc.total, DOC_CNT as usize);
    assert_eq!(key_li(&desc), desc_key_li);
    assert_eq!(client.get_key_cnt_with_prefix(&doc_prefix), 10);

    let offset_key_li: Vec<String> = expected
      .iter()
      .skip(50)
      .take(5)
      .map(|(_, id)| format!("doc:{id}"))
      .collect();
    client.reset();
    let offset = engine
      .ft_search(
        "idx",
        "*",
        &["SORTBY", "price", "ASC", "LIMIT", "50", "5"],
        &ParamBag::new(),
      )
      .await
      .unwrap();
    assert_eq!(offset.total, DOC_CNT as usize);
    assert_eq!(key_li(&offset), offset_key_li);
    let offset_read = client.get_key_cnt_with_prefix(&doc_prefix);
    assert_eq!(offset_read, 5);
    assert!(offset_read <= 55);
  });
}
