//! JSON field extraction semantics of the search write hooks.

use anydb_valkey_search::ParamBag;

use crate::common::{Fixture, JSON_TITLE, begin, blob, block_on};

const VECTOR_INDEX: &[&str] = &[
  "vit",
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
];

#[test]
fn json_vector_dimension_mismatch_skips_only_the_vector_field() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.ft_create(VECTOR_INDEX).await.unwrap();
    engine.ft_create(JSON_TITLE).await.unwrap();
    let raw = br#"{"title":"dimension skip","vec":[1.0,2.0,3.0]}"#;
    let mut txn = begin(&fixture);
    engine.on_json_write(&mut txn, b"doc:1", raw).await.unwrap();
    txn.put(b"main:doc:1", b"json payload").unwrap();
    txn.commit().await.unwrap();
    let probe = begin(&fixture);
    assert_eq!(
      probe.get(b"main:doc:1").await.unwrap().as_deref(),
      Some(b"json payload".as_slice())
    );

    for name in ["vit", "jit"] {
      let index = engine.index(name).await.unwrap();
      engine.flush_index(&index).await.unwrap();
    }
    assert_eq!(
      engine
        .ft_search("vit", "dimension", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("jit", "dimension", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    let mut param = ParamBag::new();
    param.insert_blob("blob", blob(&[1.0, 2.0]));
    assert_eq!(
      engine
        .ft_search("vit", "*=>[KNN 1 @vec $blob AS score]", &[], &param)
        .await
        .unwrap()
        .total,
      0
    );
  });
}

#[test]
fn json_non_scalar_nodes_do_not_enter_text_or_tag_fields() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&[
        "jit", "ON", "JSON", "PREFIX", "1", "doc:", "SCHEMA", "$.title", "AS", "title", "TEXT",
        "$.tags", "AS", "tags", "TAG", "$.price", "AS", "price", "NUMERIC",
      ])
      .await
      .unwrap();
    let raw = br#"{
      "title": {"nested": "secret subtree", "deep": [{"leaf": "hidden"}]},
      "tags": ["keep", {"bloom": "hidden"}, ["nested-array"]],
      "price": 7
    }"#;
    let mut txn = begin(&fixture);
    engine.on_json_write(&mut txn, b"doc:1", raw).await.unwrap();
    txn.commit().await.unwrap();
    let index = engine.index("jit").await.unwrap();
    engine.flush_index(&index).await.unwrap();

    // Object and array subtrees are skipped instead of being serialized into
    // the text index.
    for term in ["secret", "hidden", "nested", "leaf"] {
      assert_eq!(
        engine
          .ft_search("jit", term, &[], &ParamBag::new())
          .await
          .unwrap()
          .total,
        0,
        "non-scalar token {term} must not be indexed"
      );
    }
    assert_eq!(
      engine
        .ft_search("jit", "@tags:{keep}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine.ft_tagval("jit", "tags").await.unwrap(),
      vec![Box::from("keep")]
    );
    assert_eq!(
      engine
        .ft_search("jit", "@price:[7 7]", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(engine.ft_info("jit").await.unwrap().doc_cnt, 1);
  });
}

#[test]
fn json_vector_update_with_wrong_dimension_removes_the_old_vector() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine.ft_create(VECTOR_INDEX).await.unwrap();
    let mut txn = begin(&fixture);
    engine
      .on_json_write(&mut txn, b"doc:1", br#"{"title":"first","vec":[1.0,0.0]}"#)
      .await
      .unwrap();
    txn.commit().await.unwrap();
    let index = engine.index("vit").await.unwrap();
    engine.flush_index(&index).await.unwrap();

    let mut param = ParamBag::new();
    param.insert_blob("blob", blob(&[1.0, 0.0]));
    assert_eq!(
      engine
        .ft_search("vit", "*=>[KNN 1 @vec $blob AS score]", &[], &param)
        .await
        .unwrap()
        .total,
      1
    );

    // The replacement vector has the wrong dimension, so only the vector field
    // is skipped while the old vector posting must still be removed.
    let mut txn = begin(&fixture);
    engine
      .on_json_write(
        &mut txn,
        b"doc:1",
        br#"{"title":"second","vec":[1.0,0.0,2.0]}"#,
      )
      .await
      .unwrap();
    txn.commit().await.unwrap();
    engine.flush_index(&index).await.unwrap();

    assert_eq!(
      engine
        .ft_search("vit", "*=>[KNN 1 @vec $blob AS score]", &[], &param)
        .await
        .unwrap()
        .total,
      0
    );
    assert_eq!(
      engine
        .ft_search("vit", "second", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("vit", "first", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      0
    );
    assert_eq!(engine.ft_info("vit").await.unwrap().doc_cnt, 1);
  });
}

#[test]
fn json_scalar_fields_remain_indexed() {
  let fixture = Fixture::new();
  let engine = fixture.engine();
  block_on(async {
    engine
      .ft_create(&[
        "jit", "ON", "JSON", "PREFIX", "1", "doc:", "SCHEMA", "$.title", "AS", "title", "TEXT",
        "$.tags", "AS", "tags", "TAG",
      ])
      .await
      .unwrap();
    let mut txn = begin(&fixture);
    engine
      .on_json_write(
        &mut txn,
        b"doc:1",
        br#"{"title":"scalar text","tags":"single tag"}"#,
      )
      .await
      .unwrap();
    txn.commit().await.unwrap();
    let index = engine.index("jit").await.unwrap();
    engine.flush_index(&index).await.unwrap();
    assert_eq!(
      engine
        .ft_search("jit", "scalar", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
    assert_eq!(
      engine
        .ft_search("jit", "@tags:{single tag}", &[], &ParamBag::new())
        .await
        .unwrap()
        .total,
      1
    );
  });
}
