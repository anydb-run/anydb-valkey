use anydb_valkey_json::{Error, GetCfg, JsonEngine, SetCfg};

use crate::support::{MemStore, block_on};

fn engine() -> JsonEngine<MemStore> {
  JsonEngine::new(MemStore::new())
}

fn seed(engine: &JsonEngine<MemStore>, key: &[u8], text: &str) {
  block_on(engine.set(key, "$", text.as_bytes(), SetCfg::default())).expect("seed succeeds");
}

fn text(engine: &JsonEngine<MemStore>, key: &[u8], path: &str) -> Option<String> {
  block_on(engine.get(key, &[path], &GetCfg::default())).expect("get succeeds")
}

#[test]
fn append_insert_and_len() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":[1]}"#);
  assert_eq!(
    block_on(engine.arr_append(b"k", "$.a", &["2", "3"])).unwrap(),
    3
  );
  assert_eq!(
    block_on(engine.arr_insert(b"k", "$.a", 1, &["9"])).unwrap(),
    4
  );
  assert_eq!(text(&engine, b"k", "$.a").as_deref(), Some("[1,9,2,3]"));
  assert_eq!(
    block_on(engine.arr_len(b"k", &["$.a"])).unwrap(),
    vec![Some(4)]
  );
  let err = block_on(engine.arr_len(b"k", &["$.missing"])).unwrap();
  assert_eq!(err, vec![None]);
  seed(&engine, b"o", r#"{"a":1}"#);
  let err = block_on(engine.arr_len(b"o", &["$.a"])).unwrap_err();
  assert!(matches!(err, Error::NotArray));
}

#[test]
fn insert_rejects_out_of_range_index() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":[1,2]}"#);
  let err = block_on(engine.arr_insert(b"k", "$.a", 4, &["3"])).unwrap_err();
  assert!(matches!(err, Error::IndexRange));
  assert_eq!(
    block_on(engine.arr_insert(b"k", "$.a", -1, &["0"])).unwrap(),
    3
  );
  assert_eq!(text(&engine, b"k", "$.a").as_deref(), Some("[1,0,2]"));
}

#[test]
fn pop_returns_removed_value() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":[1,2,3]}"#);
  assert_eq!(
    block_on(engine.arr_pop(b"k", "$.a", None)).unwrap(),
    Some("3".to_owned())
  );
  assert_eq!(
    block_on(engine.arr_pop(b"k", "$.a", Some(0))).unwrap(),
    Some("1".to_owned())
  );
  assert_eq!(text(&engine, b"k", "$.a").as_deref(), Some("[2]"));
  seed(&engine, b"empty", r#"{"a":[]}"#);
  assert_eq!(
    block_on(engine.arr_pop(b"empty", "$.a", None)).unwrap(),
    None
  );
}

#[test]
fn trim_keeps_inclusive_range() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":[0,1,2,3,4]}"#);
  assert_eq!(block_on(engine.arr_trim(b"k", "$.a", 1, 3)).unwrap(), 3);
  assert_eq!(text(&engine, b"k", "$.a").as_deref(), Some("[1,2,3]"));
  assert_eq!(block_on(engine.arr_trim(b"k", "$.a", -2, -1)).unwrap(), 2);
  assert_eq!(text(&engine, b"k", "$.a").as_deref(), Some("[2,3]"));
  assert_eq!(block_on(engine.arr_trim(b"k", "$.a", 5, 6)).unwrap(), 0);
  assert_eq!(text(&engine, b"k", "$.a").as_deref(), Some("[]"));
}

#[test]
fn index_finds_first_structural_match() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":[1,2,1.0,{"x":1}]}"#);
  assert_eq!(
    block_on(engine.arr_index(b"k", "$.a", "1.0", None, None)).unwrap(),
    0
  );
  assert_eq!(
    block_on(engine.arr_index(b"k", "$.a", r#"{"x":1}"#, None, None)).unwrap(),
    3
  );
  assert_eq!(
    block_on(engine.arr_index(b"k", "$.a", "9", None, None)).unwrap(),
    -1
  );
  assert_eq!(
    block_on(engine.arr_index(b"k", "$.a", "1", Some(1), None)).unwrap(),
    2
  );
}

#[test]
fn array_commands_reject_non_array_paths() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":1}"#);
  assert!(matches!(
    block_on(engine.arr_append(b"k", "$.a", &["2"])).unwrap_err(),
    Error::NotArray
  ));
  assert!(matches!(
    block_on(engine.arr_trim(b"k", "$.a", 0, 1)).unwrap_err(),
    Error::NotArray
  ));
  assert!(matches!(
    block_on(engine.arr_index(b"k", "$.a", "1", None, None)).unwrap_err(),
    Error::NotArray
  ));
}

#[test]
fn pop_and_index_propagate_multi_match() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":[1,2]}"#);
  assert!(matches!(
    block_on(engine.arr_pop(b"k", "$.a[*]", None)).unwrap_err(),
    Error::PathMulti
  ));
  assert!(matches!(
    block_on(engine.arr_index(b"k", "$.a[*]", "1", None, None)).unwrap_err(),
    Error::PathMulti
  ));
}

#[test]
fn arr_index_stop_is_exclusive_and_zero_means_tail() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":[5,1]}"#);
  assert_eq!(
    block_on(engine.arr_index(b"k", "$.a", "1", None, Some(1))).unwrap(),
    -1
  );
  assert_eq!(
    block_on(engine.arr_index(b"k", "$.a", "1", None, Some(2))).unwrap(),
    1
  );
  assert_eq!(
    block_on(engine.arr_index(b"k", "$.a", "1", None, Some(0))).unwrap(),
    1
  );
}

#[test]
fn arr_pop_clamps_out_of_range_indices() {
  let engine = engine();
  seed(&engine, b"k", r#"{"a":[1,2,3]}"#);
  assert_eq!(
    block_on(engine.arr_pop(b"k", "$.a", Some(10))).unwrap(),
    Some("3".to_owned())
  );
  assert_eq!(
    block_on(engine.arr_pop(b"k", "$.a", Some(-10))).unwrap(),
    Some("1".to_owned())
  );
  assert_eq!(text(&engine, b"k", "$.a").as_deref(), Some("[2]"));
}
