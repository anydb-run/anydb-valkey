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
fn increment_keeps_integer_precision() {
  let engine = engine();
  seed(&engine, b"k", r#"{"n":9223372036854775806}"#);
  assert_eq!(
    block_on(engine.num_incrby(b"k", "$.n", "1")).unwrap(),
    "9223372036854775807"
  );
  assert_eq!(
    text(&engine, b"k", "$.n").as_deref(),
    Some("9223372036854775807")
  );
  assert_eq!(
    block_on(engine.type_li(b"k", &["$.n"])).unwrap(),
    vec![Some("integer".to_owned())]
  );
}

#[test]
fn unrelated_edits_preserve_decimal_text() {
  let engine = engine();
  let number = "123456789012345678901234567890.5";
  seed(&engine, b"k", &format!(r#"{{"t":true,"n":{number}}}"#));
  assert_eq!(block_on(engine.toggle(b"k", "$.t")).unwrap(), Some(false));
  assert_eq!(text(&engine, b"k", "$.n").as_deref(), Some(number));
}

#[test]
fn boundary_number_text_survives_unrelated_edit() {
  let engine = engine();
  let case_li = [
    ("-0.0", "number"),
    ("18446744073709551615", "number"),
    ("-9223372036854775808", "integer"),
    ("1e400", "number"),
  ];
  for (idx, (number, kind)) in case_li.iter().enumerate() {
    let key = format!("k{idx}");
    seed(
      &engine,
      key.as_bytes(),
      &format!(r#"{{"t":true,"n":{number}}}"#),
    );
    assert_eq!(
      block_on(engine.toggle(key.as_bytes(), "$.t")).unwrap(),
      Some(false)
    );
    assert_eq!(
      text(&engine, key.as_bytes(), "$.n").as_deref(),
      Some(*number)
    );
    assert_eq!(
      block_on(engine.type_li(key.as_bytes(), &["$.n"])).unwrap(),
      vec![Some((*kind).to_owned())]
    );
  }
}

#[test]
fn integer_overflow_is_rejected() {
  let engine = engine();
  seed(&engine, b"k", r#"{"n":9223372036854775807}"#);
  assert!(matches!(
    block_on(engine.num_incrby(b"k", "$.n", "1")).unwrap_err(),
    Error::Overflow
  ));
  assert!(matches!(
    block_on(engine.num_multby(b"k", "$.n", "2")).unwrap_err(),
    Error::Overflow
  ));
}

#[test]
fn float_arithmetic_and_finite_guard() {
  let engine = engine();
  seed(&engine, b"k", r#"{"n":1.5}"#);
  assert_eq!(
    block_on(engine.num_incrby(b"k", "$.n", "1")).unwrap(),
    "2.5"
  );
  assert_eq!(block_on(engine.num_multby(b"k", "$.n", "2")).unwrap(), "5");
  seed(&engine, b"big", r#"{"n":1e308}"#);
  assert!(matches!(
    block_on(engine.num_multby(b"big", "$.n", "1e308")).unwrap_err(),
    Error::Overflow
  ));
}

#[test]
fn non_finite_and_non_numeric_operands_are_rejected() {
  let engine = engine();
  seed(&engine, b"k", r#"{"n":1}"#);
  assert!(matches!(
    block_on(engine.num_incrby(b"k", "$.n", "NaN")).unwrap_err(),
    Error::NotNumber
  ));
  assert!(matches!(
    block_on(engine.num_incrby(b"k", "$.n", "inf")).unwrap_err(),
    Error::Overflow
  ));
  seed(&engine, b"s", r#"{"n":"x"}"#);
  assert!(matches!(
    block_on(engine.num_incrby(b"s", "$.n", "1")).unwrap_err(),
    Error::NotNumber
  ));
}

#[test]
fn string_and_object_commands_check_types() {
  let engine = engine();
  seed(&engine, b"k", r#"{"n":1,"s":"ab","o":{"a":1}}"#);
  assert!(matches!(
    block_on(engine.str_len(b"k", &["$.n"])).unwrap_err(),
    Error::NotString
  ));
  assert!(matches!(
    block_on(engine.obj_len(b"k", &["$.s"])).unwrap_err(),
    Error::NotObject
  ));
  assert_eq!(
    block_on(engine.obj_keys(b"k", &["$.missing"])).unwrap(),
    vec![None]
  );
  assert_eq!(
    block_on(engine.str_len(b"k", &["$.s", "$.missing"])).unwrap(),
    vec![Some(2), None]
  );
}

#[test]
fn clear_counts_only_changed_values() {
  let engine = engine();
  seed(
    &engine,
    b"k",
    r#"{"n":7,"s":"x","o":{"a":1},"b":true,"e":{}}"#,
  );
  assert_eq!(block_on(engine.clear(b"k", "$.*")).unwrap(), 3);
  assert_eq!(
    text(&engine, b"k", "$").as_deref(),
    Some(r#"{"b":true,"e":{},"n":0,"o":{},"s":""}"#)
  );
}

#[test]
fn string_and_bool_commands_reject_multi_match() {
  let engine = engine();
  seed(&engine, b"k", r#"{"s":["a","b"],"t":[true,false]}"#);
  assert!(matches!(
    block_on(engine.str_append(b"k", "$.s[*]", "x")).unwrap_err(),
    Error::PathMulti
  ));
  assert!(matches!(
    block_on(engine.toggle(b"k", "$.t[*]")).unwrap_err(),
    Error::PathMulti
  ));
}
