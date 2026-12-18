use anydb_valkey_json::{Error, GetCfg, JsonEngine, JsonResp, MSetItem, SetCfg};

use crate::support::{MemStore, block_on};

fn engine() -> JsonEngine<MemStore> {
  JsonEngine::new(MemStore::new())
}

fn set(engine: &JsonEngine<MemStore>, key: &[u8], path: &str, value: &str) -> bool {
  block_on(engine.set(key, path, value.as_bytes(), SetCfg::default())).expect("set succeeds")
}

fn text(engine: &JsonEngine<MemStore>, key: &[u8], path: &str) -> Option<String> {
  block_on(engine.get(key, &[path], &GetCfg::default())).expect("get succeeds")
}

#[test]
fn binary_safe_keys_round_trip() {
  let engine = engine();
  let key: &[u8] = b"bin\x00\xffkey";
  assert!(set(&engine, key, "$", r#"{"a":1}"#));
  assert_eq!(text(&engine, key, "$").as_deref(), Some(r#"{"a":1}"#));
  assert_eq!(block_on(engine.del(key, &[])).unwrap(), 1);
  assert_eq!(text(&engine, key, "$"), None);
}

#[test]
fn omitted_and_root_paths_read_root() {
  let engine = engine();
  assert!(set(&engine, b"k", "$", "1"));
  assert_eq!(
    block_on(engine.get(b"k", &[], &GetCfg::default())).unwrap(),
    Some("1".to_owned())
  );
  assert_eq!(text(&engine, b"k", "$").as_deref(), Some("1"));
  let err = block_on(engine.set(b"k", ".", b"1", SetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::Path(_)));
  let err = block_on(engine.get(b"k", &["."], &GetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::Path(_)));
}

#[test]
fn set_honors_nx_and_xx_guards() {
  let engine = engine();
  let mut cfg = SetCfg {
    nx: true,
    ..SetCfg::default()
  };
  assert!(block_on(engine.set(b"k", "$", b"1", cfg)).unwrap());
  assert!(!block_on(engine.set(b"k", "$", b"2", cfg)).unwrap());
  cfg = SetCfg {
    xx: true,
    ..SetCfg::default()
  };
  assert!(block_on(engine.set(b"k", "$", b"2", cfg)).unwrap());
  assert!(!block_on(engine.set(b"missing", "$", b"2", cfg)).unwrap());
  set(&engine, b"k", "$", r#"{"a":1}"#);
  cfg = SetCfg {
    nx: true,
    ..SetCfg::default()
  };
  assert!(!block_on(engine.set(b"k", "$.a", b"3", cfg)).unwrap());
  assert!(block_on(engine.set(b"k", "$.b", b"3", cfg)).unwrap());
  assert_eq!(
    text(&engine, b"k", "$").as_deref(),
    Some(r#"{"a":1,"b":3}"#)
  );
}

#[test]
fn missing_parents_are_not_created() {
  let engine = engine();
  set(&engine, b"k", "$", "{}");
  let err = block_on(engine.set(b"k", "$.nested.x", b"1", SetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::PathNotFound));
  let err = block_on(engine.set(b"absent", "$.a", b"1", SetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::RootCreation));
}

#[test]
fn get_supports_multiple_paths_and_formatting() {
  let engine = engine();
  set(&engine, b"k", "$", r#"{"a":1,"b":2}"#);
  let multi = block_on(engine.get(b"k", &["$.a", "$.missing", "$.b"], &GetCfg::default()))
    .unwrap()
    .unwrap();
  assert_eq!(multi, r#"{"$.a":1,"$.b":2}"#);
  let cfg = GetCfg {
    indent: Some("  ".to_owned()),
    space: Some(" ".to_owned()),
    ..GetCfg::default()
  };
  let pretty = block_on(engine.get(b"k", &["$"], &cfg)).unwrap().unwrap();
  assert_eq!(pretty, "{\n  \"a\": 1,\n  \"b\": 2\n}");
  let cfg = GetCfg {
    noescape: true,
    ..GetCfg::default()
  };
  set(&engine, b"s", "$", r#"{"v":"a\"b"}"#);
  let raw = block_on(engine.get(b"s", &["$.v"], &cfg)).unwrap().unwrap();
  assert_eq!(raw, r#""a"b""#);
}

#[test]
fn mget_reads_several_documents() {
  let engine = engine();
  set(&engine, b"a", "$", r#"{"v":1}"#);
  set(&engine, b"b", "$", r#"{"v":2}"#);
  let out = block_on(engine.mget(&[b"a".to_vec(), b"c".to_vec(), b"b".to_vec()], "$.v")).unwrap();
  assert_eq!(out, vec![Some("1".to_owned()), None, Some("2".to_owned())]);
}

#[test]
fn mset_merges_duplicate_keys_in_argument_order() {
  let engine = engine();
  block_on(engine.mset(&[
    MSetItem {
      key: b"k".to_vec(),
      path: "$".to_owned(),
      value: br#"{"a":1}"#.to_vec(),
    },
    MSetItem {
      key: b"k".to_vec(),
      path: "$.b".to_owned(),
      value: b"2".to_vec(),
    },
    MSetItem {
      key: b"k".to_vec(),
      path: "$.a".to_owned(),
      value: b"9".to_vec(),
    },
  ]))
  .unwrap();
  assert_eq!(
    text(&engine, b"k", "$").as_deref(),
    Some(r#"{"a":9,"b":2}"#)
  );
}

#[test]
fn merge_applies_rfc7396() {
  let engine = engine();
  set(&engine, b"k", "$", r#"{"a":{"b":1,"c":2},"d":3}"#);
  block_on(engine.merge(b"k", "$.a", br#"{"b":null,"e":4}"#)).unwrap();
  assert_eq!(
    text(&engine, b"k", "$").as_deref(),
    Some(r#"{"a":{"c":2,"e":4},"d":3}"#)
  );
  block_on(engine.merge(b"k", "$", br#"{"d":null,"f":5}"#)).unwrap();
  assert_eq!(
    text(&engine, b"k", "$").as_deref(),
    Some(r#"{"a":{"c":2,"e":4},"f":5}"#)
  );
}

#[test]
fn del_removes_selected_locations_and_root() {
  let engine = engine();
  set(&engine, b"k", "$", r#"{"a":1,"b":2,"c":[10,20,30]}"#);
  assert_eq!(block_on(engine.del(b"k", &["$.b"])).unwrap(), 1);
  assert_eq!(block_on(engine.forget(b"k", &["$.missing"])).unwrap(), 0);
  assert_eq!(
    block_on(engine.del(b"k", &["$.c[0]", "$.c[2]"])).unwrap(),
    2
  );
  assert_eq!(
    text(&engine, b"k", "$").as_deref(),
    Some(r#"{"a":1,"c":[20]}"#)
  );
  assert_eq!(block_on(engine.del(b"k", &[])).unwrap(), 1);
  assert_eq!(text(&engine, b"k", "$"), None);
}

#[test]
fn del_missing_path_keeps_the_document() {
  let engine = engine();
  set(&engine, b"k", "$", r#"{"a":1}"#);
  assert_eq!(block_on(engine.del(b"k", &["$.missing"])).unwrap(), 0);
  assert_eq!(text(&engine, b"k", "$").as_deref(), Some(r#"{"a":1}"#));
}

#[test]
fn type_distinguishes_integers_from_numbers() {
  let engine = engine();
  set(
    &engine,
    b"k",
    "$",
    r#"{"i":1,"f":1.5,"s":"x","b":true,"n":null,"o":{},"a":[]}"#,
  );
  let out = block_on(engine.type_li(
    b"k",
    &["$.i", "$.f", "$.s", "$.b", "$.n", "$.o", "$.a", "$.missing"],
  ))
  .unwrap();
  assert_eq!(
    out,
    vec![
      Some("integer".to_owned()),
      Some("number".to_owned()),
      Some("string".to_owned()),
      Some("boolean".to_owned()),
      Some("null".to_owned()),
      Some("object".to_owned()),
      Some("array".to_owned()),
      None,
    ]
  );
}

#[test]
fn object_string_boolean_and_clear_commands() {
  let engine = engine();
  set(
    &engine,
    b"k",
    "$",
    r#"{"o":{"b":2,"a":1},"s":"ab","t":true,"arr":[1,2]}"#,
  );
  assert_eq!(
    block_on(engine.obj_keys(b"k", &["$.o"])).unwrap(),
    vec![Some(vec!["a".to_owned(), "b".to_owned()])]
  );
  assert_eq!(
    block_on(engine.obj_len(b"k", &["$.o"])).unwrap(),
    vec![Some(2)]
  );
  assert_eq!(
    block_on(engine.str_len(b"k", &["$.s"])).unwrap(),
    vec![Some(2)]
  );
  assert_eq!(
    block_on(engine.str_append(b"k", "$.s", "c")).unwrap(),
    Some(3)
  );
  assert_eq!(text(&engine, b"k", "$.s").as_deref(), Some(r#""abc""#));
  assert_eq!(block_on(engine.toggle(b"k", "$.t")).unwrap(), Some(false));
  assert_eq!(block_on(engine.clear(b"k", "$.o")).unwrap(), 1);
  assert_eq!(block_on(engine.clear(b"k", "$.arr")).unwrap(), 1);
  assert_eq!(
    text(&engine, b"k", "$").as_deref(),
    Some(r#"{"o":{},"s":"abc","t":false,"arr":[]}"#)
  );
}

#[test]
fn debug_and_resp_projections() {
  let engine = engine();
  let raw = r#"{"a":[1,{"b":2}]}"#;
  set(&engine, b"k", "$", raw);
  let stored = anydb_valkey_json::parse_document(raw).unwrap();
  let memory = block_on(engine.debug_memory(b"k", "$")).unwrap();
  assert_eq!(memory, Some(stored.as_bytes().len()));
  let path = anydb_valkey_json::parse_path("$.a").unwrap();
  let value = anydb_valkey_json::extract_path_refs(stored.as_ref(), &path)[0];
  let mut bin = Vec::new();
  value.write_root_bin(&mut bin);
  assert_eq!(
    block_on(engine.debug_memory(b"k", "$.a")).unwrap(),
    Some(bin.len())
  );
  assert_eq!(block_on(engine.debug_depth(b"k", "$")).unwrap(), Some(3));
  assert_eq!(block_on(engine.debug_fields(b"k", "$")).unwrap(), Some(4));
  let resp = block_on(engine.resp_li(b"k", &["$.a"]))
    .unwrap()
    .pop()
    .flatten();
  let Some(JsonResp::Array(item_li)) = resp else {
    panic!("array expected");
  };
  assert_eq!(item_li.first(), Some(&JsonResp::Number("1".to_owned())));
}

#[test]
fn debug_memory_matches_binary_length() {
  let engine = engine();
  let raw = r#"{"s":"héllo","i":-7,"n":1.25,"b":false,"z":null,"a":[1,"x",[true],{}],"o":{"k":[1,2],"e":[]}}"#;
  set(&engine, b"k", "$", raw);
  let stored = anydb_valkey_json::parse_document(raw).unwrap();
  for path in [
    "$",
    "$.s",
    "$.i",
    "$.n",
    "$.b",
    "$.z",
    "$.a",
    "$.a[2]",
    "$.a[3]",
    "$.o",
    "$.o.e",
    "$.missing",
  ] {
    let parsed = anydb_valkey_json::parse_path(path).unwrap();
    let val_li = anydb_valkey_json::extract_path_refs(stored.as_ref(), &parsed);
    let expected = val_li.first().map(|val| {
      let mut bin = Vec::new();
      val.write_root_bin(&mut bin);
      bin.len()
    });
    assert_eq!(
      block_on(engine.debug_memory(b"k", path)).unwrap(),
      expected,
      "path {path}"
    );
  }
}

#[test]
fn get_and_mget_return_arrays_for_multi_matches() {
  let engine = engine();
  set(
    &engine,
    b"k",
    "$",
    r#"{"a":{"a":1},"arr":[{"x":1},{"x":2},{"x":3}]}"#,
  );
  assert_eq!(
    text(&engine, b"k", "$..a").as_deref(),
    Some(r#"[{"a":1},1]"#)
  );
  assert_eq!(
    text(&engine, b"k", "$.arr[*]").as_deref(),
    Some(r#"[{"x":1},{"x":2},{"x":3}]"#)
  );
  assert_eq!(
    text(&engine, b"k", "$.arr[?(@.x > 1)]").as_deref(),
    Some(r#"[{"x":2},{"x":3}]"#)
  );
  set(&engine, b"m", "$", r#"{"arr":[1,2]}"#);
  let out = block_on(engine.mget(&[b"m".to_vec()], "$.arr[*]")).unwrap();
  assert_eq!(out, vec![Some("[1,2]".to_owned())]);
}

#[test]
fn merge_null_patch_deletes_and_strips_root_nulls() {
  let engine = engine();
  set(&engine, b"k", "$", r#"{"a":{"b":1},"c":2}"#);
  block_on(engine.merge(b"k", "$.a", b"null")).unwrap();
  assert_eq!(text(&engine, b"k", "$").as_deref(), Some(r#"{"c":2}"#));
  block_on(engine.merge(b"new", "$", br#"{"x":null,"y":1}"#)).unwrap();
  assert_eq!(text(&engine, b"new", "$").as_deref(), Some(r#"{"y":1}"#));
}

#[test]
fn del_orders_mixed_key_and_index_locations() {
  let engine = engine();
  set(&engine, b"k", "$", r#"{"a":[1,2,3],"b":1,"c":[4,5]}"#);
  assert_eq!(
    block_on(engine.del(b"k", &["$.a[0]", "$.b", "$.c[1]"])).unwrap(),
    3
  );
  assert_eq!(
    text(&engine, b"k", "$").as_deref(),
    Some(r#"{"a":[2,3],"c":[4]}"#)
  );
}

#[test]
fn descendant_set_applies_matches_bottom_up() {
  let engine = engine();
  set(&engine, b"k", "$", r#"{"a":{"a":2}}"#);
  assert!(set(&engine, b"k", "$..a", "1"));
  assert_eq!(text(&engine, b"k", "$").as_deref(), Some(r#"{"a":1}"#));
}

#[test]
fn malformed_documents_and_paths_fail() {
  let engine = engine();
  let err = block_on(engine.set(b"k", "$", b"{", SetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::Text(_)));
  for path in ["", ".", ".a"] {
    let err = block_on(engine.get(b"k", &[path], &GetCfg::default())).unwrap_err();
    assert!(
      matches!(err, Error::Path(_)),
      "path must be rejected: {path:?}"
    );
  }
}

#[test]
fn get_narrows_top_level_member_reads_to_the_path() {
  use core::{cell::RefCell, result::Result as CoreResult};
  use std::rc::Rc;

  use anydb_base::{Datum, JsonbDoc, jsonb_build_object};
  use anydb_valkey_store::{Error as StoreError, JsonBlobStore, JsonEdit, Result as StoreResult};

  use crate::support::{MemStore, block_on};

  #[derive(Default)]
  struct Metrics {
    call_li: RefCell<Vec<Option<Vec<String>>>>,
    loaded_byte: RefCell<usize>,
  }

  struct RecordingStore {
    inner: MemStore,
    metrics: Rc<Metrics>,
  }

  impl JsonBlobStore for RecordingStore {
    async fn json_edit<T, E, F>(&self, key: &[u8], edit: F) -> CoreResult<JsonEdit<T>, E>
    where
      F: FnOnce(Option<&JsonbDoc>) -> CoreResult<JsonEdit<T>, E>,
      E: From<StoreError>,
    {
      JsonBlobStore::json_edit(&self.inner, key, edit).await
    }

    async fn json_edit_many<T, E, F>(&self, key_li: &[Vec<u8>], edit: F) -> CoreResult<T, E>
    where
      F: FnOnce(&[Option<JsonbDoc>]) -> CoreResult<(Vec<Option<JsonbDoc>>, T), E>,
      E: From<StoreError>,
    {
      JsonBlobStore::json_edit_many(&self.inner, key_li, edit).await
    }

    async fn json_load(&self, key: &[u8]) -> StoreResult<Option<JsonbDoc>> {
      self.metrics.call_li.borrow_mut().push(None);
      let doc = JsonBlobStore::json_load(&self.inner, key).await?;
      if let Some(doc) = &doc {
        *self.metrics.loaded_byte.borrow_mut() += doc.as_bytes().len();
      }
      Ok(doc)
    }

    async fn json_load_many(&self, key_li: &[Vec<u8>]) -> StoreResult<Vec<Option<JsonbDoc>>> {
      self.metrics.call_li.borrow_mut().push(None);
      JsonBlobStore::json_load_many(&self.inner, key_li).await
    }

    async fn json_load_top_li(
      &self,
      key: &[u8],
      top_key_li: &[&str],
    ) -> StoreResult<Option<JsonbDoc>> {
      self.metrics.call_li.borrow_mut().push(Some(
        top_key_li.iter().map(|name| (*name).to_owned()).collect(),
      ));
      let Some(doc) = JsonBlobStore::json_load(&self.inner, key).await? else {
        return Ok(None);
      };
      let mut member_li = Vec::new();
      for name in top_key_li {
        if let Some(value) = doc.as_ref().get_key(name) {
          member_li.push(((*name).to_owned(), value.to_doc()));
        }
      }
      let pair_li: Vec<(&str, Datum<'_>)> = member_li
        .iter()
        .map(|(name, value)| (name.as_str(), Datum::Jsonb(value.as_ref())))
        .collect();
      let out = jsonb_build_object(&pair_li)?;
      *self.metrics.loaded_byte.borrow_mut() += out.as_bytes().len();
      Ok(Some(out))
    }
  }

  let metrics = Rc::new(Metrics::default());
  let engine = JsonEngine::new(RecordingStore {
    inner: MemStore::new(),
    metrics: Rc::clone(&metrics),
  });
  let body = "a".repeat(70_000);
  let doc = format!(
    r#"{{"body":"{body}","hot":{{"counter":1,"list":[10,20,30]}},"items":[1,2,3],"nested":{{"x":"值"}}}}"#
  );
  assert!(block_on(engine.set(b"doc", "$", doc.as_bytes(), SetCfg::default())).unwrap());

  metrics.call_li.borrow_mut().clear();
  *metrics.loaded_byte.borrow_mut() = 0;
  let value = block_on(engine.get(b"doc", &["$.hot.counter"], &GetCfg::default()))
    .unwrap()
    .unwrap();
  assert_eq!(value, "1");
  assert_eq!(
    metrics.call_li.borrow_mut().pop().unwrap(),
    Some(vec!["hot".to_owned()])
  );
  assert!(*metrics.loaded_byte.borrow() < 1_024);

  let value = block_on(engine.get(b"doc", &["$.items[1]"], &GetCfg::default()))
    .unwrap()
    .unwrap();
  assert_eq!(value, "2");
  assert_eq!(
    metrics.call_li.borrow_mut().pop().unwrap(),
    Some(vec!["items".to_owned()])
  );

  let value = block_on(engine.get(b"doc", &["$['hot','items']"], &GetCfg::default()))
    .unwrap()
    .unwrap();
  assert!(value.contains("\"counter\":1") && value.contains("[1,2,3]"));
  assert_eq!(
    metrics.call_li.borrow_mut().pop().unwrap(),
    Some(vec!["hot".to_owned(), "items".to_owned()])
  );

  let multi = block_on(engine.get(b"doc", &["$.hot.counter", "$.items[1]"], &GetCfg::default()))
    .unwrap()
    .unwrap();
  assert_eq!(multi, r#"{"$.hot.counter":1,"$.items[1]":2}"#);
  assert_eq!(
    metrics.call_li.borrow_mut().pop().unwrap(),
    Some(vec!["hot".to_owned(), "items".to_owned()])
  );

  let err = block_on(engine.get(b"doc", &["$.missing"], &GetCfg::default())).unwrap_err();
  assert!(matches!(err, Error::PathNotFound));
  assert_eq!(
    metrics.call_li.borrow_mut().pop().unwrap(),
    Some(vec!["missing".to_owned()])
  );

  for path_li in [&["$"][..], &["$.*"][..], &["$..counter"][..], &["$[0]"][..]] {
    metrics.call_li.borrow_mut().clear();
    block_on(engine.get(b"doc", path_li, &GetCfg::default())).ok();
    let call_li = metrics.call_li.borrow();
    assert_eq!(
      call_li.len(),
      1,
      "path {path_li:?} must issue one document load"
    );
    assert!(
      call_li[0].is_none(),
      "path {path_li:?} must load the complete document"
    );
  }
}
