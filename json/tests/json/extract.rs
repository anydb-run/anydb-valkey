use anydb_valkey_json::{extract_path_refs, parse_path};

use crate::support::doc;

#[test]
fn extraction_borrows_document_bytes() {
  let doc = doc(r#"{"title":"hello","tags":["a","b"],"score":1.5,"vec":[1,2,3]}"#);
  let path = parse_path("$.title").expect("path parses");
  let value_li = extract_path_refs(doc.as_ref(), &path);
  assert_eq!(value_li.len(), 1);
  let text = value_li[0].as_str().expect("string value");
  assert_eq!(text, "hello");
  let base = doc.as_bytes().as_ptr() as usize;
  let end = base + doc.as_bytes().len();
  let ptr = text.as_ptr() as usize;
  assert!(
    (base..end).contains(&ptr),
    "extracted text must borrow the stored document"
  );
}

#[test]
fn extraction_supports_multi_field_paths() {
  let doc = doc(r#"{"items":[{"score":1},{"score":2},{"score":3}]}"#);
  let path = parse_path("$.items[*].score").expect("path parses");
  let value_li = extract_path_refs(doc.as_ref(), &path);
  let number_li: Vec<i64> = value_li.iter().filter_map(|value| value.as_i64()).collect();
  assert_eq!(number_li, vec![1, 2, 3]);
}

#[test]
fn extraction_supports_filtered_vectors() {
  let doc = doc(r#"{"items":[{"kind":"a","vec":[1,2]},{"kind":"b","vec":[3,4]}]}"#);
  let path = parse_path("$.items[?(@.kind == \"b\")].vec").expect("path parses");
  let value_li = extract_path_refs(doc.as_ref(), &path);
  assert_eq!(value_li.len(), 1);
  let container = value_li[0].as_container().expect("vector array");
  let dim_li: Vec<i64> = (0..container.array_len().unwrap())
    .filter_map(|idx| container.get_index_usize(idx))
    .filter_map(|value| value.as_i64())
    .collect();
  assert_eq!(dim_li, vec![3, 4]);
}
