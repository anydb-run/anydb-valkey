use anydb_valkey_json::parse_document;

#[test]
fn parses_document_into_jsonb() {
  let doc = parse_document(r#"{"a":[1,2,3]}"#).unwrap();
  assert_eq!(doc.to_json_string(), r#"{"a":[1,2,3]}"#);
}

#[test]
fn rejects_malformed_json() {
  assert!(parse_document("{").is_err());
  assert!(parse_document("not json").is_err());
}
