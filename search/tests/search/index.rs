use anydb_base::{KeyspaceId, OrgId};
use anydb_fts_core::TsConfig;
use anydb_valkey_search::{RowScope, SearchCfg, ValkeySearchKey, document_vector, parse_query};
use anydb_valkey_store::{PhysDb, SubTag, ValkeyKeyspace, sub_key, version_start};

fn cfg() -> SearchCfg {
  SearchCfg::new(TsConfig::Simple)
}

fn key() -> ValkeySearchKey {
  let keyspace = ValkeyKeyspace::new(KeyspaceId::new(3).unwrap(), "valkey");
  ValkeySearchKey::new(
    keyspace,
    RowScope::new(OrgId::new(1), PhysDb::identity(2), 5),
  )
}

#[test]
fn tokenizes_documents_with_the_shared_kernel() {
  let vector = document_vector("Hello Rust World", cfg());
  assert!(vector.contains("hello"));
  assert!(vector.contains("rust"));
  assert!(!vector.lexeme_li().is_empty());
}

#[test]
fn parses_search_queries() {
  let query = parse_query("hello world", cfg()).unwrap();
  assert!(!query.to_string().is_empty());
}

#[test]
fn builds_the_gin_operator_under_its_logical_prefix() {
  let key = key();
  let prefix = key.text_prefix(3);
  assert!(prefix.starts_with(&key.version_prefix()));
  let gin = cfg().gin(prefix.clone()).unwrap();
  assert_eq!(gin.key().prefix(), prefix.as_slice());
}

#[test]
fn document_key_uses_versioned_sub_key_layout() {
  let key = key();
  let doc_key = key.doc_key(9, 17);
  let versioned = sub_key(OrgId::new(1), PhysDb::identity(2), 5, SubTag::Index, &[]);
  assert!(doc_key.starts_with(&versioned));
  assert!(
    key
      .record_key("idx")
      .unwrap()
      .starts_with(&key.record_prefix())
  );
  assert_eq!(key.pack(&doc_key), key.keyspace().pack(&doc_key));

  // An index-owned layout moves every data row to its own container version.
  let index_key = key.with_version(77);
  let data_key = index_key.doc_key(9, 17);
  assert!(data_key.starts_with(&version_start(OrgId::new(1), PhysDb::identity(2), 77)));
  assert!(!data_key.starts_with(&versioned));
}
