//! Stateless key layout of one `(org, database)` Valkey Search scope.
//!
//! Every persisted row carries the org and database identifiers, so two
//! stateless compute nodes that share one TiKV cluster resolve the same rows
//! without any resident registry. Logical keys stay relative to the API v2
//! keyspace; the backend injects the physical `x{keyspace}` prefix.

use anydb_base::{OrgId, VALKEY_SEARCH_META_TAG, WireWriter};
use anydb_valkey_store::{
  PhysDb, SubTag, ValkeyKeyspace, db_prefix, parse_user_key_scope, sub_key, version_start,
};

use crate::{
  codec::Reader,
  error::{Error, Result},
};

/// Reserved version kept for internal index data that never uses a document
/// version. Definition, alias and schema-generation rows now live in the
/// independent [`SEARCH_META_ROOT_TAG`] domain.
pub const SEARCH_META_VERSION: u64 = u64::MAX - 1;

/// Root tag of the independent search metadata domain.
///
/// The domain sits directly under `v{tid}{space}{did}`, between the container
/// metadata family (`M`) and the version family (`V`), so dropping a container
/// version never touches a registry row and a registry scan never walks user
/// data.
pub const SEARCH_META_ROOT_TAG: u8 = VALKEY_SEARCH_META_TAG;

/// Root tag of the Valkey Search row family.
const ROOT_TAG: u8 = b'S';
/// Index definition row.
const RECORD_TAG: u8 = b'I';
/// Per-database schema generation row.
const SCHEMA_GEN_TAG: u8 = b'G';
/// Prefix tag of the GIN posting space of one text field.
const TEXT_INDEX_TAG: u8 = b'P';
/// Prefix tag of the HNSW graph space of one vector field.
const VECTOR_INDEX_TAG: u8 = b'H';
/// Alias row and scan prefix.
const ALIAS_TAG: u8 = b'A';
/// Document payload row.
const DOC_TAG: u8 = b'D';
/// Document key to internal node mapping.
const KEY_TAG: u8 = b'K';
/// Stable document number to internal node mapping.
const ID_TAG: u8 = b'N';
/// Index-wide statistics row.
const STAT_TAG: u8 = b'S';
/// Per-field statistics row.
const FIELD_STAT_TAG: u8 = b'F';
/// Numeric ordering row.
const NUMERIC_TAG: u8 = b'B';
/// Sortable field column row.
const SORT_TAG: u8 = b'Q';
/// Tag inverted posting row.
const TAG_TAG: u8 = b'T';
/// Cursor state row.
const CURSOR_TAG: u8 = b'C';

/// Org, physical database and container version owning one search row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowScope {
  /// Org id.
  pub org_id: OrgId,
  /// Physical database owning the row.
  pub phys_db: PhysDb,
  /// Container version.
  pub version: u64,
}

impl RowScope {
  /// Builds one row scope.
  #[inline]
  #[must_use]
  pub const fn new(org_id: OrgId, phys_db: PhysDb, version: u64) -> Self {
    Self {
      org_id,
      phys_db,
      version,
    }
  }
}

/// Logical key builders of one stateless search scope.
#[derive(Debug, Clone)]
pub struct ValkeySearchKey {
  keyspace: ValkeyKeyspace,
  scope: RowScope,
}

impl ValkeySearchKey {
  /// Binds the key layout to one keyspace and row scope.
  #[inline]
  #[must_use]
  pub const fn new(keyspace: ValkeyKeyspace, scope: RowScope) -> Self {
    Self { keyspace, scope }
  }

  /// Bound keyspace.
  #[inline]
  #[must_use]
  pub const fn keyspace(&self) -> &ValkeyKeyspace {
    &self.keyspace
  }

  /// Bound row scope.
  #[inline]
  #[must_use]
  pub const fn scope(&self) -> RowScope {
    self.scope
  }

  /// Rebinds the same layout to another container version.
  #[inline]
  #[must_use]
  pub const fn with_version(mut self, version: u64) -> Self {
    self.scope.version = version;
    self
  }

  /// Injects the API v2 prefix into one logical key.
  #[inline]
  #[must_use]
  pub fn pack(&self, logical: &[u8]) -> Vec<u8> {
    self.keyspace.pack(logical)
  }

  /// Per-database schema generation row.
  #[must_use]
  pub fn schema_gen_key(&self) -> Vec<u8> {
    self.logical_meta(&[ROOT_TAG, SCHEMA_GEN_TAG])
  }

  /// Versioned logical prefix `v{tid}{did}V{ver}` of one index.
  #[must_use]
  pub fn version_prefix(&self) -> Vec<u8> {
    version_start(self.scope.org_id, self.scope.phys_db, self.scope.version)
  }

  /// Logical prefix of the GIN posting space of one text field.
  #[must_use]
  pub fn text_prefix(&self, field_id: u32) -> Vec<u8> {
    let mut out = self.version_prefix();
    out.push(TEXT_INDEX_TAG);
    out.extend_from_slice(&field_id.to_be_bytes());
    out
  }

  /// Logical prefix of the HNSW graph space of one vector field.
  #[must_use]
  pub fn vector_prefix(&self, field_id: u32) -> Vec<u8> {
    let mut out = self.version_prefix();
    out.push(VECTOR_INDEX_TAG);
    out.extend_from_slice(&field_id.to_be_bytes());
    out
  }

  /// Prefix of every index definition row.
  #[must_use]
  pub fn record_prefix(&self) -> Vec<u8> {
    self.logical_meta(&[ROOT_TAG, RECORD_TAG])
  }

  /// Definition row of one index name.
  pub fn record_key(&self, name: &str) -> Result<Vec<u8>> {
    let mut payload = WireWriter::new(&[ROOT_TAG, RECORD_TAG]);
    payload.text(name)?;
    Ok(self.logical_meta(&payload.buf))
  }

  /// Prefix of every alias row.
  #[must_use]
  pub fn alias_prefix(&self) -> Vec<u8> {
    self.logical_meta(&[ROOT_TAG, ALIAS_TAG])
  }

  /// Alias row binding `alias` to one index name.
  pub fn alias_key(&self, alias: &str) -> Result<Vec<u8>> {
    let mut payload = WireWriter::new(&[ROOT_TAG, ALIAS_TAG]);
    payload.text(alias)?;
    Ok(self.logical_meta(&payload.buf))
  }

  /// Document payload row of one internal node.
  #[must_use]
  pub fn doc_key(&self, index_id: u64, node_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.extend_from_slice(&[ROOT_TAG, DOC_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&node_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every document payload row of one index.
  #[must_use]
  pub fn doc_prefix(&self, index_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    payload.extend_from_slice(&[ROOT_TAG, DOC_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Mapping row from one binary-safe user key to its internal node.
  pub fn by_key_key(&self, index_id: u64, user_key: &[u8]) -> Result<Vec<u8>> {
    let mut payload = WireWriter::with_capacity(11 + user_key.len());
    payload.u8(ROOT_TAG);
    payload.u8(KEY_TAG);
    payload.u64(index_id);
    payload.raw(user_key)?;
    Ok(self.logical(&payload.buf))
  }

  /// Mapping row from one stable document number to its internal node.
  #[must_use]
  pub fn by_id_key(&self, index_id: u64, doc_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.extend_from_slice(&[ROOT_TAG, ID_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&doc_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Index-wide statistics row.
  #[must_use]
  pub fn stat_key(&self, index_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    payload.extend_from_slice(&[ROOT_TAG, STAT_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Statistics row of one text field.
  #[must_use]
  pub fn field_stat_key(&self, index_id: u64, field_id: u32) -> Vec<u8> {
    let mut payload = Vec::with_capacity(14);
    payload.extend_from_slice(&[ROOT_TAG, FIELD_STAT_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Sortable numeric posting row of `(field, value, node)`.
  #[must_use]
  pub fn numeric_key(&self, index_id: u64, field_id: u32, sortable: u64, node_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(30);
    payload.extend_from_slice(&[ROOT_TAG, NUMERIC_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    payload.extend_from_slice(&sortable.to_be_bytes());
    payload.extend_from_slice(&node_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every numeric posting row of one field.
  #[must_use]
  pub fn numeric_prefix(&self, index_id: u64, field_id: u32) -> Vec<u8> {
    let mut payload = Vec::with_capacity(14);
    payload.extend_from_slice(&[ROOT_TAG, NUMERIC_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Sortable column row of `(field, encoded value, node)`.
  #[must_use]
  pub fn sort_key(&self, index_id: u64, field_id: u32, encoded: &[u8], node_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(22 + encoded.len());
    payload.extend_from_slice(&[ROOT_TAG, SORT_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    payload.extend_from_slice(encoded);
    payload.extend_from_slice(&node_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every sortable column row of one field.
  #[must_use]
  pub fn sort_prefix(&self, index_id: u64, field_id: u32) -> Vec<u8> {
    let mut payload = Vec::with_capacity(14);
    payload.extend_from_slice(&[ROOT_TAG, SORT_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Tag posting row of `(field, tag, node)`.
  pub fn tag_key(&self, index_id: u64, field_id: u32, tag: &[u8], node_id: u64) -> Result<Vec<u8>> {
    let mut payload = WireWriter::with_capacity(23 + tag.len());
    payload.u8(ROOT_TAG);
    payload.u8(TAG_TAG);
    payload.u64(index_id);
    payload.u32(field_id);
    payload.raw(tag)?;
    payload.u64(node_id);
    Ok(self.logical(&payload.buf))
  }

  /// Prefix covering every tag posting row of one field.
  #[must_use]
  pub fn tag_prefix(&self, index_id: u64, field_id: u32) -> Vec<u8> {
    let mut payload = Vec::with_capacity(14);
    payload.extend_from_slice(&[ROOT_TAG, TAG_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&field_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Prefix covering every posting row of one exact tag.
  pub fn tag_value_prefix(&self, index_id: u64, field_id: u32, tag: &[u8]) -> Result<Vec<u8>> {
    let mut payload = WireWriter::with_capacity(15 + tag.len());
    payload.u8(ROOT_TAG);
    payload.u8(TAG_TAG);
    payload.u64(index_id);
    payload.u32(field_id);
    payload.raw(tag)?;
    Ok(self.logical(&payload.buf))
  }

  /// Prefix covering every cursor row of one index.
  #[must_use]
  pub fn cursor_prefix(&self, index_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    payload.extend_from_slice(&[ROOT_TAG, CURSOR_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Cursor state row.
  #[must_use]
  pub fn cursor_key(&self, index_id: u64, cursor_id: u64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(18);
    payload.extend_from_slice(&[ROOT_TAG, CURSOR_TAG]);
    payload.extend_from_slice(&index_id.to_be_bytes());
    payload.extend_from_slice(&cursor_id.to_be_bytes());
    self.logical(&payload)
  }

  /// Wraps a payload in the org/database/version keyspace interval.
  fn logical(&self, payload: &[u8]) -> Vec<u8> {
    self.logical_at(self.scope.version, payload)
  }

  /// Wraps a definition-row payload in the independent registry domain.
  fn logical_meta(&self, payload: &[u8]) -> Vec<u8> {
    let mut out = db_prefix(self.scope.org_id, self.scope.phys_db);
    out.push(SEARCH_META_ROOT_TAG);
    out.extend_from_slice(payload);
    out
  }

  /// Wraps a payload in one explicit container version.
  fn logical_at(&self, version: u64, payload: &[u8]) -> Vec<u8> {
    sub_key(
      self.scope.org_id,
      self.scope.phys_db,
      version,
      SubTag::Index,
      payload,
    )
  }
}

/// Extracts `(org_id, phys_db)` from a logical per-database `schema_gen_key` row.
#[must_use]
pub fn parse_schema_gen_key(logical: &[u8]) -> Option<(OrgId, PhysDb)> {
  let (org_id, phys_db) = parse_user_key_scope(logical)?;
  let prefix = db_prefix(org_id, phys_db);
  let tail = logical.strip_prefix(prefix.as_slice())?;
  (tail == [SEARCH_META_ROOT_TAG, ROOT_TAG, SCHEMA_GEN_TAG]).then_some((org_id, phys_db))
}

/// Extracts the tag bytes of one tag posting key below `base`.
pub(crate) fn tag_of_posting_key<'a>(key: &'a [u8], base: &[u8]) -> Result<&'a [u8]> {
  let raw = key
    .strip_prefix(base)
    .ok_or_else(|| Error::Corrupt(Box::from("tag posting key prefix")))?;
  let mut reader = Reader::new(raw);
  let tag = reader.raw()?;
  if reader.remaining() != 8 {
    return Err(Error::Corrupt(Box::from("tag posting key width")));
  }
  Ok(tag)
}
