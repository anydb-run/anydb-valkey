//! Search configuration projected onto the shared GIN and HNSW key spaces.
//!
//! The Valkey engine owns no PostgreSQL physical table: every GIN and HNSW
//! row is written under the versioned logical prefix `v{tid}{did}V{ver}` of
//! its own index. The numeric table id kept in the shared kernel descriptor is
//! therefore a placeholder that the injected prefix always replaces, and it
//! can never collide with a PostgreSQL physical table id.

use anydb_base::IndexId;
use anydb_fts::{GinConfig, ShardedGin};
use anydb_fts_core::{TsConfig, TsQuery, TsVector, plainto_tsquery, to_tsvector};

use crate::error::{Error, Result};

/// Placeholder identity accepted by the shared GIN descriptor.
///
/// [`ShardedGin::with_prefix`] replaces the derived `t{phys}_i{index}` prefix,
/// so this value never reaches a persisted row.
pub(crate) const LOGICAL_TABLE_ID: i64 = i64::MAX;

/// Static tokenizer of one `FT.CREATE` index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchCfg {
  /// Multilingual tokenizer.
  pub tokenizer: TsConfig,
}

impl SearchCfg {
  /// Builds one configuration with the given tokenizer.
  #[inline]
  #[must_use]
  pub const fn new(tokenizer: TsConfig) -> Self {
    Self { tokenizer }
  }

  /// Builds the stateless GIN operator of one text field.
  pub fn gin(self, logical_prefix: Vec<u8>) -> Result<ShardedGin> {
    let cfg =
      GinConfig::new(LOGICAL_TABLE_ID, IndexId::new(0), None).with_tokenizer(self.tokenizer);
    ShardedGin::with_prefix(cfg, logical_prefix).map_err(Error::from)
  }
}

/// Tokenizes one document under `cfg`.
#[inline]
#[must_use]
pub fn document_vector(text: &str, cfg: SearchCfg) -> TsVector {
  to_tsvector(text, cfg.tokenizer)
}

/// Parses one plain `FT.SEARCH` query under `cfg`.
pub fn parse_query(raw: &str, cfg: SearchCfg) -> Result<TsQuery> {
  Ok(plainto_tsquery(raw, cfg.tokenizer)?)
}
