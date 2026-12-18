//! Command option and argument types.

/// Existence guards of one `JSON.SET`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SetCfg {
  /// Only write when the target path does not exist.
  pub nx: bool,
  /// Only write when the target path already exists.
  pub xx: bool,
}

/// Formatting options of one `JSON.GET`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GetCfg {
  /// Per-level indentation string.
  pub indent: Option<String>,
  /// Line separator emitted between members.
  pub newline: Option<String>,
  /// Separator emitted after a member key.
  pub space: Option<String>,
  /// Emit string contents without JSON escaping.
  pub noescape: bool,
}

/// One `key path value` triple of `JSON.MSET`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MSetItem {
  /// Target key.
  pub key: Vec<u8>,
  /// Target JSONPath.
  pub path: String,
  /// JSON text written at the path.
  pub value: Vec<u8>,
}
