//! Valkey 9 `JSON.*` documents over indexed binary JSONB rows.
//!
//! Documents are stored through [`anydb_valkey_store::JsonBlobStore`] and
//! addressed by one RFC 9535 JSONPath engine. Reads stay zero-copy on
//! [`anydb_base::JsonbRef`]; writes replay the selected locations on one parsed
//! document and store the re-encoded binary form. The crate intentionally has
//! no legacy dot-path grammar and no dual return shapes.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod array;
mod command;
mod edit;
mod error;
mod eval;
mod extract;
mod number;
mod path;
mod reply;
mod type_def;

use anydb_base::JsonbDoc;
pub use command::JsonEngine;
pub use error::{Error, Result};
pub use eval::MAX_MATCH_CNT;
pub use extract::extract_path_refs;
pub use path::{JsonPath, parse_path};
pub use reply::JsonResp;
pub use type_def::{GetCfg, MSetItem, SetCfg};

/// Parses client JSON text into its indexed binary form.
pub fn parse_document(raw: &str) -> Result<JsonbDoc> {
  Ok(JsonbDoc::from_json_str(raw)?)
}
