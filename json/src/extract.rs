//! Zero-copy field extraction SPI for `FT.* ON JSON`.
//!
//! Search reads the stored document once as a [`JsonbRef`] and receives
//! borrowed values for one JSONPath, so text, tag, numeric and vector field
//! extraction never re-parses the document.

use anydb_base::{JsonbRef, JsonbValRef};

use crate::{eval::eval_values, path::JsonPath};

/// Extracts every value selected by `path` without copying document bytes.
#[must_use]
pub fn extract_path_refs<'a>(doc: JsonbRef<'a>, path: &JsonPath) -> Vec<JsonbValRef<'a>> {
  eval_values(doc, path)
}
