//! Zero-copy JSON field extraction for `ON JSON` indexes.
//!
//! Client text and already encoded binary JSONB are both accepted. The reader
//! never copies the document buffer: every selected value stays a
//! `JsonbValRef` borrowed from the validated container.

use core::str;

use anydb_base::{JsonbDoc, JsonbKind, JsonbRef, JsonbValRef};

use crate::{
  document::{Document, FieldValue},
  error::{Error, Result},
  index::SearchIndex,
  schema::{FieldKind, FieldSource, JsonStep},
};

/// Parses one JSON payload in either text or binary JSONB form.
///
/// Binary JSONB is validated in place through a borrowed view, so an external
/// payload never pays a second full-document copy. JSON text is parsed into an
/// owned document because it is not in binary form yet.
pub(crate) fn json_doc_from_raw(raw: &[u8]) -> Result<JsonDoc<'_>> {
  if raw.first() == Some(&1) {
    JsonbRef::from_bytes(raw)
      .map(JsonDoc::Borrowed)
      .ok_or_else(|| Error::InvalidParam(Box::from("jsonb")))
  } else {
    JsonbDoc::from_json_bytes(raw)
      .map(JsonDoc::Owned)
      .map_err(|_| Error::InvalidParam(Box::from("json text")))
  }
}

/// Zero-copy view of one decoded JSON payload.
pub(crate) enum JsonDoc<'a> {
  /// Validated borrowed binary JSONB payload.
  Borrowed(JsonbRef<'a>),
  /// Parsed owned document, used for JSON text input.
  Owned(JsonbDoc),
}

impl JsonDoc<'_> {
  /// Borrows the validated document view.
  pub(crate) fn as_ref(&self) -> JsonbRef<'_> {
    match self {
      Self::Borrowed(doc) => *doc,
      Self::Owned(doc) => doc.as_ref(),
    }
  }
}

/// Projects one JSON document onto the declared schema.
pub(crate) fn json_document(
  index: &SearchIndex,
  key: &[u8],
  doc_id: u64,
  doc: JsonbRef<'_>,
) -> Document {
  let mut document = Document::new_raw(doc_id, key.to_vec());
  for spec in &index.schema().field_li {
    let value = match &spec.source {
      FieldSource::Key(key) => doc.get_key(key),
      FieldSource::Json(step_li) => navigate(doc.as_value(), step_li),
    };
    if let Some(value) = value
      && let Some(field_value) = json_field_value(value, &spec.kind)
    {
      document.field_map.insert(spec.name.clone(), field_value);
    }
  }
  document
}

fn navigate<'a>(mut value: JsonbValRef<'a>, step_li: &[JsonStep]) -> Option<JsonbValRef<'a>> {
  for step in step_li {
    let container = value.as_container()?;
    value = match step {
      JsonStep::Key(key) => container.get_key(key)?,
      JsonStep::Index(index) => container.get_index_usize(*index)?,
    };
  }
  Some(value)
}

fn json_field_value(value: JsonbValRef<'_>, kind: &FieldKind) -> Option<FieldValue> {
  match kind {
    FieldKind::Text { .. } => json_text(value).map(FieldValue::Text),
    FieldKind::Tag { separator, .. } => {
      if let Some(container) = value.as_container()
        && let Some(cnt) = container.array_len()
      {
        let mut tag_li = Vec::with_capacity(cnt);
        for index in 0..cnt {
          if let Some(item) = container.get_index_usize(index)
            && let Some(text) = json_text(item)
          {
            tag_li.push(text);
          }
        }
        if tag_li.is_empty() {
          return None;
        }
        return Some(FieldValue::Tag(Box::from(tag_li.join(separator))));
      }
      json_text(value).map(FieldValue::Tag)
    }
    FieldKind::Numeric => json_number(value).map(FieldValue::Number),
    FieldKind::Vector { dim, .. } => json_vector(value, *dim).map(FieldValue::Vector),
  }
}

/// Extracts a scalar value as search text.
///
/// Object and array subtrees are skipped so a nested document is never
/// serialized wholesale into a `TEXT` or `TAG` posting.
fn json_text(value: JsonbValRef<'_>) -> Option<Box<str>> {
  if let Some(text) = value.as_str() {
    return Some(Box::from(text));
  }
  match value.kind() {
    JsonbKind::Object | JsonbKind::Array | JsonbKind::Null => return None,
    JsonbKind::String | JsonbKind::Number | JsonbKind::Bool => {}
  }
  let mut out = Vec::new();
  if value.write_text(&mut out) {
    str::from_utf8(&out).ok().map(Box::from)
  } else {
    None
  }
}

fn json_number(value: JsonbValRef<'_>) -> Option<f64> {
  if value.kind() != JsonbKind::Number {
    return None;
  }
  if let Some(value) = value.as_i64() {
    return Some(value as f64);
  }
  let mut out = Vec::new();
  if !value.write_text(&mut out) {
    return None;
  }
  str::from_utf8(&out)
    .ok()?
    .parse::<f64>()
    .ok()
    .filter(|value| value.is_finite())
}

fn json_vector(value: JsonbValRef<'_>, dim: usize) -> Option<Box<[f32]>> {
  let container = value.as_container()?;
  let cnt = container.array_len()?;
  if cnt != dim {
    return None;
  }
  let mut out = Vec::with_capacity(dim);
  for index in 0..cnt {
    let number = container.get_index_usize(index).and_then(json_number)?;
    let value = number as f32;
    if !value.is_finite() {
      return None;
    }
    out.push(value);
  }
  Some(out.into_boxed_slice())
}
