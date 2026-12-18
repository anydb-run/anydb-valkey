//! JSON reply projection, diagnostics and text formatting.

use anydb_base::{JsonbContainer, JsonbKind, JsonbValRef};

use crate::{
  error::{Error, Result},
  type_def::GetCfg,
};

/// Structured `JSON.RESP` value.
#[derive(Debug, Clone, PartialEq)]
pub enum JsonResp {
  /// JSON null.
  Null,
  /// JSON boolean.
  Bool(bool),
  /// JSON number rendered as its canonical token.
  Number(String),
  /// JSON string.
  Text(String),
  /// JSON array.
  Array(Vec<JsonResp>),
  /// JSON object as ordered member pairs.
  Object(Vec<(String, JsonResp)>),
}

/// Canonical `JSON.TYPE` name of one value.
#[inline]
#[must_use]
pub(crate) fn type_name(val: JsonbValRef<'_>) -> &'static str {
  match val.kind() {
    JsonbKind::Object => "object",
    JsonbKind::Array => "array",
    JsonbKind::String => "string",
    JsonbKind::Number if val.is_integer() => "integer",
    JsonbKind::Number => "number",
    JsonbKind::Bool => "boolean",
    JsonbKind::Null => "null",
  }
}

/// Converts one borrowed value into its `JSON.RESP` projection.
pub(crate) fn resp_of(val: JsonbValRef<'_>) -> Result<JsonResp> {
  Ok(match val.kind() {
    JsonbKind::Object => {
      let container = val.as_container().ok_or_else(Error::layout)?;
      let len = container.object_len().ok_or_else(Error::layout)?;
      let mut pair_li = Vec::with_capacity(len);
      for idx in 0..len {
        let (key, child) = container.object_pair(idx).ok_or_else(Error::layout)?;
        pair_li.push((key.to_owned(), resp_of(child)?));
      }
      JsonResp::Object(pair_li)
    }
    JsonbKind::Array => {
      let container = val.as_container().ok_or_else(Error::layout)?;
      let len = container.array_len().ok_or_else(Error::layout)?;
      let mut val_li = Vec::with_capacity(len);
      for idx in 0..len {
        let child = container.get_index_usize(idx).ok_or_else(Error::layout)?;
        val_li.push(resp_of(child)?);
      }
      JsonResp::Array(val_li)
    }
    JsonbKind::String => JsonResp::Text(val.as_str().ok_or_else(Error::layout)?.to_owned()),
    JsonbKind::Number => JsonResp::Number(json_text(val)),
    JsonbKind::Bool => JsonResp::Bool(val.as_bool().ok_or_else(Error::layout)?),
    JsonbKind::Null => JsonResp::Null,
  })
}

/// Maximum nesting depth: scalars are `0`, every container adds one.
pub(crate) fn depth_of(val: JsonbValRef<'_>) -> Result<usize> {
  let Some(container) = val.as_container() else {
    return Ok(0);
  };
  let mut child_depth = 0;
  if let Some(len) = container.array_len() {
    for idx in 0..len {
      let child = container.get_index_usize(idx).ok_or_else(Error::layout)?;
      child_depth = child_depth.max(depth_of(child)?);
    }
  } else {
    let len = container.object_len().ok_or_else(Error::layout)?;
    for idx in 0..len {
      let (_, child) = container.object_pair(idx).ok_or_else(Error::layout)?;
      child_depth = child_depth.max(depth_of(child)?);
    }
  }
  Ok(child_depth + 1)
}

/// Recursive field count: one per object member and array element.
pub(crate) fn field_count(val: JsonbValRef<'_>) -> Result<usize> {
  let Some(container) = val.as_container() else {
    return Ok(0);
  };
  let mut count = 0;
  if let Some(len) = container.array_len() {
    for idx in 0..len {
      let child = container.get_index_usize(idx).ok_or_else(Error::layout)?;
      count += 1 + field_count(child)?;
    }
  } else {
    let len = container.object_len().ok_or_else(Error::layout)?;
    for idx in 0..len {
      let (_, child) = container.object_pair(idx).ok_or_else(Error::layout)?;
      count += 1 + field_count(child)?;
    }
  }
  Ok(count)
}

/// Exact standalone binary document size of one value, computed from the
/// validated container layout without materializing a write buffer.
///
/// A single grow-only byte buffer is reused for every non-`i64` number, so a
/// whole document allocates at most one scratch buffer (none when every number
/// is an exact `i64`).
pub(crate) fn memory_of(val: JsonbValRef<'_>) -> Result<usize> {
  let mut scratch = Vec::new();
  Ok(match val.kind() {
    // Leading magic byte plus the standalone container block.
    JsonbKind::Object | JsonbKind::Array => {
      let container = val.as_container().ok_or_else(Error::layout)?;
      1 + container_bin_len(container, &mut scratch)?
    }
    // Leading magic byte, scalar header and the single JEntry.
    JsonbKind::Null | JsonbKind::Bool => 9,
    JsonbKind::String => 9 + val.as_str().ok_or_else(Error::layout)?.len(),
    JsonbKind::Number => 9 + number_payload_len(val, &mut scratch),
  })
}

fn payload_len(val: JsonbValRef<'_>, scratch: &mut Vec<u8>) -> Result<usize> {
  Ok(match val.kind() {
    JsonbKind::Object | JsonbKind::Array => {
      let container = val.as_container().ok_or_else(Error::layout)?;
      container_bin_len(container, scratch)?
    }
    JsonbKind::Null | JsonbKind::Bool => 0,
    JsonbKind::String => val.as_str().ok_or_else(Error::layout)?.len(),
    JsonbKind::Number => number_payload_len(val, scratch),
  })
}

fn number_payload_len(val: JsonbValRef<'_>, scratch: &mut Vec<u8>) -> usize {
  match val.as_i64() {
    Some(_) => 8,
    None => number_text_len(val, scratch),
  }
}

fn container_bin_len(container: JsonbContainer<'_>, scratch: &mut Vec<u8>) -> Result<usize> {
  if let Some(len) = container.array_len() {
    let mut total = 4 + len * 4;
    for idx in 0..len {
      let child = container.get_index_usize(idx).ok_or_else(Error::layout)?;
      total += payload_len(child, scratch)?;
    }
    return Ok(total);
  }
  let len = container.object_len().ok_or_else(Error::layout)?;
  let mut total = 4 + len * 8;
  for idx in 0..len {
    let (key, child) = container.object_pair(idx).ok_or_else(Error::layout)?;
    total += key.len() + payload_len(child, scratch)?;
  }
  Ok(total)
}

fn number_text_len(val: JsonbValRef<'_>, scratch: &mut Vec<u8>) -> usize {
  scratch.clear();
  val.write_json(scratch);
  scratch.len()
}

/// Canonical compact JSON text of one value.
#[must_use]
pub(crate) fn json_text(val: JsonbValRef<'_>) -> String {
  let mut out = String::new();
  val.write_json_string(&mut out);
  out
}

/// Formats one value with the requested `JSON.GET` options.
pub(crate) fn format_value(val: JsonbValRef<'_>, cfg: &GetCfg) -> Result<String> {
  let mut writer = Writer::new(cfg);
  writer.value(val)?;
  Ok(writer.into_string())
}

/// Text writer honoring indentation, newlines and spacing.
pub(crate) struct Writer<'a> {
  cfg: &'a GetCfg,
  out: String,
  depth: usize,
}

impl<'a> Writer<'a> {
  #[inline]
  pub(crate) fn new(cfg: &'a GetCfg) -> Self {
    Self {
      cfg,
      out: String::new(),
      depth: 0,
    }
  }

  #[inline]
  pub(crate) fn into_string(self) -> String {
    self.out
  }

  pub(crate) fn begin_object(&mut self) {
    self.out.push('{');
    self.depth += 1;
  }

  pub(crate) fn end_object(&mut self, empty: bool) {
    self.depth -= 1;
    if !empty {
      self.newline_indent();
    }
    self.out.push('}');
  }

  pub(crate) fn member_key(&mut self, key: &str) {
    self.string(key, false);
    self.out.push(':');
    let space = self.cfg.space.as_deref().unwrap_or("");
    self.out.push_str(space);
  }

  /// Emits the separator and indentation before the next member.
  pub(crate) fn before_member(&mut self, first: &mut bool) {
    if *first {
      *first = false;
    } else {
      self.out.push(',');
    }
    self.newline_indent();
  }

  pub(crate) fn value_li(&mut self, val_li: &[JsonbValRef<'_>]) -> Result<()> {
    self.out.push('[');
    self.depth += 1;
    let mut first = true;
    for value in val_li {
      self.before_member(&mut first);
      self.value(*value)?;
    }
    self.depth -= 1;
    if !first {
      self.newline_indent();
    }
    self.out.push(']');
    Ok(())
  }

  pub(crate) fn value(&mut self, val: JsonbValRef<'_>) -> Result<()> {
    match val.kind() {
      JsonbKind::Object => {
        let container = val.as_container().ok_or_else(Error::layout)?;
        let len = container.object_len().ok_or_else(Error::layout)?;
        self.begin_object();
        let mut first = true;
        for idx in 0..len {
          let (key, child) = container.object_pair(idx).ok_or_else(Error::layout)?;
          self.before_member(&mut first);
          self.member_key(key);
          self.value(child)?;
        }
        self.end_object(first);
      }
      JsonbKind::Array => {
        let container = val.as_container().ok_or_else(Error::layout)?;
        let len = container.array_len().ok_or_else(Error::layout)?;
        self.out.push('[');
        self.depth += 1;
        let mut first = true;
        for idx in 0..len {
          let child = container.get_index_usize(idx).ok_or_else(Error::layout)?;
          self.before_member(&mut first);
          self.value(child)?;
        }
        self.depth -= 1;
        if !first {
          self.newline_indent();
        }
        self.out.push(']');
      }
      JsonbKind::String => {
        let text = val.as_str().ok_or_else(Error::layout)?;
        self.string(text, self.cfg.noescape);
      }
      _ => val.write_json_string(&mut self.out),
    }
    Ok(())
  }

  fn string(&mut self, text: &str, noescape: bool) {
    self.out.push('"');
    if noescape {
      self.out.push_str(text);
    } else {
      write_escaped(text, &mut self.out);
    }
    self.out.push('"');
  }

  fn newline_indent(&mut self) {
    let indent = self.cfg.indent.as_deref().unwrap_or("");
    let newline = match self.cfg.newline.as_deref() {
      Some(value) => value,
      None if self.cfg.indent.is_some() => "\n",
      None => "",
    };
    if newline.is_empty() && indent.is_empty() {
      return;
    }
    self.out.push_str(newline);
    for _ in 0..self.depth {
      self.out.push_str(indent);
    }
  }
}

fn write_escaped(text: &str, out: &mut String) {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  for ch in text.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      '\u{0008}' => out.push_str("\\b"),
      '\u{000C}' => out.push_str("\\f"),
      ch if ch < '\u{20}' => {
        let code = ch as usize;
        out.push_str("\\u00");
        out.push(char::from(HEX[code >> 4]));
        out.push(char::from(HEX[code & 0x0f]));
      }
      ch => out.push(ch),
    }
  }
}
