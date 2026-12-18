//! Owned RESP replies and the exact Valkey <-> Lua conversion.
//!
//! `RespFrame` borrows the wire buffer, while script results outlive it, so the
//! runtime materializes this owned tree and lets the session encoder copy it
//! into the connection buffer.

use core::str::from_utf8;

use anydb_valkey_proto::{RespFrame, RespVersion};

use crate::{
  rt::number_text,
  value::{LuaKey, LuaTable, LuaValue},
};

/// One owned RESP2/RESP3 reply produced by a script.
#[derive(Debug, Clone, PartialEq)]
pub enum ScriptReply {
  /// RESP3 null (`_`), or a null bulk in RESP2.
  Null,
  /// Null bulk string (`$-1`).
  NullBulk,
  /// Null array (`*-1`).
  NullArray,
  /// RESP3 boolean, or an integer in RESP2.
  Bool(bool),
  /// Integer reply.
  Integer(i64),
  /// RESP3 double.
  Double(f64),
  /// Bulk string.
  Bulk(Vec<u8>),
  /// Simple status string.
  Simple(Vec<u8>),
  /// Error string.
  Error(Vec<u8>),
  /// RESP3 big number.
  BigNumber(Vec<u8>),
  /// RESP3 verbatim string.
  Verbatim(Vec<u8>),
  /// RESP3 blob error.
  BlobError(Vec<u8>),
  /// Ordered array.
  Array(Vec<Self>),
  /// RESP3 set.
  Set(Vec<Self>),
  /// RESP3 map.
  Map(Vec<(Self, Self)>),
}

impl ScriptReply {
  /// Builds a status reply.
  #[inline]
  #[must_use]
  pub fn status(raw: impl Into<Vec<u8>>) -> Self {
    Self::Simple(raw.into())
  }

  /// Builds an error reply.
  #[inline]
  #[must_use]
  pub fn error(raw: impl Into<Vec<u8>>) -> Self {
    Self::Error(raw.into())
  }

  /// Borrows this reply as one protocol frame for the wire encoder.
  #[must_use]
  pub fn as_frame(&self) -> RespFrame<'_> {
    match self {
      Self::Null => RespFrame::Null,
      Self::NullBulk => RespFrame::Bulk(None),
      Self::NullArray => RespFrame::Array(None),
      Self::Bool(raw) => RespFrame::Bool(*raw),
      Self::Integer(raw) => RespFrame::Integer(*raw),
      Self::Double(raw) => RespFrame::Double(*raw),
      Self::Bulk(raw) => RespFrame::Bulk(Some(raw)),
      Self::Simple(raw) => RespFrame::Simple(raw),
      Self::Error(raw) => RespFrame::Error(raw),
      Self::BigNumber(raw) => RespFrame::BigNumber(raw),
      Self::Verbatim(raw) => RespFrame::Verbatim(raw),
      Self::BlobError(raw) => RespFrame::BlobError(raw),
      Self::Array(item_li) => RespFrame::Array(Some(item_li.iter().map(Self::as_frame).collect())),
      Self::Set(item_li) => RespFrame::Set(Some(item_li.iter().map(Self::as_frame).collect())),
      Self::Map(pair_li) => RespFrame::Map(Some(
        pair_li
          .iter()
          .map(|(key, value)| (key.as_frame(), value.as_frame()))
          .collect(),
      )),
    }
  }
}

impl LuaValue {
  /// Projects one script value onto its RESP reply under `version`.
  #[must_use]
  pub fn to_reply(&self, version: RespVersion) -> ScriptReply {
    match self {
      Self::Nil | Self::Null => null_bulk(version),
      Self::Bool(false) => match version {
        RespVersion::Resp2 => ScriptReply::NullBulk,
        RespVersion::Resp3 => ScriptReply::Bool(false),
      },
      Self::Bool(true) => match version {
        RespVersion::Resp2 => ScriptReply::Integer(1),
        RespVersion::Resp3 => ScriptReply::Bool(true),
      },
      Self::Number(raw) => ScriptReply::Integer(*raw as i64),
      Self::Str(raw) => ScriptReply::Bulk(raw.to_vec()),
      Self::Table(table) => table_reply(table, version),
    }
  }

  /// Converts one RESP reply into the Lua value observed at `version`.
  #[must_use]
  pub fn from_reply(reply: &ScriptReply, version: RespVersion) -> Self {
    match reply {
      ScriptReply::Null | ScriptReply::NullBulk | ScriptReply::NullArray => match version {
        RespVersion::Resp2 => Self::Bool(false),
        RespVersion::Resp3 => Self::Nil,
      },
      ScriptReply::Bool(raw) => match version {
        RespVersion::Resp2 => Self::Number(if *raw { 1.0 } else { 0.0 }),
        RespVersion::Resp3 => Self::Bool(*raw),
      },
      ScriptReply::Integer(raw) => Self::Number(*raw as f64),
      ScriptReply::Double(raw) => match version {
        RespVersion::Resp2 => Self::bytes(number_text(*raw).as_bytes()),
        RespVersion::Resp3 => field_table(b"double", Self::Number(*raw)),
      },
      ScriptReply::BigNumber(raw) => match version {
        RespVersion::Resp2 => Self::bytes(raw),
        RespVersion::Resp3 => field_table(b"big_number", Self::bytes(raw)),
      },
      ScriptReply::Verbatim(raw) => verbatim_to_lua(raw, version),
      ScriptReply::Bulk(raw) => Self::bytes(raw),
      ScriptReply::Simple(raw) => status_table(raw),
      ScriptReply::Error(raw) | ScriptReply::BlobError(raw) => error_table(raw),
      ScriptReply::Array(item_li) => Self::Table(Box::new(LuaTable::from_array(
        item_li.iter().map(|item| Self::from_reply(item, version)),
      ))),
      ScriptReply::Set(item_li) => match version {
        RespVersion::Resp2 => Self::Table(Box::new(LuaTable::from_array(
          item_li.iter().map(|item| Self::from_reply(item, version)),
        ))),
        RespVersion::Resp3 => {
          let mut set = LuaTable::new();
          for item in item_li {
            if let Some(key) = lua_key_from_reply(item, version) {
              set.set_key(key, Self::Bool(true));
            }
          }
          field_table(b"set", Self::Table(Box::new(set)))
        }
      },
      ScriptReply::Map(pair_li) => match version {
        RespVersion::Resp2 => {
          let mut flat = Vec::with_capacity(pair_li.len() * 2);
          for (key, value) in pair_li {
            flat.push(Self::from_reply(key, version));
            flat.push(Self::from_reply(value, version));
          }
          Self::Table(Box::new(LuaTable::from_array(flat)))
        }
        RespVersion::Resp3 => {
          let mut map = LuaTable::new();
          for (key, value) in pair_li {
            if let Some(lua_key) = lua_key_from_reply(key, version) {
              map.set_key(lua_key, Self::from_reply(value, version));
            }
          }
          field_table(b"map", Self::Table(Box::new(map)))
        }
      },
    }
  }
}

fn field_table(name: &[u8], value: LuaValue) -> LuaValue {
  let mut table = LuaTable::new();
  table.set_key(LuaKey::text(name), value);
  LuaValue::Table(Box::new(table))
}

fn lua_key_from_reply(reply: &ScriptReply, version: RespVersion) -> Option<LuaKey> {
  match LuaValue::from_reply(reply, version) {
    LuaValue::Str(raw) => Some(LuaKey::Str(raw)),
    LuaValue::Number(raw) => Some(LuaKey::number(raw)),
    LuaValue::Bool(raw) => Some(LuaKey::Bool(raw)),
    LuaValue::Nil | LuaValue::Null | LuaValue::Table(_) => None,
  }
}

fn verbatim_to_lua(raw: &[u8], version: RespVersion) -> LuaValue {
  if raw.len() < 4 || raw[3] != b':' {
    return LuaValue::bytes(raw);
  }
  let (fmt, body) = (&raw[..3], &raw[4..]);
  match version {
    RespVersion::Resp2 => LuaValue::bytes(body),
    RespVersion::Resp3 => {
      let mut inner = LuaTable::new();
      inner.set_key(LuaKey::text(b"format"), LuaValue::bytes(fmt));
      inner.set_key(LuaKey::text(b"string"), LuaValue::bytes(body));
      field_table(b"verbatim_string", LuaValue::Table(Box::new(inner)))
    }
  }
}

/// Builds the `{ ok = text }` status table.
#[must_use]
pub fn status_table(raw: &[u8]) -> LuaValue {
  let mut table = LuaTable::new();
  table.set_key(LuaKey::text(b"ok"), LuaValue::bytes(raw));
  LuaValue::Table(Box::new(table))
}

/// Builds the `{ err = text }` error table.
#[must_use]
pub fn error_table(raw: &[u8]) -> LuaValue {
  let mut table = LuaTable::new();
  table.set_key(LuaKey::text(b"err"), LuaValue::bytes(raw));
  LuaValue::Table(Box::new(table))
}

fn null_bulk(version: RespVersion) -> ScriptReply {
  match version {
    RespVersion::Resp2 => ScriptReply::NullBulk,
    RespVersion::Resp3 => ScriptReply::Null,
  }
}

/// Replaces CR and LF with spaces so a multi-line script text cannot break a
/// single-line status, error or big-number reply.
///
/// The wire writers still reject a raw CR/LF payload: cleaning here keeps a
/// script from turning such a value into a connection-level framing error.
#[must_use]
pub fn clean_line(raw: &[u8]) -> Vec<u8> {
  if raw.iter().any(|&byte| byte == b'\r' || byte == b'\n') {
    raw
      .iter()
      .map(|&byte| {
        if byte == b'\r' || byte == b'\n' {
          b' '
        } else {
          byte
        }
      })
      .collect()
  } else {
    raw.to_vec()
  }
}

/// Projects one table key onto its RESP reply, keeping its native type.
fn key_to_reply(key: &LuaKey, version: RespVersion) -> ScriptReply {
  match key {
    LuaKey::Bool(raw) => LuaValue::Bool(*raw).to_reply(version),
    LuaKey::Number(raw) => ScriptReply::Integer(*raw as i64),
    LuaKey::Str(raw) => ScriptReply::Bulk(raw.to_vec()),
  }
}

fn table_reply(table: &LuaTable, version: RespVersion) -> ScriptReply {
  if let Some(LuaValue::Str(raw)) = table.get_key(&LuaKey::text(b"err")) {
    return ScriptReply::Error(clean_line(raw));
  }
  if let Some(LuaValue::Str(raw)) = table.get_key(&LuaKey::text(b"ok")) {
    return ScriptReply::Simple(clean_line(raw));
  }
  if version == RespVersion::Resp3 {
    if let Some(double_val) = table.get_key(&LuaKey::text(b"double")) {
      if let Some(raw) = double_val.as_number() {
        return ScriptReply::Double(raw);
      }
      if let Some(text) = double_val.as_bytes().and_then(|raw| from_utf8(raw).ok())
        && let Ok(parsed) = text.trim().parse::<f64>()
      {
        return ScriptReply::Double(parsed);
      }
    }
    if let Some(LuaValue::Str(raw)) = table.get_key(&LuaKey::text(b"big_number")) {
      return ScriptReply::BigNumber(clean_line(raw));
    }
    if let Some(LuaValue::Table(verb)) = table.get_key(&LuaKey::text(b"verbatim_string"))
      && let (Some(LuaValue::Str(fmt)), Some(LuaValue::Str(body))) = (
        verb.get_key(&LuaKey::text(b"format")),
        verb.get_key(&LuaKey::text(b"string")),
      )
      && fmt.len() == 3
    {
      let mut out = Vec::with_capacity(fmt.len() + 1 + body.len());
      out.extend_from_slice(fmt);
      out.push(b':');
      out.extend_from_slice(body);
      return ScriptReply::Verbatim(out);
    }
    if let Some(LuaValue::Table(map)) = table.get_key(&LuaKey::text(b"map")) {
      return ScriptReply::Map(
        map
          .entry_li()
          .map(|(key, value)| (key_to_reply(key, version), value.to_reply(version)))
          .collect(),
      );
    }
    if let Some(LuaValue::Table(set)) = table.get_key(&LuaKey::text(b"set")) {
      return ScriptReply::Set(
        set
          .entry_li()
          .filter(|(_, value)| value.truthy())
          .map(|(key, _)| key_to_reply(key, version))
          .collect(),
      );
    }
  }
  let len = table.array_len();
  let mut item_li = Vec::with_capacity(len);
  for idx in 1..=len {
    let value = table
      .get_key(&LuaKey::number(idx as f64))
      .cloned()
      .unwrap_or_default();
    item_li.push(value.to_reply(version));
  }
  ScriptReply::Array(item_li)
}
