//! Streaming RESP command writer of the AOF exporter.

use std::mem::take;

use anydb_base::TimeoutBudget;
use hio_sync::AbortToken;
use itoa::Buffer;

use crate::{
  aof::{AofEntry, AofValue, checkpoint},
  error::{Error, Result},
  projection::{STREAM_ID_TEXT_MAX, stream_id_part_text},
  rdb::HashField,
  score::score_text,
};

/// Largest single AOF command accepted or emitted.
pub const MAX_AOF_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// Largest pending output buffer [`AofWriter`] may accumulate before `take`.
pub const MAX_AOF_BUFFER_BYTES: usize = 64 * 1024 * 1024;

/// Command names emitted by the writer.
const CMD_SELECT: &[u8] = b"SELECT";
const CMD_DEL: &[u8] = b"DEL";
const CMD_SET: &[u8] = b"SET";
const CMD_PEXPIREAT: &[u8] = b"PEXPIREAT";
const CMD_HSET: &[u8] = b"HSET";
const CMD_HPEXPIREAT: &[u8] = b"HPEXPIREAT";
const CMD_RPUSH: &[u8] = b"RPUSH";
const CMD_SADD: &[u8] = b"SADD";
const CMD_ZADD: &[u8] = b"ZADD";
const CMD_XADD: &[u8] = b"XADD";
const TOKEN_FIELDS: &[u8] = b"FIELDS";
const ONE_TOKEN: &[u8] = b"1";

/// Streaming RESP command writer.
#[derive(Debug, Clone)]
pub struct AofWriter {
  buf: Vec<u8>,
  db_id: Option<u64>,
}

impl Default for AofWriter {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl AofWriter {
  /// Builds a RESP2 writer.
  #[must_use]
  pub fn new() -> Self {
    Self {
      buf: Vec::with_capacity(1024),
      db_id: None,
    }
  }

  /// Bytes buffered since the last [`Self::take`].
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Whether no byte is buffered.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Moves the buffered commands out.
  #[must_use]
  pub fn take(&mut self) -> Vec<u8> {
    take(&mut self.buf)
  }

  /// Appends the commands of one record.
  ///
  /// The record is validated before `SELECT` is emitted, so a rejected record
  /// or an empty container neither pollutes the output buffer nor advances the
  /// selected database of later records.
  ///
  /// # Errors
  ///
  /// Rejects a cancelled or timed-out call, a NaN sorted-set score, a stream
  /// entry without fields, a command above [`MAX_AOF_FRAME_BYTES`] and a buffer
  /// above [`MAX_AOF_BUFFER_BYTES`].
  pub fn write(
    &mut self,
    entry: &AofEntry,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<()> {
    if !record_has_body(entry)? {
      return Ok(());
    }
    let db_id = entry.db_id();
    self.select(db_id, budget, abort)?;
    match entry {
      AofEntry::Delete { key, .. } => self.command(&[CMD_DEL, key], budget, abort),
      AofEntry::Put {
        key,
        expire_at_ms,
        value,
        ..
      } => {
        let written = self.write_body(key, value, budget, abort)?;
        match expire_at_ms {
          Some(expire_at_ms) if written => {
            let mut expire_text = Buffer::new();
            let text = expire_text.format(*expire_at_ms);
            self.command(&[CMD_PEXPIREAT, key, text.as_bytes()], budget, abort)
          }
          _ => Ok(()),
        }
      }
    }
  }

  fn select(&mut self, db_id: u64, budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
    if self.db_id == Some(db_id) {
      return Ok(());
    }
    let mut db_text = Buffer::new();
    self.command(
      &[CMD_SELECT, db_text.format(db_id).as_bytes()],
      budget,
      abort,
    )?;
    self.db_id = Some(db_id);
    Ok(())
  }

  /// Emits the body commands of one key and reports whether any was written.
  fn write_body(
    &mut self,
    key: &[u8],
    value: &AofValue,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    match value {
      AofValue::String(value) => {
        self.command(&[CMD_SET, key, value], budget, abort)?;
        Ok(true)
      }
      AofValue::Hash(field_li) => self.write_hash(key, field_li, budget, abort),
      AofValue::List(element_li) => {
        if element_li.is_empty() {
          return Ok(false);
        }
        let mut arg_li = Vec::with_capacity(2 + element_li.len());
        arg_li.push(CMD_RPUSH);
        arg_li.push(key);
        for element in element_li {
          arg_li.push(element.as_slice());
        }
        self.command(&arg_li, budget, abort)?;
        Ok(true)
      }
      AofValue::Set(member_li) => {
        if member_li.is_empty() {
          return Ok(false);
        }
        let mut arg_li = Vec::with_capacity(2 + member_li.len());
        arg_li.push(CMD_SADD);
        arg_li.push(key);
        for member in member_li {
          arg_li.push(member.as_slice());
        }
        self.command(&arg_li, budget, abort)?;
        Ok(true)
      }
      AofValue::ZSet(item_li) => {
        if item_li.is_empty() {
          return Ok(false);
        }
        let score_li: Vec<String> = item_li.iter().map(|item| score_text(item.score)).collect();
        let mut arg_li = Vec::with_capacity(2 + item_li.len() * 2);
        arg_li.push(CMD_ZADD);
        arg_li.push(key);
        for (item, score) in item_li.iter().zip(score_li.iter()) {
          arg_li.push(score.as_bytes());
          arg_li.push(item.member.as_slice());
        }
        self.command(&arg_li, budget, abort)?;
        Ok(true)
      }
      AofValue::Stream(entry_li) => {
        let mut written = false;
        let mut id_buf = [0_u8; STREAM_ID_TEXT_MAX];
        for entry in entry_li {
          let id_text = stream_id_part_text(entry.id.ms, entry.id.seq, &mut id_buf)?;
          let mut arg_li = Vec::with_capacity(3 + entry.field_li.len() * 2);
          arg_li.push(CMD_XADD);
          arg_li.push(key);
          arg_li.push(id_text);
          for field in &entry.field_li {
            arg_li.push(field.field.as_slice());
            arg_li.push(field.value.as_slice());
          }
          self.command(&arg_li, budget, abort)?;
          written = true;
        }
        Ok(written)
      }
    }
  }

  /// Emits one hash body plus the field deadlines that are set.
  fn write_hash(
    &mut self,
    key: &[u8],
    field_li: &[HashField],
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<bool> {
    if field_li.is_empty() {
      return Ok(false);
    }
    let mut arg_li = Vec::with_capacity(2 + field_li.len() * 2);
    arg_li.push(CMD_HSET);
    arg_li.push(key);
    for field in field_li {
      arg_li.push(field.field.as_slice());
      arg_li.push(field.value.as_slice());
    }
    self.command(&arg_li, budget, abort)?;
    for field in field_li {
      if let Some(expire_at_ms) = field.expire_at_ms {
        let mut expire_text = Buffer::new();
        let text = expire_text.format(expire_at_ms);
        self.command(
          &[
            CMD_HPEXPIREAT,
            key,
            text.as_bytes(),
            TOKEN_FIELDS,
            ONE_TOKEN,
            field.field.as_slice(),
          ],
          budget,
          abort,
        )?;
      }
    }
    Ok(true)
  }

  /// Appends one RESP2 command frame straight into the output buffer.
  ///
  /// The frame is rendered in place instead of through an intermediate
  /// [`anydb_valkey_proto::RespFrame`] tree, so emitting a command never
  /// allocates a second copy of its arguments.
  fn command(&mut self, arg_li: &[&[u8]], budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
    checkpoint(budget, abort)?;
    let frame_len = arg_li.iter().fold(
      1 + decimal_digit_cnt(arg_li.len() as u64) + 2,
      |acc, arg| acc + 1 + decimal_digit_cnt(arg.len() as u64) + 2 + arg.len() + 2,
    );
    if frame_len > MAX_AOF_FRAME_BYTES {
      return Err(Error::Corrupt);
    }
    if self.buf.len().saturating_add(frame_len) > MAX_AOF_BUFFER_BYTES {
      return Err(Error::Aof("AOF output buffer exceeded its bound"));
    }
    let mut num = Buffer::new();
    self.buf.push(b'*');
    self
      .buf
      .extend_from_slice(num.format(arg_li.len()).as_bytes());
    self.buf.extend_from_slice(b"\r\n");
    for arg in arg_li {
      self.buf.push(b'$');
      self.buf.extend_from_slice(num.format(arg.len()).as_bytes());
      self.buf.extend_from_slice(b"\r\n");
      self.buf.extend_from_slice(arg);
      self.buf.extend_from_slice(b"\r\n");
    }
    Ok(())
  }
}

/// Validates one record and reports whether it emits at least one command.
fn record_has_body(entry: &AofEntry) -> Result<bool> {
  match entry {
    AofEntry::Delete { .. } => Ok(true),
    AofEntry::Put { value, .. } => match value {
      AofValue::String(_) => Ok(true),
      AofValue::Hash(field_li) => Ok(!field_li.is_empty()),
      AofValue::List(element_li) => Ok(!element_li.is_empty()),
      AofValue::Set(member_li) => Ok(!member_li.is_empty()),
      AofValue::ZSet(item_li) => {
        if item_li.iter().any(|item| item.score.is_nan()) {
          return Err(Error::Aof("NaN sorted-set score"));
        }
        Ok(!item_li.is_empty())
      }
      AofValue::Stream(entry_li) => {
        if entry_li.iter().any(|entry| entry.field_li.is_empty()) {
          return Err(Error::Aof("stream entry has no fields"));
        }
        Ok(!entry_li.is_empty())
      }
    },
  }
}

/// Number of decimal digits of one unsigned value.
fn decimal_digit_cnt(value: u64) -> usize {
  let mut text = Buffer::new();
  text.format(value).len()
}
