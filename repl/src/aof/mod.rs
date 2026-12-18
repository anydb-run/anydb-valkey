//! Streaming RESP AOF export and incremental replay.
//!
//! [`AofWriter`] renders snapshot rows as canonical RESP commands and
//! [`AofReader`] replays them into [`AofEntry`] values. Both honor an
//! [`AbortToken`], a [`TimeoutBudget`] and [`MAX_AOF_FRAME_BYTES`].

mod reader;
mod writer;

use core::str;
use std::time::Instant;

use anydb_base::{TimeoutBudget, cpu};
use anydb_valkey_proto::RespFrame;
use hio_sync::AbortToken;
pub use reader::AofReader;
pub use writer::{AofWriter, MAX_AOF_BUFFER_BYTES, MAX_AOF_FRAME_BYTES};

use crate::{
  error::{Error, Result},
  rdb::{HashField, StreamId, ZSetItem},
};

/// One field/value pair of an exported stream entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AofStreamField {
  /// Field name bytes.
  pub field: Vec<u8>,
  /// Field value bytes.
  pub value: Vec<u8>,
}

/// One exported stream entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AofStreamEntry {
  /// Entry identifier.
  pub id: StreamId,
  /// Field/value pairs in wire order.
  pub field_li: Vec<AofStreamField>,
}

/// Container body of one exported key.
#[derive(Debug, Clone, PartialEq)]
pub enum AofValue {
  /// String value.
  String(Vec<u8>),
  /// Hash fields with their optional deadlines.
  Hash(Vec<HashField>),
  /// List elements in list order.
  List(Vec<Vec<u8>>),
  /// Set members.
  Set(Vec<Vec<u8>>),
  /// Sorted-set members.
  ZSet(Vec<ZSetItem>),
  /// Stream entries ordered by identifier.
  Stream(Vec<AofStreamEntry>),
}

/// One replayed AOF record.
#[derive(Debug, Clone, PartialEq)]
pub enum AofEntry {
  /// Whole-key deletion.
  Delete {
    /// Valkey database number.
    db_id: u64,
    /// User key bytes.
    key: Vec<u8>,
  },
  /// Key body and optional absolute deadline.
  Put {
    /// Valkey database number.
    db_id: u64,
    /// User key bytes.
    key: Vec<u8>,
    /// Absolute Unix-millisecond deadline; `None` means persistent.
    expire_at_ms: Option<u64>,
    /// Container body.
    value: AofValue,
  },
}

impl AofEntry {
  /// Database the record belongs to.
  #[inline]
  #[must_use]
  pub const fn db_id(&self) -> u64 {
    match self {
      Self::Delete { db_id, .. } | Self::Put { db_id, .. } => *db_id,
    }
  }

  /// User key bytes.
  #[inline]
  #[must_use]
  pub fn key(&self) -> &[u8] {
    match self {
      Self::Delete { key, .. } | Self::Put { key, .. } => key,
    }
  }
}

/// Rejects a cancelled or timed-out streaming step.
pub(super) fn checkpoint(budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
  cpu::checkpoint()?;
  abort.check().map_err(|_| Error::Canceled)?;
  if budget.expired_kind(Instant::now()).is_some() {
    return Err(Error::Timeout);
  }
  Ok(())
}

/// Splits one command frame into owned arguments.
pub(super) fn frame_arg_li(frame: &RespFrame<'_>) -> Result<Vec<Vec<u8>>> {
  let RespFrame::Array(Some(item_li)) = frame else {
    return Err(Error::Corrupt);
  };
  if item_li.is_empty() {
    return Err(Error::Corrupt);
  }
  let mut arg_li = Vec::with_capacity(item_li.len());
  for item in item_li {
    match item {
      RespFrame::Bulk(Some(raw)) | RespFrame::Simple(raw) => arg_li.push(raw.to_vec()),
      _ => return Err(Error::Corrupt),
    }
  }
  Ok(arg_li)
}

/// Parses one strict unsigned decimal argument.
///
/// The whole crate shares this single strict grammar: a replay offset, an AOF
/// field count and an applied command argument reject the same malformed text.
pub(crate) fn parse_u64(raw: &[u8]) -> Result<u64> {
  anydb_base::parse_u64(raw).ok_or(Error::Corrupt)
}

/// Parses one finite sorted-set score.
pub(super) fn parse_score(raw: &[u8]) -> Result<f64> {
  let text = str::from_utf8(raw).map_err(|_| Error::Corrupt)?;
  let score = text.parse::<f64>().map_err(|_| Error::Corrupt)?;
  if score.is_nan() {
    return Err(Error::Corrupt);
  }
  Ok(score)
}

/// Parses one `ms-seq` stream identifier.
pub(super) fn parse_stream_id(raw: &[u8]) -> Result<StreamId> {
  let text = str::from_utf8(raw).map_err(|_| Error::Corrupt)?;
  let (ms, seq) = text.split_once('-').ok_or(Error::Corrupt)?;
  Ok(StreamId::new(
    ms.parse::<u64>().map_err(|_| Error::Corrupt)?,
    seq.parse::<u64>().map_err(|_| Error::Corrupt)?,
  ))
}
