//! Wire emit helpers shared by outbound projection modules.

use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::{
  HASH_ENC_INLINE, JSON_ENC_INLINE, LIST_ENC_INLINE, SET_ENC_INLINE, STREAM_SEGMENT_TAG,
  STRING_ENC_INT64, ValkeyMeta, ValkeyType, ZSET_ENC_INLINE,
};

use super::{CMD_LPUSH, LIST_REBUILD_BATCH, STRING_INLINE_ENCODING};
use crate::{error::Result, projection::push_command};

/// Anchor bytes of one stream segment descriptor payload.
pub(super) fn segment_anchor(payload: &[u8]) -> Option<[u8; 16]> {
  if payload.len() != 1 + 16 || payload.first() != Some(&STREAM_SEGMENT_TAG) {
    return None;
  }
  payload.get(1..17)?.try_into().ok()
}

/// Appends one incremental list push of `item_li`.
pub(super) fn push_list_side(
  key: &[u8],
  command: &[u8],
  item_li: &[Vec<u8>],
  version: RespVersion,
  frame_li: &mut Vec<Vec<u8>>,
) -> Result<usize> {
  if item_li.is_empty() {
    return Ok(0);
  }
  let mut arg_li = Vec::with_capacity(2 + item_li.len());
  arg_li.push(command);
  arg_li.push(key);
  // `LPUSH k a b` leaves `b` at the head, so prepended elements must travel in
  // reverse logical order. `RPUSH` appends in logical order.
  if command == CMD_LPUSH {
    for item in item_li.iter().rev() {
      arg_li.push(item.as_slice());
    }
  } else {
    for item in item_li {
      arg_li.push(item.as_slice());
    }
  }
  push_command(frame_li, &arg_li, version)?;
  Ok(1)
}

/// Appends one list replace from shared ordered chunks.
///
/// Commands are split into bounded argument groups while referencing the
/// shared chunk elements directly, so a rebuild never materializes a second
/// full list copy.
pub(super) fn push_chunk_side(
  key: &[u8],
  command: &[u8],
  chunk_li: &[super::list::ChunkItem],
  version: RespVersion,
  frame_li: &mut Vec<Vec<u8>>,
) -> Result<usize> {
  let mut cnt = 0_usize;
  let mut arg_li: Vec<&[u8]> = Vec::with_capacity(LIST_REBUILD_BATCH + 2);
  arg_li.push(command);
  arg_li.push(key);
  let mut item_cnt = 0_usize;
  if command == CMD_LPUSH {
    for chunk in chunk_li.iter().rev() {
      for item in chunk.iter().rev() {
        if item_cnt == LIST_REBUILD_BATCH {
          push_command(frame_li, &arg_li, version)?;
          cnt += 1;
          arg_li.clear();
          arg_li.push(command);
          arg_li.push(key);
          item_cnt = 0;
        }
        arg_li.push(item.as_slice());
        item_cnt += 1;
      }
    }
  } else {
    for chunk in chunk_li {
      for item in chunk.iter() {
        if item_cnt == LIST_REBUILD_BATCH {
          push_command(frame_li, &arg_li, version)?;
          cnt += 1;
          arg_li.clear();
          arg_li.push(command);
          arg_li.push(key);
          item_cnt = 0;
        }
        arg_li.push(item.as_slice());
        item_cnt += 1;
      }
    }
  }
  if item_cnt > 0 {
    push_command(frame_li, &arg_li, version)?;
    cnt += 1;
  }
  Ok(cnt)
}

/// Whether a metadata row carries its whole body inline.
pub(super) fn carries_inline_body(meta: &ValkeyMeta) -> bool {
  match meta.kind {
    ValkeyType::String => {
      matches!(
        meta.encoding_tag(),
        STRING_INLINE_ENCODING | STRING_ENC_INT64
      )
    }
    ValkeyType::Hash => meta.encoding_tag() == HASH_ENC_INLINE,
    ValkeyType::List => meta.encoding_tag() == LIST_ENC_INLINE,
    ValkeyType::Set => meta.encoding_tag() == SET_ENC_INLINE,
    ValkeyType::ZSet => meta.encoding_tag() == ZSET_ENC_INLINE,
    ValkeyType::Json => meta.encoding_tag() == JSON_ENC_INLINE,
    ValkeyType::Hll => true,
    ValkeyType::Stream => false,
  }
}
