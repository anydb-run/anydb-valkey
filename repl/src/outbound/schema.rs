//! Wire tokens, staging bounds and value types of the outbound CDC encoder.

use std::{collections::BTreeMap, mem::size_of};

use anydb_valkey_store::ValkeyType;

use super::{journal::Undo, list::ChunkItem};

/// Encoding tag of an inline plain string or bitmap.
pub(super) const STRING_INLINE_ENCODING: u8 = 0;
/// Encoding tag of a chunked string or bitmap.
pub(super) const STRING_CHUNKED_ENCODING: u8 = 1;
/// Largest number of retired container versions remembered by one stream.
pub(super) const MAX_RETIRED_VERSION_CNT: usize = 1 << 16;
/// Largest number of elements carried by one projected rebuild push.
pub(super) const LIST_REBUILD_BATCH: usize = 1_024;
/// Largest number of concurrent unpublished rewrite versions tracked.
pub(super) const MAX_PENDING_LIST_VERSION_CNT: usize = 1_024;
/// Largest number of tracked list versions retained by one encoder.
pub(super) const MAX_LIST_VERSION_CNT: usize = 1 << 16;
/// Largest number of orphan sub-rows staged by one open transaction.
pub(super) const MAX_TXN_PENDING_ROW_CNT: usize = 1_024;
/// Largest number of bytes held by orphan sub-rows of one open transaction.
pub(super) const MAX_TXN_PENDING_BYTE_CNT: usize = 4 << 20;
/// Largest chunked JSON body accumulated across transaction slices.
pub(super) const MAX_TXN_JSON_BYTE_CNT: usize = 4 << 20;
/// Largest number of blob chunk rows accumulated for open JSON documents.
pub(super) const MAX_TXN_JSON_CHUNK_CNT: usize = 1_024;
/// Largest number of object member rows accumulated for open JSON documents.
pub(super) const MAX_TXN_JSON_MEMBER_CNT: usize = 1 << 16;
/// Largest number of live JSON row baselines cached for incremental deltas.
pub(super) const MAX_JSON_DOC_CACHE_CNT: usize = 256;
/// Largest accounted bytes retained by cached JSON row baselines.
pub(super) const MAX_JSON_DOC_CACHE_BYTE_CNT: usize = 16 << 20;
/// Largest number of chunked JSON documents open in one transaction.
pub(super) const MAX_TXN_JSON_DOC_CNT: usize = 256;
/// Largest number of metadata rows retained for one open chunked JSON document.
pub(super) const MAX_TXN_JSON_META_CNT: usize = 16;
/// Largest accounted byte count of deferred key deadlines of one transaction.
pub(super) const MAX_TXN_EXPIRE_BYTE_CNT: usize = 4 << 20;
/// Largest number of new list metadata entries retained by one transaction.
///
/// The entries are fixed-size and match the retained list version table limit,
/// so this count alone bounds their memory without a redundant byte counter.
pub(super) const MAX_TXN_LIST_META_CNT: usize = MAX_LIST_VERSION_CNT;

/// Wire command names.
pub(super) const CMD_SELECT: &[u8] = b"SELECT";
pub(super) const CMD_DEL: &[u8] = b"DEL";
pub(super) const CMD_SET: &[u8] = b"SET";
pub(super) const CMD_SETRANGE: &[u8] = b"SETRANGE";
pub(super) const CMD_PEXPIREAT: &[u8] = b"PEXPIREAT";
pub(super) const CMD_PERSIST: &[u8] = b"PERSIST";
pub(super) const CMD_HSET: &[u8] = b"HSET";
pub(super) const CMD_HPEXPIREAT: &[u8] = b"HPEXPIREAT";
pub(super) const CMD_HDEL: &[u8] = b"HDEL";
pub(super) const CMD_SADD: &[u8] = b"SADD";
pub(super) const CMD_SREM: &[u8] = b"SREM";
pub(super) const CMD_ZADD: &[u8] = b"ZADD";
pub(super) const CMD_ZREM: &[u8] = b"ZREM";
pub(super) const CMD_RPUSH: &[u8] = b"RPUSH";
pub(super) const CMD_LPUSH: &[u8] = b"LPUSH";
pub(super) const CMD_XADD: &[u8] = b"XADD";
pub(super) const CMD_XDEL: &[u8] = b"XDEL";
pub(super) const CMD_XTRIM: &[u8] = b"XTRIM";
pub(super) const MINID_TOKEN: &[u8] = b"MINID";
pub(super) const CMD_JSON_SET: &[u8] = b"JSON.SET";
pub(super) const JSON_ROOT: &[u8] = b"$";
pub(super) const FIELD_TOKEN: &[u8] = b"FIELDS";
pub(super) const ONE_TOKEN: &[u8] = b"1";

/// One container learned from a metadata row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Container {
  pub(super) key: Vec<u8>,
  pub(super) kind: ValkeyType,
}

/// One deferred list command decided from the accumulated chunk state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum ListAction {
  /// Incremental push of the added elements to one side.
  Push {
    /// Whether the added elements prepend to the head.
    left: bool,
    /// Added elements in logical order.
    item_li: Vec<Vec<u8>>,
  },
  /// Replace of a brand-new list version from shared ordered chunks.
  PushChunk {
    /// Whether the chunks prepend to the head.
    left: bool,
    /// Complete list chunks in logical order.
    chunk_li: Vec<ChunkItem>,
  },
  /// Full rebuild of an existing list.
  Rebuild {
    /// Complete list chunks in logical order.
    chunk_li: Vec<ChunkItem>,
  },
}

/// Undo journal of one encoder session.
pub(super) type UndoJournal = Vec<Undo>;

/// One deferred key deadline command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ExpireOp {
  pub(super) expire_at_ms: u64,
  /// Whether this deadline may flush in its own non-final slice.
  ///
  /// False for a container whose body arrives later and for a deadline that
  /// supersedes an older deferred deadline of the same key.
  pub(super) body_projected: bool,
}

impl ExpireOp {
  /// Accounted bytes retained by one deferred deadline under a user key.
  pub(super) fn byte_cnt(key_len: usize) -> usize {
    size_of::<(Vec<u8>, Self)>().saturating_add(key_len)
  }
}

/// Deferred key deadlines of one open transaction keyed by user key.
pub(super) type ExpireMap = BTreeMap<Vec<u8>, ExpireOp>;

/// JSON rows of one version, each carrying its payload and optional value.
pub(super) type ChunkRowLi<'a> = Vec<(&'a [u8], Option<&'a [u8]>)>;
/// JSON rows grouped by container version.
pub(super) type ChunkRowMap<'a> = BTreeMap<u64, ChunkRowLi<'a>>;
/// Deferred new list version metadata: encoding tag and exact length.
pub(super) type ListMeta = (u8, i64);
