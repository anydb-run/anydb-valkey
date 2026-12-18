//! Canonical RESP write frames projected from ordered `anydb_cdc` batches.
//!
//! A transaction larger than the CDC `batch_max` arrives as ordered slices that
//! share one commit timestamp: non-final slices keep `resolved_ts` below that
//! timestamp and the final slice advances it. The outbound projector streams
//! every slice immediately, keeps only explicit transaction-slice state
//! (pending orphan sub-rows, incomplete chunked containers and deferred key
//! deadlines) and relies on the shared slice contract to skip replayed rows
//! without dropping or duplicating any part of the transaction.
//!
//! Open-transaction staging is explicitly bounded: orphan sub-rows and open
//! chunked JSON documents have count and 4 MiB accounted-byte bounds, deferred
//! key deadlines and flushed deadline markers each have a 4 MiB accounted-byte
//! bound, and deferred new list metadata matches the 65536-entry list version
//! table count. A metadata row whose body is projected in its slice flushes
//! its key deadline in the same slice instead of staging it, so inline bulk
//! TTL writes are not coupled to the slice budget. A container whose body
//! arrives in later slices keeps its deadline until the final slice. When the
//! same user key receives another metadata row in the open transaction, the
//! older deferred deadline is emitted before the new body commands and the
//! newer deadline stays deferred, so the final wire order preserves the last
//! metadata write of every key. A later deadline clear without an old value
//! still emits PERSIST when the open transaction already flushed a nonzero
//! deadline for that key. Exceeding a staging bound fails the slice explicitly
//! instead of buffering without bound.
//! `tracked_txn_byte_cnt` accounts for owned staging payloads and accounted
//! per-entry map sizes, excluding the tree node overhead of `ExpireMap`,
//! deferred list metadata and the flushed deadline set, whose accounted bytes
//! and entry counts bound them directly. The per-slice undo journal is not
//! charged to that counter either: its single-slice session lifetime and the
//! input rows it records bound it.

mod emit;
mod encode;
mod journal;
mod lifecycle;
mod list;
mod list_collect;
mod project;
mod schema;
mod service;
mod snapshot;
mod snapshot_seed;
mod txn;

use std::{
  collections::{BTreeMap, BTreeSet},
  mem::size_of,
};

use anydb_base::{DatabaseId, OrgId};
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::StreamId as QueueStreamId;
use anydb_valkey_store::{LIST_ENC_INLINE, PhysDb};
use list::ListVersionState;
use schema::{
  CMD_DEL, CMD_HDEL, CMD_HPEXPIREAT, CMD_HSET, CMD_JSON_SET, CMD_LPUSH, CMD_RPUSH, CMD_SADD,
  CMD_SELECT, CMD_SET, CMD_SETRANGE, CMD_SREM, CMD_XADD, CMD_XDEL, CMD_ZADD, CMD_ZREM, ChunkRowLi,
  ChunkRowMap, Container, ExpireMap, ExpireOp, FIELD_TOKEN, JSON_ROOT, LIST_REBUILD_BATCH,
  ListAction, ListMeta, MAX_JSON_DOC_CACHE_BYTE_CNT, MAX_JSON_DOC_CACHE_CNT, MAX_LIST_VERSION_CNT,
  MAX_PENDING_LIST_VERSION_CNT, MAX_TXN_EXPIRE_BYTE_CNT, MAX_TXN_JSON_BYTE_CNT,
  MAX_TXN_JSON_CHUNK_CNT, MAX_TXN_JSON_DOC_CNT, MAX_TXN_JSON_MEMBER_CNT, MAX_TXN_JSON_META_CNT,
  MAX_TXN_LIST_META_CNT, MAX_TXN_PENDING_BYTE_CNT, MAX_TXN_PENDING_ROW_CNT, ONE_TOKEN,
  STRING_CHUNKED_ENCODING, STRING_INLINE_ENCODING, UndoJournal,
};
pub use service::OutboundPlane;
pub use snapshot::{SNAPSHOT_PAGE_CNT, StoreSnapshotCursor};
use snapshot_seed::SeedConsumer;
use txn::{JsonDocCache, PendingRef, TxnJsonState};

use crate::projection::DECIMAL_TEXT_MAX;

/// Configuration of one outbound CDC projector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutboundCfg {
  /// Org exported by the stream.
  pub org_id: OrgId,
  /// Logical database reported to the replica by `SELECT`.
  pub db_id: DatabaseId,
  /// Physical database whose rows the stream exports.
  pub phys_db: PhysDb,
  /// RESP dialect of the emitted frames.
  pub version: RespVersion,
}

impl OutboundCfg {
  /// Builds one projector configuration.
  #[inline]
  #[must_use]
  pub const fn new(
    org_id: OrgId,
    db_id: DatabaseId,
    phys_db: PhysDb,
    version: RespVersion,
  ) -> Self {
    Self {
      org_id,
      db_id,
      phys_db,
      version,
    }
  }
}

/// Projects ordered CDC rows into canonical Valkey write commands.
///
/// Metadata rows become `DEL` plus the inline body of the container; versioned
/// sub-rows resolve their user key through metadata seen earlier in this
/// stream or in the current batch. Rows from another org, another database,
/// another engine or a replica origin are dropped before they reach the wire.
#[derive(Debug, Clone)]
pub struct ValkeyCdcEncoder {
  cfg: OutboundCfg,
  selected: bool,
  offset: u64,
  container_map: BTreeMap<u64, Container>,
  version_by_key: BTreeMap<Vec<u8>, u64>,
  /// Version of every key before each metadata row of the current batch.
  prior_version: BTreeMap<(Vec<u8>, u64), u64>,
  /// Versions whose metadata row disappeared; their trailing rows are stale.
  retired_version: BTreeSet<u64>,
  /// Segment descriptors keyed by main version and anchor bytes.
  segment_map: BTreeMap<(u64, [u8; 16]), u64>,
  /// Segment versions owned by one main stream version.
  segment_version_li: BTreeMap<u64, Vec<u64>>,
  /// Last logical trim floor observed for one stream key.
  stream_floor: BTreeMap<Vec<u8>, QueueStreamId>,
  /// Segment descriptors retired in the current batch after row projection.
  pending_segment_drop: Vec<(u64, [u8; 16])>,
  /// Accumulated chunk content and state of every external list version.
  ///
  /// Each live version holds one shared immutable element sequence per chunk,
  /// so retained bytes stay bounded by the live list content of the exported
  /// scope rather than by snapshot or rebuild copies. Retired versions drop
  /// their state immediately.
  list_version_map: BTreeMap<u64, ListVersionState>,
  /// Versions whose list chunk rows are projected by the list state machine.
  batch_list_version: BTreeSet<u64>,
  /// List commands decided for the current batch.
  batch_list_action: BTreeMap<u64, ListAction>,
  /// Reversible state mutations of the current projection session.
  journal: UndoJournal,
  /// Whether one projection session currently records undo entries.
  session_active: bool,
  /// Selected flag before the current session.
  session_selected: bool,
  /// Emitted offset before the current session.
  session_offset: u64,
  /// Highest commit watermark already projected by this encoder.
  processed_ts: u64,
  /// Snapshot list event cursor owned by this encoder.
  seed_consumer: SeedConsumer,
  /// Snapshot JSON row event cursor owned by this encoder.
  json_seed_consumer: SeedConsumer,
  /// Watermark saved at the start of the current session.
  session_processed_ts: u64,
  /// Snapshot list consumer saved at the start of the current session.
  session_seed_consumer: SeedConsumer,
  /// Snapshot JSON consumer saved at the start of the current session.
  session_json_seed_consumer: SeedConsumer,
  /// Whether a partial transaction is open across CDC slices.
  txn_open: bool,
  /// Whether a partial transaction was open when the session started.
  session_txn_open: bool,
  /// Key deadlines deferred until the open transaction completes.
  txn_expire_map: ExpireMap,
  /// Accounted bytes retained by deferred key deadlines.
  txn_expire_byte_cnt: usize,
  /// User keys whose latest flushed deadline in the open transaction is nonzero.
  txn_flushed_expire: BTreeSet<Vec<u8>>,
  /// Accounted bytes retained by flushed key deadlines.
  txn_flushed_expire_byte_cnt: usize,
  /// Orphan sub-rows waiting for their container metadata.
  txn_pending_row_li: Vec<PendingRef>,
  /// Owned bytes retained by the orphan sub-row queue.
  txn_pending_byte_cnt: usize,
  /// Chunked JSON documents spanning transaction slices.
  txn_json_map: BTreeMap<u64, TxnJsonState>,
  /// Owned bytes retained by the open chunked JSON documents.
  txn_json_byte_cnt: usize,
  /// Cached row baselines of live object-layout JSON versions.
  json_doc_map: BTreeMap<u64, JsonDocCache>,
  /// Accounted bytes retained by the cached JSON row baselines.
  json_doc_byte_cnt: usize,
  /// Newly published list versions awaiting transaction completion.
  txn_new_list_meta: BTreeMap<u64, ListMeta>,
}

impl ValkeyCdcEncoder {
  /// Builds a projector bound to one org and database.
  #[must_use]
  pub fn new(cfg: OutboundCfg) -> Self {
    Self {
      cfg,
      selected: false,
      offset: 0,
      container_map: BTreeMap::new(),
      version_by_key: BTreeMap::new(),
      prior_version: BTreeMap::new(),
      retired_version: BTreeSet::new(),
      segment_map: BTreeMap::new(),
      segment_version_li: BTreeMap::new(),
      stream_floor: BTreeMap::new(),
      pending_segment_drop: Vec::new(),
      list_version_map: BTreeMap::new(),
      batch_list_version: BTreeSet::new(),
      batch_list_action: BTreeMap::new(),
      journal: Vec::new(),
      session_active: false,
      session_selected: false,
      session_offset: 0,
      processed_ts: 0,
      seed_consumer: SeedConsumer::default(),
      json_seed_consumer: SeedConsumer::default(),
      session_processed_ts: 0,
      session_seed_consumer: SeedConsumer::default(),
      session_json_seed_consumer: SeedConsumer::default(),
      txn_open: false,
      session_txn_open: false,
      txn_expire_map: BTreeMap::new(),
      txn_expire_byte_cnt: 0,
      txn_flushed_expire: BTreeSet::new(),
      txn_flushed_expire_byte_cnt: 0,
      txn_pending_row_li: Vec::new(),
      txn_pending_byte_cnt: 0,
      txn_json_map: BTreeMap::new(),
      txn_json_byte_cnt: 0,
      json_doc_map: BTreeMap::new(),
      json_doc_byte_cnt: 0,
      txn_new_list_meta: BTreeMap::new(),
    }
  }

  /// Explicit byte bound of the orphan sub-row staging queue.
  pub const TXN_PENDING_BYTE_MAX: usize = MAX_TXN_PENDING_BYTE_CNT;
  /// Explicit byte bound of one chunked JSON body spanning slices.
  pub const TXN_JSON_BYTE_MAX: usize = MAX_TXN_JSON_BYTE_CNT;
  /// Explicit accounted byte bound of deferred key deadlines spanning slices.
  pub const TXN_EXPIRE_BYTE_MAX: usize = MAX_TXN_EXPIRE_BYTE_CNT;
  /// Explicit count bound of new list metadata entries spanning slices.
  pub const TXN_LIST_META_MAX: usize = MAX_TXN_LIST_META_CNT;

  /// Accounted bytes currently retained by open transaction staging.
  #[inline]
  #[must_use]
  pub fn tracked_txn_byte_cnt(&self) -> usize {
    self
      .txn_pending_byte_cnt
      .saturating_add(self.txn_json_byte_cnt)
      .saturating_add(self.txn_expire_byte_cnt)
      .saturating_add(self.txn_flushed_expire_byte_cnt)
      .saturating_add(
        self
          .txn_new_list_meta
          .len()
          .saturating_mul(size_of::<(u64, ListMeta)>()),
      )
  }

  /// Emitted replication byte offset.
  #[inline]
  #[must_use]
  pub const fn offset(&self) -> u64 {
    self.offset
  }

  /// Whether `SELECT` was already emitted on this stream.
  #[inline]
  #[must_use]
  pub const fn is_selected(&self) -> bool {
    self.selected
  }
}
