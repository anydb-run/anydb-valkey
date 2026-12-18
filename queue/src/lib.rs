//! Valkey 9 list, sorted-set and blocking-queue primitives.
//!
//! Every list, stream and sorted-set row is owned by `anydb_valkey_store`; this
//! crate only composes the shared store transaction, metadata and GC helpers
//! into the higher-level queue commands. Lists store bounded ordered chunks keyed
//! by a variable-length order-preserving payload and keep their length in the
//! metadata row or the AutoID length shards; streams key entries by a 16-byte
//! ordered identifier and reclaim destroyed consumer groups through the single
//! `SYS_VALKEY_GC` queue. Blocked consumers park on one-shot channels and are
//! woken through the per-core mesh inbox.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod autoid;
mod block;
mod cfg;
mod chunk;
mod engine;
mod error;
mod list;
mod list_block;
mod list_chunk_row;
mod list_dir;
mod list_edit;
mod list_ext;
mod list_lpos;
mod list_payload;
mod list_rewrite;
mod list_rewrite_gc;
mod list_rewrite_marker;
mod list_store;
mod list_trim;
mod stream;
mod stream_claim;
mod stream_entry;
mod stream_group;
mod stream_group_store;
mod stream_key;
mod stream_meta;
mod stream_read;
mod stream_segment;
mod stream_snapshot;
mod stream_state;
mod stream_trim;
mod wake;
mod zset_block;

pub use cfg::{
  DEFAULT_CHUNK_ITEM_MAX, DEFAULT_MAX_ITEM_CNT, QueueCfg, decode_i64, encode_i64,
  queue_head_seq_key, queue_seq_key,
};
pub use chunk::{ListChunk, decode_chunk, decode_inline_item_li, decode_list_chunk, encode_chunk};
pub use engine::ValkeyQueue;
pub use error::{Error, Result};
pub use list::{ListPop, ListSide};
pub use list_rewrite_gc::{
  ORPHAN_SCAN_PAGE, ORPHAN_SCAN_PAGE_MAX, ORPHAN_SCOPE_MAX, OrphanRewriteScan, orphan_rewrite_scan,
};
pub use list_rewrite_marker::{
  LIST_REWRITE_LEASE_MS, LIST_REWRITE_MARKER_LEASE_LEN, ListRewriteMarker,
  decode_list_rewrite_marker, decode_list_rewrite_marker_lease, encode_list_rewrite_marker_lease,
  list_rewrite_index_key, list_rewrite_marker_key,
};
pub use stream::{
  AddId, CONSUMER_INACTIVE_NONE, ClaimedEntry, ConsumerInfo, ConsumerPending, GroupInfo,
  GroupReadId, GroupStart, IdBound, PendingEntry, PendingRangeCfg, PendingSummary, STREAM_ID_LEN,
  StreamEntry, StreamId, StreamInfo, StreamRead, StreamReadId, TrimBy, TrimCfg, XAddCfg,
  XAutoClaimCfg, XAutoClaimOutcome, XClaimCfg, XReadCfg, XReadGroupCfg, stream_trim_floor,
};
pub use stream_segment::decode_stream_segment_version;
pub use stream_snapshot::{
  StreamRestore, StreamRestoreConsumer, StreamRestoreGroup, StreamRestorePending, StreamSnapshot,
  StreamSnapshotConsumer, StreamSnapshotGroup, StreamSnapshotPending,
};
pub use wake::{FnWake, KeyWakeHandle, KeyWakeInbox, KeyWakeMsg, NoopWake, Waiter};
pub use zset_block::{ZPair, ZSetPop, decode_score, encode_score};
