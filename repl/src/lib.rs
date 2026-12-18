//! Valkey 9 PSYNC2 snapshot and stream replication.
//!
//! Inbound streams decode upstream commits through the shared
//! [`anydb_engine_spi::ReplSourceSpi`] contract, while outbound streams serve
//! `PSYNC2` replicas: the coordinator answers `REPLCONF`, `PSYNC`, `SYNC`,
//! `WAIT`, `WAITAOF` and `ROLE`, the RDB encoder streams a consistent MVCC
//! snapshot in bounded v10/v11/v80/v81 chunks, and the CDC projector turns
//! ordered `anydb_cdc` batches into canonical RESP write frames. The RDB
//! decoder reads such a snapshot back, [`ReplicaClient`] drives `REPLICAOF`
//! inbound, and the AOF reader and writer round-trip incremental persistence.
//! Inbound writes
//! land in the real store through [`ValkeyStoreApply`] with the anti-loop
//! `txn_source` tag, while replay rows stay in the Valkey keyspace.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod aof;
mod apply;
mod backlog;
mod barrier;
mod error;
mod inbound;
mod outbound;
mod projection;
mod psync;
mod rdb;
mod replica;
mod replid;
mod score;
mod sink;
mod source;

pub use aof::{
  AofEntry, AofReader, AofStreamEntry, AofStreamField, AofValue, AofWriter, MAX_AOF_BUFFER_BYTES,
  MAX_AOF_FRAME_BYTES,
};
pub use apply::{InboundSink, ValkeyStoreApply};
pub use backlog::{DEFAULT_BACKLOG_BYTES, ReplBacklog};
pub use barrier::{BarrierState, SnapshotBarrier};
pub use error::{Error, Result};
pub use inbound::{
  DEFAULT_ACK_INTERVAL_BYTES, EOF_MARKER_LEN, MAX_REPLICA_BUFFER_BYTES, MAX_REPLICA_FRAME_BYTES,
  MAX_REPLICA_LINE_BYTES, ReplicaAction, ReplicaAuth, ReplicaCfg, ReplicaClient, ReplicaState,
  ReplicaWrite,
};
pub use outbound::{
  OutboundCfg, OutboundPlane, SNAPSHOT_PAGE_CNT, StoreSnapshotCursor, ValkeyCdcEncoder,
};
pub use psync::{
  MAX_REPL_ARG_BYTES, MAX_REPLICA_ADDRESS_BYTES, OutboundRepl, ReplCfg, ReplReply, ReplScope,
  ReplSession, Replica, ResyncPlan, WaitAofPlan, WaitPlan,
};
pub use rdb::{
  Crc64, DEFAULT_RDB_BUFFER_BYTES, DEFAULT_RDB_CHUNK_BYTES, DEFAULT_RDB_ELEMENT_CNT,
  DEFAULT_RDB_STRING_BYTES, DUMP_CHECKSUM_LEN, DUMP_VERSION, DUMP_VERSION_LEN, DumpError,
  EXPIRY_NONE, HashField, INTSET_HEAD_LEN, LISTPACK_HEAD_LEN, RDB_CHECKSUM_LEN, RDB_MAGIC_LEN,
  RDB_OPCODE_AUX, RDB_OPCODE_EOF, RDB_OPCODE_EXPIRETIME, RDB_OPCODE_EXPIRETIME_MS, RDB_OPCODE_FREQ,
  RDB_OPCODE_FUNCTION2, RDB_OPCODE_IDLE, RDB_OPCODE_RESIZEDB, RDB_OPCODE_SELECTDB,
  RDB_OPCODE_SLOT_INFO, RDB_OPCODE_UPDATE, RDB_TYPE_HASH, RDB_TYPE_HASH_2, RDB_TYPE_HASH_LISTPACK,
  RDB_TYPE_LIST, RDB_TYPE_LIST_QUICKLIST_2, RDB_TYPE_SET, RDB_TYPE_SET_INTSET,
  RDB_TYPE_SET_LISTPACK, RDB_TYPE_STREAM_LISTPACKS_2, RDB_TYPE_STREAM_LISTPACKS_3, RDB_TYPE_STRING,
  RDB_TYPE_ZSET_2, RDB_TYPE_ZSET_LISTPACK, RdbAux, RdbCfg, RdbDecoder, RdbEntry, RdbItem, RdbLimit,
  RdbParser, RdbResize, RdbStreamer, RdbVersion, RdbWriter, SNAPSHOT_JSON_MAGIC, SnapshotBuf,
  SnapshotCursor, SnapshotEntry, SnapshotValue, StreamConsumer, StreamGroup, StreamId,
  StreamListpack, StreamPending, StreamRecord, ZSetItem, crc64, decode_dump_value, decode_snapshot,
  encode_dump_value, encode_snapshot, json_envelope, json_envelope_payload, stream_record_of,
  stream_restore_of,
};
pub use replica::{ReplicaApply, replica_connect, replicaof_run};
pub use replid::{REPL_ID_ENTROPY_LEN, ReplIdentity, is_repl_id};
pub use sink::{RespFrameBytes, ValkeyReplSink};
pub use source::{
  REPL_ID_LEN, REPL_SOURCE_TAG, ReplPos, ValkeyReplSource, pipeline_cfg, replay_key, source_tag,
};
