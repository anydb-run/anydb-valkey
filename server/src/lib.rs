//! Per-core Valkey 9 protocol server.
//!
//! The crate binds the Valkey front ends into the shared static-dispatch
//! contracts: [`anydb_engine_spi::EngineModuleSpi`] for module registration,
//! [`anydb_engine_spi::ProtocolServerSpi`] for the listener seam and
//! [`anydb_engine_spi::IdleSessionSpi`] for idle dehydration. The generic
//! `anydb_net::CoreServer` drives acceptance and parking.

#![cfg_attr(docsrs, feature(doc_cfg))]

mod acl;
mod auth;
mod backend;
mod backend_core;
mod bootstrap;
mod cdc_consumer;
mod cdc_handle;
pub mod cmd_table;
mod command;
mod command_acl;
mod command_acl_cmd;
mod command_acl_reply;
mod command_admin;
mod command_auth;
mod command_bitmap;
mod command_cluster;
mod command_geo_hll;
mod command_hash;
mod command_hash_ext;
mod command_json;
mod command_json_array;
mod command_key;
mod command_key_meta;
mod command_list;
mod command_lua;
mod command_management;
mod command_monitor;
mod command_other;
mod command_search;
mod command_set;
mod command_slowlog;
mod command_sort;
mod command_store;
mod command_stream;
mod command_stream_group;
mod command_string;
mod command_string_cond;
mod command_sys;
mod command_zset;
mod command_zset_more;
mod db_command;
mod error;
mod function_restore;
mod gc;
mod idle;
mod json_store;
mod key_meta;
mod login_reply;
mod lua_reply;
mod meta_acl;
pub mod meta_codec;
mod meta_kv;
mod meta_store;
mod module;
mod provision;
mod pubsub;
mod pubsub_command;
mod pubsub_hub;
mod pubsub_inbox;
mod repl_command;
mod repl_parse;
mod repl_wait;
mod reply;
mod search_hook;
mod server;
mod server_spi;
mod session;
mod session_registry;
mod squash;
mod storage_usage;
mod store_ctx;
mod tracking;
mod txn;
mod txn_command;
mod wake;
mod wire;

pub use acl::{ACL_FLAG_ALLOW, ACL_FLAG_DB, AclPolicy, RevokeStatus};
pub use anydb_valkey_queue::NoopWake;
pub use auth::{
  AclUserRecord, AdminPlane, ValkeyAclUser, ValkeyAuth, ValkeyAuthPlane, ValkeyOrgStore,
  constant_time_eq, sha256,
};
pub use backend::{TiKvClient, ValkeyBackend};
pub use bootstrap::{ValkeyBootstrapReq, bootstrap_default_valkey, seed_org_id};
pub use cdc_consumer::{
  CdcBatch, CdcDrainOutcome, CdcRow, CdcRowFeed, DATA_CDC_RANGE_LI, PhysScope, apply_cdc_batch,
  consume_cdc_row_feed, meta_cdc_range,
};
pub use cdc_handle::ValkeyCdcHandle;
pub use command::SessionControl;
pub use error::{Error, Result};
pub use gc::{ProductionGcPd, ValkeyGcReport, ValkeyReadBarrier};
pub use idle::{ValkeyConn, ValkeyIdle};
pub use module::{LISTEN_PORT, ValkeyModule};
pub use provision::ValkeyProvision;
pub use pubsub_hub::{
  MeshEvent, MeshPub, MeshTrackKind, MeshTracking, MeshTrackingBroken, ReplProg,
};
pub use pubsub_inbox::{PubSubInbox, PubSubPushHandle};
pub use server::ValkeyServer;
pub use server_spi::{ValkeyHook, core_cfg};
pub use session::ValkeySession;
pub use session_registry::ActiveSessionTable;
pub use storage_usage::{
  StorageTransitionBatch, StorageTransitionRx, StorageTransitionTx, convert_valkey_transition,
  convert_valkey_transition_li, drain_storage_transition_rx, storage_transition_channel,
};
pub use wake::{ValkeyServerMesh, ValkeyWakeMesh, ValkeyWakePeer};
pub use wire::{MAX_INLINE_LINE, MAX_PACKET_LEN};
