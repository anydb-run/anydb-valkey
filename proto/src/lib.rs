//! Valkey 9 RESP2/RESP3 wire framing.
//!
//! The crate owns the byte-level dialect only: it decodes a receive buffer into
//! borrowed [`RespFrame`] values, encodes replies into `hio_buf` buffers,
//! splits inline command lines, recognizes the core connection commands,
//! carries the generated Valkey 9.2.1 command catalogue and the official
//! error replies. Command dispatch, storage and authentication live in
//! `anydb_valkey_server`.

#![cfg_attr(docsrs, feature(doc_cfg))]

use anydb_base::EngineKind;

mod command;
mod command_table;
mod error;
mod frame;
mod inline;
mod reply;

pub use command::{
  AuthArg, AuthPair, CmdArgLi, CommandArg, CoreCmd, HelloArg, InfoArg, PingArg, SelectArg,
  SelectDb, SubArg, parse_select_db,
};
pub use command_table::{
  AclCatFlags, COMMAND_SPEC_TABLE, ChannelFlags, ChannelSpec, CmdFlags, CommandSpec, DbIdArgs,
  KeyBeginSearch, KeyFind, KeySpec, KeySpecFlags, command_spec, command_spec_sub,
};
pub use error::{Error, Result};
pub use frame::{
  CRLF, MAX_AGGREGATE_LEN, MAX_BULK_LEN, MAX_DEPTH, RespArray, RespDecoder, RespFrame, RespMap,
  RespMapEntry, RespVersion, encode, encode_vec,
};
pub use inline::{CmdArg, Request, RequestDecoder, parse_inline};
pub use reply::{
  ErrReply, put_array_len, put_attribute_len, put_bignum, put_blob_error, put_bool, put_bulk,
  put_busy, put_busygroup, put_busykey, put_double, put_err_code, put_err_msg, put_err_reply,
  put_error, put_integer, put_loading, put_map_len, put_misconf, put_noauth, put_noperm,
  put_noproto, put_null, put_ok, put_pong, put_push_len, put_queued, put_reply_frame, put_set_len,
  put_simple, put_verbatim, put_wrongtype,
};

/// Default Valkey listener port (`6379`).
pub const DEFAULT_PORT: u16 = EngineKind::Valkey.default_port();

/// Maximum inline command length accepted by the server.
pub const INLINE_MAX_BYTES: usize = 64 * 1024;
