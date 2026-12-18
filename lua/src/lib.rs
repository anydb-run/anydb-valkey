//! Pure Rust, zero-C Lua 5.1 runtime for Valkey scripts.
//!
//! `anydb_valkey_lua` never links `mlua` or the C Lua interpreter. The lexer,
//! parser and register compiler are pure Rust, and a loaded script keeps its
//! source in an `hio_buf` allocation while it executes on a `!Send` frame VM
//! bounded by an instruction quota, an abort token and an optional deadline.
//!
//! Strings are raw byte slices end to end, so embedded `NUL` and non-UTF-8
//! payloads survive `KEYS`/`ARGV`, `cmsgpack`, `struct` and every return path.

#![cfg_attr(docsrs, feature(doc_cfg))]

use std::rc::Rc;

mod ast;
mod builtin;
mod compile;
mod error;
mod host;
mod lexer;
mod parser;
mod proto;
mod registry;
mod reply;
mod rt;
mod value;
mod vm;

pub use ast::{Expr, Stmt};
pub use error::{Error, Result};
pub use host::{HostCall, LuaHost};
pub use proto::{
  DEFAULT_INSTR_BUDGET, Instr, LuaProto, MAX_CALL_DEPTH, MAX_CONST, MAX_STACK, MULTI, UpDesc,
};
pub use registry::{
  CompiledLibrary, FcallArgs, FunctionInfo, FunctionRegistry, ScriptStore, bind_args,
};
pub use reply::{ScriptReply, clean_line, error_table};
pub use value::{LuaKey, LuaTable, LuaValue};
pub use vm::{ExecState, LuaVm, SharedLuaEnv};

/// Compiles one Lua 5.1 source chunk into its shared top-level prototype.
pub fn compile_source(src: &[u8]) -> Result<Rc<LuaProto>> {
  let body = parser::parse_chunk(src)?;
  compile::compile(&body).map(Rc::new)
}
