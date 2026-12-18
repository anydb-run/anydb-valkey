//! Cooperative async host bridge for `redis.call` and friends.
//!
//! The VM owns one concrete host, never a trait object, and stays `!Send` with
//! the rest of the runtime. Every script suspends at a [`HostCall`] while the
//! engine awaits the storage command, then resumes the exact register window
//! that issued it.

use core::future::Future;

use anydb_valkey_proto::RespVersion;

use crate::{Result, value::LuaValue};

/// One command suspended on the async host.
#[derive(Debug)]
pub struct HostCall {
  /// Uppercased command name bytes.
  pub cmd: Vec<u8>,
  /// Command arguments in Lua form.
  pub arg_li: Vec<LuaValue>,
  /// Whether the script used `redis.pcall`.
  pub is_pcall: bool,
  /// Destination register of the call result.
  pub dst: u32,
  /// Result count operand of the call instruction.
  pub retc: u32,
}

/// Host services exposed to a Lua script.
pub trait LuaHost {
  /// Runs one command and propagates its error to the script.
  fn call(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_;
  /// Runs one command and returns its error as a Lua value.
  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_;
  /// Records one script log line.
  fn log(&mut self, level: i32, msg: &[u8]);
  /// Updates the active RESP dialect requested by `redis.setresp` / `server.setresp`.
  fn set_resp(&mut self, _version: RespVersion) {}
}
