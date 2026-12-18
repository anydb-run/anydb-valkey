//! Shared host double, async driver, and script helpers for the Lua VM integration tests.

use core::future::{Future, ready};

use anydb_valkey_lua::{Error, LuaHost, LuaTable, LuaValue, LuaVm, Result};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

/// Host that rejects every `redis.call` and `redis.pcall`.
pub struct NullHost;

impl LuaHost for NullHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    ready(Err(Error::Runtime("redis.call is not available")))
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    ready(Err(Error::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

/// Builds one VM backed by [`NullHost`].
pub fn new_vm() -> LuaVm<NullHost> {
  LuaVm::with_host(NullHost)
}

/// Drives one VM future on the deterministic hio mock runtime.
pub fn block_on<F: Future>(future: F) -> F::Output {
  MockRuntime::new().expect("mock runtime").block_on(future)
}

/// Creates an abort source together with one token bound to it.
pub fn abort() -> (AbortSource, AbortToken) {
  let source = AbortSource::new();
  let token = source.token();
  (source, token)
}

/// Evaluates one script in a fresh VM and panics with the Lua error text.
pub fn eval(src: &str) -> LuaValue {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  block_on(vm.eval(src.as_bytes(), &abort))
    .unwrap_or_else(|err| panic!("eval failed: {err}\n{src}"))
}

/// Evaluates one script in a fresh VM and expects a numeric result.
pub fn number(src: &str) -> f64 {
  match eval(src) {
    LuaValue::Number(raw) => raw,
    other => panic!("expected number, got {other:?}"),
  }
}

/// Evaluates one script in a fresh VM and expects a string result.
pub fn text(src: &str) -> Box<[u8]> {
  match eval(src) {
    LuaValue::Str(raw) => raw,
    other => panic!("expected string, got {other:?}"),
  }
}

/// Wraps a list of script values in a Lua table sequence.
pub fn array(item_li: Vec<LuaValue>) -> LuaValue {
  LuaValue::Table(Box::new(LuaTable::from_array(item_li)))
}
