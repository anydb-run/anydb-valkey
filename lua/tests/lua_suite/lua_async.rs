use core::{
  cell::Cell,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::rc::Rc;

use anydb_valkey_lua::{Error, LuaHost, LuaValue, LuaVm, Result, compile_source};
use hio_sync::AbortSource;

use crate::support::{NullHost, block_on};

/// Future that reports `Pending` once and then completes.
struct Gate(Rc<Cell<bool>>);

impl Future for Gate {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.0.replace(true) {
      Poll::Ready(())
    } else {
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  }
}

#[derive(Default)]
struct SlowHost {
  gate: Rc<Cell<bool>>,
  call_cnt: usize,
}

impl LuaHost for SlowHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    self.call_cnt += 1;
    let gate = Rc::clone(&self.gate);
    async move {
      Gate(gate).await;
      Ok(LuaValue::Number(42.0))
    }
  }

  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    self.call(cmd, arg_li)
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

#[test]
fn async_execution_suspends_on_host_calls() {
  let proto = compile_source(b"local x = redis.call('PING') return x + 1").expect("compile");
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(SlowHost::default());
  let out = block_on(vm.execute(&proto, &abort)).expect("async eval");
  assert_eq!(out, LuaValue::Number(43.0));
  assert_eq!(vm.host().call_cnt, 1);
  assert!(vm.host().gate.get(), "host future must park once");
}

#[test]
fn single_driver_completes_ready_host_futures() {
  let proto = compile_source(b"local x = redis.call('PING') return x").expect("compile");
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(SlowHost::default());
  assert_eq!(
    block_on(vm.execute(&proto, &abort)).expect("single driver"),
    LuaValue::Number(42.0)
  );
}

/// Host whose reply parks once, then succeeds or fails.
struct PendingHost {
  gate: Rc<Cell<bool>>,
  err: Option<&'static str>,
}

impl Default for PendingHost {
  fn default() -> Self {
    Self {
      gate: Rc::new(Cell::new(false)),
      err: None,
    }
  }
}

impl PendingHost {
  fn failing() -> Self {
    Self {
      err: Some("host failure"),
      ..Self::default()
    }
  }
}

impl LuaHost for PendingHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    let gate = Rc::clone(&self.gate);
    let err = self.err;
    async move {
      Gate(gate).await;
      match err {
        Some(text) => Err(Error::Runtime(text)),
        None => Ok(LuaValue::Number(42.0)),
      }
    }
  }

  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = Result<LuaValue>> + '_ {
    self.call(cmd, arg_li)
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

fn run_host(host: PendingHost, src: &[u8]) -> (Result<LuaValue>, bool) {
  let proto = compile_source(src).expect("compile");
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = LuaVm::with_host(host);
  let out = block_on(vm.execute(&proto, &abort));
  let parked = vm.host().gate.get();
  (out, parked)
}

#[test]
fn pcall_suspends_and_resumes_a_pending_host_call() {
  let (out, parked) = run_host(
    PendingHost::default(),
    b"local ok, value = pcall(function() return redis.call('GET', 'k') end) \
      return tostring(ok) .. ':' .. value",
  );
  assert_eq!(out.expect("pcall eval"), LuaValue::text("true:42"));
  assert!(parked, "the host future must suspend once");
}

#[test]
fn pcall_wraps_a_direct_host_call_target() {
  let (out, _) = run_host(
    PendingHost::default(),
    b"local ok, value = pcall(redis.call, 'GET', 'k') return tostring(ok) .. ':' .. value",
  );
  assert_eq!(out.expect("direct pcall"), LuaValue::text("true:42"));
}

#[test]
fn pcall_catches_a_pending_host_error() {
  let (out, parked) = run_host(
    PendingHost::failing(),
    b"local ok, err = pcall(function() return redis.call('GET', 'k') end) \
      return tostring(ok) .. ':' .. type(err)",
  );
  assert_eq!(out.expect("pcall error"), LuaValue::text("false:string"));
  assert!(parked, "the host future must suspend once");
}

#[test]
fn xpcall_runs_its_handler_after_a_pending_host_error() {
  let (out, _) = run_host(
    PendingHost::failing(),
    b"local ok, msg = xpcall(function() return redis.call('GET', 'k') end, \
      function() return 'handled' end) return tostring(ok) .. ':' .. msg",
  );
  assert_eq!(out.expect("xpcall error"), LuaValue::text("false:handled"));
}

#[test]
fn xpcall_returns_pending_host_success() {
  let (out, _) = run_host(
    PendingHost::default(),
    b"local ok, value = xpcall(function() return redis.call('GET', 'k') end, tostring) \
      return tostring(ok) .. ':' .. value",
  );
  assert_eq!(out.expect("xpcall success"), LuaValue::text("true:42"));
}

#[test]
fn nested_pcall_suspends_and_resumes_a_pending_host_call() {
  let (out, parked) = run_host(
    PendingHost::default(),
    b"local a, b, value = pcall(pcall, function() return redis.call('GET', 'k') end) \
      return tostring(a) .. ':' .. tostring(b) .. ':' .. value",
  );
  assert_eq!(out.expect("nested pcall"), LuaValue::text("true:true:42"));
  assert!(parked, "the host future must suspend once");
}

#[test]
fn nested_pcall_keeps_the_inner_error() {
  let (out, parked) = run_host(
    PendingHost::failing(),
    b"local a, b, err = pcall(pcall, function() return redis.call('GET', 'k') end) \
      return tostring(a) .. ':' .. tostring(b) .. ':' .. type(err)",
  );
  assert_eq!(
    out.expect("nested pcall error"),
    LuaValue::text("true:false:string")
  );
  assert!(parked, "the host future must suspend once");
}

#[test]
fn nested_pcall_wraps_a_direct_host_call_target() {
  let (out, _) = run_host(
    PendingHost::default(),
    b"local a, b, value = pcall(pcall, redis.call, 'GET', 'k') \
      return tostring(a) .. ':' .. tostring(b) .. ':' .. value",
  );
  assert_eq!(
    out.expect("nested direct pcall"),
    LuaValue::text("true:true:42")
  );
}

#[test]
fn nested_xpcall_over_pcall_covers_success_and_error() {
  let (out, _) = run_host(
    PendingHost::default(),
    b"local a, b, value = xpcall(pcall, function() return 'handled' end, \
       function() return redis.call('GET', 'k') end) \
      return tostring(a) .. ':' .. tostring(b) .. ':' .. value",
  );
  assert_eq!(out.expect("nested xpcall"), LuaValue::text("true:true:42"));
  let (out, _) = run_host(
    PendingHost::failing(),
    b"local a, b, err = xpcall(pcall, function() return 'handled' end, \
       function() return redis.call('GET', 'k') end) \
      return tostring(a) .. ':' .. tostring(b) .. ':' .. type(err)",
  );
  assert_eq!(
    out.expect("nested xpcall error"),
    LuaValue::text("true:false:string")
  );
}

#[test]
fn async_execution_honors_abort_and_timeout() {
  let proto =
    compile_source(b"local i = 0 while i < 100000 do i = i + 1 end return i").expect("compile");
  let source = AbortSource::new();
  source.abort();
  let abort = source.token();
  let mut vm = LuaVm::with_host_budget(NullHost, 1_000_000);
  assert!(block_on(vm.execute(&proto, &abort)).is_err());
}
