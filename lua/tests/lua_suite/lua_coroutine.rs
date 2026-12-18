use hio_sync::AbortSource;

use crate::support::{block_on, new_vm, text};

#[test]
fn yield_and_resume_round_trip() {
  let out = text(
    "local co = coroutine.create(function(a) local b = coroutine.yield(a + 1) return b * 2 end) \
     local ok1, v1 = coroutine.resume(co, 5) \
     local ok2, v2 = coroutine.resume(co, 10) \
     return tostring(ok1) .. ':' .. v1 .. ':' .. tostring(ok2) .. ':' .. v2 .. ':' .. coroutine.status(co)",
  );
  assert_eq!(out, Box::from(b"true:6:true:20:dead".as_slice()));
}

#[test]
fn status_transitions_and_dead_resume() {
  let out = text(
    "local co = coroutine.create(function() coroutine.yield() end) \
     local a = coroutine.status(co) \
     coroutine.resume(co) \
     local b = coroutine.status(co) \
     local ok, _ = coroutine.resume(co) \
     local c = coroutine.status(co) \
     local again = coroutine.resume(co) \
     return a .. ':' .. b .. ':' .. c .. ':' .. tostring(again)",
  );
  assert_eq!(out, Box::from(b"suspended:suspended:dead:false".as_slice()));
}

#[test]
fn errors_inside_a_coroutine_are_reported() {
  let out = text(
    "local co = coroutine.create(function() error('inside') end) \
     local ok, err = coroutine.resume(co) \
     return tostring(ok) .. ':' .. type(err) .. ':' .. coroutine.status(co)",
  );
  assert_eq!(out, Box::from(b"false:string:dead".as_slice()));
}

#[test]
fn nested_yield_values() {
  let out = text(
    "local co = coroutine.create(function() \
       local a, b = coroutine.yield(1, 2) \
       return a + b \
     end) \
     local _, x, y = coroutine.resume(co) \
     local _, z = coroutine.resume(co, 10, 20) \
     return x .. ':' .. y .. ':' .. z",
  );
  assert_eq!(out, Box::from(b"1:2:30".as_slice()));
}

#[test]
fn create_requires_a_function() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(block_on(vm.eval(b"return coroutine.create(1)", &abort)).is_err());
}

#[test]
fn self_status_is_running() {
  let out = text(
    "local co co = coroutine.create(function() return coroutine.status(co) end) \
     local _, s = coroutine.resume(co) return s",
  );
  assert_eq!(out, Box::from(b"running".as_slice()));
}

#[test]
fn self_resume_is_rejected_instead_of_panicking() {
  let out = text(
    "local co co = coroutine.create(function() local ok = coroutine.resume(co) return tostring(ok) end) \
     local _, s = coroutine.resume(co) return s",
  );
  assert_eq!(out, Box::from(b"false".as_slice()));
}

#[test]
fn native_entry_errors_return_false_and_kill_the_coroutine() {
  let out = text(
    "local co = coroutine.create(error) \
     local ok, err = coroutine.resume(co) \
     return tostring(ok) .. ':' .. coroutine.status(co) .. ':' .. tostring(err == nil)",
  );
  assert_eq!(out, Box::from(b"false:dead:true".as_slice()));
}

#[test]
fn pcall_catching_a_cross_boundary_yield_restores_running_state() {
  let out = text(
    "local co co = coroutine.create(function() \
       local ok, err = pcall(function() coroutine.yield(1) end) \
       return tostring(ok) .. ':' .. coroutine.status(co) \
     end) \
     local _, state = coroutine.resume(co) return state",
  );
  assert_eq!(out, Box::from(b"false:running".as_slice()));
}

#[test]
fn resume_without_arguments_nils_the_pending_results() {
  let out = text(
    "local co = coroutine.create(function() \
       local a, b = coroutine.yield() \
       return tostring(a) .. ':' .. tostring(b) \
     end) \
     coroutine.resume(co) \
     local _, value = coroutine.resume(co) return value",
  );
  assert_eq!(out, Box::from(b"nil:nil".as_slice()));
}

#[test]
fn running_returns_the_current_thread() {
  assert_eq!(
    text(
      "local co = coroutine.create(function() return type(coroutine.running()) end) local _, s = coroutine.resume(co) return s"
    ),
    Box::from(b"thread".as_slice())
  );
}

#[test]
fn an_enclosing_coroutine_is_normal() {
  let out = text(
    "local outer outer = coroutine.create(function() \
       local inner = coroutine.create(function() return coroutine.status(outer) end) \
       local _, s = coroutine.resume(inner) \
       return s \
     end) \
     local _, s = coroutine.resume(outer) return s",
  );
  assert_eq!(out, Box::from(b"normal".as_slice()));
}
