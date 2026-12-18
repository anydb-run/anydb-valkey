use anydb_valkey_lua::LuaValue;
use hio_sync::AbortSource;

use crate::support::{block_on, eval, new_vm, text};

#[test]
fn pcall_returns_status_and_values() {
  let out = text(
    "local ok, a, b = pcall(function() return 1, 2 end) return tostring(ok) .. ':' .. a .. ':' .. b",
  );
  assert_eq!(out, Box::from(b"true:1:2".as_slice()));
  let out = text(
    "local ok, err = pcall(function() error('boom') end) return tostring(ok) .. ':' .. type(err)",
  );
  assert_eq!(out, Box::from(b"false:string".as_slice()));
  assert_eq!(
    text("local ok = pcall(function() local x = nil return x.y end) return tostring(ok)"),
    Box::from(b"false".as_slice())
  );
}

#[test]
fn xpcall_runs_the_handler() {
  let out = text(
    "local ok, msg = xpcall(function() error('boom') end, function(e) return 'handled' end) return tostring(ok) .. ':' .. msg",
  );
  assert_eq!(out, Box::from(b"false:handled".as_slice()));
  let out = text(
    "local ok, v = xpcall(function(a) return a * 2 end, tostring, 21) return tostring(ok) .. ':' .. v",
  );
  assert_eq!(out, Box::from(b"true:42".as_slice()));
}

#[test]
fn assert_and_error_propagate() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(block_on(vm.eval(b"assert(false, 'nope')", &abort)).is_err());
  assert!(block_on(vm.eval(b"error('bad')", &abort)).is_err());
  let value = eval("assert(true, 'unused') return 42");
  assert_eq!(value, LuaValue::Number(42.0));
}

#[test]
fn pcall_catches_nested_metamethod_errors() {
  let out = text(
    "local t = setmetatable({}, {__index = function() error('meta') end}) local ok, err = pcall(function() return t.x end) return tostring(ok) .. ':' .. type(err)",
  );
  assert_eq!(out, Box::from(b"false:string".as_slice()));
}

#[test]
fn pcall_inside_a_metamethod_catches_its_own_error() {
  let out = text(
    "local t = setmetatable({}, {__index = function() \
       local ok, err = pcall(function() error('inner') end) \
       return tostring(ok) .. ':' .. type(err) end}) \
     return t.x",
  );
  assert_eq!(out, Box::from(b"false:string".as_slice()));
  let out = text(
    "local t = setmetatable({}, {__tostring = function() \
       local ok = pcall(function() error('inner') end) \
       return 'ok=' .. tostring(ok) end}) \
     return tostring(t)",
  );
  assert_eq!(out, Box::from(b"ok=false".as_slice()));
}

#[test]
fn pcall_inside_a_sort_comparator_catches_its_own_error() {
  let out = text(
    "local li = {3, 1, 2} \
     local caught = true \
     table.sort(li, function(a, b) \
       caught = pcall(function() error('cmp') end) \
       return a < b end) \
     return tostring(caught) .. ':' .. li[1] .. li[2] .. li[3]",
  );
  assert_eq!(out, Box::from(b"false:123".as_slice()));
}

#[test]
fn nested_pcall_over_xpcall_keeps_the_handler_result() {
  let out = text(
    "local ok, inner, msg = pcall(xpcall, function() error('boom') end, \
       function() return 'handled' end) \
     return tostring(ok) .. ':' .. tostring(inner) .. ':' .. msg",
  );
  assert_eq!(out, Box::from(b"true:false:handled".as_slice()));
  let out = text(
    "local ok, err = pcall(xpcall, function() error('boom') end, 42) \
     return tostring(ok) .. ':' .. type(err)",
  );
  assert_eq!(out, Box::from(b"false:string".as_slice()));
}

#[test]
fn runtime_errors_are_errors() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(block_on(vm.eval(b"local x = nil return x.y", &abort)).is_err());
  assert!(block_on(vm.eval(b"return 1 + {}", &abort)).is_err());
  assert!(block_on(vm.eval(b"return 'a' < 1", &abort)).is_err());
}

#[test]
fn pcall_preserves_non_string_error_values() {
  let out = text(
    "local ok, e = pcall(function() error({code = 7}) end) return tostring(ok) .. ':' .. type(e) .. ':' .. e.code",
  );
  assert_eq!(out, Box::from(b"false:table:7".as_slice()));
  let out = text(
    "local ok, e = pcall(function() error(42) end) return tostring(ok) .. ':' .. type(e) .. ':' .. e",
  );
  assert_eq!(out, Box::from(b"false:number:42".as_slice()));
  let out = text(
    "local ok, e = xpcall(function() error({code = 9}) end, function(v) return type(v) .. v.code end) return tostring(ok) .. ':' .. e",
  );
  assert_eq!(out, Box::from(b"false:table9".as_slice()));
}
