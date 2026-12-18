use anydb_valkey_lua::Error;
use hio_sync::AbortSource;

use crate::support::{block_on, new_vm, number, text};

#[test]
fn index_and_newindex_metamethods() {
  assert_eq!(
    text("local t = setmetatable({}, {__index = function(_, k) return k .. '!' end}) return t.x"),
    Box::from(b"x!".as_slice())
  );
  assert_eq!(
    number("local base = {v = 4} local t = setmetatable({}, {__index = base}) return t.v"),
    4.0
  );
  assert_eq!(
    number(
      "local t = setmetatable({}, {__newindex = function(t, k, v) rawset(t, k, v * 2) end}) t.x = 5 return t.x"
    ),
    10.0
  );
  assert_eq!(
    number("local dst = {} local t = setmetatable({}, {__newindex = dst}) t.x = 7 return dst.x"),
    7.0
  );
}

#[test]
fn call_and_arithmetic_metamethods() {
  assert_eq!(
    number(
      "local t = setmetatable({v = 3}, {__call = function(self, a) return self.v + a end}) return t(4)"
    ),
    7.0
  );
  assert_eq!(
    number(
      "local mt = {__add = function(a, b) return a.v + b.v end, __sub = function(a, b) return a.v - b.v end} local a = setmetatable({v = 8}, mt) local b = setmetatable({v = 3}, mt) return a + b"
    ),
    11.0
  );
  assert_eq!(
    number(
      "local mt = {__sub = function(a, b) return a.v - b.v end} local a = setmetatable({v = 8}, mt) local b = setmetatable({v = 3}, mt) return a - b"
    ),
    5.0
  );
  assert_eq!(
    number(
      "local mt = {__mul = function(a, b) return a.v * b.v end} local a = setmetatable({v = 2}, mt) local b = setmetatable({v = 5}, mt) return a * b"
    ),
    10.0
  );
  assert_eq!(
    number("local mt = {__unm = function(a) return -a.v end} return -setmetatable({v = 6}, mt)"),
    -6.0
  );
}

#[test]
fn comparison_concat_len_and_tostring() {
  assert_eq!(
    number(
      "local mt = {__lt = function(a, b) return a.v < b.v end} local a = setmetatable({v = 1}, mt) local b = setmetatable({v = 2}, mt) return a < b and 1 or 0"
    ),
    1.0
  );
  assert_eq!(
    number(
      "local mt = {__le = function(a, b) return a.v <= b.v end} local a = setmetatable({v = 2}, mt) local b = setmetatable({v = 2}, mt) return a <= b and 1 or 0"
    ),
    1.0
  );
  assert_eq!(
    number(
      "local mt = {__eq = function(a, b) return a.v == b.v end} local a = setmetatable({v = 3}, mt) local b = setmetatable({v = 3}, mt) return a == b and 1 or 0"
    ),
    1.0
  );
  assert_eq!(
    text("local t = setmetatable({}, {__concat = function() return 'cat' end}) return t .. 'x'"),
    Box::from(b"cat".as_slice())
  );
  assert_eq!(
    number("local t = setmetatable({}, {__len = function() return 9 end}) return #t"),
    9.0
  );
  assert_eq!(
    text(
      "local t = setmetatable({}, {__tostring = function() return 'shown' end}) return tostring(t)"
    ),
    Box::from(b"shown".as_slice())
  );
}

#[test]
fn raw_operations_bypass_metamethods() {
  assert_eq!(
    number(
      "local t = setmetatable({}, {__index = function() return 5 end}) return rawget(t, 'x') == nil and 1 or 0"
    ),
    1.0
  );
  assert_eq!(
    number("local t = setmetatable({}, {__len = function() return 9 end}) return rawlen(t)"),
    0.0
  );
}

#[test]
fn string_library_through_string_metatable() {
  assert_eq!(text("return ('abc'):upper()"), Box::from(b"ABC".as_slice()));
  assert_eq!(text("return ('ABC'):lower()"), Box::from(b"abc".as_slice()));
  assert_eq!(
    text("return string.sub('abcdef', 2, 4)"),
    Box::from(b"bcd".as_slice())
  );
  assert_eq!(
    text("return string.rep('ab', 3)"),
    Box::from(b"ababab".as_slice())
  );
  assert_eq!(
    text("return string.format('%s:%d:%.1f', 'x', 7, 2.5)"),
    Box::from(b"x:7:2.5".as_slice())
  );
}

#[test]
fn newindex_cycles_stop_with_a_runtime_error() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  let err = block_on(vm.eval(
    b"local t = {} setmetatable(t, {__newindex = t}) t.x = 1",
    &abort,
  ))
  .expect_err("a __newindex cycle must not recurse");
  assert!(matches!(err, Error::Runtime(_)));
}

#[test]
fn call_cycles_stop_with_a_runtime_error() {
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  let err = block_on(vm.eval(b"local t = {} setmetatable(t, {__call = t}) t()", &abort))
    .expect_err("a __call cycle must not recurse");
  assert!(matches!(err, Error::Runtime(_)));
}

#[test]
fn equality_requires_the_same_handler_on_both_operands() {
  assert_eq!(
    number(
      "local mt = {__eq = function() return true end} local a = setmetatable({}, mt) return a == {} and 1 or 0"
    ),
    0.0
  );
  assert_eq!(
    number(
      "local mt = {__eq = function() return true end} local a = setmetatable({}, mt) local b = setmetatable({}, mt) return a == b and 1 or 0"
    ),
    1.0
  );
}
