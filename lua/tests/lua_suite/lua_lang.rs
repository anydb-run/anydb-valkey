use anydb_valkey_lua::LuaValue;
use hio_sync::AbortSource;

use crate::support::{block_on, eval, new_vm, number};

#[test]
fn arithmetic_precedence_and_associativity() {
  assert_eq!(number("return 1 + 2 * 3"), 7.0);
  assert_eq!(number("return (1 + 2) * 3"), 9.0);
  assert_eq!(number("return 2 ^ 3 ^ 2"), 512.0);
  assert_eq!(number("return 10 - 3 - 2"), 5.0);
  assert_eq!(number("return 7 % 4"), 3.0);
  assert_eq!(number("return -2 ^ 2"), -4.0);
  assert_eq!(number("return #'hello'"), 5.0);
}

#[test]
fn strings_and_comments() {
  assert_eq!(eval("return 'a' .. 'b' .. 'c'"), LuaValue::text("abc"));
  assert_eq!(
    eval("return [[long\nstring]]"),
    LuaValue::text("long\nstring")
  );
  assert_eq!(eval("return [==[a]=]b]==]"), LuaValue::text("a]=]b"));
  assert_eq!(number("--[[ comment ]] return 0x10"), 16.0);
  assert_eq!(number("-- line\nreturn 1e2"), 100.0);
  assert_eq!(number("return .5 + 0.25"), 0.75);
  assert_eq!(number("--[==[ nested ]=] comment ]==] return 3"), 3.0);
  assert_eq!(
    eval("return [[\nfirst line]]"),
    LuaValue::text("first line")
  );
  assert_eq!(eval("return '\\65\\66'"), LuaValue::text("AB"));
}

#[test]
fn short_strings_preserve_utf8_and_byte_escapes() {
  assert_eq!(number("return \"你好\" == [[你好]] and 1 or 0"), 1.0);
  assert_eq!(eval("return '\\228\\189\\160'"), LuaValue::text("你"));
  assert_eq!(eval("return '\\[x\\]'"), LuaValue::text("[x]"));
  assert_eq!(eval("return \"a\\\nb\""), LuaValue::text("a\nb"));
  assert_eq!(eval("return \"a\\\r\nb\""), LuaValue::text("a\nb"));
  assert_eq!(eval("return \"a\\\rb\""), LuaValue::text("a\nb"));
  assert!(anydb_valkey_lua::compile_source(b"return '\\256'").is_err());
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(block_on(vm.eval(b"return \"a\rb\"", &abort)).is_err());
}

#[test]
fn large_hex_literals_parse_as_unsigned() {
  assert_eq!(
    number("return 0x8000000000000000"),
    9_223_372_036_854_775_808.0
  );
  assert_eq!(number("return 0xffffffffffffffff"), u64::MAX as f64);
  assert_eq!(
    number("return tonumber('0xffffffffffffffff')"),
    u64::MAX as f64
  );
}

#[test]
fn numeric_for_coerces_string_bounds() {
  assert_eq!(
    number("local s = 0 for i = '2', '10' do s = s + i end return s"),
    54.0
  );
  assert_eq!(
    number("local s = 0 for i = '1', '5', '2' do s = s + i end return s"),
    9.0
  );
}

#[test]
fn large_array_constructors_compile_and_build() {
  let mut src = String::from("local t = {");
  for idx in 1..=300 {
    if idx > 1 {
      src.push(',');
    }
    src.push_str(&idx.to_string());
  }
  src.push_str("} return #t * 1000 + t[300]");
  assert_eq!(number(&src), 300_300.0);

  let mut src = String::from("local function f() return 4, 5 end local t = {");
  for idx in 1..=300 {
    src.push_str(&idx.to_string());
    src.push(',');
  }
  src.push_str("f()} return #t * 1000 + t[301] * 10 + t[302]");
  assert_eq!(number(&src), 302_045.0);
}

#[test]
fn return_and_break_must_end_a_block() {
  assert!(anydb_valkey_lua::compile_source(b"do return 1 print(2) end").is_err());
  assert!(anydb_valkey_lua::compile_source(b"while true do break print(1) end").is_err());
  assert!(anydb_valkey_lua::compile_source(b"return 1 return 2").is_err());
  assert!(anydb_valkey_lua::compile_source(b"while true do break; end").is_ok());
  assert!(anydb_valkey_lua::compile_source(b"do return 1; end").is_ok());
}

#[test]
fn conditionals_and_boolean_logic() {
  assert_eq!(
    number("if false then return 1 elseif true then return 2 else return 3 end"),
    2.0
  );
  assert_eq!(number("return nil or 4"), 4.0);
  assert_eq!(number("return 5 and 6"), 6.0);
  assert_eq!(number("return not nil and 7"), 7.0);
  assert_eq!(
    number("return 1 < 2 and 2 <= 2 and 3 > 2 and 4 >= 4 and 1 ~= 2 and 1 == 1 and 1"),
    1.0
  );
}

#[test]
fn while_repeat_and_break() {
  assert_eq!(
    number("local i, s = 0, 0 while i < 5 do i = i + 1 s = s + i end return s"),
    15.0
  );
  assert_eq!(
    number("local i, s = 0, 0 repeat i = i + 1 s = s + i until i >= 3 return s"),
    6.0
  );
  assert_eq!(
    number(
      "local i, s = 0, 0 while true do i = i + 1 if i > 3 then break end s = s + i end return s"
    ),
    6.0
  );
}

#[test]
fn numeric_for_and_generic_for() {
  assert_eq!(
    number("local s = 0 for i = 1, 5 do s = s + i end return s"),
    15.0
  );
  assert_eq!(
    number("local s = 0 for i = 5, 1, -1 do s = s + i end return s"),
    15.0
  );
  assert_eq!(
    number("local s = 0 for _, v in ipairs({1, 2, 3}) do s = s + v end return s"),
    6.0
  );
  assert_eq!(
    number("local s = 0 for k, v in pairs({a = 1, b = 2}) do s = s + v end return s"),
    3.0
  );
}

#[test]
fn functions_varargs_and_multi_return() {
  assert_eq!(
    number("local function add(a, b) return a + b end return add(2, 3)"),
    5.0
  );
  assert_eq!(
    number("local function pick(...) return select('#', ...) end return pick(1, nil, 3)"),
    3.0
  );
  assert_eq!(
    number("local function swap(a, b) return b, a end local x, y = swap(1, 2) return x * 10 + y"),
    21.0
  );
  assert_eq!(
    number("local t = {1, 2, 3} local a, b = unpack(t) return a * 10 + b"),
    12.0
  );
}

#[test]
fn tables_and_indexing() {
  assert_eq!(number("local t = {a = 2, b = 3} return t.a + t['b']"), 5.0);
  assert_eq!(number("local t = {1, 2, 3} return #t + t[2]"), 5.0);
  assert_eq!(
    number("local t = {} t.x = 4 t[2] = 5 return t.x + t[2]"),
    9.0
  );
  assert_eq!(
    number("local t = {f = function(self, n) return self.v + n end, v = 10} return t:f(5)"),
    15.0
  );
}

#[test]
fn recursive_fibonacci() {
  assert_eq!(
    number(
      "local function fib(n) if n < 2 then return n end return fib(n - 1) + fib(n - 2) end return fib(12)"
    ),
    144.0
  );
}

#[test]
fn closures_capture_upvalues() {
  assert_eq!(
    number(
      "local function counter() local n = 0 return function() n = n + 1 return n end end local c = counter() c() c() return c()"
    ),
    3.0
  );
  assert_eq!(
    number("local n = 1 local f = function() return n end n = 7 return f()"),
    7.0
  );
  assert_eq!(
    number(
      "local t = {} for i = 1, 3 do t[i] = function() return i end end return t[1]() * 100 + t[3]()"
    ),
    103.0
  );
}

#[test]
fn method_and_function_declaration() {
  assert_eq!(
    number("local obj = {v = 4} function obj:get() return self.v end return obj:get()"),
    4.0
  );
  assert_eq!(
    number("local ns = {} function ns.add(a, b) return a + b end return ns.add(3, 4)"),
    7.0
  );
}

#[test]
fn multiple_assignment_and_swap() {
  assert_eq!(
    number("local a, b = 1, 2 a, b = b, a return a * 10 + b"),
    21.0
  );
  assert_eq!(number("local a, b, c = 1 return a + 10"), 11.0);
}

#[test]
fn upvalues_close_on_scope_exit() {
  assert_eq!(
    number(
      "local t = {} for i = 1, 3 do local x = i t[i] = function() return x end end return t[1]() * 100 + t[3]()"
    ),
    103.0
  );
  assert_eq!(
    number("local t = {} do local x = 9 t.f = function() return x end end return t.f()"),
    9.0
  );
}

#[test]
fn loop_variable_captures_are_per_iteration() {
  assert_eq!(
    number(
      "local t = {} for i = 1, 3 do t[i] = function() return i end end return t[1]() * 100 + t[3]()"
    ),
    103.0
  );
}

#[test]
fn repeat_condition_sees_body_locals() {
  assert_eq!(
    number("local n = 0 repeat local done = n >= 2 n = n + 1 until done return n"),
    3.0
  );
}

#[test]
fn trailing_calls_expand_in_tables_and_assignments() {
  assert_eq!(
    number(
      "local function f() return 4, 5, 6 end local a, b, c = 1, f() return a * 100 + b * 10 + c"
    ),
    145.0
  );
  assert_eq!(
    number("local function f() return 2, 3 end local t = {1, f()} return #t * 10 + t[3]"),
    33.0
  );
}

#[test]
fn constructor_list_fields_win_over_explicit_numeric_keys() {
  assert_eq!(eval("return ({[1] = 'a', 'b'})[1]"), LuaValue::text("b"));
  assert_eq!(eval("return ({'b', [1] = 'a'})[1]"), LuaValue::text("b"));
}

#[test]
fn version_and_math_constants_are_visible() {
  assert_eq!(eval("return _VERSION"), LuaValue::text("Lua 5.1"));
  assert_eq!(number("return math.huge > 1e300 and 1 or 0"), 1.0);
  assert_eq!(
    number("return math.pi > 3.14 and math.pi < 3.15 and 1 or 0"),
    1.0
  );
}

#[test]
fn empty_and_implicit_returns_are_nil() {
  assert_eq!(eval("local function f() end return f()"), LuaValue::Nil);
  assert_eq!(eval("return"), LuaValue::Nil);
}

#[test]
fn select_index_semantics() {
  assert_eq!(
    eval("return select(-1, 'a', 'b', 'c')"),
    LuaValue::text("c")
  );
  assert_eq!(eval("return select(2, 'a', 'b', 'c')"), LuaValue::text("b"));
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(block_on(vm.eval(b"return select(0, 'a')", &abort)).is_err());
}

#[test]
fn call_sugar_and_parameter_capture() {
  assert_eq!(
    number("local function id(t) return t.x end return id{x = 3}"),
    3.0
  );
  assert_eq!(
    number("local function outer(a) return function() return a end end return outer(3)()"),
    3.0
  );
}

#[test]
fn pairs_returns_identity_keys() {
  assert_eq!(
    number(
      "local k = {} local t = {[k] = 'v'} for key, val in pairs(t) do return key == k and val == 'v' and 1 or 0 end return 0"
    ),
    1.0
  );
}

#[test]
fn repeat_closes_body_upvalues_each_iteration() {
  assert_eq!(
    number(
      "local t, i = {}, 0 repeat i = i + 1 local x = i t[i] = function() return x end until i >= 3 return t[1]() * 100 + t[3]()"
    ),
    103.0
  );
}

#[test]
fn nil_keys_read_as_nil_but_writes_error() {
  assert_eq!(number("local t = {} return t[nil] == nil and 1 or 0"), 1.0);
  assert_eq!(
    number("local t = setmetatable({}, {__index = function() return 5 end}) return t[nil]"),
    5.0
  );
  assert_eq!(
    number("local t = {} return rawget(t, nil) == nil and 1 or 0"),
    1.0
  );
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(block_on(vm.eval(b"local t = {} t[nil] = 1", &abort)).is_err());
}

#[test]
fn vararg_outside_a_vararg_function_is_rejected() {
  assert!(anydb_valkey_lua::compile_source(b"local function f() return ... end").is_err());
  assert!(anydb_valkey_lua::compile_source(b"local function f(...) return ... end").is_ok());
}

#[test]
fn metatable_protection_is_honored() {
  assert_eq!(
    number(
      "local t = setmetatable({}, {__metatable = 'locked'}) return getmetatable(t) == 'locked' and 1 or 0"
    ),
    1.0
  );
  let source = AbortSource::new();
  let abort = source.token();
  let mut vm = new_vm();
  assert!(
    block_on(vm.eval(
      b"local t = setmetatable({}, {__metatable = 'locked'}) setmetatable(t, {})",
      &abort
    ))
    .is_err()
  );
}

#[test]
fn long_strings_normalize_line_endings() {
  assert_eq!(
    eval("return [[a\r\nb\rc\nd]]"),
    LuaValue::text("a\nb\nc\nd")
  );
}
