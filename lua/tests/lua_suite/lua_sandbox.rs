//! Read-only shared prototype and per-call `_G` regressions.

use anydb_valkey_lua::{LuaTable, LuaValue, LuaVm, Result, SharedLuaEnv};
use hio_sync::AbortSource;

use crate::support::{NullHost, block_on, new_vm};

fn eval(vm: &mut LuaVm<NullHost>, src: &str) -> Result<LuaValue> {
  let source = AbortSource::new();
  block_on(vm.eval(src.as_bytes(), &source.token()))
}

fn string_table(item_li: &[&[u8]]) -> LuaValue {
  LuaValue::Table(Box::new(LuaTable::from_array(
    item_li.iter().map(|raw| LuaValue::bytes(raw)),
  )))
}

#[test]
fn writes_to_the_shared_prototype_are_rejected() {
  let mut vm = new_vm();
  for src in [
    "setmetatable(_G, nil)",
    "math.abs = nil",
    "string.byte = nil",
    "redis.call = nil",
    "server.call = nil",
    "cjson.encode = nil",
    "_G.leak = 1",
    "leak = 1",
  ] {
    assert!(eval(&mut vm, src).is_err(), "must reject: {src}");
  }
}

#[test]
fn global_metatable_cannot_be_replaced() {
  let mut vm = new_vm();
  for src in [
    "setmetatable(_G, nil)",
    "setmetatable(_G, {__index = function() return 1 end})",
  ] {
    assert!(eval(&mut vm, src).is_err(), "must reject: {src}");
  }
  assert_eq!(
    eval(&mut vm, "return tostring(getmetatable(_G))").expect("shielded metatable"),
    LuaValue::text("false")
  );
}

#[test]
fn global_name_points_at_the_call_environment() {
  let mut vm = new_vm();
  vm.set_global("KEYS", string_table(&[b"key-1"]));
  vm.set_global("ARGV", string_table(&[b"arg-1"]));
  let out = eval(
    &mut vm,
    "return _G.KEYS[1] .. '|' .. _G.ARGV[1] .. '|' \
     .. tostring(rawget(_G, 'KEYS') == KEYS) .. '|' .. type(_G.math.abs)",
  )
  .expect("global environment");
  assert_eq!(out, LuaValue::text("key-1|arg-1|true|function"));
}

#[test]
fn rawset_on_global_never_reaches_the_next_script() {
  let mut vm = new_vm();
  assert_eq!(
    eval(&mut vm, "rawset(_G, 'leak', 1) return tostring(_G.leak)").expect("rawset"),
    LuaValue::text("1")
  );
  let out = eval(
    &mut vm,
    "return tostring(rawget(_G, 'leak')) .. ':' .. tostring(leak) .. ':' .. type(math.abs)",
  )
  .expect("clean environment");
  assert_eq!(out, LuaValue::text("nil:nil:function"));
}

#[test]
fn every_library_stays_intact_after_the_attacks() {
  let mut vm = new_vm();
  for src in [
    "setmetatable(_G, nil)",
    "math.abs = nil",
    "string.byte = nil",
    "redis.call = nil",
  ] {
    assert!(eval(&mut vm, src).is_err(), "must reject: {src}");
  }
  assert!(
    eval(&mut vm, "rawset(_G, 'leak', 1)").is_ok(),
    "rawset writes the per-call environment"
  );
  let out = eval(
    &mut vm,
    "local names = {'abs', 'floor', 'max'} \
     local ok = type(math.abs) == 'function' and type(math.floor) == 'function' \
       and type(math.max) == 'function' \
     for _, name in ipairs(names) do ok = ok and type(math[name]) == 'function' end \
     return ok and type(string.byte) == 'function' and type(string.format) == 'function' \
       and type(redis.call) == 'function' and type(server.call) == 'function' \
       and type(cjson.encode) == 'function' and rawget(_G, 'leak') == nil and 1 or 0",
  )
  .expect("library check");
  assert_eq!(out, LuaValue::Number(1.0));
}

#[test]
fn shared_prototypes_keep_scripts_isolated() {
  let shared = SharedLuaEnv::new();
  let mut first = LuaVm::with_shared_env(&shared, NullHost);
  let mut second = LuaVm::with_shared_env(&shared, NullHost);
  first.set_global("counter", LuaValue::Number(1.0));
  assert_eq!(
    eval(&mut first, "counter = counter + 1 return counter").expect("first write"),
    LuaValue::Number(2.0)
  );
  assert_eq!(
    eval(
      &mut first,
      "cjson.encode_empty_table_as_array = true return cjson.encode({})"
    )
    .expect("cjson option"),
    LuaValue::text("[]")
  );
  assert_eq!(
    eval(
      &mut second,
      "return counter == nil and cjson.encode({}) == '{}' and type(math.abs) == 'function' and 1 or 0",
    )
    .expect("second script"),
    LuaValue::Number(1.0)
  );
}

#[test]
fn writable_script_tables_still_accept_writes() {
  let mut vm = new_vm();
  assert_eq!(
    eval(&mut vm, "local t = {} t.x = 1 t[2] = 2 return t.x + t[2]").expect("writable table"),
    LuaValue::Number(3.0)
  );
  assert_eq!(
    eval(&mut vm, "local t = {1, 2} table.insert(t, 3) return #t").expect("table.insert"),
    LuaValue::Number(3.0)
  );
}
