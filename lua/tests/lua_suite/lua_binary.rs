use anydb_valkey_lua::{LuaHost, LuaTable, LuaValue, LuaVm};
use hio_sync::AbortSource;

use crate::support::{NullHost, block_on, new_vm};

fn run<H: LuaHost>(vm: &mut LuaVm<H>, src: &[u8]) -> LuaValue {
  let source = AbortSource::new();
  let abort = source.token();
  block_on(vm.eval(src, &abort)).unwrap_or_else(|err| panic!("eval failed: {err}"))
}

fn number<H: LuaHost>(vm: &mut LuaVm<H>, src: &[u8]) -> f64 {
  match run(vm, src) {
    LuaValue::Number(raw) => raw,
    other => panic!("expected number, got {other:?}"),
  }
}

fn binary_table(item_li: Vec<Vec<u8>>) -> LuaValue {
  LuaValue::Table(Box::new(LuaTable::from_array(
    item_li.into_iter().map(|raw| LuaValue::bytes(&raw)),
  )))
}

#[test]
fn keys_and_argv_keep_embedded_nul_and_non_utf8_bytes() {
  let mut vm = new_vm();
  vm.set_global("KEYS", binary_table(vec![b"a\0b".to_vec(), vec![0xff]]));
  vm.set_global("ARGV", binary_table(vec![b"x".to_vec(), vec![0, 0, 0]]));
  assert_eq!(
    number(
      &mut vm,
      b"local s = 0 for _, v in ipairs(KEYS) do s = s + #v end \
        for _, v in ipairs(ARGV) do s = s + #v end \
        return s * 1000 + string.byte(KEYS[2], 1) + string.byte(KEYS[1], 2)"
    ),
    8_255.0
  );
}

#[test]
fn string_char_and_escapes_emit_raw_bytes() {
  let mut vm = new_vm();
  assert_eq!(
    number(
      &mut vm,
      b"local x = string.char(0, 255) return #x * 1000 + string.byte(x, 2)"
    ),
    2_255.0
  );
  assert_eq!(
    number(
      &mut vm,
      b"local x = '\\0\\255' return #x * 1000 + string.byte(x, 2)"
    ),
    2_255.0
  );
  match run(&mut vm, b"return string.char(0, 255)") {
    LuaValue::Str(raw) => assert_eq!(&*raw, &[0, 255]),
    other => panic!("expected binary string, got {other:?}"),
  }
}

#[test]
fn cmsgpack_round_trips_binary_payloads() {
  let mut vm = new_vm();
  assert_eq!(
    number(
      &mut vm,
      b"local p = cmsgpack.pack({[1] = '\\0\\255', key = 'v'}) \
        local t = cmsgpack.unpack(p) \
        return #t[1] * 1000 + string.byte(t[1], 2) + #t.key"
    ),
    2_256.0
  );
}

#[test]
fn struct_round_trips_binary_payloads() {
  let mut vm = new_vm();
  assert_eq!(
    number(
      &mut vm,
      b"local p = struct.pack('>Ic3', 7, '\\0\\255x') \
        local n, s = struct.unpack('>Ic3', p) \
        return n + #s * 10 + string.byte(s, 2)"
    ),
    292.0
  );
}

#[test]
fn unpack_accepts_a_full_8192_argument_batch() {
  let mut vm = LuaVm::with_host_budget(NullHost, 1_000_000);
  let src = b"local t = {} \
    for i = 1, 8192 do t[i] = i end \
    local function f(...) return select('#', ...) end \
    return f(unpack(t))";
  assert_eq!(number(&mut vm, src), 8_192.0);
}

#[test]
fn global_table_is_strict_and_isolated_per_execution() {
  let mut vm = new_vm();
  let source = AbortSource::new();
  let abort = source.token();
  let err = block_on(vm.eval(b"leaked = 1", &abort)).expect_err("creating a global must fail");
  assert!(format!("{err}").contains("global"));

  vm.set_global("counter", LuaValue::Number(1.0));
  assert_eq!(
    number(&mut vm, b"counter = counter + 1 return counter"),
    2.0
  );
  assert_eq!(number(&mut vm, b"return counter"), 1.0);
  assert_eq!(
    number(&mut vm, b"return type(leaked) == 'nil' and 1 or 0"),
    1.0
  );
}
