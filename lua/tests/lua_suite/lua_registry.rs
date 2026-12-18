use anydb_valkey_lua::{Error, FcallArgs, FunctionRegistry, LuaValue, LuaVm, Result, ScriptStore};

use crate::support::{abort as token, block_on, new_vm};

fn load<H: anydb_valkey_lua::LuaHost>(
  vm: &mut LuaVm<H>,
  registry: &mut FunctionRegistry,
  src: &[u8],
  abort: &hio_sync::AbortToken,
) -> Result<usize> {
  block_on(vm.function_load(registry, src, abort))
}

/// One FCALL invocation of the registry suites.
struct Call<'a> {
  name: &'a [u8],
  key_li: &'a [Vec<u8>],
  arg_li: &'a [Vec<u8>],
  read_only: bool,
}

fn call<H: anydb_valkey_lua::LuaHost>(
  vm: &mut LuaVm<H>,
  registry: &FunctionRegistry,
  call: Call<'_>,
  abort: &hio_sync::AbortToken,
) -> Result<LuaValue> {
  block_on(vm.fcall(
    registry,
    call.name,
    FcallArgs {
      key_li: call.key_li,
      arg_li: call.arg_li,
      read_only: call.read_only,
    },
    abort,
  ))
}

#[test]
fn script_store_loads_evaluates_and_evicts_by_sha1() {
  let mut store = ScriptStore::new();
  let digest = store.load(b"return 1 + 1").expect("load");
  let hex = ScriptStore::sha1hex(b"return 1 + 1");
  assert_eq!(hex.len(), 40);
  assert!(hex.iter().all(u8::is_ascii_hexdigit));
  assert_eq!(store.exists(&[hex.as_ref()]), vec![true]);

  let mut vm = new_vm();
  let (_source, abort) = token();
  let out = block_on(store.evalsha(&mut vm, &hex, &[], &[], &abort)).expect("evalsha");
  assert_eq!(out, LuaValue::Number(2.0));

  let proto = store.find(hex.as_ref()).expect("find");
  assert_eq!(
    block_on(vm.execute(&proto, &abort)).expect("execute"),
    LuaValue::Number(2.0)
  );
  assert_eq!(digest.len(), 20);

  store.flush();
  assert!(matches!(store.find(hex.as_ref()), Err(Error::NoScript)));
}

#[test]
fn eval_seeds_numeric_keys_and_argv() {
  let mut store = ScriptStore::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  let keys = vec![b"k1".to_vec(), b"k2".to_vec()];
  let args = vec![b"a".to_vec()];
  let out = block_on(store.eval(
    &mut vm,
    b"return #KEYS * 10 + #ARGV + #KEYS[2]",
    &keys,
    &args,
    &abort,
  ))
  .expect("eval");
  assert_eq!(out, LuaValue::Number(23.0));
}

const LIBRARY: &[u8] = b"#!lua name=mylib\n\
redis.register_function('hello', function(keys, args) return 'hi:' .. args[1] end)\n\
redis.register_function{function_name='count', callback=function(keys, args) return #keys end, flags={'no-writes'}}\n";

#[test]
fn function_registry_loads_lists_and_calls() {
  let mut registry = FunctionRegistry::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  let cnt = load(&mut vm, &mut registry, LIBRARY, &abort).expect("load library");
  assert_eq!(cnt, 2);

  let info_li = registry.list();
  assert_eq!(info_li.len(), 2);
  assert_eq!(info_li[0].library, b"mylib".to_vec());

  let out = call(
    &mut vm,
    &registry,
    Call {
      name: b"hello",
      key_li: &[],
      arg_li: &[b"bob".to_vec()],
      read_only: false,
    },
    &abort,
  )
  .expect("fcall hello");
  assert_eq!(out, LuaValue::text("hi:bob"));

  let out = call(
    &mut vm,
    &registry,
    Call {
      name: b"count",
      key_li: &[b"k".to_vec()],
      arg_li: &[],
      read_only: true,
    },
    &abort,
  )
  .expect("fcall ro");
  assert_eq!(out, LuaValue::Number(1.0));

  assert!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"hello",
        key_li: &[],
        arg_li: &[b"x".to_vec()],
        read_only: true,
      },
      &abort,
    )
    .is_err()
  );

  registry.delete(b"mylib").expect("delete");
  assert!(registry.list().is_empty());
  assert!(
    call(
      &mut vm,
      &registry,
      Call {
        name: b"hello",
        key_li: &[],
        arg_li: &[b"x".to_vec()],
        read_only: false,
      },
      &abort,
    )
    .is_err()
  );

  load(&mut vm, &mut registry, LIBRARY, &abort).expect("reload library");
  registry.flush();
  assert!(registry.list().is_empty());
}

#[test]
fn duplicate_library_loads_are_rejected() {
  let mut registry = FunctionRegistry::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  load(&mut vm, &mut registry, LIBRARY, &abort).expect("first load");
  assert!(load(&mut vm, &mut registry, LIBRARY, &abort).is_err());
}

#[test]
fn function_names_are_unique_across_libraries() {
  let mut registry = FunctionRegistry::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  const FIRST: &[u8] =
    b"#!lua name=lib_a\nredis.register_function('shared', function() return 1 end)\n";
  const SECOND: &[u8] =
    b"#!lua name=lib_b\nredis.register_function('shared', function() return 2 end)\n";
  load(&mut vm, &mut registry, FIRST, &abort).expect("first library loads");
  let err = load(&mut vm, &mut registry, SECOND, &abort).expect_err("shared name must be rejected");
  assert!(matches!(err, Error::Runtime("function already exists")));
}

const SERVER_GLOBAL_LIB: &[u8] = b"#!lua name=serverlib\n\
server.register_function('srv_pos', function(keys, args) return server.sha1hex(args[1] or '') end)\n\
server.register_function{function_name='srv_ro', callback=function(keys, args) return (keys[1] or '') .. ':' .. (args[1] or '') end, flags={'no-writes'}}\n";

#[test]
fn server_global_registers_and_calls_functions_like_redis() {
  let mut registry = FunctionRegistry::new();
  let mut vm = new_vm();
  let (_source, abort) = token();
  let cnt = load(&mut vm, &mut registry, SERVER_GLOBAL_LIB, &abort)
    .expect("load library via server global");
  assert_eq!(cnt, 2);

  let sha = call(
    &mut vm,
    &registry,
    Call {
      name: b"srv_pos",
      key_li: &[],
      arg_li: &[b"abc".to_vec()],
      read_only: false,
    },
    &abort,
  )
  .expect("fcall srv_pos");
  assert_eq!(
    sha,
    LuaValue::text("a9993e364706816aba3e25717850c26c9cd0d89d")
  );

  let ro = call(
    &mut vm,
    &registry,
    Call {
      name: b"srv_ro",
      key_li: &[b"k".to_vec()],
      arg_li: &[b"v".to_vec()],
      read_only: true,
    },
    &abort,
  )
  .expect("fcall_ro srv_ro");
  assert_eq!(ro, LuaValue::text("k:v"));
}
