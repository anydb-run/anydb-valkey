//! The sandboxed `redis` table.

use std::rc::Rc;

use anydb_base::crypto::sha1;
use anydb_valkey_proto::RespVersion;

use super::{arg, bytes_arg, number_arg};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  registry::{Registration, hex_encode},
  rt::{Key, TableRef, Thread, Value},
  value::{LuaKey, LuaTable, LuaValue},
  vm::Ctx,
};

/// Lua version text reported to scripts.
const SERVER_VERSION: &[u8] = b"9.2.1";
/// Numeric form of [`SERVER_VERSION`] as `0xMMmmpp`.
const REDIS_VERSION_NUM: f64 = 0x0009_0201 as f64;

/// Installs the `redis` library.
pub(super) fn install(table: &TableRef) {
  let mut lib = table.borrow_mut();
  for &(name, native) in ENTRY_LI {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
  }
  for (name, level) in [
    ("LOG_DEBUG", 0.0),
    ("LOG_VERBOSE", 1.0),
    ("LOG_NOTICE", 2.0),
    ("LOG_WARNING", 3.0),
  ] {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Number(level));
  }
  for name in ["REDIS_VERSION", "VALKEY_VERSION"] {
    lib.raw_set(
      Key::Str(Rc::from(name.as_bytes())),
      Value::Str(Rc::from(SERVER_VERSION)),
    );
  }
  for name in ["REDIS_VERSION_NUM", "VALKEY_VERSION_NUM"] {
    lib.raw_set(
      Key::Str(Rc::from(name.as_bytes())),
      Value::Number(REDIS_VERSION_NUM),
    );
  }
}

/// `redis` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("call", Native::RedisCall),
  ("pcall", Native::RedisPCall),
  ("log", Native::RedisLog),
  ("sha1hex", Native::RedisSha1Hex),
  ("error_reply", Native::RedisErrorReply),
  ("status_reply", Native::RedisStatusReply),
  ("setresp", Native::RedisSetResp),
  ("replicate_commands", Native::RedisReplicateCommands),
  ("set_repl", Native::RedisSetRepl),
  ("register_function", Native::RedisRegisterFunction),
];

/// Dispatches one `redis` builtin.
pub(super) fn invoke<H: LuaHost>(
  _thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::RedisLog => {
      let level = number_arg(arg_li, 0)? as i32;
      let msg = bytes_arg(arg_li, 1)?;
      ctx.host.log(level, &msg);
      Vec::new()
    }
    Native::RedisSha1Hex => {
      let raw = bytes_arg(arg_li, 0)?;
      vec![Value::Str(Rc::from(hex_encode(&sha1(&raw))))]
    }
    Native::RedisErrorReply => vec![reply_table(b"err", &bytes_arg(arg_li, 0)?)],
    Native::RedisStatusReply => vec![reply_table(b"ok", &bytes_arg(arg_li, 0)?)],
    Native::RedisSetResp => {
      set_resp(ctx, arg_li)?;
      Vec::new()
    }
    Native::RedisReplicateCommands => vec![Value::Bool(true)],
    Native::RedisSetRepl => Vec::new(),
    Native::RedisRegisterFunction => {
      register(ctx, arg_li)?;
      Vec::new()
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn set_resp<H: LuaHost>(ctx: &mut Ctx<'_, H>, arg_li: &[Value]) -> Result<()> {
  let [arg_val] = arg_li else {
    return Err(Error::Runtime("server.setresp() requires one argument."));
  };
  let version = match arg_val.to_number() {
    Some(2.0) => RespVersion::Resp2,
    Some(3.0) => RespVersion::Resp3,
    _ => return Err(Error::Runtime("RESP version must be 2 or 3.")),
  };
  ctx.set_resp_version(version);
  Ok(())
}

fn reply_table(field: &[u8], raw: &[u8]) -> Value {
  let mut table = LuaTable::new();
  table.set_key(LuaKey::text(field), LuaValue::bytes(raw));
  Value::from_public(&LuaValue::Table(Box::new(table)))
}

fn register<H: LuaHost>(ctx: &mut Ctx<'_, H>, arg_li: &[Value]) -> Result<()> {
  let first = arg(arg_li, 0);
  let (name, flag_li, callback) = if let Value::Table(spec) = &first {
    let name = spec
      .borrow()
      .raw_get(&Key::Str(Rc::from(b"function_name".as_slice())))
      .to_bytes()
      .ok_or(Error::Runtime("register_function needs a function name"))?;
    let callback = spec
      .borrow()
      .raw_get(&Key::Str(Rc::from(b"callback".as_slice())));
    let flag_li = match spec
      .borrow()
      .raw_get(&Key::Str(Rc::from(b"flags".as_slice())))
    {
      Value::Table(flag_table) => {
        let mut flag_li = Vec::new();
        let table = flag_table.borrow();
        let len = table.length();
        for idx in 1..=len {
          if let Some(flag) = table
            .raw_get(&Key::Number(Key::number_bits(f64::from(idx))))
            .to_bytes()
          {
            flag_li.push(flag);
          }
        }
        flag_li
      }
      _ => Vec::new(),
    };
    (name, flag_li, callback)
  } else {
    let name = arg(arg_li, 0)
      .to_bytes()
      .ok_or(Error::Runtime("register_function needs a function name"))?;
    (name, Vec::new(), arg(arg_li, 1))
  };
  if !matches!(callback, Value::Func(_) | Value::Native(_)) {
    return Err(Error::Runtime("register_function needs a callback"));
  }
  ctx.register(Registration {
    name,
    flag_li,
    callback,
  });
  Ok(())
}
