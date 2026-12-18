//! Core builtins: type conversion, iteration, raw access and errors.

use core::str;
use std::rc::Rc;

use super::{arg, error_value, number_arg, string_value, table_arg};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  proto::MAX_STACK,
  rt::{Key, Thread, Value},
  value::LuaValue,
  vm::{Ctx, fatal_error, meta::value_text, op::call_sync},
};

/// Global entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("type", Native::Type),
  ("tostring", Native::ToString),
  ("tonumber", Native::ToNumber),
  ("pairs", Native::Pairs),
  ("ipairs", Native::IPairs),
  ("next", Native::Next),
  ("select", Native::Select),
  ("unpack", Native::Unpack),
  ("rawget", Native::RawGet),
  ("rawset", Native::RawSet),
  ("rawequal", Native::RawEqual),
  ("rawlen", Native::RawLen),
  ("setmetatable", Native::SetMetaTable),
  ("getmetatable", Native::GetMetaTable),
  ("pcall", Native::PCall),
  ("xpcall", Native::Xpcall),
  ("error", Native::ErrorFn),
  ("assert", Native::Assert),
  ("print", Native::Print),
];

/// Dispatches one core builtin.
pub(super) fn invoke<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::Type => vec![string_value(arg(arg_li, 0).type_name().as_bytes().to_vec())],
    Native::ToString => {
      let text = value_text(thread, ctx, &arg(arg_li, 0))?;
      vec![string_value(text)]
    }
    Native::ToNumber => vec![to_number(arg_li)],
    Native::Pairs => {
      let table = arg(arg_li, 0);
      if !matches!(table, Value::Table(_)) {
        return Err(Error::Runtime("pairs expects a table"));
      }
      vec![Value::Native(Native::Next), table, Value::Nil]
    }
    Native::IPairs => {
      let table = arg(arg_li, 0);
      if !matches!(table, Value::Table(_)) {
        return Err(Error::Runtime("ipairs expects a table"));
      }
      vec![Value::Native(Native::IPairsIter), table, Value::Number(0.0)]
    }
    Native::Next => next_value(arg_li)?,
    Native::IPairsIter => ipairs_step(arg_li)?,
    Native::Select => select_value(arg_li)?,
    Native::Unpack => unpack_value(ctx, arg_li)?,
    Native::RawGet => {
      let table = table_arg(arg_li, 0)?;
      let value = match Key::from_value(&arg(arg_li, 1)) {
        Some(key) => table.borrow().raw_get(&key),
        None => Value::Nil,
      };
      vec![value]
    }
    Native::RawSet => {
      let table = table_arg(arg_li, 0)?;
      if table.borrow().is_readonly() {
        return Err(Error::Runtime("attempt to modify a read-only table"));
      }
      let key = Key::from_value(&arg(arg_li, 1)).ok_or(Error::Runtime("table index is nil"))?;
      table.borrow_mut().raw_set(key, arg(arg_li, 2));
      vec![Value::Table(table)]
    }
    Native::RawEqual => vec![Value::Bool(arg(arg_li, 0).raw_eq(&arg(arg_li, 1)))],
    Native::RawLen => match arg(arg_li, 0) {
      Value::Table(table) => vec![Value::Number(f64::from(table.borrow().length()))],
      Value::Str(raw) => vec![Value::Number(raw.len() as f64)],
      _ => return Err(Error::Runtime("rawlen expects a table or string")),
    },
    Native::SetMetaTable => set_meta(arg_li)?,
    Native::GetMetaTable => get_meta(ctx, arg_li),
    Native::PCall => {
      let rest = arg_li.get(1..).unwrap_or_default().to_vec();
      protected_sync(thread, ctx, arg(arg_li, 0), rest, None)?
    }
    Native::Xpcall => {
      let rest = arg_li.get(2..).unwrap_or_default().to_vec();
      protected_sync(thread, ctx, arg(arg_li, 0), rest, Some(arg(arg_li, 1)))?
    }
    Native::ErrorFn => return Err(Error::RaisedValue(arg(arg_li, 0).to_public())),
    Native::Assert => assert_value(arg_li)?,
    Native::Print => {
      let mut out = Vec::new();
      for (idx, value) in arg_li.iter().enumerate() {
        if idx > 0 {
          out.push(b'\t');
        }
        out.extend_from_slice(&value_text(thread, ctx, value)?);
      }
      ctx.host.log(0, &out);
      Vec::new()
    }
    Native::GlobalGuard => return Err(global_guard(arg_li)),
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn to_number(arg_li: &[Value]) -> Value {
  let value = arg(arg_li, 0);
  let Some(base) = arg_li.get(1) else {
    return value.to_number().map_or(Value::Nil, Value::Number);
  };
  let base = base.to_number().unwrap_or(10.0) as u32;
  if !(2..=36).contains(&base) {
    return Value::Nil;
  }
  let Some(text) = value.to_bytes() else {
    return Value::Nil;
  };
  let Ok(text) = str::from_utf8(&text) else {
    return Value::Nil;
  };
  parse_base(text.trim(), base).map_or(Value::Nil, Value::Number)
}

fn parse_base(text: &str, base: u32) -> Option<f64> {
  let (negative, digits) = match text.as_bytes().first() {
    Some(b'-') => (true, &text[1..]),
    Some(b'+') => (false, &text[1..]),
    _ => (false, text),
  };
  if digits.is_empty() {
    return None;
  }
  let mut acc: i128 = 0;
  let limit = i128::from(i64::MAX) + if negative { 1 } else { 0 };
  for ch in digits.chars() {
    let digit = ch.to_digit(base)?;
    acc = acc
      .checked_mul(i128::from(base))?
      .checked_add(i128::from(digit))?;
    if acc > limit {
      return None;
    }
  }
  Some(if negative { -(acc as f64) } else { acc as f64 })
}

fn next_value(arg_li: &[Value]) -> Result<Vec<Value>> {
  let table = table_arg(arg_li, 0)?;
  let key = arg(arg_li, 1);
  let index = if matches!(key, Value::Nil) {
    None
  } else {
    Some(Key::from_value(&key).ok_or(Error::Runtime("invalid key to 'next'"))?)
  };
  match table.borrow().next_after(index.as_ref())? {
    Some((key, value)) => Ok(vec![key.to_value(), value]),
    None => Ok(vec![Value::Nil]),
  }
}

fn ipairs_step(arg_li: &[Value]) -> Result<Vec<Value>> {
  let table = table_arg(arg_li, 0)?;
  let idx = number_arg(arg_li, 1)? as u32 + 1;
  let key = Key::Number(Key::number_bits(f64::from(idx)));
  let value = table.borrow().raw_get(&key);
  if matches!(value, Value::Nil) {
    Ok(vec![Value::Nil])
  } else {
    Ok(vec![Value::Number(f64::from(idx)), value])
  }
}

fn select_value(arg_li: &[Value]) -> Result<Vec<Value>> {
  let selector = arg(arg_li, 0);
  if matches!(&selector, Value::Str(raw) if raw.as_ref() == b"#".as_slice()) {
    return Ok(vec![Value::Number((arg_li.len().saturating_sub(1)) as f64)]);
  }
  let raw = selector
    .to_number()
    .ok_or(Error::Runtime("select expects a number"))?;
  let total = arg_li.len() as i64;
  let index = if raw < 0.0 {
    total + raw as i64
  } else {
    (raw as i64).min(total)
  };
  if index < 1 {
    return Err(Error::Runtime("select index is out of range"));
  }
  Ok(arg_li[index as usize..].to_vec())
}

fn unpack_value<H: LuaHost>(ctx: &mut Ctx<'_, H>, arg_li: &[Value]) -> Result<Vec<Value>> {
  let table = table_arg(arg_li, 0)?;
  let len = i64::from(table.borrow().length());
  let start = arg_li.get(1).and_then(Value::to_number).unwrap_or(1.0) as i64;
  let end = arg_li
    .get(2)
    .and_then(Value::to_number)
    .unwrap_or(len as f64) as i64;
  if start > end {
    return Ok(Vec::new());
  }
  let end = end.min(start.saturating_add(MAX_STACK as i64 - 1));
  let span = (end - start + 1) as usize;
  let mut out = Vec::with_capacity(span);
  for idx in start..=end {
    ctx.charge()?;
    let key = Key::Number(Key::number_bits(idx as f64));
    out.push(table.borrow().raw_get(&key));
  }
  Ok(out)
}

fn set_meta(arg_li: &[Value]) -> Result<Vec<Value>> {
  let table = table_arg(arg_li, 0)?;
  if table.borrow().is_readonly() {
    return Err(Error::Runtime(
      "cannot change the metatable of a read-only table",
    ));
  }
  if let Some(current) = table.borrow().meta() {
    let shield = current
      .borrow()
      .raw_get(&Key::Str(Rc::from(b"__metatable".as_slice())));
    if !matches!(shield, Value::Nil) {
      return Err(Error::Runtime("cannot change a protected metatable"));
    }
  }
  let meta = match arg(arg_li, 1) {
    Value::Nil => None,
    Value::Table(meta) => Some(meta),
    _ => return Err(Error::Runtime("metatable must be a table or nil")),
  };
  table.borrow_mut().set_meta(meta);
  Ok(vec![Value::Table(table)])
}

fn get_meta<H: LuaHost>(ctx: &Ctx<'_, H>, arg_li: &[Value]) -> Vec<Value> {
  let meta = match arg(arg_li, 0) {
    Value::Table(table) => table.borrow().meta(),
    Value::Str(_) => ctx.str_meta.clone(),
    _ => None,
  };
  if let Some(meta_table) = &meta {
    let shield = meta_table
      .borrow()
      .raw_get(&Key::Str(Rc::from(b"__metatable".as_slice())));
    if !matches!(shield, Value::Nil) {
      return vec![shield];
    }
  }
  vec![meta.map_or(Value::Nil, Value::Table)]
}

/// Runs one `pcall`/`xpcall` reached through a synchronous caller.
///
/// Metamethods, sort comparators, `string.gsub` replacements and coroutine
/// entries reach natives through [`call_sync`], which cannot suspend. The
/// instruction path installs protection frames instead; both share the same
/// `Protect` markers and result layout.
fn protected_sync<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  func: Value,
  rest: Vec<Value>,
  handler: Option<Value>,
) -> Result<Vec<Value>> {
  match call_sync(thread, ctx, func, rest) {
    Ok(mut value_li) => {
      let mut out = Vec::with_capacity(value_li.len() + 1);
      out.push(Value::Bool(true));
      out.append(&mut value_li);
      Ok(out)
    }
    Err(err) => {
      if fatal_error(&err) {
        return Err(err);
      }
      let message = error_value(&err);
      let Some(handler) = handler else {
        return Ok(vec![Value::Bool(false), message]);
      };
      let mut value_li = call_sync(thread, ctx, handler, vec![message])?;
      let mut out = Vec::with_capacity(value_li.len() + 1);
      out.push(Value::Bool(false));
      out.append(&mut value_li);
      Ok(out)
    }
  }
}

fn assert_value(arg_li: &[Value]) -> Result<Vec<Value>> {
  if arg(arg_li, 0).truthy() {
    return Ok(arg_li.to_vec());
  }
  if arg_li.len() > 1 {
    return Err(Error::RaisedValue(arg(arg_li, 1).to_public()));
  }
  Err(Error::Raised(Box::from("assertion failed!")))
}

fn global_guard(arg_li: &[Value]) -> Error {
  let name = arg(arg_li, 1).to_bytes().unwrap_or_default();
  let mut msg = b"Script attempted to create global variable '".to_vec();
  msg.extend_from_slice(&name);
  msg.push(b'\'');
  match str::from_utf8(&name) {
    Ok(text) => Error::Raised(Box::from(format!(
      "Script attempted to create global variable '{text}'"
    ))),
    Err(_) => Error::RaisedValue(LuaValue::bytes(&msg)),
  }
}
