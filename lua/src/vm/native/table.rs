//! `table` library.

use core::cmp::Ordering;
use std::rc::Rc;

use super::{arg, number_arg, string_value, table_arg};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  rt::{Key, TableRef, Thread, Value},
  vm::{
    Ctx,
    meta::{CmpOp, compare},
    op::call_sync,
  },
};

/// `table` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("insert", Native::TableInsert),
  ("remove", Native::TableRemove),
  ("concat", Native::TableConcat),
  ("getn", Native::TableGetN),
  ("maxn", Native::TableMaxN),
  ("sort", Native::TableSort),
];

/// Installs the `table` library.
pub(super) fn install(table: &TableRef) {
  let mut lib = table.borrow_mut();
  for &(name, native) in ENTRY_LI {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
  }
}

/// Dispatches one `table` builtin.
pub(super) fn invoke<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::TableInsert => insert(ctx, arg_li)?,
    Native::TableRemove => remove(ctx, arg_li)?,
    Native::TableConcat => concat(ctx, arg_li)?,
    Native::TableGetN => vec![Value::Number(f64::from(
      table_arg(arg_li, 0)?.borrow().length(),
    ))],
    Native::TableMaxN => vec![Value::Number(max_n(&table_arg(arg_li, 0)?) as f64)],
    Native::TableSort => {
      sort(thread, ctx, arg_li)?;
      Vec::new()
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn insert<H: LuaHost>(ctx: &mut Ctx<'_, H>, arg_li: &[Value]) -> Result<Vec<Value>> {
  let table = table_arg(arg_li, 0)?;
  if table.borrow().is_readonly() {
    return Err(Error::Runtime("attempt to modify a read-only table"));
  }
  let len = table.borrow().length();
  let (pos, value) = if arg_li.len() >= 3 {
    (number_arg(arg_li, 1)? as u32, arg(arg_li, 2))
  } else {
    (len + 1, arg(arg_li, 1))
  };
  let mut table = table.borrow_mut();
  let mut idx = len + 1;
  while idx > pos {
    ctx.charge()?;
    let item = table.raw_get(&Key::Number(Key::number_bits(f64::from(idx - 1))));
    table.raw_set(Key::Number(Key::number_bits(f64::from(idx))), item);
    idx -= 1;
  }
  table.raw_set(Key::Number(Key::number_bits(f64::from(pos))), value);
  Ok(Vec::new())
}

fn remove<H: LuaHost>(ctx: &mut Ctx<'_, H>, arg_li: &[Value]) -> Result<Vec<Value>> {
  let table = table_arg(arg_li, 0)?;
  if table.borrow().is_readonly() {
    return Err(Error::Runtime("attempt to modify a read-only table"));
  }
  let len = table.borrow().length();
  if len == 0 {
    return Ok(vec![Value::Nil]);
  }
  let pos = arg_li
    .get(1)
    .and_then(Value::to_number)
    .unwrap_or(f64::from(len)) as u32;
  if pos < 1 || pos > len {
    return Err(Error::Runtime("position out of bounds"));
  }
  let key = Key::Number(Key::number_bits(f64::from(pos)));
  let value = table.borrow().raw_get(&key);
  {
    let mut table = table.borrow_mut();
    let mut idx = pos;
    while idx < len {
      ctx.charge()?;
      let item = table.raw_get(&Key::Number(Key::number_bits(f64::from(idx + 1))));
      table.raw_set(Key::Number(Key::number_bits(f64::from(idx))), item);
      idx += 1;
    }
    table.raw_set(Key::Number(Key::number_bits(f64::from(len))), Value::Nil);
  }
  Ok(vec![value])
}

fn concat<H: LuaHost>(ctx: &mut Ctx<'_, H>, arg_li: &[Value]) -> Result<Vec<Value>> {
  let table = table_arg(arg_li, 0)?;
  let sep = arg_li.get(1).and_then(Value::to_bytes).unwrap_or_default();
  let len = table.borrow().length();
  let start = arg_li.get(2).and_then(Value::to_number).unwrap_or(1.0) as u32;
  let end = arg_li
    .get(3)
    .and_then(Value::to_number)
    .unwrap_or(f64::from(len)) as u32;
  let mut out = Vec::new();
  for idx in start..=end {
    ctx.charge()?;
    if idx > start {
      out.extend_from_slice(&sep);
    }
    let item = table
      .borrow()
      .raw_get(&Key::Number(Key::number_bits(f64::from(idx))));
    let raw = item
      .to_bytes()
      .ok_or(Error::Runtime("table.concat expects string values"))?;
    out.extend_from_slice(&raw);
  }
  Ok(vec![string_value(out)])
}

fn max_n(table: &TableRef) -> i64 {
  let table = table.borrow();
  let mut best = 0i64;
  for (key, value) in table.entry_li() {
    if matches!(value, Value::Nil) {
      continue;
    }
    if let Key::Number(bits) = key {
      let raw = f64::from_bits(*bits);
      if raw > 0.0 && raw.fract() == 0.0 && raw <= i64::MAX as f64 {
        best = best.max(raw as i64);
      }
    }
  }
  best
}

fn less<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  comparator: &Option<Value>,
  left: &Value,
  right: &Value,
) -> Result<bool> {
  match comparator {
    Some(func) => call_sync(thread, ctx, func.clone(), vec![left.clone(), right.clone()])
      .map(|value_li| value_li.first().cloned().unwrap_or_default().truthy()),
    None => compare(thread, ctx, CmpOp::Lt, left.clone(), right.clone()),
  }
}

fn sort<H: LuaHost>(thread: &mut Thread, ctx: &mut Ctx<'_, H>, arg_li: &[Value]) -> Result<()> {
  let table = table_arg(arg_li, 0)?;
  if table.borrow().is_readonly() {
    return Err(Error::Runtime("attempt to modify a read-only table"));
  }
  let len = table.borrow().length();
  let mut item_li = Vec::with_capacity(len as usize);
  for idx in 1..=len {
    item_li.push(
      table
        .borrow()
        .raw_get(&Key::Number(Key::number_bits(f64::from(idx)))),
    );
  }
  let comparator = arg_li
    .get(1)
    .cloned()
    .filter(|raw| !matches!(raw, Value::Nil));
  let mut failure: Option<Error> = None;
  item_li.sort_by(|left, right| {
    if failure.is_some() {
      return Ordering::Equal;
    }
    match less(thread, ctx, &comparator, left, right) {
      Ok(true) => Ordering::Less,
      Ok(false) => match less(thread, ctx, &comparator, right, left) {
        Ok(true) => Ordering::Greater,
        Ok(false) => Ordering::Equal,
        Err(err) => {
          failure = Some(err);
          Ordering::Equal
        }
      },
      Err(err) => {
        failure = Some(err);
        Ordering::Equal
      }
    }
  });
  if let Some(err) = failure {
    return Err(err);
  }
  {
    let mut table = table.borrow_mut();
    for (idx, item) in item_li.into_iter().enumerate() {
      table.raw_set(Key::Number(Key::number_bits((idx + 1) as f64)), item);
    }
  }
  Ok(())
}
