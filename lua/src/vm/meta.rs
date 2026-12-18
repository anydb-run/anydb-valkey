//! Indexing, arithmetic and metamethod dispatch.

use std::rc::Rc;

use super::{Ctx, op::call_sync};
use crate::{
  Error, Result,
  host::LuaHost,
  rt::{Key, TableRef, Thread, Value, number_text},
};

/// Maximum metamethod hops followed without executing a new instruction.
pub(super) const MAX_META_DEPTH: usize = 200;

/// Arithmetic operations with metamethod fallbacks.
#[derive(Debug, Clone, Copy)]
pub(super) enum ArithOp {
  /// `+`
  Add,
  /// `-`
  Sub,
  /// `*`
  Mul,
  /// `/`
  Div,
  /// `%`
  Mod,
  /// `^`
  Pow,
}

impl ArithOp {
  const fn meta_name(self) -> &'static str {
    match self {
      Self::Add => "__add",
      Self::Sub => "__sub",
      Self::Mul => "__mul",
      Self::Div => "__div",
      Self::Mod => "__mod",
      Self::Pow => "__pow",
    }
  }
}

/// Comparison operations with metamethod fallbacks.
#[derive(Debug, Clone, Copy)]
pub(super) enum CmpOp {
  /// `==`
  Eq,
  /// `<`
  Lt,
  /// `<=`
  Le,
}

impl CmpOp {
  const fn meta_name(self) -> &'static str {
    match self {
      Self::Eq => "__eq",
      Self::Lt => "__lt",
      Self::Le => "__le",
    }
  }
}

/// Looks up one metamethod of a value.
pub(super) fn metamethod<H: LuaHost>(ctx: &Ctx<'_, H>, value: &Value, name: &str) -> Option<Value> {
  let table = match value {
    Value::Table(table) => table.borrow().meta()?,
    Value::Str(_) => ctx.str_meta.clone()?,
    Value::Nil
    | Value::Bool(_)
    | Value::Number(_)
    | Value::Func(_)
    | Value::Native(_)
    | Value::Thread(_) => return None,
  };
  lookup(&table, name)
}

fn lookup(table: &TableRef, name: &str) -> Option<Value> {
  let key = Key::Str(Rc::from(name.as_bytes()));
  let value = table.borrow().raw_get(&key);
  (!matches!(value, Value::Nil)).then_some(value)
}

fn binary_meta<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  left: &Value,
  right: &Value,
  name: &str,
) -> Result<Option<Value>> {
  let Some(meta) = metamethod(ctx, left, name).or_else(|| metamethod(ctx, right, name)) else {
    return Ok(None);
  };
  let value_li = call_sync(thread, ctx, meta, vec![left.clone(), right.clone()])?;
  Ok(Some(value_li.first().cloned().unwrap_or_default()))
}

/// Evaluates one arithmetic operation.
pub(super) fn arith<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  op: ArithOp,
  left: Value,
  right: Value,
) -> Result<Value> {
  if let (Some(a), Some(b)) = (left.to_number(), right.to_number()) {
    let value = match op {
      ArithOp::Add => a + b,
      ArithOp::Sub => a - b,
      ArithOp::Mul => a * b,
      ArithOp::Div => a / b,
      ArithOp::Mod => a - (a / b).floor() * b,
      ArithOp::Pow => a.powf(b),
    };
    return Ok(Value::Number(value));
  }
  if let Some(value) = binary_meta(thread, ctx, &left, &right, op.meta_name())? {
    return Ok(value);
  }
  Err(Error::Runtime(
    "attempt to perform arithmetic on a non-number value",
  ))
}

/// Evaluates one comparison.
pub(super) fn compare<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  op: CmpOp,
  left: Value,
  right: Value,
) -> Result<bool> {
  if matches!(op, CmpOp::Eq) {
    if left.raw_eq(&right) {
      return Ok(true);
    }
    let eq_like = matches!(left, Value::Table(_)) && matches!(right, Value::Table(_))
      || matches!(left, Value::Func(_)) && matches!(right, Value::Func(_));
    if eq_like {
      let left_meta = metamethod(ctx, &left, "__eq");
      let right_meta = metamethod(ctx, &right, "__eq");
      let shared = match (left_meta, right_meta) {
        (Some(left_meta), Some(right_meta)) if left_meta.raw_eq(&right_meta) => Some(left_meta),
        _ => None,
      };
      if let Some(meta) = shared {
        let value_li = call_sync(thread, ctx, meta, vec![left, right])?;
        return Ok(value_li.first().cloned().unwrap_or_default().truthy());
      }
    }
    return Ok(false);
  }
  match (&left, &right) {
    (Value::Number(a), Value::Number(b)) => {
      return Ok(match op {
        CmpOp::Lt => a < b,
        CmpOp::Le => a <= b,
        CmpOp::Eq => a == b,
      });
    }
    (Value::Str(a), Value::Str(b)) => {
      let (a, b) = (a.as_ref(), b.as_ref());
      return Ok(match op {
        CmpOp::Lt => a < b,
        CmpOp::Le => a <= b,
        CmpOp::Eq => a == b,
      });
    }
    _ => {}
  }
  if let Some(value) = binary_meta(thread, ctx, &left, &right, op.meta_name())? {
    return Ok(value.truthy());
  }
  if matches!(op, CmpOp::Le) {
    let fallback = binary_meta(thread, ctx, &right, &left, "__lt")?;
    if let Some(value) = fallback {
      return Ok(!value.truthy());
    }
  }
  Err(Error::Runtime("attempt to compare incompatible values"))
}

/// Evaluates `..`.
pub(super) fn concat<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  left: Value,
  right: Value,
) -> Result<Value> {
  if let (Some(a), Some(b)) = (left.to_bytes(), right.to_bytes()) {
    let mut out = Vec::with_capacity(a.len() + b.len());
    out.extend_from_slice(&a);
    out.extend_from_slice(&b);
    return Ok(Value::Str(Rc::from(out)));
  }
  if let Some(value) = binary_meta(thread, ctx, &left, &right, "__concat")? {
    return Ok(value);
  }
  Err(Error::Runtime("attempt to concatenate a non-string value"))
}

/// Evaluates `#value`.
pub(super) fn len_value<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  value: Value,
) -> Result<Value> {
  match &value {
    Value::Str(raw) => Ok(Value::Number(raw.len() as f64)),
    Value::Table(table) => {
      if let Some(meta) = metamethod(ctx, &value, "__len") {
        let value_li = call_sync(thread, ctx, meta, vec![value.clone()])?;
        return Ok(value_li.first().cloned().unwrap_or_default());
      }
      Ok(Value::Number(f64::from(table.borrow().length())))
    }
    _ => {
      if let Some(meta) = metamethod(ctx, &value, "__len") {
        let value_li = call_sync(thread, ctx, meta, vec![value.clone()])?;
        return Ok(value_li.first().cloned().unwrap_or_default());
      }
      Err(Error::Runtime("attempt to get length of a non-table value"))
    }
  }
}

/// Evaluates unary `-`.
pub(super) fn unary_minus<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  value: Value,
) -> Result<Value> {
  if let Some(raw) = value.to_number() {
    return Ok(Value::Number(-raw));
  }
  if let Some(meta) = metamethod(ctx, &value, "__unm") {
    let value_li = call_sync(thread, ctx, meta, vec![value])?;
    return Ok(value_li.first().cloned().unwrap_or_default());
  }
  Err(Error::Runtime("attempt to negate a non-number value"))
}

/// Reads one indexed field.
pub(super) fn get_table<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  mut table: Value,
  key: Value,
) -> Result<Value> {
  for _ in 0..MAX_META_DEPTH {
    match table {
      Value::Table(shared) => {
        let raw = match Key::from_value(&key) {
          Some(index) => shared.borrow().raw_get(&index),
          None => Value::Nil,
        };
        if !matches!(raw, Value::Nil) {
          return Ok(raw);
        }
        let table_value = Value::Table(shared);
        let Some(meta) = metamethod(ctx, &table_value, "__index") else {
          return Ok(Value::Nil);
        };
        match meta {
          Value::Table(_) => table = meta,
          _ => {
            let value_li = call_sync(thread, ctx, meta, vec![table_value, key])?;
            return Ok(value_li.first().cloned().unwrap_or_default());
          }
        }
      }
      Value::Str(_) => {
        let Some(meta) = ctx
          .str_meta
          .clone()
          .and_then(|item| lookup(&item, "__index"))
        else {
          return Err(Error::Runtime("attempt to index a string value"));
        };
        match meta {
          Value::Table(_) => table = meta,
          _ => {
            let value_li = call_sync(thread, ctx, meta, vec![table, key])?;
            return Ok(value_li.first().cloned().unwrap_or_default());
          }
        }
      }
      other => {
        return Err(Error::Runtime(match other {
          Value::Nil => "attempt to index a nil value",
          Value::Bool(_) => "attempt to index a boolean value",
          Value::Number(_) => "attempt to index a number value",
          _ => "attempt to index a non-table value",
        }));
      }
    }
  }
  Err(Error::Runtime("metamethod chain is too deep"))
}

/// Writes one indexed field.
pub(super) fn set_table<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  table: Value,
  key: Value,
  value: Value,
) -> Result<()> {
  if !matches!(table, Value::Table(_)) {
    if let Some(meta) = metamethod(ctx, &table, "__newindex") {
      let _ = call_sync(thread, ctx, meta, vec![table, key, value])?;
      return Ok(());
    }
    return Err(Error::Runtime("attempt to index a non-table value"));
  }
  let Some(index) = Key::from_value(&key) else {
    return Err(Error::Runtime("table index is nil"));
  };
  let mut current = table;
  for _ in 0..MAX_META_DEPTH {
    let Value::Table(shared) = current else {
      return Err(Error::Runtime("attempt to index a non-table value"));
    };
    let readonly = shared.borrow().is_readonly();
    let exists = !matches!(shared.borrow().raw_get(&index), Value::Nil);
    if exists {
      if readonly {
        return Err(Error::Runtime("attempt to modify a read-only table"));
      }
      shared.borrow_mut().raw_set(index.clone(), value);
      return Ok(());
    }
    let table_value = Value::Table(Rc::clone(&shared));
    match metamethod(ctx, &table_value, "__newindex") {
      Some(Value::Table(target)) => {
        if readonly {
          return Err(Error::Runtime("attempt to modify a read-only table"));
        }
        current = Value::Table(target);
      }
      Some(meta) => {
        let _ = call_sync(thread, ctx, meta, vec![table_value, key, value])?;
        return Ok(());
      }
      None => {
        if readonly {
          return Err(Error::Runtime("attempt to modify a read-only table"));
        }
        shared.borrow_mut().raw_set(index, value);
        return Ok(());
      }
    }
  }
  Err(Error::Runtime("metamethod chain is too deep"))
}

/// Projects any value to bytes, honoring `__tostring`.
pub(super) fn value_text<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  value: &Value,
) -> Result<Vec<u8>> {
  if let Some(meta) = metamethod(ctx, value, "__tostring") {
    let value_li = call_sync(thread, ctx, meta, vec![value.clone()])?;
    return match value_li.first() {
      Some(Value::Str(raw)) => Ok(raw.to_vec()),
      Some(other) => Ok(plain_text(other)),
      None => Ok(Vec::new()),
    };
  }
  Ok(plain_text(value))
}

fn plain_text(value: &Value) -> Vec<u8> {
  match value {
    Value::Nil => b"nil".to_vec(),
    Value::Bool(true) => b"true".to_vec(),
    Value::Bool(false) => b"false".to_vec(),
    Value::Number(raw) => number_text(*raw).into_bytes(),
    Value::Str(raw) => raw.to_vec(),
    Value::Table(raw) => format!("table: 0x{:x}", Rc::as_ptr(raw) as usize).into_bytes(),
    Value::Func(raw) => format!("function: 0x{:x}", Rc::as_ptr(raw) as usize).into_bytes(),
    Value::Native(raw) => format!("function: builtin {raw:?}").into_bytes(),
    Value::Thread(raw) => format!("thread: 0x{:x}", Rc::as_ptr(raw) as usize).into_bytes(),
  }
}
