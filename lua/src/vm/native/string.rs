//! `string` library and pattern-driven functions.

use std::rc::Rc;

use super::{
  arg, bytes_arg,
  format::format,
  number_arg,
  pattern::{self, Capture, Match},
  string_value, table_arg,
};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  rt::{Key, Table, TableRef, Thread, Value},
  vm::{Ctx, op::call_sync},
};

/// `string` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("len", Native::StringLen),
  ("sub", Native::StringSub),
  ("upper", Native::StringUpper),
  ("lower", Native::StringLower),
  ("rep", Native::StringRep),
  ("reverse", Native::StringReverse),
  ("byte", Native::StringByte),
  ("char", Native::StringChar),
  ("format", Native::StringFormat),
  ("find", Native::StringFind),
  ("match", Native::StringMatch),
  ("gsub", Native::StringGsub),
  ("gmatch", Native::StringGmatch),
];

/// Installs the `string` library.
pub(super) fn install(table: &TableRef) {
  let mut lib = table.borrow_mut();
  for &(name, native) in ENTRY_LI {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
  }
}

/// Dispatches one `string` builtin.
pub(super) fn invoke<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::StringLen => vec![Value::Number(bytes_arg(arg_li, 0)?.len() as f64)],
    Native::StringUpper => {
      let mut raw = bytes_arg(arg_li, 0)?;
      raw.make_ascii_uppercase();
      vec![string_value(raw)]
    }
    Native::StringLower => {
      let mut raw = bytes_arg(arg_li, 0)?;
      raw.make_ascii_lowercase();
      vec![string_value(raw)]
    }
    Native::StringRep => vec![repeat(arg_li)?],
    Native::StringReverse => {
      let mut raw = bytes_arg(arg_li, 0)?;
      raw.reverse();
      vec![string_value(raw)]
    }
    Native::StringSub => vec![sub(arg_li)?],
    Native::StringByte => byte_out(arg_li)?,
    Native::StringChar => vec![char_value(arg_li)?],
    Native::StringFormat => {
      let fmt = bytes_arg(arg_li, 0)?;
      vec![string_value(format(
        &fmt,
        arg_li.get(1..).unwrap_or_default(),
      )?)]
    }
    Native::StringFind => find(arg_li)?,
    Native::StringMatch => match_value(arg_li)?,
    Native::StringGsub => gsub(thread, ctx, arg_li)?,
    Native::StringGmatch => vec![gmatch(arg_li)?],
    Native::StringGmatchStep => gmatch_step(arg_li)?,
    _ => return Ok(None),
  };
  ctx.check_timeout()?;
  Ok(Some(out))
}

fn repeat(arg_li: &[Value]) -> Result<Value> {
  let raw = bytes_arg(arg_li, 0)?;
  let cnt = number_arg(arg_li, 1)?;
  if cnt < 0.0 {
    return Err(Error::Runtime("string repetition count is negative"));
  }
  let cnt = cnt as usize;
  let total = raw
    .len()
    .checked_mul(cnt)
    .ok_or(Error::Runtime("repeated string is too large"))?;
  if total > 1_048_576 {
    return Err(Error::Runtime("repeated string is too large"));
  }
  Ok(string_value(raw.repeat(cnt)))
}

fn sub(arg_li: &[Value]) -> Result<Value> {
  let raw = bytes_arg(arg_li, 0)?;
  let len = raw.len() as i64;
  let mut first = number_arg(arg_li, 1)? as i64;
  let mut last = arg_li.get(2).and_then(Value::to_number).unwrap_or(-1.0) as i64;
  if first < 0 {
    first += len + 1;
  }
  if last < 0 {
    last += len + 1;
  }
  let first = first.max(1);
  let last = last.min(len);
  if first > last {
    return Ok(string_value(Vec::new()));
  }
  let slice = raw.get((first - 1) as usize..last as usize).unwrap_or(&[]);
  Ok(string_value(slice.to_vec()))
}

fn byte_out(arg_li: &[Value]) -> Result<Vec<Value>> {
  let raw = bytes_arg(arg_li, 0)?;
  let len = raw.len() as i64;
  let mut first = arg_li.get(1).and_then(Value::to_number).unwrap_or(1.0) as i64;
  let mut last = arg_li
    .get(2)
    .and_then(Value::to_number)
    .unwrap_or(first as f64) as i64;
  if first < 0 {
    first += len + 1;
  }
  if last < 0 {
    last += len + 1;
  }
  let first = first.max(1);
  let last = last.min(len);
  let mut out = Vec::new();
  for idx in first..=last {
    if let Some(byte) = raw.get((idx - 1) as usize) {
      out.push(Value::Number(f64::from(*byte)));
    }
  }
  Ok(out)
}

fn char_value(arg_li: &[Value]) -> Result<Value> {
  let mut out = Vec::with_capacity(arg_li.len());
  for value in arg_li {
    let code = value
      .to_number()
      .ok_or(Error::Runtime("string.char expects numbers"))? as i64;
    if !(0..=255).contains(&code) {
      return Err(Error::Runtime("string.char value out of range"));
    }
    out.push(code as u8);
  }
  Ok(string_value(out))
}

fn init_index(arg_li: &[Value], len: usize) -> usize {
  let mut init = arg_li.get(2).and_then(Value::to_number).unwrap_or(1.0) as i64;
  let len = len as i64;
  if init < 0 {
    init += len + 1;
  }
  init.max(1).saturating_sub(1) as usize
}

fn find(arg_li: &[Value]) -> Result<Vec<Value>> {
  let src = bytes_arg(arg_li, 0)?;
  let pat = bytes_arg(arg_li, 1)?;
  let init = init_index(arg_li, src.len());
  if init > src.len() {
    return Ok(vec![Value::Nil]);
  }
  let plain = arg_li.get(3).is_some_and(Value::truthy);
  let Some(found) = pattern::find(&src, &pat, init, plain)? else {
    return Ok(vec![Value::Nil]);
  };
  let mut out = vec![
    Value::Number((found.start + 1) as f64),
    Value::Number(found.end as f64),
  ];
  push_capture(&mut out, &src, &found, false);
  Ok(out)
}

fn match_value(arg_li: &[Value]) -> Result<Vec<Value>> {
  let src = bytes_arg(arg_li, 0)?;
  let pat = bytes_arg(arg_li, 1)?;
  let init = init_index(arg_li, src.len());
  if init > src.len() {
    return Ok(vec![Value::Nil]);
  }
  let Some(found) = pattern::find(&src, &pat, init, false)? else {
    return Ok(vec![Value::Nil]);
  };
  let mut out = Vec::new();
  push_capture(&mut out, &src, &found, true);
  Ok(out)
}

fn push_capture(out: &mut Vec<Value>, src: &[u8], found: &Match, whole_when_empty: bool) {
  if found.capture_li.is_empty() {
    if whole_when_empty {
      out.push(string_value(
        src.get(found.start..found.end).unwrap_or(&[]).to_vec(),
      ));
    }
    return;
  }
  for capture in &found.capture_li {
    match capture {
      Capture::Pos(at) => out.push(Value::Number((at + 1) as f64)),
      Capture::Span(start, end) => {
        out.push(string_value(src.get(*start..*end).unwrap_or(&[]).to_vec()))
      }
    }
  }
}

fn capture_item_li(src: &[u8], found: &Match) -> Vec<Value> {
  if found.capture_li.is_empty() {
    return vec![string_value(
      src.get(found.start..found.end).unwrap_or(&[]).to_vec(),
    )];
  }
  found
    .capture_li
    .iter()
    .map(|capture| match capture {
      Capture::Pos(at) => Value::Number((at + 1) as f64),
      Capture::Span(start, end) => string_value(src.get(*start..*end).unwrap_or(&[]).to_vec()),
    })
    .collect()
}

fn gsub<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  arg_li: &[Value],
) -> Result<Vec<Value>> {
  let src = bytes_arg(arg_li, 0)?;
  let pat = bytes_arg(arg_li, 1)?;
  let repl = arg(arg_li, 2);
  let max_n = arg_li
    .get(3)
    .and_then(Value::to_number)
    .unwrap_or(f64::from(u32::MAX)) as u32;
  let anchored = pat.first() == Some(&b'^');
  let mut out = Vec::with_capacity(src.len());
  let mut pos = 0usize;
  let mut count = 0u32;
  while count < max_n {
    ctx.charge()?;
    let Some(found) = pattern::find(&src, &pat, pos, false)? else {
      break;
    };
    if found.start > pos {
      out.extend_from_slice(src.get(pos..found.start).unwrap_or(&[]));
    }
    let capture_li = capture_item_li(&src, &found);
    let replacement = replacement(thread, ctx, &repl, &src, &found, &capture_li)?;
    match replacement {
      Some(raw) => out.extend_from_slice(&raw),
      None => out.extend_from_slice(src.get(found.start..found.end).unwrap_or(&[])),
    }
    count += 1;
    if found.end > pos {
      pos = found.end;
    } else {
      if let Some(byte) = src.get(pos) {
        out.push(*byte);
      }
      pos += 1;
    }
    if anchored || pos > src.len() {
      break;
    }
  }
  out.extend_from_slice(src.get(pos.min(src.len())..).unwrap_or(&[]));
  Ok(vec![string_value(out), Value::Number(f64::from(count))])
}

fn replacement<H: LuaHost>(
  thread: &mut Thread,
  ctx: &mut Ctx<'_, H>,
  repl: &Value,
  src: &[u8],
  found: &Match,
  capture_li: &[Value],
) -> Result<Option<Vec<u8>>> {
  match repl {
    Value::Str(_) | Value::Number(_) => {
      let raw = repl
        .to_bytes()
        .ok_or(Error::Runtime("invalid replacement"))?;
      Ok(Some(expand_replacement(&raw, src, found)?))
    }
    Value::Table(table) => {
      let key = capture_li.first().cloned().unwrap_or_default();
      let Some(key) = Key::from_value(&key) else {
        return Ok(None);
      };
      let value = table.borrow().raw_get(&key);
      value_byte(value)
    }
    Value::Func(_) | Value::Native(_) => {
      let value_li = call_sync(thread, ctx, repl.clone(), capture_li.to_vec())?;
      match value_li.first() {
        Some(value) if value.truthy() => value_byte(value.clone()),
        _ => Ok(None),
      }
    }
    _ => Err(Error::Runtime("invalid replacement type")),
  }
}

fn value_byte(value: Value) -> Result<Option<Vec<u8>>> {
  match value {
    Value::Nil | Value::Bool(false) => Ok(None),
    other => other
      .to_bytes()
      .map(Some)
      .ok_or(Error::Runtime("invalid replacement value")),
  }
}

fn expand_replacement(raw: &[u8], src: &[u8], found: &Match) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(raw.len());
  let mut at = 0usize;
  while let Some(&byte) = raw.get(at) {
    if byte != b'%' {
      out.push(byte);
      at += 1;
      continue;
    }
    let Some(&next) = raw.get(at + 1) else {
      return Err(Error::Runtime("invalid use of '%' in replacement"));
    };
    at += 2;
    match next {
      b'%' => out.push(b'%'),
      b'0' => out.extend_from_slice(src.get(found.start..found.end).unwrap_or(&[])),
      digit @ b'1'..=b'9' => {
        let slot = usize::from(digit - b'1');
        match found.capture_li.get(slot) {
          Some(Capture::Span(start, end)) => {
            out.extend_from_slice(src.get(*start..*end).unwrap_or(&[]));
          }
          Some(Capture::Pos(at)) => out.extend_from_slice((at + 1).to_string().as_bytes()),
          None => return Err(Error::Runtime("invalid capture index")),
        }
      }
      _ => return Err(Error::Runtime("invalid use of '%' in replacement")),
    }
  }
  Ok(out)
}

fn gmatch(arg_li: &[Value]) -> Result<Value> {
  let src = bytes_arg(arg_li, 0)?;
  let pat = bytes_arg(arg_li, 1)?;
  let iter = Table::new_shared();
  {
    let mut table = iter.borrow_mut();
    table.raw_set(Key::Str(Rc::from(b"__src".as_slice())), string_value(src));
    table.raw_set(Key::Str(Rc::from(b"__pat".as_slice())), string_value(pat));
    table.raw_set(Key::Str(Rc::from(b"__pos".as_slice())), Value::Number(0.0));
  }
  let meta = Table::new_shared();
  meta.borrow_mut().raw_set(
    Key::Str(Rc::from(b"__call".as_slice())),
    Value::Native(Native::StringGmatchStep),
  );
  iter.borrow_mut().set_meta(Some(meta));
  Ok(Value::Table(iter))
}

fn gmatch_step(arg_li: &[Value]) -> Result<Vec<Value>> {
  let iter = table_arg(arg_li, 0)?;
  let (src, pat, pos) = {
    let table = iter.borrow();
    let src = table.raw_get(&Key::Str(Rc::from(b"__src".as_slice())));
    let pat = table.raw_get(&Key::Str(Rc::from(b"__pat".as_slice())));
    let pos = table.raw_get(&Key::Str(Rc::from(b"__pos".as_slice())));
    (src, pat, pos)
  };
  let Some(src) = src.to_bytes() else {
    return Err(Error::Runtime("gmatch state is invalid"));
  };
  let Some(pat) = pat.to_bytes() else {
    return Err(Error::Runtime("gmatch state is invalid"));
  };
  let pos = pos.to_number().unwrap_or(0.0) as usize;
  if pos > src.len() {
    return Ok(vec![Value::Nil]);
  }
  let Some(found) = pattern::find(&src, &pat, pos, false)? else {
    iter.borrow_mut().raw_set(
      Key::Str(Rc::from(b"__pos".as_slice())),
      Value::Number((src.len() + 1) as f64),
    );
    return Ok(vec![Value::Nil]);
  };
  let next = if found.end == found.start {
    found.end + 1
  } else {
    found.end
  };
  iter.borrow_mut().raw_set(
    Key::Str(Rc::from(b"__pos".as_slice())),
    Value::Number(next as f64),
  );
  let mut out = Vec::new();
  push_capture(&mut out, &src, &found, true);
  Ok(out)
}
