//! Binary-safe MessagePack codec exposed as `cmsgpack`.

use std::{cell::RefCell, rc::Rc};

use super::{arg, bytes_arg, string_value};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  rt::{Key, Table, TableRef, Value},
  vm::Ctx,
};

/// Maximum container nesting accepted by both directions of the codec.
const MAX_DEPTH: u32 = 128;
/// Maximum values one pack or unpack traversal may visit.
const MAX_NODE_CNT: u32 = 100_000;
/// Maximum packed bytes of one `cmsgpack.pack` result.
const MAX_OUTPUT_BYTES: usize = 64 * 1024 * 1024;

/// `cmsgpack` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("pack", Native::MsgPackPack),
  ("unpack", Native::MsgPackUnpack),
];

/// Installs the `cmsgpack` library.
pub(super) fn install(table: &TableRef) {
  let mut lib = table.borrow_mut();
  for &(name, native) in ENTRY_LI {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
  }
}

/// Dispatches one `cmsgpack` builtin.
pub(super) fn invoke<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::MsgPackPack => {
      let mut out = Vec::new();
      let mut st = PackState {
        active: Vec::new(),
        node_cnt: 0,
      };
      encode(ctx, &arg(arg_li, 0), &mut out, 0, &mut st)?;
      vec![string_value(out)]
    }
    Native::MsgPackUnpack => {
      let raw = bytes_arg(arg_li, 0)?;
      let mut cur = Cursor {
        raw: &raw,
        at: 0,
        node_cnt: 0,
      };
      let value = cur.decode(0)?;
      vec![value]
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

/// Bounds shared by one pack traversal.
struct PackState {
  active: Vec<*const RefCell<Table>>,
  node_cnt: u32,
}

fn encode<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  value: &Value,
  out: &mut Vec<u8>,
  depth: u32,
  st: &mut PackState,
) -> Result<()> {
  ctx.charge()?;
  st.node_cnt = st.node_cnt.saturating_add(1);
  if st.node_cnt > MAX_NODE_CNT {
    return Err(Error::Runtime("msgpack value has too many nodes"));
  }
  if out.len() > MAX_OUTPUT_BYTES {
    return Err(Error::Runtime("msgpack encoding is too large"));
  }
  match value {
    Value::Nil => out.push(0xc0),
    Value::Bool(false) => out.push(0xc2),
    Value::Bool(true) => out.push(0xc3),
    Value::Number(raw) => encode_number(*raw, out),
    Value::Str(raw) => encode_str(raw, out),
    Value::Table(table) => encode_table(ctx, table, out, depth + 1, st)?,
    Value::Func(_) | Value::Native(_) | Value::Thread(_) => {
      return Err(Error::Runtime("cannot pack a function value"));
    }
  }
  Ok(())
}

fn encode_number(raw: f64, out: &mut Vec<u8>) {
  if raw.is_finite() && raw.fract() == 0.0 && raw.abs() <= 9_007_199_254_740_992.0 {
    let signed = raw as i64;
    if signed >= 0 {
      encode_uint(signed as u64, out);
    } else {
      encode_int(signed, out);
    }
    return;
  }
  out.push(0xcb);
  out.extend_from_slice(&raw.to_be_bytes());
}

fn encode_uint(raw: u64, out: &mut Vec<u8>) {
  if raw < 0x80 {
    out.push(raw as u8);
  } else if raw <= 0xff {
    out.push(0xcc);
    out.push(raw as u8);
  } else if raw <= 0xffff {
    out.push(0xcd);
    out.extend_from_slice(&(raw as u16).to_be_bytes());
  } else if raw <= 0xffff_ffff {
    out.push(0xce);
    out.extend_from_slice(&(raw as u32).to_be_bytes());
  } else {
    out.push(0xcf);
    out.extend_from_slice(&raw.to_be_bytes());
  }
}

fn encode_int(raw: i64, out: &mut Vec<u8>) {
  if raw >= -32 {
    out.push((raw as i8) as u8);
  } else if raw >= i64::from(i8::MIN) {
    out.push(0xd0);
    out.push((raw as i8) as u8);
  } else if raw >= i64::from(i16::MIN) {
    out.push(0xd1);
    out.extend_from_slice(&(raw as i16).to_be_bytes());
  } else if raw >= i64::from(i32::MIN) {
    out.push(0xd2);
    out.extend_from_slice(&(raw as i32).to_be_bytes());
  } else {
    out.push(0xd3);
    out.extend_from_slice(&raw.to_be_bytes());
  }
}

fn encode_str(raw: &[u8], out: &mut Vec<u8>) {
  let len = raw.len();
  if len < 32 {
    out.push(0xa0 | len as u8);
  } else if len <= 0xff {
    out.push(0xd9);
    out.push(len as u8);
  } else if len <= 0xffff {
    out.push(0xda);
    out.extend_from_slice(&(len as u16).to_be_bytes());
  } else {
    out.push(0xdb);
    out.extend_from_slice(&(len as u32).to_be_bytes());
  }
  out.extend_from_slice(raw);
}

fn encode_table<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  table: &TableRef,
  out: &mut Vec<u8>,
  depth: u32,
  st: &mut PackState,
) -> Result<()> {
  if depth > MAX_DEPTH {
    return Err(Error::Runtime("msgpack nesting is too deep"));
  }
  let ptr = Rc::as_ptr(table);
  if st.active.contains(&ptr) {
    return Err(Error::Runtime("cannot pack a cyclic table"));
  }
  st.active.push(ptr);
  let result = encode_table_inner(ctx, table, out, depth, st);
  st.active.pop();
  result
}

fn encode_table_inner<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  table: &TableRef,
  out: &mut Vec<u8>,
  depth: u32,
  st: &mut PackState,
) -> Result<()> {
  let (len, field_cnt) = {
    let table = table.borrow();
    (table.length() as usize, table.field_cnt())
  };
  if field_cnt == len {
    encode_head(0x90, 0xdc, 0xdd, len, out);
    let item_li: Vec<Value> = {
      let table = table.borrow();
      (1..=len)
        .map(|idx| table.raw_get(&Key::Number(Key::number_bits(idx as f64))))
        .collect()
    };
    for item in &item_li {
      encode(ctx, item, out, depth, st)?;
    }
    return Ok(());
  }
  encode_head(0x80, 0xde, 0xdf, field_cnt, out);
  let entry_li: Vec<(Key, Value)> = {
    let table = table.borrow();
    table
      .entry_li()
      .map(|(key, value)| (key.clone(), value.clone()))
      .collect()
  };
  for (key, value) in &entry_li {
    match key {
      Key::Str(raw) => encode_str(raw, out),
      Key::Number(bits) => encode_number(f64::from_bits(*bits), out),
      Key::Bool(raw) => out.push(if *raw { 0xc3 } else { 0xc2 }),
      _ => return Err(Error::Runtime("cannot pack a non-scalar key")),
    }
    encode(ctx, value, out, depth, st)?;
  }
  Ok(())
}

fn encode_head(fix: u8, code16: u8, code32: u8, len: usize, out: &mut Vec<u8>) {
  if len < 16 {
    out.push(fix | len as u8);
  } else if len <= 0xffff {
    out.push(code16);
    out.extend_from_slice(&(len as u16).to_be_bytes());
  } else {
    out.push(code32);
    out.extend_from_slice(&(len as u32).to_be_bytes());
  }
}

struct Cursor<'a> {
  raw: &'a [u8],
  at: usize,
  node_cnt: u32,
}

impl Cursor<'_> {
  fn byte(&mut self) -> Result<u8> {
    let byte = *self
      .raw
      .get(self.at)
      .ok_or(Error::Runtime("truncated msgpack payload"))?;
    self.at += 1;
    Ok(byte)
  }

  fn take(&mut self, len: usize) -> Result<&[u8]> {
    let slice = self
      .raw
      .get(self.at..self.at + len)
      .ok_or(Error::Runtime("truncated msgpack payload"))?;
    self.at += len;
    Ok(slice)
  }

  fn be_u16(&mut self) -> Result<u16> {
    let raw = self.take(2)?;
    Ok(u16::from_be_bytes([raw[0], raw[1]]))
  }

  fn be_u32(&mut self) -> Result<u32> {
    let raw = self.take(4)?;
    Ok(u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]))
  }

  fn be_u64(&mut self) -> Result<u64> {
    let raw = self.take(8)?;
    Ok(u64::from_be_bytes([
      raw[0], raw[1], raw[2], raw[3], raw[4], raw[5], raw[6], raw[7],
    ]))
  }

  fn decode(&mut self, depth: u32) -> Result<Value> {
    if depth > MAX_DEPTH {
      return Err(Error::Runtime("msgpack nesting is too deep"));
    }
    self.node_cnt = self.node_cnt.saturating_add(1);
    if self.node_cnt > MAX_NODE_CNT {
      return Err(Error::Runtime("msgpack payload has too many nodes"));
    }
    let head = self.byte()?;
    let value = match head {
      0x00..=0x7f => Value::Number(f64::from(head)),
      0x80..=0x8f => self.decode_map(usize::from(head & 0x0f), depth + 1)?,
      0x90..=0x9f => self.decode_array(usize::from(head & 0x0f), depth + 1)?,
      0xa0..=0xbf => {
        let len = usize::from(head & 0x1f);
        string_value(self.take(len)?.to_vec())
      }
      0xc0 => Value::Nil,
      0xc2 => Value::Bool(false),
      0xc3 => Value::Bool(true),
      0xc4..=0xc6 => {
        let len = self.bin_len(head)?;
        string_value(self.take(len)?.to_vec())
      }
      0xca => {
        let raw = self.be_u32()?;
        Value::Number(f64::from(f32::from_bits(raw)))
      }
      0xcb => Value::Number(f64::from_bits(self.be_u64()?)),
      0xcc => Value::Number(f64::from(self.byte()?)),
      0xcd => Value::Number(f64::from(self.be_u16()?)),
      0xce => Value::Number(f64::from(self.be_u32()?)),
      0xcf => Value::Number(self.be_u64()? as f64),
      0xd0 => Value::Number(f64::from(self.byte()? as i8)),
      0xd1 => Value::Number(f64::from(self.be_u16()? as i16)),
      0xd2 => Value::Number(f64::from(self.be_u32()? as i32)),
      0xd3 => Value::Number(self.be_u64()? as i64 as f64),
      0xd9..=0xdb => {
        let len = self.str_len(head)?;
        string_value(self.take(len)?.to_vec())
      }
      0xdc | 0xdd => {
        let len = if head == 0xdc {
          usize::from(self.be_u16()?)
        } else {
          self.be_u32()? as usize
        };
        self.decode_array(len, depth + 1)?
      }
      0xde | 0xdf => {
        let len = if head == 0xde {
          usize::from(self.be_u16()?)
        } else {
          self.be_u32()? as usize
        };
        self.decode_map(len, depth + 1)?
      }
      0xe0..=0xff => Value::Number(f64::from(head as i8)),
      _ => return Err(Error::Runtime("unsupported msgpack type")),
    };
    Ok(value)
  }

  fn bin_len(&mut self, head: u8) -> Result<usize> {
    Ok(match head {
      0xc4 => usize::from(self.byte()?),
      0xc5 => usize::from(self.be_u16()?),
      _ => self.be_u32()? as usize,
    })
  }

  fn str_len(&mut self, head: u8) -> Result<usize> {
    Ok(match head {
      0xd9 => usize::from(self.byte()?),
      0xda => usize::from(self.be_u16()?),
      _ => self.be_u32()? as usize,
    })
  }

  fn decode_array(&mut self, len: usize, depth: u32) -> Result<Value> {
    let table = Table::new_shared();
    {
      let mut table = table.borrow_mut();
      for idx in 1..=len {
        let value = self.decode(depth)?;
        table.raw_set(Key::Number(Key::number_bits(idx as f64)), value);
      }
    }
    Ok(Value::Table(table))
  }

  fn decode_map(&mut self, len: usize, depth: u32) -> Result<Value> {
    let table = Table::new_shared();
    {
      let mut table = table.borrow_mut();
      for _ in 0..len {
        let key = match self.decode(depth)? {
          Value::Str(raw) => Key::Str(raw),
          Value::Number(raw) => Key::Number(Key::number_bits(raw)),
          Value::Bool(raw) => Key::Bool(raw),
          _ => return Err(Error::Runtime("unsupported msgpack map key")),
        };
        let value = self.decode(depth)?;
        table.raw_set(key, value);
      }
    }
    Ok(Value::Table(table))
  }
}
