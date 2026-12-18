//! 32-bit `bit` library compatible with LuaBitOp.

use std::rc::Rc;

use super::{arg, number_arg, string_value};
use crate::{
  Result,
  builtin::Native,
  rt::{Key, TableRef, Value},
};

/// `bit` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("band", Native::BitBand),
  ("bor", Native::BitBor),
  ("bxor", Native::BitBxor),
  ("bnot", Native::BitBnot),
  ("lshift", Native::BitLshift),
  ("rshift", Native::BitRshift),
  ("arshift", Native::BitArshift),
  ("rol", Native::BitRol),
  ("ror", Native::BitRor),
  ("bswap", Native::BitBswap),
  ("tobit", Native::BitTobit),
  ("tohex", Native::BitTohex),
];

/// Installs the `bit` library.
pub(super) fn install(table: &TableRef) {
  let mut lib = table.borrow_mut();
  for &(name, native) in ENTRY_LI {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
  }
}

/// Dispatches one `bit` builtin.
pub(super) fn invoke(native: Native, arg_li: &[Value]) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::BitBand => vec![signed(fold(arg_li, u32::MAX, |acc, raw| acc & raw)?)],
    Native::BitBor => vec![signed(fold(arg_li, 0, |acc, raw| acc | raw)?)],
    Native::BitBxor => vec![signed(fold(arg_li, 0, |acc, raw| acc ^ raw)?)],
    Native::BitBnot => vec![signed(!raw_bit(arg(arg_li, 0)))],
    Native::BitLshift => {
      let raw = raw_bit(arg(arg_li, 0));
      vec![signed(shift_left(raw, number_arg(arg_li, 1)? as i32))]
    }
    Native::BitRshift => {
      let raw = raw_bit(arg(arg_li, 0));
      vec![signed(shift_right(raw, number_arg(arg_li, 1)? as i32))]
    }
    Native::BitArshift => {
      let raw = raw_bit(arg(arg_li, 0)) as i32;
      let shift = number_arg(arg_li, 1)? as i32;
      let value = if shift < 0 {
        (raw as u32).wrapping_shl(shift.unsigned_abs()) as i32
      } else if shift >= 32 {
        raw >> 31
      } else {
        raw >> shift
      };
      vec![signed(value as u32)]
    }
    Native::BitRol => {
      let raw = raw_bit(arg(arg_li, 0));
      let shift = (number_arg(arg_li, 1)? as i32) & 31;
      vec![signed(raw.rotate_left(shift.unsigned_abs()))]
    }
    Native::BitRor => {
      let raw = raw_bit(arg(arg_li, 0));
      let shift = (number_arg(arg_li, 1)? as i32) & 31;
      vec![signed(raw.rotate_right(shift.unsigned_abs()))]
    }
    Native::BitBswap => vec![signed(raw_bit(arg(arg_li, 0)).swap_bytes())],
    Native::BitTobit => vec![signed(raw_bit(arg(arg_li, 0)))],
    Native::BitTohex => {
      let raw = raw_bit(arg(arg_li, 0));
      let width = arg_li.get(1).and_then(Value::to_number).unwrap_or(8.0) as i32;
      vec![string_value(to_hex(raw, width))]
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn fold(arg_li: &[Value], init: u32, op: impl Fn(u32, u32) -> u32) -> Result<u32> {
  let mut acc = init;
  for value in arg_li {
    let raw = value.to_number().unwrap_or(0.0) as i64 as u32;
    acc = op(acc, raw);
  }
  Ok(acc)
}

fn raw_bit(value: Value) -> u32 {
  value.to_number().unwrap_or(0.0) as i64 as u32
}

fn signed(raw: u32) -> Value {
  Value::Number(f64::from(raw as i32))
}

fn shift_left(raw: u32, shift: i32) -> u32 {
  if shift < 0 {
    shift_right(raw, shift.saturating_neg())
  } else if shift >= 32 {
    0
  } else {
    raw << shift
  }
}

fn shift_right(raw: u32, shift: i32) -> u32 {
  if shift < 0 {
    shift_left(raw, shift.saturating_neg())
  } else if shift >= 32 {
    0
  } else {
    raw >> shift
  }
}

fn to_hex(raw: u32, width: i32) -> Vec<u8> {
  const UPPER: &[u8; 16] = b"0123456789ABCDEF";
  const LOWER: &[u8; 16] = b"0123456789abcdef";
  let upper = width < 0;
  let digits = width.unsigned_abs().clamp(1, 8) as usize;
  let digits_li = if upper { UPPER } else { LOWER };
  let mut out = Vec::with_capacity(digits);
  for idx in (0..digits).rev() {
    let nibble = ((raw >> (idx * 4)) & 0xf) as usize;
    out.push(digits_li[nibble]);
  }
  out
}
