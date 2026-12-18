//! `math` library with deterministic behavior.

use core::f64::consts::PI;
use std::rc::Rc;

use super::{arg, number_arg};
use crate::{
  Error, Result,
  builtin::Native,
  host::LuaHost,
  rt::{Key, TableRef, Value},
  vm::Ctx,
};

/// `math` entries installed from this module.
pub(super) const ENTRY_LI: &[(&str, Native)] = &[
  ("floor", Native::MathFloor),
  ("ceil", Native::MathCeil),
  ("abs", Native::MathAbs),
  ("max", Native::MathMax),
  ("min", Native::MathMin),
  ("sqrt", Native::MathSqrt),
  ("pow", Native::MathPow),
  ("fmod", Native::MathFmod),
  ("modf", Native::MathModf),
  ("exp", Native::MathExp),
  ("log", Native::MathLog),
  ("log10", Native::MathLog10),
  ("sin", Native::MathSin),
  ("cos", Native::MathCos),
  ("tan", Native::MathTan),
  ("asin", Native::MathAsin),
  ("acos", Native::MathAcos),
  ("atan", Native::MathAtan),
  ("atan2", Native::MathAtan2),
  ("deg", Native::MathDeg),
  ("rad", Native::MathRad),
  ("random", Native::MathRandom),
  ("randomseed", Native::MathRandomSeed),
  ("frexp", Native::MathFrexp),
  ("ldexp", Native::MathLdexp),
];

/// Installs the `math` library.
pub(super) fn install(table: &TableRef) {
  let mut lib = table.borrow_mut();
  for &(name, native) in ENTRY_LI {
    lib.raw_set(Key::Str(Rc::from(name.as_bytes())), Value::Native(native));
  }
  lib.raw_set(
    Key::Str(Rc::from(b"huge".as_slice())),
    Value::Number(f64::INFINITY),
  );
  lib.raw_set(Key::Str(Rc::from(b"pi".as_slice())), Value::Number(PI));
}

/// Dispatches one `math` builtin.
pub(super) fn invoke<H: LuaHost>(
  ctx: &mut Ctx<'_, H>,
  native: Native,
  arg_li: &[Value],
) -> Result<Option<Vec<Value>>> {
  let out = match native {
    Native::MathFloor => vec![Value::Number(number_arg(arg_li, 0)?.floor())],
    Native::MathCeil => vec![Value::Number(number_arg(arg_li, 0)?.ceil())],
    Native::MathAbs => vec![Value::Number(number_arg(arg_li, 0)?.abs())],
    Native::MathSqrt => vec![Value::Number(number_arg(arg_li, 0)?.sqrt())],
    Native::MathPow => vec![Value::Number(
      number_arg(arg_li, 0)?.powf(number_arg(arg_li, 1)?),
    )],
    Native::MathFmod => vec![Value::Number(
      number_arg(arg_li, 0)? % number_arg(arg_li, 1)?,
    )],
    Native::MathModf => {
      let raw = number_arg(arg_li, 0)?;
      let int = raw.trunc();
      vec![Value::Number(int), Value::Number(raw - int)]
    }
    Native::MathExp => vec![Value::Number(number_arg(arg_li, 0)?.exp())],
    Native::MathLog => vec![Value::Number(number_arg(arg_li, 0)?.ln())],
    Native::MathLog10 => vec![Value::Number(number_arg(arg_li, 0)?.log10())],
    Native::MathSin => vec![Value::Number(number_arg(arg_li, 0)?.sin())],
    Native::MathCos => vec![Value::Number(number_arg(arg_li, 0)?.cos())],
    Native::MathTan => vec![Value::Number(number_arg(arg_li, 0)?.tan())],
    Native::MathAsin => vec![Value::Number(number_arg(arg_li, 0)?.asin())],
    Native::MathAcos => vec![Value::Number(number_arg(arg_li, 0)?.acos())],
    Native::MathAtan => vec![Value::Number(number_arg(arg_li, 0)?.atan())],
    Native::MathAtan2 => vec![Value::Number(
      number_arg(arg_li, 0)?.atan2(number_arg(arg_li, 1)?),
    )],
    Native::MathDeg => vec![Value::Number(number_arg(arg_li, 0)?.to_degrees())],
    Native::MathRad => vec![Value::Number(number_arg(arg_li, 0)?.to_radians())],
    Native::MathRandom => vec![random(ctx, arg_li)?],
    Native::MathRandomSeed => {
      let seed = arg(arg_li, 0).to_number().unwrap_or(0.0);
      ctx.set_rng(seed as u64);
      Vec::new()
    }
    Native::MathFrexp => {
      let (mantissa, exp) = frexp(number_arg(arg_li, 0)?);
      vec![Value::Number(mantissa), Value::Number(f64::from(exp))]
    }
    Native::MathLdexp => vec![Value::Number(ldexp(
      number_arg(arg_li, 0)?,
      number_arg(arg_li, 1)? as i32,
    ))],
    Native::MathMax => {
      let mut best = number_arg(arg_li, 0)?;
      for value in arg_li.iter().skip(1) {
        let raw = value.to_number().ok_or(Error::Runtime("number expected"))?;
        if raw > best {
          best = raw;
        }
      }
      vec![Value::Number(best)]
    }
    Native::MathMin => {
      let mut best = number_arg(arg_li, 0)?;
      for value in arg_li.iter().skip(1) {
        let raw = value.to_number().ok_or(Error::Runtime("number expected"))?;
        if raw < best {
          best = raw;
        }
      }
      vec![Value::Number(best)]
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn random<H: LuaHost>(ctx: &mut Ctx<'_, H>, arg_li: &[Value]) -> Result<Value> {
  let bits = ctx.random_u64();
  let unit = (bits >> 11) as f64 / ((1u64 << 53) as f64);
  let Some(first) = arg_li.first() else {
    return Ok(Value::Number(unit));
  };
  let low = first.to_number().ok_or(Error::Runtime("number expected"))?;
  if arg_li.len() >= 2 {
    let high = number_arg(arg_li, 1)?;
    if low > high {
      return Err(Error::Runtime("interval is empty"));
    }
    let span = (high - low + 1.0) as u64;
    return Ok(Value::Number(low + (bits % span.max(1)) as f64));
  }
  if low < 1.0 {
    return Err(Error::Runtime("interval is empty"));
  }
  Ok(Value::Number(1.0 + (bits % (low as u64).max(1)) as f64))
}

fn frexp(raw: f64) -> (f64, i32) {
  if raw == 0.0 || raw.is_nan() || raw.is_infinite() {
    return (raw, 0);
  }
  let exp = raw.abs().log2().floor() as i32 + 1;
  let mantissa = raw / 2f64.powi(exp);
  (mantissa, exp)
}

fn ldexp(raw: f64, exp: i32) -> f64 {
  raw * 2f64.powi(exp)
}
