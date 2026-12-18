//! `string.format` with the full Lua 5.1 conversion set.

use core::iter::repeat_n;

use crate::{Error, Result, rt::Value};

/// Formats one Lua format string.
pub(super) fn format(fmt: &[u8], arg_li: &[Value]) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(fmt.len() + 16);
  let mut at = 0usize;
  let mut arg_idx = 0usize;
  while let Some(&ch) = fmt.get(at) {
    if ch != b'%' {
      out.push(ch);
      at += 1;
      continue;
    }
    at += 1;
    let mut flag = Flags::default();
    while let Some(&next) = fmt.get(at) {
      match next {
        b'-' => flag.left = true,
        b'+' => flag.plus = true,
        b' ' => flag.space = true,
        b'#' => flag.alt = true,
        b'0' => flag.zero = true,
        _ => break,
      }
      at += 1;
    }
    let mut width = 0usize;
    while let Some(&next) = fmt.get(at) {
      if !next.is_ascii_digit() {
        break;
      }
      width = width * 10 + usize::from(next - b'0');
      at += 1;
    }
    let mut prec = None;
    if fmt.get(at) == Some(&b'.') {
      at += 1;
      let mut value = 0usize;
      while let Some(&next) = fmt.get(at) {
        if !next.is_ascii_digit() {
          break;
        }
        value = value * 10 + usize::from(next - b'0');
        at += 1;
      }
      prec = Some(value.min(64));
    }
    let Some(&conv) = fmt.get(at) else {
      return Err(Error::Runtime("invalid format string"));
    };
    at += 1;
    let value = arg_li.get(arg_idx).cloned().unwrap_or_default();
    match conv {
      b'%' => out.push(b'%'),
      b's' => {
        arg_idx += 1;
        let text = value
          .to_bytes()
          .ok_or(Error::Runtime("string.format %s expects a string"))?;
        let text = match prec {
          Some(limit) if text.len() > limit => text.get(..limit).unwrap_or(&text).to_vec(),
          _ => text,
        };
        pad(&mut out, &text, width, flag.left, false);
      }
      b'c' => {
        arg_idx += 1;
        let code = value.to_number().unwrap_or(0.0) as i64;
        if !(0..=255).contains(&code) {
          return Err(Error::Runtime("string.format %c out of range"));
        }
        out.push(code as u8);
      }
      b'd' | b'i' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0) as i64;
        let sign = sign_of(raw < 0, flag);
        let body = raw.unsigned_abs().to_string().into_bytes();
        numeric(&mut out, &sign, &body, width, &flag);
      }
      b'u' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0) as i64 as u64;
        numeric(&mut out, &[], raw.to_string().as_bytes(), width, &flag);
      }
      b'o' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0) as i64 as u64;
        let mut body = to_base(raw, 8, false);
        if flag.alt {
          body.splice(0..0, *b"0");
        }
        numeric(&mut out, &[], &body, width, &flag);
      }
      b'x' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0) as i64 as u64;
        let mut body = to_base(raw, 16, false);
        if flag.alt {
          body.splice(0..0, b"0x".iter().copied());
        }
        numeric(&mut out, &[], &body, width, &flag);
      }
      b'X' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0) as i64 as u64;
        let mut body = to_base(raw, 16, true);
        if flag.alt {
          body.splice(0..0, b"0X".iter().copied());
        }
        numeric(&mut out, &[], &body, width, &flag);
      }
      b'f' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0);
        let prec = prec.unwrap_or(6);
        let mut body = fixed(raw.abs(), prec);
        if flag.alt && prec == 0 {
          body.push(b'.');
        }
        numeric(&mut out, &sign_of(raw < 0.0, flag), &body, width, &flag);
      }
      b'e' | b'E' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0);
        let prec = prec.unwrap_or(6);
        let body = exponent(raw.abs(), prec, conv == b'E');
        numeric(&mut out, &sign_of(raw < 0.0, flag), &body, width, &flag);
      }
      b'g' | b'G' => {
        arg_idx += 1;
        let raw = value.to_number().unwrap_or(0.0);
        let prec = prec.unwrap_or(6).max(1);
        let body = general(raw.abs(), prec, conv == b'G', flag.alt);
        numeric(&mut out, &sign_of(raw < 0.0, flag), &body, width, &flag);
      }
      b'q' => {
        arg_idx += 1;
        quote(&mut out, &value)?;
      }
      _ => return Err(Error::Runtime("invalid format option")),
    }
  }
  Ok(out)
}

#[derive(Default, Clone, Copy)]
struct Flags {
  left: bool,
  plus: bool,
  space: bool,
  alt: bool,
  zero: bool,
}

fn sign_of(negative: bool, flag: Flags) -> Vec<u8> {
  if negative {
    vec![b'-']
  } else if flag.plus {
    vec![b'+']
  } else if flag.space {
    vec![b' ']
  } else {
    Vec::new()
  }
}

fn pad(out: &mut Vec<u8>, text: &[u8], width: usize, left: bool, zero: bool) {
  let fill = width.saturating_sub(text.len());
  if left {
    out.extend_from_slice(text);
    out.extend(repeat_n(b' ', fill));
  } else {
    out.extend(repeat_n(if zero { b'0' } else { b' ' }, fill));
    out.extend_from_slice(text);
  }
}

fn numeric(out: &mut Vec<u8>, sign: &[u8], body: &[u8], width: usize, flag: &Flags) {
  let total = sign.len() + body.len();
  let fill = width.saturating_sub(total);
  if flag.left {
    out.extend_from_slice(sign);
    out.extend_from_slice(body);
    out.extend(repeat_n(b' ', fill));
    return;
  }
  if flag.zero {
    out.extend_from_slice(sign);
    out.extend(repeat_n(b'0', fill));
    out.extend_from_slice(body);
    return;
  }
  out.extend(repeat_n(b' ', fill));
  out.extend_from_slice(sign);
  out.extend_from_slice(body);
}

fn to_base(mut raw: u64, base: u64, upper: bool) -> Vec<u8> {
  const LOWER: &[u8; 16] = b"0123456789abcdef";
  const UPPER: &[u8; 16] = b"0123456789ABCDEF";
  let digit_set = if upper { UPPER } else { LOWER };
  if raw == 0 {
    return vec![b'0'];
  }
  let mut out = Vec::new();
  while raw > 0 {
    out.push(digit_set[(raw % base) as usize]);
    raw /= base;
  }
  out.reverse();
  out
}

fn fixed(raw: f64, prec: usize) -> Vec<u8> {
  format!("{raw:.prec$}").into_bytes()
}

fn exponent(raw: f64, prec: usize, upper: bool) -> Vec<u8> {
  let text = format!("{raw:.prec$e}");
  let (mantissa, exp) = text.split_once('e').unwrap_or((&text, "0"));
  let exp: i32 = exp.parse().unwrap_or(0);
  let mut out = mantissa.as_bytes().to_vec();
  out.push(if upper { b'E' } else { b'e' });
  out.extend_from_slice(format!("{exp:+03}").as_bytes());
  out
}

fn general(raw: f64, prec: usize, upper: bool, alt: bool) -> Vec<u8> {
  if raw == 0.0 {
    if !alt {
      return b"0".to_vec();
    }
    return if prec <= 1 {
      b"0.".to_vec()
    } else {
      fixed(raw, prec - 1)
    };
  }
  let exp = raw.abs().log10().floor() as i32;
  let mut body = if exp < -4 || exp >= prec as i32 {
    exponent(raw, prec.saturating_sub(1), upper)
  } else {
    let decimal_cnt = (prec as i32 - 1 - exp).max(0) as usize;
    fixed(raw, decimal_cnt)
  };
  if !alt {
    trim_zero(&mut body);
  }
  body
}

fn trim_zero(body: &mut Vec<u8>) {
  let Some(dot) = body.iter().position(|byte| *byte == b'.') else {
    return;
  };
  let exp_at = body
    .iter()
    .position(|byte| matches!(byte, b'e' | b'E'))
    .unwrap_or(body.len());
  let mut end = exp_at;
  while end > dot + 1 && body.get(end - 1) == Some(&b'0') {
    end -= 1;
  }
  if end == dot + 1 {
    end = dot;
  }
  body.drain(end..exp_at);
}

fn quote(out: &mut Vec<u8>, value: &Value) -> Result<()> {
  let raw = value
    .to_bytes()
    .ok_or(Error::Runtime("string.format %q expects a string"))?;
  out.push(b'"');
  for (idx, byte) in raw.iter().enumerate() {
    match byte {
      b'"' => out.extend_from_slice(b"\\\""),
      b'\\' => out.extend_from_slice(b"\\\\"),
      b'\n' => out.extend_from_slice(b"\\n"),
      b'\r' => out.extend_from_slice(b"\\r"),
      0 => {
        let next_digit = raw.get(idx + 1).is_some_and(u8::is_ascii_digit);
        if next_digit {
          out.extend_from_slice(b"\\000");
        } else {
          out.extend_from_slice(b"\\0");
        }
      }
      other if *other < 32 || *other == 127 => {
        out.extend_from_slice(format!("\\{other:03}").as_bytes());
      }
      other => out.push(*other),
    }
  }
  out.push(b'"');
  Ok(())
}
