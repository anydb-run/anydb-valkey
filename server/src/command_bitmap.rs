//! Valkey bitmap and bitfield command dispatch over [`ValkeyStore`].

use core::str::from_utf8;

use anydb_kv::KvClient;
use anydb_valkey_store::{BitFieldOffset, BitFieldOp, BitFieldType, BitOp, BitOverflow, BitUnit};

use crate::{
  command_store::{
    arity_err, integer_reply, open_hook, parse_i64, parse_u64, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes one bitmap command or returns `false` when `name` is not one.
pub(crate) async fn exec_bitmap_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"SETBIT") {
    let [key, raw_offset, raw_value] = arg_li else {
      return arity_err(sink, b"SETBIT");
    };
    let Some(offset) = parse_u64(raw_offset) else {
      sink.error_body(b"ERR bit offset is not an integer or out of range")?;
      return Ok(true);
    };
    let value = match raw_value.as_slice() {
      b"0" => false,
      b"1" => true,
      _ => {
        sink.error_body(b"ERR bit is not an integer or out of range")?;
        return Ok(true);
      }
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.set_bit(key, offset, value).await {
      Ok(old) => integer_reply(sink, u64::from(old)),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"GETBIT") {
    let [key, raw_offset] = arg_li else {
      return arity_err(sink, b"GETBIT");
    };
    let Some(offset) = parse_u64(raw_offset) else {
      sink.error_body(b"ERR bit offset is not an integer or out of range")?;
      return Ok(true);
    };
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.get_bit(key, offset).await {
      Ok(bit) => integer_reply(sink, u64::from(bit)),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"BITCOUNT") {
    return cmd_bitcount(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BITPOS") {
    return cmd_bitpos(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BITOP") {
    return cmd_bitop(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BITFIELD") || name.eq_ignore_ascii_case(b"BITFIELD_RO") {
    return cmd_bitfield(ctx, name, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `BITCOUNT key [start end [BYTE|BIT]]`.
async fn cmd_bitcount<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"BITCOUNT");
  };
  let (range, unit) = match arg_li.get(1..).unwrap_or(&[]) {
    [] => (None, BitUnit::Byte),
    [raw_start, raw_end] => match (parse_i64(raw_start), parse_i64(raw_end)) {
      (Some(start), Some(end)) => (Some((start, end)), BitUnit::Byte),
      _ => {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      }
    },
    [raw_start, raw_end, raw_unit] => {
      let (Some(start), Some(end)) = (parse_i64(raw_start), parse_i64(raw_end)) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      let Some(unit) = parse_bit_unit(raw_unit) else {
        return syntax_err(sink);
      };
      (Some((start, end)), unit)
    }
    _ => return syntax_err(sink),
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.bit_count(key, range, unit).await {
    Ok(cnt) => integer_reply(sink, cnt),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `BITPOS key bit [start [end [BYTE|BIT]]]`.
async fn cmd_bitpos<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_bit)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"BITPOS");
  };
  let bit = match raw_bit.as_slice() {
    b"0" => false,
    b"1" => true,
    _ => {
      sink.error_body(b"ERR The bit argument must be 1 or 0.")?;
      return Ok(true);
    }
  };
  let mut unit = BitUnit::Byte;
  let range = match arg_li.get(2..).unwrap_or(&[]) {
    [] => None,
    [raw_start] => match parse_i64(raw_start) {
      Some(start) => Some((start, None)),
      None => {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      }
    },
    [raw_start, raw_end] => match (parse_i64(raw_start), parse_i64(raw_end)) {
      (Some(start), Some(end)) => Some((start, Some(end))),
      _ => {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      }
    },
    [raw_start, raw_end, raw_unit] => {
      let (Some(start), Some(end)) = (parse_i64(raw_start), parse_i64(raw_end)) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      let Some(parsed) = parse_bit_unit(raw_unit) else {
        return syntax_err(sink);
      };
      unit = parsed;
      Some((start, Some(end)))
    }
    _ => return syntax_err(sink),
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.bit_pos(key, bit, range, unit).await {
    Ok(pos) => sink.integer(pos).map(|()| true),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `BITOP AND|OR|XOR|NOT dst key [key...]`.
async fn cmd_bitop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(raw_op), Some(dst)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"BITOP");
  };
  let src_li = arg_li.get(2..).unwrap_or(&[]);
  if src_li.is_empty() {
    return arity_err(sink, b"BITOP");
  }
  let op = if raw_op.eq_ignore_ascii_case(b"AND") {
    BitOp::And
  } else if raw_op.eq_ignore_ascii_case(b"OR") {
    BitOp::Or
  } else if raw_op.eq_ignore_ascii_case(b"XOR") {
    BitOp::Xor
  } else if raw_op.eq_ignore_ascii_case(b"NOT") {
    BitOp::Not
  } else {
    return syntax_err(sink);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.bit_op_with_hook(op, dst, src_li, &hook).await {
    Ok(len) => integer_reply(sink, len),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `BITFIELD` and `BITFIELD_RO`.
async fn cmd_bitfield<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let readonly = name.eq_ignore_ascii_case(b"BITFIELD_RO");
  let Some(key) = arg_li.first() else {
    return arity_err(sink, name);
  };
  let Some(parsed) = parse_bitfield_arg(arg_li) else {
    return syntax_err(sink);
  };
  if readonly && (!parsed.read_only || parsed.has_overflow) {
    return syntax_err(sink);
  }
  let op_li = parsed.op_li;
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let res = if readonly {
    handle.bit_field_ro(key, &op_li).await
  } else {
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    handle.bit_field(key, &op_li).await
  };
  match res {
    Ok(val_li) => {
      sink.array_len(val_li.len())?;
      for val in val_li {
        match val {
          Some(val) => sink.integer(val)?,
          None => sink.null()?,
        }
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Whether a `BITFIELD` invocation only reads bits.
///
/// A `SET`/`INCRBY` operation or a malformed operation list counts as a write
/// so the read-only gates never admit a mutating invocation.
pub(crate) fn bitfield_is_read_only(arg_li: &[Vec<u8>]) -> bool {
  parse_bitfield_arg(arg_li).is_some_and(|parsed| parsed.read_only)
}

/// Parsed `BITFIELD` argument tail shared by execution and read-only gates.
struct BitfieldParse {
  /// Operations in wire order.
  op_li: Vec<BitFieldOp>,
  /// Whether every operation is a `GET`.
  read_only: bool,
  /// Whether the option list carried an `OVERFLOW` token.
  has_overflow: bool,
}

/// Parses `key [OVERFLOW ...] GET|SET|INCRBY ...` once for both callers.
fn parse_bitfield_arg(arg_li: &[Vec<u8>]) -> Option<BitfieldParse> {
  if arg_li.is_empty() {
    return None;
  }
  let mut op_li = Vec::new();
  let mut overflow = BitOverflow::Wrap;
  let mut read_only = true;
  let mut has_overflow = false;
  let mut idx = 1_usize;
  while let Some(token) = arg_li.get(idx) {
    if token.eq_ignore_ascii_case(b"OVERFLOW") {
      overflow = parse_bitfield_overflow(arg_li.get(idx + 1)?)?;
      has_overflow = true;
      idx += 2;
      continue;
    }
    let (op, next) = parse_bitfield_op(arg_li, idx, overflow)?;
    if !matches!(op, BitFieldOp::Get { .. }) {
      read_only = false;
    }
    op_li.push(op);
    idx = next;
  }
  Some(BitfieldParse {
    op_li,
    read_only,
    has_overflow,
  })
}

/// Parses one `OVERFLOW WRAP|SAT|FAIL` argument.
fn parse_bitfield_overflow(raw: &[u8]) -> Option<BitOverflow> {
  if raw.eq_ignore_ascii_case(b"WRAP") {
    Some(BitOverflow::Wrap)
  } else if raw.eq_ignore_ascii_case(b"SAT") {
    Some(BitOverflow::Sat)
  } else if raw.eq_ignore_ascii_case(b"FAIL") {
    Some(BitOverflow::Fail)
  } else {
    None
  }
}

/// Parses one `BITFIELD` operand starting at `idx`.
fn parse_bitfield_op(
  arg_li: &[Vec<u8>],
  idx: usize,
  overflow: BitOverflow,
) -> Option<(BitFieldOp, usize)> {
  let token = arg_li.get(idx)?;
  let is_get = token.eq_ignore_ascii_case(b"GET");
  let mut next = idx + 1;
  let kind = parse_bitfield_type(arg_li.get(next)?)?;
  next += 1;
  let offset = parse_bitfield_offset(arg_li.get(next)?)?;
  next += 1;
  if is_get {
    return Some((BitFieldOp::Get { kind, offset }, next));
  }
  if token.eq_ignore_ascii_case(b"SET") {
    let value = parse_i64(arg_li.get(next)?)?;
    return Some((
      BitFieldOp::Set {
        kind,
        offset,
        value,
        overflow,
      },
      next + 1,
    ));
  }
  if token.eq_ignore_ascii_case(b"INCRBY") {
    let increment = parse_i64(arg_li.get(next)?)?;
    return Some((
      BitFieldOp::IncrBy {
        kind,
        offset,
        increment,
        overflow,
      },
      next + 1,
    ));
  }
  None
}

/// Parses one `iN` or `uN` bitfield type.
fn parse_bitfield_type(raw: &[u8]) -> Option<BitFieldType> {
  let (&signed, width_raw) = raw.split_first()?;
  let signed = match signed {
    b'i' => true,
    b'u' => false,
    _ => return None,
  };
  let width = from_utf8(width_raw).ok()?.parse::<u8>().ok()?;
  BitFieldType::new(signed, width).ok()
}

/// Parses one absolute or `#`-multiplied bitfield offset.
fn parse_bitfield_offset(raw: &[u8]) -> Option<BitFieldOffset> {
  match raw.strip_prefix(b"#") {
    Some(mul) => Some(BitFieldOffset::Mul(parse_u64(mul)?)),
    None => Some(BitFieldOffset::Index(parse_u64(raw)?)),
  }
}

/// Parses the optional `BYTE` or `BIT` range unit.
fn parse_bit_unit(raw: &[u8]) -> Option<BitUnit> {
  if raw.eq_ignore_ascii_case(b"BYTE") {
    Some(BitUnit::Byte)
  } else if raw.eq_ignore_ascii_case(b"BIT") {
    Some(BitUnit::Bit)
  } else {
    None
  }
}

#[cfg(test)]
mod tests {
  use super::bitfield_is_read_only;

  fn arg(raw: &[&str]) -> Vec<Vec<u8>> {
    raw.iter().map(|part| part.as_bytes().to_vec()).collect()
  }

  #[test]
  fn bitfield_read_only_overflow_boundary() {
    for raw in [
      &["bf"][..],
      &["bf", "GET", "u8", "0"][..],
      &["bf", "OVERFLOW", "WRAP", "GET", "u8", "0"][..],
      &["bf", "OVERFLOW", "SAT", "GET", "u8", "0"][..],
      &["bf", "OVERFLOW", "FAIL", "GET", "u8", "0"][..],
      &[
        "bf", "OVERFLOW", "WRAP", "OVERFLOW", "FAIL", "GET", "u8", "0",
      ][..],
      &[
        "bf", "OVERFLOW", "SAT", "GET", "u8", "0", "OVERFLOW", "WRAP", "GET", "u8", "1",
      ][..],
    ] {
      assert!(bitfield_is_read_only(&arg(raw)), "{raw:?}");
    }
    for raw in [
      &[][..],
      &["bf", "OVERFLOW"][..],
      &["bf", "OVERFLOW", "BAD", "GET", "u8", "0"][..],
      &["bf", "SET", "u8", "0", "1"][..],
      &["bf", "OVERFLOW", "SAT", "SET", "u8", "0", "1"][..],
      &["bf", "GET", "u8", "0", "INCRBY", "u8", "0", "1"][..],
      &["bf", "OVERFLOW", "FAIL", "INCRBY", "u8", "0", "1"][..],
      &["bf", "GET", "u8"][..],
    ] {
      assert!(!bitfield_is_read_only(&arg(raw)), "{raw:?}");
    }
  }
}
