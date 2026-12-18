//! Valkey 9.x conditional string commands (`MSETEX`, `DELEX`, `DELIFEQ`, `INCREX`).

use core::{mem::discriminant, str::from_utf8};

use anydb_kv::KvClient;
use anydb_valkey_store::{
  Error as StoreError, Expire, IncrexCfg, IncrexCond, IncrexDelta, IncrexExpire, IncrexOutcome,
  MSetExCfg, ValueCond,
};

use crate::{
  command_store::{
    arity_err, bool_reply, format_f64, open, open_hook, parse_i64, parse_kv_pair_li, store_err,
    syntax_err,
  },
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Upper bound of second-based TTLs before scaling to milliseconds.
const SEC_TTL_MAX: i64 = i64::MAX / 1_000;
/// Shared integer error body.
const ERR_INT: &[u8] = b"ERR value is not an integer or out of range";

/// Raw parsed expiry kind before numeric validation.
#[derive(Clone, Copy)]
enum RawExpire<'a> {
  Ex(&'a [u8]),
  Px(&'a [u8]),
  ExAt(&'a [u8]),
  PxAt(&'a [u8]),
}

impl RawExpire<'_> {
  fn parse_positive(self, cmd: &str, sink: &mut ReplySink<'_>) -> Result<Option<Expire>> {
    let raw = match self {
      Self::Ex(raw) | Self::Px(raw) | Self::ExAt(raw) | Self::PxAt(raw) => raw,
    };
    let Some(val) = parse_i64(raw) else {
      sink.error_body(ERR_INT)?;
      return Ok(None);
    };
    let is_sec = matches!(self, Self::Ex(_) | Self::ExAt(_));
    if val <= 0 || (is_sec && val > SEC_TTL_MAX) {
      let msg = format!("ERR invalid expire time in '{cmd}' command");
      sink.error_body(msg.as_bytes())?;
      return Ok(None);
    }
    let raw_u64 = val as u64;
    Ok(Some(match self {
      Self::Ex(_) => Expire::Ex(raw_u64),
      Self::Px(_) => Expire::Px(raw_u64),
      Self::ExAt(_) => Expire::ExAt(raw_u64),
      Self::PxAt(_) => Expire::PxAt(raw_u64),
    }))
  }
}

/// Serves `MSETEX numkeys key value ... [NX|XX] [EX|PX|EXAT|PXAT ttl | KEEPTTL]`.
pub(crate) async fn cmd_msetex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() < 3 {
    return arity_err(sink, b"MSETEX");
  }
  let Some(numkeys) = parse_i64(&arg_li[0]).filter(|&n| (1..=i64::from(i32::MAX)).contains(&n))
  else {
    sink.error_body(b"ERR invalid numkeys value or out of range")?;
    return Ok(true);
  };
  let Some(pairs_end) = (numkeys as usize)
    .checked_mul(2)
    .and_then(|span| span.checked_add(1))
  else {
    return syntax_err(sink);
  };
  if pairs_end > arg_li.len() {
    return syntax_err(sink);
  }
  let mut nx = false;
  let mut xx = false;
  let mut keep_ttl = false;
  let mut raw_expire: Option<RawExpire<'_>> = None;
  let opt_li = &arg_li[pairs_end..];
  let mut idx = 0_usize;
  while let Some(opt) = opt_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"NX") {
      if xx {
        return syntax_err(sink);
      }
      nx = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if nx {
        return syntax_err(sink);
      }
      xx = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"KEEPTTL") {
      if raw_expire.is_some() {
        return syntax_err(sink);
      }
      keep_ttl = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"EX")
      || opt.eq_ignore_ascii_case(b"PX")
      || opt.eq_ignore_ascii_case(b"EXAT")
      || opt.eq_ignore_ascii_case(b"PXAT")
    {
      if keep_ttl {
        return syntax_err(sink);
      }
      let Some(val) = opt_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      let next = if opt.eq_ignore_ascii_case(b"EX") {
        RawExpire::Ex(val)
      } else if opt.eq_ignore_ascii_case(b"PX") {
        RawExpire::Px(val)
      } else if opt.eq_ignore_ascii_case(b"EXAT") {
        RawExpire::ExAt(val)
      } else {
        RawExpire::PxAt(val)
      };
      if let Some(prev) = raw_expire
        && discriminant(&prev) != discriminant(&next)
      {
        return syntax_err(sink);
      }
      raw_expire = Some(next);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let expire = match raw_expire {
    Some(raw) => match raw.parse_positive("msetex", sink)? {
      Some(expire) => Some(expire),
      None => return Ok(true),
    },
    None => None,
  };
  let pair_li = parse_kv_pair_li(&arg_li[1..pairs_end]);
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let cfg = MSetExCfg {
    nx,
    xx,
    expire,
    keep_ttl,
  };
  match handle.msetex_with_hook(&pair_li, cfg, &hook).await {
    Ok(applied) => bool_reply(sink, applied),
    Err(err) => {
      if matches!(err, StoreError::Overflow | StoreError::InvalidExpire) {
        sink.error_body(b"ERR invalid expire time in 'msetex' command")?;
        return Ok(true);
      }
      store_err(sink, err)
    }
  }
}

/// Serves `DELEX key <IFEQ|IFNE> value`.
pub(crate) async fn cmd_delex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, opt, target] = arg_li else {
    return arity_err(sink, b"DELEX");
  };
  let cond = if opt.eq_ignore_ascii_case(b"IFEQ") {
    ValueCond::Eq(target.as_slice())
  } else if opt.eq_ignore_ascii_case(b"IFNE") {
    ValueCond::Ne(target.as_slice())
  } else {
    return syntax_err(sink);
  };
  exec_delex(ctx, key, cond, sink).await
}

/// Serves `DELIFEQ key value`.
pub(crate) async fn cmd_delifeq<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, target] = arg_li else {
    return arity_err(sink, b"DELIFEQ");
  };
  exec_delex(ctx, key, ValueCond::Eq(target.as_slice()), sink).await
}

async fn exec_delex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  key: &[u8],
  cond: ValueCond<'_>,
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.delex_with_hook(key, cond, &hook).await {
    Ok((deleted, _)) => bool_reply(sink, deleted),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `INCREX key [NX|XX] [EX|PX|EXAT|PXAT ttl|PERSIST] [ENX] [BYINT n|BYFLOAT f] [LBOUND lo] [UBOUND hi] [SATURATE]`.
pub(crate) async fn cmd_increx<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"INCREX");
  };
  let mut cond = IncrexCond::None;
  let mut persist = false;
  let mut raw_expire: Option<RawExpire<'_>> = None;
  let mut enx = false;
  let mut by_int: Option<&[u8]> = None;
  let mut by_float: Option<&[u8]> = None;
  let mut raw_lbound: Option<&[u8]> = None;
  let mut raw_ubound: Option<&[u8]> = None;
  let mut saturate = false;

  let opt_li = &arg_li[1..];
  let mut idx = 0_usize;
  while let Some(opt) = opt_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"NX") {
      if cond != IncrexCond::None {
        return syntax_err(sink);
      }
      cond = IncrexCond::Nx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if cond != IncrexCond::None {
        return syntax_err(sink);
      }
      cond = IncrexCond::Xx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"PERSIST") {
      if persist || raw_expire.is_some() || enx {
        return syntax_err(sink);
      }
      persist = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"ENX") {
      if enx || persist {
        return syntax_err(sink);
      }
      enx = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"SATURATE") {
      if saturate {
        return syntax_err(sink);
      }
      saturate = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"EX")
      || opt.eq_ignore_ascii_case(b"PX")
      || opt.eq_ignore_ascii_case(b"EXAT")
      || opt.eq_ignore_ascii_case(b"PXAT")
    {
      if persist || raw_expire.is_some() {
        return syntax_err(sink);
      }
      let Some(val) = opt_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      raw_expire = Some(if opt.eq_ignore_ascii_case(b"EX") {
        RawExpire::Ex(val)
      } else if opt.eq_ignore_ascii_case(b"PX") {
        RawExpire::Px(val)
      } else if opt.eq_ignore_ascii_case(b"EXAT") {
        RawExpire::ExAt(val)
      } else {
        RawExpire::PxAt(val)
      });
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"BYINT") {
      if by_int.is_some() || by_float.is_some() {
        return syntax_err(sink);
      }
      let Some(val) = opt_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      by_int = Some(val);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"BYFLOAT") {
      if by_int.is_some() || by_float.is_some() {
        return syntax_err(sink);
      }
      let Some(val) = opt_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      by_float = Some(val);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"LBOUND") {
      if raw_lbound.is_some() {
        return syntax_err(sink);
      }
      let Some(val) = opt_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      raw_lbound = Some(val);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"UBOUND") {
      if raw_ubound.is_some() {
        return syntax_err(sink);
      }
      let Some(val) = opt_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      raw_ubound = Some(val);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }

  let delta = if let Some(raw_by) = by_float {
    let Some(by) = parse_f64_or_inf(raw_by) else {
      sink.error_body(b"ERR Increment is not a valid float")?;
      return Ok(true);
    };
    if by.is_infinite() {
      sink.error_body(b"ERR BYFLOAT increment cannot be Infinity")?;
      return Ok(true);
    }
    let lbound = match raw_lbound {
      Some(raw) => match parse_f64_or_inf(raw) {
        Some(v) => Some(v),
        None => {
          sink.error_body(b"ERR LBOUND is not a valid float")?;
          return Ok(true);
        }
      },
      None => None,
    };
    let ubound = match raw_ubound {
      Some(raw) => match parse_f64_or_inf(raw) {
        Some(v) => Some(v),
        None => {
          sink.error_body(b"ERR UBOUND is not a valid float")?;
          return Ok(true);
        }
      },
      None => None,
    };
    if lbound.unwrap_or(f64::NEG_INFINITY) > ubound.unwrap_or(f64::INFINITY) {
      sink.error_body(b"ERR LBOUND can't be greater than UBOUND")?;
      return Ok(true);
    }
    IncrexDelta::Float { by, lbound, ubound }
  } else {
    let by = match by_int {
      Some(raw) => match parse_i64(raw) {
        Some(v) => v,
        None => {
          sink.error_body(b"ERR Increment is not an integer or out of range")?;
          return Ok(true);
        }
      },
      None => 1,
    };
    let lbound = match raw_lbound {
      Some(raw) => match parse_i64(raw) {
        Some(v) => Some(v),
        None => {
          sink.error_body(b"ERR LBOUND is not an integer or out of range")?;
          return Ok(true);
        }
      },
      None => None,
    };
    let ubound = match raw_ubound {
      Some(raw) => match parse_i64(raw) {
        Some(v) => Some(v),
        None => {
          sink.error_body(b"ERR UBOUND is not an integer or out of range")?;
          return Ok(true);
        }
      },
      None => None,
    };
    if lbound.unwrap_or(i64::MIN) > ubound.unwrap_or(i64::MAX) {
      sink.error_body(b"ERR LBOUND can't be greater than UBOUND")?;
      return Ok(true);
    }
    IncrexDelta::Int { by, lbound, ubound }
  };

  if enx && raw_expire.is_none() {
    sink.error_body(b"ERR ENX flag requires an expiration")?;
    return Ok(true);
  }
  let expire = if persist {
    IncrexExpire::Persist
  } else if let Some(raw) = raw_expire {
    let Some(expire) = raw.parse_positive("increx", sink)? else {
      return Ok(true);
    };
    IncrexExpire::Set(expire)
  } else {
    IncrexExpire::Keep
  };

  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let cfg = IncrexCfg {
    cond,
    expire,
    enx,
    saturate,
    delta,
  };
  match handle.increx_with_hook(key, cfg, &hook).await {
    Ok(IncrexOutcome::Int { value, applied }) => {
      sink.array_len(2)?;
      sink.integer(value)?;
      sink.integer(applied)?;
      sink.end()?;
      Ok(true)
    }
    Ok(IncrexOutcome::Float { value, applied }) => {
      let val_text = format_f64(value);
      let app_text = format_f64(applied);
      sink.array_len(2)?;
      sink.bulk(Some(val_text.as_bytes()))?;
      sink.bulk(Some(app_text.as_bytes()))?;
      sink.end()?;
      Ok(true)
    }
    Err(err) => {
      if matches!(err, StoreError::Overflow | StoreError::InvalidExpire) {
        sink.error_body(b"ERR invalid expire time in 'increx' command")?;
        return Ok(true);
      }
      store_err(sink, err)
    }
  }
}

/// Parses a float rejecting NaN and whitespace-only strings, while allowing `+-inf`.
fn parse_f64_or_inf(raw: &[u8]) -> Option<f64> {
  if raw.eq_ignore_ascii_case(b"-inf") {
    return Some(f64::NEG_INFINITY);
  }
  if raw.eq_ignore_ascii_case(b"+inf") || raw.eq_ignore_ascii_case(b"inf") {
    return Some(f64::INFINITY);
  }
  let text = from_utf8(raw).ok()?;
  if text.trim() != text {
    return None;
  }
  let val = text.parse::<f64>().ok()?;
  (!val.is_nan()).then_some(val)
}
