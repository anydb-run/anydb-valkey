//! Valkey 9.x conditional and TTL-combined Hash commands (`HGETDEL`, `HGETEX`, `HSETEX`).

use anydb_kv::KvClient;
use anydb_valkey_store::{
  Error as StoreError, HSetExCfg, HSetExExpire, HashExpire, HashFieldCond, HashGetExOpt,
  HashKeyCond,
};

use crate::{
  command_store::{
    arity_err, bool_reply, open, open_hook, parse_i64, parse_kv_pair_li, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Error body when `FIELDS numfields` does not match the trailing arguments.
const ERR_NUMFIELDS: &[u8] =
  b"ERR numfields should be greater than 0 and match the provided number of fields";
/// Error body for non-integer numeric arguments.
const ERR_INT: &[u8] = b"ERR value is not an integer or out of range";

/// Parses `EX|PX|EXAT|PXAT` tag for `HGETEX`/`HSETEX`.
fn parse_expire_tag(opt: &[u8]) -> Option<u8> {
  if opt.eq_ignore_ascii_case(b"EX") {
    Some(0)
  } else if opt.eq_ignore_ascii_case(b"PX") {
    Some(1)
  } else if opt.eq_ignore_ascii_case(b"EXAT") {
    Some(2)
  } else if opt.eq_ignore_ascii_case(b"PXAT") {
    Some(3)
  } else {
    None
  }
}

/// Converts a raw integer + expire tag into [`HashExpire`].
fn build_hash_expire(tag: u8, ttl: i64) -> HashExpire {
  match tag {
    0 => HashExpire::Ex(ttl),
    1 => HashExpire::Px(ttl),
    2 => HashExpire::ExAt(ttl),
    _ => HashExpire::PxAt(ttl),
  }
}

/// Serves `HGETDEL key FIELDS numfields field [field ...]`.
pub(crate) async fn cmd_hgetdel<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() < 4 {
    return arity_err(sink, b"HGETDEL");
  }
  if !arg_li[1].eq_ignore_ascii_case(b"FIELDS") {
    return syntax_err(sink);
  }
  let Some(num_fields) = parse_i64(&arg_li[2]) else {
    sink.error_body(ERR_INT)?;
    return Ok(true);
  };
  let field_li = &arg_li[3..];
  if num_fields <= 0 || usize::try_from(num_fields).ok() != Some(field_li.len()) {
    sink.error_body(ERR_NUMFIELDS)?;
    return Ok(true);
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.hgetdel_with_hook(&arg_li[0], field_li, &hook).await {
    Ok(val_li) => {
      sink.array_len(val_li.len())?;
      for val in val_li {
        sink.bulk(val.as_deref())?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `HGETEX key [EX|PX|EXAT|PXAT ttl|PERSIST] FIELDS numfields field [field ...]`.
pub(crate) async fn cmd_hgetex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() < 4 {
    return arity_err(sink, b"HGETEX");
  }
  let Some(fields_pos) = arg_li[1..arg_li.len() - 1]
    .iter()
    .position(|arg| arg.eq_ignore_ascii_case(b"FIELDS"))
    .map(|offset| offset + 1)
  else {
    sink.error_body(ERR_NUMFIELDS)?;
    return Ok(true);
  };
  let opt_li = &arg_li[1..fields_pos];
  let mut persist = false;
  let mut raw_expire: Option<(&[u8], u8)> = None;
  let mut idx = 0_usize;
  while let Some(opt) = opt_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"PERSIST") {
      if raw_expire.is_some() {
        return syntax_err(sink);
      }
      persist = true;
      idx += 1;
    } else if let Some(tag) = parse_expire_tag(opt) {
      if persist {
        return syntax_err(sink);
      }
      let Some(val) = opt_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      if let Some((_, prev_tag)) = raw_expire
        && prev_tag != tag
      {
        return syntax_err(sink);
      }
      raw_expire = Some((val.as_slice(), tag));
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(num_fields) = parse_i64(&arg_li[fields_pos + 1]) else {
    sink.error_body(ERR_INT)?;
    return Ok(true);
  };
  let field_li = &arg_li[fields_pos + 2..];
  if num_fields <= 0 || usize::try_from(num_fields).ok() != Some(field_li.len()) {
    sink.error_body(ERR_NUMFIELDS)?;
    return Ok(true);
  }
  let opt = if persist {
    HashGetExOpt::Persist
  } else if let Some((raw, tag)) = raw_expire {
    let Some(ttl) = parse_i64(raw) else {
      sink.error_body(ERR_INT)?;
      return Ok(true);
    };
    HashGetExOpt::Expire(build_hash_expire(tag, ttl))
  } else {
    HashGetExOpt::Keep
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle
    .hgetex_with_hook(&arg_li[0], field_li, opt, &hook)
    .await
  {
    Ok(val_li) => {
      sink.array_len(val_li.len())?;
      for val in val_li {
        sink.bulk(val.as_deref())?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => {
      if matches!(err, StoreError::InvalidExpire | StoreError::Overflow) {
        sink.error_body(b"ERR invalid expire time in 'hgetex' command")?;
        return Ok(true);
      }
      store_err(sink, err)
    }
  }
}

/// Serves `HSETEX key [NX|XX] [FNX|FXX] [EX|PX|EXAT|PXAT ttl|KEEPTTL] FIELDS numfields field val ...`.
pub(crate) async fn cmd_hsetex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() < 5 {
    return arity_err(sink, b"HSETEX");
  }
  let Some(fields_pos) = arg_li[1..arg_li.len() - 1]
    .iter()
    .position(|arg| arg.eq_ignore_ascii_case(b"FIELDS"))
    .map(|offset| offset + 1)
  else {
    sink.error_body(ERR_NUMFIELDS)?;
    return Ok(true);
  };
  let opt_li = &arg_li[1..fields_pos];
  let mut key_cond = HashKeyCond::None;
  let mut field_cond = HashFieldCond::None;
  let mut keep_ttl = false;
  let mut raw_expire: Option<(&[u8], u8)> = None;
  let mut idx = 0_usize;
  while let Some(opt) = opt_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"NX") {
      if key_cond == HashKeyCond::Xx {
        return syntax_err(sink);
      }
      key_cond = HashKeyCond::Nx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if key_cond == HashKeyCond::Nx {
        return syntax_err(sink);
      }
      key_cond = HashKeyCond::Xx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"FNX") {
      if field_cond == HashFieldCond::Fxx {
        return syntax_err(sink);
      }
      field_cond = HashFieldCond::Fnx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"FXX") {
      if field_cond == HashFieldCond::Fnx {
        return syntax_err(sink);
      }
      field_cond = HashFieldCond::Fxx;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"KEEPTTL") {
      if raw_expire.is_some() {
        return syntax_err(sink);
      }
      keep_ttl = true;
      idx += 1;
    } else if let Some(tag) = parse_expire_tag(opt) {
      if keep_ttl {
        return syntax_err(sink);
      }
      let Some(val) = opt_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      if let Some((_, prev_tag)) = raw_expire
        && prev_tag != tag
      {
        return syntax_err(sink);
      }
      raw_expire = Some((val.as_slice(), tag));
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(num_fields) = parse_i64(&arg_li[fields_pos + 1]) else {
    sink.error_body(ERR_INT)?;
    return Ok(true);
  };
  let pair_args = &arg_li[fields_pos + 2..];
  if num_fields <= 0
    || num_fields
      .checked_mul(2)
      .and_then(|n| usize::try_from(n).ok())
      != Some(pair_args.len())
  {
    sink.error_body(ERR_NUMFIELDS)?;
    return Ok(true);
  }
  let expire = if keep_ttl {
    HSetExExpire::KeepTtl
  } else if let Some((raw, tag)) = raw_expire {
    let Some(ttl) = parse_i64(raw) else {
      sink.error_body(ERR_INT)?;
      return Ok(true);
    };
    HSetExExpire::Expire(build_hash_expire(tag, ttl))
  } else {
    HSetExExpire::None
  };
  let pair_li = parse_kv_pair_li(pair_args);
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let cfg = HSetExCfg {
    key_cond,
    field_cond,
    expire,
  };
  match handle
    .hsetex_with_hook(&arg_li[0], &pair_li, cfg, &hook)
    .await
  {
    Ok(applied) => bool_reply(sink, applied),
    Err(err) => {
      if matches!(err, StoreError::InvalidExpire | StoreError::Overflow) {
        sink.error_body(b"ERR invalid expire time in 'hsetex' command")?;
        return Ok(true);
      }
      store_err(sink, err)
    }
  }
}
