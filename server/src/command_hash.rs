//! Valkey hash command dispatch over [`ValkeyStore`].

use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::{FieldExpireCond, HRandField, HRandFieldCfg, HScanCfg, HScanCursor};
use ihash::{HashSet, HashSetExt};

use crate::{
  command_hash_ext::{cmd_hgetdel, cmd_hgetex, cmd_hsetex},
  command_store::{
    arity_err, bool_reply, cursor_decode, cursor_text, format_f64, integer_reply, open, open_hook,
    parse_f64, parse_i64, parse_kv_pair_li, parse_positive_count, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes one hash command or returns `false` when `name` is not one.
pub(crate) async fn exec_hash_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"HSET") || name.eq_ignore_ascii_case(b"HMSET") {
    return cmd_hset(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HSETEX") {
    return cmd_hsetex(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HGETEX") {
    return cmd_hgetex(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HGETDEL") {
    return cmd_hgetdel(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HSETNX") {
    let [key, field, value] = arg_li else {
      return arity_err(sink, b"HSETNX");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.hsetnx_with_hook(key, field, value, &hook).await {
      Ok(ok) => bool_reply(sink, ok),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HGET") {
    let [key, field] = arg_li else {
      return arity_err(sink, b"HGET");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.hget(key, field).await {
      Ok(Some(val)) => {
        sink.bulk(Some(&val))?;
        Ok(true)
      }
      Ok(None) => {
        sink.null()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HMGET") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, b"HMGET");
    };
    let field_li = arg_li.get(1..).unwrap_or(&[]);
    if field_li.is_empty() {
      return arity_err(sink, b"HMGET");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.hmget(key, field_li).await {
      Ok(val_li) => {
        sink.array_len(val_li.len())?;
        for val in val_li {
          sink.bulk(val.as_deref())?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HDEL") {
    return cmd_hdel(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HEXISTS") {
    let [key, field] = arg_li else {
      return arity_err(sink, b"HEXISTS");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.hexists(key, field).await {
      Ok(ok) => bool_reply(sink, ok),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HLEN") {
    let [key] = arg_li else {
      return arity_err(sink, b"HLEN");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.hlen(key).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HSTRLEN") {
    let [key, field] = arg_li else {
      return arity_err(sink, b"HSTRLEN");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.hget(key, field).await {
      Ok(Some(val)) => integer_reply(sink, u64::try_from(val.len()).unwrap_or(u64::MAX)),
      Ok(None) => integer_reply(sink, 0),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HKEYS") || name.eq_ignore_ascii_case(b"HVALS") {
    let is_keys = name.eq_ignore_ascii_case(b"HKEYS");
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let res = if is_keys {
      handle.hkeys(key).await
    } else {
      handle.hvals(key).await
    };
    return match res {
      Ok(item_li) => {
        sink.bulk_li(item_li)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HGETALL") {
    let [key] = arg_li else {
      return arity_err(sink, b"HGETALL");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.hgetall(key).await {
      Ok(pair_li) => {
        if sink.version() == RespVersion::Resp3 {
          sink.map_len(pair_li.len())?;
        } else {
          sink.array_len(pair_li.len().saturating_mul(2))?;
        }
        for (key, val) in pair_li {
          sink.bulk(Some(&key))?;
          sink.bulk(Some(&val))?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HINCRBY") {
    let [key, field, raw_delta] = arg_li else {
      return arity_err(sink, b"HINCRBY");
    };
    let Some(delta) = parse_i64(raw_delta) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.hincrby_with_hook(key, field, delta, &hook).await {
      Ok(val) => sink.integer(val).map(|()| true),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HINCRBYFLOAT") {
    let [key, field, raw_delta] = arg_li else {
      return arity_err(sink, b"HINCRBYFLOAT");
    };
    let Some(delta) = parse_f64(raw_delta) else {
      sink.error_body(b"ERR value is not a valid float")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle
      .hincrbyfloat_with_hook(key, field, delta, &hook)
      .await
    {
      Ok(val) => {
        let text = format_f64(val);
        sink.bulk(Some(text.as_bytes()))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"HSCAN") {
    return cmd_hscan(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HRANDFIELD") {
    return cmd_hrandfield(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HEXPIRE")
    || name.eq_ignore_ascii_case(b"HPEXPIRE")
    || name.eq_ignore_ascii_case(b"HEXPIREAT")
    || name.eq_ignore_ascii_case(b"HPEXPIREAT")
  {
    return cmd_hexpire(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HTTL")
    || name.eq_ignore_ascii_case(b"HPTTL")
    || name.eq_ignore_ascii_case(b"HEXPIRETIME")
    || name.eq_ignore_ascii_case(b"HPEXPIRETIME")
  {
    return cmd_httl(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HPERSIST") {
    return cmd_hpersist(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `HSET` and `HMSET`.
async fn cmd_hset<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let hmset = name.eq_ignore_ascii_case(b"HMSET");
  let Some(key) = arg_li.first() else {
    return arity_err(sink, name);
  };
  let rest = arg_li.get(1..).unwrap_or(&[]);
  if rest.is_empty() || !rest.len().is_multiple_of(2) {
    return arity_err(sink, name);
  }
  let pair_li = parse_kv_pair_li(rest);
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  return match handle.hset_with_hook(key, &pair_li, &hook).await {
    Ok(cnt) => {
      if hmset {
        sink.status(b"OK")?;
        Ok(true)
      } else {
        integer_reply(sink, cnt)
      }
    }
    Err(err) => store_err(sink, err),
  };
}

/// Serves `HDEL`.
async fn cmd_hdel<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"HDEL");
  };
  let raw_li = arg_li.get(1..).unwrap_or(&[]);
  if raw_li.is_empty() {
    return arity_err(sink, b"HDEL");
  }
  let mut seen: HashSet<&[u8]> = HashSet::new();
  let field_li: Vec<Vec<u8>> = raw_li
    .iter()
    .filter(|field| seen.insert(field.as_slice()))
    .cloned()
    .collect();
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.hdel_with_hook(key, &field_li, &hook).await {
    Ok(cnt) => integer_reply(sink, cnt),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `HSCAN key cursor [MATCH pattern] [COUNT count] [NOVALUES]`.
async fn cmd_hscan<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_cursor)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"HSCAN");
  };
  let Some(cursor) = parse_hscan_cursor(raw_cursor) else {
    sink.error_body(b"ERR invalid cursor")?;
    return Ok(true);
  };
  let mut cfg = HScanCfg::default();
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"MATCH") {
      let Some(pattern) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      cfg.pattern = Some(pattern.clone());
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"COUNT") {
      let Some(count) = parse_positive_count(arg_li.get(idx + 1), sink)? else {
        return Ok(true);
      };
      cfg.count = count;
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"NOVALUES") {
      cfg.no_value = true;
      idx += 1;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  match handle.hscan(key, &cursor, &cfg).await {
    Ok(page) => {
      let next = match &page.cursor.field {
        Some(field) => cursor_text(&[field]),
        None => b"0".to_vec(),
      };
      sink.array_len(2)?;
      sink.bulk(Some(&next))?;
      sink.array_len(if cfg.no_value {
        page.pair_li.len()
      } else {
        page.pair_li.len().saturating_mul(2)
      })?;
      for (field, value) in page.pair_li {
        sink.bulk(Some(&field))?;
        if !cfg.no_value {
          sink.bulk(Some(&value))?;
        }
      }
      sink.end()?;
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `HRANDFIELD key [count [WITHVALUES]]`.
async fn cmd_hrandfield<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"HRANDFIELD");
  };
  let mut cfg = HRandFieldCfg::default();
  if let Some(raw_count) = arg_li.get(1) {
    let Some(count) = parse_i64(raw_count) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    cfg.count = Some(count);
  }
  match arg_li.get(2) {
    Some(flag) if flag.eq_ignore_ascii_case(b"WITHVALUES") => cfg.with_value = true,
    Some(_) => return syntax_err(sink),
    None => {}
  }
  if arg_li.len() > 3 {
    return arity_err(sink, b"HRANDFIELD");
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  match handle.hrandfield(key, &cfg).await {
    Ok(HRandField::Field(Some(field))) => {
      sink.bulk(Some(&field))?;
      Ok(true)
    }
    Ok(HRandField::Field(None)) => {
      sink.null()?;
      Ok(true)
    }
    Ok(HRandField::FieldList(field_li)) => {
      sink.bulk_li(field_li)?;
      Ok(true)
    }
    Ok(HRandField::PairList(pair_li)) => {
      let cap = if cfg.with_value {
        pair_li.len().saturating_mul(2)
      } else {
        pair_li.len()
      };
      sink.array_len(cap)?;
      for (field, value) in pair_li {
        sink.bulk(Some(&field))?;
        if cfg.with_value {
          sink.bulk(Some(&value))?;
        }
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `HEXPIRE`, `HPEXPIRE`, `HEXPIREAT` and `HPEXPIREAT`.
async fn cmd_hexpire<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_ttl)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, name);
  };
  let Some(ttl) = parse_i64(raw_ttl) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(true);
  };
  let (cond, field_li) = match parse_field_expire(&arg_li[2..]) {
    Some(parsed) => parsed,
    None => return syntax_err(sink),
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let res = if name.eq_ignore_ascii_case(b"HEXPIRE") {
    handle
      .hexpire_with_hook(key, &field_li, ttl, cond, &hook)
      .await
  } else if name.eq_ignore_ascii_case(b"HPEXPIRE") {
    handle
      .hpexpire_with_hook(key, &field_li, ttl, cond, &hook)
      .await
  } else if name.eq_ignore_ascii_case(b"HEXPIREAT") {
    handle
      .hexpire_at_with_hook(key, &field_li, ttl, cond, &hook)
      .await
  } else {
    handle
      .hpexpire_at_with_hook(key, &field_li, ttl, cond, &hook)
      .await
  };
  match res {
    Ok(code_li) => {
      sink.array_len(code_li.len())?;
      for code in code_li {
        sink.integer(code)?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves the four field-TTL read commands.
async fn cmd_httl<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, name);
  };
  let Some(field_li) = parse_fields_clause(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let res = if name.eq_ignore_ascii_case(b"HTTL") {
    handle.httl(key, &field_li).await
  } else if name.eq_ignore_ascii_case(b"HPTTL") {
    handle.hpttl(key, &field_li).await
  } else if name.eq_ignore_ascii_case(b"HEXPIRETIME") {
    handle.hexpiretime(key, &field_li).await
  } else {
    handle.hpexpiretime(key, &field_li).await
  };
  match res {
    Ok(code_li) => {
      sink.array_len(code_li.len())?;
      for code in code_li {
        sink.integer(code)?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `HPERSIST key FIELDS count field...`.
async fn cmd_hpersist<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"HPERSIST");
  };
  let Some(field_li) = parse_fields_clause(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  match handle.hpersist(key, &field_li).await {
    Ok(code_li) => {
      sink.array_len(code_li.len())?;
      for code in code_li {
        sink.integer(code)?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Parsed field-expiry condition and its field list.
type FieldExpireArg = (FieldExpireCond, Vec<Vec<u8>>);

/// Parses `[NX|XX|GT|LT] FIELDS count field...`.
fn parse_field_expire(rest: &[Vec<u8>]) -> Option<FieldExpireArg> {
  let mut cond = FieldExpireCond::Always;
  let mut idx = 0_usize;
  if let Some(flag) = rest.first() {
    if flag.eq_ignore_ascii_case(b"NX") {
      cond = FieldExpireCond::Nx;
      idx = 1;
    } else if flag.eq_ignore_ascii_case(b"XX") {
      cond = FieldExpireCond::Xx;
      idx = 1;
    } else if flag.eq_ignore_ascii_case(b"GT") {
      cond = FieldExpireCond::Gt;
      idx = 1;
    } else if flag.eq_ignore_ascii_case(b"LT") {
      cond = FieldExpireCond::Lt;
      idx = 1;
    }
  }
  Some((cond, parse_fields_clause(rest.get(idx..)?)?))
}

/// Parses `FIELDS count field...`.
fn parse_fields_clause(rest: &[Vec<u8>]) -> Option<Vec<Vec<u8>>> {
  let (Some(flag), Some(raw_cnt)) = (rest.first(), rest.get(1)) else {
    return None;
  };
  if !flag.eq_ignore_ascii_case(b"FIELDS") {
    return None;
  }
  let cnt = usize::try_from(parse_i64(raw_cnt)?).ok()?;
  let field_li = rest.get(2..)?;
  if cnt == 0 || field_li.len() != cnt {
    return None;
  }
  Some(field_li.to_vec())
}

/// Parses one `HSCAN` cursor bulk string.
fn parse_hscan_cursor(raw: &[u8]) -> Option<HScanCursor> {
  if raw == b"0" {
    return Some(HScanCursor::start());
  }
  let part_li = cursor_decode(raw)?;
  let field = part_li.first()?.clone();
  Some(HScanCursor { field: Some(field) })
}
