//! Valkey string command dispatch over [`ValkeyStore`].

use core::{mem::discriminant, result::Result as CoreResult};

use anydb_kv::KvClient;
use anydb_valkey_proto::MAX_BULK_LEN;
use anydb_valkey_store::{Error as StoreError, Expire, GetExOpt, SetCfg, ValueCond};

use crate::{
  command_store::{
    arity_err, bool_reply, format_f64, integer_reply, open, open_hook, parse_f64, parse_i64,
    parse_kv_pair_li, parse_u64, store_err, syntax_err,
  },
  command_string_cond::{cmd_delex, cmd_delifeq, cmd_increx, cmd_msetex},
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes one string command or returns `false` when `name` is not one.
pub(crate) async fn exec_string_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"GET") {
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let [key] = arg_li else {
      return arity_err(sink, b"GET");
    };
    return match handle.get(key).await {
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
  if name.eq_ignore_ascii_case(b"GETSET") {
    let [key, val] = arg_li else {
      return arity_err(sink, b"GETSET");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle
      .set_cond_with_hook(
        key,
        val,
        SetCfg {
          get: true,
          ..SetCfg::default()
        },
        None,
        &hook,
      )
      .await
    {
      Ok(out) => {
        sink.bulk(out.old.as_deref())?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"LCS") {
    return cmd_lcs(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"SET") {
    return cmd_set(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"SETNX") {
    let (Some(key), Some(val)) = (arg_li.first(), arg_li.get(1)) else {
      return arity_err(sink, b"SETNX");
    };
    if arg_li.len() != 2 {
      return arity_err(sink, b"SETNX");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle
      .set(
        key,
        val,
        SetCfg {
          nx: true,
          ..SetCfg::default()
        },
      )
      .await
    {
      Ok(out) => bool_reply(sink, out.applied),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SETEX") || name.eq_ignore_ascii_case(b"PSETEX") {
    return cmd_setex(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"MGET") {
    if arg_li.is_empty() {
      return arity_err(sink, b"MGET");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.mget(arg_li).await {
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
  if name.eq_ignore_ascii_case(b"MSET") || name.eq_ignore_ascii_case(b"MSETNX") {
    return cmd_mset(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"MSETEX") {
    return cmd_msetex(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"DELEX") {
    return cmd_delex(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"DELIFEQ") {
    return cmd_delifeq(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"INCREX") {
    return cmd_increx(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"GETDEL") {
    let [key] = arg_li else {
      return arity_err(sink, b"GETDEL");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    // The read and the delete commit in one transaction, so a concurrent
    // writer can never observe the value after it was returned.
    let val = match handle.get_del(key).await {
      Ok(val) => val,
      Err(err) => return store_err(sink, err),
    };
    match val {
      Some(val) => {
        sink.bulk(Some(&val))?;
      }
      None => sink.null()?,
    }
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"GETEX") {
    return cmd_getex(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"INCR") || name.eq_ignore_ascii_case(b"DECR") {
    let dec = name.eq_ignore_ascii_case(b"DECR");
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    let res = if dec {
      handle.decr(key).await
    } else {
      handle.incr(key).await
    };
    return match res {
      Ok(val) => sink.integer(val).map(|()| true),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"INCRBY") || name.eq_ignore_ascii_case(b"DECRBY") {
    let dec = name.eq_ignore_ascii_case(b"DECRBY");
    let [key, raw_delta] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(delta) = parse_i64(raw_delta) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    let res = if dec {
      handle.decr_by(key, delta).await
    } else {
      handle.incr_by(key, delta).await
    };
    return match res {
      Ok(val) => sink.integer(val).map(|()| true),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"INCRBYFLOAT") {
    let [key, raw_delta] = arg_li else {
      return arity_err(sink, b"INCRBYFLOAT");
    };
    let Some(delta) = parse_f64(raw_delta) else {
      sink.error_body(b"ERR value is not a valid float")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.incr_by_float(key, delta).await {
      Ok(val) => {
        let text = format_f64(val);
        sink.bulk(Some(text.as_bytes()))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"APPEND") {
    let [key, value] = arg_li else {
      return arity_err(sink, b"APPEND");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.append(key, value).await {
      Ok(len) => integer_reply(sink, u64::try_from(len).unwrap_or(u64::MAX)),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"GETRANGE") || name.eq_ignore_ascii_case(b"SUBSTR") {
    let [key, raw_start, raw_end] = arg_li else {
      return arity_err(sink, name);
    };
    let (Some(start), Some(end)) = (parse_i64(raw_start), parse_i64(raw_end)) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.get_range(key, start, end).await {
      Ok(val) => {
        sink.bulk(Some(&val))?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SETRANGE") {
    let [key, raw_off, value] = arg_li else {
      return arity_err(sink, b"SETRANGE");
    };
    let Some(offset) = parse_u64(raw_off).and_then(|off| usize::try_from(off).ok()) else {
      sink.error_body(b"ERR offset is out of range")?;
      return Ok(true);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.set_range_with_hook(key, offset, value, &hook).await {
      Ok(len) => integer_reply(sink, u64::try_from(len).unwrap_or(u64::MAX)),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"STRLEN") {
    let [key] = arg_li else {
      return arity_err(sink, b"STRLEN");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.str_len(key).await {
      Ok(len) => integer_reply(sink, u64::try_from(len).unwrap_or(u64::MAX)),
      Err(err) => store_err(sink, err),
    };
  }
  Ok(false)
}

/// One contiguous matched block of an `LCS ... IDX` reply.
struct LcsRange {
  a_start: usize,
  a_end: usize,
  b_start: usize,
  b_end: usize,
}

/// Serves `LCS key1 key2 [LEN|IDX [MINMATCHLEN n] [WITHMATCHLEN]]`.
async fn cmd_lcs<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key_a), Some(key_b)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"LCS");
  };
  let mut get_len = false;
  let mut get_idx = false;
  let mut with_match_len = false;
  let mut min_match_len = 0_usize;
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"IDX") {
      get_idx = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"LEN") {
      get_len = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"WITHMATCHLEN") {
      with_match_len = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"MINMATCHLEN") {
      let Some(raw) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Some(val) = parse_i64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      min_match_len = usize::try_from(val.max(0)).unwrap_or(usize::MAX);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  if get_len && get_idx {
    sink.error_body(b"ERR If you want both the length and indexes, please just use IDX.")?;
    return Ok(true);
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let a = match read_lcs_string(&handle, key_a).await {
    Ok(val) => val,
    Err(Some(err)) => return store_err(sink, err),
    Err(None) => {
      sink.error_body(b"ERR The specified keys must contain string values")?;
      return Ok(true);
    }
  };
  let b = match read_lcs_string(&handle, key_b).await {
    Ok(val) => val,
    Err(Some(err)) => return store_err(sink, err),
    Err(None) => {
      sink.error_body(b"ERR The specified keys must contain string values")?;
      return Ok(true);
    }
  };
  if a.len() >= u32::MAX as usize - 1 || b.len() >= u32::MAX as usize - 1 {
    sink.error_body(b"ERR String too long for LCS")?;
    return Ok(true);
  }
  let row = b.len() + 1;
  let Some(cells) = (a.len() + 1).checked_mul(row) else {
    sink.error_body(b"ERR Insufficient memory, failed allocating transient memory for LCS")?;
    return Ok(true);
  };
  let Some(bytes) = cells.checked_mul(size_of::<u32>()) else {
    sink.error_body(b"ERR Insufficient memory, failed allocating transient memory for LCS")?;
    return Ok(true);
  };
  if bytes > MAX_BULK_LEN {
    sink.error_body(
      b"ERR Insufficient memory, transient memory for LCS exceeds proto-max-bulk-len",
    )?;
    return Ok(true);
  }
  let mut table = vec![0_u32; cells];
  for i in 1..=a.len() {
    for j in 1..=b.len() {
      table[i * row + j] = if a[i - 1] == b[j - 1] {
        table[(i - 1) * row + j - 1] + 1
      } else {
        table[(i - 1) * row + j].max(table[i * row + j - 1])
      };
    }
  }
  let lcs_len = table[a.len() * row + b.len()] as usize;
  let compute_lcs = get_idx || !get_len;
  let mut result = if compute_lcs {
    vec![0_u8; lcs_len]
  } else {
    Vec::new()
  };
  let mut range_li = Vec::new();
  let mut write_idx = lcs_len;
  let mut i = a.len();
  let mut j = b.len();
  let mut a_start = a.len();
  let mut a_end = 0_usize;
  let mut b_start = 0_usize;
  let mut b_end = 0_usize;
  while compute_lcs && i > 0 && j > 0 {
    let mut emit_range = false;
    if a[i - 1] == b[j - 1] {
      write_idx -= 1;
      result[write_idx] = a[i - 1];
      if a_start == a.len() {
        a_start = i - 1;
        a_end = i - 1;
        b_start = j - 1;
        b_end = j - 1;
      } else if a_start == i && b_start == j {
        a_start -= 1;
        b_start -= 1;
      } else {
        emit_range = true;
      }
      if a_start == 0 || b_start == 0 {
        emit_range = true;
      }
      i -= 1;
      j -= 1;
    } else {
      if table[(i - 1) * row + j] > table[i * row + j - 1] {
        i -= 1;
      } else {
        j -= 1;
      }
      if a_start != a.len() {
        emit_range = true;
      }
    }
    if emit_range {
      let match_len = a_end - a_start + 1;
      if min_match_len == 0 || match_len >= min_match_len {
        range_li.push(LcsRange {
          a_start,
          a_end,
          b_start,
          b_end,
        });
      }
      a_start = a.len();
    }
  }
  if get_idx {
    sink.map_len(2)?;
    sink.bulk(Some(b"matches"))?;
    sink.array_len(range_li.len())?;
    for range in range_li {
      sink.array_len(2 + usize::from(with_match_len))?;
      sink.array_len(2)?;
      sink.integer(i64::try_from(range.a_start).unwrap_or(i64::MAX))?;
      sink.integer(i64::try_from(range.a_end).unwrap_or(i64::MAX))?;
      sink.end()?;
      sink.array_len(2)?;
      sink.integer(i64::try_from(range.b_start).unwrap_or(i64::MAX))?;
      sink.integer(i64::try_from(range.b_end).unwrap_or(i64::MAX))?;
      sink.end()?;
      if with_match_len {
        let match_len = range.a_end.saturating_sub(range.a_start) + 1;
        sink.integer(i64::try_from(match_len).unwrap_or(i64::MAX))?;
      }
      sink.end()?;
    }
    sink.end()?;
    sink.bulk(Some(b"len"))?;
    sink.integer(i64::try_from(lcs_len).unwrap_or(i64::MAX))?;
    sink.end()?;
  } else if get_len {
    sink.integer(i64::try_from(lcs_len).unwrap_or(i64::MAX))?;
  } else {
    sink.bulk(Some(&result))?;
  }
  Ok(true)
}

/// Reads one string for `LCS`; a wrong type yields `Err(None)`.
async fn read_lcs_string<B: KvClient + 'static>(
  handle: &anydb_valkey_store::ValkeyStore<B>,
  key: &[u8],
) -> CoreResult<Vec<u8>, Option<StoreError>> {
  match handle.get(key).await {
    Ok(val) => Ok(val.unwrap_or_default()),
    Err(StoreError::WrongType) => Err(None),
    Err(err) => Err(Some(err)),
  }
}

/// Serves `SET key value [NX|XX|IFEQ cmp|IFNE cmp] [GET] [KEEPTTL] [EX|PX|EXAT|PXAT ttl]`.
async fn cmd_set<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(val)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"SET");
  };
  let mut cfg = SetCfg::default();
  let mut cond: Option<ValueCond<'_>> = None;
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"NX") {
      if cfg.xx || cond.is_some() {
        return syntax_err(sink);
      }
      cfg.nx = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      if cfg.nx || cond.is_some() {
        return syntax_err(sink);
      }
      cfg.xx = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"IFEQ") || opt.eq_ignore_ascii_case(b"IFNE") {
      if cfg.nx || cfg.xx || cond.is_some() {
        return syntax_err(sink);
      }
      let Some(target) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      cond = Some(if opt.eq_ignore_ascii_case(b"IFEQ") {
        ValueCond::Eq(target.as_slice())
      } else {
        ValueCond::Ne(target.as_slice())
      });
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"KEEPTTL") {
      if cfg.expire.is_some() {
        return syntax_err(sink);
      }
      cfg.keep_ttl = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"GET") {
      cfg.get = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"EX")
      || opt.eq_ignore_ascii_case(b"PX")
      || opt.eq_ignore_ascii_case(b"EXAT")
      || opt.eq_ignore_ascii_case(b"PXAT")
    {
      if cfg.keep_ttl {
        return syntax_err(sink);
      }
      let Some(raw) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Some(num) = parse_u64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      let next = if opt.eq_ignore_ascii_case(b"EX") {
        Expire::Ex(num)
      } else if opt.eq_ignore_ascii_case(b"PX") {
        Expire::Px(num)
      } else if opt.eq_ignore_ascii_case(b"EXAT") {
        Expire::ExAt(num)
      } else {
        Expire::PxAt(num)
      };
      if let Some(prev) = cfg.expire
        && discriminant(&prev) != discriminant(&next)
      {
        return syntax_err(sink);
      }
      cfg.expire = Some(next);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.set_cond_with_hook(key, val, cfg, cond, &hook).await {
    Ok(out) => {
      if cfg.get {
        sink.bulk(out.old.as_deref())?;
      } else if out.applied {
        sink.status(b"OK")?;
      } else {
        sink.null()?;
      }
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `SETEX key seconds value` and `PSETEX key milliseconds value`.
async fn cmd_setex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_ttl, value] = arg_li else {
    return arity_err(sink, name);
  };
  let Some(ttl) = parse_u64(raw_ttl) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(true);
  };
  let expire = if name.eq_ignore_ascii_case(b"SETEX") {
    Expire::Ex(ttl)
  } else {
    Expire::Px(ttl)
  };
  let cfg = SetCfg {
    expire: Some(expire),
    ..SetCfg::default()
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(_) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.set(key, value, cfg).await {
    Ok(out) => {
      if out.applied {
        sink.status(b"OK")?;
      } else {
        sink.null()?;
      }
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `MSET` and `MSETNX`.
async fn cmd_mset<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.is_empty() || !arg_li.len().is_multiple_of(2) {
    return arity_err(sink, name);
  }
  let pair_li = parse_kv_pair_li(arg_li);
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let nx = name.eq_ignore_ascii_case(b"MSETNX");
  match handle.mset_with_hook(&pair_li, nx, &hook).await {
    Ok(applied) => {
      if nx {
        return bool_reply(sink, applied);
      }
      sink.status(b"OK")?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `GETEX key [EX|PX|EXAT|PXAT ttl | PERSIST]`.
async fn cmd_getex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"GETEX");
  };
  let expire = match parse_getex_opt(arg_li.get(1..).unwrap_or(&[])) {
    Ok(expire) => expire,
    Err(body) => {
      sink.error_body(body)?;
      return Ok(true);
    }
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(_) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  // The TTL change and the value read commit in one transaction.
  let val = match handle.get_ex(key, expire).await {
    Ok(val) => val,
    Err(err) => return store_err(sink, err),
  };
  match val {
    Some(val) => {
      sink.bulk(Some(&val))?;
      Ok(true)
    }
    None => {
      sink.null()?;
      Ok(true)
    }
  }
}

/// Error body of one malformed `GETEX` expiry argument.
const ERR_INTEGER: &[u8] = b"ERR value is not an integer or out of range";
/// Error body of a non-positive `GETEX` expiry argument.
const ERR_INVALID_EXPIRE: &[u8] = b"ERR invalid expire time";

/// Parses the `GETEX` expiry clause into the store's four-variant option.
fn parse_getex_opt(rest: &[Vec<u8>]) -> CoreResult<GetExOpt, &'static [u8]> {
  let (flag, raw) = match rest {
    [] => return Ok(GetExOpt::Keep),
    [flag] if flag.eq_ignore_ascii_case(b"PERSIST") => return Ok(GetExOpt::Persist),
    [flag, raw] => (flag, raw),
    _ => return Err(b"ERR syntax error"),
  };
  let Some(ttl) = parse_i64(raw) else {
    return Err(ERR_INTEGER);
  };
  let opt = if flag.eq_ignore_ascii_case(b"EX") {
    GetExOpt::Ex(ttl)
  } else if flag.eq_ignore_ascii_case(b"PX") {
    GetExOpt::Px(ttl)
  } else if flag.eq_ignore_ascii_case(b"EXAT") {
    GetExOpt::ExAt(ttl)
  } else if flag.eq_ignore_ascii_case(b"PXAT") {
    GetExOpt::PxAt(ttl)
  } else {
    return Err(b"ERR syntax error");
  };
  if ttl <= 0 {
    return Err(ERR_INVALID_EXPIRE);
  }
  Ok(opt)
}
