//! Valkey sorted-set command dispatch over [`ValkeyStore`].

use anydb_base::Tso;
use anydb_cdc::{WatchEvent, WatchKind, WatchPayload};
use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::{ZAddCfg, ZItem, ZRangeBy, ZRangeCfg};
use ihash::{HashSet, HashSetExt};

use crate::{
  command_store::{
    arity_err, format_f64, open_hook, parse_f64, parse_i64, parse_lex_bound, parse_score_bound,
    store_err, syntax_err,
  },
  command_zset_more::exec_zset_more,
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes one sorted-set command or returns `false` when `name` is not a zset command.
pub(crate) async fn exec_zset_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"ZADD") {
    return cmd_zadd(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZREM") {
    return cmd_zrem(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZREMRANGEBYRANK") {
    return cmd_zremrangebyrank(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZREMRANGEBYSCORE") {
    return cmd_zremrangebyscore(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZREMRANGEBYLEX") {
    return cmd_zremrangebylex(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZCARD") {
    return cmd_zcard(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZSCORE") {
    return cmd_zscore(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZMSCORE") {
    return cmd_zmscore(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZRANK") || name.eq_ignore_ascii_case(b"ZREVRANK") {
    let rev = name.eq_ignore_ascii_case(b"ZREVRANK");
    return cmd_zrank(ctx, arg_li, rev, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZCOUNT") {
    return cmd_zcount(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZLEXCOUNT") {
    return cmd_zlexcount(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZRANGE") {
    return cmd_zrange(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZRANGEBYLEX") || name.eq_ignore_ascii_case(b"ZREVRANGEBYLEX") {
    let rev = name.eq_ignore_ascii_case(b"ZREVRANGEBYLEX");
    return cmd_zrangebylex(ctx, arg_li, rev, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZINCRBY") {
    return cmd_zincrby(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZRANGEBYSCORE") || name.eq_ignore_ascii_case(b"ZREVRANGEBYSCORE") {
    let rev = name.eq_ignore_ascii_case(b"ZREVRANGEBYSCORE");
    return cmd_zrangebyscore(ctx, arg_li, rev, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZREVRANGE") {
    return cmd_zrevrange(ctx, arg_li, sink).await;
  }
  exec_zset_more(ctx, name, arg_li, sink).await
}

/// Serves `ZINCRBY key increment member`.
async fn cmd_zincrby<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_delta, member] = arg_li else {
    return arity_err(sink, b"ZINCRBY");
  };
  let Some(delta) = parse_f64(raw_delta) else {
    sink.error_body(b"ERR value is not a valid float")?;
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(_) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.zincrby(key, member, delta).await {
    Ok(score) => {
      wake_pop_waiter(ctx, key)?;
      sink.bulk(Some(format_f64(score).as_bytes()))?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZREVRANGE key start stop [WITHSCORES]`.
async fn cmd_zrevrange<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  // Extract the first three positional arguments before parsing the optional
  // tail, so `WITHSCORES` is never mistaken for an arity violation.
  let (Some(key), Some(raw_start), Some(raw_stop)) = (arg_li.first(), arg_li.get(1), arg_li.get(2))
  else {
    return arity_err(sink, b"ZREVRANGE");
  };
  let (Some(start), Some(stop)) = (parse_i64(raw_start), parse_i64(raw_stop)) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(true);
  };
  let mut cfg = ZRangeCfg {
    rev: true,
    limit: None,
    with_score: false,
  };
  match arg_li.get(3..).unwrap_or(&[]) {
    [] => {}
    [flag] if flag.eq_ignore_ascii_case(b"WITHSCORES") => cfg.with_score = true,
    _ => return syntax_err(sink),
  }
  let by = ZRangeBy::Index { start, stop };
  run_zrange(ctx, key, &by, cfg, sink).await
}

/// Serves `ZRANGEBYSCORE` and `ZREVRANGEBYSCORE`.
async fn cmd_zrangebyscore<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  rev: bool,
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let name = if rev {
    b"ZREVRANGEBYSCORE".as_slice()
  } else {
    b"ZRANGEBYSCORE"
  };
  let (Some(key), Some(raw_a), Some(raw_b)) = (arg_li.first(), arg_li.get(1), arg_li.get(2)) else {
    return arity_err(sink, name);
  };
  let (raw_min, raw_max) = if rev { (raw_b, raw_a) } else { (raw_a, raw_b) };
  let (Some(min), Some(max)) = (parse_score_bound(raw_min), parse_score_bound(raw_max)) else {
    sink.error_body(b"ERR min or max is not a float")?;
    return Ok(true);
  };
  let mut cfg = ZRangeCfg {
    rev,
    limit: None,
    with_score: false,
  };
  let mut limit_empty = false;
  let mut idx = 3_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"WITHSCORES") {
      cfg.with_score = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"LIMIT") {
      let (Some(raw_off), Some(raw_cnt)) = (arg_li.get(idx + 1), arg_li.get(idx + 2)) else {
        return syntax_err(sink);
      };
      let (Some(off), Some(cnt)) = (parse_i64(raw_off), parse_i64(raw_cnt)) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      if off < 0 {
        limit_empty = true;
      } else {
        let skip = usize::try_from(off).unwrap_or(usize::MAX);
        let take = if cnt < 0 {
          usize::MAX
        } else {
          usize::try_from(cnt).unwrap_or(usize::MAX)
        };
        cfg.limit = Some((skip, take));
      }
      idx += 3;
    } else {
      return syntax_err(sink);
    }
  }
  let by = ZRangeBy::Score { min, max };
  if limit_empty {
    return run_empty_zrange(ctx, key, sink).await;
  }
  run_zrange(ctx, key, &by, cfg, sink).await
}

async fn cmd_zadd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"ZADD");
  };
  let mut cfg = ZAddCfg::default();
  let mut idx = 1_usize;
  while let Some(tok) = arg_li.get(idx) {
    if tok.eq_ignore_ascii_case(b"NX") {
      cfg.nx = true;
    } else if tok.eq_ignore_ascii_case(b"XX") {
      cfg.xx = true;
    } else if tok.eq_ignore_ascii_case(b"GT") {
      cfg.gt = true;
    } else if tok.eq_ignore_ascii_case(b"LT") {
      cfg.lt = true;
    } else if tok.eq_ignore_ascii_case(b"CH") {
      cfg.ch = true;
    } else if tok.eq_ignore_ascii_case(b"INCR") {
      cfg.incr = true;
    } else {
      break;
    }
    idx += 1;
  }
  let rest = arg_li.get(idx..).unwrap_or(&[]);
  if rest.is_empty() || !rest.len().is_multiple_of(2) {
    return syntax_err(sink);
  }
  if cfg.nx && cfg.xx {
    sink.error_body(b"ERR XX and NX options at the same time are not compatible")?;
    return Ok(true);
  }
  if cfg.incr && rest.len() != 2 {
    sink.error_body(b"ERR INCR option supports a single increment-element pair")?;
    return Ok(true);
  }
  let mut item_li = Vec::with_capacity(rest.len() / 2);
  let mut pos = 0_usize;
  while pos < rest.len() {
    let Some(score) = parse_f64(&rest[pos]) else {
      sink.error_body(b"ERR value is not a valid float")?;
      return Ok(true);
    };
    item_li.push(ZItem::new(score, rest[pos + 1].clone()));
    pos += 2;
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(_) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.zadd(key, &item_li, cfg).await {
    Ok(out) => {
      if out.added > 0 {
        wake_pop_waiter(ctx, key)?;
      }
      if cfg.incr {
        match out.score {
          Some(score) => sink.bulk(Some(format_f64(score).as_bytes()))?,
          None => sink.null()?,
        }
      } else {
        let count = if cfg.ch { out.changed } else { out.added };
        sink.integer(i64::try_from(count).unwrap_or(i64::MAX))?;
      }
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

async fn cmd_zrem<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"ZREM");
  };
  let raw_li = arg_li.get(1..).unwrap_or(&[]);
  if raw_li.is_empty() {
    return arity_err(sink, b"ZREM");
  }
  let mut seen: HashSet<&[u8]> = HashSet::new();
  let member_li: Vec<Vec<u8>> = raw_li
    .iter()
    .filter(|member| seen.insert(member.as_slice()))
    .cloned()
    .collect();
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(_) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.zrem(key, &member_li).await {
    Ok(cnt) => {
      sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZREMRANGEBYRANK key start stop`.
async fn cmd_zremrangebyrank<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_start, raw_stop] = arg_li else {
    return arity_err(sink, b"ZREMRANGEBYRANK");
  };
  let (Some(start), Some(stop)) = (parse_i64(raw_start), parse_i64(raw_stop)) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(_) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.zremrangebyrank(key, start, stop).await {
    Ok(cnt) => integer_cnt(sink, cnt),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZREMRANGEBYSCORE key min max`.
async fn cmd_zremrangebyscore<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_min, raw_max] = arg_li else {
    return arity_err(sink, b"ZREMRANGEBYSCORE");
  };
  let (Some(min), Some(max)) = (parse_score_bound(raw_min), parse_score_bound(raw_max)) else {
    sink.error_body(b"ERR min or max is not a float")?;
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(_) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.zremrangebyscore(key, min, max).await {
    Ok(cnt) => integer_cnt(sink, cnt),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZREMRANGEBYLEX key min max`.
async fn cmd_zremrangebylex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_min, raw_max] = arg_li else {
    return arity_err(sink, b"ZREMRANGEBYLEX");
  };
  let (Some(min), Some(max)) = (parse_lex_bound(raw_min), parse_lex_bound(raw_max)) else {
    sink.error_body(b"ERR min or max not valid string range item")?;
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(_) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle.zremrangebylex(key, &min, &max).await {
    Ok(cnt) => integer_cnt(sink, cnt),
    Err(err) => store_err(sink, err),
  }
}

/// Writes one removed-element count as an integer reply.
fn integer_cnt(sink: &mut ReplySink<'_>, cnt: u64) -> Result<bool> {
  sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
  Ok(true)
}

async fn cmd_zcard<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key] = arg_li else {
    return arity_err(sink, b"ZCARD");
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zcard(key).await {
    Ok(cnt) => {
      sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

async fn cmd_zscore<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, member] = arg_li else {
    return arity_err(sink, b"ZSCORE");
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zscore(key, member).await {
    Ok(Some(score)) => {
      sink.bulk(Some(format_f64(score).as_bytes()))?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

async fn cmd_zmscore<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"ZMSCORE");
  };
  let member_li = arg_li.get(1..).unwrap_or(&[]);
  if member_li.is_empty() {
    return arity_err(sink, b"ZMSCORE");
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zmscore(key, member_li).await {
    Ok(score_li) => {
      sink.array_len(score_li.len())?;
      for score in score_li {
        match score {
          Some(score) => sink.bulk(Some(format_f64(score).as_bytes()))?,
          None => sink.null()?,
        }
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

async fn cmd_zrank<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  rev: bool,
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let name = if rev {
    b"ZREVRANK".as_slice()
  } else {
    b"ZRANK"
  };
  let [key, member] = arg_li else {
    return arity_err(sink, name);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let res = if rev {
    handle.zrevrank(key, member).await
  } else {
    handle.zrank(key, member).await
  };
  match res {
    Ok(Some(out)) => {
      sink.integer(i64::try_from(out.rank).unwrap_or(i64::MAX))?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

async fn cmd_zcount<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_min, raw_max] = arg_li else {
    return arity_err(sink, b"ZCOUNT");
  };
  let (Some(min), Some(max)) = (parse_score_bound(raw_min), parse_score_bound(raw_max)) else {
    sink.error_body(b"ERR min or max is not a float")?;
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zcount(key, min, max).await {
    Ok(cnt) => {
      sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

async fn cmd_zlexcount<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_min, raw_max] = arg_li else {
    return arity_err(sink, b"ZLEXCOUNT");
  };
  let (Some(min), Some(max)) = (parse_lex_bound(raw_min), parse_lex_bound(raw_max)) else {
    sink.error_body(b"ERR min or max not valid string range item")?;
    return Ok(true);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zlexcount(key, &min, &max).await {
    Ok(cnt) => {
      sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

async fn cmd_zrange<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"ZRANGE");
  };
  let (Some(arg_a), Some(arg_b)) = (arg_li.get(1), arg_li.get(2)) else {
    return arity_err(sink, b"ZRANGE");
  };
  let mut by_score = false;
  let mut by_lex = false;
  let mut limit_empty = false;
  let mut cfg = ZRangeCfg::default();
  let mut idx = 3_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"BYSCORE") {
      by_score = true;
    } else if opt.eq_ignore_ascii_case(b"BYLEX") {
      by_lex = true;
    } else if opt.eq_ignore_ascii_case(b"REV") {
      cfg.rev = true;
    } else if opt.eq_ignore_ascii_case(b"WITHSCORES") {
      cfg.with_score = true;
    } else if opt.eq_ignore_ascii_case(b"LIMIT") {
      let (Some(off_raw), Some(cnt_raw)) = (arg_li.get(idx + 1), arg_li.get(idx + 2)) else {
        return syntax_err(sink);
      };
      let (Some(off), Some(cnt)) = (parse_i64(off_raw), parse_i64(cnt_raw)) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      if off < 0 {
        // A negative offset yields an empty reply, but only after every
        // trailing option, range bound and key type has been validated.
        limit_empty = true;
      } else {
        let take = usize::try_from(cnt.max(0)).unwrap_or(usize::MAX);
        let skip = usize::try_from(off).unwrap_or(usize::MAX);
        cfg.limit = Some((skip, if cnt < 0 { usize::MAX } else { take }));
      }
      idx += 3;
      continue;
    } else {
      return syntax_err(sink);
    }
    idx += 1;
  }
  if by_score && by_lex {
    return syntax_err(sink);
  }
  let (first, second) = if (by_score || by_lex) && cfg.rev {
    (arg_b, arg_a)
  } else {
    (arg_a, arg_b)
  };
  let by = if by_score {
    let (Some(min), Some(max)) = (parse_score_bound(first), parse_score_bound(second)) else {
      sink.error_body(b"ERR min or max is not a float")?;
      return Ok(true);
    };
    ZRangeBy::Score { min, max }
  } else if by_lex {
    let (Some(min), Some(max)) = (parse_lex_bound(first), parse_lex_bound(second)) else {
      sink.error_body(b"ERR min or max not valid string range item")?;
      return Ok(true);
    };
    ZRangeBy::Lex { min, max }
  } else {
    let (Some(start), Some(stop)) = (parse_i64(first), parse_i64(second)) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    ZRangeBy::Index { start, stop }
  };
  if limit_empty {
    return run_empty_zrange(ctx, key, sink).await;
  }
  run_zrange(ctx, key, &by, cfg, sink).await
}

async fn cmd_zrangebylex<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  rev: bool,
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let name = if rev {
    b"ZREVRANGEBYLEX".as_slice()
  } else {
    b"ZRANGEBYLEX"
  };
  let (Some(key), Some(arg_a), Some(arg_b)) = (arg_li.first(), arg_li.get(1), arg_li.get(2)) else {
    return arity_err(sink, name);
  };
  let mut cfg = ZRangeCfg {
    rev,
    limit: None,
    with_score: false,
  };
  let mut limit_empty = false;
  let rest = arg_li.get(3..).unwrap_or(&[]);
  if !rest.is_empty() {
    let [kw, off_raw, cnt_raw] = rest else {
      return syntax_err(sink);
    };
    if !kw.eq_ignore_ascii_case(b"LIMIT") {
      return syntax_err(sink);
    }
    let (Some(off), Some(cnt)) = (parse_i64(off_raw), parse_i64(cnt_raw)) else {
      sink.error_body(b"ERR value is not an integer or out of range")?;
      return Ok(true);
    };
    if off < 0 {
      limit_empty = true;
    } else {
      let skip = usize::try_from(off).unwrap_or(usize::MAX);
      let take = if cnt < 0 {
        usize::MAX
      } else {
        usize::try_from(cnt).unwrap_or(usize::MAX)
      };
      cfg.limit = Some((skip, take));
    }
  }
  let (raw_min, raw_max) = if rev { (arg_b, arg_a) } else { (arg_a, arg_b) };
  let (Some(min), Some(max)) = (parse_lex_bound(raw_min), parse_lex_bound(raw_max)) else {
    sink.error_body(b"ERR min or max not valid string range item")?;
    return Ok(true);
  };
  let by = ZRangeBy::Lex { min, max };
  if limit_empty {
    return run_empty_zrange(ctx, key, sink).await;
  }
  run_zrange(ctx, key, &by, cfg, sink).await
}

async fn run_zrange<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  key: &[u8],
  by: &ZRangeBy,
  cfg: ZRangeCfg,
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zrange(key, by, cfg).await {
    Ok(item_li) => {
      if cfg.with_score {
        put_zset_pair_li(sink, item_li)
      } else {
        sink
          .bulk_li(item_li.into_iter().map(|item| item.member).collect())
          .map(|()| true)
      }
    }
    Err(err) => store_err(sink, err),
  }
}

/// Writes one scored member list, nesting each `[member, score]` pair on RESP3.
pub(crate) fn put_zset_pair_li(sink: &mut ReplySink<'_>, item_li: Vec<ZItem>) -> Result<bool> {
  if sink.version() == RespVersion::Resp3 {
    sink.array_len(item_li.len())?;
    for item in item_li {
      sink.array_len(2)?;
      sink.bulk(Some(&item.member))?;
      sink.bulk(Some(format_f64(item.score).as_bytes()))?;
      sink.end()?;
    }
  } else {
    sink.array_len(item_li.len().saturating_mul(2))?;
    for item in item_li {
      sink.bulk(Some(&item.member))?;
      sink.bulk(Some(format_f64(item.score).as_bytes()))?;
    }
  }
  sink.end()?;
  Ok(true)
}

/// Validates the key type, then returns the empty reply of a negative `LIMIT`
/// offset. `ZCARD` is the cheapest type check that reaches the same
/// `WRONGTYPE` verdict as `ZRANGE` without scanning any member.
async fn run_empty_zrange<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  key: &[u8],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zcard(key).await {
    Ok(_) => {
      sink.array_len(0)?;
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Wakes one blocked sorted-set consumer after a store-level insert.
pub(crate) fn wake_pop_waiter<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  key: &[u8],
) -> Result<()> {
  let queue = ctx.open_queue()?;
  queue.on_watch_event(&WatchEvent {
    payload: WatchPayload::Key(key.to_vec()),
    resolved_ts: Tso::ZERO,
    kind: WatchKind::BlockingList,
  })?;
  Ok(())
}
