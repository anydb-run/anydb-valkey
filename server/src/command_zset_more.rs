//! Valkey sorted-set range-store, pop, sampling and algebra commands.

use anydb_kv::KvClient;
use anydb_valkey_store::{
  ZAggregate, ZItem, ZRandMember, ZRangeBy, ZRangeCfg, ZScanCfg, ZScanCursor,
};

use crate::{
  command_store::{
    arity_err, cursor_decode, cursor_text, format_f64, integer_reply, open_hook, parse_f64,
    parse_i64, parse_lex_bound, parse_mpop, parse_positive_count, parse_score_bound,
    parse_zset_side, store_err, syntax_err,
  },
  command_zset::{put_zset_pair_li, wake_pop_waiter},
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes the remaining sorted-set commands or returns `false` when unknown.
pub(crate) async fn exec_zset_more<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"ZRANGESTORE") {
    return cmd_zrangestore(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZPOPMIN") || name.eq_ignore_ascii_case(b"ZPOPMAX") {
    return cmd_zpop(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZMPOP") {
    return cmd_zmpop(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZRANDMEMBER") {
    return cmd_zrandmember(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZSCAN") {
    return cmd_zscan(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZDIFF")
    || name.eq_ignore_ascii_case(b"ZINTER")
    || name.eq_ignore_ascii_case(b"ZUNION")
  {
    return cmd_algebra_read(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZDIFFSTORE")
    || name.eq_ignore_ascii_case(b"ZINTERSTORE")
    || name.eq_ignore_ascii_case(b"ZUNIONSTORE")
  {
    return cmd_algebra_store(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"ZINTERCARD") {
    return cmd_zintercard(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `ZRANGESTORE dst src start stop [BYSCORE|BYLEX] [REV] [LIMIT off cnt]`.
async fn cmd_zrangestore<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(dst), Some(src), Some(raw_a), Some(raw_b)) =
    (arg_li.first(), arg_li.get(1), arg_li.get(2), arg_li.get(3))
  else {
    return arity_err(sink, b"ZRANGESTORE");
  };
  let mut by_score = false;
  let mut by_lex = false;
  let mut limit_empty = false;
  let mut cfg = ZRangeCfg::default();
  let mut idx = 4_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"BYSCORE") {
      by_score = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"BYLEX") {
      by_lex = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"REV") {
      cfg.rev = true;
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
        cfg.limit = Some((
          usize::try_from(off).unwrap_or(usize::MAX),
          if cnt < 0 {
            usize::MAX
          } else {
            usize::try_from(cnt).unwrap_or(usize::MAX)
          },
        ));
      }
      idx += 3;
    } else {
      return syntax_err(sink);
    }
  }
  if by_score && by_lex {
    return syntax_err(sink);
  }
  let (first, second) = if (by_score || by_lex) && cfg.rev {
    (raw_b, raw_a)
  } else {
    (raw_a, raw_b)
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
    cfg.limit = Some((usize::MAX, 0));
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  match handle
    .zrange_store_with_hook(dst, src, &by, cfg, &hook)
    .await
  {
    Ok(cnt) => {
      if cnt > 0 {
        wake_pop_waiter(ctx, dst)?;
      }
      integer_reply(sink, cnt)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZPOPMIN key [count]` and `ZPOPMAX key [count]`.
async fn cmd_zpop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, name);
  };
  let count = match arg_li.get(1) {
    Some(raw) => match parse_i64(raw) {
      Some(cnt) if cnt >= 0 => Some(cnt),
      _ => {
        sink.error_body(b"ERR value is out of range, must be positive")?;
        return Ok(true);
      }
    },
    None => None,
  };
  if arg_li.len() > 2 {
    return arity_err(sink, name);
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let res = if name.eq_ignore_ascii_case(b"ZPOPMIN") {
    handle.zpopmin(key, count).await
  } else {
    handle.zpopmax(key, count).await
  };
  match res {
    Ok(item_li) => put_zset_pair_li(sink, item_li),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZMPOP numkeys key [key...] MIN|MAX [COUNT count]`.
async fn cmd_zmpop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some((key_li, min, count)) = parse_mpop(arg_li, parse_zset_side) else {
    return syntax_err(sink);
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zmpop(&key_li, min, count).await {
    Ok(Some((key, item_li))) => {
      put_zmpop(sink, &key, item_li)?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZRANDMEMBER key [count [WITHSCORES]]`.
async fn cmd_zrandmember<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"ZRANDMEMBER");
  };
  let count = match arg_li.get(1) {
    Some(raw) => match parse_i64(raw) {
      Some(cnt) => Some(cnt),
      None => {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      }
    },
    None => None,
  };
  let with_score = match arg_li.get(2) {
    Some(flag) if flag.eq_ignore_ascii_case(b"WITHSCORES") => true,
    Some(_) => return syntax_err(sink),
    None => false,
  };
  if arg_li.len() > 3 || (with_score && count.is_none()) {
    return syntax_err(sink);
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zrandmember(key, count).await {
    Ok(ZRandMember::Item(item)) => {
      sink.bulk(item.as_ref().map(|item| item.member.as_slice()))?;
      Ok(true)
    }
    Ok(ZRandMember::ItemList(item_li)) => {
      if with_score {
        put_zset_pair_li(sink, item_li)
      } else {
        sink.bulk_li(item_li.into_iter().map(|item| item.member).collect())?;
        Ok(true)
      }
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZSCAN key cursor [MATCH pattern] [COUNT count]`.
async fn cmd_zscan<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_cursor)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"ZSCAN");
  };
  let Some(cursor) = parse_zscan_cursor(raw_cursor) else {
    sink.error_body(b"ERR invalid cursor")?;
    return Ok(true);
  };
  let mut cfg = ZScanCfg::default();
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
    } else {
      return syntax_err(sink);
    }
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  match handle.zscan(key, &cursor, &cfg).await {
    Ok(page) => {
      let next = match &page.cursor.after {
        Some(item) => zscan_cursor_text(item),
        None => b"0".to_vec(),
      };
      sink.array_len(2)?;
      sink.bulk(Some(&next))?;
      put_item_score_li(sink, page.item_li)?;
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZDIFF`, `ZINTER` and `ZUNION` in their read form.
async fn cmd_algebra_read<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some((key_li, idx)) = parse_key_num(arg_li, 0) else {
    return syntax_err(sink);
  };
  let diff = name.eq_ignore_ascii_case(b"ZDIFF");
  let (weight_li, aggregate, with_score, _) =
    match parse_algebra_tail(&arg_li[idx..], key_li.len(), !diff, true) {
      Some(parsed) => parsed,
      None => return syntax_err(sink),
    };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let res = if diff {
    handle.zdiff(&key_li).await
  } else if name.eq_ignore_ascii_case(b"ZINTER") {
    handle.zinter(&key_li, &weight_li, aggregate).await
  } else {
    handle.zunion(&key_li, &weight_li, aggregate).await
  };
  match res {
    Ok(item_li) => {
      if with_score {
        put_zset_pair_li(sink, item_li)
      } else {
        sink.bulk_li(item_li.into_iter().map(|item| item.member).collect())?;
        Ok(true)
      }
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZDIFFSTORE`, `ZINTERSTORE` and `ZUNIONSTORE`.
async fn cmd_algebra_store<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(dst) = arg_li.first() else {
    return arity_err(sink, name);
  };
  let Some((key_li, idx)) = parse_key_num(arg_li, 1) else {
    return syntax_err(sink);
  };
  let diff = name.eq_ignore_ascii_case(b"ZDIFFSTORE");
  // The store forms never accept `WITHSCORES`; the value is written, not returned.
  let (weight_li, aggregate, _, next) =
    match parse_algebra_tail(&arg_li[idx..], key_li.len(), !diff, false) {
      Some(parsed) => parsed,
      None => return syntax_err(sink),
    };
  if next != arg_li.len() - idx {
    return syntax_err(sink);
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let res = if diff {
    handle.zdiffstore_with_hook(dst, &key_li, &hook).await
  } else if name.eq_ignore_ascii_case(b"ZINTERSTORE") {
    handle
      .zinterstore_with_hook(dst, &key_li, &weight_li, aggregate, &hook)
      .await
  } else {
    handle
      .zunionstore_with_hook(dst, &key_li, &weight_li, aggregate, &hook)
      .await
  };
  match res {
    Ok(cnt) => {
      if cnt > 0 {
        wake_pop_waiter(ctx, dst)?;
      }
      integer_reply(sink, cnt)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `ZINTERCARD numkeys key [key...] [LIMIT limit]`.
async fn cmd_zintercard<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some((key_li, idx)) = parse_key_num(arg_li, 0) else {
    return syntax_err(sink);
  };
  let limit = match arg_li.get(idx..).unwrap_or(&[]) {
    [] => 0,
    [flag, raw] if flag.eq_ignore_ascii_case(b"LIMIT") => {
      let Some(limit) = parse_i64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      if limit < 0 {
        sink.error_body(b"ERR LIMIT can't be negative")?;
        return Ok(true);
      }
      usize::try_from(limit).unwrap_or(usize::MAX)
    }
    _ => return syntax_err(sink),
  };
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  // The streaming intersection stops as soon as `LIMIT` is reached, so it never
  // materialises the whole result set.
  match handle.zintercard(&key_li, limit).await {
    Ok(cnt) => integer_reply(sink, cnt),
    Err(err) => store_err(sink, err),
  }
}

/// Parsed `numkeys key...` group and the index of the first trailing option.
type KeyNumArg = (Vec<Vec<u8>>, usize);

/// Parsed weights, aggregate, `WITHSCORES` flag and consumed item count.
type AlgebraTail = (Vec<f64>, ZAggregate, bool, usize);

/// Parses `numkeys key [key...]` starting at `start`, returning the keys and
/// the index of the first trailing option.
fn parse_key_num(arg_li: &[Vec<u8>], start: usize) -> Option<KeyNumArg> {
  let num_key = usize::try_from(parse_i64(arg_li.get(start)?)?).ok()?;
  if num_key == 0 {
    return None;
  }
  let begin = start + 1;
  let end = begin.checked_add(num_key)?;
  let key_li = arg_li.get(begin..end)?.to_vec();
  Some((key_li, end))
}

/// Parses `[WEIGHTS ...] [AGGREGATE SUM|MIN|MAX] [WITHSCORES]`.
///
/// `allow_with_score` is false for the store forms, where the flag is invalid.
fn parse_algebra_tail(
  rest: &[Vec<u8>],
  key_cnt: usize,
  allow_weights: bool,
  allow_with_score: bool,
) -> Option<AlgebraTail> {
  let mut weight_li = vec![1.0; key_cnt];
  let mut aggregate = ZAggregate::Sum;
  let mut with_score = false;
  let mut idx = 0_usize;
  while let Some(token) = rest.get(idx) {
    if allow_weights && token.eq_ignore_ascii_case(b"WEIGHTS") {
      let weight_raw = rest.get(idx + 1..idx + 1 + key_cnt)?;
      for (slot, raw) in weight_li.iter_mut().zip(weight_raw) {
        *slot = parse_f64(raw)?;
      }
      idx += 1 + key_cnt;
    } else if allow_weights && token.eq_ignore_ascii_case(b"AGGREGATE") {
      let raw = rest.get(idx + 1)?;
      aggregate = if raw.eq_ignore_ascii_case(b"SUM") {
        ZAggregate::Sum
      } else if raw.eq_ignore_ascii_case(b"MIN") {
        ZAggregate::Min
      } else if raw.eq_ignore_ascii_case(b"MAX") {
        ZAggregate::Max
      } else {
        return None;
      };
      idx += 2;
    } else if allow_with_score && token.eq_ignore_ascii_case(b"WITHSCORES") {
      with_score = true;
      idx += 1;
    } else {
      return None;
    }
  }
  Some((weight_li, aggregate, with_score, idx))
}

/// Writes one `ZMPOP` reply as `[key, [[member, score], ...]]`.
fn put_zmpop(sink: &mut ReplySink<'_>, key: &[u8], item_li: Vec<ZItem>) -> Result<()> {
  sink.array_len(2)?;
  sink.bulk(Some(key))?;
  sink.array_len(item_li.len())?;
  for item in item_li {
    sink.array_len(2)?;
    sink.bulk(Some(&item.member))?;
    sink.bulk(Some(format_f64(item.score).as_bytes()))?;
    sink.end()?;
  }
  sink.end()?;
  sink.end()?;
  Ok(())
}

/// Writes one flat `[member, score, ...]` sequence.
fn put_item_score_li(sink: &mut ReplySink<'_>, item_li: Vec<ZItem>) -> Result<bool> {
  sink.array_len(item_li.len().saturating_mul(2))?;
  for item in item_li {
    sink.bulk(Some(&item.member))?;
    sink.bulk(Some(format_f64(item.score).as_bytes()))?;
  }
  sink.end()?;
  Ok(true)
}

/// Encodes one `ZSCAN` cursor.
fn zscan_cursor_text(item: &ZItem) -> Vec<u8> {
  let score = item.score.to_bits().to_be_bytes();
  cursor_text(&[&score, &item.member])
}

/// Decodes one `ZSCAN` cursor.
fn parse_zscan_cursor(raw: &[u8]) -> Option<ZScanCursor> {
  if raw == b"0" {
    return Some(ZScanCursor::start());
  }
  let part_li = cursor_decode(raw)?;
  let score_raw = part_li.first()?;
  let score: [u8; 8] = score_raw.as_slice().try_into().ok()?;
  let member = part_li.get(1)?.clone();
  Some(ZScanCursor {
    after: Some(ZItem::new(
      f64::from_bits(u64::from_be_bytes(score)),
      member,
    )),
  })
}
