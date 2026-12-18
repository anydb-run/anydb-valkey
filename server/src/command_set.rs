//! Valkey set command dispatch over [`ValkeyStore`].

use anydb_kv::KvClient;
use anydb_valkey_store::{SRandMember, SScanCfg, SScanCursor, ValkeyStore};
use ihash::{HashSet, HashSetExt};

use crate::{
  command_store::{
    arity_err, bool_reply, cursor_decode, cursor_text, integer_reply, open_hook, parse_i64,
    parse_positive_count, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes one set command or returns `false` when `name` is not a set command.
pub(crate) async fn exec_set_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if !is_set_cmd(name) {
    return Ok(false);
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  if name.eq_ignore_ascii_case(b"SSCAN") {
    return cmd_sscan(&handle, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"SADD") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, name);
    };
    let member_li = arg_li.get(1..).unwrap_or(&[]);
    if member_li.is_empty() {
      return arity_err(sink, name);
    }
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.sadd(key, member_li).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SREM") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, name);
    };
    let raw_li = arg_li.get(1..).unwrap_or(&[]);
    if raw_li.is_empty() {
      return arity_err(sink, name);
    }
    let mut seen: HashSet<&[u8]> = HashSet::new();
    let member_li: Vec<Vec<u8>> = raw_li
      .iter()
      .filter(|member| seen.insert(member.as_slice()))
      .cloned()
      .collect();
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.srem(key, &member_li).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SISMEMBER") {
    let [key, member] = arg_li else {
      return arity_err(sink, name);
    };
    return match handle.sismember(key, member).await {
      Ok(ok) => bool_reply(sink, ok),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SMISMEMBER") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, name);
    };
    let member_li = arg_li.get(1..).unwrap_or(&[]);
    if member_li.is_empty() {
      return arity_err(sink, name);
    }
    return match handle.smismember(key, member_li).await {
      Ok(hit_li) => {
        sink.array_len(hit_li.len())?;
        for hit in hit_li {
          sink.integer(i64::from(hit))?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SCARD") {
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    return match handle.scard(key).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SMEMBERS") {
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    return match handle.smembers(key).await {
      Ok(member_li) => {
        sink.bulk_li(member_li)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SMOVE") {
    let [src, dst, member] = arg_li else {
      return arity_err(sink, name);
    };
    return match handle.smove(src, dst, member).await {
      Ok(ok) => bool_reply(sink, ok),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SPOP") || name.eq_ignore_ascii_case(b"SRANDMEMBER") {
    return exec_random(ctx, &handle, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"SDIFF")
    || name.eq_ignore_ascii_case(b"SINTER")
    || name.eq_ignore_ascii_case(b"SUNION")
  {
    if arg_li.is_empty() {
      return arity_err(sink, name);
    }
    let res = if name.eq_ignore_ascii_case(b"SDIFF") {
      handle.sdiff(arg_li).await
    } else if name.eq_ignore_ascii_case(b"SINTER") {
      handle.sinter(arg_li).await
    } else {
      handle.sunion(arg_li).await
    };
    return match res {
      Ok(member_li) => {
        sink.bulk_li(member_li)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SDIFFSTORE")
    || name.eq_ignore_ascii_case(b"SINTERSTORE")
    || name.eq_ignore_ascii_case(b"SUNIONSTORE")
  {
    let Some(dst) = arg_li.first() else {
      return arity_err(sink, name);
    };
    let key_li = arg_li.get(1..).unwrap_or(&[]);
    if key_li.is_empty() {
      return arity_err(sink, name);
    }
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    let res = if name.eq_ignore_ascii_case(b"SDIFFSTORE") {
      handle.sdiffstore_with_hook(dst, key_li, &hook).await
    } else if name.eq_ignore_ascii_case(b"SINTERSTORE") {
      handle.sinterstore_with_hook(dst, key_li, &hook).await
    } else {
      handle.sunionstore_with_hook(dst, key_li, &hook).await
    };
    return match res {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SINTERCARD") {
    let Some(raw_num_key) = arg_li.first() else {
      return arity_err(sink, name);
    };
    let Some(num_key) = parse_i64(raw_num_key).and_then(|cnt| usize::try_from(cnt).ok()) else {
      sink.error_body(b"ERR numkeys should be greater than 0")?;
      return Ok(true);
    };
    let Some(need) = num_key.checked_add(1) else {
      sink.error_body(b"ERR Number of keys can't be greater than number of args")?;
      return Ok(true);
    };
    if num_key == 0 || arg_li.len() < need {
      sink.error_body(b"ERR Number of keys can't be greater than number of args")?;
      return Ok(true);
    }
    let key_li = &arg_li[1..=num_key];
    let limit = match parse_limit(arg_li.get(need..).unwrap_or(&[])) {
      Some(limit) => limit,
      None => return syntax_err(sink),
    };
    return match handle.sintercard(key_li, limit).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  Ok(false)
}

/// Whether `name` is one of the set commands handled here.
fn is_set_cmd(name: &[u8]) -> bool {
  [
    b"SADD".as_slice(),
    b"SREM",
    b"SISMEMBER",
    b"SMISMEMBER",
    b"SCARD",
    b"SMEMBERS",
    b"SMOVE",
    b"SPOP",
    b"SRANDMEMBER",
    b"SDIFF",
    b"SINTER",
    b"SUNION",
    b"SDIFFSTORE",
    b"SINTERSTORE",
    b"SUNIONSTORE",
    b"SINTERCARD",
    b"SSCAN",
  ]
  .iter()
  .any(|cmd| name.eq_ignore_ascii_case(cmd))
}

/// Serves `SSCAN key cursor [MATCH pattern] [COUNT count]`.
async fn cmd_sscan<B: KvClient + 'static>(
  handle: &ValkeyStore<B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_cursor)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"SSCAN");
  };
  let Some(cursor) = parse_sscan_cursor(raw_cursor) else {
    sink.error_body(b"ERR invalid cursor")?;
    return Ok(true);
  };
  let mut cfg = SScanCfg::default();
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
  match handle.sscan(key, &cursor, &cfg).await {
    Ok(page) => {
      let next = match &page.cursor.member {
        Some(member) => cursor_text(&[member]),
        None => b"0".to_vec(),
      };
      sink.array_len(2)?;
      sink.bulk(Some(&next))?;
      sink.bulk_li(page.member_li)?;
      sink.end()?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Parses one `SSCAN` cursor bulk string.
fn parse_sscan_cursor(raw: &[u8]) -> Option<SScanCursor> {
  if raw == b"0" {
    return Some(SScanCursor::start());
  }
  let part_li = cursor_decode(raw)?;
  let member = part_li.first()?.clone();
  Some(SScanCursor {
    member: Some(member),
  })
}

/// Serves `SPOP` and `SRANDMEMBER` in their single and counted forms.
async fn exec_random<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  handle: &ValkeyStore<B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, name);
  };
  let count = match arg_li.get(1) {
    Some(raw) => match parse_i64(raw) {
      Some(count) => Some(count),
      None => {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      }
    },
    None => None,
  };
  if arg_li.len() > 2 {
    return arity_err(sink, name);
  }
  let res = if name.eq_ignore_ascii_case(b"SPOP") {
    let Some(_) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    handle.spop(key, count).await
  } else {
    handle.srandmember(key, count).await
  };
  match res {
    Ok(SRandMember::Member(member)) => {
      sink.bulk(member.as_deref())?;
      Ok(true)
    }
    Ok(SRandMember::MemberList(member_li)) => {
      sink.bulk_li(member_li)?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Parses the optional `LIMIT` clause of `SINTERCARD`.
fn parse_limit(rest: &[Vec<u8>]) -> Option<usize> {
  match rest {
    [] => Some(0),
    [flag, raw] if flag.eq_ignore_ascii_case(b"LIMIT") => usize::try_from(parse_i64(raw)?).ok(),
    _ => None,
  }
}
