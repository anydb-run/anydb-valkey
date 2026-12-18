//! Valkey stream and consumer-group command dispatch over [`ValkeyQueue`].

use std::time::Duration;

use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::{
  AddId, IdBound, StreamEntry, StreamId, StreamRead, StreamReadId, TrimBy, TrimCfg, XAddCfg,
  XReadCfg,
};
use anydb_valkey_store::{Error as StoreError, ValkeyType};

use crate::{
  command_store::{
    arity_err, integer_reply, open, parse_i64, parse_positive_count, parse_u64, queue_err,
    store_err, syntax_err,
  },
  command_stream_group::exec_stream_group_cmd,
  error::Result,
  reply::{ReplySink, store_err_body},
  store_ctx::StoreCtx,
};

/// Executes one stream command or returns `false` when `name` is not one.
pub(crate) async fn exec_stream_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"XADD") {
    return cmd_xadd(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XLEN") {
    let [key] = arg_li else {
      return arity_err(sink, b"XLEN");
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.xlen(key).await {
      Ok(len) => integer_reply(sink, len),
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"XRANGE") || name.eq_ignore_ascii_case(b"XREVRANGE") {
    return cmd_xrange(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XDEL") {
    return cmd_xdel(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XTRIM") {
    return cmd_xtrim(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XREAD") {
    return cmd_xread(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XSETID") {
    return cmd_xsetid(ctx, arg_li, sink).await;
  }
  exec_stream_group_cmd(ctx, name, arg_li, sink).await
}

/// Serves `XADD key [NOMKSTREAM] [MAXLEN|MINID ...] id field value ...`.
async fn cmd_xadd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"XADD");
  };
  let mut cfg = XAddCfg::default();
  let mut idx = 1_usize;
  while let Some(token) = arg_li.get(idx) {
    if token.eq_ignore_ascii_case(b"NOMKSTREAM") {
      cfg.nomkstream = true;
      idx += 1;
    } else if token.eq_ignore_ascii_case(b"MAXLEN") || token.eq_ignore_ascii_case(b"MINID") {
      let (trim, next) = match parse_trim(arg_li, idx) {
        Some(parsed) => parsed,
        None => return syntax_err(sink),
      };
      cfg.trim = Some(trim);
      idx = next;
    } else {
      break;
    }
  }
  let Some(raw_id) = arg_li.get(idx) else {
    return arity_err(sink, b"XADD");
  };
  let Ok(id) = AddId::parse(raw_id) else {
    sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
    return Ok(true);
  };
  let field_li = arg_li.get(idx + 1..).unwrap_or(&[]);
  if field_li.is_empty() || !field_li.len().is_multiple_of(2) {
    return arity_err(sink, b"XADD");
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  match queue.xadd(key, id, field_li, &cfg).await {
    Ok(Some(id)) => {
      sink.bulk(Some(id.to_string().as_bytes()))?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `XRANGE` and `XREVRANGE`.
async fn cmd_xrange<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let reverse = name.eq_ignore_ascii_case(b"XREVRANGE");
  let (Some(key), Some(raw_a), Some(raw_b)) = (arg_li.first(), arg_li.get(1), arg_li.get(2)) else {
    return arity_err(sink, name);
  };
  let (Ok(first), Ok(second)) = (IdBound::parse(raw_a), IdBound::parse(raw_b)) else {
    sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
    return Ok(true);
  };
  let mut count = None;
  match arg_li.get(3..).unwrap_or(&[]) {
    [] => {}
    [flag, raw] if flag.eq_ignore_ascii_case(b"COUNT") => {
      let Some(parsed) = parse_positive_count(Some(raw), sink)? else {
        return Ok(true);
      };
      count = Some(parsed);
    }
    _ => return syntax_err(sink),
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let res = if reverse {
    queue.xrevrange(key, first, second, count).await
  } else {
    queue.xrange(key, first, second, count).await
  };
  match res {
    Ok(entry_li) => put_entry_li(sink, entry_li),
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `XDEL key id [id ...]`.
async fn cmd_xdel<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"XDEL");
  };
  let raw_li = arg_li.get(1..).unwrap_or(&[]);
  if raw_li.is_empty() {
    return arity_err(sink, b"XDEL");
  }
  let Some(id_li) = parse_stream_id_li(raw_li) else {
    sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
    return Ok(true);
  };
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  match queue.xdel_bounded(key, &id_li).await {
    Ok(cnt) => integer_reply(sink, cnt),
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `XTRIM key MAXLEN|MINID [~|=] threshold [LIMIT count]`.
async fn cmd_xtrim<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"XTRIM");
  };
  let Some((trim, next)) = parse_trim(arg_li, 1) else {
    return syntax_err(sink);
  };
  if next != arg_li.len() {
    return syntax_err(sink);
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  match queue.xtrim(key, &trim).await {
    Ok(cnt) => integer_reply(sink, cnt),
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `XREAD [COUNT n] [BLOCK ms] STREAMS key... id...`.
async fn cmd_xread<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let mut cfg = XReadCfg::default();
  let mut idx = 0_usize;
  while let Some(token) = arg_li.get(idx) {
    if token.eq_ignore_ascii_case(b"STREAMS") {
      idx += 1;
      break;
    }
    if token.eq_ignore_ascii_case(b"COUNT") {
      let Some(count) = parse_positive_count(arg_li.get(idx + 1), sink)? else {
        return Ok(true);
      };
      cfg.count = Some(count);
      idx += 2;
      continue;
    }
    if token.eq_ignore_ascii_case(b"BLOCK") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_u64(raw)) else {
        sink.error_body(b"ERR timeout is not an integer or out of range")?;
        return Ok(true);
      };
      cfg.block = Some(Duration::from_millis(raw));
      idx += 2;
      continue;
    }
    return syntax_err(sink);
  }
  let rest = arg_li.get(idx..).unwrap_or(&[]);
  if rest.is_empty() || !rest.len().is_multiple_of(2) {
    return syntax_err(sink);
  }
  let half = rest.len() / 2;
  let key_li = rest[..half].to_vec();
  let Some(id_li) = rest[half..]
    .iter()
    .map(|raw| StreamReadId::parse(raw).ok())
    .collect::<Option<Vec<_>>>()
  else {
    sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
    return Ok(true);
  };
  let res = match cfg.block {
    Some(block) => {
      ctx
        .block_queue_run(Some(block), false, async |queue, left| {
          let retry_cfg = XReadCfg { block: left, ..cfg };
          queue.xread(&key_li, &id_li, &retry_cfg).await
        })
        .await
    }
    None => match ctx.open_queue() {
      Ok(queue) => queue.xread(&key_li, &id_li, &cfg).await,
      Err(err) => Err(err),
    },
  };
  match res {
    Ok(Some(read_li)) => put_read_li(sink, read_li),
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Writes one array of stream entries.
pub(crate) fn put_entry_li(sink: &mut ReplySink<'_>, entry_li: Vec<StreamEntry>) -> Result<bool> {
  sink.array_len(entry_li.len())?;
  for entry in &entry_li {
    put_entry(sink, entry)?;
  }
  sink.end()?;
  Ok(true)
}

/// Writes one `[id, [field, value...]]` entry.
pub(crate) fn put_entry(sink: &mut ReplySink<'_>, entry: &StreamEntry) -> Result<()> {
  sink.array_len(2)?;
  sink.bulk(Some(entry.id.to_string().as_bytes()))?;
  if entry.deleted {
    sink.null()?;
  } else {
    sink.bulk_li(entry.field_li.clone())?;
  }
  sink.end()
}

/// Writes one `XREAD` / `XREADGROUP` reply.
///
/// RESP3 streams the reply as a map from stream key to entries; RESP2 keeps the
/// flat array of `[key, entries]` pairs.
pub(crate) fn put_read_li(sink: &mut ReplySink<'_>, read_li: Vec<StreamRead>) -> Result<bool> {
  let resp3 = sink.version() == RespVersion::Resp3;
  if resp3 {
    sink.map_len(read_li.len())?;
  } else {
    sink.array_len(read_li.len())?;
  }
  for read in read_li {
    if !resp3 {
      sink.array_len(2)?;
    }
    sink.bulk(Some(&read.key))?;
    put_entry_li(sink, read.entry_li)?;
    if !resp3 {
      sink.end()?;
    }
  }
  sink.end()?;
  Ok(true)
}

/// Parses a list of stream identifiers.
pub(crate) fn parse_stream_id_li(raw_li: &[Vec<u8>]) -> Option<Vec<StreamId>> {
  raw_li.iter().map(|raw| StreamId::parse(raw).ok()).collect()
}

/// Parses one `[~|=] threshold [LIMIT count]` trim clause starting at `idx`.
pub(crate) fn parse_trim(arg_li: &[Vec<u8>], idx: usize) -> Option<(TrimCfg, usize)> {
  let mode = arg_li.get(idx)?;
  let mut next = idx + 1;
  let approx = arg_li.get(next).is_some_and(|token| token == b"~");
  if approx || arg_li.get(next).is_some_and(|token| token == b"=") {
    next += 1;
  }
  let raw = arg_li.get(next)?;
  next += 1;
  let by = if mode.eq_ignore_ascii_case(b"MAXLEN") {
    TrimBy::MaxLen(parse_u64(raw)?)
  } else if mode.eq_ignore_ascii_case(b"MINID") {
    TrimBy::MinId(StreamId::parse(raw).ok()?)
  } else {
    return None;
  };
  let mut limit = None;
  if let Some(token) = arg_li.get(next)
    && token.eq_ignore_ascii_case(b"LIMIT")
  {
    let raw = arg_li.get(next + 1)?;
    limit = Some(usize::try_from(parse_u64(raw)?).ok()?);
    next += 2;
  }
  Some((TrimCfg { by, approx, limit }, next))
}

/// Serves `XSETID key last-id [ENTRIESADDED count] [MAXDELETEDID id]`.
async fn cmd_xsetid<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_id)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"XSETID");
  };
  let Ok(id) = StreamId::parse(raw_id) else {
    sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
    return Ok(true);
  };
  let mut entries_added = None;
  let mut max_deleted_id = None;
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"ENTRIESADDED") {
      let Some(raw) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Some(raw_count) = parse_i64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      if raw_count < 0 {
        sink.error_body(b"ERR entries_added must be positive")?;
        return Ok(true);
      }
      entries_added = Some(u64::try_from(raw_count).unwrap_or(u64::MAX));
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"MAXDELETEDID") {
      let Some(raw) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Ok(max_id) = StreamId::parse(raw) else {
        sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
        return Ok(true);
      };
      if max_id > id {
        sink.error_body(
          b"ERR The ID specified in XSETID is smaller than the provided max_deleted_entry_id",
        )?;
        return Ok(true);
      }
      max_deleted_id = Some(max_id);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  match handle.type_of(key).await {
    Ok(Some(ValkeyType::Stream)) => {}
    Ok(Some(_)) => {
      sink.error_body(&store_err_body(StoreError::WrongType))?;
      return Ok(true);
    }
    Ok(None) => {
      sink.error_body(b"ERR no such key")?;
      return Ok(true);
    }
    Err(err) => return store_err(sink, err),
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let info = match queue.xinfo_stream(key).await {
    Ok(info) => info,
    Err(err) => return queue_err(sink, err),
  };
  if info.max_deleted_id > id {
    sink
      .error_body(b"ERR The ID specified in XSETID is smaller than current max_deleted_entry_id")?;
    return Ok(true);
  }
  if let Some(last) = &info.last
    && last.id > id
  {
    sink
      .error_body(b"ERR The ID specified in XSETID is smaller than the target stream top item")?;
    return Ok(true);
  }
  if let Some(entries) = entries_added
    && info.len > entries
  {
    sink.error_body(
      b"ERR The entries_added specified in XSETID is smaller than the target stream length",
    )?;
    return Ok(true);
  }
  match queue.xsetid(key, id, entries_added, max_deleted_id).await {
    Ok(()) => {
      sink.status(b"OK")?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}
