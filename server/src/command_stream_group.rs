//! Valkey stream consumer-group, pending, claim and info commands.

use std::time::Duration;

use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_queue::{
  ClaimedEntry, ConsumerInfo, GroupInfo, GroupReadId, GroupStart, IdBound, PendingRangeCfg,
  StreamEntry, StreamId, XAutoClaimCfg, XClaimCfg, XReadGroupCfg,
};

use crate::{
  command_store::{
    arity_err, integer_reply, parse_positive_count, parse_u64, queue_err, syntax_err,
  },
  command_stream::{parse_stream_id_li, put_entry, put_read_li},
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes one stream consumer-group command or returns `false` when unknown.
pub(crate) async fn exec_stream_group_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"XGROUP") {
    return cmd_xgroup(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XREADGROUP") {
    return cmd_xreadgroup(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XACK") {
    let Some(key) = arg_li.first() else {
      return arity_err(sink, b"XACK");
    };
    let (Some(group), Some(id_raw)) = (arg_li.get(1), arg_li.get(2..)) else {
      return arity_err(sink, b"XACK");
    };
    if id_raw.is_empty() {
      return arity_err(sink, b"XACK");
    }
    let Some(id_li) = parse_stream_id_li(id_raw) else {
      sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
      return Ok(true);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    return match queue.xack(key, group, &id_li).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"XPENDING") {
    return cmd_xpending(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XCLAIM") {
    return cmd_xclaim(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XAUTOCLAIM") {
    return cmd_xautoclaim(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"XINFO") {
    return cmd_xinfo(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `XGROUP CREATE|SETID|DESTROY|CREATECONSUMER|DELCONSUMER`.
async fn cmd_xgroup<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(sub) = arg_li.first() else {
    return arity_err(sink, b"XGROUP");
  };
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  if sub.eq_ignore_ascii_case(b"CREATE") {
    let (Some(key), Some(group), Some(raw_id)) = (arg_li.get(1), arg_li.get(2), arg_li.get(3))
    else {
      return arity_err(sink, b"XGROUP");
    };
    let Ok(start) = GroupStart::parse(raw_id) else {
      sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
      return Ok(true);
    };
    let mut mkstream = false;
    let mut entries_read = None;
    let mut idx = 4_usize;
    while let Some(token) = arg_li.get(idx) {
      if token.eq_ignore_ascii_case(b"MKSTREAM") {
        mkstream = true;
        idx += 1;
      } else if token.eq_ignore_ascii_case(b"ENTRIESREAD") {
        let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_u64(raw)) else {
          return syntax_err(sink);
        };
        entries_read = Some(raw);
        idx += 2;
      } else {
        return syntax_err(sink);
      }
    }
    return match queue
      .xgroup_create(key, group, start, mkstream, entries_read)
      .await
    {
      Ok(_) => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if sub.eq_ignore_ascii_case(b"SETID") {
    let (Some(key), Some(group), Some(raw_id)) = (arg_li.get(1), arg_li.get(2), arg_li.get(3))
    else {
      return arity_err(sink, b"XGROUP");
    };
    let Ok(start) = GroupStart::parse(raw_id) else {
      sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
      return Ok(true);
    };
    let mut entries_read = None;
    match arg_li.get(4..).unwrap_or(&[]) {
      [] => {}
      [flag, raw] if flag.eq_ignore_ascii_case(b"ENTRIESREAD") => {
        let Some(raw) = parse_u64(raw) else {
          return syntax_err(sink);
        };
        entries_read = Some(raw);
      }
      _ => return syntax_err(sink),
    }
    return match queue.xgroup_setid(key, group, start, entries_read).await {
      Ok(_) => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if sub.eq_ignore_ascii_case(b"DESTROY") {
    let (Some(key), Some(group)) = (arg_li.get(1), arg_li.get(2)) else {
      return arity_err(sink, b"XGROUP");
    };
    if arg_li.len() != 3 {
      return arity_err(sink, b"XGROUP");
    }
    return match queue.xgroup_destroy(key, group).await {
      Ok(ok) => integer_reply(sink, u64::from(ok)),
      Err(err) => queue_err(sink, err),
    };
  }
  if sub.eq_ignore_ascii_case(b"CREATECONSUMER") {
    let (Some(key), Some(group), Some(consumer)) = (arg_li.get(1), arg_li.get(2), arg_li.get(3))
    else {
      return arity_err(sink, b"XGROUP");
    };
    if arg_li.len() != 4 {
      return arity_err(sink, b"XGROUP");
    }
    return match queue.xgroup_createconsumer(key, group, consumer).await {
      Ok(ok) => integer_reply(sink, u64::from(ok)),
      Err(err) => queue_err(sink, err),
    };
  }
  if sub.eq_ignore_ascii_case(b"DELCONSUMER") {
    let (Some(key), Some(group), Some(consumer)) = (arg_li.get(1), arg_li.get(2), arg_li.get(3))
    else {
      return arity_err(sink, b"XGROUP");
    };
    if arg_li.len() != 4 {
      return arity_err(sink, b"XGROUP");
    }
    return match queue.xgroup_delconsumer(key, group, consumer).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => queue_err(sink, err),
    };
  }
  sink.error_body(b"ERR Unknown XGROUP subcommand or wrong number of arguments")?;
  Ok(true)
}

/// Serves `XREADGROUP GROUP group consumer [COUNT n] [BLOCK ms] [NOACK] STREAMS ...`.
async fn cmd_xreadgroup<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(group_flag), Some(group), Some(consumer)) =
    (arg_li.first(), arg_li.get(1), arg_li.get(2))
  else {
    return arity_err(sink, b"XREADGROUP");
  };
  if !group_flag.eq_ignore_ascii_case(b"GROUP") {
    return syntax_err(sink);
  }
  let mut cfg = XReadGroupCfg::default();
  let mut idx = 3_usize;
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
    if token.eq_ignore_ascii_case(b"NOACK") {
      cfg.noack = true;
      idx += 1;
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
    .map(|raw| GroupReadId::parse(raw).ok())
    .collect::<Option<Vec<_>>>()
  else {
    sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
    return Ok(true);
  };
  let res = match cfg.block {
    Some(block) => {
      ctx
        .block_queue_run(Some(block), true, async |queue, left| {
          let retry_cfg = XReadGroupCfg { block: left, ..cfg };
          queue
            .xreadgroup(group, consumer, &key_li, &id_li, &retry_cfg)
            .await
        })
        .await
    }
    None => match ctx.open_queue() {
      Ok(queue) => {
        queue
          .xreadgroup(group, consumer, &key_li, &id_li, &cfg)
          .await
      }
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

/// Serves `XPENDING key group` and its extended range form.
async fn cmd_xpending<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(group)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"XPENDING");
  };
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  let rest = arg_li.get(2..).unwrap_or(&[]);
  if rest.is_empty() {
    return match queue.xpending(key, group).await {
      Ok(summary) => {
        sink.array_len(4)?;
        sink.integer(i64::try_from(summary.cnt).unwrap_or(i64::MAX))?;
        put_optional_id(sink, summary.min_id)?;
        put_optional_id(sink, summary.max_id)?;
        sink.array_len(summary.consumer_pending_li.len())?;
        for consumer in summary.consumer_pending_li {
          sink.array_len(2)?;
          sink.bulk(Some(&consumer.name))?;
          sink.integer(i64::try_from(consumer.cnt).unwrap_or(i64::MAX))?;
          sink.end()?;
        }
        sink.end()?;
        sink.end()?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  let mut idx = 0_usize;
  let mut idle_ms = None;
  if let Some(flag) = rest.first()
    && flag.eq_ignore_ascii_case(b"IDLE")
  {
    let Some(raw) = rest.get(1).and_then(|raw| parse_u64(raw)) else {
      return syntax_err(sink);
    };
    idle_ms = Some(raw);
    idx = 2;
  }
  let (Some(raw_start), Some(raw_end), Some(raw_count)) =
    (rest.get(idx), rest.get(idx + 1), rest.get(idx + 2))
  else {
    return syntax_err(sink);
  };
  let (Ok(start), Ok(end)) = (IdBound::parse(raw_start), IdBound::parse(raw_end)) else {
    sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
    return Ok(true);
  };
  let Some(count) = parse_positive_count(Some(raw_count), sink)? else {
    return Ok(true);
  };
  let consumer = rest.get(idx + 3).cloned();
  if rest.len() > idx + 4 {
    return syntax_err(sink);
  }
  let cfg = PendingRangeCfg {
    idle_ms,
    start,
    end,
    count,
    consumer,
  };
  match queue.xpending_range(key, group, &cfg).await {
    Ok(row_li) => {
      sink.array_len(row_li.len())?;
      for row in row_li {
        sink.array_len(4)?;
        sink.bulk(Some(row.id.to_string().as_bytes()))?;
        sink.bulk(Some(&row.consumer))?;
        sink.integer(i64::try_from(row.idle_ms).unwrap_or(i64::MAX))?;
        sink.integer(i64::try_from(row.delivery_cnt).unwrap_or(i64::MAX))?;
        sink.end()?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `XCLAIM key group consumer min-idle id... [options]`.
async fn cmd_xclaim<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(group), Some(consumer), Some(raw_idle)) =
    (arg_li.first(), arg_li.get(1), arg_li.get(2), arg_li.get(3))
  else {
    return arity_err(sink, b"XCLAIM");
  };
  let Some(min_idle_ms) = parse_u64(raw_idle) else {
    sink.error_body(b"ERR Invalid min-idle-time argument for XCLAIM")?;
    return Ok(true);
  };
  let mut cfg = XClaimCfg {
    min_idle_ms,
    ..XClaimCfg::default()
  };
  let mut id_li = Vec::new();
  let mut idx = 4_usize;
  while let Some(token) = arg_li.get(idx) {
    if token.eq_ignore_ascii_case(b"IDLE") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_u64(raw)) else {
        return syntax_err(sink);
      };
      cfg.idle_ms = Some(raw);
      idx += 2;
    } else if token.eq_ignore_ascii_case(b"TIME") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_u64(raw)) else {
        return syntax_err(sink);
      };
      cfg.time_ms = Some(raw);
      idx += 2;
    } else if token.eq_ignore_ascii_case(b"RETRYCOUNT") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_u64(raw)) else {
        return syntax_err(sink);
      };
      cfg.retry_count = Some(raw);
      idx += 2;
    } else if token.eq_ignore_ascii_case(b"FORCE") {
      cfg.force = true;
      idx += 1;
    } else if token.eq_ignore_ascii_case(b"JUSTID") {
      cfg.justid = true;
      idx += 1;
    } else if token.eq_ignore_ascii_case(b"LASTID") {
      let Some(raw) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Ok(last) = StreamId::parse(raw) else {
        return syntax_err(sink);
      };
      cfg.last_id = Some(last);
      idx += 2;
    } else {
      let Ok(id) = StreamId::parse(token) else {
        return syntax_err(sink);
      };
      id_li.push(id);
      idx += 1;
    }
  }
  if id_li.is_empty() {
    return arity_err(sink, b"XCLAIM");
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  match queue.xclaim(key, group, consumer, &id_li, &cfg).await {
    Ok(entry_li) => put_claimed_li(sink, entry_li, cfg.justid),
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `XAUTOCLAIM key group consumer min-idle start [COUNT n] [JUSTID]`.
async fn cmd_xautoclaim<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(group), Some(consumer), Some(raw_idle), Some(raw_start)) = (
    arg_li.first(),
    arg_li.get(1),
    arg_li.get(2),
    arg_li.get(3),
    arg_li.get(4),
  ) else {
    return arity_err(sink, b"XAUTOCLAIM");
  };
  let Some(min_idle_ms) = parse_u64(raw_idle) else {
    sink.error_body(b"ERR Invalid min-idle-time argument for XAUTOCLAIM")?;
    return Ok(true);
  };
  let Ok(start) = StreamId::parse(raw_start) else {
    sink.error_body(b"ERR Invalid stream ID specified as stream command argument")?;
    return Ok(true);
  };
  let mut cfg = XAutoClaimCfg {
    count: 100,
    min_idle_ms,
    justid: false,
  };
  let mut idx = 5_usize;
  while let Some(token) = arg_li.get(idx) {
    if token.eq_ignore_ascii_case(b"COUNT") {
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_u64(raw)) else {
        return syntax_err(sink);
      };
      cfg.count = usize::try_from(raw).unwrap_or(usize::MAX);
      idx += 2;
    } else if token.eq_ignore_ascii_case(b"JUSTID") {
      cfg.justid = true;
      idx += 1;
    } else {
      return syntax_err(sink);
    }
  }
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  match queue.xautoclaim(key, group, consumer, start, &cfg).await {
    Ok(outcome) => {
      sink.array_len(3)?;
      sink.bulk(Some(outcome.next_start.to_string().as_bytes()))?;
      put_claimed_li(sink, outcome.entry_li, cfg.justid)?;
      sink.array_len(outcome.deleted_id_li.len())?;
      for id in outcome.deleted_id_li {
        sink.bulk(Some(id.to_string().as_bytes()))?;
      }
      sink.end()?;
      sink.end()?;
      Ok(true)
    }
    Err(err) => queue_err(sink, err),
  }
}

/// Serves `XINFO STREAM|GROUPS|CONSUMERS`.
async fn cmd_xinfo<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(sub), Some(key)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"XINFO");
  };
  let queue = match ctx.open_queue() {
    Ok(queue) => queue,
    Err(err) => return queue_err(sink, err),
  };
  if sub.eq_ignore_ascii_case(b"STREAM") {
    if arg_li.len() != 2 {
      return arity_err(sink, b"XINFO");
    }
    return match queue.xinfo_stream(key).await {
      Ok(info) => {
        put_map_header(sink, 7)?;
        put_field_int(sink, b"length", i64::try_from(info.len).unwrap_or(i64::MAX))?;
        put_field_bulk(
          sink,
          b"last-generated-id",
          info.last_id.to_string().as_bytes(),
        )?;
        put_field_bulk(
          sink,
          b"max-deleted-entry-id",
          info.max_deleted_id.to_string().as_bytes(),
        )?;
        put_field_int(
          sink,
          b"entries-added",
          i64::try_from(info.entries_added).unwrap_or(i64::MAX),
        )?;
        put_field_int(
          sink,
          b"groups",
          i64::try_from(info.group_cnt).unwrap_or(i64::MAX),
        )?;
        sink.bulk(Some(b"first-entry"))?;
        put_optional_entry(sink, info.first)?;
        sink.bulk(Some(b"last-entry"))?;
        put_optional_entry(sink, info.last)?;
        sink.end()?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if sub.eq_ignore_ascii_case(b"GROUPS") {
    if arg_li.len() != 2 {
      return arity_err(sink, b"XINFO");
    }
    return match queue.xinfo_groups(key).await {
      Ok(group_li) => {
        sink.array_len(group_li.len())?;
        for group in group_li {
          put_group(sink, group)?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if sub.eq_ignore_ascii_case(b"CONSUMERS") {
    if arg_li.len() != 3 {
      return arity_err(sink, b"XINFO");
    }
    let Some(group) = arg_li.get(2) else {
      return arity_err(sink, b"XINFO");
    };
    return match queue.xinfo_consumers(key, group).await {
      Ok(consumer_li) => {
        sink.array_len(consumer_li.len())?;
        for consumer in consumer_li {
          put_consumer(sink, consumer)?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  sink.error_body(b"ERR unknown subcommand or wrong number of arguments for XINFO")?;
  Ok(true)
}

/// Opens one key/value block as a RESP3 map or a flat RESP2 array.
fn put_map_header(sink: &mut ReplySink<'_>, pair_cnt: usize) -> Result<()> {
  if sink.version() == RespVersion::Resp3 {
    sink.map_len(pair_cnt)
  } else {
    sink.array_len(pair_cnt.saturating_mul(2))
  }
}

/// Writes one `XINFO STREAM` field and integer value.
fn put_field_int(sink: &mut ReplySink<'_>, name: &[u8], value: i64) -> Result<()> {
  sink.bulk(Some(name))?;
  sink.integer(value)
}

/// Writes one `XINFO STREAM` field and bulk value.
fn put_field_bulk(sink: &mut ReplySink<'_>, name: &[u8], value: &[u8]) -> Result<()> {
  sink.bulk(Some(name))?;
  sink.bulk(Some(value))
}

/// Writes one optional stream entry.
fn put_optional_entry(sink: &mut ReplySink<'_>, entry: Option<StreamEntry>) -> Result<()> {
  match entry {
    Some(entry) => put_entry(sink, &entry),
    None => sink.null(),
  }
}

/// Writes one `XINFO GROUPS` row.
fn put_group(sink: &mut ReplySink<'_>, group: GroupInfo) -> Result<()> {
  put_map_header(sink, 6)?;
  put_field_bulk(sink, b"name", &group.name)?;
  put_field_int(
    sink,
    b"consumers",
    i64::try_from(group.consumer_cnt).unwrap_or(i64::MAX),
  )?;
  put_field_int(
    sink,
    b"pending",
    i64::try_from(group.pending).unwrap_or(i64::MAX),
  )?;
  put_field_bulk(
    sink,
    b"last-delivered-id",
    group.last_delivered_id.to_string().as_bytes(),
  )?;
  put_field_int(sink, b"entries-read", group.entries_read)?;
  put_field_int(sink, b"lag", i64::try_from(group.lag).unwrap_or(i64::MAX))?;
  sink.end()
}

/// Writes one `XINFO CONSUMERS` row.
fn put_consumer(sink: &mut ReplySink<'_>, consumer: ConsumerInfo) -> Result<()> {
  put_map_header(sink, 4)?;
  put_field_bulk(sink, b"name", &consumer.name)?;
  put_field_int(
    sink,
    b"pending",
    i64::try_from(consumer.pending).unwrap_or(i64::MAX),
  )?;
  put_field_int(
    sink,
    b"idle",
    i64::try_from(consumer.idle_ms).unwrap_or(i64::MAX),
  )?;
  put_field_int(
    sink,
    b"inactive",
    i64::try_from(consumer.inactive_ms).unwrap_or(i64::MAX),
  )?;
  sink.end()
}

/// Writes one claimed entry list, respecting `JUSTID`.
fn put_claimed_li(
  sink: &mut ReplySink<'_>,
  entry_li: Vec<ClaimedEntry>,
  justid: bool,
) -> Result<bool> {
  sink.array_len(entry_li.len())?;
  for claimed in entry_li {
    if justid {
      sink.bulk(Some(claimed.id.to_string().as_bytes()))?;
      continue;
    }
    match claimed.entry {
      Some(entry) => put_entry(sink, &entry)?,
      None => {
        sink.array_len(2)?;
        sink.bulk(Some(claimed.id.to_string().as_bytes()))?;
        sink.null()?;
        sink.end()?;
      }
    }
  }
  sink.end()?;
  Ok(true)
}

/// Writes one optional stream identifier.
fn put_optional_id(sink: &mut ReplySink<'_>, id: Option<StreamId>) -> Result<()> {
  match id {
    Some(id) => sink.bulk(Some(id.to_string().as_bytes())),
    None => sink.null(),
  }
}
