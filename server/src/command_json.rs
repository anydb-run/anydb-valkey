//! `JSON.*` command dispatch and index maintenance over one document engine.
//!
//! Every command writes through [`ReplySink`] directly, so the connection path
//! never builds an intermediate reply tree. Mutations also refresh the search
//! documents of the touched key, so a `FT.SEARCH` sees the new payload as soon
//! as the command replies.

use core::str::from_utf8;

use anydb_base::Error as BaseError;
use anydb_kv::KvClient;
use anydb_valkey_json::{Error as JsonError, GetCfg, JsonResp, MSetItem, SetCfg};

use crate::{
  backend::JsonHandle,
  command_json_array::exec_json_array_cmd,
  command_store::{arity_err, parse_i64, store_err, syntax_err},
  error::{Error, Result},
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Default JSONPath selecting the complete document.
pub(crate) const ROOT_PATH: &str = "$";

/// Executes one `JSON.*` command or returns `false` when `name` is not one.
pub(crate) async fn exec_json_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"JSON.SET") {
    return cmd_set(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.GET") {
    return cmd_get(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.MGET") {
    return cmd_mget(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.MSET") {
    return cmd_mset(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.MERGE") {
    return cmd_merge(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.DEL") || name.eq_ignore_ascii_case(b"JSON.FORGET") {
    return cmd_del(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.TYPE") {
    return cmd_type(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.STRLEN") {
    return cmd_str_len(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.STRAPPEND") {
    return cmd_str_append(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.NUMINCRBY") {
    return cmd_num(ctx, arg_li, sink, false).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.NUMMULTBY") {
    return cmd_num(ctx, arg_li, sink, true).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.TOGGLE") {
    return cmd_toggle(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.CLEAR") {
    return cmd_clear(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.OBJKEYS") {
    return cmd_obj_keys(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.OBJLEN") {
    return cmd_obj_len(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.RESP") {
    return cmd_resp(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.DEBUG") {
    return cmd_debug(ctx, arg_li, sink).await;
  }
  exec_json_array_cmd(ctx, name, arg_li, sink).await
}

/// Opens the JSON engine of the command, writing any store error.
pub(crate) fn open<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  sink: &mut ReplySink<'_>,
) -> Result<Option<JsonHandle<B>>> {
  match ctx.open_json() {
    Ok(engine) => Ok(Some(engine)),
    Err(err) => {
      store_err(sink, err)?;
      Ok(None)
    }
  }
}

/// Serves `JSON.SET key path value [NX|XX]`.
async fn cmd_set<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(path_raw), Some(value)) = (arg_li.first(), arg_li.get(1), arg_li.get(2))
  else {
    return arity_err(sink, b"JSON.SET");
  };
  let Some(path) = text(path_raw) else {
    return syntax_err(sink);
  };
  let mut cfg = SetCfg::default();
  for flag in arg_li.get(3..).unwrap_or(&[]) {
    if flag.eq_ignore_ascii_case(b"NX") {
      cfg.nx = true;
    } else if flag.eq_ignore_ascii_case(b"XX") {
      cfg.xx = true;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  let res = match engine.set(key, path, value, cfg).await {
    Ok(ok) => ok,
    Err(err) => return json_err(sink, err),
  };
  if res {
    sink.status(b"OK")?;
  } else {
    sink.null()?;
  }
  Ok(true)
}

/// Serves `JSON.GET key [path ...] [INDENT s] [NEWLINE s] [SPACE s] [NOESCAPE]`.
async fn cmd_get<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.GET");
  };
  let Some((path_li, cfg)) = parse_get(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.get(key, &path_li, &cfg).await {
    Ok(Some(text)) => {
      sink.bulk(Some(text.as_bytes()))?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Parses the `JSON.GET` path list and formatting options.
fn parse_get(rest: &[Vec<u8>]) -> Option<(Vec<&str>, GetCfg)> {
  let mut cfg = GetCfg::default();
  let mut path_li = Vec::new();
  let mut idx = 0_usize;
  while let Some(arg) = rest.get(idx) {
    if arg.eq_ignore_ascii_case(b"INDENT") {
      cfg.indent = Some(text(rest.get(idx + 1)?)?.to_owned());
      idx += 2;
    } else if arg.eq_ignore_ascii_case(b"NEWLINE") {
      cfg.newline = Some(text(rest.get(idx + 1)?)?.to_owned());
      idx += 2;
    } else if arg.eq_ignore_ascii_case(b"SPACE") {
      cfg.space = Some(text(rest.get(idx + 1)?)?.to_owned());
      idx += 2;
    } else if arg.eq_ignore_ascii_case(b"NOESCAPE") {
      cfg.noescape = true;
      idx += 1;
    } else {
      path_li.push(text(arg)?);
      idx += 1;
    }
  }
  Some((path_li, cfg))
}

/// Serves `JSON.MGET key... path`.
async fn cmd_mget<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.len() < 2 {
    return arity_err(sink, b"JSON.MGET");
  }
  let (path_raw, key_li) = match arg_li.split_last() {
    Some(pair) => pair,
    None => return arity_err(sink, b"JSON.MGET"),
  };
  let Some(path) = text(path_raw) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.mget(key_li, path).await {
    Ok(val_li) => {
      sink.array_len(val_li.len())?;
      for val in val_li {
        sink.bulk(val.as_deref().map(str::as_bytes))?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.MSET key path value [key path value ...]`.
async fn cmd_mset<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if arg_li.is_empty() || !arg_li.len().is_multiple_of(3) {
    return arity_err(sink, b"JSON.MSET");
  }
  let mut item_li = Vec::with_capacity(arg_li.len() / 3);
  for [key, path, value] in arg_li.as_chunks::<3>().0 {
    let Some(path) = text(path) else {
      return syntax_err(sink);
    };
    item_li.push(MSetItem {
      key: key.clone(),
      path: path.to_owned(),
      value: value.clone(),
    });
  }
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  if let Err(err) = engine.mset(&item_li).await {
    return json_err(sink, err);
  }
  sink.status(b"OK")?;
  Ok(true)
}

/// Serves `JSON.MERGE key path value`.
async fn cmd_merge<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, path_raw, patch] = arg_li else {
    return arity_err(sink, b"JSON.MERGE");
  };
  let Some(path) = text(path_raw) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  if let Err(err) = engine.merge(key, path, patch).await {
    return json_err(sink, err);
  }
  sink.status(b"OK")?;
  Ok(true)
}

/// Serves `JSON.DEL key [path]` and `JSON.FORGET key [path]`.
async fn cmd_del<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.DEL");
  };
  let path_li = match arg_li.get(1..).unwrap_or(&[]) {
    [] => Vec::new(),
    [path_raw] => match text(path_raw) {
      Some(path) => vec![path],
      None => return syntax_err(sink),
    },
    _ => return arity_err(sink, b"JSON.DEL"),
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  let removed = match engine.del(key, &path_li).await {
    Ok(cnt) => cnt,
    Err(err) => return json_err(sink, err),
  };
  sink.integer(i64::try_from(removed).unwrap_or(i64::MAX))?;
  Ok(true)
}

/// Serves `JSON.TYPE key [path ...]`.
async fn cmd_type<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.TYPE");
  };
  if arg_li.len() > 2 {
    return arity_err(sink, b"JSON.TYPE");
  }
  let Some(path_li) = str_li(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.type_li(key, &path_li).await {
    Ok(val_li) => {
      sink.array_len(val_li.len())?;
      for val in val_li {
        sink.bulk(val.as_deref().map(str::as_bytes))?;
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.STRLEN key [path ...]`.
async fn cmd_str_len<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.STRLEN");
  };
  let Some(path_li) = str_li(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.str_len(key, &path_li).await {
    Ok(val_li) => int_li(sink, &val_li),
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.STRAPPEND key [path] value`.
async fn cmd_str_append<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.STRAPPEND");
  };
  let (path, suffix) = match arg_li.get(1..).unwrap_or(&[]) {
    [suffix] => match text(suffix) {
      Some(suffix) => (ROOT_PATH, suffix),
      None => return syntax_err(sink),
    },
    [path_raw, suffix] => match (text(path_raw), text(suffix)) {
      (Some(path), Some(suffix)) => (path, suffix),
      _ => return syntax_err(sink),
    },
    _ => return arity_err(sink, b"JSON.STRAPPEND"),
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.str_append(key, path, suffix).await {
    Ok(Some(len)) => {
      sink.integer(i64::try_from(len).unwrap_or(i64::MAX))?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.NUMINCRBY` and `JSON.NUMMULTBY`.
async fn cmd_num<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
  multiply: bool,
) -> Result<bool> {
  if arg_li.len() != 3 {
    return arity_err(
      sink,
      if multiply {
        b"JSON.NUMMULTBY"
      } else {
        b"JSON.NUMINCRBY"
      },
    );
  }
  let (Some(key), Some(path_raw), Some(operand)) = (arg_li.first(), arg_li.get(1), arg_li.get(2))
  else {
    return arity_err(
      sink,
      if multiply {
        b"JSON.NUMMULTBY"
      } else {
        b"JSON.NUMINCRBY"
      },
    );
  };
  let (Some(path), Some(operand)) = (text(path_raw), text(operand)) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  let res = if multiply {
    engine.num_multby(key, path, operand).await
  } else {
    engine.num_incrby(key, path, operand).await
  };
  match res {
    Ok(text) => {
      sink.bulk(Some(text.as_bytes()))?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.TOGGLE key [path]`.
async fn cmd_toggle<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.TOGGLE");
  };
  let path = match arg_li.get(1) {
    Some(raw) => match text(raw) {
      Some(path) => path,
      None => return syntax_err(sink),
    },
    None => ROOT_PATH,
  };
  if arg_li.len() > 2 {
    return arity_err(sink, b"JSON.TOGGLE");
  }
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.toggle(key, path).await {
    Ok(Some(value)) => {
      sink.integer(i64::from(value))?;
      Ok(true)
    }
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.CLEAR key [path]`.
async fn cmd_clear<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.CLEAR");
  };
  let path = match arg_li.get(1) {
    Some(raw) => match text(raw) {
      Some(path) => path,
      None => return syntax_err(sink),
    },
    None => ROOT_PATH,
  };
  if arg_li.len() > 2 {
    return arity_err(sink, b"JSON.CLEAR");
  }
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  let cnt = match engine.clear(key, path).await {
    Ok(cnt) => cnt,
    Err(err) => return json_err(sink, err),
  };
  sink.integer(i64::try_from(cnt).unwrap_or(i64::MAX))?;
  Ok(true)
}

/// Serves `JSON.OBJKEYS key [path ...]`.
async fn cmd_obj_keys<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.OBJKEYS");
  };
  let Some(path_li) = str_li(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.obj_keys(key, &path_li).await {
    Ok(val_li) => {
      sink.array_len(val_li.len())?;
      for val in val_li {
        match val {
          Some(key_li) => sink.bulk_li(key_li.into_iter().map(String::into_bytes).collect())?,
          None => sink.null()?,
        }
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.OBJLEN key [path ...]`.
async fn cmd_obj_len<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.OBJLEN");
  };
  let Some(path_li) = str_li(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.obj_len(key, &path_li).await {
    Ok(val_li) => int_li(sink, &val_li),
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.RESP key [path ...]`.
async fn cmd_resp<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.RESP");
  };
  if arg_li.len() > 2 {
    return arity_err(sink, b"JSON.RESP");
  }
  let Some(path_li) = str_li(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.resp_li(key, &path_li).await {
    Ok(val_li) => {
      sink.array_len(val_li.len())?;
      for val in val_li {
        match val {
          Some(resp) => put_resp(sink, &resp)?,
          None => sink.null()?,
        }
      }
      sink.end()?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Encodes one structured `JSON.RESP` value.
fn put_resp(sink: &mut ReplySink<'_>, resp: &JsonResp) -> Result<()> {
  match resp {
    JsonResp::Null => sink.null()?,
    JsonResp::Bool(value) => sink.status(if *value { b"true" } else { b"false" })?,
    JsonResp::Number(text) => match text.parse::<i64>() {
      Ok(value) => sink.integer(value)?,
      Err(_) => sink.bulk(Some(text.as_bytes()))?,
    },
    JsonResp::Text(text) => sink.bulk(Some(text.as_bytes()))?,
    // Arrays and objects lead with the `[` or `{` marker, then their items.
    JsonResp::Array(item_li) => {
      sink.array_len(item_li.len().saturating_add(1))?;
      sink.bulk(Some(b"["))?;
      for item in item_li {
        put_resp(sink, item)?;
      }
      sink.end()?;
    }
    JsonResp::Object(pair_li) => {
      sink.array_len(pair_li.len().saturating_mul(2).saturating_add(1))?;
      sink.bulk(Some(b"{"))?;
      for (key, value) in pair_li {
        sink.bulk(Some(key.as_bytes()))?;
        put_resp(sink, value)?;
      }
      sink.end()?;
    }
  }
  Ok(())
}

/// Serves `JSON.DEBUG MEMORY|FIELDS|DEPTH key [path]`.
async fn cmd_debug<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(sub), Some(key)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"JSON.DEBUG");
  };
  let path = match arg_li.get(2) {
    Some(raw) => match text(raw) {
      Some(path) => path,
      None => return syntax_err(sink),
    },
    None => ROOT_PATH,
  };
  if arg_li.len() > 3 {
    return arity_err(sink, b"JSON.DEBUG");
  }
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  let res = if sub.eq_ignore_ascii_case(b"MEMORY") {
    engine.debug_memory(key, path).await
  } else if sub.eq_ignore_ascii_case(b"FIELDS") {
    engine.debug_fields(key, path).await
  } else if sub.eq_ignore_ascii_case(b"DEPTH") {
    engine.debug_depth(key, path).await
  } else {
    return syntax_err(sink);
  };
  match res {
    Ok(Some(value)) => sink
      .integer(i64::try_from(value).unwrap_or(i64::MAX))
      .map(|()| true),
    Ok(None) => {
      sink.null()?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Writes a list of optional counters as one array reply.
pub(crate) fn int_li(sink: &mut ReplySink<'_>, val_li: &[Option<usize>]) -> Result<bool> {
  sink.array_len(val_li.len())?;
  for val in val_li {
    match val {
      Some(value) => sink.integer(i64::try_from(*value).unwrap_or(i64::MAX))?,
      None => sink.null()?,
    }
  }
  sink.end()?;
  Ok(true)
}

/// Parses one optional signed integer argument.
pub(crate) fn parse_opt_i64(raw: Option<&Vec<u8>>) -> Option<Option<i64>> {
  match raw {
    None => Some(None),
    Some(raw) => parse_i64(raw).map(Some),
  }
}

/// Parses one optional UTF-8 argument.
pub(crate) fn text(raw: &[u8]) -> Option<&str> {
  from_utf8(raw).ok()
}

/// Parses one argument tail into UTF-8 strings.
pub(crate) fn str_li(arg_li: &[Vec<u8>]) -> Option<Vec<&str>> {
  arg_li.iter().map(|raw| text(raw)).collect()
}

/// Writes one JSON engine error as a RESP error reply.
pub(crate) fn json_err(sink: &mut ReplySink<'_>, err: JsonError) -> Result<bool> {
  match err {
    JsonError::Base(BaseError::CpuLimit) => Err(Error::Base(BaseError::CpuLimit)),
    JsonError::Store(err) => store_err(sink, err),
    other => {
      let body = format!("ERR {other}").into_bytes();
      sink.error_body(&body)?;
      Ok(true)
    }
  }
}
