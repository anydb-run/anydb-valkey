//! `JSON.ARR*` command dispatch over the shared document engine.
//!
//! These commands are split from [`super::command_json`] to keep every file
//! within the source bound. They mutate the same document and refresh the same
//! search documents as the scalar commands.

use anydb_kv::KvClient;

use crate::{
  command_json::{ROOT_PATH, int_li, json_err, open, parse_opt_i64, str_li, text},
  command_store::{arity_err, parse_i64, syntax_err},
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes one `JSON.ARR*` command or returns `false` when `name` is not one.
pub(crate) async fn exec_json_array_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"JSON.ARRAPPEND") {
    return cmd_arr_append(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.ARRINDEX") {
    return cmd_arr_index(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.ARRINSERT") {
    return cmd_arr_insert(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.ARRLEN") {
    return cmd_arr_len(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.ARRPOP") {
    return cmd_arr_pop(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"JSON.ARRTRIM") {
    return cmd_arr_trim(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Serves `JSON.ARRAPPEND key path value...`.
async fn cmd_arr_append<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(path_raw), Some(value_li)) =
    (arg_li.first(), arg_li.get(1), arg_li.get(2..))
  else {
    return arity_err(sink, b"JSON.ARRAPPEND");
  };
  if value_li.is_empty() {
    return arity_err(sink, b"JSON.ARRAPPEND");
  }
  let Some(path) = text(path_raw) else {
    return syntax_err(sink);
  };
  let Some(value_li) = str_li(value_li) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.arr_append(key, path, &value_li).await {
    Ok(len) => {
      sink.integer(i64::try_from(len).unwrap_or(i64::MAX))?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.ARRINDEX key path value [start [stop]]`.
async fn cmd_arr_index<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(path_raw), Some(value)) = (arg_li.first(), arg_li.get(1), arg_li.get(2))
  else {
    return arity_err(sink, b"JSON.ARRINDEX");
  };
  let (Some(path), Some(value)) = (text(path_raw), text(value)) else {
    return syntax_err(sink);
  };
  let Some(start) = parse_opt_i64(arg_li.get(3)) else {
    return syntax_err(sink);
  };
  let Some(stop) = parse_opt_i64(arg_li.get(4)) else {
    return syntax_err(sink);
  };
  if arg_li.len() > 5 {
    return arity_err(sink, b"JSON.ARRINDEX");
  }
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.arr_index(key, path, value, start, stop).await {
    Ok(index) => sink.integer(index).map(|()| true),
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.ARRINSERT key path index value...`.
async fn cmd_arr_insert<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(path_raw), Some(raw_index)) = (arg_li.first(), arg_li.get(1), arg_li.get(2))
  else {
    return arity_err(sink, b"JSON.ARRINSERT");
  };
  let (Some(path), Some(index)) = (text(path_raw), parse_i64(raw_index)) else {
    return syntax_err(sink);
  };
  let Some(value_li) = arg_li.get(3..) else {
    return arity_err(sink, b"JSON.ARRINSERT");
  };
  if value_li.is_empty() {
    return arity_err(sink, b"JSON.ARRINSERT");
  }
  let Some(value_li) = str_li(value_li) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.arr_insert(key, path, index, &value_li).await {
    Ok(len) => {
      sink.integer(i64::try_from(len).unwrap_or(i64::MAX))?;
      Ok(true)
    }
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.ARRLEN key [path ...]`.
async fn cmd_arr_len<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.ARRLEN");
  };
  let Some(path_li) = str_li(arg_li.get(1..).unwrap_or(&[])) else {
    return syntax_err(sink);
  };
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.arr_len(key, &path_li).await {
    Ok(val_li) => int_li(sink, &val_li),
    Err(err) => json_err(sink, err),
  }
}

/// Serves `JSON.ARRPOP key [path [index]]`.
async fn cmd_arr_pop<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(key) = arg_li.first() else {
    return arity_err(sink, b"JSON.ARRPOP");
  };
  let path = match arg_li.get(1) {
    Some(raw) => match text(raw) {
      Some(path) => path,
      None => return syntax_err(sink),
    },
    None => ROOT_PATH,
  };
  let Some(index) = parse_opt_i64(arg_li.get(2)) else {
    return syntax_err(sink);
  };
  if arg_li.len() > 3 {
    return arity_err(sink, b"JSON.ARRPOP");
  }
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  match engine.arr_pop(key, path, index).await {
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

/// Serves `JSON.ARRTRIM key path start stop`.
async fn cmd_arr_trim<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(path_raw), Some(raw_start), Some(raw_stop)) =
    (arg_li.first(), arg_li.get(1), arg_li.get(2), arg_li.get(3))
  else {
    return arity_err(sink, b"JSON.ARRTRIM");
  };
  let (Some(path), Some(start), Some(stop)) =
    (text(path_raw), parse_i64(raw_start), parse_i64(raw_stop))
  else {
    return syntax_err(sink);
  };
  if arg_li.len() > 4 {
    return arity_err(sink, b"JSON.ARRTRIM");
  }
  let Some(engine) = open(ctx, sink)? else {
    return Ok(true);
  };
  let len = match engine.arr_trim(key, path, start, stop).await {
    Ok(len) => len,
    Err(err) => return json_err(sink, err),
  };
  sink.integer(i64::try_from(len).unwrap_or(i64::MAX))?;
  Ok(true)
}
