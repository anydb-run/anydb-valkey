//! `FT.*` command dispatch.
//!
//! Every command reaches one persisted [`SearchEngine`] scope; the wire layer
//! only encodes the reply through [`ReplySink`]. The data commands reconcile
//! the indexes inside their own transaction through
//! [`crate::search_hook::SearchHook`], so a `FT.SEARCH` observes the payload of
//! the write that produced it.

use core::str::from_utf8;

use anydb_base::Error as BaseError;
use anydb_kv::KvClient;
use anydb_valkey_search::{CursorReply, Error as SearchError, SearchOption};
use anydb_valkey_store::Error as StoreError;

use crate::{
  acl::{PERM_READ, PERM_WRITE},
  backend::SearchHandle,
  command_store::{arity_err, syntax_err},
  error::{Error, Result},
  reply::ReplySink,
  store_ctx::StoreCtx,
};

#[path = "command_search_parse.rs"]
mod parse;
#[path = "command_search_reply.rs"]
mod reply_encode;

use self::{
  parse::{parse_aggregate_option, parse_search_option},
  reply_encode::{put_aggregate, put_cursor_search, put_info, put_search},
};

/// Reply of a key-prefix denial raised after the command ACL passed.
const NOPERM_KEY: &[u8] =
  b"NOPERM this user has no permissions to access one of the keys used as arguments";

/// Verifies that every data key prefix of `index_name` is reachable with
/// `required` permission bits.
///
/// Returns `true` when the read may run. A missing index writes its search
/// error and a denied prefix writes `-NOPERM`; both return `false` so the
/// caller stops before scanning any document.
async fn check_index_key_perm<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  engine: &SearchHandle<B>,
  index_name: &str,
  required: u8,
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let index = match engine.index(index_name).await {
    Ok(index) => index,
    Err(err) => {
      search_err(sink, err)?;
      return Ok(false);
    }
  };
  let schema = index.schema();
  let allow = if schema.prefix_li.is_empty() {
    ctx.policy.allows_key_prefix(b"", required)
  } else {
    schema
      .prefix_li
      .iter()
      .all(|prefix| ctx.policy.allows_key_prefix(prefix, required))
  };
  if !allow {
    sink.error_body(NOPERM_KEY)?;
  }
  Ok(allow)
}

/// Executes one `FT.*` command or returns `false` when `name` is not one.
pub(crate) async fn exec_search_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"FT.CREATE") {
    let Some(arg_li) = str_li(arg_li) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    return match engine.ft_create(&arg_li).await {
      Ok(()) => ok(sink),
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT.SEARCH") {
    return cmd_search(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.AGGREGATE") {
    return cmd_aggregate(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.INFO") {
    let [name_raw] = arg_li else {
      return arity_err(sink, b"FT.INFO");
    };
    let Some(name) = text(name_raw) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    return match engine.ft_info(name).await {
      Ok(info) => put_info(sink, name, &info),
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT._LIST") {
    if !arg_li.is_empty() {
      return arity_err(sink, b"FT._LIST");
    }
    let engine = ctx.open_search();
    return match engine.ft_list().await {
      Ok(name_li) => {
        sink.array_len(name_li.len())?;
        for name in name_li {
          sink.bulk(Some(name.as_bytes()))?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT.DROPINDEX") {
    let Some(arg_li) = str_li(arg_li) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    if let Some(index_name) = arg_li.first()
      && arg_li
        .get(1)
        .is_some_and(|flag| flag.eq_ignore_ascii_case("DD"))
      && !Box::pin(check_index_key_perm(
        ctx, &engine, index_name, PERM_WRITE, sink,
      ))
      .await?
    {
      return Ok(true);
    }
    return match engine.ft_dropindex(&arg_li).await {
      Ok(()) => ok(sink),
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT.ALTER") {
    let Some(arg_li) = str_li(arg_li) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    return match engine.ft_alter(&arg_li).await {
      Ok(()) => ok(sink),
      Err(err) => search_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"FT.ALIASADD")
    || name.eq_ignore_ascii_case(b"FT.ALIASUPDATE")
    || name.eq_ignore_ascii_case(b"FT.ALIASDEL")
  {
    return cmd_alias(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.CURSOR") {
    return cmd_cursor(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.EXPLAIN") || name.eq_ignore_ascii_case(b"FT.EXPLAINCLI") {
    return cmd_explain(ctx, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"FT.TAGVALS") {
    let [index_raw, field_raw] = arg_li else {
      return arity_err(sink, b"FT.TAGVALS");
    };
    let (Some(index), Some(field)) = (text(index_raw), text(field_raw)) else {
      return syntax_err(sink);
    };
    let engine = ctx.open_search();
    if !Box::pin(check_index_key_perm(ctx, &engine, index, PERM_READ, sink)).await? {
      return Ok(true);
    }
    return match engine.ft_tagval(index, field).await {
      Ok(tag_li) => {
        sink.array_len(tag_li.len())?;
        for tag in tag_li {
          sink.bulk(Some(tag.as_bytes()))?;
        }
        sink.end()?;
        Ok(true)
      }
      Err(err) => search_err(sink, err),
    };
  }
  Ok(false)
}

/// Serves `FT.SEARCH index query [options]`.
async fn cmd_search<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(index_raw), Some(query_raw)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"FT.SEARCH");
  };
  let (Some(index), Some(query)) = (text(index_raw), text(query_raw)) else {
    return syntax_err(sink);
  };
  let opt_raw = arg_li.get(2..).unwrap_or(&[]);
  let Some((opt_li, param_bag)) = parse_search_option(opt_raw) else {
    return syntax_err(sink);
  };
  let opt = match SearchOption::parse(&opt_li) {
    Ok(opt) => opt,
    Err(err) => return search_err(sink, err),
  };
  let engine = ctx.open_search();
  if !Box::pin(check_index_key_perm(ctx, &engine, index, PERM_READ, sink)).await? {
    return Ok(true);
  }
  match engine.ft_search(index, query, &opt_li, &param_bag).await {
    Ok(reply) => put_search(sink, &reply, &opt),
    Err(err) => search_err(sink, err),
  }
}

/// Serves `FT.AGGREGATE index query [pipeline/options]`.
async fn cmd_aggregate<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(index_raw), Some(query_raw)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"FT.AGGREGATE");
  };
  let (Some(index), Some(query)) = (text(index_raw), text(query_raw)) else {
    return syntax_err(sink);
  };
  let opt_raw = arg_li.get(2..).unwrap_or(&[]);
  let Some((opt_li, param_bag)) = parse_aggregate_option(opt_raw) else {
    return syntax_err(sink);
  };
  let engine = ctx.open_search();
  if !Box::pin(check_index_key_perm(ctx, &engine, index, PERM_READ, sink)).await? {
    return Ok(true);
  }
  match engine.ft_aggregate(index, query, &opt_li, &param_bag).await {
    Ok(reply) => put_aggregate(sink, &reply),
    Err(err) => search_err(sink, err),
  }
}

/// Serves the three `FT.ALIAS*` commands.
async fn cmd_alias<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(arg_li) = str_li(arg_li) else {
    return syntax_err(sink);
  };
  let engine = ctx.open_search();
  let res = if name.eq_ignore_ascii_case(b"FT.ALIASADD") {
    engine.ft_aliasadd_arg(&arg_li).await
  } else if name.eq_ignore_ascii_case(b"FT.ALIASUPDATE") {
    engine.ft_aliasupdate_arg(&arg_li).await
  } else {
    engine.ft_aliasdel_arg(&arg_li).await
  };
  match res {
    Ok(()) => ok(sink),
    Err(err) => search_err(sink, err),
  }
}

/// Serves `FT.CURSOR READ|DEL`.
async fn cmd_cursor<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(sub), Some(rest)) = (arg_li.first(), arg_li.get(1..)) else {
    return arity_err(sink, b"FT.CURSOR");
  };
  let Some(rest) = str_li(rest) else {
    return syntax_err(sink);
  };
  let engine = ctx.open_search();
  if sub.eq_ignore_ascii_case(b"READ") {
    if let Some(index_name) = rest.first()
      && !Box::pin(check_index_key_perm(
        ctx, &engine, index_name, PERM_READ, sink,
      ))
      .await?
    {
      return Ok(true);
    }
    return match engine.ft_cursor_read_arg(&rest).await {
      Ok(CursorReply::Search(reply)) => put_cursor_search(sink, &reply),
      Ok(CursorReply::Aggregate(reply)) => put_aggregate(sink, &reply),
      Err(err) => search_err(sink, err),
    };
  }
  if sub.eq_ignore_ascii_case(b"DEL") {
    return match engine.ft_cursor_del_arg(&rest).await {
      Ok(existed) => {
        sink.integer(i64::from(existed))?;
        Ok(true)
      }
      Err(err) => search_err(sink, err),
    };
  }
  syntax_err(sink)
}

/// Serves `FT.EXPLAIN` and `FT.EXPLAINCLI`.
async fn cmd_explain<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [index_raw, query_raw] = arg_li else {
    return arity_err(sink, name);
  };
  let (Some(index), Some(query)) = (text(index_raw), text(query_raw)) else {
    return syntax_err(sink);
  };
  let engine = ctx.open_search();
  match engine.ft_explain(index, query).await {
    Ok(text) => {
      if name.eq_ignore_ascii_case(b"FT.EXPLAINCLI") {
        let line_li: Vec<Vec<u8>> = text
          .split('\n')
          .map(|line| line.as_bytes().to_vec())
          .collect();
        sink.bulk_li(line_li)?;
      } else {
        sink.bulk(Some(text.as_bytes()))?;
      }
      Ok(true)
    }
    Err(err) => search_err(sink, err),
  }
}

/// Writes the shared `OK` status.
fn ok(sink: &mut ReplySink<'_>) -> Result<bool> {
  sink.status(b"OK")?;
  Ok(true)
}

/// Writes one search engine error as a RESP error reply.
///
/// A fence mismatch is not a client error: it means another core or node
/// rotated the database after this engine resolved its binding. Propagating it
/// as the store's `DbEpochMismatch` lets the command retry against the
/// refreshed map instead of reporting a spurious failure.
fn search_err(sink: &mut ReplySink<'_>, err: SearchError) -> Result<bool> {
  if matches!(
    err,
    SearchError::Base(BaseError::CpuLimit)
      | SearchError::Store(StoreError::Base(BaseError::CpuLimit))
  ) {
    return Err(Error::Base(BaseError::CpuLimit));
  }
  if matches!(
    err,
    SearchError::DbEpochMismatch | SearchError::Store(StoreError::DbEpochMismatch)
  ) {
    return Err(Error::Store(StoreError::DbEpochMismatch));
  }
  let body = format!("ERR {err}").into_bytes();
  sink.error_body(&body)?;
  Ok(true)
}

/// Parses one optional UTF-8 argument.
fn text(raw: &[u8]) -> Option<&str> {
  from_utf8(raw).ok()
}

/// Parses one argument list into UTF-8 strings.
fn str_li(arg_li: &[Vec<u8>]) -> Option<Vec<&str>> {
  arg_li.iter().map(|raw| text(raw)).collect()
}
