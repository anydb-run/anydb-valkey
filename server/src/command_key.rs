//! Valkey key-space and container command dispatch over [`anydb_valkey_store::ValkeyStore`].

use std::{str, time::Duration};

use anydb_base::DatabaseId;
use anydb_kv::KvClient;
use anydb_valkey_store::{
  Error as StoreError, ExpireCond, MoveCfg, ScanCfg, ScanCursor, ValkeyType,
};

use crate::{
  command_key_meta::{cmd_dump, cmd_memory, cmd_object, cmd_restore},
  command_store::{
    DB_INDEX_RANGE, arity_err, cursor_text, integer_reply, open, open_hook, parse_f64, parse_i64,
    parse_positive_count, queue_err, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Executes one key-space command or returns `false` when `name` is not one.
pub(crate) async fn exec_key_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if name.eq_ignore_ascii_case(b"DEL") || name.eq_ignore_ascii_case(b"UNLINK") {
    if arg_li.is_empty() {
      return arity_err(sink, name);
    }
    // The queue engine also reclaims the independent consumer-group versions
    // of a deleted stream, which a plain metadata delete would orphan.
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    return match queue.del_with_hook(arg_li, &hook).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"EXISTS") {
    if arg_li.is_empty() {
      return arity_err(sink, b"EXISTS");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.exists(arg_li).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"TOUCH") {
    if arg_li.is_empty() {
      return arity_err(sink, b"TOUCH");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.exists(arg_li).await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"TYPE") {
    let [key] = arg_li else {
      return arity_err(sink, b"TYPE");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.type_of(key).await {
      Ok(Some(tp)) => {
        sink.status(tp.type_name().as_bytes())?;
        Ok(true)
      }
      Ok(None) => {
        sink.status(b"none")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"TTL") || name.eq_ignore_ascii_case(b"PTTL") {
    let p = name.eq_ignore_ascii_case(b"PTTL");
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let res = if p {
      handle.pttl(key).await
    } else {
      handle.ttl(key).await
    };
    return match res {
      Ok(val) => sink.integer(val).map(|()| true),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"EXPIRETIME") || name.eq_ignore_ascii_case(b"PEXPIRETIME") {
    let p = name.eq_ignore_ascii_case(b"PEXPIRETIME");
    let [key] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let res = if p {
      handle.pexpire_time(key).await
    } else {
      handle.expire_time(key).await
    };
    return match res {
      Ok(val) => sink.integer(val).map(|()| true),
      Err(err) => store_err(sink, err),
    };
  }
  if let Some(kind) = ExpireKind::parse(name) {
    return cmd_expire(ctx, kind, name, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"PERSIST") {
    let [key] = arg_li else {
      return arity_err(sink, b"PERSIST");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.persist(key).await {
      Ok(ok) => integer_reply(sink, u64::from(ok)),
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"SCAN") {
    return cmd_scan(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"KEYS") {
    let [pattern] = arg_li else {
      return arity_err(sink, b"KEYS");
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.keys(pattern).await {
      Ok(key_li) => {
        sink.bulk_li(key_li)?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"RANDOMKEY") {
    if !arg_li.is_empty() {
      return arity_err(sink, b"RANDOMKEY");
    }
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    return match handle.random_key().await {
      Ok(Some(key)) => {
        sink.bulk(Some(&key))?;
        Ok(true)
      }
      Ok(None) => {
        sink.null()?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"RENAME") || name.eq_ignore_ascii_case(b"RENAMENX") {
    let [src, dst] = arg_li else {
      return arity_err(sink, name);
    };
    let Some(handle) = open(ctx, sink)? else {
      return Ok(true);
    };
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    if name.eq_ignore_ascii_case(b"RENAMENX") {
      return match handle.rename_nx_with_hook(src, dst, &hook).await {
        Ok(ok) => integer_reply(sink, u64::from(ok)),
        Err(err) => store_err(sink, err),
      };
    }
    return match handle.rename_with_hook(src, dst, &hook).await {
      Ok(()) => {
        sink.status(b"OK")?;
        Ok(true)
      }
      Err(err) => store_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"COPY") {
    return cmd_copy(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"MOVE") {
    return cmd_move(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"OBJECT") {
    return cmd_object(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"MEMORY") {
    return cmd_memory(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"BRPOPLPUSH") {
    let [src, dst, raw_timeout] = arg_li else {
      return arity_err(sink, b"BRPOPLPUSH");
    };
    let Some(timeout) = parse_block_timeout(raw_timeout) else {
      sink.error_body(b"ERR timeout is not a float or out of range")?;
      return Ok(true);
    };
    let res = ctx
      .block_queue_run(timeout, true, async |queue, left| {
        queue.blmove(src, dst, false, true, left).await
      })
      .await;
    return match res {
      Ok(item) => {
        sink.bulk(item.as_deref())?;
        Ok(true)
      }
      Err(err) => queue_err(sink, err),
    };
  }
  if name.eq_ignore_ascii_case(b"DUMP") {
    return cmd_dump(ctx, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"RESTORE") {
    return cmd_restore(ctx, arg_li, sink).await;
  }
  Ok(false)
}

/// Reply of a database access denial of a cross-database command.
const DENY_DB_BODY: &[u8] =
  b"NOPERM this user has no permissions to access one of the databases used as arguments";

/// Serves `MOVE key db [REPLACE]`.
async fn cmd_move<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_db)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"MOVE");
  };
  let replace = match arg_li.get(2..).unwrap_or(&[]) {
    [] => false,
    [flag] if flag.eq_ignore_ascii_case(b"REPLACE") => true,
    _ => return syntax_err(sink),
  };
  let Some(raw) = parse_i64(raw_db) else {
    sink.error_body(b"ERR DB index is out of range")?;
    return Ok(true);
  };
  let Ok(db_raw) = u64::try_from(raw) else {
    sink.error_body(b"ERR DB index is out of range")?;
    return Ok(true);
  };
  if !ctx.backend.db_in_range(db_raw) {
    sink.error_body(DB_INDEX_RANGE)?;
    return Ok(true);
  }
  let db_id = DatabaseId::new(db_raw);
  if !ctx.allows_db(ctx.db_id) || !ctx.allows_db(db_id) {
    sink.error_body(DENY_DB_BODY)?;
    return Ok(true);
  }
  // The destination hook and the destination physical range both need the
  // resolved map entry, so prime the cache before either is opened. The target
  // is registered so a rotation retry refreshes this second range as well.
  ctx.set_aux_db(db_id);
  if let Err(err) = ctx.backend.ensure_db(ctx.org_id, db_id, true).await {
    return store_err(sink, err);
  }
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let src_hook = match open_hook(ctx, sink)? {
    Some(hook) => hook,
    None => return Ok(true),
  };
  let dst_hook = match ctx.search_hook_db(db_id) {
    Ok(hook) => hook,
    Err(err) => return store_err(sink, err),
  };
  match handle
    .move_to_db_with_hook(
      key,
      db_id,
      key,
      MoveCfg {
        replace,
        src_hook: &src_hook,
        dst_hook: &dst_hook,
      },
    )
    .await
  {
    Ok(ok) => integer_reply(sink, u64::from(ok)),
    Err(err) => store_err(sink, err),
  }
}

/// Error body of a malformed integer TTL argument.
const ERR_INTEGER: &[u8] = b"ERR value is not an integer or out of range";
/// Error body of a conflicting `NX` option combination.
const ERR_EXPIRE_NX_COMPAT: &[u8] =
  b"ERR NX and XX, GT or LT options at the same time are not compatible";
/// Error body of conflicting `GT` and `LT` options.
const ERR_EXPIRE_GT_LT_COMPAT: &[u8] = b"ERR GT and LT options at the same time are not compatible";
/// Prefix of the unknown EXPIRE option error.
const ERR_UNSUPPORTED_OPTION: &[u8] = b"ERR Unsupported option ";
/// Lowest second-based TTL that can be scaled to milliseconds without overflow.
const SEC_TTL_MIN: i64 = i64::MIN / 1_000;
/// Highest second-based TTL that can be scaled to milliseconds without overflow.
const SEC_TTL_MAX: i64 = i64::MAX / 1_000;

/// The four EXPIRE-family commands sharing one option parser.
#[derive(Clone, Copy)]
enum ExpireKind {
  Expire,
  Pexpire,
  ExpireAt,
  PexpireAt,
}

impl ExpireKind {
  /// Resolves one command name case-insensitively.
  fn parse(name: &[u8]) -> Option<Self> {
    if name.eq_ignore_ascii_case(b"EXPIRE") {
      Some(Self::Expire)
    } else if name.eq_ignore_ascii_case(b"PEXPIRE") {
      Some(Self::Pexpire)
    } else if name.eq_ignore_ascii_case(b"EXPIREAT") {
      Some(Self::ExpireAt)
    } else if name.eq_ignore_ascii_case(b"PEXPIREAT") {
      Some(Self::PexpireAt)
    } else {
      None
    }
  }

  /// Whether the supplied TTL uses seconds.
  const fn is_seconds(self) -> bool {
    matches!(self, Self::Expire | Self::ExpireAt)
  }

  /// Valkey error body for a TTL that overflows its millisecond deadline.
  const fn invalid_time_body(self) -> &'static [u8] {
    match self {
      Self::Expire => b"ERR invalid expire time in 'expire' command",
      Self::Pexpire => b"ERR invalid expire time in 'pexpire' command",
      Self::ExpireAt => b"ERR invalid expire time in 'expireat' command",
      Self::PexpireAt => b"ERR invalid expire time in 'pexpireat' command",
    }
  }
}

/// Parses the optional `NX|XX|GT|LT` condition flags of one EXPIRE command.
///
/// Unknown options and conflicts are reported before the TTL argument is
/// validated, matching Valkey. Repeating the same flag stays valid.
fn parse_expire_cond(opt_li: &[Vec<u8>], sink: &mut ReplySink<'_>) -> Result<Option<ExpireCond>> {
  let (mut nx, mut xx, mut gt, mut lt) = (false, false, false, false);
  for opt in opt_li {
    if opt.eq_ignore_ascii_case(b"NX") {
      nx = true;
    } else if opt.eq_ignore_ascii_case(b"XX") {
      xx = true;
    } else if opt.eq_ignore_ascii_case(b"GT") {
      gt = true;
    } else if opt.eq_ignore_ascii_case(b"LT") {
      lt = true;
    } else {
      let mut body = Vec::with_capacity(ERR_UNSUPPORTED_OPTION.len() + opt.len());
      body.extend_from_slice(ERR_UNSUPPORTED_OPTION);
      body.extend(opt.iter().map(|&byte| match byte {
        b'\r' | b'\n' => b' ',
        _ => byte,
      }));
      sink.error_body(&body)?;
      return Ok(None);
    }
  }
  if nx && (xx || gt || lt) {
    sink.error_body(ERR_EXPIRE_NX_COMPAT)?;
    return Ok(None);
  }
  if gt && lt {
    sink.error_body(ERR_EXPIRE_GT_LT_COMPAT)?;
    return Ok(None);
  }
  // XX already rejects persistent keys, so XX+GT is equivalent to GT.
  let cond = if nx {
    ExpireCond::Nx
  } else if xx && lt {
    ExpireCond::XxLt
  } else if xx && gt {
    ExpireCond::Gt
  } else if xx {
    ExpireCond::Xx
  } else if gt {
    ExpireCond::Gt
  } else if lt {
    ExpireCond::Lt
  } else {
    ExpireCond::Always
  };
  Ok(Some(cond))
}

/// Serves `EXPIRE`, `PEXPIRE`, `EXPIREAT` and `PEXPIREAT`.
async fn cmd_expire<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  kind: ExpireKind,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(key), Some(raw_ttl)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, name);
  };
  let Some(cond) = parse_expire_cond(arg_li.get(2..).unwrap_or(&[]), sink)? else {
    return Ok(true);
  };
  let Some(ttl) = parse_i64(raw_ttl) else {
    sink.error_body(ERR_INTEGER)?;
    return Ok(true);
  };
  if kind.is_seconds() && !(SEC_TTL_MIN..=SEC_TTL_MAX).contains(&ttl) {
    sink.error_body(kind.invalid_time_body())?;
    return Ok(true);
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let res = match kind {
    ExpireKind::Expire => handle.expire_cond_with_hook(key, ttl, cond, &hook).await,
    ExpireKind::Pexpire => handle.pexpire_cond_with_hook(key, ttl, cond, &hook).await,
    ExpireKind::ExpireAt => handle.expire_at_cond_with_hook(key, ttl, cond, &hook).await,
    ExpireKind::PexpireAt => {
      handle
        .pexpire_at_cond_with_hook(key, ttl, cond, &hook)
        .await
    }
  };
  match res {
    Ok(ok) => integer_reply(sink, u64::from(ok)),
    Err(StoreError::Overflow) => {
      sink.error_body(kind.invalid_time_body())?;
      Ok(true)
    }
    Err(err) => store_err(sink, err),
  }
}

/// Serves `SCAN cursor [MATCH pattern] [COUNT count] [TYPE type]`.
async fn cmd_scan<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(raw_cursor) = arg_li.first() else {
    return arity_err(sink, b"SCAN");
  };
  let Some(cursor) = parse_scan_cursor(raw_cursor) else {
    sink.error_body(b"ERR invalid cursor")?;
    return Ok(true);
  };
  let mut cfg = ScanCfg::default();
  let mut idx = 1_usize;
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
    } else if opt.eq_ignore_ascii_case(b"TYPE") {
      let Some(raw) = arg_li.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Some(tp) = ValkeyType::from_type_name(raw) else {
        let mut body = Vec::with_capacity(b"ERR unknown type name ''".len() + raw.len());
        body.extend_from_slice(b"ERR unknown type name '");
        body.extend(raw.iter().map(|&byte| match byte {
          b'\r' | b'\n' => b' ',
          _ => byte,
        }));
        body.push(b'\'');
        sink.error_body(&body)?;
        return Ok(true);
      };
      cfg.type_filter = Some(tp);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let page = match handle.scan(&cursor, &cfg).await {
    Ok(page) => page,
    Err(err) => return store_err(sink, err),
  };
  let next = match page.cursor {
    ScanCursor::Start | ScanCursor::BucketStart => b"0".to_vec(),
    // Bucket-aligned scans expose one decimal 64-bit cursor, as every client
    // driver parses the reply with an unsigned-integer decoder.
    ScanCursor::AfterBucket { hash8 } => u64::from_be_bytes(hash8)
      .wrapping_add(1)
      .to_string()
      .into_bytes(),
    ScanCursor::AfterKey { hash8, key } => cursor_text(&[&hash8, &key]),
  };
  sink.array_len(2)?;
  sink.bulk(Some(&next))?;
  sink.bulk_li(page.key_li)?;
  sink.end()?;
  Ok(true)
}

/// Serves `COPY src dst [DB destination-db] [REPLACE]`.
async fn cmd_copy<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let (Some(src), Some(dst)) = (arg_li.first(), arg_li.get(1)) else {
    return arity_err(sink, b"COPY");
  };
  let mut replace = false;
  let mut db_id = ctx.db_id;
  let mut db_seen = false;
  let mut idx = 2_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"REPLACE") {
      replace = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"DB") {
      // A duplicate target database has no upstream meaning, so the command is
      // rejected as a syntax error instead of silently using the last value.
      if db_seen {
        return syntax_err(sink);
      }
      db_seen = true;
      let Some(raw) = arg_li.get(idx + 1).and_then(|raw| parse_i64(raw)) else {
        return syntax_err(sink);
      };
      let Ok(raw_db) = u64::try_from(raw) else {
        sink.error_body(DB_INDEX_RANGE)?;
        return Ok(true);
      };
      if !ctx.backend.db_in_range(raw_db) {
        sink.error_body(DB_INDEX_RANGE)?;
        return Ok(true);
      }
      db_id = DatabaseId::new(raw_db);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  if !ctx.allows_db(ctx.db_id) || !ctx.allows_db(db_id) {
    sink.error_body(DENY_DB_BODY)?;
    return Ok(true);
  }
  // A cross-database copy resolves the destination range in the same retry
  // contract as `MOVE`, so the target is registered before it is opened.
  ctx.set_aux_db(db_id);
  if let Err(err) = ctx.backend.ensure_db(ctx.org_id, db_id, true).await {
    return store_err(sink, err);
  }
  // The source is always read through the selected database; a cross-database
  // copy writes the destination metadata and rows in the destination database
  // inside the same transaction.
  let handle = match ctx.open() {
    Ok(handle) => handle,
    Err(err) => return store_err(sink, err),
  };
  let hook = match ctx.search_hook_db(db_id) {
    Ok(hook) => hook,
    Err(err) => return store_err(sink, err),
  };
  let res = if db_id == ctx.db_id {
    handle.copy_with_hook(src, dst, replace, &hook).await
  } else {
    handle
      .copy_to_db_with_hook(src, db_id, dst, replace, &hook)
      .await
  };
  match res {
    Ok(ok) => integer_reply(sink, u64::from(ok)),
    Err(err) => store_err(sink, err),
  }
}

/// Parses one opaque `SCAN` cursor bulk string.
fn parse_scan_cursor(raw: &[u8]) -> Option<ScanCursor> {
  let cursor: u64 = str::from_utf8(raw).ok()?.parse().ok()?;
  if cursor == 0 {
    return Some(ScanCursor::bucket_start());
  }
  Some(ScanCursor::AfterBucket {
    hash8: (cursor - 1).to_be_bytes(),
  })
}

/// Parses one blocking timeout in seconds; zero means block forever.
fn parse_block_timeout(raw: &[u8]) -> Option<Option<Duration>> {
  let second = parse_f64(raw)?;
  if second < 0.0 {
    return None;
  }
  if second == 0.0 {
    return Some(None);
  }
  Duration::try_from_secs_f64(second).ok().map(Some)
}
