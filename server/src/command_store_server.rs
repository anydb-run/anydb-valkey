//! Server-wide commands that do not touch a logical database.

use core::str::from_utf8;

use anydb_kv::KvClient;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_store::NotifyFlags;
use hio::time::wall_clock_us;
use itoa::Buffer as ItoaBuffer;

use super::{arity_err, integer_reply, store_err};
use crate::{cmd_table::CmdId, error::Result, reply::ReplySink, store_ctx::StoreCtx};

/// Maximum logical database count advertised via `CONFIG GET databases`.
const MAX_DATABASES_TEXT: &[u8] = b"4294967295";

/// Serves `CONFIG SET` for the mutable keyspace notification flags.
fn exec_config_set<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let pair_li = arg_li.get(1..).unwrap_or(&[]);
  let is_notify_param = pair_li
    .first()
    .is_some_and(|param| param.eq_ignore_ascii_case(b"notify-keyspace-events"));
  if pair_li.is_empty() || !pair_li.len().is_multiple_of(2) {
    if is_notify_param {
      sink.error_body(b"ERR wrong number of arguments for 'config|set' command")?;
    } else {
      sink.error_body(b"ERR CONFIG SET is disabled in stateless cluster mode")?;
    }
    return Ok(true);
  }
  let (pair_li, _) = pair_li.as_chunks::<2>();
  if !pair_li
    .iter()
    .all(|pair| pair[0].eq_ignore_ascii_case(b"notify-keyspace-events"))
  {
    sink.error_body(b"ERR CONFIG SET is disabled in stateless cluster mode")?;
    return Ok(true);
  }
  let mut flags_li = Vec::with_capacity(pair_li.len());
  for pair in pair_li {
    let parsed = from_utf8(&pair[1]).ok().and_then(NotifyFlags::parse);
    let Some(flags) = parsed else {
      sink.error_body(
        b"ERR CONFIG SET failed (possibly related to argument 'notify-keyspace-events') - Invalid event class character. Use 'Ag$lshzxeKEtmdnp'.",
      )?;
      return Ok(true);
    };
    flags_li.push(flags);
  }
  for flags in flags_li {
    ctx.backend.set_notify_flags(flags);
  }
  sink.status(b"OK")?;
  Ok(true)
}

pub(super) async fn exec_server_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  id: CmdId,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if id == CmdId::Time {
    if !arg_li.is_empty() {
      return arity_err(sink, b"TIME");
    }
    // The executor's cached wall clock answers without a syscall on the hot
    // path; a fresh clock never fails, so both parts always encode.
    let now_us = wall_clock_us();
    let mut sec_buf = ItoaBuffer::new();
    let mut us_buf = ItoaBuffer::new();
    let secs = sec_buf.format(now_us / 1_000_000);
    let micros = us_buf.format(now_us % 1_000_000);
    sink.array_len(2)?;
    sink.bulk(Some(secs.as_bytes()))?;
    sink.bulk(Some(micros.as_bytes()))?;
    sink.end()?;
    return Ok(true);
  }
  if id == CmdId::Config {
    let Some(sub) = arg_li.first() else {
      return arity_err(sink, b"CONFIG");
    };
    // Parse the subcommand before the argument count so `CONFIG SET` reports
    // the stateless-cluster rejection instead of a misleading arity error.
    if sub.eq_ignore_ascii_case(b"SET") {
      return exec_config_set(ctx, arg_li, sink);
    }
    let [_, pat] = arg_li else {
      return arity_err(sink, b"CONFIG");
    };
    if !sub.eq_ignore_ascii_case(b"GET") {
      sink.error_body(b"ERR unknown CONFIG subcommand")?;
      return Ok(true);
    }
    let all = pat == b"*";
    let match_db = all || pat.eq_ignore_ascii_case(b"databases");
    let match_memory = all || pat.eq_ignore_ascii_case(b"maxmemory");
    let match_policy = all || pat.eq_ignore_ascii_case(b"maxmemory_policy");
    let match_notify = all || pat.eq_ignore_ascii_case(b"notify-keyspace-events");
    let len = usize::from(match_db)
      + usize::from(match_memory)
      + usize::from(match_policy)
      + usize::from(match_notify);
    if sink.version() == RespVersion::Resp3 {
      sink.map_len(len)?;
    } else {
      sink.array_len(len * 2)?;
    }
    if match_db {
      sink.bulk(Some(b"databases"))?;
      let max_databases = ctx.backend.max_databases();
      if max_databases == 0 {
        sink.bulk(Some(MAX_DATABASES_TEXT))?;
      } else {
        let mut buf = ItoaBuffer::new();
        sink.bulk(Some(buf.format(max_databases).as_bytes()))?;
      }
    }
    if match_memory {
      sink.bulk(Some(b"maxmemory"))?;
      let max_memory = ctx.backend.max_memory();
      let mut buf = ItoaBuffer::new();
      sink.bulk(Some(buf.format(max_memory).as_bytes()))?;
    }
    if match_policy {
      sink.bulk(Some(b"maxmemory_policy"))?;
      sink.bulk(Some(ctx.backend.max_memory_policy().as_bytes()))?;
    }
    if match_notify {
      sink.bulk(Some(b"notify-keyspace-events"))?;
      sink.bulk(Some(ctx.backend.notify_flags().to_string().as_bytes()))?;
    }
    sink.end()?;
    return Ok(true);
  }
  if id == CmdId::Dbsize {
    if !arg_li.is_empty() {
      return arity_err(sink, b"DBSIZE");
    }
    let handle = match ctx.open() {
      Ok(handle) => handle,
      Err(err) => return store_err(sink, err),
    };
    return match handle.db_size().await {
      Ok(cnt) => integer_reply(sink, cnt),
      Err(err) => store_err(sink, err),
    };
  }
  Ok(false)
}
