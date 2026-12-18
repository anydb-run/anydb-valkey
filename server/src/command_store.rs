//! Shared data-command dispatch helpers and server-wide commands.
//!
//! Every data family lives in its own command module; this file only keeps the
//! argument parsers, the reply error mapping and the dispatch order shared by
//! those modules.

#[path = "notify.rs"]
pub(crate) mod notify;

use core::str::from_utf8;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind};
use anydb_kv::{GcPd, KvClient, KvError};
use anydb_valkey_proto::{AclCatFlags, CmdFlags, CommandSpec, command_spec, command_spec_sub};
use anydb_valkey_queue::Error as QueueError;
use anydb_valkey_store::{
  Error as StoreError, KeyValue, ValkeyStore, ZLexBound, ZScoreBound, enter_notify_mode,
};
use hio::time::sleep;
use hio_sync::AbortToken;
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

use self::notify::command_mode;
use crate::{
  acl::command_has_sub,
  cmd_table::{CmdFamily, PubSubRoute, RouteKind, lookup, resolve},
  command_bitmap::{bitfield_is_read_only, exec_bitmap_cmd},
  command_geo_hll::exec_geo_hll_cmd,
  command_hash::exec_hash_cmd,
  command_json::exec_json_cmd,
  command_key::exec_key_cmd,
  command_list::exec_list_cmd,
  command_search::exec_search_cmd,
  command_set::exec_set_cmd,
  command_sort::exec_sort_cmd,
  command_stream::exec_stream_cmd,
  command_string::exec_string_cmd,
  command_zset::exec_zset_cmd,
  db_command::exec_db_cmd,
  error::{Error, Result},
  reply::{ReplySink, arity_err_body, queue_err_body, store_err_body},
  search_hook::SearchHook,
  store_ctx::StoreCtx,
};

#[path = "command_store_server.rs"]
mod server;

/// Reply of a database identifier outside the configured bound.
pub(crate) const DB_INDEX_RANGE: &[u8] = b"ERR DB index is out of range";
/// Bounded replays of one command whose optimistic transaction lost a race.
///
/// Every replay starts from a rolled-back reply sink and re-reads the same
/// inputs, so a command that never committed is indistinguishable from one
/// that ran alone. A real Valkey serializes commands on one thread; concurrent
/// cores here reach the same effect by replaying the conflict.
pub(crate) const CMD_CONFLICT_RETRY: u32 = 24;

/// Whether a failed command may be replayed because its transaction lost.
///
/// A write conflict, lock or deadlock leaves no committed effect, so the whole
/// command can run again. Region and transport classes are retried inside the
/// storage client and surface here only when that retry budget is exhausted.
pub(crate) fn conflict_retryable(err: &Error) -> bool {
  match err {
    Error::Store(store) => store_conflict(store),
    Error::Base(base) => base_conflict(base),
    _ => false,
  }
}

/// Whether one engine failure is a transaction race that nothing committed.
fn base_conflict(err: &BaseError) -> bool {
  matches!(err, BaseError::Conflict | BaseError::Deadlock)
}

/// Whether one store failure is a transaction race or a stale database map.
pub(crate) fn store_conflict(err: &StoreError) -> bool {
  match err {
    StoreError::Kv(kv) => kv_conflict(kv),
    StoreError::Base(base) => base_conflict(base),
    StoreError::DbEpochMismatch => true,
    // The commit already landed; replaying the command would duplicate it.
    StoreError::CommittedLeaseExpired => false,
    _ => false,
  }
}

/// Whether one storage failure is a transaction race that committed nothing.
///
/// Region routing and transport classes are retried inside the storage client
/// with their own budget. Replaying the whole command on top of that would
/// multiply the retry attempts, so only a genuine write race qualifies here.
fn kv_conflict(err: &KvError) -> bool {
  matches!(
    err,
    KvError::Conflict
      | KvError::KeyLocked(_)
      | KvError::Deadlock
      | KvError::CommitTsExpired
      | KvError::TxnNotFound
      | KvError::TxnLockNotFound
      | KvError::PrimaryMismatch
  )
}

/// Delays one replay with bounded exponential backoff.
pub(crate) async fn conflict_backoff(attempt: u32) {
  let shift = attempt.min(6);
  sleep(Duration::from_micros(100_u64 << shift)).await;
}

/// Writes a protocol-safe command arity error reply.
pub(crate) fn arity_err(sink: &mut ReplySink<'_>, name: &[u8]) -> Result<bool> {
  sink.error_body(&arity_err_body(name))?;
  Ok(true)
}

/// Writes a generic syntax error reply.
pub(crate) fn syntax_err(sink: &mut ReplySink<'_>) -> Result<bool> {
  sink.error_body(b"ERR syntax error")?;
  Ok(true)
}

/// Maps one storage layer error onto the matching RESP error string.
///
/// A rotation conflict is propagated instead of rendered, so the caller can
/// refresh its map cache and retry the whole command.
pub(crate) fn store_err(sink: &mut ReplySink<'_>, err: StoreError) -> Result<bool> {
  if matches!(err, StoreError::Base(BaseError::CpuLimit)) {
    return Err(Error::Base(BaseError::CpuLimit));
  }
  if matches!(err, StoreError::Oom) {
    sink.error_body(OOM_ERR)?;
    return Ok(true);
  }
  if store_conflict(&err) {
    // A race leaves no committed effect, so the dispatcher replays the whole
    // command instead of exposing an internal conflict on the wire.
    return Err(Error::Store(err));
  }
  sink.error_body(&store_err_body(err))?;
  Ok(true)
}

/// Maps one queue engine error onto the matching RESP error string.
pub(crate) fn queue_err(sink: &mut ReplySink<'_>, err: QueueError) -> Result<bool> {
  if matches!(err, QueueError::Store(StoreError::Oom)) {
    sink.error_body(OOM_ERR)?;
    return Ok(true);
  }
  match err {
    QueueError::Base(BaseError::CpuLimit)
    | QueueError::Store(StoreError::Base(BaseError::CpuLimit)) => {
      Err(Error::Base(BaseError::CpuLimit))
    }
    QueueError::Store(store) if store_conflict(&store) => Err(Error::Store(store)),
    QueueError::Kv(kv) if kv_conflict(&kv) => Err(Error::Store(StoreError::Kv(kv))),
    QueueError::Base(base) if base_conflict(&base) => Err(Error::Base(base)),
    other => {
      sink.error_body(&queue_err_body(other))?;
      Ok(true)
    }
  }
}

/// Opens the secondary-index hook of the current command.
pub(crate) fn open_hook<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  sink: &mut ReplySink<'_>,
) -> Result<Option<SearchHook<B>>> {
  match ctx.search_hook() {
    Ok(hook) => Ok(Some(hook)),
    Err(err) => {
      store_err(sink, err)?;
      Ok(None)
    }
  }
}

/// Protocol body of the memory-limit rejection error.
pub(crate) const OOM_ERR: &[u8] = b"OOM command not allowed when used memory > 'maxmemory'.";

/// Writes one unsigned counter as an integer reply, saturating at `i64::MAX`.
pub(crate) fn integer_reply(sink: &mut ReplySink<'_>, raw: u64) -> Result<bool> {
  sink.integer(i64::try_from(raw).unwrap_or(i64::MAX))?;
  Ok(true)
}

/// Writes one boolean as an integer reply.
pub(crate) fn bool_reply(sink: &mut ReplySink<'_>, ok: bool) -> Result<bool> {
  sink.integer(i64::from(ok))?;
  Ok(true)
}

/// Parses a strict signed 64-bit integer.
pub(crate) fn parse_i64(raw: &[u8]) -> Option<i64> {
  from_utf8(raw).ok()?.parse::<i64>().ok()
}

/// Parses a strict unsigned 64-bit integer through the shared base grammar.
pub(crate) use anydb_base::parse_u64;

/// Parses a Valkey floating-point argument, including `-inf`, `inf`, `+inf`.
pub(crate) fn parse_f64(raw: &[u8]) -> Option<f64> {
  let val = if raw.eq_ignore_ascii_case(b"-inf") {
    f64::NEG_INFINITY
  } else if raw.eq_ignore_ascii_case(b"+inf") || raw.eq_ignore_ascii_case(b"inf") {
    f64::INFINITY
  } else {
    from_utf8(raw).ok()?.parse::<f64>().ok()?
  };
  if val.is_nan() { None } else { Some(val) }
}

/// Formats a floating-point value like Valkey (`-0` becomes `"0"`).
pub(crate) fn format_f64(val: f64) -> String {
  if val == 0.0 {
    String::from("0")
  } else if val == f64::INFINITY {
    String::from("inf")
  } else if val == f64::NEG_INFINITY {
    String::from("-inf")
  } else if val.fract() == 0.0 && val.abs() < 9_007_199_254_740_992.0 {
    let mut buf = ItoaBuffer::new();
    String::from(buf.format(val as i64))
  } else {
    let mut buf = ZmijBuffer::new();
    String::from(buf.format(val))
  }
}

/// Resolves the catalogue row of one invocation, folding its subcommand.
///
/// Container commands use the first argument as the subcommand name; every
/// other command uses its top-level row.
pub(crate) fn invocation_spec(name: &[u8], arg_li: &[Vec<u8>]) -> Option<&'static CommandSpec> {
  if command_has_sub(name) {
    return arg_li.first().and_then(|sub| command_spec_sub(name, sub));
  }
  command_spec(name)
}

/// Whether one invocation is read-only under a catalogue row already resolved.
pub(crate) fn is_read_only_spec(
  name: &[u8],
  arg_li: &[Vec<u8>],
  spec: Option<&CommandSpec>,
) -> bool {
  if name.eq_ignore_ascii_case(b"BITFIELD") {
    return bitfield_is_read_only(arg_li);
  }
  if name.eq_ignore_ascii_case(b"CONFIG") {
    return arg_li
      .first()
      .is_some_and(|sub| sub.eq_ignore_ascii_case(b"GET"));
  }
  spec.is_some_and(|spec| spec.command_flag.contains(CmdFlags::CMD_READONLY))
}

/// Whether `name` (with `arg_li`) is safe to run under `FCALL_RO` / read-only context.
///
/// The static catalogue marks most read-only rows with `CmdFlags::CMD_READONLY`;
/// a few management rows such as `SCRIPT LOAD` and `ACL WHOAMI` omit the flag
/// while carrying `CMD_NOSCRIPT`, so the replica gate checks write markers
/// instead. Read-only script checks combine the flag with `BITFIELD` and
/// `CONFIG` special cases.
pub(crate) fn is_read_only_cmd(name: &[u8], arg_li: &[Vec<u8>]) -> bool {
  is_read_only_spec(name, arg_li, invocation_spec(name, arg_li))
}

/// Whether one invocation mutates state without a catalogue write flag.
///
/// Publish fanout, script/function invocation and mutating administrative
/// rows reach the replica gate before their handler, so the gate names them
/// explicitly. The sorted list keeps the exception lookup logarithmic.
fn is_replica_side_effect(name: &[u8], spec_name: &[u8]) -> bool {
  if matches!(
    resolve(name).map(|route| route.kind),
    Some(RouteKind::PubSub(
      PubSubRoute::Publish | PubSubRoute::SPublish
    ))
  ) {
    return true;
  }
  REPLICA_SIDE_EFFECT_LI.binary_search(&spec_name).is_ok()
}

/// Sorted side-effect invocations whose catalogue rows lack a write flag.
const REPLICA_SIDE_EFFECT_LI: &[&[u8]] = &[
  b"ACL|DELROLE",
  b"ACL|DELUSER",
  b"ACL|LOAD",
  b"ACL|SAVE",
  b"ACL|SETROLE",
  b"ACL|SETUSER",
  b"CONFIG|RESETSTAT",
  b"CONFIG|REWRITE",
  b"CONFIG|SET",
  b"EVAL",
  b"EVALSHA",
  b"FCALL",
  b"FUNCTION|DELETE",
  b"FUNCTION|FLUSH",
  b"FUNCTION|LOAD",
  b"FUNCTION|RESTORE",
  b"SCRIPT|DEBUG",
  b"SCRIPT|FLUSH",
];

/// Whether one known invocation must be rejected on a read-only replica.
///
/// A read-only catalogue row passes first, including `BITFIELD` read-only
/// option lists and `CONFIG GET`. Every other row with `CMD_WRITE` or the
/// `WRITE` ACL category is a data mutation, and the side-effect rows above
/// cover catalogue gaps. Connection, transaction, replication, pub/sub and
/// read management commands carry neither marker, so a new control command
/// stays available without extending a name list.
pub(crate) fn replica_deny_cmd(name: &[u8], arg_li: &[Vec<u8>]) -> bool {
  let Some(spec) = invocation_spec(name, arg_li) else {
    return false;
  };
  if is_read_only_spec(name, arg_li, Some(spec)) {
    return false;
  }
  spec.command_flag.contains(CmdFlags::CMD_WRITE)
    || spec.acl_cat.contains(AclCatFlags::WRITE)
    || is_replica_side_effect(name, spec.name)
}

/// Opens the cached store of one command, writing any open error.
pub(crate) fn open<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  sink: &mut ReplySink<'_>,
) -> Result<Option<Rc<ValkeyStore<B>>>> {
  match ctx.open() {
    Ok(handle) => Ok(Some(handle)),
    Err(err) => {
      store_err(sink, err)?;
      Ok(None)
    }
  }
}

/// Parses alternating key/value arguments.
pub(crate) fn parse_kv_pair_li(arg_li: &[Vec<u8>]) -> Vec<KeyValue> {
  arg_li
    .as_chunks::<2>()
    .0
    .iter()
    .map(|[key, val]| (key.clone(), val.clone()))
    .collect()
}

/// Parses one sorted-set score bound.
pub(crate) fn parse_score_bound(raw: &[u8]) -> Option<ZScoreBound> {
  if raw.eq_ignore_ascii_case(b"-inf") {
    return Some(ZScoreBound::NegInf);
  }
  if raw.eq_ignore_ascii_case(b"+inf") || raw.eq_ignore_ascii_case(b"inf") {
    return Some(ZScoreBound::PosInf);
  }
  if let Some(rest) = raw.strip_prefix(b"(") {
    return parse_f64(rest).map(ZScoreBound::Excl);
  }
  parse_f64(raw).map(ZScoreBound::Incl)
}

/// Parses one sorted-set lexicographic bound.
pub(crate) fn parse_lex_bound(raw: &[u8]) -> Option<ZLexBound> {
  if raw == b"-" {
    return Some(ZLexBound::NegInf);
  }
  if raw == b"+" {
    return Some(ZLexBound::PosInf);
  }
  if let Some(rest) = raw.strip_prefix(b"[") {
    return Some(ZLexBound::Incl(rest.to_vec()));
  }
  if let Some(rest) = raw.strip_prefix(b"(") {
    return Some(ZLexBound::Excl(rest.to_vec()));
  }
  None
}

/// Parses one `LEFT` or `RIGHT` list side as `true` for the left end.
pub(crate) fn parse_list_side(raw: &[u8]) -> Option<bool> {
  if raw.eq_ignore_ascii_case(b"LEFT") {
    Some(true)
  } else if raw.eq_ignore_ascii_case(b"RIGHT") {
    Some(false)
  } else {
    None
  }
}

/// Parses one `MIN` or `MAX` sorted-set side as `true` for the minimum.
pub(crate) fn parse_zset_side(raw: &[u8]) -> Option<bool> {
  if raw.eq_ignore_ascii_case(b"MIN") {
    Some(true)
  } else if raw.eq_ignore_ascii_case(b"MAX") {
    Some(false)
  } else {
    None
  }
}

/// Directional token projection of one multi-pop command.
pub(crate) type SideParse = fn(&[u8]) -> Option<bool>;

/// Parsed `numkeys key... <side> [COUNT n]` group.
pub(crate) type MPopArg = (Vec<Vec<u8>>, bool, Option<i64>);

/// Parses `numkeys key [key...] <side> [COUNT count]`.
///
/// `side` projects the directional token onto `true` for the smallest or
/// leftmost end. The count is `None` when the clause is absent and always
/// strictly positive when present.
pub(crate) fn parse_mpop(arg_li: &[Vec<u8>], side: SideParse) -> Option<MPopArg> {
  let num_key = usize::try_from(parse_i64(arg_li.first()?)?).ok()?;
  if num_key == 0 {
    return None;
  }
  let key_li = arg_li.get(1..=num_key)?.to_vec();
  let end = side(arg_li.get(num_key + 1)?)?;
  let count = match arg_li.get(num_key + 2..)? {
    [] => None,
    [flag, raw] if flag.eq_ignore_ascii_case(b"COUNT") => {
      let cnt = parse_i64(raw)?;
      if cnt <= 0 {
        return None;
      }
      Some(cnt)
    }
    _ => return None,
  };
  Some((key_li, end, count))
}

/// Parses one strictly positive `COUNT` value or reports the protocol error.
///
/// Returns `Ok(None)` after writing the error reply.
pub(crate) fn parse_positive_count(
  raw: Option<&Vec<u8>>,
  sink: &mut ReplySink<'_>,
) -> Result<Option<usize>> {
  let Some(raw) = raw else {
    sink.error_body(b"ERR syntax error")?;
    return Ok(None);
  };
  let Some(count) = parse_i64(raw) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(None);
  };
  if count <= 0 {
    sink.error_body(b"ERR COUNT must be > 0")?;
    return Ok(None);
  }
  Ok(Some(usize::try_from(count).unwrap_or(usize::MAX)))
}

/// Encodes one opaque scan cursor as the decimal-or-hex bulk string of the wire.
pub(crate) fn cursor_text(part_li: &[&[u8]]) -> Vec<u8> {
  let mut out = Vec::with_capacity(part_li.iter().map(|part| part.len() * 2 + 1).sum());
  for (idx, part) in part_li.iter().enumerate() {
    if idx > 0 {
      out.push(b'-');
    }
    for byte in *part {
      out.push(hex_digit(byte >> 4));
      out.push(hex_digit(byte & 0x0F));
    }
  }
  out
}

/// Decodes one opaque scan cursor produced by [`cursor_text`].
///
/// `0` is the start sentinel; an empty part decodes to an empty byte string.
pub(crate) fn cursor_decode(raw: &[u8]) -> Option<Vec<Vec<u8>>> {
  if raw == b"0" {
    return Some(Vec::new());
  }
  let mut out = Vec::new();
  for chunk in raw.split(|byte| *byte == b'-') {
    if !chunk.len().is_multiple_of(2) {
      return None;
    }
    let mut part = Vec::with_capacity(chunk.len() / 2);
    let mut idx = 0_usize;
    while idx < chunk.len() {
      let high = hex_value(chunk[idx])?;
      let low = hex_value(chunk[idx + 1])?;
      part.push((high << 4) | low);
      idx += 2;
    }
    out.push(part);
  }
  Some(out)
}

/// Lowercase hexadecimal digit of one nibble.
fn hex_digit(nibble: u8) -> u8 {
  match nibble {
    0..=9 => b'0' + nibble,
    _ => b'a' + (nibble - 10),
  }
}

/// Nibble value of one hexadecimal digit.
fn hex_value(raw: u8) -> Option<u8> {
  match raw {
    b'0'..=b'9' => Some(raw - b'0'),
    b'a'..=b'f' => Some(raw - b'a' + 10),
    b'A'..=b'F' => Some(raw - b'A' + 10),
    _ => None,
  }
}

/// Borrowed command slice and cancellation limits for one store dispatch.
pub(crate) struct DataCmdReq<'a> {
  pub(crate) name: &'a [u8],
  pub(crate) arg_li: &'a [Vec<u8>],
  pub(crate) budget: TimeoutBudget,
  pub(crate) abort: &'a AbortToken,
}

/// Executes one string, key, hash, set, sorted-set, bitmap, HLL, geo, list or
/// stream command.
///
/// The caller races this future against the statement budget and abort token,
/// so a storage round trip in flight is interrupted instead of waiting for the
/// backend to answer.
pub(crate) async fn exec_data_cmd<B: KvClient + 'static, P: GcPd>(
  ctx: &StoreCtx<'_, B>,
  pd: &P,
  req: DataCmdReq<'_>,
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  check_cancel(req.budget, req.abort)?;
  let Some(id) = lookup(req.name) else {
    return Ok(false);
  };
  let name = req.name;
  let arg_li = req.arg_li;
  let _notify_guard = ctx
    .backend
    .notify_enabled()
    .then(|| command_mode(name))
    .flatten()
    .map(enter_notify_mode);
  match id.family() {
    CmdFamily::Db => Box::pin(exec_db_cmd(ctx, pd, name, arg_li, sink)).await,
    CmdFamily::Server => Box::pin(server::exec_server_cmd(ctx, id, arg_li, sink)).await,
    CmdFamily::String => Box::pin(exec_string_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::Key => Box::pin(exec_key_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::Hash => Box::pin(exec_hash_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::Set => Box::pin(exec_set_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::ZSet => Box::pin(exec_zset_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::Bitmap => Box::pin(exec_bitmap_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::GeoHll => Box::pin(exec_geo_hll_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::List => Box::pin(exec_list_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::Sort => Box::pin(exec_sort_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::Stream => Box::pin(exec_stream_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::Json => Box::pin(exec_json_cmd(ctx, name, arg_li, sink)).await,
    CmdFamily::Search => Box::pin(exec_search_cmd(ctx, name, arg_li, sink)).await,
  }
}

/// Rejects one command whose statement budget already expired or was aborted.
fn check_cancel(budget: TimeoutBudget, abort: &AbortToken) -> Result<()> {
  if abort.is_aborted() {
    return Err(Error::Base(BaseError::Canceled));
  }
  if budget
    .remaining_dur(Instant::now())
    .is_some_and(|remaining| remaining.is_zero())
  {
    return Err(Error::Base(BaseError::Timeout(TimeoutKind::Statement)));
  }
  Ok(())
}

#[cfg(test)]
mod tests {
  use anydb_valkey_proto::{AclCatFlags, CmdFlags, command_spec};

  use super::replica_deny_cmd;
  use crate::cmd_table::{PubSubRoute, RouteKind, resolve, routed_name_li};

  type Case<'a> = (&'a [u8], &'a [&'a str]);

  fn arg(raw: &[&str]) -> Vec<Vec<u8>> {
    raw.iter().map(|part| part.as_bytes().to_vec()).collect()
  }

  #[test]
  fn replica_gate_admits_non_write_route() {
    for name in routed_name_li() {
      let Some(spec) = command_spec(name) else {
        continue;
      };
      if spec.command_flag.contains(CmdFlags::CMD_WRITE)
        || spec.acl_cat.contains(AclCatFlags::WRITE)
      {
        continue;
      }
      if matches!(
        resolve(name).map(|route| route.kind),
        Some(RouteKind::PubSub(
          PubSubRoute::Publish | PubSubRoute::SPublish
        ))
      ) {
        continue;
      }
      assert!(
        !replica_deny_cmd(name, &[]),
        "{name:?} must stay available on a replica"
      );
    }
  }

  #[test]
  fn replica_gate_allows_subscription_and_read_management() {
    let case_li: &[Case<'_>] = &[
      (b"SUBSCRIBE", &["news"]),
      (b"PSUBSCRIBE", &["news.*"]),
      (b"SSUBSCRIBE", &["shard"]),
      (b"UNSUBSCRIBE", &[]),
      (b"PUNSUBSCRIBE", &[]),
      (b"SUNSUBSCRIBE", &[]),
      (b"PUBSUB", &["CHANNELS"]),
      (b"SCRIPT", &["LOAD", "return 1"]),
      (b"SCRIPT", &["EXISTS", "abcd"]),
      (b"SCRIPT", &["SHOW", "abcd"]),
      (b"ACL", &["WHOAMI"]),
      (b"ACL", &["LIST"]),
      (b"ACL", &["GETUSER", "alice"]),
      (b"ACL", &["USERS"]),
      (b"ACL", &["CAT"]),
      (b"FUNCTION", &["LIST"]),
      (b"FUNCTION", &["STATS"]),
      (b"FUNCTION", &["DUMP"]),
      (b"CONFIG", &["GET", "databases"]),
      (b"CONFIG", &["INFO"]),
      (b"XGROUP", &["HELP"]),
      (b"XINFO", &["GROUPS", "s"]),
      (b"BITFIELD", &["bf", "OVERFLOW", "SAT", "GET", "u8", "0"]),
    ];
    for (name, raw) in case_li {
      assert!(
        !replica_deny_cmd(name, &arg(raw)),
        "{name:?} {raw:?} must pass on a replica"
      );
    }
  }

  #[test]
  fn replica_side_effect_table_stays_sorted() {
    for pair in super::REPLICA_SIDE_EFFECT_LI.windows(2) {
      assert!(
        pair[0] < pair[1],
        "side-effect table must stay sorted: {:?} >= {:?}",
        pair[0],
        pair[1]
      );
    }
  }

  #[test]
  fn replica_gate_rejects_write_and_side_effect() {
    let case_li: &[Case<'_>] = &[
      (b"SET", &["k", "v"]),
      (b"JSON.SET", &["j", "$", "1"]),
      (b"XGROUP", &["CREATE", "s", "g", "0", "MKSTREAM"]),
      (
        b"BITFIELD",
        &["bf", "OVERFLOW", "SAT", "SET", "u8", "0", "1"],
      ),
      (b"PUBLISH", &["ch", "msg"]),
      (b"SPUBLISH", &["ch", "msg"]),
      (b"EVAL", &["return 1", "0"]),
      (b"EVALSHA", &["abcd", "0"]),
      (b"FCALL", &["f", "0"]),
      (b"ACL", &["SETUSER", "bob", "on"]),
      (b"ACL", &["DELUSER", "bob"]),
      (b"ACL", &["SETROLE", "bob"]),
      (b"ACL", &["DELROLE", "r"]),
      (b"ACL", &["LOAD"]),
      (b"ACL", &["SAVE"]),
      (b"CONFIG", &["SET", "maxmemory", "0"]),
      (b"CONFIG", &["REWRITE"]),
      (b"CONFIG", &["RESETSTAT"]),
      (b"SCRIPT", &["FLUSH"]),
      (b"SCRIPT", &["DEBUG", "YES"]),
      (b"FUNCTION", &["LOAD", "#!lua name=f", "return 1"]),
      (b"FUNCTION", &["DELETE", "f"]),
      (b"FUNCTION", &["FLUSH"]),
      (b"FUNCTION", &["RESTORE", "payload"]),
    ];
    for (name, raw) in case_li {
      assert!(
        replica_deny_cmd(name, &arg(raw)),
        "{name:?} {raw:?} must be rejected on a replica"
      );
    }
  }
}
