//! Key metadata commands: `OBJECT`, `MEMORY`, `DUMP` and `RESTORE`.

use core::result::Result as CoreResult;

use anydb_base::{DatabaseId, JsonbRef, OrgId, now_ms};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{CmdArgLi, command_spec};
use anydb_valkey_queue::StreamRestore;
use anydb_valkey_repl::{
  DumpError, HashField, RdbWriter, SnapshotValue, ZSetItem, decode_dump_value, encode_dump_value,
  json_envelope_payload, stream_record_of, stream_restore_of,
};
use anydb_valkey_store::{
  Error as StoreError, HashField as StoreHashField, JsonBlobStore, MEMORY_SAMPLE_DEFAULT,
  MEMORY_SAMPLE_MAX, NoHook, RestoreCfg, RestoreSpec, ValkeyStore, ValkeyType, ZItem, ZRangeBy,
  ZRangeCfg, is_hll_wire,
};
use hio::r#trait::RemoteWake;
use ihash::{HashMap, HashMapExt, hash64};

use crate::{
  command_store::{arity_err, open, open_hook, parse_i64, queue_err, store_err, syntax_err},
  error::Result,
  key_meta::key_index_li,
  login_reply::clamp_i64,
  reply::ReplySink,
  server::ValkeyServer,
  session::ValkeySession,
  store_ctx::StoreCtx,
};

/// Upper bound of the per-core key last-access map.
const KEY_ACCESS_CAP: usize = 8_192;
/// Upstream error of `OBJECT FREQ` without an LFU policy.
const FREQ_ERR: &[u8] = b"ERR An LFU maxmemory policy is not selected, access frequency not tracked. Please note that when switching between maxmemory policies at runtime LFU and LRU data will take some time to adjust.";
/// Upstream error of `RESTORE` with a mismatching version or checksum.
const DUMP_CHECK_ERR: &[u8] = b"ERR DUMP payload version or checksum are wrong";
/// Upstream error of `RESTORE` with an undecodable body.
const DUMP_FORMAT_ERR: &[u8] = b"ERR Bad data format";
/// Packs a nine-character module name and 10-bit encoding version into one RDB
/// module identifier.
const fn dump_module_id(name: &[u8; 9], enc_ver: u64) -> u64 {
  let mut id = 0_u64;
  let mut idx = 0_usize;
  while idx < name.len() {
    id = (id << 6) | (name[idx] as u64 & 0x3f);
    idx += 1;
  }
  (id << 10) | (enc_ver & 0x3ff)
}
/// Module identifier of a JSONB document payload.
const DUMP_MODULE_JSON: u64 = dump_module_id(b"ANYDBJSON", 1);
/// Module identifier of an HLL wire payload.
const DUMP_MODULE_HLL: u64 = dump_module_id(b"ANYDBHLLX", 1);
/// Module identifier of a plain string whose bytes resemble a typed envelope.
const DUMP_MODULE_STRING: u64 = dump_module_id(b"ANYDBSTRX", 1);

/// Map key of one last-access record: org, database and 64-bit key hash.
///
/// Hashing keeps the touch path allocation-free even for very large keys; the
/// clock only feeds an approximate idle time, so a 64-bit collision is
/// harmless.
type KeyAccessKey = (OrgId, DatabaseId, u64);

/// Bounded per-core last-access clock used by `OBJECT IDLETIME`.
pub(crate) struct KeyAccess {
  last_ms: HashMap<KeyAccessKey, u64>,
}

impl KeyAccess {
  /// Builds an empty access clock.
  pub(crate) fn new() -> Self {
    Self {
      last_ms: HashMap::new(),
    }
  }

  /// Records one access of `key` at `now_ms`.
  pub(crate) fn touch(&mut self, org_id: OrgId, db_id: DatabaseId, key: &[u8], now_ms: u64) {
    let slot = (org_id, db_id, hash64(key));
    if self.last_ms.len() >= KEY_ACCESS_CAP && !self.last_ms.contains_key(&slot) {
      // Bounded reset keeps every touch O(1) amortised without an LRU list.
      self.last_ms.clear();
    }
    self.last_ms.insert(slot, now_ms);
  }

  /// Last access of `key` on this core, if it was ever read.
  pub(crate) fn last_ms(&self, org_id: OrgId, db_id: DatabaseId, key: &[u8]) -> Option<u64> {
    self.last_ms.get(&(org_id, db_id, hash64(key))).copied()
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Records the key arguments of one invocation on the access clock.
  pub(crate) fn touch_command_keys(
    &self,
    session: &ValkeySession,
    name: &[u8],
    list: &CmdArgLi<'_>,
  ) {
    if [
      b"OBJECT".as_slice(),
      b"MEMORY",
      b"TYPE",
      b"TTL",
      b"PTTL",
      b"EXISTS",
      b"DUMP",
    ]
    .iter()
    .any(|cmd| name.eq_ignore_ascii_case(cmd))
    {
      return;
    }
    let Some(spec) = command_spec(name) else {
      return;
    };
    let arg_li = list.arg_li();
    let org_id = session.data_scope();
    let db_id = session.db_id;
    let now = now_ms();
    let mut access = self.backend.key_access.borrow_mut();
    for key_spec in spec.key_spec_li {
      let Ok(Some(index_li)) = key_index_li(key_spec, arg_li) else {
        continue;
      };
      for idx in index_li {
        if let Some(arg) = arg_li.get(idx) {
          access.touch(org_id, db_id, arg.as_bytes(), now);
        }
      }
    }
  }
}

/// Serves `OBJECT ENCODING|IDLETIME|FREQ|REFCOUNT`.
pub(crate) async fn cmd_object<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [sub, key] = arg_li else {
    return arity_err(sink, b"OBJECT");
  };
  let encoding = sub.eq_ignore_ascii_case(b"ENCODING");
  let idletime = sub.eq_ignore_ascii_case(b"IDLETIME");
  let freq = sub.eq_ignore_ascii_case(b"FREQ");
  let refcount = sub.eq_ignore_ascii_case(b"REFCOUNT");
  if !encoding && !idletime && !freq && !refcount {
    sink.error_body(b"ERR Unknown subcommand or wrong number of arguments for 'OBJECT'")?;
    return Ok(true);
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(info) = (match handle.object_info(key).await {
    Ok(info) => info,
    Err(err) => return store_err(sink, err),
  }) else {
    sink.null()?;
    return Ok(true);
  };
  if encoding {
    sink.bulk(Some(info.encoding.as_bytes()))?;
  } else if idletime {
    let last = ctx
      .backend
      .key_access
      .borrow()
      .last_ms(ctx.org_id, ctx.db_id, key)
      .map_or(info.last_write_ms, |touch| touch.max(info.last_write_ms));
    let idle_sec = now_ms().saturating_sub(last) / 1_000;
    sink.integer(clamp_i64(idle_sec))?;
  } else if freq {
    sink.error_body(FREQ_ERR)?;
  } else {
    sink.integer(clamp_i64(info.refcount))?;
  }
  Ok(true)
}

/// Serves `MEMORY USAGE key [SAMPLES n]` and `MEMORY STATS`.
pub(crate) async fn cmd_memory<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let Some(sub) = arg_li.first() else {
    return arity_err(sink, b"MEMORY");
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  if sub.eq_ignore_ascii_case(b"STATS") {
    if arg_li.len() != 1 {
      return arity_err(sink, b"MEMORY|STATS");
    }
    let stat = match handle.db_memory_stat().await {
      Ok(stat) => stat,
      Err(err) => return store_err(sink, err),
    };
    let per_key = stat.used_bytes.checked_div(stat.key_cnt).unwrap_or(0);
    sink.map_len(4)?;
    for (name, value) in [
      (b"used_memory".as_slice(), stat.used_bytes),
      (b"keys.count", stat.key_cnt),
      (b"keys.bytes-per-key", per_key),
      (b"dataset.bytes", stat.used_bytes),
    ] {
      sink.bulk(Some(name))?;
      sink.integer(clamp_i64(value))?;
    }
    sink.end()?;
    return Ok(true);
  }
  if !sub.eq_ignore_ascii_case(b"USAGE") {
    sink.error_body(b"ERR unknown subcommand")?;
    return Ok(true);
  }
  let [_, key, rest @ ..] = arg_li else {
    return arity_err(sink, b"MEMORY|USAGE");
  };
  let samples = match rest {
    [] => MEMORY_SAMPLE_DEFAULT,
    [flag, raw] if flag.eq_ignore_ascii_case(b"SAMPLES") => {
      let Some(cnt) = parse_i64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      if cnt < 0 {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      }
      usize::try_from(cnt).map_or(MEMORY_SAMPLE_MAX, |cnt| cnt.min(MEMORY_SAMPLE_MAX))
    }
    _ => return syntax_err(sink),
  };
  match handle.memory_usage(key, samples).await {
    Ok(Some(byte)) => sink
      .integer(i64::try_from(byte).unwrap_or(i64::MAX))
      .map(|()| true),
    Ok(None) => sink.null().map(|()| true),
    Err(err) => store_err(sink, err),
  }
}

/// Serves `DUMP key`.
pub(crate) async fn cmd_dump<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key] = arg_li else {
    return arity_err(sink, b"DUMP");
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(kind) = (match handle.type_of(key).await {
    Ok(kind) => kind,
    Err(err) => return store_err(sink, err),
  }) else {
    sink.null()?;
    return Ok(true);
  };
  let source = match kind {
    ValkeyType::String => match handle.get(key).await {
      Ok(Some(raw)) => {
        if json_envelope_payload(&raw).is_some() || is_hll_wire(&raw) {
          DumpSource::Module(DUMP_MODULE_STRING, raw)
        } else {
          DumpSource::Standard(SnapshotValue::String(raw))
        }
      }
      Ok(None) => return Ok(true),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::Hash => match dump_hash(handle.as_ref(), key).await {
      Ok(field_li) => DumpSource::Standard(SnapshotValue::Hash(field_li)),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::Set => match handle.smembers(key).await {
      Ok(member_li) => DumpSource::Standard(SnapshotValue::Set(member_li)),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::ZSet => match handle
      .zrange(
        key,
        &ZRangeBy::Index { start: 0, stop: -1 },
        ZRangeCfg::default(),
      )
      .await
    {
      Ok(item_li) => DumpSource::Standard(SnapshotValue::ZSet(
        item_li
          .into_iter()
          .map(|item| ZSetItem {
            member: item.member,
            score: item.score,
          })
          .collect(),
      )),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::List => {
      let queue = match ctx.open_queue() {
        Ok(queue) => queue,
        Err(err) => return queue_err(sink, err),
      };
      match queue.lrange(key, 0, -1).await {
        Ok(element_li) => DumpSource::Standard(SnapshotValue::List(element_li)),
        Err(err) => return queue_err(sink, err),
      }
    }
    ValkeyType::Stream => {
      let queue = match ctx.open_queue() {
        Ok(queue) => queue,
        Err(err) => return queue_err(sink, err),
      };
      match queue.stream_snapshot_key(key).await {
        Ok(Some(snap)) => match stream_record_of(&snap) {
          Ok(record) => DumpSource::Standard(SnapshotValue::Stream(Box::new(record))),
          Err(_) => return sink.error_body(b"ERR DUMP failed").map(|()| true),
        },
        Ok(None) => return sink.null().map(|()| true),
        Err(err) => return queue_err(sink, err),
      }
    }
    ValkeyType::Hll => match handle.hll_wire(key).await {
      Ok(Some(wire)) => DumpSource::Module(DUMP_MODULE_HLL, wire),
      Ok(None) => return sink.null().map(|()| true),
      Err(err) => return store_err(sink, err),
    },
    ValkeyType::Json => match handle.json_load(key).await {
      Ok(Some(doc)) => DumpSource::Module(DUMP_MODULE_JSON, doc.as_bytes().to_vec()),
      Ok(None) => return sink.null().map(|()| true),
      Err(err) => return store_err(sink, err),
    },
  };
  match source.encode() {
    Ok(payload) => sink.bulk(Some(&payload)).map(|()| true),
    Err(_) => sink.error_body(b"ERR DUMP failed").map(|()| true),
  }
}

/// One `DUMP` value before the standard RDB trailer is appended.
enum DumpSource {
  /// Core RDB snapshot value.
  Standard(SnapshotValue),
  /// Standard RDB module object carrying one typed string payload.
  Module(u64, Vec<u8>),
}

impl DumpSource {
  /// Encodes the source through the shared RDB `DUMP` codec.
  fn encode(self) -> CoreResult<Vec<u8>, anydb_valkey_repl::Error> {
    match self {
      Self::Standard(value) => encode_dump_value(&value),
      Self::Module(module_id, payload) => RdbWriter::encode_dump_module(module_id, &payload),
    }
  }
}

/// Reads one hash body and its absolute field deadlines.
async fn dump_hash<B: KvClient + 'static>(
  handle: &ValkeyStore<B>,
  key: &[u8],
) -> CoreResult<Vec<HashField>, StoreError> {
  let pair_li = handle.hgetall(key).await?;
  let field_li: Vec<Vec<u8>> = pair_li.iter().map(|(field, _)| field.clone()).collect();
  let deadline_li = handle.hpexpiretime(key, &field_li).await?;
  Ok(
    pair_li
      .into_iter()
      .zip(deadline_li)
      .map(|((field, value), deadline)| HashField {
        field,
        value,
        expire_at_ms: u64::try_from(deadline).ok(),
      })
      .collect(),
  )
}

/// Serves `RESTORE key ttl payload [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency]`.
pub(crate) async fn cmd_restore<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_ttl, payload, rest @ ..] = arg_li else {
    return arity_err(sink, b"RESTORE");
  };
  let mut replace = false;
  let mut absttl = false;
  let mut idle_sec = None;
  let mut freq = None;
  let mut idx = 0_usize;
  while let Some(opt) = rest.get(idx) {
    if opt.eq_ignore_ascii_case(b"REPLACE") && !replace {
      replace = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"ABSTTL") && !absttl {
      absttl = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"IDLETIME") && idle_sec.is_none() && freq.is_none() {
      let Some(raw) = rest.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Some(value) = parse_i64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      if value < 0 {
        sink.error_body(b"ERR Invalid IDLETIME value, must be >= 0")?;
        return Ok(true);
      }
      idle_sec = Some(value);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"FREQ") && idle_sec.is_none() && freq.is_none() {
      let Some(raw) = rest.get(idx + 1) else {
        return syntax_err(sink);
      };
      let Some(value) = parse_i64(raw) else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(true);
      };
      if !(0..=255).contains(&value) {
        sink.error_body(b"ERR Invalid FREQ value, must be >= 0 and <= 255")?;
        return Ok(true);
      }
      freq = Some(value);
      idx += 2;
    } else {
      return syntax_err(sink);
    }
  }
  let Some(ttl) = parse_i64(raw_ttl) else {
    sink.error_body(b"ERR value is not an integer or out of range")?;
    return Ok(true);
  };
  if ttl < 0 {
    sink.error_body(b"ERR Invalid TTL value, must be >= 0")?;
    return Ok(true);
  }
  let decoded = match decode_dump_payload(payload) {
    Ok(decoded) => decoded,
    Err(DumpError::Check) => {
      sink.error_body(DUMP_CHECK_ERR)?;
      return Ok(true);
    }
    Err(DumpError::Format) => {
      sink.error_body(DUMP_FORMAT_ERR)?;
      return Ok(true);
    }
  };
  let plan = match prepare_restore(decoded) {
    Ok(plan) => plan,
    Err(()) => {
      sink.error_body(DUMP_FORMAT_ERR)?;
      return Ok(true);
    }
  };
  if freq.is_some() {
    sink.error_body(FREQ_ERR)?;
    return Ok(true);
  }
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let Some(hook) = open_hook(ctx, sink)? else {
    return Ok(true);
  };
  let restore_cfg = RestoreCfg {
    ttl_ms: ttl,
    absttl,
    replace,
  };
  let ok = match plan {
    RestorePayload::List(element_li) => {
      let queue = match ctx.open_queue() {
        Ok(queue) => queue,
        Err(err) => return queue_err(sink, err),
      };
      match queue
        .restore_list_with_hook(key, &element_li, restore_cfg, &hook)
        .await
      {
        Ok(ok) => ok,
        Err(err) => return queue_err(sink, err),
      }
    }
    RestorePayload::Stream(snap) => {
      let queue = match ctx.open_queue() {
        Ok(queue) => queue,
        Err(err) => return queue_err(sink, err),
      };
      match queue
        .restore_stream_with_hook(key, snap, restore_cfg, &hook)
        .await
      {
        Ok(ok) => ok,
        Err(err) => return queue_err(sink, err),
      }
    }
    RestorePayload::Spec(spec) => {
      let res = if matches!(spec, RestoreSpec::Hash(_) | RestoreSpec::Json(_)) {
        handle
          .restore_with_hook(key, spec, restore_cfg, &hook)
          .await
      } else {
        handle
          .restore_with_hook(key, spec, restore_cfg, &NoHook)
          .await
      };
      match res {
        Ok(ok) => ok,
        Err(err) => return store_err(sink, err),
      }
    }
  };
  if !ok {
    sink.error_body(b"BUSYKEY Target key name already exists.")?;
    return Ok(true);
  }
  if let Some(idle_sec) = idle_sec {
    let idle_ms = u64::try_from(idle_sec)
      .unwrap_or(u64::MAX)
      .saturating_mul(1_000);
    let now = now_ms();
    ctx.backend.key_access.borrow_mut().touch(
      ctx.org_id,
      ctx.db_id,
      key,
      now.saturating_sub(idle_ms),
    );
  }
  sink.status(b"OK")?;
  Ok(true)
}

/// Decoded restore payload routed to its store or queue restore primitive.
enum RestorePayload {
  /// List elements restored by the queue engine.
  List(Vec<Vec<u8>>),
  /// Validated stream snapshot restored by the queue engine.
  Stream(StreamRestore),
  /// Non-list container payload restored by the store.
  Spec(RestoreSpec),
}

/// Decoded `DUMP` payload with its explicit string-family type preserved.
enum DecodedDump {
  /// Plain string bytes.
  String(Vec<u8>),
  /// JSONB document bytes.
  Json(Vec<u8>),
  /// HLL wire bytes.
  Hll(Vec<u8>),
  /// Untagged container value.
  Value(SnapshotValue),
}

/// Decodes one `DUMP` payload, honoring a standard RDB module type marker.
///
/// Untagged string payloads are never sniffed into JSON or HLL: an old
/// untagged JSON/HLL payload fails validation instead of downgrading to a
/// plain string.
fn decode_dump_payload(payload: &[u8]) -> CoreResult<DecodedDump, DumpError> {
  match RdbWriter::decode_dump_module(payload) {
    Ok((module_id, raw)) => {
      return match module_id {
        DUMP_MODULE_STRING => Ok(DecodedDump::String(raw)),
        DUMP_MODULE_JSON => {
          if JsonbRef::from_bytes(&raw).is_none() {
            return Err(DumpError::Format);
          }
          Ok(DecodedDump::Json(raw))
        }
        DUMP_MODULE_HLL => {
          if !is_hll_wire(&raw) {
            return Err(DumpError::Format);
          }
          Ok(DecodedDump::Hll(raw))
        }
        _ => Err(DumpError::Format),
      };
    }
    Err(DumpError::Check) => return Err(DumpError::Check),
    Err(DumpError::Format) => {}
  }
  let value = decode_dump_value(payload)?;
  Ok(match value {
    SnapshotValue::String(raw) => {
      if json_envelope_payload(&raw).is_some() || is_hll_wire(&raw) {
        return Err(DumpError::Format);
      }
      DecodedDump::String(raw)
    }
    other => DecodedDump::Value(other),
  })
}

/// Converts one decoded DUMP payload into its restore route.
fn prepare_restore(decoded: DecodedDump) -> CoreResult<RestorePayload, ()> {
  let value = match decoded {
    DecodedDump::String(raw) => return Ok(RestorePayload::Spec(RestoreSpec::String(raw))),
    DecodedDump::Json(raw) => return Ok(RestorePayload::Spec(RestoreSpec::Json(raw))),
    DecodedDump::Hll(wire) => return Ok(RestorePayload::Spec(RestoreSpec::Hll(wire))),
    DecodedDump::Value(value) => value,
  };
  match value {
    SnapshotValue::String(raw) => Ok(RestorePayload::Spec(RestoreSpec::String(raw))),
    SnapshotValue::Hash(field_li) => Ok(RestorePayload::Spec(RestoreSpec::Hash(
      field_li
        .into_iter()
        .map(|field| StoreHashField {
          expire_at_ms: field.expire_at_ms.unwrap_or(0),
          field: field.field,
          value: field.value,
        })
        .collect(),
    ))),
    SnapshotValue::Set(member_li) => Ok(RestorePayload::Spec(RestoreSpec::Set(member_li))),
    SnapshotValue::ZSet(item_li) => Ok(RestorePayload::Spec(RestoreSpec::ZSet(
      item_li
        .into_iter()
        .map(|item| ZItem::new(item.score, item.member))
        .collect(),
    ))),
    SnapshotValue::List(element_li) => Ok(RestorePayload::List(element_li)),
    SnapshotValue::Stream(record) => {
      let snap = stream_restore_of(&record).map_err(|_| ())?;
      Ok(RestorePayload::Stream(snap))
    }
  }
}
