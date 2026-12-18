use core::str::from_utf8;

use anydb_admin_proto::{
  bill::{parse_bill_key, parse_payment_key},
  group::GROUP_KEY,
  parse_nonzero_u64, parse_u64,
  usage::parse_usage_key,
};
use anydb_kv::KvClient;
use anydb_valkey_store::{HScanCfg, HScanCursor, KeyValue};

use super::{
  ManagementIdentity,
  cursor::decode_cursor,
  scan::{hscan_cfg, hscan_cursor, next_hscan_cursor},
};
use crate::{backend_core::StoreHandle, error::Result, reply::ReplySink};

const FROZEN_KEY: &str = "account:frozen";

pub(crate) fn is_admin_hash_key(raw: &[u8]) -> bool {
  let Ok(key) = from_utf8(raw) else {
    return false;
  };
  key == GROUP_KEY
    || key == FROZEN_KEY
    || parse_usage_key(key).is_some()
    || parse_bill_key(key).is_some()
    || parse_payment_key(key).is_some()
}

pub(crate) fn is_admin_set_key(raw: &[u8]) -> bool {
  let Ok(key) = from_utf8(raw) else {
    return false;
  };
  if let Some(org) = key.strip_prefix("cpu:org:") {
    return parse_u64(org.as_bytes()).is_some();
  }
  if let Some(rest) = key.strip_prefix("cpu:user:")
    && let Some((org, user)) = rest.split_once(':')
  {
    return !user.contains(':')
      && parse_u64(org.as_bytes()).is_some()
      && parse_u64(user.as_bytes()).is_some();
  }
  false
}

pub(crate) fn is_admin_store_key(raw: &[u8]) -> bool {
  is_admin_hash_key(raw) || is_admin_set_key(raw)
}

pub(super) fn is_admin_store_cmd(name: &[u8]) -> bool {
  is_admin_store_write_cmd(name)
    || name.eq_ignore_ascii_case(b"HGET")
    || name.eq_ignore_ascii_case(b"HMGET")
    || name.eq_ignore_ascii_case(b"HSCAN")
    || name.eq_ignore_ascii_case(b"SISMEMBER")
    || name.eq_ignore_ascii_case(b"SMEMBERS")
    || name.eq_ignore_ascii_case(b"SINTER")
}

pub(super) fn is_admin_store_write_cmd(name: &[u8]) -> bool {
  name.eq_ignore_ascii_case(b"HSET")
    || name.eq_ignore_ascii_case(b"HSETNX")
    || name.eq_ignore_ascii_case(b"HDEL")
    || name.eq_ignore_ascii_case(b"SADD")
    || name.eq_ignore_ascii_case(b"SREM")
}

fn arity_error(sink: &mut ReplySink<'_>, name: &[u8]) -> Result<bool> {
  let mut msg = b"ERR wrong number of arguments for '".to_vec();
  msg.extend(name.iter().map(u8::to_ascii_lowercase));
  msg.extend_from_slice(b"' command");
  sink.error_body(&msg)?;
  Ok(true)
}

fn key_outside_error(sink: &mut ReplySink<'_>) -> Result<bool> {
  sink.error_body(b"NOPERM key is outside the management admin store")?;
  Ok(true)
}

fn is_write_read_only(read_only: bool, name: &[u8]) -> bool {
  read_only && is_admin_store_write_cmd(name)
}

pub(crate) async fn exec_admin_store_cmd<B: KvClient + 'static>(
  store: &StoreHandle<B>,
  identity: Option<&ManagementIdentity>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  read_only: bool,
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  if !is_admin_store_cmd(name) {
    return Ok(false);
  }
  if is_write_read_only(read_only, name) {
    sink.error_body(b"ERR Write commands are not allowed from read-only scripts")?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"HGET") {
    let [key, field] = arg_li else {
      return arity_error(sink, name);
    };
    if !is_admin_hash_key(key) {
      return key_outside_error(sink);
    }
    let value = store.hget(key, field).await?;
    sink.bulk(value.as_deref())?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"HMGET") {
    let [key, field_li @ ..] = arg_li else {
      return arity_error(sink, name);
    };
    if field_li.is_empty() {
      return arity_error(sink, name);
    }
    if !is_admin_hash_key(key) {
      return key_outside_error(sink);
    }
    let row_li = store.hmget(key, field_li).await?;
    sink.array_len(row_li.len())?;
    for row in &row_li {
      sink.bulk(row.as_deref())?;
    }
    sink.end()?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"HSCAN") {
    return exec_admin_hscan(store, identity, arg_li, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HSET") {
    if arg_li.len() < 3 || (arg_li.len() - 1) % 2 != 0 {
      return arity_error(sink, name);
    }
    let key = &arg_li[0];
    if !is_admin_hash_key(key) {
      return key_outside_error(sink);
    }
    let (pair_slice, _) = arg_li[1..].as_chunks::<2>();
    let mut pair_li: Vec<KeyValue> = Vec::with_capacity(pair_slice.len());
    for [field, value] in pair_slice {
      pair_li.push((field.clone(), value.clone()));
    }
    let added = store.hset(key, &pair_li).await?;
    sink.integer(i64::try_from(added).unwrap_or(i64::MAX))?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"HSETNX") {
    let [key, field, value] = arg_li else {
      return arity_error(sink, name);
    };
    if !is_admin_hash_key(key) {
      return key_outside_error(sink);
    }
    let inserted = store.hsetnx(key, field, value).await?;
    sink.integer(i64::from(inserted))?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"HDEL") {
    let [key, field_li @ ..] = arg_li else {
      return arity_error(sink, name);
    };
    if field_li.is_empty() {
      return arity_error(sink, name);
    }
    if !is_admin_hash_key(key) {
      return key_outside_error(sink);
    }
    let removed = store.hdel(key, field_li).await?;
    sink.integer(i64::try_from(removed).unwrap_or(i64::MAX))?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"SISMEMBER") {
    let [key, member] = arg_li else {
      return arity_error(sink, name);
    };
    if !is_admin_set_key(key) {
      return key_outside_error(sink);
    }
    let present = store.sismember(key, member).await?;
    sink.integer(i64::from(present))?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"SMEMBERS") {
    let [key] = arg_li else {
      return arity_error(sink, name);
    };
    if !is_admin_set_key(key) {
      return key_outside_error(sink);
    }
    let member_li = store.smembers(key).await?;
    sink.bulk_li(member_li)?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"SINTER") {
    if arg_li.is_empty() {
      return arity_error(sink, name);
    }
    if arg_li.iter().any(|key| !is_admin_set_key(key)) {
      return key_outside_error(sink);
    }
    let member_li = store.sinter(arg_li).await?;
    sink.bulk_li(member_li)?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"SADD") {
    let [key, member_li @ ..] = arg_li else {
      return arity_error(sink, name);
    };
    if member_li.is_empty() {
      return arity_error(sink, name);
    }
    if !is_admin_set_key(key) {
      return key_outside_error(sink);
    }
    let added = store.sadd(key, member_li).await?;
    sink.integer(i64::try_from(added).unwrap_or(i64::MAX))?;
    return Ok(true);
  }
  let [key, member_li @ ..] = arg_li else {
    return arity_error(sink, name);
  };
  if member_li.is_empty() {
    return arity_error(sink, name);
  }
  if !is_admin_set_key(key) {
    return key_outside_error(sink);
  }
  let removed = store.srem(key, member_li).await?;
  sink.integer(i64::try_from(removed).unwrap_or(i64::MAX))?;
  Ok(true)
}

async fn exec_admin_hscan<B: KvClient + 'static>(
  store: &StoreHandle<B>,
  identity: Option<&ManagementIdentity>,
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let [key, raw_cursor, option_li @ ..] = arg_li else {
    return arity_error(sink, b"HSCAN");
  };
  if !is_admin_hash_key(key) {
    return key_outside_error(sink);
  }
  let Ok(key_text) = from_utf8(key) else {
    return key_outside_error(sink);
  };
  let mut count = 64_usize;
  let mut pattern = None;
  let mut no_value = false;
  let mut idx = 0;
  while let Some(option) = option_li.get(idx) {
    if option.eq_ignore_ascii_case(b"COUNT") {
      let Some(value) = option_li
        .get(idx + 1)
        .and_then(|raw| parse_nonzero_u64(raw))
        .and_then(|value| usize::try_from(value).ok())
      else {
        sink.error_body(b"ERR invalid scan count")?;
        return Ok(true);
      };
      count = value.min(1024);
      idx += 2;
    } else if option.eq_ignore_ascii_case(b"MATCH") {
      let Some(pat) = option_li.get(idx + 1) else {
        sink.error_body(b"ERR syntax error")?;
        return Ok(true);
      };
      pattern = Some(pat.clone());
      idx += 2;
    } else if option.eq_ignore_ascii_case(b"NOVALUES") {
      no_value = true;
      idx += 1;
    } else {
      sink.error_body(b"ERR syntax error")?;
      return Ok(true);
    }
  }
  let query = format!("admin:{key_text}");
  let cursor = match identity {
    Some(id) => {
      let Some(after) = decode_cursor(raw_cursor, id, &query) else {
        sink.error_body(b"ERR invalid or stale management cursor")?;
        return Ok(true);
      };
      hscan_cursor(after)
    }
    None => {
      if raw_cursor == b"0" {
        HScanCursor::start()
      } else {
        HScanCursor {
          field: Some(raw_cursor.to_vec()),
        }
      }
    }
  };
  let cfg = HScanCfg {
    pattern,
    ..hscan_cfg(count)
  };
  let page = store.hscan(key, &cursor, &cfg).await?;
  let next = match identity {
    Some(id) => next_hscan_cursor(
      id,
      &query,
      page
        .cursor
        .field
        .as_deref()
        .and_then(|field| from_utf8(field).ok().map(str::to_owned)),
    ),
    None => page.cursor.field.unwrap_or_else(|| b"0".to_vec()),
  };
  sink.array_len(2)?;
  sink.bulk(Some(&next))?;
  let row_len = page.pair_li.len() * if no_value { 1 } else { 2 };
  sink.array_len(row_len)?;
  for (field, value) in &page.pair_li {
    sink.bulk(Some(field))?;
    if !no_value {
      sink.bulk(Some(value))?;
    }
  }
  sink.end()?;
  sink.end()?;
  Ok(true)
}
