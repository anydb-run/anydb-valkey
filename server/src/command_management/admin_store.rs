use core::{result::Result as CoreResult, str::from_utf8};
use std::collections::BTreeSet;

type KeyValPair = (Vec<u8>, Vec<u8>);

use anydb_admin_core::{
  TiKvAdminPlane,
  key::{
    bill_key, bill_prefix, frozen_key, frozen_prefix, group_key, group_org_key, group_org_prefix,
    group_prefix, group_user_key, group_user_prefix, parse_bill_key as parse_sys_bill_key,
    parse_frozen_key, parse_group_key, parse_group_org_key, parse_group_user_key,
    parse_payment_key as parse_sys_payment_key, parse_usage_detail_key, parse_usage_manifest_key,
    payment_key, payment_prefix, prefix_range, scan_range_from, usage_detail_key, usage_detail_prefix,
    usage_manifest_key, usage_manifest_prefix,
  },
};
use anydb_admin_proto::{
  bill::{parse_bill_key, parse_payment_key},
  group::{GROUP_KEY, parse_group},
  parse_nonzero_u64, parse_u64,
  usage::parse_usage_key,
};
use anydb_base::{TimeoutBudget, glob_match};
use anydb_kv::KvClient;
use anydb_valkey_store::{HScanCfg, HScanCursor, HScanPage};
use itoa::Buffer;

use super::{
  ManagementIdentity,
  cursor::decode_cursor,
  scan::{hscan_cfg, hscan_cursor, next_hscan_cursor},
};
use crate::{error::Result, reply::ReplySink};

const FROZEN_KEY: &str = "account:frozen";

#[derive(Clone, Copy)]
enum AdminHashKey {
  Group,
  Frozen,
  UsageManifest { org: u64, month: u32 },
  UsageDetail { org: u64, month: u32, user: u64 },
  Bill { org: u64, month: u32 },
  Payment { org: u64, month: u32 },
}

#[derive(Clone, Copy)]
enum AdminSetKey {
  OrgGroup { org: u64 },
  UserGroup { org: u64, user: u64 },
}

fn parse_admin_hash_key(raw: &[u8]) -> Option<AdminHashKey> {
  let key = from_utf8(raw).ok()?;
  if key == GROUP_KEY {
    return Some(AdminHashKey::Group);
  }
  if key == FROZEN_KEY {
    return Some(AdminHashKey::Frozen);
  }
  if let Some(addr) = parse_usage_key(key) {
    return Some(match addr.user {
      Some(user) => AdminHashKey::UsageDetail {
        org: addr.org,
        month: addr.month,
        user,
      },
      None => AdminHashKey::UsageManifest {
        org: addr.org,
        month: addr.month,
      },
    });
  }
  if let Some(addr) = parse_bill_key(key) {
    return Some(AdminHashKey::Bill {
      org: addr.org,
      month: addr.month,
    });
  }
  if let Some(addr) = parse_payment_key(key) {
    return Some(AdminHashKey::Payment {
      org: addr.org,
      month: addr.month,
    });
  }
  None
}

fn parse_admin_set_key(raw: &[u8]) -> Option<AdminSetKey> {
  let key = from_utf8(raw).ok()?;
  if let Some(org_raw) = key.strip_prefix("cpu:org:") {
    let org = parse_u64(org_raw.as_bytes())?;
    return Some(AdminSetKey::OrgGroup { org });
  }
  if let Some(rest) = key.strip_prefix("cpu:user:")
    && let Some((org_raw, user_raw)) = rest.split_once(':')
    && !user_raw.contains(':')
  {
    let org = parse_u64(org_raw.as_bytes())?;
    let user = parse_u64(user_raw.as_bytes())?;
    return Some(AdminSetKey::UserGroup { org, user });
  }
  None
}

impl AdminHashKey {
  fn prefix(self) -> Vec<u8> {
    match self {
      Self::Group => group_prefix(),
      Self::Frozen => frozen_prefix(),
      Self::UsageManifest { org, month } => usage_manifest_prefix(org, month),
      Self::UsageDetail { org, month, user } => usage_detail_prefix(org, month, user),
      Self::Bill { org, month } => bill_prefix(org, month),
      Self::Payment { org, month } => payment_prefix(org, month),
    }
  }

  fn kv_key(self, field: &[u8]) -> Option<Vec<u8>> {
    match self {
      Self::Group => Some(group_key(parse_group(field)?)),
      Self::Frozen => {
        let login = from_utf8(field).ok()?;
        if login.is_empty() || login.len() > 512 {
          return None;
        }
        Some(frozen_key(login))
      }
      Self::UsageManifest { org, month } => {
        if field.is_empty() {
          return None;
        }
        Some(usage_manifest_key(org, month, field))
      }
      Self::UsageDetail { org, month, user } => {
        if field.is_empty() {
          return None;
        }
        Some(usage_detail_key(org, month, user, field))
      }
      Self::Bill { org, month } => {
        if field.is_empty() {
          return None;
        }
        Some(bill_key(org, month, field))
      }
      Self::Payment { org, month } => {
        let tx = from_utf8(field).ok()?;
        if tx.is_empty() {
          return None;
        }
        Some(payment_key(org, month, tx))
      }
    }
  }

  fn cursor_suffix(self, field: &[u8]) -> Option<Vec<u8>> {
    match self {
      Self::Group => Some(parse_group(field)?.to_be_bytes().to_vec()),
      Self::Frozen => {
        let _ = from_utf8(field).ok()?;
        Some(field.to_vec())
      }
      Self::UsageManifest { .. }
      | Self::UsageDetail { .. }
      | Self::Bill { .. }
      | Self::Payment { .. } => Some(field.to_vec()),
    }
  }

  fn encode_val(self, wire_val: &[u8]) -> CoreResult<Vec<u8>, &'static [u8]> {
    match self {
      Self::Group => {
        let Some(cpu_ms) = parse_group(wire_val) else {
          return Err(b"ERR value is not an integer or out of range");
        };
        Ok(cpu_ms.to_be_bytes().to_vec())
      }
      Self::Frozen => {
        let Some(org_id) = parse_nonzero_u64(wire_val) else {
          return Err(b"ERR value is not a positive integer");
        };
        Ok(org_id.to_be_bytes().to_vec())
      }
      Self::UsageManifest { .. }
      | Self::UsageDetail { .. }
      | Self::Bill { .. }
      | Self::Payment { .. } => Ok(wire_val.to_vec()),
    }
  }

  fn decode_pair(self, key: &[u8], raw_val: Vec<u8>) -> Option<KeyValPair> {
    match self {
      Self::Group => {
        let group_id = parse_group_key(key)?;
        let cpu_buf: [u8; 4] = raw_val.as_slice().try_into().ok()?;
        let cpu_ms = u32::from_be_bytes(cpu_buf);
        let mut f_buf = Buffer::new();
        let mut v_buf = Buffer::new();
        Some((
          f_buf.format(group_id).as_bytes().to_vec(),
          v_buf.format(cpu_ms).as_bytes().to_vec(),
        ))
      }
      Self::Frozen => {
        let login = parse_frozen_key(key)?;
        let org_buf: [u8; 8] = raw_val.as_slice().try_into().ok()?;
        let org_id = u64::from_be_bytes(org_buf);
        let mut v_buf = Buffer::new();
        Some((
          login.as_bytes().to_vec(),
          v_buf.format(org_id).as_bytes().to_vec(),
        ))
      }
      Self::UsageManifest { .. } => {
        let part = parse_usage_manifest_key(key)?;
        Some((part.field.to_vec(), raw_val))
      }
      Self::UsageDetail { .. } => {
        let part = parse_usage_detail_key(key)?;
        Some((part.field.to_vec(), raw_val))
      }
      Self::Bill { .. } => {
        let part = parse_sys_bill_key(key)?;
        Some((part.field.to_vec(), raw_val))
      }
      Self::Payment { .. } => {
        let (_, _, tx) = parse_sys_payment_key(key)?;
        Some((tx.as_bytes().to_vec(), raw_val))
      }
    }
  }

  fn decode_val(self, raw_val: Vec<u8>) -> Option<Vec<u8>> {
    match self {
      Self::Group => {
        let cpu_buf: [u8; 4] = raw_val.as_slice().try_into().ok()?;
        let cpu_ms = u32::from_be_bytes(cpu_buf);
        let mut buf = Buffer::new();
        Some(buf.format(cpu_ms).as_bytes().to_vec())
      }
      Self::Frozen => {
        let org_buf: [u8; 8] = raw_val.as_slice().try_into().ok()?;
        let org_id = u64::from_be_bytes(org_buf);
        let mut buf = Buffer::new();
        Some(buf.format(org_id).as_bytes().to_vec())
      }
      Self::UsageManifest { .. }
      | Self::UsageDetail { .. }
      | Self::Bill { .. }
      | Self::Payment { .. } => Some(raw_val),
    }
  }
}

impl AdminSetKey {
  fn prefix(self) -> Vec<u8> {
    match self {
      Self::OrgGroup { org } => group_org_prefix(org),
      Self::UserGroup { org, user } => group_user_prefix(org, user),
    }
  }

  fn kv_key(self, member: &[u8]) -> Option<Vec<u8>> {
    let group_id = parse_group(member)?;
    Some(match self {
      Self::OrgGroup { org } => group_org_key(org, group_id),
      Self::UserGroup { org, user } => group_user_key(org, user, group_id),
    })
  }

  fn parse_group_from_key(self, key: &[u8]) -> Option<u32> {
    match self {
      Self::OrgGroup { .. } => parse_group_org_key(key).map(|(_, group_id)| group_id),
      Self::UserGroup { .. } => parse_group_user_key(key).map(|(_, _, group_id)| group_id),
    }
  }
}

pub(crate) fn is_admin_hash_key(raw: &[u8]) -> bool {
  parse_admin_hash_key(raw).is_some()
}

pub(crate) fn is_admin_set_key(raw: &[u8]) -> bool {
  parse_admin_set_key(raw).is_some()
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

/// Reads multiple hash fields from `<prefix>_sys` at a single snapshot.
pub(crate) async fn admin_hmget<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  key: &[u8],
  field_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> Result<Vec<Option<Vec<u8>>>> {
  let ts = plane.control().tso().await?;
  admin_hmget_at(plane, key, field_li, ts, budget).await
}

/// Reads multiple hash fields from `<prefix>_sys` at snapshot timestamp `ts`.
pub(crate) async fn admin_hmget_at<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  key: &[u8],
  field_li: &[Vec<u8>],
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Vec<Option<Vec<u8>>>> {
  let Some(hash) = parse_admin_hash_key(key) else {
    return Ok(vec![None; field_li.len()]);
  };
  let mut out = vec![None; field_li.len()];
  let mut valid_pos_li = Vec::with_capacity(field_li.len());
  let mut kv_key_li = Vec::with_capacity(field_li.len());
  for (idx, field) in field_li.iter().enumerate() {
    if let Some(kv_key) = hash.kv_key(field) {
      valid_pos_li.push(idx);
      kv_key_li.push(kv_key);
    }
  }
  if kv_key_li.is_empty() {
    return Ok(out);
  }
  let raw_li = plane.batch_get_at(kv_key_li, ts, budget).await?;
  for (pos, raw_opt) in valid_pos_li.into_iter().zip(raw_li) {
    if let Some(raw) = raw_opt {
      out[pos] = hash.decode_val(raw);
    }
  }
  Ok(out)
}

/// Scans one admin hash key inside `<prefix>_sys` using cursor and optional glob pattern.
pub(crate) async fn admin_hscan<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  key: &[u8],
  cursor: &HScanCursor,
  cfg: &HScanCfg,
  budget: TimeoutBudget,
) -> Result<HScanPage> {
  let Some(hash) = parse_admin_hash_key(key) else {
    return Ok(HScanPage::default());
  };
  let count = cfg.count.clamp(1, 1024);
  let prefix = hash.prefix();
  let mut suffix = cursor
    .field
    .as_deref()
    .and_then(|field| hash.cursor_suffix(field));
  let mut pair_li = Vec::with_capacity(count + 1);
  let chunk_limit = u32::try_from(count + 1).unwrap_or(u32::MAX);
  let ts = plane.control().tso().await?;

  loop {
    let range = scan_range_from(&prefix, suffix.as_deref());
    let raw_pair_li = plane.scan_range_at(range, chunk_limit, ts, budget).await?;
    if raw_pair_li.is_empty() {
      break;
    }
    let exhausted = raw_pair_li.len() < chunk_limit as usize;
    let mut last_suffix = None;
    for (row_key, raw_val) in raw_pair_li {
      last_suffix = Some(row_key[prefix.len()..].to_vec());
      let Some((field, val)) = hash.decode_pair(&row_key, raw_val) else {
        continue;
      };
      if let Some(pat) = cfg.pattern.as_deref()
        && !glob_match(pat, &field)
      {
        continue;
      }
      pair_li.push((field, val));
      if pair_li.len() > count {
        break;
      }
    }
    if pair_li.len() > count || exhausted {
      break;
    }
    suffix = last_suffix;
  }

  let has_more = pair_li.len() > count;
  pair_li.truncate(count);
  let next_field = if has_more {
    pair_li.last().map(|(field, _)| field.clone())
  } else {
    None
  };
  Ok(HScanPage {
    cursor: HScanCursor { field: next_field },
    pair_li,
  })
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn exec_admin_store_cmd<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: Option<&ManagementIdentity>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  read_only: bool,
  budget: TimeoutBudget,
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
    let Some(hash) = parse_admin_hash_key(key) else {
      return key_outside_error(sink);
    };
    let val = match hash.kv_key(field) {
      Some(kv_key) => plane
        .get_one(kv_key, budget)
        .await?
        .and_then(|raw| hash.decode_val(raw)),
      None => None,
    };
    sink.bulk(val.as_deref())?;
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
    let row_li = admin_hmget(plane, key, field_li, budget).await?;
    sink.array_len(row_li.len())?;
    for row in &row_li {
      sink.bulk(row.as_deref())?;
    }
    sink.end()?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"HSCAN") {
    return exec_admin_hscan(plane, identity, arg_li, budget, sink).await;
  }
  if name.eq_ignore_ascii_case(b"HSET") {
    if arg_li.len() < 3 || (arg_li.len() - 1) % 2 != 0 {
      return arity_error(sink, name);
    }
    let key = &arg_li[0];
    let Some(hash) = parse_admin_hash_key(key) else {
      return key_outside_error(sink);
    };
    let (pair_slice, _) = arg_li[1..].as_chunks::<2>();
    let mut kv_key_li = Vec::with_capacity(pair_slice.len());
    let mut val_li = Vec::with_capacity(pair_slice.len());
    for [field, wire_val] in pair_slice {
      let Some(kv_key) = hash.kv_key(field) else {
        sink.error_body(b"ERR invalid admin hash field")?;
        return Ok(true);
      };
      let encoded = match hash.encode_val(wire_val) {
        Ok(val) => val,
        Err(err) => {
          sink.error_body(err)?;
          return Ok(true);
        }
      };
      kv_key_li.push(kv_key);
      val_li.push(encoded);
    }
    let mut txn = plane.begin_optimistic(budget).await?;
    let existing_li = txn.batch_get(&kv_key_li).await?;
    let mut added = 0_i64;
    for ((kv_key, encoded), existing) in kv_key_li.iter().zip(&val_li).zip(existing_li) {
      if existing.is_none() {
        added += 1;
      }
      txn.put(kv_key, encoded)?;
    }
    txn.commit().await?;
    sink.integer(added)?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"HSETNX") {
    let [key, field, wire_val] = arg_li else {
      return arity_error(sink, name);
    };
    let Some(hash) = parse_admin_hash_key(key) else {
      return key_outside_error(sink);
    };
    let Some(kv_key) = hash.kv_key(field) else {
      sink.error_body(b"ERR invalid admin hash field")?;
      return Ok(true);
    };
    let encoded = match hash.encode_val(wire_val) {
      Ok(val) => val,
      Err(err) => {
        sink.error_body(err)?;
        return Ok(true);
      }
    };
    let mut txn = plane.begin_optimistic(budget).await?;
    if txn.get(&kv_key).await?.is_some() {
      txn.rollback().await?;
      sink.integer(0)?;
      return Ok(true);
    }
    txn.put(&kv_key, &encoded)?;
    txn.commit().await?;
    sink.integer(1)?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"HDEL") {
    let [key, field_li @ ..] = arg_li else {
      return arity_error(sink, name);
    };
    if field_li.is_empty() {
      return arity_error(sink, name);
    }
    let Some(hash) = parse_admin_hash_key(key) else {
      return key_outside_error(sink);
    };
    let mut kv_key_li = Vec::with_capacity(field_li.len());
    for field in field_li {
      if let Some(kv_key) = hash.kv_key(field) {
        kv_key_li.push(kv_key);
      }
    }
    if kv_key_li.is_empty() {
      sink.integer(0)?;
      return Ok(true);
    }
    let mut txn = plane.begin_optimistic(budget).await?;
    let existing_li = txn.batch_get(&kv_key_li).await?;
    let mut removed = 0_i64;
    for (kv_key, existing) in kv_key_li.iter().zip(existing_li) {
      if existing.is_some() {
        removed += 1;
        txn.delete(kv_key)?;
      }
    }
    if removed == 0 {
      txn.rollback().await?;
    } else {
      txn.commit().await?;
    }
    sink.integer(removed)?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"SISMEMBER") {
    let [key, member] = arg_li else {
      return arity_error(sink, name);
    };
    let Some(set) = parse_admin_set_key(key) else {
      return key_outside_error(sink);
    };
    let present = match set.kv_key(member) {
      Some(kv_key) => plane.get_one(kv_key, budget).await?.is_some(),
      None => false,
    };
    sink.integer(i64::from(present))?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"SMEMBERS") {
    let [key] = arg_li else {
      return arity_error(sink, name);
    };
    let Some(set) = parse_admin_set_key(key) else {
      return key_outside_error(sink);
    };
    let pair_li = plane
      .scan_range(prefix_range(set.prefix()), u32::MAX, budget)
      .await?;
    let mut member_li = Vec::with_capacity(pair_li.len());
    for (row_key, _) in pair_li {
      if let Some(group_id) = set.parse_group_from_key(&row_key) {
        let mut buf = Buffer::new();
        member_li.push(buf.format(group_id).as_bytes().to_vec());
      }
    }
    sink.bulk_li(member_li)?;
    return Ok(true);
  }
  if name.eq_ignore_ascii_case(b"SINTER") {
    if arg_li.is_empty() {
      return arity_error(sink, name);
    }
    let mut set_li = Vec::with_capacity(arg_li.len());
    for raw in arg_li {
      let Some(set) = parse_admin_set_key(raw) else {
        return key_outside_error(sink);
      };
      set_li.push(set);
    }
    let ts = plane.control().tso().await?;
    let mut iter = set_li.into_iter();
    let first = iter.next().expect("non-empty set list");
    let first_pairs = plane
      .scan_range_at(prefix_range(first.prefix()), u32::MAX, ts, budget)
      .await?;
    let mut common: BTreeSet<u32> = first_pairs
      .iter()
      .filter_map(|(k, _)| first.parse_group_from_key(k))
      .collect();
    for set in iter {
      if common.is_empty() {
        break;
      }
      let next_pairs = plane
        .scan_range_at(prefix_range(set.prefix()), u32::MAX, ts, budget)
        .await?;
      let next_set: BTreeSet<u32> = next_pairs
        .iter()
        .filter_map(|(k, _)| set.parse_group_from_key(k))
        .collect();
      common.retain(|group_id| next_set.contains(group_id));
    }
    let member_li: Vec<Vec<u8>> = common
      .into_iter()
      .map(|group_id| {
        let mut buf = Buffer::new();
        buf.format(group_id).as_bytes().to_vec()
      })
      .collect();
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
    let Some(set) = parse_admin_set_key(key) else {
      return key_outside_error(sink);
    };
    let mut kv_key_li = Vec::with_capacity(member_li.len());
    for member in member_li {
      let Some(kv_key) = set.kv_key(member) else {
        sink.error_body(b"ERR invalid group ID")?;
        return Ok(true);
      };
      kv_key_li.push(kv_key);
    }
    let mut txn = plane.begin_optimistic(budget).await?;
    let existing_li = txn.batch_get(&kv_key_li).await?;
    let mut added = 0_i64;
    for (kv_key, existing) in kv_key_li.iter().zip(existing_li) {
      if existing.is_none() {
        added += 1;
        txn.put(kv_key, &[1])?;
      }
    }
    if added == 0 {
      txn.rollback().await?;
    } else {
      txn.commit().await?;
    }
    sink.integer(added)?;
    return Ok(true);
  }
  let [key, member_li @ ..] = arg_li else {
    return arity_error(sink, name);
  };
  if member_li.is_empty() {
    return arity_error(sink, name);
  }
  let Some(set) = parse_admin_set_key(key) else {
    return key_outside_error(sink);
  };
  let mut kv_key_li = Vec::with_capacity(member_li.len());
  for member in member_li {
    if let Some(kv_key) = set.kv_key(member) {
      kv_key_li.push(kv_key);
    }
  }
  if kv_key_li.is_empty() {
    sink.integer(0)?;
    return Ok(true);
  }
  let mut txn = plane.begin_optimistic(budget).await?;
  let existing_li = txn.batch_get(&kv_key_li).await?;
  let mut removed = 0_i64;
  for (kv_key, existing) in kv_key_li.iter().zip(existing_li) {
    if existing.is_some() {
      removed += 1;
      txn.delete(kv_key)?;
    }
  }
  if removed == 0 {
    txn.rollback().await?;
  } else {
    txn.commit().await?;
  }
  sink.integer(removed)?;
  Ok(true)
}

async fn exec_admin_hscan<B: KvClient + Clone + 'static>(
  plane: &TiKvAdminPlane<B>,
  identity: Option<&ManagementIdentity>,
  arg_li: &[Vec<u8>],
  budget: TimeoutBudget,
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
  let page = admin_hscan(plane, key, &cursor, &cfg, budget).await?;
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
