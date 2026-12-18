use std::{result::Result as StdResult, str::from_utf8};

use anydb_admin_core::TiKvAdminPlane;
use anydb_admin_proto::{
  parse_u64,
  usage::{
    DetailView, ManifestView, UsageAddr, View, parse_usage_key, resolve_total, resolve_user,
    user_listed,
  },
  usage_key,
};
use anydb_base::{JsonbDoc, JsonbValRef, TimeoutBudget, jsonb_set};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{put_err_code, put_err_msg};
use anydb_valkey_store::{HScanCfg, HScanCursor};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use itoa::Buffer;

use super::{DAY_MS, admin_hmget, admin_hscan, directory::push_json_string};
use crate::{ValkeyServer, error::Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum UsageDeny {
  Key,
  Query,
  Conflict,
  Invalid,
}

pub(super) struct UsageCtx {
  pub(super) org: u64,
}

/// Request parts of one management usage field scan.
pub(super) struct UsageScanReq<'a> {
  pub(super) ctx: UsageCtx,
  pub(super) key: &'a [u8],
  pub(super) cursor: &'a HScanCursor,
  pub(super) cfg: &'a HScanCfg,
  pub(super) no_value: bool,
  pub(super) user_view: bool,
}

struct ScanRow {
  field: Vec<u8>,
  value: Option<Vec<u8>>,
}

pub(super) struct ManifestDoc {
  name: String,
  pub(super) source: u64,
  usage_as_of: Option<u64>,
  pub(super) revision: Option<u64>,
  user_li: Vec<u64>,
}

impl ManifestDoc {
  pub(super) fn view(&self) -> ManifestView<'_> {
    ManifestView {
      name: &self.name,
      as_of_ms: self.usage_as_of,
      user_li: &self.user_li,
    }
  }

  /// Reject a confirmed snapshot whose UTC month is not the requested one.
  pub(super) fn check_month(&self, month: u32) -> StdResult<(), UsageDeny> {
    match self.usage_as_of {
      None => Ok(()),
      Some(as_of) if as_of_month_matches(as_of, month) => Ok(()),
      Some(_) => Err(UsageDeny::Invalid),
    }
  }
}

struct DetailDoc {
  usage_as_of: Option<u64>,
}

impl DetailDoc {
  fn view(&self) -> DetailView {
    DetailView {
      as_of_ms: self.usage_as_of,
    }
  }
}

pub(super) fn json_u64(val: JsonbValRef<'_>) -> Option<u64> {
  if let Some(num) = val.as_i64() {
    return u64::try_from(num).ok();
  }
  let mut text = String::new();
  val.write_json_string(&mut text);
  text.parse().ok()
}

/// UTC `YYYYMM` of one non-negative day count since 1970-01-01.
fn utc_month_of_days(days: i64) -> Option<u32> {
  let z = days.checked_add(719_468)?;
  let era = z.div_euclid(146_097);
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
  let year = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let month = mp + if mp < 10 { 3 } else { -9 };
  let year = year + i64::from(month <= 2);
  if !(1..=9999).contains(&year) {
    return None;
  }
  u32::try_from(year * 100 + month).ok()
}

/// Whether `as_of_ms` belongs to `month`, allowing the exclusive midnight
/// boundary of the following month to close the requested month.
pub(super) fn as_of_month_matches(as_of_ms: u64, month: u32) -> bool {
  if as_of_ms == 0 {
    return false;
  }
  let days = i64::try_from(as_of_ms / DAY_MS).ok();
  let Some(days) = days else {
    return false;
  };
  let same_day = utc_month_of_days(days) == Some(month);
  let boundary = as_of_ms.is_multiple_of(DAY_MS)
    && days
      .checked_sub(1)
      .and_then(utc_month_of_days)
      .is_some_and(|previous| previous == month);
  same_day || boundary
}

pub(super) fn parse_manifest(raw: &[u8]) -> Option<ManifestDoc> {
  let doc = JsonbDoc::from_json_bytes(raw).ok()?;
  let view = doc.as_ref();
  let name = view.get_key("name")?.as_str()?.to_owned();
  let source = json_u64(view.get_key("source")?)?;
  if source == 0 {
    return None;
  }
  let usage_as_of = match view.get_key("usage") {
    None => None,
    Some(val) if val.is_null() => None,
    Some(val) => Some(json_u64(val.as_container()?.get_key("as_of_ms")?)?),
  };
  let revision = match view.get_key("revision") {
    None => None,
    Some(val) if val.is_null() => None,
    Some(val) => Some(json_u64(val)?),
  };
  let user_li = match view.get_key("user_li") {
    None => Vec::new(),
    Some(val) => {
      let array = val.as_container()?;
      let len = array.array_len()?;
      let mut out = Vec::with_capacity(len);
      for idx in 0..len {
        out.push(json_u64(array.get_index_usize(idx)?)?);
      }
      out
    }
  };
  Some(ManifestDoc {
    name,
    source,
    usage_as_of,
    revision,
    user_li,
  })
}

fn parse_detail(raw: &[u8]) -> Option<DetailDoc> {
  let doc = JsonbDoc::from_json_bytes(raw).ok()?;
  let view = doc.as_ref();
  // The verified manifest owns the display name; a persisted detail with a
  // duplicate name is the removed legacy shape and must stay unreadable.
  if view.get_key("name").is_some() {
    return None;
  }
  let usage_as_of = match view.get_key("usage") {
    None => None,
    Some(val) if val.is_null() => None,
    Some(val) => Some(json_u64(val.as_container()?.get_key("as_of_ms")?)?),
  };
  Some(DetailDoc { usage_as_of })
}

fn rewrite_as_of(raw: &[u8], as_of: u64) -> Option<Vec<u8>> {
  let doc = JsonbDoc::from_json_bytes(raw).ok()?;
  let patch = JsonbDoc::from_json_str(Buffer::new().format(as_of)).ok()?;
  let patched = jsonb_set(doc.as_ref(), &["usage", "as_of_ms"], patch.as_ref(), false).ok()?;
  Some(patched.to_json_string().into_bytes())
}

fn pending_row(name: &str) -> Vec<u8> {
  let mut out = String::with_capacity(name.len() + 24);
  out.push_str("{\"name\":");
  push_json_string(name, &mut out);
  out.push_str(",\"usage\":null}");
  out.into_bytes()
}

pub(super) fn valid_field(field: &[u8]) -> bool {
  let Ok(text) = from_utf8(field) else {
    return false;
  };
  let Some((engine, db)) = text.split_once(':') else {
    return false;
  };
  !engine.is_empty() && !engine.contains(':') && parse_u64(db.as_bytes()).is_some()
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  pub(super) async fn read_usage_fields(
    &self,
    ctx: UsageCtx,
    key: &[u8],
    field_li: &[Vec<u8>],
  ) -> StdResult<Vec<Option<Vec<u8>>>, UsageDeny> {
    let addr =
      parse_usage_key(from_utf8(key).map_err(|_| UsageDeny::Key)?).ok_or(UsageDeny::Key)?;
    if addr.org != ctx.org || field_li.iter().any(|field| !valid_field(field)) {
      return Err(UsageDeny::Key);
    }
    let plane = TiKvAdminPlane::new(self.control_client().clone());
    let budget = TimeoutBudget::empty();
    let total_key = usage_key(addr.org, addr.month, None).ok_or(UsageDeny::Query)?;
    let manifest_raw_li = admin_hmget(&plane, total_key.as_bytes(), field_li, budget)
      .await
      .map_err(|_| UsageDeny::Invalid)?;
    if manifest_raw_li.len() != field_li.len() {
      return Err(UsageDeny::Invalid);
    }
    if addr.user.is_none() {
      let mut out = Vec::with_capacity(field_li.len());
      for raw in manifest_raw_li {
        let Some(raw) = raw else {
          out.push(None);
          continue;
        };
        let manifest = parse_manifest(&raw).ok_or(UsageDeny::Invalid)?;
        match resolve_total(Some(manifest.view())) {
          View::Missing => out.push(None),
          View::Invalid => return Err(UsageDeny::Invalid),
          View::Pending => out.push(Some(raw)),
          View::Confirmed(_) => {
            manifest.check_month(addr.month)?;
            out.push(Some(raw));
          }
          View::Conflict => return Err(UsageDeny::Conflict),
        }
      }
      return Ok(out);
    }
    let user = addr.user.ok_or(UsageDeny::Query)?;
    let mut out = vec![None; field_li.len()];
    let mut manifest_li: Vec<Option<ManifestDoc>> = Vec::with_capacity(field_li.len());
    let mut detail_pos = Vec::new();
    let mut detail_field = Vec::new();
    for (idx, raw) in manifest_raw_li.into_iter().enumerate() {
      let Some(raw) = raw else {
        manifest_li.push(None);
        continue;
      };
      let manifest = parse_manifest(&raw).ok_or(UsageDeny::Invalid)?;
      match resolve_total(Some(manifest.view())) {
        View::Missing => {}
        View::Invalid => return Err(UsageDeny::Invalid),
        View::Pending => out[idx] = Some(pending_row(&manifest.name)),
        View::Confirmed(_) => {
          manifest.check_month(addr.month)?;
          if user_listed(&manifest.view(), user) {
            detail_pos.push(idx);
            detail_field.push(field_li[idx].clone());
          }
        }
        View::Conflict => return Err(UsageDeny::Conflict),
      }
      manifest_li.push(Some(manifest));
    }
    if detail_pos.is_empty() {
      return Ok(out);
    }
    let user_key = usage_key(addr.org, addr.month, Some(user)).ok_or(UsageDeny::Query)?;
    let detail_raw_li = admin_hmget(&plane, user_key.as_bytes(), &detail_field, budget)
      .await
      .map_err(|_| UsageDeny::Invalid)?;
    if detail_raw_li.len() != detail_pos.len() {
      return Err(UsageDeny::Invalid);
    }
    for (pos, &idx) in detail_pos.iter().enumerate() {
      let manifest = manifest_li[idx].as_ref().ok_or(UsageDeny::Invalid)?;
      let raw = detail_raw_li[pos].as_deref().ok_or(UsageDeny::Conflict)?;
      let detail = parse_detail(raw).ok_or(UsageDeny::Invalid)?;
      match resolve_user(Some(manifest.view()), user, Some(detail.view())) {
        View::Confirmed(watermark) => {
          out[idx] = Some(rewrite_as_of(raw, watermark).ok_or(UsageDeny::Invalid)?);
        }
        View::Missing => {}
        View::Pending | View::Conflict => return Err(UsageDeny::Conflict),
        View::Invalid => return Err(UsageDeny::Invalid),
      }
    }
    Ok(out)
  }

  pub(super) async fn scan_usage_fields(
    &self,
    req: UsageScanReq<'_>,
  ) -> StdResult<(Option<String>, Vec<Vec<u8>>), UsageDeny> {
    let UsageScanReq {
      ctx,
      key,
      cursor,
      cfg,
      no_value,
      user_view,
    } = req;
    let addr: UsageAddr =
      parse_usage_key(from_utf8(key).map_err(|_| UsageDeny::Key)?).ok_or(UsageDeny::Key)?;
    if addr.org != ctx.org {
      return Err(UsageDeny::Key);
    }
    let plane = TiKvAdminPlane::new(self.control_client().clone());
    let budget = TimeoutBudget::empty();
    let total_key = usage_key(addr.org, addr.month, None).ok_or(UsageDeny::Query)?;
    let page = admin_hscan(&plane, total_key.as_bytes(), cursor, cfg, budget)
      .await
      .map_err(|_| UsageDeny::Invalid)?;
    let next = page
      .cursor
      .field
      .as_deref()
      .and_then(|field| from_utf8(field).ok().map(str::to_owned));
    let mut value_li = Vec::new();
    if !user_view {
      for (field, value) in page.pair_li {
        if !valid_field(&field) {
          return Err(UsageDeny::Key);
        }
        let manifest = parse_manifest(&value).ok_or(UsageDeny::Invalid)?;
        match resolve_total(Some(manifest.view())) {
          View::Invalid => return Err(UsageDeny::Invalid),
          View::Conflict => return Err(UsageDeny::Conflict),
          View::Missing | View::Pending => {
            value_li.push(field);
            if !no_value {
              value_li.push(value);
            }
          }
          View::Confirmed(_) => {
            manifest.check_month(addr.month)?;
            value_li.push(field);
            if !no_value {
              value_li.push(value);
            }
          }
        }
      }
    } else {
      let user = addr.user.ok_or(UsageDeny::Query)?;
      let mut resolved: Vec<ScanRow> = Vec::new();
      let mut detail_pos = Vec::new();
      let mut detail_field = Vec::new();
      let mut detail_manifest = Vec::new();
      for (field, value) in page.pair_li {
        if !valid_field(&field) {
          return Err(UsageDeny::Key);
        }
        let manifest = parse_manifest(&value).ok_or(UsageDeny::Invalid)?;
        match resolve_total(Some(manifest.view())) {
          View::Missing => continue,
          View::Invalid => return Err(UsageDeny::Invalid),
          View::Pending => resolved.push(ScanRow {
            field,
            value: Some(pending_row(&manifest.name)),
          }),
          View::Confirmed(_) => {
            manifest.check_month(addr.month)?;
            if user_listed(&manifest.view(), user) {
              detail_pos.push(resolved.len());
              detail_field.push(field.clone());
              resolved.push(ScanRow { field, value: None });
              detail_manifest.push(manifest);
            }
          }
          View::Conflict => return Err(UsageDeny::Conflict),
        }
      }
      if !detail_pos.is_empty() {
        let user_key = usage_key(addr.org, addr.month, Some(user)).ok_or(UsageDeny::Query)?;
        let detail_raw_li = admin_hmget(&plane, user_key.as_bytes(), &detail_field, budget)
          .await
          .map_err(|_| UsageDeny::Invalid)?;
        if detail_raw_li.len() != detail_pos.len() {
          return Err(UsageDeny::Invalid);
        }
        for (pos, raw) in detail_raw_li.iter().enumerate() {
          let field_idx = detail_pos[pos];
          let manifest = detail_manifest.get(pos).ok_or(UsageDeny::Invalid)?;
          let raw = raw.as_deref().ok_or(UsageDeny::Conflict)?;
          let detail = parse_detail(raw).ok_or(UsageDeny::Invalid)?;
          match resolve_user(Some(manifest.view()), user, Some(detail.view())) {
            View::Confirmed(watermark) => {
              resolved[field_idx].value =
                Some(rewrite_as_of(raw, watermark).ok_or(UsageDeny::Invalid)?);
            }
            View::Missing | View::Invalid | View::Pending | View::Conflict => {
              return Err(UsageDeny::Conflict);
            }
          }
        }
      }
      for row in resolved {
        value_li.push(row.field);
        if !no_value {
          value_li.push(row.value.ok_or(UsageDeny::Conflict)?);
        }
      }
    }
    Ok((next, value_li))
  }
}

pub(super) fn put_usage_error(out: &mut LocalBufMut, err: UsageDeny) -> Result<()> {
  match err {
    UsageDeny::Key => put_err_code(
      out,
      b"NOPERM",
      b"usage key is outside the authenticated organization view",
    )?,
    UsageDeny::Query => put_err_msg(out, b"invalid usage query")?,
    UsageDeny::Conflict => put_err_code(
      out,
      b"CONFLICT",
      b"usage detail conflicts with its confirmed manifest",
    )?,
    UsageDeny::Invalid => put_err_code(out, b"ECORRUPT", b"invalid usage manifest")?,
  }
  Ok(())
}
