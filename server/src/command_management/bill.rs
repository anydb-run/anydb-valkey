use std::{result::Result as StdResult, str::from_utf8};

use anydb_admin_core::TiKvAdminPlane;
use anydb_admin_proto::{
  bill::{
    BILL_FIELD_LI, BillAddr, BillRow, MONEY_FIELD_LI, MoneyView, PAYMENT_FIELD_LI,
    USER_BILL_FIELD_LI, UserBillView, check_bill, check_payment, parse_bill_key, parse_payment_key,
    valid_transaction,
  },
  usage::{View, resolve_total},
  usage_key,
};
use anydb_base::{JsonbContainer, JsonbDoc, TimeoutBudget};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{put_err_code, put_err_msg};
use anydb_valkey_store::{HScanCfg, HScanCursor};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;

use super::{
  READ_BATCH, admin_hmget, admin_hscan,
  usage::{UsageCtx, UsageDeny, as_of_month_matches, json_u64, parse_manifest, valid_field},
};
use crate::{ValkeyServer, error::Result};

struct BillRef {
  usage_as_of: u64,
  usage_org: u64,
  usage_month: u32,
  usage_source: u64,
  usage_revision: u64,
}

fn known_fields(container: JsonbContainer<'_>, allowed: &[&str]) -> Option<()> {
  let len = container.object_len()?;
  for idx in 0..len {
    let (key, _) = container.object_pair(idx)?;
    if !allowed.contains(&key) {
      return None;
    }
  }
  Some(())
}

fn optional_string<'a>(view: JsonbContainer<'a>, name: &str) -> Option<Option<&'a str>> {
  match view.get_key(name) {
    None => Some(None),
    Some(val) if val.is_null() => Some(None),
    Some(val) => Some(Some(val.as_str()?)),
  }
}

fn parse_money<'a>(view: JsonbContainer<'a>, name: &str) -> Option<Option<MoneyView<'a>>> {
  match view.get_key(name) {
    None => Some(None),
    Some(val) if val.is_null() => Some(None),
    Some(val) => {
      let money = val.as_container()?;
      known_fields(money, &MONEY_FIELD_LI)?;
      Some(Some(MoneyView {
        currency: money.get_key("currency")?.as_str()?,
        amount: money.get_key("amount")?.as_str()?,
      }))
    }
  }
}

fn parse_user_detail<'a>(view: JsonbContainer<'a>) -> Option<Vec<UserBillView<'a>>> {
  let Some(val) = view.get_key("user_detail") else {
    return Some(Vec::new());
  };
  let array = val.as_container()?;
  let len = array.array_len()?;
  let mut out = Vec::with_capacity(len);
  for idx in 0..len {
    let item = array.get_index_usize(idx)?.as_container()?;
    known_fields(item, &USER_BILL_FIELD_LI)?;
    out.push(UserBillView {
      user: json_u64(item.get_key("user")?)?,
      currency: item.get_key("currency")?.as_str()?,
      amount: item.get_key("amount")?.as_str()?,
    });
  }
  Some(out)
}

fn parse_bill_ref(raw: &[u8]) -> Option<BillRef> {
  let doc = JsonbDoc::from_json_bytes(raw).ok()?;
  let view = doc.as_ref().container();
  known_fields(view, &BILL_FIELD_LI)?;
  let status = view.get_key("status")?.as_str()?;
  let settlement_version = json_u64(view.get_key("settlement_version")?)?;
  let usage_as_of = json_u64(view.get_key("usage_as_of_ms")?)?;
  let version = view.get_key("usage_version")?.as_container()?;
  let usage_source = json_u64(version.get_key("source")?)?;
  let usage_org = json_u64(version.get_key("org")?)?;
  let usage_month = u32::try_from(json_u64(version.get_key("month")?)?).ok()?;
  let version_as_of = json_u64(version.get_key("as_of_ms")?)?;
  let usage_revision = json_u64(version.get_key("revision")?)?;
  let currency = optional_string(view, "currency")?;
  let amount = optional_string(view, "amount")?;
  let user_detail = parse_user_detail(view)?;
  let upstream = parse_money(view, "upstream")?;
  let downstream = parse_money(view, "downstream")?;
  let row = BillRow {
    status,
    usage_as_of_ms: usage_as_of,
    usage_source,
    usage_org,
    usage_month,
    usage_version_as_of_ms: version_as_of,
    usage_revision,
    settlement_version,
    currency,
    amount,
    user_detail: &user_detail,
    upstream,
    downstream,
  };
  if !check_bill(&row) {
    return None;
  }
  Some(BillRef {
    usage_as_of,
    usage_org,
    usage_month,
    usage_source,
    usage_revision,
  })
}

fn parse_payment(raw: &[u8]) -> Option<String> {
  let doc = JsonbDoc::from_json_bytes(raw).ok()?;
  let view = doc.as_ref().container();
  known_fields(view, &PAYMENT_FIELD_LI)?;
  let transaction = view.get_key("transaction")?.as_str()?;
  let currency = view.get_key("currency")?.as_str()?;
  let amount = view.get_key("amount")?.as_str()?;
  if !check_payment(transaction, currency, amount) {
    return None;
  }
  Some(transaction.to_owned())
}

fn valid_payment_field(field: &[u8]) -> bool {
  from_utf8(field).ok().is_some_and(valid_transaction)
}

fn validate_bill_ref(
  bill: &BillRef,
  manifest_raw: Option<&[u8]>,
  addr: BillAddr,
) -> StdResult<(), UsageDeny> {
  let raw = manifest_raw.ok_or(UsageDeny::Invalid)?;
  let manifest = parse_manifest(raw).ok_or(UsageDeny::Invalid)?;
  manifest.check_month(addr.month)?;
  let View::Confirmed(as_of) = resolve_total(Some(manifest.view())) else {
    return Err(UsageDeny::Invalid);
  };
  if bill.usage_org != addr.org
    || bill.usage_month != addr.month
    || bill.usage_source != manifest.source
    || bill.usage_as_of > as_of
    || !as_of_month_matches(bill.usage_as_of, addr.month)
  {
    return Err(UsageDeny::Invalid);
  }
  if manifest
    .revision
    .is_some_and(|revision| bill.usage_revision > revision)
  {
    return Err(UsageDeny::Invalid);
  }
  Ok(())
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  pub(super) async fn read_bill_fields(
    &self,
    ctx: UsageCtx,
    key: &[u8],
    field_li: &[Vec<u8>],
  ) -> StdResult<Vec<Option<Vec<u8>>>, UsageDeny> {
    let addr = parse_bill_key(from_utf8(key).map_err(|_| UsageDeny::Key)?).ok_or(UsageDeny::Key)?;
    if addr.org != ctx.org || field_li.iter().any(|field| !valid_field(field)) {
      return Err(UsageDeny::Key);
    }
    let plane = TiKvAdminPlane::new(self.control_client().clone());
    let budget = TimeoutBudget::empty();
    let raw_li = admin_hmget(&plane, key, field_li, budget)
      .await
      .map_err(|_| UsageDeny::Invalid)?;
    if raw_li.len() != field_li.len() {
      return Err(UsageDeny::Invalid);
    }
    let present: Vec<usize> = raw_li
      .iter()
      .enumerate()
      .filter_map(|(idx, value)| value.is_some().then_some(idx))
      .collect();
    if present.is_empty() {
      return Ok(raw_li);
    }
    let present_field: Vec<Vec<u8>> = present.iter().map(|&idx| field_li[idx].clone()).collect();
    let total_key = usage_key(addr.org, addr.month, None).ok_or(UsageDeny::Query)?;
    let usage_raw_li = admin_hmget(&plane, total_key.as_bytes(), &present_field, budget)
      .await
      .map_err(|_| UsageDeny::Invalid)?;
    if usage_raw_li.len() != present.len() {
      return Err(UsageDeny::Invalid);
    }
    for (pos, &idx) in present.iter().enumerate() {
      let raw = raw_li[idx].as_deref().ok_or(UsageDeny::Invalid)?;
      let bill = parse_bill_ref(raw).ok_or(UsageDeny::Invalid)?;
      validate_bill_ref(&bill, usage_raw_li[pos].as_deref(), addr)?;
    }
    Ok(raw_li)
  }

  pub(super) async fn scan_bill_fields(
    &self,
    ctx: UsageCtx,
    key: &[u8],
    cursor: &HScanCursor,
    cfg: &HScanCfg,
    no_value: bool,
  ) -> StdResult<(Option<String>, Vec<Vec<u8>>), UsageDeny> {
    let addr = parse_bill_key(from_utf8(key).map_err(|_| UsageDeny::Key)?).ok_or(UsageDeny::Key)?;
    if addr.org != ctx.org {
      return Err(UsageDeny::Key);
    }
    let plane = TiKvAdminPlane::new(self.control_client().clone());
    let budget = TimeoutBudget::empty();
    let page = admin_hscan(&plane, key, cursor, cfg, budget)
      .await
      .map_err(|_| UsageDeny::Invalid)?;
    let next = page
      .cursor
      .field
      .as_deref()
      .and_then(|field| from_utf8(field).ok().map(str::to_owned));
    let mut row_li = Vec::with_capacity(page.pair_li.len());
    for (field, value) in page.pair_li {
      if !valid_field(&field) {
        return Err(UsageDeny::Key);
      }
      let bill = parse_bill_ref(&value).ok_or(UsageDeny::Invalid)?;
      row_li.push((field, value, bill));
    }
    if !row_li.is_empty() {
      let total_key = usage_key(addr.org, addr.month, None).ok_or(UsageDeny::Query)?;
      for chunk in row_li.chunks(READ_BATCH) {
        let field_li: Vec<Vec<u8>> = chunk.iter().map(|(field, ..)| field.clone()).collect();
        let usage_raw_li = admin_hmget(&plane, total_key.as_bytes(), &field_li, budget)
          .await
          .map_err(|_| UsageDeny::Invalid)?;
        if usage_raw_li.len() != chunk.len() {
          return Err(UsageDeny::Invalid);
        }
        for ((_, _, bill), usage_raw) in chunk.iter().zip(usage_raw_li.iter()) {
          validate_bill_ref(bill, usage_raw.as_deref(), addr)?;
        }
      }
    }
    let mut value_li = Vec::with_capacity(row_li.len() * if no_value { 1 } else { 2 });
    for (field, value, _) in row_li {
      value_li.push(field);
      if !no_value {
        value_li.push(value);
      }
    }
    Ok((next, value_li))
  }

  pub(super) async fn read_payment_fields(
    &self,
    ctx: UsageCtx,
    key: &[u8],
    field_li: &[Vec<u8>],
  ) -> StdResult<Vec<Option<Vec<u8>>>, UsageDeny> {
    let addr =
      parse_payment_key(from_utf8(key).map_err(|_| UsageDeny::Key)?).ok_or(UsageDeny::Key)?;
    if addr.org != ctx.org || field_li.iter().any(|field| !valid_payment_field(field)) {
      return Err(UsageDeny::Key);
    }
    let plane = TiKvAdminPlane::new(self.control_client().clone());
    let budget = TimeoutBudget::empty();
    let raw_li = admin_hmget(&plane, key, field_li, budget)
      .await
      .map_err(|_| UsageDeny::Invalid)?;
    if raw_li.len() != field_li.len() {
      return Err(UsageDeny::Invalid);
    }
    for (field, raw) in field_li.iter().zip(raw_li.iter()) {
      let Some(raw) = raw else {
        continue;
      };
      let transaction = parse_payment(raw).ok_or(UsageDeny::Invalid)?;
      if transaction.as_bytes() != field.as_slice() {
        return Err(UsageDeny::Invalid);
      }
    }
    Ok(raw_li)
  }

  pub(super) async fn scan_payment_fields(
    &self,
    ctx: UsageCtx,
    key: &[u8],
    cursor: &HScanCursor,
    cfg: &HScanCfg,
    no_value: bool,
  ) -> StdResult<(Option<String>, Vec<Vec<u8>>), UsageDeny> {
    let addr =
      parse_payment_key(from_utf8(key).map_err(|_| UsageDeny::Key)?).ok_or(UsageDeny::Key)?;
    if addr.org != ctx.org {
      return Err(UsageDeny::Key);
    }
    let plane = TiKvAdminPlane::new(self.control_client().clone());
    let budget = TimeoutBudget::empty();
    let page = admin_hscan(&plane, key, cursor, cfg, budget)
      .await
      .map_err(|_| UsageDeny::Invalid)?;
    let next = page
      .cursor
      .field
      .as_deref()
      .and_then(|field| from_utf8(field).ok().map(str::to_owned));
    let mut value_li = Vec::with_capacity(page.pair_li.len() * if no_value { 1 } else { 2 });
    for (field, value) in page.pair_li {
      if !valid_payment_field(&field) {
        return Err(UsageDeny::Key);
      }
      let transaction = parse_payment(&value).ok_or(UsageDeny::Invalid)?;
      if transaction.as_bytes() != field.as_slice() {
        return Err(UsageDeny::Invalid);
      }
      value_li.push(field);
      if !no_value {
        value_li.push(value);
      }
    }
    Ok((next, value_li))
  }
}

pub(super) fn put_bill_error(out: &mut LocalBufMut, err: UsageDeny) -> Result<()> {
  match err {
    UsageDeny::Key => put_err_code(
      out,
      b"NOPERM",
      b"billing key is outside the authenticated organization view",
    )?,
    UsageDeny::Query => put_err_msg(out, b"invalid billing query")?,
    UsageDeny::Conflict => put_err_code(
      out,
      b"CONFLICT",
      b"billing detail conflicts with its confirmed usage reference",
    )?,
    UsageDeny::Invalid => put_err_code(out, b"ECORRUPT", b"invalid billing projection")?,
  }
  Ok(())
}
