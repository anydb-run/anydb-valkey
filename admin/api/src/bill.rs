//! Trusted settlement projection read by the read-only organization view.
use std::{collections::BTreeMap, fmt, iter::repeat_n, result::Result as StdResult};

use anydb_admin_proto::bill::{
  BillRow, MoneyView, STATUS_PENDING, STATUS_PRICED, STATUS_ZERO, UserBillView, bill_key,
  canonical_decimal, check_bill, check_payment, decimal_is_zero, payment_key, valid_month,
};
use hio::buf::LocalBuf;
use hivk::{Client, Exec, FromVal, Json, JsonVal, ScanOpt, Val};
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as DeError};

use crate::{
  error::{Error, Result},
  usage::{
    BATCH, Reader, ResourceId, Scope, Version, check_as_of_month, confirmed_version, replace,
  },
};

/// Lossless non-negative fixed-point decimal rendered without exponent.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Decimal(String);

impl Decimal {
  pub fn new(raw: impl AsRef<str>) -> Result<Self> {
    canonical_decimal(raw.as_ref())
      .map(Self)
      .ok_or(Error::Snapshot)
  }

  pub fn as_str(&self) -> &str {
    &self.0
  }

  pub fn is_zero(&self) -> bool {
    decimal_is_zero(&self.0)
  }

  fn checked_add(&self, other: &Self) -> Option<Self> {
    let (a_int, a_frac) = split_decimal(&self.0)?;
    let (b_int, b_frac) = split_decimal(&other.0)?;
    let scale = a_frac.len().max(b_frac.len());
    let int_len = a_int.len().max(b_int.len());
    let a = padded_digits(a_int, a_frac, int_len, scale)?;
    let b = padded_digits(b_int, b_frac, int_len, scale)?;
    let mut sum = vec![0_u8; int_len + scale + 1];
    let mut carry = 0_u8;
    for idx in (0..a.len()).rev() {
      let total = a[idx] + b[idx] + carry;
      sum[idx + 1] = total % 10;
      carry = total / 10;
    }
    sum[0] = carry;
    let digits: String = sum
      .into_iter()
      .map(|digit| char::from(b'0' + digit))
      .collect();
    let split = int_len + 1;
    let text = if scale == 0 {
      digits
    } else {
      [&digits[..split], ".", &digits[split..]].concat()
    };
    canonical_decimal(&text).map(Self)
  }
}

fn split_decimal(text: &str) -> Option<(&str, &str)> {
  match text.split_once('.') {
    Some((int_part, frac_part)) => Some((int_part, frac_part)),
    None => Some((text, "")),
  }
}

fn padded_digits(int_part: &str, frac_part: &str, int_len: usize, scale: usize) -> Option<Vec<u8>> {
  let mut out = Vec::with_capacity(int_len + scale);
  out.extend(repeat_n(0_u8, int_len - int_part.len()));
  out.extend(int_part.bytes().map(|byte| byte - b'0'));
  out.extend(frac_part.bytes().map(|byte| byte - b'0'));
  out.extend(repeat_n(0_u8, scale - frac_part.len()));
  Some(out)
}

impl fmt::Display for Decimal {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl Serialize for Decimal {
  fn serialize<S: Serializer>(&self, serializer: S) -> StdResult<S::Ok, S::Error> {
    serializer.serialize_str(&self.0)
  }
}

impl<'de> Deserialize<'de> for Decimal {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> StdResult<Self, D::Error> {
    let raw = String::deserialize(deserializer)?;
    let canonical =
      canonical_decimal(&raw).ok_or_else(|| DeError::custom("invalid fixed-point decimal"))?;
    Ok(Self(canonical))
  }
}

/// Currency and exact amount displayed separately from the organization total.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Money {
  pub currency: String,
  pub amount: Decimal,
}

/// Per-user fee detail. It is never added into the whole-database total.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserBill {
  pub user: u64,
  pub currency: String,
  pub amount: Decimal,
}

/// Pricing state of one whole-database bill entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BillStatus {
  /// Confirmed usage exists but no quote has been published.
  Pending,
  /// The trusted settlement service confirmed a zero fee.
  Zero,
  /// The trusted settlement service published a positive fee.
  Priced,
}

impl BillStatus {
  pub const fn text(self) -> &'static str {
    match self {
      Self::Pending => STATUS_PENDING,
      Self::Zero => STATUS_ZERO,
      Self::Priced => STATUS_PRICED,
    }
  }

  pub fn parse(raw: &str) -> Option<Self> {
    match raw {
      STATUS_PENDING => Some(Self::Pending),
      STATUS_ZERO => Some(Self::Zero),
      STATUS_PRICED => Some(Self::Priced),
      _ => None,
    }
  }
}

/// One cumulative whole-database bill referencing a confirmed usage version.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Bill {
  pub status: BillStatus,
  pub usage_as_of_ms: u64,
  pub usage_version: Version,
  pub settlement_version: u64,
  pub currency: Option<String>,
  pub amount: Option<Decimal>,
  #[serde(default)]
  pub user_detail: Vec<UserBill>,
  #[serde(default)]
  pub upstream: Option<Money>,
  #[serde(default)]
  pub downstream: Option<Money>,
}

impl Bill {
  fn decode(raw: &LocalBuf) -> Result<Self> {
    Ok(Json::<Self>::from_val(Val::Bulk(raw.clone()))?.into_inner())
  }

  /// Validate the value against its organization and billing month.
  pub fn check(&self, org: u64, month: u32) -> Result<()> {
    if !valid_month(month)
      || self.settlement_version == 0
      || self.usage_as_of_ms == 0
      || self.usage_as_of_ms != self.usage_version.as_of_ms
    {
      return Err(Error::Snapshot);
    }
    self.usage_version.check(org, month)?;
    check_as_of_month(self.usage_as_of_ms, month)?;
    let detail_li: Vec<UserBillView<'_>> = self
      .user_detail
      .iter()
      .map(|detail| UserBillView {
        user: detail.user,
        currency: &detail.currency,
        amount: detail.amount.as_str(),
      })
      .collect();
    let upstream = self.upstream.as_ref().map(|money| MoneyView {
      currency: &money.currency,
      amount: money.amount.as_str(),
    });
    let downstream = self.downstream.as_ref().map(|money| MoneyView {
      currency: &money.currency,
      amount: money.amount.as_str(),
    });
    let row = BillRow {
      status: self.status.text(),
      usage_as_of_ms: self.usage_as_of_ms,
      usage_source: self.usage_version.source,
      usage_org: self.usage_version.org,
      usage_month: self.usage_version.month,
      usage_version_as_of_ms: self.usage_version.as_of_ms,
      usage_revision: self.usage_version.revision,
      settlement_version: self.settlement_version,
      currency: self.currency.as_deref(),
      amount: self.amount.as_ref().map(Decimal::as_str),
      user_detail: &detail_li,
      upstream,
      downstream,
    };
    if !check_bill(&row) {
      return Err(Error::Snapshot);
    }
    Ok(())
  }

  fn base_money(&self) -> Result<Option<Money>> {
    match self.status {
      BillStatus::Pending => Ok(None),
      BillStatus::Zero | BillStatus::Priced => Ok(Some(Money {
        currency: self.currency.clone().ok_or(Error::Snapshot)?,
        amount: self.amount.clone().ok_or(Error::Snapshot)?,
      })),
    }
  }
}

/// Sum whole-database entries by base currency. User detail, upstream fees and
/// downstream prices stay separate and are never counted twice.
pub fn total_by_currency(bill_li: &[Bill]) -> Result<BTreeMap<String, Decimal>> {
  let mut out: BTreeMap<String, Decimal> = BTreeMap::new();
  for bill in bill_li {
    let Some(money) = bill.base_money()? else {
      continue;
    };
    match out.get_mut(&money.currency) {
      Some(total) => {
        *total = total.checked_add(&money.amount).ok_or(Error::Snapshot)?;
      }
      None => {
        out.insert(money.currency, money.amount);
      }
    }
  }
  Ok(out)
}

/// One actual charge linked to a payment transaction and currency.
/// A multi-database payment is stored once and never copied per database.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Payment {
  pub transaction: String,
  pub currency: String,
  pub amount: Decimal,
}

impl Payment {
  fn decode(raw: &LocalBuf) -> Result<Self> {
    Ok(Json::<Self>::from_val(Val::Bulk(raw.clone()))?.into_inner())
  }

  /// Validate payment identity and fixed-point fields.
  pub fn check(&self) -> Result<()> {
    if !check_payment(&self.transaction, &self.currency, self.amount.as_str()) {
      return Err(Error::Snapshot);
    }
    Ok(())
  }
}

type RawPage = (u64, Vec<(String, LocalBuf)>);

/// Restricted settlement publication methods on the trusted billing account.
pub trait BillExt {
  /// Publish one cumulative whole-database bill referencing the current
  /// confirmed usage version. Only changed results are written.
  fn publish_bill(
    &self,
    org: u64,
    month: u32,
    resource: &ResourceId,
    bill: &Bill,
  ) -> impl Future<Output = Result<bool>>;
  /// Publish one actual payment record keyed by its transaction id.
  fn publish_payment(
    &self,
    org: u64,
    month: u32,
    payment: &Payment,
  ) -> impl Future<Output = Result<bool>>;
}

impl BillExt for Client {
  async fn publish_bill(
    &self,
    org: u64,
    month: u32,
    resource: &ResourceId,
    bill: &Bill,
  ) -> Result<bool> {
    bill.check(org, month)?;
    if resource.engine.is_empty() || resource.engine.contains(':') || resource.db == 0 {
      return Err(Error::Snapshot);
    }
    let key = bill_key(org, month).ok_or(Error::Snapshot)?;
    let field = resource.field()?;
    let version = confirmed_version(self, org, month, &resource.engine, resource.db).await?;
    if version != bill.usage_version {
      return Err(Error::Conflict);
    }
    let old = self.hget::<LocalBuf>(&key, &field).await?;
    if let Some(raw) = &old {
      let prior = Bill::decode(raw)?;
      prior.check(org, month)?;
      if bill.settlement_version == prior.settlement_version {
        return if prior == *bill {
          Ok(false)
        } else {
          Err(Error::Conflict)
        };
      }
      if bill.settlement_version < prior.settlement_version
        || bill.usage_as_of_ms < prior.usage_as_of_ms
      {
        return Err(Error::Conflict);
      }
    }
    let value = JsonVal::encode(bill)?;
    if !replace(self, &key, field, old, value).await? {
      return Err(Error::Conflict);
    }
    Ok(true)
  }

  async fn publish_payment(&self, org: u64, month: u32, payment: &Payment) -> Result<bool> {
    payment.check()?;
    let key = payment_key(org, month).ok_or(Error::Snapshot)?;
    let field = payment.transaction.as_str();
    let old = self.hget::<LocalBuf>(&key, field).await?;
    if let Some(raw) = &old {
      let prior = Payment::decode(raw)?;
      prior.check()?;
      return if prior == *payment {
        Ok(false)
      } else {
        Err(Error::Conflict)
      };
    }
    let value = JsonVal::encode(payment)?;
    if !replace(self, &key, field, None, value).await? {
      return Err(Error::Conflict);
    }
    Ok(true)
  }
}

fn view_key(kind: &str, month: u32) -> Result<String> {
  if !valid_month(month) {
    return Err(Error::Snapshot);
  }
  Ok(format!("{kind}:{month:06}"))
}

fn check_scope(scope: Scope) -> Result<()> {
  if scope.user.is_some() {
    return Err(Error::Snapshot);
  }
  if !valid_month(scope.month) {
    return Err(Error::Snapshot);
  }
  Ok(())
}

impl Reader {
  /// Read one whole-database bill. Missing means no settlement result yet;
  /// callers show the confirmed usage view instead.
  pub async fn bill(&self, scope: Scope, engine: &str, db: u64) -> Result<Option<Bill>> {
    check_scope(scope)?;
    let key = view_key("bill", scope.month)?;
    let field = ResourceId::new(engine, db)?.field()?;
    let Some(raw) = self.client.hget::<LocalBuf>(&key, &field).await? else {
      return Ok(None);
    };
    let bill = Bill::decode(&raw)?;
    bill.check(self.id, scope.month)?;
    Ok(Some(bill))
  }

  /// Paginated read of the read-only organization bill view.
  pub async fn bill_page(&self, scope: Scope, cursor: u64) -> Result<(u64, Vec<(String, Bill)>)> {
    check_scope(scope)?;
    let key = view_key("bill", scope.month)?;
    let (next, row_li): RawPage = self
      .client
      .hscan(&key, cursor, ScanOpt::new().count(BATCH))
      .await?;
    let mut out = Vec::with_capacity(row_li.len());
    for (field, raw) in row_li {
      let resource = ResourceId::parse(&field)?;
      if resource.field()? != field {
        return Err(Error::Snapshot);
      }
      let bill = Bill::decode(&raw)?;
      bill.check(self.id, scope.month)?;
      out.push((field, bill));
    }
    Ok((next, out))
  }

  /// Organization total for one month grouped by base currency. Only
  /// whole-database confirmed entries are summed.
  pub async fn bill_total(&self, scope: Scope) -> Result<BTreeMap<String, Decimal>> {
    check_scope(scope)?;
    let key = view_key("bill", scope.month)?;
    let mut entries: BTreeMap<ResourceId, Bill> = BTreeMap::new();
    let mut cursor = 0_u64;
    loop {
      let (next, row_li): RawPage = self
        .client
        .hscan(&key, cursor, ScanOpt::new().count(BATCH))
        .await?;
      for (field, raw) in row_li {
        let resource = ResourceId::parse(&field)?;
        let bill = Bill::decode(&raw)?;
        bill.check(self.id, scope.month)?;
        match entries.get(&resource) {
          Some(prior) if prior != &bill => return Err(Error::Conflict),
          Some(_) => {}
          None => {
            entries.insert(resource, bill);
          }
        }
      }
      if next == 0 {
        break;
      }
      cursor = next;
    }
    let bill_li: Vec<Bill> = entries.into_values().collect();
    total_by_currency(&bill_li)
  }

  /// Read one payment record by transaction id.
  pub async fn payment(&self, scope: Scope, transaction: &str) -> Result<Option<Payment>> {
    check_scope(scope)?;
    if transaction.is_empty() {
      return Err(Error::Snapshot);
    }
    let key = view_key("payment", scope.month)?;
    let Some(raw) = self.client.hget::<LocalBuf>(&key, transaction).await? else {
      return Ok(None);
    };
    let payment = Payment::decode(&raw)?;
    payment.check()?;
    if payment.transaction != transaction {
      return Err(Error::Snapshot);
    }
    Ok(Some(payment))
  }

  /// Paginated read of payment records. Each payment appears once.
  pub async fn payment_page(
    &self,
    scope: Scope,
    cursor: u64,
  ) -> Result<(u64, Vec<(String, Payment)>)> {
    check_scope(scope)?;
    let key = view_key("payment", scope.month)?;
    let (next, row_li): RawPage = self
      .client
      .hscan(&key, cursor, ScanOpt::new().count(BATCH))
      .await?;
    let mut out = Vec::with_capacity(row_li.len());
    for (field, raw) in row_li {
      let payment = Payment::decode(&raw)?;
      payment.check()?;
      if payment.transaction != field {
        return Err(Error::Snapshot);
      }
      out.push((field, payment));
    }
    Ok((next, out))
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn bill_and_payment_checks_cover_full_schema() {
    let version = Version::new(1, 42, 202612, 1_797_292_800_000);
    let mut bill = Bill {
      status: BillStatus::Pending,
      usage_as_of_ms: version.as_of_ms,
      usage_version: version,
      settlement_version: 1,
      currency: None,
      amount: None,
      user_detail: Vec::new(),
      upstream: None,
      downstream: None,
    };
    assert!(bill.check(42, 202612).is_ok());
    bill.user_detail = vec![UserBill {
      user: 7,
      currency: "USD".into(),
      amount: Decimal::new("1").unwrap(),
    }];
    assert!(matches!(bill.check(42, 202612), Err(Error::Snapshot)));

    let mut bill = Bill {
      status: BillStatus::Priced,
      usage_as_of_ms: version.as_of_ms,
      usage_version: version,
      settlement_version: 1,
      currency: Some("USD".into()),
      amount: Some(Decimal::new("12.34").unwrap()),
      user_detail: vec![
        UserBill {
          user: 8,
          currency: "USD".into(),
          amount: Decimal::new("1").unwrap(),
        },
        UserBill {
          user: 7,
          currency: "USD".into(),
          amount: Decimal::new("2").unwrap(),
        },
      ],
      upstream: None,
      downstream: None,
    };
    assert!(matches!(bill.check(42, 202612), Err(Error::Snapshot)));
    bill.user_detail.reverse();
    bill.user_detail[0].currency = "usd".into();
    assert!(matches!(bill.check(42, 202612), Err(Error::Snapshot)));
    bill.user_detail[0].currency = "USD".into();
    assert!(bill.check(42, 202612).is_ok());
    bill.upstream = Some(Money {
      currency: "usd".into(),
      amount: Decimal::new("1").unwrap(),
    });
    assert!(matches!(bill.check(42, 202612), Err(Error::Snapshot)));
    bill.upstream = None;
    bill.downstream = Some(Money {
      currency: "EUR".into(),
      amount: Decimal::new("1").unwrap(),
    });
    assert!(bill.check(42, 202612).is_ok());

    let payment = Payment {
      transaction: "tx-1".into(),
      currency: "USD".into(),
      amount: Decimal::new("9.5").unwrap(),
    };
    assert!(payment.check().is_ok());
    assert!(matches!(
      Payment {
        transaction: "".into(),
        ..payment.clone()
      }
      .check(),
      Err(Error::Snapshot)
    ));
    assert!(matches!(
      Payment {
        currency: "usd".into(),
        ..payment.clone()
      }
      .check(),
      Err(Error::Snapshot)
    ));
  }

  #[test]
  fn decimal_sum_keeps_arbitrary_precision() {
    let a = Decimal::new("999999999999999999999999999999.99").unwrap();
    let b = Decimal::new("0.01").unwrap();
    assert_eq!(
      a.checked_add(&b).unwrap().as_str(),
      "1000000000000000000000000000000"
    );
    assert_eq!(
      Decimal::new("0.10")
        .unwrap()
        .checked_add(&Decimal::new("0.20").unwrap())
        .unwrap()
        .as_str(),
      "0.3"
    );
    assert_eq!(
      Decimal::new("0")
        .unwrap()
        .checked_add(&Decimal::new("0").unwrap())
        .unwrap()
        .as_str(),
      "0"
    );
  }
}
