//! Billing projection key layout, fixed-point amount and status rules.
use itoa::Buffer;

/// Billing status: no quote yet, confirmed zero fee, or confirmed positive fee.
pub const STATUS_PENDING: &str = "pending";
pub const STATUS_ZERO: &str = "zero";
pub const STATUS_PRICED: &str = "priced";

/// Top-level fields of one billing projection row.
pub const BILL_FIELD_LI: [&str; 9] = [
  "status",
  "usage_as_of_ms",
  "usage_version",
  "settlement_version",
  "currency",
  "amount",
  "user_detail",
  "upstream",
  "downstream",
];

/// Fields of one per-user fee detail.
pub const USER_BILL_FIELD_LI: [&str; 3] = ["user", "currency", "amount"];

/// Fields of one currency and amount pair.
pub const MONEY_FIELD_LI: [&str; 2] = ["currency", "amount"];

/// Fields of one payment record.
pub const PAYMENT_FIELD_LI: [&str; 3] = ["transaction", "currency", "amount"];

/// Whether a UTC billing month is valid (`YYYYMM`).
#[must_use]
pub fn valid_month(month: u32) -> bool {
  (100001..=999912).contains(&month) && (1..=12).contains(&(month % 100))
}

/// Whether a base currency is a three-letter uppercase ISO style code.
#[must_use]
pub fn valid_currency(currency: &str) -> bool {
  currency.len() == 3 && currency.bytes().all(|byte| byte.is_ascii_uppercase())
}

/// Canonical non-negative fixed-point decimal. The wire format never uses
/// exponent notation, and trailing fractional zeros are removed.
#[must_use]
pub fn canonical_decimal(text: &str) -> Option<String> {
  if text.is_empty() {
    return None;
  }
  let (int_part, frac_part) = match text.split_once('.') {
    Some((int_part, frac_part)) => {
      if frac_part.is_empty() || frac_part.contains('.') {
        return None;
      }
      (int_part, Some(frac_part))
    }
    None => (text, None),
  };
  if int_part.is_empty() || !int_part.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  let int_part = int_part.trim_start_matches('0');
  let int_part = if int_part.is_empty() { "0" } else { int_part };
  let frac_part = frac_part.unwrap_or("").trim_end_matches('0');
  if frac_part.is_empty() {
    return Some(int_part.to_owned());
  }
  Some([int_part, ".", frac_part].concat())
}

/// Whether a canonical decimal is exactly zero.
#[must_use]
pub fn decimal_is_zero(canonical: &str) -> bool {
  canonical == "0"
}

/// Whether `text` is already in canonical non-negative fixed-point form.
#[must_use]
pub fn valid_canonical_decimal(text: &str) -> bool {
  canonical_decimal(text).as_deref() == Some(text)
}

/// Whether a currency and amount pair is valid and canonical.
#[must_use]
pub fn valid_money(currency: &str, amount: &str) -> bool {
  valid_currency(currency) && valid_canonical_decimal(amount)
}

/// Whether a transaction identifier is bounded and free of control characters.
#[must_use]
pub fn valid_transaction(transaction: &str) -> bool {
  !transaction.is_empty() && transaction.len() <= 256 && !transaction.chars().any(char::is_control)
}

/// One currency and amount pair read from a billing projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MoneyView<'a> {
  pub currency: &'a str,
  pub amount: &'a str,
}

/// One per-user fee detail read from a billing projection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UserBillView<'a> {
  pub user: u64,
  pub currency: &'a str,
  pub amount: &'a str,
}

/// Complete field view of one billing projection row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BillRow<'a> {
  pub status: &'a str,
  pub usage_as_of_ms: u64,
  pub usage_source: u64,
  pub usage_org: u64,
  pub usage_month: u32,
  pub usage_version_as_of_ms: u64,
  pub usage_revision: u64,
  pub settlement_version: u64,
  pub currency: Option<&'a str>,
  pub amount: Option<&'a str>,
  pub user_detail: &'a [UserBillView<'a>],
  pub upstream: Option<MoneyView<'a>>,
  pub downstream: Option<MoneyView<'a>>,
}

/// Validate the complete billing projection schema.
#[must_use]
pub fn check_bill(row: &BillRow<'_>) -> bool {
  if row.settlement_version == 0
    || row.usage_as_of_ms == 0
    || row.usage_source == 0
    || row.usage_org == 0
    || !valid_month(row.usage_month)
    || row.usage_as_of_ms != row.usage_version_as_of_ms
  {
    return false;
  }
  match row.status {
    STATUS_PENDING => {
      if row.currency.is_some()
        || row.amount.is_some()
        || !row.user_detail.is_empty()
        || row.upstream.is_some()
        || row.downstream.is_some()
      {
        return false;
      }
    }
    STATUS_ZERO | STATUS_PRICED => {
      let (Some(currency), Some(amount)) = (row.currency, row.amount) else {
        return false;
      };
      if !valid_money(currency, amount) || decimal_is_zero(amount) != (row.status == STATUS_ZERO) {
        return false;
      }
    }
    _ => return false,
  }
  if row
    .user_detail
    .windows(2)
    .any(|pair| pair[0].user >= pair[1].user)
  {
    return false;
  }
  if row
    .user_detail
    .iter()
    .any(|detail| !valid_money(detail.currency, detail.amount))
  {
    return false;
  }
  row
    .upstream
    .iter()
    .chain(row.downstream.iter())
    .all(|money| valid_money(money.currency, money.amount))
}

/// Validate one payment record.
#[must_use]
pub fn check_payment(transaction: &str, currency: &str, amount: &str) -> bool {
  valid_transaction(transaction) && valid_money(currency, amount)
}

/// Canonical billing hash key for one organization and month.
#[must_use]
pub fn bill_key(org: u64, month: u32) -> Option<String> {
  build_key("bill", org, month)
}

/// Canonical payment record hash key for one organization and month.
#[must_use]
pub fn payment_key(org: u64, month: u32) -> Option<String> {
  build_key("payment", org, month)
}

fn build_key(kind: &str, org: u64, month: u32) -> Option<String> {
  if org == 0 || !valid_month(month) {
    return None;
  }
  Some(
    [
      kind,
      ":",
      Buffer::new().format(org),
      ":",
      Buffer::new().format(month),
    ]
    .concat(),
  )
}

/// Parsed address of one controlled billing key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BillAddr {
  pub org: u64,
  pub month: u32,
}

/// Parse a canonical physical bill key. Any other key shape is rejected.
#[must_use]
pub fn parse_bill_key(key: &str) -> Option<BillAddr> {
  parse_key(key, "bill")
}

/// Parse a canonical physical payment key. Any other key shape is rejected.
#[must_use]
pub fn parse_payment_key(key: &str) -> Option<BillAddr> {
  parse_key(key, "payment")
}

fn parse_key(key: &str, kind: &str) -> Option<BillAddr> {
  let rest = key.strip_prefix(kind)?.strip_prefix(':')?;
  let (org, month) = rest.split_once(':')?;
  if month.contains(':') {
    return None;
  }
  let org = org.parse::<u64>().ok()?;
  let month = month.parse::<u32>().ok()?;
  if build_key(kind, org, month).as_deref() != Some(key) {
    return None;
  }
  Some(BillAddr { org, month })
}

/// Parse one authenticated billing or payment view key.
/// An organization login uses `<kind>:<month>`; the platform uses
/// `<kind>:<org>:<month>`.
#[must_use]
pub fn parse_view_key(kind: &str, key: &str, login_org: Option<u64>) -> Option<BillAddr> {
  if !matches!(kind, "bill" | "payment") {
    return None;
  }
  let rest = key.strip_prefix(kind)?.strip_prefix(':')?;
  let parts: Vec<&str> = rest.split(':').collect();
  let (org, month) = match (login_org, parts.as_slice()) {
    (Some(org), [month]) => (org, *month),
    (None, [org, month]) => (org.parse::<u64>().ok()?, *month),
    _ => return None,
  };
  let month = month.parse::<u32>().ok()?;
  let canonical = build_key(kind, org, month)?;
  let expected = if login_org.is_some() {
    [kind, ":", Buffer::new().format(month)].concat()
  } else {
    canonical
  };
  if expected != key {
    return None;
  }
  Some(BillAddr { org, month })
}
