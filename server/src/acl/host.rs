//! Peer-host matching and strict CIDR validation for `host:` ACL clauses.

use core::{net::IpAddr, str::from_utf8};

use anydb_base::{CidrNet, glob_match};

use crate::error::{Error, Result};

/// Pre-compiled peer-host pattern.
///
/// A policy clause is applied once and then matched on every connection, so the
/// textual rule is parsed into a CIDR, an IP literal or a folded glob once at
/// clause time. Every later [`Self::matches`] call performs no parsing and no
/// allocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HostMatcher(HostPattern);

/// Parsed shape behind one [`HostMatcher`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum HostPattern {
  /// Strict CIDR network.
  Cidr(CidrNet),
  /// Canonical IP literal.
  Ip(IpAddr),
  /// ASCII-lowercase host glob.
  Glob(Vec<u8>),
  /// A malformed CIDR that must never match.
  Never,
}

impl HostMatcher {
  /// Compiles one validated host pattern.
  #[must_use]
  pub fn new(pattern: &str) -> Self {
    if pattern.contains('/') {
      return Self(parse_cidr(pattern).map_or(HostPattern::Never, HostPattern::Cidr));
    }
    if let Ok(ip) = pattern.parse::<IpAddr>() {
      return Self(HostPattern::Ip(ip.to_canonical()));
    }
    Self(HostPattern::Glob(
      pattern
        .bytes()
        .map(|byte| byte.to_ascii_lowercase())
        .collect(),
    ))
  }

  /// Whether one peer address matches this compiled pattern.
  #[must_use]
  pub fn matches(&self, host: &str) -> bool {
    match &self.0 {
      HostPattern::Cidr(cidr) => host.parse::<IpAddr>().is_ok_and(|ip| cidr.contains(ip)),
      HostPattern::Ip(want) => host
        .parse::<IpAddr>()
        .is_ok_and(|got| got.to_canonical() == *want),
      HostPattern::Glob(pattern) => {
        let folded = host.to_ascii_lowercase();
        glob_match(pattern, folded.as_bytes())
      }
      HostPattern::Never => false,
    }
  }
}

/// Canonical textual form of one peer address.
#[must_use]
pub(crate) fn canonical_host(host: &str) -> String {
  match host.parse::<IpAddr>() {
    Ok(addr) => addr.to_canonical().to_string(),
    Err(_) => host.to_ascii_lowercase(),
  }
}

/// Validates one host rule pattern at clause-application time.
///
/// A pattern carrying `/` is a CIDR network and must parse completely, so an
/// out-of-range prefix such as `10.0.0.0/999` is rejected instead of degrading
/// to a wildcard glob at match time. A pattern without `/` is an address or a
/// host glob.
///
/// # Errors
///
/// Returns [`Error::Protocol`] for an empty pattern or a malformed CIDR.
pub(crate) fn validate_host_pattern(pattern: &[u8]) -> Result<()> {
  if pattern.is_empty() {
    return Err(Error::Protocol("empty ACL host pattern"));
  }
  let Ok(text) = from_utf8(pattern) else {
    return Err(Error::Protocol("invalid ACL host pattern"));
  };
  if text
    .bytes()
    .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
  {
    return Err(Error::Protocol("invalid ACL host pattern"));
  }
  if text.contains('/') {
    parse_cidr(text).ok_or(Error::Protocol("invalid ACL host CIDR"))?;
  }
  Ok(())
}

/// Parses one strict CIDR network through the shared [`CidrNet`].
///
/// Only bare decimal digits are accepted in the prefix; the shared parser
/// alone would also accept a leading plus sign, so the prefix is pre-checked
/// for it before delegation. Redundant leading zeroes stay delegated to the
/// shared parser, which folds them (`008` reads as `8`). An IPv4-mapped IPv6
/// network keeps its 96-bit mapping prefix and an out-of-range prefix is
/// rejected, exactly as the shared network type guarantees.
fn parse_cidr(pattern: &str) -> Option<CidrNet> {
  let (_, prefix) = pattern.split_once('/')?;
  if prefix.is_empty() || !prefix.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  CidrNet::parse(pattern)
}

#[cfg(test)]
mod tests {
  use super::HostMatcher;

  #[test]
  fn malformed_cidr_falls_back_to_never() {
    let never = HostMatcher::new("10.0.0.0/999");
    assert!(!never.matches("10.0.0.1"));
    assert!(!never.matches("255.255.255.255"));
    assert!(!never.matches("10.0.0.0/999"));

    let cidr = HostMatcher::new("10.0.0.0/8");
    assert!(cidr.matches("10.1.2.3"));
    assert!(!cidr.matches("11.0.0.1"));
  }

  #[test]
  fn host_literal_and_glob_still_match() {
    let literal = HostMatcher::new("10.0.0.1");
    assert!(literal.matches("10.0.0.1"));
    assert!(!literal.matches("10.0.0.2"));

    let glob = HostMatcher::new("*.acme.example");
    assert!(glob.matches("host.acme.example"));
    assert!(!glob.matches("host.globex.example"));
  }
}
