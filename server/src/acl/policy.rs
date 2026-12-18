//! Compiled user policy: ordered selectors, peer-host rules and persistence.

use core::str::from_utf8;

use anydb_base::{AuthCredential, EngineKind, OrgId, RoleId};
use anydb_org::AclRecord;
use hipstr::LocalHipStr;

use super::{
  host::{HostMatcher, canonical_host, validate_host_pattern},
  selector::{AclSelector, PERM_ALL},
};
use crate::error::{Error, Result};

/// Clause bit marking an allowing rule.
pub const ACL_FLAG_ALLOW: u64 = 1 << 0;
/// Clause bit marking a key-pattern rule.
pub const ACL_FLAG_KEY: u64 = 1 << 1;
/// Clause bit marking a command-category rule.
pub const ACL_FLAG_CATEGORY: u64 = 1 << 2;
/// Clause bit marking a command-name rule.
pub const ACL_FLAG_COMMAND: u64 = 1 << 3;
/// Clause bit marking a peer-host rule.
pub const ACL_FLAG_HOST: u64 = 1 << 4;
/// Clause bit marking a logical database rule.
pub const ACL_FLAG_DB: u64 = 1 << 5;
/// Clause bit marking a Pub/Sub channel pattern rule.
pub const ACL_FLAG_CHANNEL: u64 = 1 << 6;

/// One peer-host rule.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HostRule {
  /// Validated CIDR network or host glob.
  pattern: LocalHipStr<'static>,
  /// Pattern parsed once at clause-application time.
  matcher: HostMatcher,
  /// Whether a matching peer is allowed.
  allow: bool,
}

/// Compiled ACL of one user or role.
///
/// Every policy owns at least one root selector, so an empty selector list can
/// never stand in for "allow everything" by accident. The initial full policy
/// is `~* &* +@all alldbs`; a fresh runtime user starts from
/// [`Self::restrictive`] instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AclPolicy {
  selector_li: Vec<AclSelector>,
  host_rule_li: Vec<HostRule>,
}

impl Default for AclPolicy {
  fn default() -> Self {
    Self {
      selector_li: vec![AclSelector::default()],
      host_rule_li: Vec::new(),
    }
  }
}

impl AclPolicy {
  /// Fresh restrictive policy with one root selector that denies every
  /// untouched dimension and allows every database.
  #[must_use]
  pub(crate) fn restrictive() -> Self {
    Self {
      selector_li: vec![AclSelector::restrictive()],
      host_rule_li: Vec::new(),
    }
  }

  /// Peer-host rules formatted in ACL notation.
  #[must_use]
  pub(crate) fn host_clause_li(&self) -> Vec<String> {
    self
      .host_rule_li
      .iter()
      .map(|rule| {
        let mut pattern = String::from(if rule.allow { "host:" } else { "!host:" });
        pattern.push_str(rule.pattern.as_str());
        pattern
      })
      .collect()
  }

  /// Strictly compiles the ACL rows of one persisted user or role record.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] if any persisted rule clause is invalid.
  pub fn try_from_record_li(record_li: &[AclRecord]) -> Result<Self> {
    // Persisted rows carry their own explicit command seed, so replaying them
    // onto the permissive root reproduces the recorded policy without guessing
    // a least-privilege seed from the first grant.
    let mut policy = Self::default();
    for record in record_li {
      policy.apply_record_clause(record.pattern.as_bytes())?;
    }
    Ok(policy)
  }

  /// Applies one textual ACL clause.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for an empty, control-byte or unknown clause.
  pub fn apply_clause(&mut self, raw: &[u8]) -> Result<()> {
    if raw.is_empty() {
      return Err(Error::Protocol("empty ACL clause"));
    }
    if raw.iter().any(u8::is_ascii_control) {
      return Err(Error::Protocol("ACL clause contains a control byte"));
    }
    if raw.eq_ignore_ascii_case(b"reset") {
      *self = Self::restrictive();
      return Ok(());
    }
    if let Some(rest) = strip_ascii_prefix_ignore_case(raw, b"!host:") {
      return self.push_host(rest, false);
    }
    if let Some(rest) = strip_ascii_prefix_ignore_case(raw, b"host:") {
      return self.push_host(rest, true);
    }
    if raw.first() == Some(&b'(') && raw.last() == Some(&b')') {
      let inner = raw.get(1..raw.len().saturating_sub(1)).unwrap_or(&[]);
      return self.push_selector_clause_text(inner);
    }
    if raw.eq_ignore_ascii_case(b"clearselectors") {
      // The root selector is invariant, so only the extra selectors vanish.
      self.selector_li.truncate(1);
      return Ok(());
    }
    self.root_mut().apply_clause(raw)
  }

  /// Applies one space-separated selector clause text.
  ///
  /// A parenthesized text stays intact; any other text is split into individual
  /// clauses before they reach the root selector.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for an invalid clause.
  pub(crate) fn apply_clause_text(&mut self, raw: &[u8]) -> Result<()> {
    if raw.first() == Some(&b'(') {
      return self.apply_clause(raw);
    }
    for clause in raw.split(|byte| byte.is_ascii_whitespace()) {
      if !clause.is_empty() {
        self.apply_clause(clause)?;
      }
    }
    Ok(())
  }

  /// Applies one persisted ACL row.
  ///
  /// A parenthesized row restores one extra selector; every other row updates
  /// the root selector.
  fn apply_record_clause(&mut self, raw: &[u8]) -> Result<()> {
    if raw.first() == Some(&b'(') && raw.last() == Some(&b')') {
      let inner = raw.get(1..raw.len().saturating_sub(1)).unwrap_or(&[]);
      return self.push_selector_clause_text(inner);
    }
    self.apply_clause(raw)
  }

  /// Appends one parenthesized selector built from whitespace-separated clauses.
  fn push_selector_clause_text(&mut self, inner: &[u8]) -> Result<()> {
    // The root already exists by construction, so a leading `(...)` clause can
    // never take over `selector_li[0]` and shadow `clearselectors`.
    self.root_mut();
    let mut selector = AclSelector::restrictive();
    for clause in inner.split(|byte| byte.is_ascii_whitespace()) {
      if clause.is_empty() {
        continue;
      }
      selector.apply_clause(clause)?;
    }
    self.selector_li.push(selector);
    Ok(())
  }

  /// Selectors of this policy in evaluation order.
  #[inline]
  #[must_use]
  pub(crate) fn selector_li(&self) -> &[AclSelector] {
    &self.selector_li
  }

  /// Appends every selector of one granted role after the user selectors.
  pub(crate) fn merge_role(&mut self, role: &Self) {
    self.selector_li.extend(role.selector_li.iter().cloned());
  }

  /// Whether `key` is reachable with both read and write permission.
  #[must_use]
  pub fn allows_key(&self, key: &[u8]) -> bool {
    self.allows_key_access(key, PERM_ALL)
  }

  /// Whether `key` is reachable with the requested permission bits.
  #[must_use]
  pub(crate) fn allows_key_access(&self, key: &[u8], required: u8) -> bool {
    self
      .selector_li
      .iter()
      .any(|selector| selector.allows_key_access(key, required))
  }

  /// Whether every key starting with `prefix` is reachable with the requested
  /// permission bits.
  #[must_use]
  pub(crate) fn allows_key_prefix(&self, prefix: &[u8], required: u8) -> bool {
    self
      .selector_li
      .iter()
      .any(|selector| selector.allows_key_prefix(prefix, required))
  }

  /// Whether `name` is runnable under this policy.
  #[must_use]
  pub fn allows_command(&self, name: &[u8]) -> bool {
    self.allows_command_sub(name, None)
  }

  /// Whether one command invocation is runnable under this policy.
  #[must_use]
  pub fn allows_command_sub(&self, name: &[u8], sub: Option<&[u8]>) -> bool {
    self.allows_command_invocation(name, sub, None)
  }

  /// Whether one command invocation with first argument `first_arg` is runnable.
  #[must_use]
  pub(crate) fn allows_command_invocation(
    &self,
    name: &[u8],
    sub: Option<&[u8]>,
    first_arg: Option<&[u8]>,
  ) -> bool {
    let category_li = super::category::command_category_li(name, sub);
    self
      .selector_li
      .iter()
      .any(|selector| selector.allows_command(name, sub, category_li, first_arg))
  }

  /// Whether a peer address is reachable under this policy.
  #[must_use]
  pub fn allows_host(&self, host: Option<&str>) -> bool {
    if self.host_rule_li.is_empty() {
      return true;
    }
    let Some(host) = host else {
      return false;
    };
    let host = canonical_host(host);
    let mut allow = false;
    let mut matched = false;
    let mut has_allow = false;
    for rule in &self.host_rule_li {
      has_allow |= rule.allow;
      if rule.matcher.matches(&host) {
        matched = true;
        allow = rule.allow;
      }
    }
    if matched { allow } else { !has_allow }
  }

  /// Whether logical database `db_id` is reachable under this policy.
  #[must_use]
  pub fn allows_db(&self, db_id: u64) -> bool {
    self
      .selector_li
      .iter()
      .any(|selector| selector.allows_db(db_id))
  }

  /// Whether every logical database is reachable under this policy.
  #[must_use]
  pub fn allows_all_dbs(&self) -> bool {
    self.selector_li.iter().any(AclSelector::allows_all_dbs)
  }

  /// Whether Pub/Sub `channel` is reachable under this policy.
  #[must_use]
  pub fn allows_channel(&self, channel: &[u8]) -> bool {
    self.allows_channel_pattern(channel, false)
  }

  /// Whether `channel` is reachable, matching patterns literally.
  #[must_use]
  pub(crate) fn allows_channel_pattern(&self, channel: &[u8], is_pattern: bool) -> bool {
    self
      .selector_li
      .iter()
      .any(|selector| selector.allows_channel(channel, is_pattern))
  }

  /// Whether the policy restricts any dimension.
  #[must_use]
  pub fn is_unrestricted(&self) -> bool {
    self.host_rule_li.is_empty() && self.selector_li.iter().any(AclSelector::is_unrestricted)
  }

  /// Root selector, always present by construction.
  #[must_use]
  pub(crate) fn root(&self) -> &AclSelector {
    &self.selector_li[0]
  }

  /// Channel pattern strings formatted in ACL notation.
  #[must_use]
  pub(crate) fn channel_pattern_li(&self) -> Vec<String> {
    self.root().channel_pattern_li()
  }

  /// Key pattern strings formatted in ACL notation.
  #[must_use]
  pub(crate) fn key_pattern_li(&self) -> Vec<String> {
    self.root().key_pattern_li()
  }

  /// Command and category rules formatted as one space-separated ACL clause string.
  #[must_use]
  pub(crate) fn command_rule_str(&self) -> String {
    self.root().command_rule_str()
  }

  /// Database clause of the root selector.
  #[must_use]
  pub(crate) fn db_clause(&self) -> Option<String> {
    self.root().db_clause()
  }

  /// Extra selectors in parenthesized ACL notation.
  #[must_use]
  pub(crate) fn extra_selector_text_li(&self) -> Vec<String> {
    self
      .selector_li
      .iter()
      .skip(1)
      .map(AclSelector::render)
      .collect()
  }

  /// Structured descriptions of the extra selectors, root excluded.
  #[must_use]
  pub(crate) fn extra_selector_field_li(&self) -> Vec<[String; 4]> {
    self
      .selector_li
      .iter()
      .skip(1)
      .map(|selector| {
        [
          selector.command_rule_str(),
          selector.key_pattern_li().join(" "),
          selector.channel_pattern_li().join(" "),
          selector.db_field(),
        ]
      })
      .collect()
  }

  /// Renders the `ACL LIST` line of one role.
  #[must_use]
  pub(crate) fn render_role(&self, name: &str) -> String {
    let mut text = String::from("role ");
    text.push_str(name);
    text.push(' ');
    text.push_str(&self.describe_role());
    text
  }

  /// Renders the rules of one role without its `role <name>` prefix.
  #[must_use]
  pub(crate) fn describe_role(&self) -> String {
    let mut text = self.root().render();
    for selector in self.selector_li.iter().skip(1) {
      text.push_str(" (");
      text.push_str(&selector.render());
      text.push(')');
    }
    text
  }

  /// Renders the `ACL LIST` line of one user without passwords and roles.
  #[must_use]
  pub fn render(&self, name: &str, enabled: bool) -> String {
    self.render_user(name, enabled, false, &[], &[])
  }

  /// Renders the `ACL LIST` line of one user.
  #[must_use]
  pub(crate) fn render_user(
    &self,
    name: &str,
    enabled: bool,
    nopass: bool,
    verifier_li: &[AuthCredential],
    role_name_li: &[LocalHipStr<'static>],
  ) -> String {
    let mut text = String::from("user ");
    text.push_str(name);
    text.push(' ');
    text.push_str(&self.describe_user(enabled, nopass, verifier_li, role_name_li));
    text
  }

  /// Renders the rules of one user without its `user <name>` prefix.
  #[must_use]
  pub(crate) fn describe_user(
    &self,
    enabled: bool,
    nopass: bool,
    verifier_li: &[AuthCredential],
    role_name_li: &[LocalHipStr<'static>],
  ) -> String {
    let mut text = String::from(if enabled { "on" } else { "off" });
    if nopass {
      text.push_str(" nopass");
    }
    for verifier in verifier_li {
      if let AuthCredential::ValkeySha256(digest) = verifier {
        text.push_str(" #");
        text.push_str(&hex_lower(digest));
      }
    }
    text.push(' ');
    text.push_str(&self.root().render());
    for selector in self.selector_li.iter().skip(1) {
      text.push_str(" (");
      text.push_str(&selector.render());
      text.push(')');
    }
    if !role_name_li.is_empty() {
      let mut sep = " role=";
      for role in role_name_li {
        text.push_str(sep);
        text.push_str(role.as_str());
        sep = ",";
      }
    }
    for rule in &self.host_rule_li {
      text.push(' ');
      text.push_str(if rule.allow { "host:" } else { "!host:" });
      text.push_str(rule.pattern.as_str());
    }
    text
  }

  /// Encodes this policy as `<prefix>_sys` ACL rows.
  #[must_use]
  pub fn record_li(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    credential: &AuthCredential,
  ) -> Vec<AclRecord> {
    let mut record_li = Vec::new();
    for (idx, selector) in self.selector_li.iter().enumerate() {
      if idx == 0 {
        for clause in selector.record_clause_li() {
          let flag = flag_for_clause(&clause) | ACL_FLAG_ALLOW;
          record_li.push(acl_record(org_id, role_id, clause, flag, credential));
        }
      } else {
        record_li.push(acl_record(
          org_id,
          role_id,
          format!("({})", selector.record_clause_li().join(" ")),
          ACL_FLAG_ALLOW,
          credential,
        ));
      }
    }
    for rule in &self.host_rule_li {
      let mut pattern = String::from(if rule.allow { "host:" } else { "!host:" });
      pattern.push_str(rule.pattern.as_str());
      record_li.push(acl_record(
        org_id,
        role_id,
        pattern,
        ACL_FLAG_HOST | flag_allow(rule.allow),
        credential,
      ));
    }
    record_li
  }

  fn root_mut(&mut self) -> &mut AclSelector {
    // Every constructor and clause path keeps at least one root selector.
    &mut self.selector_li[0]
  }

  fn push_host(&mut self, pattern: &[u8], allow: bool) -> Result<()> {
    validate_host_pattern(pattern)?;
    // A host clause is a persisted CIDR or glob, both textual forms, so a
    // non-UTF-8 pattern is rejected instead of being silently transliterated
    // into a different rule on disk.
    let pattern = from_utf8(pattern).map_err(|_| Error::Protocol("invalid ACL host pattern"))?;
    self.host_rule_li.push(HostRule {
      pattern: LocalHipStr::from(pattern.to_owned()),
      matcher: HostMatcher::new(pattern),
      allow,
    });
    Ok(())
  }
}

/// Builds one persisted ACL row.
fn acl_record(
  org_id: OrgId,
  role_id: RoleId,
  pattern: String,
  flag: u64,
  credential: &AuthCredential,
) -> AclRecord {
  AclRecord {
    org_id,
    engine: EngineKind::Valkey,
    role_id,
    pattern: LocalHipStr::from(pattern),
    flag,
    credential: credential.clone(),
  }
}

/// Flag bits of an allowing or denying clause.
const fn flag_allow(allow: bool) -> u64 {
  if allow { ACL_FLAG_ALLOW } else { 0 }
}

/// Lower-case hexadecimal rendering of a SHA-256 verifier.
pub(crate) fn hex_lower(digest: &[u8]) -> String {
  use core::fmt::Write;
  let mut out = String::with_capacity(digest.len() * 2);
  for byte in digest {
    let _ = write!(out, "{byte:02x}");
  }
  out
}

/// Strips a leading ASCII prefix case-insensitively.
fn strip_ascii_prefix_ignore_case<'a>(raw: &'a [u8], prefix: &[u8]) -> Option<&'a [u8]> {
  let head = raw.get(..prefix.len())?;
  if head.eq_ignore_ascii_case(prefix) {
    Some(raw.get(prefix.len()..).unwrap_or(&[]))
  } else {
    None
  }
}

/// Flag bits implied by one rendered ACL clause.
fn flag_for_clause(clause: &str) -> u64 {
  if clause.starts_with('~')
    || clause.starts_with('%')
    || clause == "allkeys"
    || clause == "resetkeys"
  {
    ACL_FLAG_KEY
  } else if clause.starts_with("host:") || clause.starts_with("!host:") {
    ACL_FLAG_HOST
  } else if clause.starts_with('&') || clause == "allchannels" || clause == "resetchannels" {
    ACL_FLAG_CHANNEL
  } else if clause.starts_with("db=") || clause == "alldbs" || clause == "resetdbs" {
    ACL_FLAG_DB
  } else if clause.starts_with("+@") || clause.starts_with("-@") {
    ACL_FLAG_CATEGORY
  } else {
    ACL_FLAG_COMMAND
  }
}
