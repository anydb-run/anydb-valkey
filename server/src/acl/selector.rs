//! One Valkey ACL selector: key, command, channel and database rules.

use core::str::from_utf8;

use anydb_base::glob_match;
use anydb_valkey_proto::AclCatFlags;
use itoa::Buffer as ItoaBuffer;

use super::{
  category::{
    category_flag, command_category_li, command_has_sub, command_known, subcommand_known,
  },
  command_rule::{CommandRule, CommandTarget},
  pattern_text::{escape_pattern, glob_covers_prefix, unescape_pattern},
};
use crate::error::{Error, Result};

/// Read permission bit of one key rule.
pub(crate) const PERM_READ: u8 = 1;
/// Write permission bit of one key rule.
pub(crate) const PERM_WRITE: u8 = 2;
/// Both key permission bits.
pub(crate) const PERM_ALL: u8 = PERM_READ | PERM_WRITE;

/// One key glob rule. Every declared pattern grants access, so no per-rule
/// allow bit is stored; a denial comes only from the absence of a match.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyRule {
  /// Wildcard pattern without its permission prefix.
  glob: Vec<u8>,
  /// Permission bits the rule covers.
  perm: u8,
}

impl KeyRule {
  /// Merges one same-pattern rule into this rule, matching `acl.c`.
  fn merge(&mut self, perm: u8) {
    self.perm |= perm;
  }
}

/// One compiled permission selector.
///
/// An untouched dimension keeps its constructor default, which is permissive
/// for the root selector of a user and restrictive for a parenthesized selector
/// and for a role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AclSelector {
  key_touched: bool,
  all_keys: bool,
  key_rule_li: Vec<KeyRule>,
  command_touched: bool,
  command_seed: bool,
  command_rule_li: Vec<CommandRule>,
  channel_touched: bool,
  all_channels: bool,
  channel_li: Vec<Vec<u8>>,
  all_dbs: bool,
  db_li: Vec<u64>,
  default_allow: bool,
  key_default_allow: bool,
  channel_default_allow: bool,
}

impl Default for AclSelector {
  fn default() -> Self {
    Self::root()
  }
}

impl AclSelector {
  /// Root selector of a user, permissive on every untouched dimension.
  #[must_use]
  pub(crate) fn root() -> Self {
    Self {
      key_touched: false,
      all_keys: false,
      key_rule_li: Vec::new(),
      command_touched: false,
      command_seed: true,
      command_rule_li: Vec::new(),
      channel_touched: false,
      all_channels: false,
      channel_li: Vec::new(),
      all_dbs: true,
      db_li: Vec::new(),
      default_allow: true,
      key_default_allow: true,
      // The initial user policy is `~* &* +@all alldbs`, so every untouched
      // dimension is permissive, channels included.
      channel_default_allow: true,
    }
  }

  /// Fresh parenthesized selector or role root, denying every dimension.
  ///
  /// The dimensions are explicitly touched, so the selector is structurally
  /// identical to a `resetkeys resetchannels -@all` replay.
  #[must_use]
  pub(crate) fn restrictive() -> Self {
    Self {
      key_touched: true,
      command_touched: true,
      command_seed: false,
      channel_touched: true,
      default_allow: false,
      key_default_allow: false,
      channel_default_allow: false,
      ..Self::root()
    }
  }

  /// Applies one textual selector clause.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Protocol`] for an empty, control-byte or unknown clause.
  pub(crate) fn apply_clause(&mut self, raw: &[u8]) -> Result<()> {
    if raw.is_empty() {
      return Err(Error::Protocol("empty ACL clause"));
    }
    if raw.iter().any(u8::is_ascii_control) {
      return Err(Error::Protocol("ACL clause contains a control byte"));
    }
    if raw.eq_ignore_ascii_case(b"allkeys") || raw == b"~*" {
      self.key_touched = true;
      self.all_keys = true;
      self.key_default_allow = true;
      self.key_rule_li.clear();
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"resetkeys") {
      self.key_touched = true;
      self.all_keys = false;
      self.key_default_allow = false;
      self.key_rule_li.clear();
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"allchannels") || raw == b"&*" {
      self.channel_touched = true;
      self.all_channels = true;
      self.channel_li.clear();
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"resetchannels") {
      self.channel_touched = true;
      self.all_channels = false;
      self.channel_li.clear();
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"alldbs") {
      self.all_dbs = true;
      self.db_li.clear();
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"resetdbs") {
      self.all_dbs = false;
      self.db_li.clear();
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"allcommands") || raw.eq_ignore_ascii_case(b"+@all") {
      self.command_touched = true;
      self.command_seed = true;
      self.command_rule_li.clear();
      return Ok(());
    }
    if raw.eq_ignore_ascii_case(b"nocommands") || raw.eq_ignore_ascii_case(b"-@all") {
      self.command_touched = true;
      self.command_seed = false;
      self.command_rule_li.clear();
      return Ok(());
    }
    if let Some(rest) = strip_ascii_prefix_ignore_case(raw, b"db=") {
      return self.push_db(rest);
    }
    if raw.first() == Some(&b'%') || raw.first() == Some(&b'~') {
      return self.push_key(raw);
    }
    if let Some(rest) = raw.strip_prefix(b"&") {
      return self.push_channel(rest);
    }
    if let Some(rest) = raw.strip_prefix(b"+@") {
      return self.push_category(rest, true);
    }
    if let Some(rest) = raw.strip_prefix(b"-@") {
      return self.push_category(rest, false);
    }
    if let Some(rest) = raw.strip_prefix(b"+") {
      return self.push_command(rest, true);
    }
    if let Some(rest) = raw.strip_prefix(b"-") {
      return self.push_command(rest, false);
    }
    Err(Error::Protocol("unknown ACL clause"))
  }

  /// Whether `key` is reachable with `required` permission bits.
  ///
  /// A required mask of `0` matches any key pattern regardless of its
  /// read/write bits, which is how read-only commands such as `EXISTS`, `TTL`
  /// and `TYPE` are checked.
  #[must_use]
  pub(crate) fn allows_key_access(&self, key: &[u8], required: u8) -> bool {
    if !self.key_touched {
      return self.key_default_allow;
    }
    if self.all_keys {
      return true;
    }
    if self
      .key_rule_li
      .iter()
      .any(|rule| rule.perm & required == required && glob_match(&rule.glob, key))
    {
      return true;
    }
    // Only a selector that never declared a key pattern keeps a default.
    self.key_rule_li.is_empty() && self.key_default_allow
  }

  /// Whether this selector grants access to every key with `required` bits.
  #[must_use]
  pub(crate) fn allows_all_keys(&self, required: u8) -> bool {
    if !self.key_touched {
      return self.key_default_allow;
    }
    if self.all_keys {
      return true;
    }
    self
      .key_rule_li
      .iter()
      .any(|rule| rule.perm & required == required && rule.glob == b"*")
  }

  /// Whether this selector grants `required` bits on every key starting with
  /// `prefix`.
  ///
  /// An empty prefix asks for unrestricted access. A rule covers a prefix only
  /// when its literal part matches the prefix and the rest is a wildcard tail,
  /// so a pattern such as `app:pub:*` does not claim to cover all of `app:`.
  #[must_use]
  pub(crate) fn allows_key_prefix(&self, prefix: &[u8], required: u8) -> bool {
    if !self.key_touched {
      return self.key_default_allow;
    }
    if self.all_keys {
      return true;
    }
    if self
      .key_rule_li
      .iter()
      .any(|rule| rule.perm & required == required && glob_covers_prefix(&rule.glob, prefix))
    {
      return true;
    }
    self.key_rule_li.is_empty() && self.key_default_allow
  }

  /// Whether `name` (optionally a specific subcommand) is runnable.
  #[must_use]
  pub(crate) fn allows_command(
    &self,
    name: &[u8],
    sub: Option<&[u8]>,
    categories: AclCatFlags,
    first_arg: Option<&[u8]>,
  ) -> bool {
    if !self.command_touched {
      return self.default_allow;
    }
    let mut decision = self.command_seed;
    for rule in &self.command_rule_li {
      if rule.matches(name, sub, categories, first_arg) {
        decision = rule.allow;
      }
    }
    decision
  }

  /// Whether `channel` is reachable.
  ///
  /// A pattern subscription such as `PSUBSCRIBE` matches a stored pattern
  /// literally, while a plain channel performs glob matching.
  #[must_use]
  pub(crate) fn allows_channel(&self, channel: &[u8], is_pattern: bool) -> bool {
    if !self.channel_touched {
      return self.channel_default_allow;
    }
    if self.all_channels {
      return true;
    }
    self.channel_li.iter().any(|pattern| {
      if is_pattern {
        pattern.as_slice() == channel
      } else {
        glob_match(pattern, channel)
      }
    })
  }

  /// Whether logical database `db_id` is reachable.
  #[must_use]
  pub(crate) fn allows_db(&self, db_id: u64) -> bool {
    self.all_dbs || self.db_li.binary_search(&db_id).is_ok()
  }

  /// Whether every logical database is reachable.
  #[must_use]
  pub(crate) fn allows_all_dbs(&self) -> bool {
    self.all_dbs
  }

  /// Whether this selector restricts any dimension.
  #[must_use]
  pub(crate) fn is_unrestricted(&self) -> bool {
    let key_default = !self.key_touched && self.key_default_allow;
    let command_default = !self.command_touched && self.default_allow;
    let channel_default = !self.channel_touched && self.channel_default_allow;
    (key_default || (self.all_keys && self.key_rule_li.is_empty()))
      && (command_default || (self.command_seed && self.command_rule_li.is_empty()))
      && (channel_default || (self.all_channels && self.channel_li.is_empty()))
      && self.all_dbs
  }

  /// Key pattern strings formatted in ACL notation.
  #[must_use]
  pub(crate) fn key_pattern_li(&self) -> Vec<String> {
    if !self.key_touched {
      return if self.key_default_allow {
        vec![String::from("~*")]
      } else {
        Vec::new()
      };
    }
    if self.all_keys {
      return vec![String::from("~*")];
    }
    self
      .key_rule_li
      .iter()
      .map(|rule| {
        let mut pattern = String::new();
        if rule.perm == PERM_READ {
          pattern.push_str("%R~");
        } else if rule.perm == PERM_WRITE {
          pattern.push_str("%W~");
        } else if rule.perm == PERM_ALL {
          pattern.push('~');
        } else {
          pattern.push_str("%RW~");
        }
        pattern.push_str(&escape_pattern(&rule.glob));
        pattern
      })
      .collect()
  }

  /// Channel pattern strings formatted in ACL notation.
  #[must_use]
  pub(crate) fn channel_pattern_li(&self) -> Vec<String> {
    if !self.channel_touched {
      return if self.channel_default_allow {
        vec![String::from("&*")]
      } else {
        Vec::new()
      };
    }
    if self.all_channels {
      return vec![String::from("&*")];
    }
    self
      .channel_li
      .iter()
      .map(|pattern| {
        let mut out = String::from("&");
        out.push_str(&escape_pattern(pattern));
        out
      })
      .collect()
  }

  /// Database clause in ACL notation.
  #[must_use]
  pub(crate) fn db_clause(&self) -> Option<String> {
    if self.all_dbs {
      return None;
    }
    if self.db_li.is_empty() {
      return Some(String::from("resetdbs"));
    }
    let mut out = String::from("db=");
    let mut buf = ItoaBuffer::new();
    for (idx, db) in self.db_li.iter().enumerate() {
      if idx > 0 {
        out.push(',');
      }
      out.push_str(buf.format(*db));
    }
    Some(out)
  }

  /// Database description used by `ACL GETUSER` and `ACL GETROLE`.
  ///
  /// Upstream reports an empty bulk string for a selector that grants no
  /// database, while `alldbs` stays literal.
  #[must_use]
  pub(crate) fn db_field(&self) -> String {
    match self.db_clause() {
      None => String::from("alldbs"),
      Some(clause) if clause == "resetdbs" => String::new(),
      Some(clause) => clause,
    }
  }

  /// Command and category rules formatted as one space-separated clause string.
  ///
  /// The command seed is always rendered, so replaying the string can never
  /// lose a `-@all` and silently grant every command.
  #[must_use]
  pub(crate) fn command_rule_str(&self) -> String {
    let mut text = if self.command_seed {
      String::from("+@all")
    } else {
      String::from("-@all")
    };
    for rule in &self.command_rule_li {
      text.push(' ');
      text.push(if rule.allow { '+' } else { '-' });
      match &rule.target {
        CommandTarget::Category(category) => {
          text.push('@');
          text.push_str(category.name().unwrap_or(""));
        }
        CommandTarget::Command { name, sub } => {
          text.push_str(from_utf8(name).unwrap_or(""));
          if let Some(sub) = sub {
            text.push('|');
            text.push_str(from_utf8(sub).unwrap_or(""));
          }
        }
        CommandTarget::FirstArg { name, arg } => {
          text.push_str(from_utf8(name).unwrap_or(""));
          text.push('|');
          text.push_str(from_utf8(arg).unwrap_or(""));
        }
      }
    }
    text
  }

  /// Individual ACL clauses that recreate this exact selector when replayed.
  ///
  /// A dimension that still holds its permissive constructor default stays
  /// unmentioned, so replaying the clauses onto the permissive root preserves
  /// it. A restrictive untouched dimension is materialized explicitly, so a
  /// replay can never widen it.
  #[must_use]
  pub(crate) fn record_clause_li(&self) -> Vec<String> {
    let mut out = Vec::new();
    if self.key_touched {
      if self.all_keys {
        out.push(String::from("~*"));
      } else {
        let key_li = self.key_pattern_li();
        if key_li.is_empty() {
          out.push(String::from("resetkeys"));
        } else {
          out.extend(key_li);
        }
      }
    } else if !self.key_default_allow {
      out.push(String::from("resetkeys"));
    }
    if self.channel_touched {
      if self.all_channels {
        out.push(String::from("&*"));
      } else {
        let channel_li = self.channel_pattern_li();
        if channel_li.is_empty() {
          out.push(String::from("resetchannels"));
        } else {
          out.extend(channel_li);
        }
      }
    } else if !self.channel_default_allow {
      out.push(String::from("resetchannels"));
    }
    if let Some(db) = self.db_clause() {
      out.push(db);
    }
    if self.command_touched {
      out.extend(
        self
          .command_rule_str()
          .split_ascii_whitespace()
          .map(str::to_owned),
      );
    } else if !self.default_allow {
      out.push(String::from("-@all"));
    }
    out
  }

  /// Renders this selector as its ACL clause sequence, without parentheses.
  #[must_use]
  pub(crate) fn render(&self) -> String {
    let mut out = String::new();
    let key_li = self.key_pattern_li();
    if key_li.is_empty() {
      out.push_str("resetkeys");
    } else {
      for pattern in key_li {
        if !out.is_empty() {
          out.push(' ');
        }
        out.push_str(&pattern);
      }
    }
    let channel_li = self.channel_pattern_li();
    if channel_li.is_empty() {
      out.push_str(" resetchannels");
    } else {
      for pattern in channel_li {
        out.push(' ');
        out.push_str(&pattern);
      }
    }
    if let Some(db) = self.db_clause() {
      out.push(' ');
      out.push_str(&db);
    }
    out.push(' ');
    out.push_str(&self.command_rule_str());
    out
  }

  fn push_db(&mut self, raw: &[u8]) -> Result<()> {
    if raw.is_empty() || raw.first() == Some(&b',') || raw.last() == Some(&b',') {
      return Err(Error::Protocol("invalid ACL db pattern"));
    }
    let mut parsed_li = Vec::new();
    for part in raw.split(|byte| *byte == b',') {
      parsed_li.push(parse_db_id(part)?);
    }
    self.all_dbs = false;
    self.db_li = parsed_li;
    self.db_li.sort_unstable();
    self.db_li.dedup();
    Ok(())
  }

  fn push_key(&mut self, raw: &[u8]) -> Result<()> {
    if self.all_keys {
      return Err(Error::Protocol("ACL key pattern after allkeys"));
    }
    let (perm, rest) = if let Some(rest) = raw.strip_prefix(b"~") {
      (PERM_ALL, rest)
    } else {
      parse_permission_prefix(raw)?
    };
    if rest.is_empty() || rest.iter().any(|byte| byte.is_ascii_whitespace()) {
      return Err(Error::Protocol("invalid ACL key pattern"));
    }
    let glob = unescape_pattern(rest)?;
    if perm == PERM_ALL && rest == b"*" {
      self.key_touched = true;
      self.all_keys = true;
      self.key_default_allow = true;
      self.key_rule_li.clear();
      return Ok(());
    }
    self.key_touched = true;
    self.all_keys = false;
    if let Some(idx) = self.key_rule_li.iter().position(|rule| rule.glob == glob) {
      let merge_all = {
        let rule = &mut self.key_rule_li[idx];
        rule.merge(perm);
        rule.glob == b"*" && rule.perm == PERM_ALL
      };
      if merge_all {
        self.all_keys = true;
        self.key_default_allow = true;
        self.key_rule_li.clear();
      }
      return Ok(());
    }
    self.key_rule_li.push(KeyRule { glob, perm });
    Ok(())
  }

  fn push_channel(&mut self, raw: &[u8]) -> Result<()> {
    if self.all_channels {
      return Err(Error::Protocol("ACL channel pattern after allchannels"));
    }
    if raw.is_empty() || raw.iter().any(|byte| byte.is_ascii_whitespace()) {
      return Err(Error::Protocol("invalid ACL channel pattern"));
    }
    let pattern = unescape_pattern(raw)?;
    if raw == b"*" {
      self.channel_touched = true;
      self.all_channels = true;
      self.channel_li.clear();
      return Ok(());
    }
    self.channel_touched = true;
    self.all_channels = false;
    if !self.channel_li.contains(&pattern) {
      self.channel_li.push(pattern);
    }
    Ok(())
  }

  fn push_category(&mut self, raw: &[u8], allow: bool) -> Result<()> {
    let category = category_flag(raw).ok_or(Error::Protocol("unknown ACL command category"))?;
    self.command_touched = true;
    if !allow {
      self.command_rule_li.retain(|rule| match &rule.target {
        CommandTarget::FirstArg { name, .. } => !command_category_li(name, None).contains(category),
        _ => true,
      });
    }
    self.command_rule_li.push(CommandRule {
      target: CommandTarget::Category(category),
      allow,
    });
    Ok(())
  }

  fn push_command(&mut self, raw: &[u8], allow: bool) -> Result<()> {
    if raw.is_empty() {
      return Err(Error::Protocol("empty ACL command pattern"));
    }
    let (name, sub) = match raw.iter().position(|byte| *byte == b'|') {
      Some(idx) => {
        let name = raw.get(..idx).unwrap_or(&[]);
        let sub = raw.get(idx + 1..).unwrap_or(&[]);
        if name.is_empty() || sub.is_empty() || sub.contains(&b'|') {
          return Err(Error::Protocol("invalid ACL command pattern"));
        }
        (name, Some(sub))
      }
      None => (raw, None),
    };
    if !command_known(name) {
      return Err(Error::Protocol("unknown ACL command"));
    }
    let mut upper_name = name.to_vec();
    upper_name.make_ascii_uppercase();
    let target = match sub {
      Some(sub) => {
        let mut upper_sub = sub.to_vec();
        upper_sub.make_ascii_uppercase();
        if allow && !subcommand_known(name, sub) && !command_has_sub(name) {
          CommandTarget::FirstArg {
            name: upper_name,
            arg: upper_sub,
          }
        } else {
          if !subcommand_known(name, sub) {
            return Err(Error::Protocol("unknown ACL subcommand"));
          }
          CommandTarget::Command {
            name: upper_name,
            sub: Some(upper_sub),
          }
        }
      }
      None => CommandTarget::Command {
        name: upper_name,
        sub: None,
      },
    };
    self.command_touched = true;
    if !allow {
      self.command_rule_li.retain(|rule| match &rule.target {
        CommandTarget::FirstArg {
          name: rule_name,
          arg,
        } => {
          !rule_name.eq_ignore_ascii_case(name)
            || !sub.is_none_or(|sub| arg.eq_ignore_ascii_case(sub))
        }
        _ => true,
      });
    }
    self.command_rule_li.push(CommandRule { target, allow });
    Ok(())
  }
}

/// Parsed key permission prefix: bits and pattern tail.
type KeyPrefix<'a> = (u8, &'a [u8]);

/// Parses a `%R~`, `%W~`, `%RW~` or `%WR~` key permission prefix.
fn parse_permission_prefix(raw: &[u8]) -> Result<KeyPrefix<'_>> {
  if raw.first() != Some(&b'%') {
    return Err(Error::Protocol("invalid ACL key pattern"));
  }
  let mut perm = 0_u8;
  let mut idx = 1;
  while let Some(byte) = raw.get(idx) {
    if *byte == b'~' {
      idx += 1;
      break;
    }
    match byte.to_ascii_uppercase() {
      b'R' if perm & PERM_READ == 0 => perm |= PERM_READ,
      b'W' if perm & PERM_WRITE == 0 => perm |= PERM_WRITE,
      _ => return Err(Error::Protocol("invalid ACL key permission")),
    }
    idx += 1;
  }
  if perm == 0 {
    return Err(Error::Protocol("invalid ACL key permission"));
  }
  let rest = raw.get(idx..).unwrap_or(&[]);
  Ok((perm, rest))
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

/// Parses one strict decimal logical database identifier.
fn parse_db_id(raw: &[u8]) -> Result<u64> {
  if raw.is_empty() {
    return Err(Error::Protocol("invalid ACL db pattern"));
  }
  let mut value = 0_u64;
  for byte in raw {
    if !byte.is_ascii_digit() {
      return Err(Error::Protocol("invalid ACL db pattern"));
    }
    value = value
      .checked_mul(10)
      .and_then(|acc| acc.checked_add(u64::from(byte - b'0')))
      .ok_or(Error::Protocol("ACL db id out of range"))?;
  }
  Ok(value)
}
