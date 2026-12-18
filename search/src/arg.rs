//! Sequential argument reader with contextual errors.

use core::result::Result as CoreResult;

use crate::error::{Error, Result};

/// Cursor over one command argument slice.
pub(crate) struct ArgReader<'a> {
  arg_li: &'a [&'a str],
  pos: usize,
}

impl<'a> ArgReader<'a> {
  /// Wraps one argument slice.
  pub(crate) fn new(arg_li: &'a [&'a str]) -> Self {
    Self { arg_li, pos: 0 }
  }

  /// Whether more arguments remain.
  pub(crate) fn has_next(&self) -> bool {
    self.pos < self.arg_li.len()
  }

  /// Borrows the next argument without consuming it.
  pub(crate) fn peek(&self) -> Option<&'a str> {
    self.arg_li.get(self.pos).copied()
  }

  /// Consumes the next argument.
  pub(crate) fn next(&mut self, what: &str) -> Result<&'a str> {
    let value = self
      .arg_li
      .get(self.pos)
      .copied()
      .ok_or_else(|| Error::Schema(Box::from(format!("missing {what}"))))?;
    self.pos += 1;
    Ok(value)
  }

  /// Whether the next argument equals `expected`, ignoring case.
  pub(crate) fn peek_is(&self, expected: &str) -> bool {
    self
      .arg_li
      .get(self.pos)
      .is_some_and(|value| value.eq_ignore_ascii_case(expected))
  }

  /// Consumes and parses one `usize`.
  pub(crate) fn usize(&mut self, what: &str) -> Result<usize> {
    let raw = self.next(what)?;
    raw
      .parse::<usize>()
      .map_err(|_| Error::Schema(Box::from(format!("invalid {what}"))))
  }
}

/// Parses one unsigned decimal argument and reports the failing field.
///
/// Every search parser shares this helper, which delegates to the strict
/// shared wire grammar: a leading plus sign, redundant leading zeroes and any
/// non-digit byte are rejected. The caller supplies its own error constructor
/// to keep the command-specific context.
pub(crate) fn parse_u64<E>(
  raw: &str,
  what: &str,
  err: impl FnOnce(String) -> E,
) -> CoreResult<u64, E> {
  anydb_base::parse_u64(raw.as_bytes()).ok_or_else(|| err(format!("invalid {what}")))
}
