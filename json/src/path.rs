//! RFC 9535 JSONPath parser.
//!
//! Only the standard `$` root grammar is accepted. The legacy dot-prefixed
//! paths (`.a.b`, `a.b[0]`), the empty path and the single root dot are
//! deliberately rejected instead of being translated, so one grammar and one
//! evaluation cost cover every command.

use core::str::from_utf8;

use anydb_base::cpu;

use crate::error::{Error, Result};

/// Maximum nesting of one filter expression.
///
/// The filter grammar is recursive, so a path with thousands of parentheses
/// would otherwise drive the parser into a stack overflow. A filter deeper
/// than this is rejected as malformed.
const MAX_FILTER_DEPTH: u32 = 32;

/// Parsed JSONPath query.
#[derive(Debug, Clone, PartialEq)]
pub struct JsonPath {
  pub(crate) seg_li: Vec<Seg>,
}

impl JsonPath {
  /// Whether this query addresses the document root directly.
  #[inline]
  #[must_use]
  pub fn is_root(&self) -> bool {
    self.seg_li.is_empty()
  }
}

/// One path segment: a child step or a descendant step.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Seg {
  /// Applies its selectors to the current node.
  Child(Vec<Selector>),
  /// Applies its selectors to every node in the subtree.
  Descendant(Vec<Selector>),
}

/// One selector inside a segment.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Selector {
  /// Object member name.
  Name(String),
  /// Array index, negative from the end.
  Index(i64),
  /// Array slice.
  Slice(SliceSpec),
  /// Every array element or object member.
  Wildcard,
  /// Filter expression.
  Filter(Filter),
}

/// Array slice bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SliceSpec {
  /// Inclusive start, negative from the end.
  pub start: Option<i64>,
  /// Exclusive end, negative from the end.
  pub end: Option<i64>,
  /// Signed step; zero selects nothing.
  pub step: Option<i64>,
}

/// Boolean filter expression.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Filter {
  /// Logical or.
  Or(Box<Filter>, Box<Filter>),
  /// Logical and.
  And(Box<Filter>, Box<Filter>),
  /// Logical not.
  Not(Box<Filter>),
  /// Path existence test.
  Exists(TestPath),
  /// Comparison between two operands.
  Compare(Operand, CmpOp, Operand),
}

/// Operand of a filter comparison.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Operand {
  /// Relative or absolute path.
  Path(TestPath),
  /// Literal value.
  Literal(Literal),
}

/// Simple path used inside a filter.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TestPath {
  /// Whether the path starts at `$` instead of `@`.
  pub root: bool,
  pub seg_li: Vec<TestSeg>,
}

/// One simple filter path step.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum TestSeg {
  /// Object member name.
  Key(String),
  /// Array index.
  Index(i64),
}

/// Comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CmpOp {
  /// Equal.
  Eq,
  /// Not equal.
  Ne,
  /// Less than.
  Lt,
  /// Less than or equal.
  Le,
  /// Greater than.
  Gt,
  /// Greater than or equal.
  Ge,
}

/// Literal operand of a filter.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Literal {
  /// JSON null.
  Null,
  /// JSON boolean.
  Bool(bool),
  /// Integer literal.
  Int(i64),
  /// Floating-point literal.
  Float(f64),
  /// String literal.
  Text(String),
}

/// Parses one JSONPath query. The trimmed query must start with `$`.
pub fn parse_path(raw: &str) -> Result<JsonPath> {
  Parser::new(raw.trim()).parse()
}

struct Parser<'a> {
  bytes: &'a [u8],
  pos: usize,
}

impl<'a> Parser<'a> {
  #[inline]
  const fn new(text: &'a str) -> Self {
    Self {
      bytes: text.as_bytes(),
      pos: 0,
    }
  }

  fn parse(mut self) -> Result<JsonPath> {
    if self.bytes.first() != Some(&b'$') {
      return Err(Error::Path("json path must start with '$'".into()));
    }
    self.pos = 1;
    let mut seg_li = Vec::new();
    while self.pos < self.bytes.len() {
      cpu::checkpoint()?;
      match self.bytes[self.pos] {
        b'.' => {
          self.pos += 1;
          if self.bytes.get(self.pos) == Some(&b'.') {
            self.pos += 1;
            seg_li.push(Seg::Descendant(self.parse_descendant()?));
          } else {
            seg_li.push(Seg::Child(self.parse_dot()?));
          }
        }
        b'[' => seg_li.push(Seg::Child(self.parse_bracket()?)),
        _ => return Err(Error::Path("unexpected character in json path".into())),
      }
    }
    Ok(JsonPath { seg_li })
  }

  fn parse_descendant(&mut self) -> Result<Vec<Selector>> {
    if self.bytes.get(self.pos) == Some(&b'[') {
      return self.parse_bracket();
    }
    self.parse_dot()
  }

  fn parse_dot(&mut self) -> Result<Vec<Selector>> {
    if self.bytes.get(self.pos) == Some(&b'*') {
      self.pos += 1;
      return Ok(vec![Selector::Wildcard]);
    }
    let start = self.pos;
    while self.pos < self.bytes.len() && is_name_byte(self.bytes[self.pos]) {
      self.pos += 1;
    }
    if start == self.pos {
      return Err(Error::Path("missing member name after dot".into()));
    }
    let name = from_utf8(&self.bytes[start..self.pos])
      .map_err(|_| Error::Path("member name is not utf-8".into()))?;
    Ok(vec![Selector::Name(name.to_owned())])
  }

  fn parse_bracket(&mut self) -> Result<Vec<Selector>> {
    self.take_byte(b'[')?;
    self.skip_ws();
    if self.bytes.get(self.pos) == Some(&b'*') {
      self.pos += 1;
      self.skip_ws();
      self.take_byte(b']')?;
      return Ok(vec![Selector::Wildcard]);
    }
    if self.bytes.get(self.pos) == Some(&b'?') {
      self.pos += 1;
      let filter = self.parse_filter()?;
      self.skip_ws();
      self.take_byte(b']')?;
      return Ok(vec![Selector::Filter(filter)]);
    }
    let mut out = Vec::new();
    loop {
      cpu::checkpoint()?;
      self.skip_ws();
      out.push(self.parse_selector()?);
      self.skip_ws();
      match self.bytes.get(self.pos) {
        Some(b',') => self.pos += 1,
        Some(b']') => {
          self.pos += 1;
          return Ok(out);
        }
        _ => return Err(Error::Path("malformed selector list".into())),
      }
    }
  }

  fn parse_selector(&mut self) -> Result<Selector> {
    match self.bytes.get(self.pos) {
      Some(b'\'') | Some(b'"') => Ok(Selector::Name(self.parse_quoted()?)),
      Some(b':') => Ok(Selector::Slice(self.parse_slice(None)?)),
      Some(b'-') | Some(b'0'..=b'9') => {
        let start = self.parse_int()?;
        self.skip_ws();
        if self.bytes.get(self.pos) == Some(&b':') {
          Ok(Selector::Slice(self.parse_slice(Some(start))?))
        } else {
          Ok(Selector::Index(start))
        }
      }
      _ => Err(Error::Path("unsupported selector".into())),
    }
  }

  fn parse_slice(&mut self, start: Option<i64>) -> Result<SliceSpec> {
    self.take_byte(b':')?;
    self.skip_ws();
    let end = if self.at_int() {
      Some(self.parse_int()?)
    } else {
      None
    };
    self.skip_ws();
    let step = if self.bytes.get(self.pos) == Some(&b':') {
      self.pos += 1;
      self.skip_ws();
      if self.at_int() {
        Some(self.parse_int()?)
      } else {
        None
      }
    } else {
      None
    };
    Ok(SliceSpec { start, end, step })
  }

  fn parse_filter(&mut self) -> Result<Filter> {
    self.skip_ws();
    self.parse_or(0)
  }

  fn parse_or(&mut self, depth: u32) -> Result<Filter> {
    let depth = self.filter_depth(depth)?;
    let mut left = self.parse_and(depth)?;
    loop {
      self.skip_ws();
      if !self.eat(b"||") {
        return Ok(left);
      }
      let right = self.parse_and(depth)?;
      left = Filter::Or(Box::new(left), Box::new(right));
    }
  }

  fn parse_and(&mut self, depth: u32) -> Result<Filter> {
    let mut left = self.parse_unary(depth)?;
    loop {
      self.skip_ws();
      if !self.eat(b"&&") {
        return Ok(left);
      }
      let right = self.parse_unary(depth)?;
      left = Filter::And(Box::new(left), Box::new(right));
    }
  }

  fn parse_unary(&mut self, depth: u32) -> Result<Filter> {
    self.skip_ws();
    if self.eat(b"!") {
      let inner = self.parse_unary(self.filter_depth(depth)?)?;
      return Ok(Filter::Not(Box::new(inner)));
    }
    if self.bytes.get(self.pos) == Some(&b'(') {
      self.pos += 1;
      let filter = self.parse_or(depth)?;
      self.skip_ws();
      self.take_byte(b')')?;
      return Ok(filter);
    }
    self.parse_comparison()
  }

  /// Advances the filter nesting counter, rejecting an over-deep expression.
  fn filter_depth(&self, depth: u32) -> Result<u32> {
    let next = depth.saturating_add(1);
    if next > MAX_FILTER_DEPTH {
      return Err(Error::Path("filter expression is too deep".into()));
    }
    Ok(next)
  }

  fn parse_comparison(&mut self) -> Result<Filter> {
    let left = self.parse_operand()?;
    self.skip_ws();
    let Some(op) = self.parse_cmp_op() else {
      return match left {
        Operand::Path(path) => Ok(Filter::Exists(path)),
        Operand::Literal(_) => Err(Error::Path("literal is not a filter test".into())),
      };
    };
    let right = self.parse_operand()?;
    Ok(Filter::Compare(left, op, right))
  }

  fn parse_operand(&mut self) -> Result<Operand> {
    self.skip_ws();
    match self.bytes.get(self.pos) {
      Some(b'@') | Some(b'$') => Ok(Operand::Path(self.parse_test_path()?)),
      Some(b'\'') | Some(b'"') => Ok(Operand::Literal(Literal::Text(self.parse_quoted()?))),
      Some(b't') | Some(b'f') | Some(b'n') => self.parse_keyword(),
      Some(b'-') | Some(b'0'..=b'9') => self.parse_number(),
      _ => Err(Error::Path("unsupported filter operand".into())),
    }
  }

  fn parse_keyword(&mut self) -> Result<Operand> {
    if self.eat(b"true") {
      return Ok(Operand::Literal(Literal::Bool(true)));
    }
    if self.eat(b"false") {
      return Ok(Operand::Literal(Literal::Bool(false)));
    }
    if self.eat(b"null") {
      return Ok(Operand::Literal(Literal::Null));
    }
    Err(Error::Path("unknown filter literal".into()))
  }

  fn parse_number(&mut self) -> Result<Operand> {
    let start = self.pos;
    if self.bytes.get(self.pos) == Some(&b'-') {
      self.pos += 1;
    }
    while matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
      self.pos += 1;
    }
    let mut float = false;
    if self.bytes.get(self.pos) == Some(&b'.') {
      float = true;
      self.pos += 1;
      while matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
        self.pos += 1;
      }
    }
    if matches!(self.bytes.get(self.pos), Some(b'e') | Some(b'E')) {
      float = true;
      self.pos += 1;
      if matches!(self.bytes.get(self.pos), Some(b'+') | Some(b'-')) {
        self.pos += 1;
      }
      while matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
        self.pos += 1;
      }
    }
    let text = from_utf8(&self.bytes[start..self.pos])
      .map_err(|_| Error::Path("number is not utf-8".into()))?;
    if float {
      let value = text
        .parse::<f64>()
        .map_err(|_| Error::Path("invalid float literal".into()))?;
      Ok(Operand::Literal(Literal::Float(value)))
    } else {
      let value = text
        .parse::<i64>()
        .map_err(|_| Error::Path("invalid integer literal".into()))?;
      Ok(Operand::Literal(Literal::Int(value)))
    }
  }

  fn parse_test_path(&mut self) -> Result<TestPath> {
    let root = self.bytes[self.pos] == b'$';
    self.pos += 1;
    let mut seg_li = Vec::new();
    loop {
      self.skip_ws();
      match self.bytes.get(self.pos) {
        Some(b'.') => {
          self.pos += 1;
          let start = self.pos;
          while self.pos < self.bytes.len() && is_name_byte(self.bytes[self.pos]) {
            self.pos += 1;
          }
          if start == self.pos {
            return Err(Error::Path("missing filter member name".into()));
          }
          let name = from_utf8(&self.bytes[start..self.pos])
            .map_err(|_| Error::Path("filter name is not utf-8".into()))?;
          seg_li.push(TestSeg::Key(name.to_owned()));
        }
        Some(b'[') => {
          self.pos += 1;
          self.skip_ws();
          if matches!(self.bytes.get(self.pos), Some(b'\'') | Some(b'"')) {
            seg_li.push(TestSeg::Key(self.parse_quoted()?));
          } else {
            seg_li.push(TestSeg::Index(self.parse_int()?));
          }
          self.skip_ws();
          self.take_byte(b']')?;
        }
        _ => return Ok(TestPath { root, seg_li }),
      }
    }
  }

  fn parse_cmp_op(&mut self) -> Option<CmpOp> {
    let rest = self.bytes.get(self.pos..)?;
    let (op, len) = if rest.starts_with(b"==") {
      (CmpOp::Eq, 2)
    } else if rest.starts_with(b"!=") {
      (CmpOp::Ne, 2)
    } else if rest.starts_with(b"<=") {
      (CmpOp::Le, 2)
    } else if rest.starts_with(b">=") {
      (CmpOp::Ge, 2)
    } else if rest.starts_with(b"<") {
      (CmpOp::Lt, 1)
    } else if rest.starts_with(b">") {
      (CmpOp::Gt, 1)
    } else {
      return None;
    };
    self.pos += len;
    Some(op)
  }

  fn parse_quoted(&mut self) -> Result<String> {
    let quote = self.bytes[self.pos];
    self.pos += 1;
    let mut out = Vec::new();
    while let Some(byte) = self.bytes.get(self.pos).copied() {
      cpu::checkpoint()?;
      self.pos += 1;
      match byte {
        b'\\' => {
          let esc = *self
            .bytes
            .get(self.pos)
            .ok_or_else(|| Error::Path("unterminated escape".into()))?;
          self.pos += 1;
          match esc {
            b'\'' => out.push(b'\''),
            b'"' => out.push(b'"'),
            b'\\' => out.push(b'\\'),
            b'/' => out.push(b'/'),
            b'b' => out.push(0x08),
            b'f' => out.push(0x0C),
            b'n' => out.push(b'\n'),
            b'r' => out.push(b'\r'),
            b't' => out.push(b'\t'),
            b'u' => {
              let ch = self.parse_unicode_escape()?;
              let mut buf = [0_u8; 4];
              out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            }
            _ => return Err(Error::Path("unknown string escape".into())),
          }
        }
        value if value == quote => {
          return String::from_utf8(out)
            .map_err(|_| Error::Path("string literal is not utf-8".into()));
        }
        value => out.push(value),
      }
    }
    Err(Error::Path("unterminated string literal".into()))
  }

  fn parse_unicode_escape(&mut self) -> Result<char> {
    let end = self
      .pos
      .checked_add(4)
      .ok_or(Error::Path("bad escape".into()))?;
    let raw = self
      .bytes
      .get(self.pos..end)
      .ok_or_else(|| Error::Path("short unicode escape".into()))?;
    self.pos = end;
    let text = from_utf8(raw).map_err(|_| Error::Path("bad escape".into()))?;
    let code = u32::from_str_radix(text, 16).map_err(|_| Error::Path("bad escape".into()))?;
    char::from_u32(code).ok_or_else(|| Error::Path("bad escape code point".into()))
  }

  fn parse_int(&mut self) -> Result<i64> {
    let start = self.pos;
    if self.bytes.get(self.pos) == Some(&b'-') {
      self.pos += 1;
    }
    let digits = self.pos;
    while matches!(self.bytes.get(self.pos), Some(b'0'..=b'9')) {
      self.pos += 1;
    }
    if digits == self.pos {
      return Err(Error::Path("missing array index".into()));
    }
    let text = from_utf8(&self.bytes[start..self.pos])
      .map_err(|_| Error::Path("index is not utf-8".into()))?;
    text
      .parse::<i64>()
      .map_err(|_| Error::Path("array index out of range".into()))
  }

  #[inline]
  fn at_int(&self) -> bool {
    matches!(self.bytes.get(self.pos), Some(b'-') | Some(b'0'..=b'9'))
  }

  fn skip_ws(&mut self) {
    while matches!(self.bytes.get(self.pos), Some(b' ' | b'\t' | b'\n' | b'\r')) {
      self.pos += 1;
    }
  }

  fn eat(&mut self, token: &[u8]) -> bool {
    if self
      .bytes
      .get(self.pos..)
      .is_some_and(|rest| rest.starts_with(token))
    {
      self.pos += token.len();
      return true;
    }
    false
  }

  fn take_byte(&mut self, byte: u8) -> Result<()> {
    if self.bytes.get(self.pos) == Some(&byte) {
      self.pos += 1;
      return Ok(());
    }
    Err(Error::Path("unexpected end of json path".into()))
  }
}

#[inline]
const fn is_name_byte(byte: u8) -> bool {
  !matches!(
    byte,
    b'.'
      | b'['
      | b']'
      | b' '
      | b'\t'
      | b'\n'
      | b'\r'
      | b'('
      | b')'
      | b'<'
      | b'>'
      | b'='
      | b'!'
      | b'&'
      | b'|'
      | b','
  )
}
