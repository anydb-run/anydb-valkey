//! Deterministic single-pass Lua 5.1 lexer.
//!
//! The lexer walks the source bytes once, tracking the line number for
//! diagnostics. Long strings and long comments share the same bracket-level
//! scan, so `[[...]]` and `[=[...]=]` need no second pass.

use core::str;

use anydb_base::cpu;

use crate::{Error, Result};

/// One lexical token.
#[derive(Debug, Clone, PartialEq)]
pub enum Token {
  /// End of input.
  Eof,
  /// Identifier or keyword name.
  Name(Box<str>),
  /// Numeric literal.
  Number(f64),
  /// Binary string literal contents.
  Str(Box<[u8]>),
  /// `and`
  And,
  /// `break`
  Break,
  /// `do`
  Do,
  /// `else`
  Else,
  /// `elseif`
  Elseif,
  /// `end`
  End,
  /// `false`
  False,
  /// `for`
  For,
  /// `function`
  Function,
  /// `if`
  If,
  /// `in`
  In,
  /// `local`
  Local,
  /// `nil`
  Nil,
  /// `not`
  Not,
  /// `or`
  Or,
  /// `repeat`
  Repeat,
  /// `return`
  Return,
  /// `then`
  Then,
  /// `true`
  True,
  /// `until`
  Until,
  /// `while`
  While,
  /// `+`
  Plus,
  /// `-`
  Minus,
  /// `*`
  Star,
  /// `/`
  Slash,
  /// `%`
  Percent,
  /// `^`
  Caret,
  /// `#`
  Hash,
  /// `==`
  Eq,
  /// `~=`
  Ne,
  /// `<=`
  Le,
  /// `>=`
  Ge,
  /// `<`
  Lt,
  /// `>`
  Gt,
  /// `=`
  Assign,
  /// `(`
  LParen,
  /// `)`
  RParen,
  /// `{`
  LBrace,
  /// `}`
  RBrace,
  /// `[`
  LBracket,
  /// `]`
  RBracket,
  /// `;`
  Semi,
  /// `:`
  Colon,
  /// `,`
  Comma,
  /// `.`
  Dot,
  /// `..`
  DotDot,
  /// `...`
  Ellipsis,
}

impl Token {
  /// Human readable name used in parse errors.
  #[must_use]
  pub fn label(&self) -> &'static str {
    match self {
      Self::Eof => "end of input",
      Self::Name(_) => "name",
      Self::Number(_) => "number",
      Self::Str(_) => "string",
      Self::And => "and",
      Self::Break => "break",
      Self::Do => "do",
      Self::Else => "else",
      Self::Elseif => "elseif",
      Self::End => "end",
      Self::False => "false",
      Self::For => "for",
      Self::Function => "function",
      Self::If => "if",
      Self::In => "in",
      Self::Local => "local",
      Self::Nil => "nil",
      Self::Not => "not",
      Self::Or => "or",
      Self::Repeat => "repeat",
      Self::Return => "return",
      Self::Then => "then",
      Self::True => "true",
      Self::Until => "until",
      Self::While => "while",
      Self::Plus => "+",
      Self::Minus => "-",
      Self::Star => "*",
      Self::Slash => "/",
      Self::Percent => "%",
      Self::Caret => "^",
      Self::Hash => "#",
      Self::Eq => "==",
      Self::Ne => "~=",
      Self::Le => "<=",
      Self::Ge => ">=",
      Self::Lt => "<",
      Self::Gt => ">",
      Self::Assign => "=",
      Self::LParen => "(",
      Self::RParen => ")",
      Self::LBrace => "{",
      Self::RBrace => "}",
      Self::LBracket => "[",
      Self::RBracket => "]",
      Self::Semi => ";",
      Self::Colon => ":",
      Self::Comma => ",",
      Self::Dot => ".",
      Self::DotDot => "..",
      Self::Ellipsis => "...",
    }
  }
}

/// One token with its source line.
#[derive(Debug, Clone, PartialEq)]
pub struct Tok {
  /// Token payload.
  pub tok: Token,
  /// One-based source line.
  pub line: u32,
}

/// Byte-oriented Lua 5.1 lexer.
pub struct Lexer<'a> {
  src: &'a [u8],
  pos: usize,
  line: u32,
}

impl<'a> Lexer<'a> {
  /// Creates a lexer over one source slice.
  #[inline]
  #[must_use]
  pub fn new(src: &'a [u8]) -> Self {
    Self {
      src,
      pos: 0,
      line: 1,
    }
  }

  /// Reads the next token.
  pub fn next_tok(&mut self) -> Result<Tok> {
    cpu::checkpoint()?;
    self.skip_space()?;
    let line = self.line;
    let Some(&byte) = self.src.get(self.pos) else {
      return Ok(Tok {
        tok: Token::Eof,
        line,
      });
    };
    if byte.is_ascii_alphabetic() || byte == b'_' {
      return Ok(Tok {
        tok: self.ident(),
        line,
      });
    }
    if byte.is_ascii_digit()
      || (byte == b'.' && self.src.get(self.pos + 1).is_some_and(u8::is_ascii_digit))
    {
      return Ok(Tok {
        tok: Token::Number(self.number()?),
        line,
      });
    }
    if byte == b'"' || byte == b'\'' {
      return Ok(Tok {
        tok: Token::Str(self.short_str(byte)?),
        line,
      });
    }
    let long_level = if byte == b'[' { self.long_open() } else { None };
    if let Some(level) = long_level {
      return Ok(Tok {
        tok: Token::Str(self.long_str(level)?),
        line,
      });
    }
    self.pos += 1;
    let tok = match byte {
      b'+' => Token::Plus,
      b'-' => Token::Minus,
      b'*' => Token::Star,
      b'/' => Token::Slash,
      b'%' => Token::Percent,
      b'^' => Token::Caret,
      b'#' => Token::Hash,
      b'(' => Token::LParen,
      b')' => Token::RParen,
      b'{' => Token::LBrace,
      b'}' => Token::RBrace,
      b']' => Token::RBracket,
      b';' => Token::Semi,
      b':' => Token::Colon,
      b',' => Token::Comma,
      b'=' => {
        if self.eat(b'=') {
          Token::Eq
        } else {
          Token::Assign
        }
      }
      b'~' => {
        if self.eat(b'=') {
          Token::Ne
        } else {
          return Err(self.err("expected '=' after '~'"));
        }
      }
      b'<' => {
        if self.eat(b'=') {
          Token::Le
        } else {
          Token::Lt
        }
      }
      b'>' => {
        if self.eat(b'=') {
          Token::Ge
        } else {
          Token::Gt
        }
      }
      b'.' => {
        if self.eat(b'.') {
          if self.eat(b'.') {
            Token::Ellipsis
          } else {
            Token::DotDot
          }
        } else {
          Token::Dot
        }
      }
      b'[' => Token::LBracket,
      _ => return Err(self.err("unexpected character")),
    };
    Ok(Tok { tok, line })
  }

  fn err(&self, msg: &str) -> Error {
    let mut text = String::with_capacity(msg.len() + 16);
    text.push_str("line ");
    text.push_str(&self.line.to_string());
    text.push_str(": ");
    text.push_str(msg);
    Error::Syntax(text.into_boxed_str())
  }

  #[inline]
  fn eat(&mut self, byte: u8) -> bool {
    if self.src.get(self.pos) == Some(&byte) {
      self.pos += 1;
      true
    } else {
      false
    }
  }

  #[inline]
  fn peek(&self) -> Option<u8> {
    self.src.get(self.pos).copied()
  }

  fn skip_space(&mut self) -> Result<()> {
    loop {
      match self.peek() {
        Some(b'\n') => {
          self.pos += 1;
          self.line += 1;
        }
        Some(b' ' | b'\t' | b'\r' | 0x0b | 0x0c) => self.pos += 1,
        Some(b'-') if self.src.get(self.pos + 1) == Some(&b'-') => {
          self.pos += 2;
          if let Some(level) = self.long_open() {
            self.skip_long(level)?;
          } else {
            while let Some(byte) = self.peek() {
              self.pos += 1;
              if byte == b'\n' {
                self.line += 1;
                break;
              }
            }
          }
        }
        _ => return Ok(()),
      }
    }
  }

  fn ident(&mut self) -> Token {
    let start = self.pos;
    while let Some(byte) = self.peek() {
      if byte.is_ascii_alphanumeric() || byte == b'_' {
        self.pos += 1;
      } else {
        break;
      }
    }
    let raw = self.src.get(start..self.pos).unwrap_or(&[]);
    match raw {
      b"and" => Token::And,
      b"break" => Token::Break,
      b"do" => Token::Do,
      b"else" => Token::Else,
      b"elseif" => Token::Elseif,
      b"end" => Token::End,
      b"false" => Token::False,
      b"for" => Token::For,
      b"function" => Token::Function,
      b"if" => Token::If,
      b"in" => Token::In,
      b"local" => Token::Local,
      b"nil" => Token::Nil,
      b"not" => Token::Not,
      b"or" => Token::Or,
      b"repeat" => Token::Repeat,
      b"return" => Token::Return,
      b"then" => Token::Then,
      b"true" => Token::True,
      b"until" => Token::Until,
      b"while" => Token::While,
      _ => Token::Name(
        raw
          .iter()
          .map(|&byte| char::from(byte))
          .collect::<String>()
          .into_boxed_str(),
      ),
    }
  }

  fn number(&mut self) -> Result<f64> {
    let start = self.pos;
    if self.peek() == Some(b'0') && matches!(self.src.get(self.pos + 1), Some(b'x' | b'X')) {
      self.pos += 2;
      let digit_start = self.pos;
      while self.peek().is_some_and(|byte| byte.is_ascii_hexdigit()) {
        self.pos += 1;
      }
      if self.pos == digit_start {
        return Err(self.err("malformed hexadecimal number"));
      }
      let raw = self.src.get(digit_start..self.pos).unwrap_or(&[]);
      let text = str::from_utf8(raw).map_err(|_| self.err("malformed hexadecimal number"))?;
      let value =
        u64::from_str_radix(text, 16).map_err(|_| self.err("malformed hexadecimal number"))?;
      return Ok(value as f64);
    }
    while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
      self.pos += 1;
    }
    if self.peek() == Some(b'.') && self.src.get(self.pos + 1) != Some(&b'.') {
      self.pos += 1;
      while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
        self.pos += 1;
      }
    }
    if matches!(self.peek(), Some(b'e' | b'E')) {
      self.pos += 1;
      if matches!(self.peek(), Some(b'+' | b'-')) {
        self.pos += 1;
      }
      let exp = self.pos;
      while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
        self.pos += 1;
      }
      if self.pos == exp {
        return Err(self.err("malformed exponent"));
      }
    }
    let raw = self.src.get(start..self.pos).unwrap_or(&[]);
    let text = str::from_utf8(raw).map_err(|_| self.err("malformed number literal"))?;
    text
      .parse::<f64>()
      .map_err(|_| self.err("malformed number literal"))
  }

  fn short_str(&mut self, quote: u8) -> Result<Box<[u8]>> {
    self.pos += 1;
    let mut out: Vec<u8> = Vec::new();
    loop {
      let Some(byte) = self.peek() else {
        return Err(self.err("unfinished string"));
      };
      self.pos += 1;
      match byte {
        b'\n' => {
          self.line += 1;
          return Err(self.err("unfinished string"));
        }
        b'\r' => return Err(self.err("unfinished string")),
        raw if raw == quote => return Ok(out.into_boxed_slice()),
        b'\\' => self.escape(&mut out)?,
        raw => out.push(raw),
      }
    }
  }

  fn escape(&mut self, out: &mut Vec<u8>) -> Result<()> {
    let Some(byte) = self.peek() else {
      return Err(self.err("unfinished escape"));
    };
    self.pos += 1;
    match byte {
      b'a' => out.push(0x07),
      b'b' => out.push(0x08),
      b'f' => out.push(0x0c),
      b'n' => out.push(b'\n'),
      b'r' => out.push(b'\r'),
      b't' => out.push(b'\t'),
      b'v' => out.push(0x0b),
      b'\n' => {
        out.push(b'\n');
        self.line += 1;
      }
      b'\r' => {
        if self.peek() == Some(b'\n') {
          self.pos += 1;
        }
        out.push(b'\n');
        self.line += 1;
      }
      b'0'..=b'9' => {
        let mut code = u32::from(byte - b'0');
        let mut cnt = 1;
        while cnt < 3 {
          let Some(next) = self.peek() else { break };
          if !next.is_ascii_digit() {
            break;
          }
          self.pos += 1;
          code = code * 10 + u32::from(next - b'0');
          cnt += 1;
        }
        if code > 255 {
          return Err(self.err("decimal escape is too large"));
        }
        out.push(code as u8);
      }
      other => out.push(other),
    }
    Ok(())
  }

  fn long_open(&self) -> Option<usize> {
    if self.src.get(self.pos) != Some(&b'[') {
      return None;
    }
    let mut idx = self.pos + 1;
    let mut level = 0;
    while self.src.get(idx) == Some(&b'=') {
      level += 1;
      idx += 1;
    }
    (self.src.get(idx) == Some(&b'[')).then_some(level)
  }

  fn skip_long(&mut self, level: usize) -> Result<()> {
    self.pos += level + 2;
    loop {
      let Some(byte) = self.peek() else {
        return Err(self.err("unfinished long comment"));
      };
      self.pos += 1;
      if byte == b'\n' {
        self.line += 1;
      } else if byte == b']' {
        let mut idx = self.pos;
        let mut seen = 0;
        while seen < level && self.src.get(idx) == Some(&b'=') {
          seen += 1;
          idx += 1;
        }
        if seen == level && self.src.get(idx) == Some(&b']') {
          self.pos = idx + 1;
          return Ok(());
        }
      }
    }
  }

  fn long_str(&mut self, level: usize) -> Result<Box<[u8]>> {
    self.pos += level + 2;
    if self.peek() == Some(b'\n') {
      self.pos += 1;
      self.line += 1;
    } else if self.peek() == Some(b'\r') {
      self.pos += 1;
      if self.peek() == Some(b'\n') {
        self.pos += 1;
      }
      self.line += 1;
    }
    let mut out: Vec<u8> = Vec::new();
    loop {
      let Some(byte) = self.peek() else {
        return Err(self.err("unfinished long string"));
      };
      if byte == b']' {
        let mut idx = self.pos + 1;
        let mut seen = 0;
        while seen < level && self.src.get(idx) == Some(&b'=') {
          seen += 1;
          idx += 1;
        }
        if seen == level && self.src.get(idx) == Some(&b']') {
          self.pos = idx + 1;
          return Ok(out.into_boxed_slice());
        }
        self.pos += 1;
        out.push(b']');
        continue;
      }
      self.pos += 1;
      match byte {
        b'\r' => {
          if self.peek() == Some(b'\n') {
            self.pos += 1;
          }
          out.push(b'\n');
          self.line += 1;
        }
        b'\n' => {
          out.push(b'\n');
          self.line += 1;
        }
        other => out.push(other),
      }
    }
  }
}
