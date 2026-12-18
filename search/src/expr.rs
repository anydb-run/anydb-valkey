//! Small bounded expression language for `APPLY` and `FILTER`.

use std::collections::BTreeMap;

use crate::{
  error::{Error, Result},
  value::AggValue,
};

/// Maximum expression nesting depth.
pub const MAX_EXPR_DEPTH: usize = 64;
/// Maximum expression token count.
pub const MAX_EXPR_TOKEN: usize = 1_024;

/// Unary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnOp {
  /// Arithmetic negation.
  Neg,
  /// Boolean negation.
  Not,
}

/// Binary operators.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
  /// Addition.
  Add,
  /// Subtraction.
  Sub,
  /// Multiplication.
  Mul,
  /// Division.
  Div,
  /// Equality.
  Eq,
  /// Inequality.
  Ne,
  /// Less than.
  Lt,
  /// Less than or equal.
  Le,
  /// Greater than.
  Gt,
  /// Greater than or equal.
  Ge,
  /// Boolean conjunction.
  And,
  /// Boolean disjunction.
  Or,
}

/// Scalar function supported by `APPLY` and `FILTER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FuncKind {
  /// Uppercase text.
  Upper,
  /// Lowercase text.
  Lower,
  /// Absolute numeric value.
  Abs,
  /// Square root.
  Sqrt,
  /// Natural logarithm.
  Log,
  /// Exponential.
  Exp,
  /// Largest integer not greater than the value.
  Floor,
  /// Smallest integer not less than the value.
  Ceil,
  /// Character count of text.
  Length,
}

impl FuncKind {
  /// Parses one function name.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("upper") {
      Some(Self::Upper)
    } else if raw.eq_ignore_ascii_case("lower") {
      Some(Self::Lower)
    } else if raw.eq_ignore_ascii_case("abs") {
      Some(Self::Abs)
    } else if raw.eq_ignore_ascii_case("sqrt") {
      Some(Self::Sqrt)
    } else if raw.eq_ignore_ascii_case("log") {
      Some(Self::Log)
    } else if raw.eq_ignore_ascii_case("exp") {
      Some(Self::Exp)
    } else if raw.eq_ignore_ascii_case("floor") {
      Some(Self::Floor)
    } else if raw.eq_ignore_ascii_case("ceil") {
      Some(Self::Ceil)
    } else if raw.eq_ignore_ascii_case("length") {
      Some(Self::Length)
    } else {
      None
    }
  }
}

/// Parsed aggregate expression.
#[derive(Debug, Clone, PartialEq)]
pub enum Expr {
  /// `@field` lookup.
  Field(Box<str>),
  /// Literal scalar.
  Literal(AggValue),
  /// Unary operation.
  Unary(UnOp, Box<Self>),
  /// Binary operation.
  Binary(BinOp, Box<Self>, Box<Self>),
  /// Scalar function call.
  Func(FuncKind, Vec<Self>),
}

impl Expr {
  /// Parses one expression under the bounded grammar.
  pub fn parse(raw: &str) -> Result<Self> {
    let token_li = lex(raw)?;
    if token_li.is_empty() {
      return Err(Error::AggregateSyntax(Box::from("empty expression")));
    }
    let mut parser = ExprParser {
      token_li,
      pos: 0,
      depth: 0,
    };
    let expr = parser.parse(0)?;
    if parser.pos != parser.token_li.len() {
      return Err(Error::AggregateSyntax(Box::from(
        "trailing expression input",
      )));
    }
    Ok(expr)
  }

  /// Evaluates the expression against one aggregate row.
  #[must_use]
  pub(crate) fn eval(&self, value_map: &BTreeMap<Box<str>, AggValue>) -> AggValue {
    match self {
      Self::Field(name) => value_map.get(name).cloned().unwrap_or(AggValue::Null),
      Self::Literal(value) => value.clone(),
      Self::Unary(op, inner) => {
        let value = inner.eval(value_map);
        match op {
          UnOp::Neg => value
            .as_number()
            .map_or(AggValue::Null, |number| AggValue::Number(-number)),
          UnOp::Not => AggValue::Number(if value.truthy() { 0.0 } else { 1.0 }),
        }
      }
      Self::Binary(op, left, right) => {
        let left = left.eval(value_map);
        let right = right.eval(value_map);
        eval_binary(*op, &left, &right)
      }
      Self::Func(kind, arg_li) => eval_func(*kind, arg_li, value_map),
    }
  }
}

fn eval_func(
  kind: FuncKind,
  arg_li: &[Expr],
  value_map: &BTreeMap<Box<str>, AggValue>,
) -> AggValue {
  let first = arg_li.first().map(|arg| arg.eval(value_map));
  match kind {
    FuncKind::Upper | FuncKind::Lower => {
      let Some(AggValue::Text(text)) = first else {
        return AggValue::Null;
      };
      let value = if kind == FuncKind::Upper {
        text.to_uppercase()
      } else {
        text.to_lowercase()
      };
      AggValue::Text(Box::from(value))
    }
    FuncKind::Length => match first {
      Some(AggValue::Text(text)) => AggValue::Number(text.chars().count() as f64),
      _ => AggValue::Null,
    },
    FuncKind::Abs
    | FuncKind::Sqrt
    | FuncKind::Log
    | FuncKind::Exp
    | FuncKind::Floor
    | FuncKind::Ceil => {
      let Some(value) = first.and_then(|value| value.as_number()) else {
        return AggValue::Null;
      };
      let out = match kind {
        FuncKind::Abs => value.abs(),
        FuncKind::Sqrt => value.sqrt(),
        FuncKind::Log => value.ln(),
        FuncKind::Exp => value.exp(),
        FuncKind::Floor => value.floor(),
        FuncKind::Ceil => value.ceil(),
        _ => return AggValue::Null,
      };
      if out.is_finite() {
        AggValue::Number(out)
      } else {
        AggValue::Null
      }
    }
  }
}

fn eval_binary(op: BinOp, left: &AggValue, right: &AggValue) -> AggValue {
  match op {
    BinOp::And => AggValue::Number(if left.truthy() && right.truthy() {
      1.0
    } else {
      0.0
    }),
    BinOp::Or => AggValue::Number(if left.truthy() || right.truthy() {
      1.0
    } else {
      0.0
    }),
    BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => {
      if matches!(left, AggValue::Null) || matches!(right, AggValue::Null) {
        return AggValue::Number(0.0);
      }
      let flag = match op {
        BinOp::Eq => left == right,
        BinOp::Ne => left != right,
        BinOp::Lt => left < right,
        BinOp::Le => left <= right,
        BinOp::Gt => left > right,
        _ => left >= right,
      };
      AggValue::Number(if flag { 1.0 } else { 0.0 })
    }
    BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Div => {
      let (Some(left), Some(right)) = (left.as_number(), right.as_number()) else {
        return AggValue::Null;
      };
      let value = match op {
        BinOp::Add => left + right,
        BinOp::Sub => left - right,
        BinOp::Mul => left * right,
        _ if right == 0.0 => return AggValue::Null,
        _ => left / right,
      };
      if value.is_finite() {
        AggValue::Number(value)
      } else {
        AggValue::Null
      }
    }
  }
}

#[derive(Debug, Clone, PartialEq)]
enum Token {
  Number(f64),
  Field(Box<str>),
  Text(Box<str>),
  Plus,
  Minus,
  Star,
  Slash,
  LParen,
  RParen,
  Eq,
  Ne,
  Lt,
  Le,
  Gt,
  Ge,
  And,
  Or,
  Not,
  Ident(Box<str>),
}

fn lex(raw: &str) -> Result<Vec<Token>> {
  let char_li: Vec<char> = raw.chars().collect();
  let mut token_li = Vec::new();
  let mut pos = 0_usize;
  while pos < char_li.len() {
    let ch = char_li[pos];
    if ch.is_whitespace() || ch == ',' {
      pos += 1;
      continue;
    }
    if token_li.len() >= MAX_EXPR_TOKEN {
      return Err(Error::QueryTokenLimit);
    }
    let token = match ch {
      '+' => {
        pos += 1;
        Token::Plus
      }
      '-' => {
        pos += 1;
        Token::Minus
      }
      '*' => {
        pos += 1;
        Token::Star
      }
      '/' => {
        pos += 1;
        Token::Slash
      }
      '(' => {
        pos += 1;
        Token::LParen
      }
      ')' => {
        pos += 1;
        Token::RParen
      }
      '=' => {
        pos += 1;
        if char_li.get(pos) == Some(&'=') {
          pos += 1;
        }
        Token::Eq
      }
      '!' => {
        pos += 1;
        if char_li.get(pos) == Some(&'=') {
          pos += 1;
          Token::Ne
        } else {
          Token::Not
        }
      }
      '<' => {
        pos += 1;
        match char_li.get(pos) {
          Some('=') => {
            pos += 1;
            Token::Le
          }
          Some('>') => {
            pos += 1;
            Token::Ne
          }
          _ => Token::Lt,
        }
      }
      '>' => {
        pos += 1;
        if char_li.get(pos) == Some(&'=') {
          pos += 1;
          Token::Ge
        } else {
          Token::Gt
        }
      }
      '&' => {
        pos += 1;
        if char_li.get(pos) == Some(&'&') {
          pos += 1;
          Token::And
        } else {
          return Err(Error::AggregateSyntax(Box::from("expected &&")));
        }
      }
      '|' => {
        pos += 1;
        if char_li.get(pos) == Some(&'|') {
          pos += 1;
          Token::Or
        } else {
          return Err(Error::AggregateSyntax(Box::from("expected ||")));
        }
      }
      '@' => {
        pos += 1;
        let start = pos;
        while pos < char_li.len() && is_field_char(char_li[pos]) {
          pos += 1;
        }
        if pos == start {
          return Err(Error::AggregateSyntax(Box::from("empty field reference")));
        }
        let name: String = char_li[start..pos].iter().collect();
        Token::Field(Box::from(name))
      }
      '\'' | '"' => {
        let quote = ch;
        pos += 1;
        let mut out = String::new();
        let mut closed = false;
        while pos < char_li.len() {
          let current = char_li[pos];
          pos += 1;
          if current == quote {
            closed = true;
            break;
          }
          if current == '\\' {
            if let Some(escaped) = char_li.get(pos) {
              out.push(*escaped);
              pos += 1;
            }
          } else {
            out.push(current);
          }
        }
        if !closed {
          return Err(Error::AggregateSyntax(Box::from("unterminated text")));
        }
        Token::Text(Box::from(out))
      }
      _ if ch.is_ascii_digit() || ch == '.' => {
        let start = pos;
        while pos < char_li.len() {
          let current = char_li[pos];
          if current.is_ascii_digit() || current == '.' || current == 'e' || current == 'E' {
            pos += 1;
            continue;
          }
          let prev = char_li.get(pos.wrapping_sub(1));
          if (current == '+' || current == '-') && (prev == Some(&'e') || prev == Some(&'E')) {
            pos += 1;
            continue;
          }
          break;
        }
        let raw_number: String = char_li[start..pos].iter().collect();
        let value = raw_number
          .parse::<f64>()
          .map_err(|_| Error::AggregateSyntax(Box::from("invalid number")))?;
        if !value.is_finite() {
          return Err(Error::AggregateSyntax(Box::from("non-finite number")));
        }
        Token::Number(value)
      }
      _ if ch.is_alphabetic() => {
        let start = pos;
        while pos < char_li.len() && (char_li[pos].is_alphanumeric() || char_li[pos] == '_') {
          pos += 1;
        }
        let word: String = char_li[start..pos].iter().collect();
        if word.eq_ignore_ascii_case("AND") {
          Token::And
        } else if word.eq_ignore_ascii_case("OR") {
          Token::Or
        } else if word.eq_ignore_ascii_case("NOT") {
          Token::Not
        } else {
          Token::Ident(Box::from(word))
        }
      }
      _ => return Err(Error::AggregateSyntax(Box::from("unexpected character"))),
    };
    token_li.push(token);
  }
  Ok(token_li)
}

fn is_field_char(ch: char) -> bool {
  ch.is_alphanumeric() || ch == '_' || ch == '.' || ch == '-'
}

struct ExprParser {
  token_li: Vec<Token>,
  pos: usize,
  depth: usize,
}

impl ExprParser {
  fn parse(&mut self, min_prec: u8) -> Result<Expr> {
    self.depth += 1;
    if self.depth > MAX_EXPR_DEPTH {
      return Err(Error::QueryDepth);
    }
    let mut left = self.parse_unary()?;
    while let Some((op, prec)) = self.peek_binary() {
      if prec < min_prec {
        break;
      }
      self.pos += 1;
      let right = self.parse(prec + 1)?;
      left = Expr::Binary(op, Box::new(left), Box::new(right));
    }
    self.depth = self.depth.saturating_sub(1);
    Ok(left)
  }

  fn parse_unary(&mut self) -> Result<Expr> {
    let op = match self.token_li.get(self.pos) {
      Some(Token::Minus) => Some(UnOp::Neg),
      Some(Token::Not) => Some(UnOp::Not),
      Some(Token::Plus) => {
        self.pos += 1;
        self.depth += 1;
        if self.depth > MAX_EXPR_DEPTH {
          return Err(Error::QueryDepth);
        }
        let inner = self.parse_unary()?;
        self.depth = self.depth.saturating_sub(1);
        return Ok(inner);
      }
      _ => None,
    };
    if let Some(op) = op {
      self.pos += 1;
      self.depth += 1;
      if self.depth > MAX_EXPR_DEPTH {
        return Err(Error::QueryDepth);
      }
      let inner = self.parse_unary()?;
      self.depth = self.depth.saturating_sub(1);
      return Ok(Expr::Unary(op, Box::new(inner)));
    }
    self.parse_primary()
  }

  fn parse_primary(&mut self) -> Result<Expr> {
    match self.token_li.get(self.pos).cloned() {
      Some(Token::Number(value)) => {
        self.pos += 1;
        Ok(Expr::Literal(AggValue::Number(value)))
      }
      Some(Token::Text(value)) => {
        self.pos += 1;
        Ok(Expr::Literal(AggValue::Text(value)))
      }
      Some(Token::Field(name)) => {
        self.pos += 1;
        Ok(Expr::Field(name))
      }
      Some(Token::Ident(name)) => {
        self.pos += 1;
        let func = FuncKind::from_name(&name)
          .ok_or_else(|| Error::AggregateSyntax(Box::from("unknown function")))?;
        match self.token_li.get(self.pos) {
          Some(Token::LParen) => self.pos += 1,
          _ => return Err(Error::AggregateSyntax(Box::from("function requires `(`"))),
        }
        let mut arg_li = Vec::new();
        loop {
          match self.token_li.get(self.pos) {
            Some(Token::RParen) => {
              self.pos += 1;
              break;
            }
            None => {
              return Err(Error::AggregateSyntax(Box::from(
                "missing function closing parenthesis",
              )));
            }
            _ => {
              self.depth += 1;
              if self.depth > MAX_EXPR_DEPTH {
                return Err(Error::QueryDepth);
              }
              arg_li.push(self.parse(0)?);
              self.depth = self.depth.saturating_sub(1);
            }
          }
        }
        Ok(Expr::Func(func, arg_li))
      }
      Some(Token::LParen) => {
        self.pos += 1;
        let inner = self.parse(0)?;
        match self.token_li.get(self.pos) {
          Some(Token::RParen) => {
            self.pos += 1;
            Ok(inner)
          }
          _ => Err(Error::AggregateSyntax(Box::from(
            "missing closing parenthesis",
          ))),
        }
      }
      _ => Err(Error::AggregateSyntax(Box::from("missing operand"))),
    }
  }

  fn peek_binary(&self) -> Option<(BinOp, u8)> {
    let op = match self.token_li.get(self.pos)? {
      Token::Or => (BinOp::Or, 1),
      Token::And => (BinOp::And, 2),
      Token::Eq => (BinOp::Eq, 3),
      Token::Ne => (BinOp::Ne, 3),
      Token::Lt => (BinOp::Lt, 3),
      Token::Le => (BinOp::Le, 3),
      Token::Gt => (BinOp::Gt, 3),
      Token::Ge => (BinOp::Ge, 3),
      Token::Plus => (BinOp::Add, 4),
      Token::Minus => (BinOp::Sub, 4),
      Token::Star => (BinOp::Mul, 5),
      Token::Slash => (BinOp::Div, 5),
      _ => return None,
    };
    Some(op)
  }
}
