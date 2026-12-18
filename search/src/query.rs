//! Bounded recursive-descent parser for the `FT.SEARCH` grammar.
//!
//! Boolean keywords are lowercase (`and`, `or`, `not`). Uppercase `AND`, `OR`
//! and `NOT` are ordinary search terms, matching the `valkey-search` dialect.
//! A field scope accepts an exact value, a prefix, a phrase, a numeric range,
//! a tag union or a `VECTOR_RANGE` clause.

use core::{mem::take, str::from_utf8};

use anydb_base::cpu;

use crate::{
  error::{Error, Result},
  lex::{Token, lex},
  param::{ParamBag, ParamValue},
};

/// Maximum query nesting depth.
pub const MAX_QUERY_DEPTH: usize = 64;
/// Maximum query token count.
pub const MAX_QUERY_TOKEN: usize = 1_024;
/// Maximum AST node count.
pub const MAX_QUERY_NODE: usize = 2_048;
/// Maximum raw query length in bytes.
pub const MAX_QUERY_LEN: usize = 16_384;
/// Maximum KNN result count.
pub const MAX_KNN_K: usize = 10_000;

/// Lower and upper bounds of one numeric range.
type RangeBound = (Option<Bound>, Option<Bound>);

/// Text match flavour under one optional field scope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TextKind {
  /// Exact normalized term.
  Term(Box<str>),
  /// Term prefix ending in `*`.
  Prefix(Box<str>),
  /// Exact phrase with preserved positions.
  Phrase(Box<str>),
}

/// One tag value, with an optional trailing-wildcard prefix flag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TagAtom {
  /// Normalized surface value without the trailing wildcard.
  pub value: Box<str>,
  /// Whether the value is a prefix.
  pub prefix: bool,
}

impl TagAtom {
  /// Builds one exact tag.
  #[inline]
  #[must_use]
  pub fn exact(value: &str) -> Self {
    Self {
      value: Box::from(value),
      prefix: false,
    }
  }
}

/// One inclusive or exclusive numeric range bound.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Bound {
  /// Bound value.
  pub value: f64,
  /// Whether the value itself matches.
  pub inclusive: bool,
}

/// Boolean query tree evaluated against one index.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryExpr {
  /// `*`: every indexed document.
  All,
  /// Text term, prefix or phrase, optionally field-scoped.
  Text {
    /// Field name, or `None` for every text field.
    field: Option<Box<str>>,
    /// Text match flavour.
    kind: TextKind,
  },
  /// Numeric range such as `@year:[2000 +inf]`.
  NumericRange {
    /// Numeric field.
    field: Box<str>,
    /// Lower bound.
    min: Option<Bound>,
    /// Upper bound.
    max: Option<Bound>,
  },
  /// Tag union such as `@color:{red|blue}`.
  TagAny {
    /// Tag field.
    field: Box<str>,
    /// Accepted tag values.
    atom_li: Vec<TagAtom>,
  },
  /// Radius vector range such as `@vec:[VECTOR_RANGE 0.2 $blob]`.
  VectorRange {
    /// Vector field.
    field: Box<str>,
    /// Maximum accepted distance.
    radius: f64,
    /// Bound parameter name without the leading `$`.
    param: Box<str>,
  },
  /// Every operand must match.
  And(Vec<Self>),
  /// At least one operand must match.
  Or(Vec<Self>),
  /// Operand must not match.
  Not(Box<Self>),
}

/// Hybrid KNN clause attached after `=>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnnClause {
  /// Maximum hits.
  pub k: usize,
  /// Vector field.
  pub field: Box<str>,
  /// Bound parameter name without the leading `$`.
  pub param: Box<str>,
  /// Optional score alias.
  pub alias: Option<Box<str>>,
  /// Output field carrying the distance, defaulting to `__{field}_score`.
  pub distance_field: Box<str>,
  /// Optional HNSW search width.
  pub ef_runtime: Option<usize>,
}

/// Parsed query with its optional KNN stage.
#[derive(Debug, Clone, PartialEq)]
pub struct ParsedQuery {
  /// Boolean filter.
  pub filter: QueryExpr,
  /// Hybrid vector stage.
  pub knn: Option<KnnClause>,
}

impl ParsedQuery {
  /// Parses one query under the bounded grammar.
  pub fn parse(raw: &str) -> Result<Self> {
    let param_bag = ParamBag::new();
    Self::parse_with_params(raw, &param_bag)
  }

  /// Parses one query, substituting `$name` references from `param_bag`.
  pub fn parse_with_params(raw: &str, param_bag: &ParamBag) -> Result<Self> {
    if raw.len() > MAX_QUERY_LEN {
      return Err(Error::QuerySyntax(Box::from("query is too long")));
    }
    let token_li = lex(raw)?;
    if token_li.is_empty() {
      return Err(Error::QuerySyntax(Box::from("empty query")));
    }
    let mut parser = Parser {
      token_li,
      pos: 0,
      depth: 0,
      node_cnt: 0,
      param_bag,
    };
    let filter = parser.parse_or()?;
    let knn = if parser.peek_is_arrow() {
      parser.bump();
      Some(parser.parse_knn()?)
    } else {
      None
    };
    if parser.pos != parser.token_li.len() {
      return Err(Error::QuerySyntax(Box::from("trailing query input")));
    }
    Ok(Self { filter, knn })
  }
}

/// Applies a field scope to every unscoped text leaf of a parenthesized group.
fn scope_expr(expr: QueryExpr, field: &str) -> QueryExpr {
  match expr {
    QueryExpr::Text { field: None, kind } => QueryExpr::Text {
      field: Some(Box::from(field)),
      kind,
    },
    QueryExpr::And(item_li) => QueryExpr::And(
      item_li
        .into_iter()
        .map(|item| scope_expr(item, field))
        .collect(),
    ),
    QueryExpr::Or(item_li) => QueryExpr::Or(
      item_li
        .into_iter()
        .map(|item| scope_expr(item, field))
        .collect(),
    ),
    QueryExpr::Not(inner) => QueryExpr::Not(Box::new(scope_expr(*inner, field))),
    other => other,
  }
}

/// Appends one tag word, separated from a preceding word by a space.
fn push_tag_part(current: &mut String, text: &str, glue: bool) {
  if !glue && !current.is_empty() {
    current.push(' ');
  }
  current.push_str(text);
}

/// Appends one literal tag punctuation char and glues the next word to it.
fn push_tag_punct(current: &mut String, ch: char, glue: &mut bool) {
  current.push(ch);
  *glue = true;
}

struct Parser<'a> {
  token_li: Vec<Token>,
  pos: usize,
  depth: usize,
  node_cnt: usize,
  param_bag: &'a ParamBag,
}

impl Parser<'_> {
  fn peek(&self) -> Option<&Token> {
    self.token_li.get(self.pos)
  }

  fn bump(&mut self) -> Option<Token> {
    let token = self.token_li.get(self.pos).cloned();
    if token.is_some() {
      self.pos += 1;
    }
    token
  }

  fn peek_is_arrow(&self) -> bool {
    matches!(self.peek(), Some(Token::Arrow))
  }

  fn word_is(&self, expected: &str) -> bool {
    matches!(self.peek(), Some(Token::Word(word)) if word.as_ref() == expected)
  }

  fn word_ci(&self, expected: &str) -> bool {
    matches!(self.peek(), Some(Token::Word(word)) if word.eq_ignore_ascii_case(expected))
  }

  fn node(&mut self) -> Result<()> {
    self.node_cnt += 1;
    if self.node_cnt > MAX_QUERY_NODE {
      return Err(Error::QueryTokenLimit);
    }
    Ok(())
  }

  /// Resolves one `$name` parameter as UTF-8 text.
  fn param_text(&self, name: &str) -> Result<&str> {
    if name.is_empty() {
      return Err(Error::QuerySyntax(Box::from("empty parameter name")));
    }
    match self.param_bag.get(name) {
      Some(ParamValue::Text(text)) => Ok(text),
      Some(ParamValue::Blob(raw)) => {
        from_utf8(raw).map_err(|_| Error::InvalidParam(Box::from(name)))
      }
      None => Err(Error::MissingParam(Box::from(name))),
    }
  }

  /// Resolves one `$name` parameter as a finite or infinite numeric bound.
  fn param_number(&self, name: &str) -> Result<f64> {
    let raw = self.param_text(name)?.trim();
    let value = if raw.eq_ignore_ascii_case("-inf") || raw.eq_ignore_ascii_case("-infinity") {
      f64::NEG_INFINITY
    } else if raw.eq_ignore_ascii_case("inf")
      || raw.eq_ignore_ascii_case("+inf")
      || raw.eq_ignore_ascii_case("infinity")
      || raw.eq_ignore_ascii_case("+infinity")
    {
      f64::INFINITY
    } else {
      let value = raw
        .parse::<f64>()
        .map_err(|_| Error::InvalidParam(Box::from(name)))?;
      if !value.is_finite() {
        return Err(Error::InvalidParam(Box::from(name)));
      }
      value
    };
    Ok(value)
  }

  /// Resolves one token that may carry a `$name` parameter reference.
  fn resolve_token(&self, word: Box<str>) -> Result<Box<str>> {
    match word.strip_prefix('$') {
      Some(name) => Ok(Box::from(self.param_text(name)?)),
      None => Ok(word),
    }
  }

  fn enter(&mut self) -> Result<()> {
    self.depth += 1;
    if self.depth > MAX_QUERY_DEPTH {
      return Err(Error::QueryDepth);
    }
    Ok(())
  }

  fn leave(&mut self) {
    self.depth = self.depth.saturating_sub(1);
  }

  fn parse_or(&mut self) -> Result<QueryExpr> {
    self.enter()?;
    let first = self.parse_and()?;
    let mut item_li = vec![first];
    loop {
      cpu::checkpoint()?;
      if matches!(self.peek(), Some(Token::Pipe)) || self.word_is("or") {
        self.bump();
        item_li.push(self.parse_and()?);
      } else {
        break;
      }
    }
    self.leave();
    if item_li.len() == 1 {
      item_li
        .pop()
        .ok_or_else(|| Error::QuerySyntax(Box::from("empty OR")))
    } else {
      self.node()?;
      Ok(QueryExpr::Or(item_li))
    }
  }

  fn parse_and(&mut self) -> Result<QueryExpr> {
    let first = self.parse_unary()?;
    let mut item_li = vec![first];
    loop {
      cpu::checkpoint()?;
      if self.word_is("and") {
        self.bump();
        item_li.push(self.parse_unary()?);
      } else if self.starts_primary() {
        item_li.push(self.parse_unary()?);
      } else {
        break;
      }
    }
    if item_li.len() == 1 {
      item_li
        .pop()
        .ok_or_else(|| Error::QuerySyntax(Box::from("empty AND")))
    } else {
      self.node()?;
      Ok(QueryExpr::And(item_li))
    }
  }

  fn starts_primary(&self) -> bool {
    match self.peek() {
      Some(Token::LParen | Token::Star | Token::Quoted(_) | Token::Minus | Token::Prefix(_)) => {
        true
      }
      Some(Token::Word(word)) => word.as_ref() != "and" && word.as_ref() != "or",
      _ => false,
    }
  }

  fn parse_unary(&mut self) -> Result<QueryExpr> {
    if self.word_is("not") || matches!(self.peek(), Some(Token::Minus)) {
      self.bump();
      self.enter()?;
      let inner = self.parse_unary()?;
      self.leave();
      self.node()?;
      Ok(QueryExpr::Not(Box::new(inner)))
    } else {
      self.parse_primary()
    }
  }

  fn parse_primary(&mut self) -> Result<QueryExpr> {
    match self.bump() {
      Some(Token::LParen) => {
        self.enter()?;
        let inner = self.parse_or()?;
        self.leave();
        match self.bump() {
          Some(Token::RParen) => Ok(inner),
          _ => Err(Error::QuerySyntax(Box::from("missing closing parenthesis"))),
        }
      }
      Some(Token::Star) => {
        self.node()?;
        Ok(QueryExpr::All)
      }
      Some(Token::Quoted(text)) => {
        self.node()?;
        Ok(QueryExpr::Text {
          field: None,
          kind: TextKind::Phrase(text),
        })
      }
      Some(Token::Prefix(prefix)) => {
        self.node()?;
        Ok(QueryExpr::Text {
          field: None,
          kind: TextKind::Prefix(self.resolve_token(prefix)?),
        })
      }
      Some(Token::Word(word)) => self.parse_word(word),
      _ => Err(Error::QuerySyntax(Box::from("unexpected token"))),
    }
  }

  fn parse_word(&mut self, word: Box<str>) -> Result<QueryExpr> {
    if let Some(field) = word.strip_prefix('@') {
      if field.is_empty() {
        return Err(Error::QuerySyntax(Box::from("empty field name")));
      }
      match self.bump() {
        Some(Token::Colon) => self.parse_scoped(Box::from(field)),
        _ => Err(Error::QuerySyntax(Box::from("field name requires `:`"))),
      }
    } else if word.as_ref() == "and" || word.as_ref() == "or" || word.as_ref() == "not" {
      Err(Error::QuerySyntax(Box::from("dangling boolean operator")))
    } else {
      self.node()?;
      Ok(QueryExpr::Text {
        field: None,
        kind: TextKind::Term(self.resolve_token(word)?),
      })
    }
  }

  fn parse_scoped(&mut self, field: Box<str>) -> Result<QueryExpr> {
    match self.peek() {
      Some(Token::LBracket) => {
        self.bump();
        if self.word_ci("VECTOR_RANGE") {
          self.bump();
          return self.parse_vector_range(field);
        }
        let (min, max) = self.parse_range_body()?;
        self.node()?;
        Ok(QueryExpr::NumericRange { field, min, max })
      }
      Some(Token::LParen) => {
        self.bump();
        self.enter()?;
        let inner = self.parse_or()?;
        self.leave();
        match self.bump() {
          Some(Token::RParen) => Ok(scope_expr(inner, &field)),
          _ => Err(Error::QuerySyntax(Box::from(
            "missing closing field parenthesis",
          ))),
        }
      }
      Some(Token::LBrace) => {
        self.bump();
        let atom_li = self.parse_tag_li()?;
        self.node()?;
        Ok(QueryExpr::TagAny { field, atom_li })
      }
      Some(Token::Quoted(_)) => match self.bump() {
        Some(Token::Quoted(text)) => {
          self.node()?;
          Ok(QueryExpr::Text {
            field: Some(field),
            kind: TextKind::Phrase(text),
          })
        }
        _ => Err(Error::QuerySyntax(Box::from("invalid phrase field"))),
      },
      Some(Token::Prefix(_)) => match self.bump() {
        Some(Token::Prefix(prefix)) => {
          self.node()?;
          Ok(QueryExpr::Text {
            field: Some(field),
            kind: TextKind::Prefix(self.resolve_token(prefix)?),
          })
        }
        _ => Err(Error::QuerySyntax(Box::from("invalid field prefix"))),
      },
      Some(Token::Word(_)) => match self.bump() {
        Some(Token::Word(word)) => {
          self.node()?;
          let kind = if word.as_ref() == "*" {
            return Err(Error::QuerySyntax(Box::from("empty field prefix")));
          } else {
            TextKind::Term(self.resolve_token(word)?)
          };
          Ok(QueryExpr::Text {
            field: Some(field),
            kind,
          })
        }
        _ => Err(Error::QuerySyntax(Box::from("invalid field value"))),
      },
      Some(Token::Star) => Err(Error::QuerySyntax(Box::from("empty field prefix"))),
      _ => Err(Error::QuerySyntax(Box::from("missing field value"))),
    }
  }

  fn parse_vector_range(&mut self, field: Box<str>) -> Result<QueryExpr> {
    let radius = match self.bump() {
      Some(Token::Word(word)) => self
        .resolve_token(word)?
        .parse::<f64>()
        .map_err(|_| Error::QuerySyntax(Box::from("invalid VECTOR_RANGE radius")))?,
      _ => return Err(Error::QuerySyntax(Box::from("missing VECTOR_RANGE radius"))),
    };
    if !radius.is_finite() || radius < 0.0 {
      return Err(Error::QuerySyntax(Box::from("invalid VECTOR_RANGE radius")));
    }
    let param = match self.bump() {
      Some(Token::Word(word)) => word
        .strip_prefix('$')
        .filter(|name| !name.is_empty())
        .map(Box::from)
        .ok_or_else(|| Error::QuerySyntax(Box::from("VECTOR_RANGE requires `$`")))?,
      _ => {
        return Err(Error::QuerySyntax(Box::from(
          "missing VECTOR_RANGE parameter",
        )));
      }
    };
    match self.bump() {
      Some(Token::RBracket) => {}
      _ => return Err(Error::QuerySyntax(Box::from("unterminated VECTOR_RANGE"))),
    }
    self.node()?;
    Ok(QueryExpr::VectorRange {
      field,
      radius,
      param,
    })
  }

  fn parse_range_body(&mut self) -> Result<RangeBound> {
    let min = self.parse_bound()?;
    let max = self.parse_bound()?;
    let close_exclusive = match self.bump() {
      Some(Token::RBracket) => false,
      Some(Token::RParen) => true,
      _ => return Err(Error::QuerySyntax(Box::from("unterminated numeric range"))),
    };
    let mut max = max;
    if let Some(max) = max.as_mut()
      && close_exclusive
    {
      max.inclusive = false;
    }
    Ok((min, max))
  }

  fn parse_bound(&mut self) -> Result<Option<Bound>> {
    let explicit_exclusive = matches!(self.peek(), Some(Token::LParen));
    if explicit_exclusive {
      self.bump();
    }
    let sign = match self.peek() {
      Some(Token::Minus) => {
        self.bump();
        -1.0
      }
      Some(Token::Plus) => {
        self.bump();
        1.0
      }
      _ => 1.0,
    };
    let word = match self.bump() {
      Some(Token::Word(word)) => word,
      _ => return Err(Error::QuerySyntax(Box::from("missing numeric bound"))),
    };
    let value = match word.strip_prefix('$') {
      Some(name) => sign * self.param_number(name)?,
      None if word.eq_ignore_ascii_case("inf") => sign * f64::INFINITY,
      None => {
        let value = word
          .parse::<f64>()
          .map_err(|_| Error::QuerySyntax(Box::from("invalid numeric bound")))?;
        if !value.is_finite() {
          return Err(Error::QuerySyntax(Box::from("non-finite numeric bound")));
        }
        sign * value
      }
    };
    Ok(Some(Bound {
      value,
      inclusive: !explicit_exclusive,
    }))
  }

  fn parse_tag_li(&mut self) -> Result<Vec<TagAtom>> {
    let mut atom_li = Vec::new();
    let mut current = String::new();
    let mut prefix = false;
    // Punctuation glues the next tag word to the current label.
    let mut glue = false;
    loop {
      cpu::checkpoint()?;
      match self.bump() {
        Some(Token::RBrace) => {
          if !current.is_empty() {
            atom_li.push(TagAtom {
              value: Box::from(take(&mut current)),
              prefix,
            });
          }
          break;
        }
        Some(Token::Pipe) => {
          if !current.is_empty() {
            atom_li.push(TagAtom {
              value: Box::from(take(&mut current)),
              prefix,
            });
          }
          prefix = false;
          glue = false;
        }
        Some(Token::Word(word)) => {
          let word = self.resolve_token(word)?;
          push_tag_part(&mut current, &word, glue);
          glue = false;
        }
        Some(Token::Prefix(word)) => {
          let word = self.resolve_token(word)?;
          push_tag_part(&mut current, &word, glue);
          prefix = true;
          glue = false;
        }
        Some(Token::Quoted(word)) => {
          push_tag_part(&mut current, &word, glue);
          glue = false;
        }
        Some(Token::Minus) => push_tag_punct(&mut current, '-', &mut glue),
        Some(Token::Plus) => push_tag_punct(&mut current, '+', &mut glue),
        Some(Token::Colon) => push_tag_punct(&mut current, ':', &mut glue),
        Some(Token::Star) => push_tag_punct(&mut current, '*', &mut glue),
        Some(Token::LParen) => push_tag_punct(&mut current, '(', &mut glue),
        Some(Token::RParen) => push_tag_punct(&mut current, ')', &mut glue),
        Some(Token::LBracket) => push_tag_punct(&mut current, '[', &mut glue),
        Some(Token::RBracket) => push_tag_punct(&mut current, ']', &mut glue),
        _ => return Err(Error::QuerySyntax(Box::from("unterminated tag union"))),
      }
    }
    if atom_li.is_empty() {
      return Err(Error::QuerySyntax(Box::from("empty tag union")));
    }
    Ok(atom_li)
  }

  fn parse_knn(&mut self) -> Result<KnnClause> {
    match self.bump() {
      Some(Token::LBracket) => {}
      _ => return Err(Error::QuerySyntax(Box::from("KNN requires `[`"))),
    }
    if !self.word_ci("KNN") {
      return Err(Error::QuerySyntax(Box::from("expected KNN")));
    }
    self.bump();
    let k = match self.bump() {
      Some(Token::Word(word)) => self
        .resolve_token(word)?
        .parse::<usize>()
        .map_err(|_| Error::QuerySyntax(Box::from("invalid KNN k")))?,
      _ => return Err(Error::QuerySyntax(Box::from("missing KNN k"))),
    };
    if k == 0 || k > MAX_KNN_K {
      return Err(Error::QuerySyntax(Box::from("KNN k out of range")));
    }
    let field: Box<str> = match self.bump() {
      Some(Token::Word(word)) => match word.strip_prefix('@') {
        Some(field) if !field.is_empty() => Box::from(field),
        _ => return Err(Error::QuerySyntax(Box::from("KNN requires a vector field"))),
      },
      _ => return Err(Error::QuerySyntax(Box::from("missing KNN vector field"))),
    };
    let param = match self.bump() {
      Some(Token::Word(word)) => match word.strip_prefix('$') {
        Some(param) if !param.is_empty() => Box::from(param),
        _ => {
          return Err(Error::QuerySyntax(Box::from(
            "KNN requires a `$` parameter",
          )));
        }
      },
      _ => return Err(Error::QuerySyntax(Box::from("missing KNN parameter"))),
    };
    let mut alias = None;
    let mut ef_runtime = None;
    loop {
      match self.peek() {
        Some(Token::RBracket) => {
          self.bump();
          break;
        }
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("AS") => {
          self.bump();
          match self.bump() {
            Some(Token::Word(name)) if !name.is_empty() => alias = Some(name),
            _ => return Err(Error::QuerySyntax(Box::from("AS requires an alias"))),
          }
        }
        Some(Token::Word(word)) if word.eq_ignore_ascii_case("EF_RUNTIME") => {
          self.bump();
          match self.bump() {
            Some(Token::Word(value)) => {
              let value = self.resolve_token(value)?;
              ef_runtime = Some(
                value
                  .parse::<usize>()
                  .map_err(|_| Error::QuerySyntax(Box::from("invalid EF_RUNTIME")))?,
              );
            }
            _ => return Err(Error::QuerySyntax(Box::from("EF_RUNTIME requires a value"))),
          }
        }
        _ => return Err(Error::QuerySyntax(Box::from("invalid KNN attribute"))),
      }
    }
    let distance_field = alias
      .clone()
      .unwrap_or_else(|| Box::from(format!("__{}_score", field.as_ref())));
    Ok(KnnClause {
      k,
      field,
      param,
      alias,
      distance_field,
      ef_runtime,
    })
  }
}
