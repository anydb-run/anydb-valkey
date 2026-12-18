//! `FT.SEARCH` option parsing and the result-window projection types.

use crate::{
  arg::parse_u64,
  cursor::DEFAULT_CURSOR_MAX_IDLE_MS,
  error::{Error, Result},
  param::{ParamBag, ParamValue},
  query::Bound,
  rank::ScoringMode,
};

/// Offset and page size of one result window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limit {
  /// Number of matches skipped.
  pub offset: usize,
  /// Maximum number of returned matches.
  pub num: usize,
}

impl Default for Limit {
  fn default() -> Self {
    Self { offset: 0, num: 10 }
  }
}

/// Sort direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortOrder {
  /// Smallest first.
  Asc,
  /// Largest first.
  Desc,
}

/// One `SORTBY` key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortSpec {
  /// Stored field name.
  pub field: Box<str>,
  /// Direction.
  pub order: SortOrder,
}

/// One `RETURN` projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReturnSpec {
  /// Stored field name.
  pub field: Box<str>,
  /// Output alias.
  pub alias: Box<str>,
}

/// One numeric `FILTER field min max` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct NumericFilter {
  /// Numeric field.
  pub field: Box<str>,
  /// Lower bound.
  pub min: Option<Bound>,
  /// Upper bound.
  pub max: Option<Bound>,
}

/// Parsed `FT.SEARCH` options.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchOption {
  /// Explicit sort key.
  pub sort_by: Option<SortSpec>,
  /// Result window.
  pub limit: Limit,
  /// Explicit `RETURN` selection.
  pub return_li: Option<Vec<ReturnSpec>>,
  /// Fields requested by `LOAD`.
  pub load_li: Vec<Box<str>>,
  /// Suppress stored field content.
  pub no_content: bool,
  /// Append the relevance score.
  pub with_score: bool,
  /// Text scoring model.
  pub scoring: ScoringMode,
  /// `PARAMS` values bound by the command.
  pub param_li: Vec<(Box<str>, ParamValue)>,
  /// Accepted `DIALECT` number, if given.
  pub dialect: Option<u8>,
  /// `INKEYS` restriction.
  pub inkey_li: Vec<Box<[u8]>>,
  /// `INFIELDS` restriction.
  pub infield_li: Vec<Box<str>>,
  /// `NOSTOPWORDS` flag.
  pub no_stopwords: bool,
  /// `VERBATIM` flag.
  pub verbatim: bool,
  /// Numeric post-filters.
  pub filter_li: Vec<NumericFilter>,
  /// Whether a cursor is requested.
  pub with_cursor: bool,
  /// Cursor batch size.
  pub cursor_count: usize,
  /// Cursor idle window in milliseconds.
  pub max_idle_ms: u64,
}

impl Default for SearchOption {
  fn default() -> Self {
    Self {
      sort_by: None,
      limit: Limit::default(),
      return_li: None,
      load_li: Vec::new(),
      no_content: false,
      with_score: false,
      scoring: ScoringMode::Bm25,
      param_li: Vec::new(),
      dialect: None,
      inkey_li: Vec::new(),
      infield_li: Vec::new(),
      no_stopwords: false,
      verbatim: false,
      filter_li: Vec::new(),
      with_cursor: false,
      cursor_count: Limit::default().num,
      max_idle_ms: DEFAULT_CURSOR_MAX_IDLE_MS,
    }
  }
}

impl SearchOption {
  /// Parses the option tail of `FT.SEARCH`.
  pub fn parse(arg_li: &[&str]) -> Result<Self> {
    let mut opt = Self::default();
    let mut pos = 0_usize;
    while pos < arg_li.len() {
      let arg = arg_li[pos];
      pos += 1;
      if arg.eq_ignore_ascii_case("SORTBY") {
        let field = next_arg(arg_li, &mut pos, "SORTBY field")?;
        let order = match arg_li.get(pos) {
          Some(value) if value.eq_ignore_ascii_case("ASC") => {
            pos += 1;
            SortOrder::Asc
          }
          Some(value) if value.eq_ignore_ascii_case("DESC") => {
            pos += 1;
            SortOrder::Desc
          }
          _ => SortOrder::Asc,
        };
        opt.sort_by = Some(SortSpec {
          field: Box::from(field.strip_prefix('@').unwrap_or(field)),
          order,
        });
      } else if arg.eq_ignore_ascii_case("LIMIT") {
        let offset = parse_usize(next_arg(arg_li, &mut pos, "LIMIT offset")?, "LIMIT offset")?;
        let num = parse_usize(next_arg(arg_li, &mut pos, "LIMIT num")?, "LIMIT num")?;
        opt.limit = Limit { offset, num };
      } else if arg.eq_ignore_ascii_case("RETURN") {
        opt.parse_return(arg_li, &mut pos)?;
      } else if arg.eq_ignore_ascii_case("LOAD") {
        opt.parse_load(arg_li, &mut pos)?;
      } else if arg.eq_ignore_ascii_case("NOCONTENT") {
        opt.no_content = true;
      } else if arg.eq_ignore_ascii_case("WITHSCORES") {
        opt.with_score = true;
      } else if arg.eq_ignore_ascii_case("SCORER") {
        let raw = next_arg(arg_li, &mut pos, "SCORER")?;
        opt.scoring = ScoringMode::from_name(raw)
          .ok_or_else(|| Error::InvalidArg(Box::from("unknown SCORER")))?;
      } else if arg.eq_ignore_ascii_case("PARAMS") {
        opt.parse_param(arg_li, &mut pos)?;
      } else if arg.eq_ignore_ascii_case("DIALECT") {
        let raw = next_arg(arg_li, &mut pos, "DIALECT")?;
        let dialect = raw
          .parse::<u8>()
          .map_err(|_| Error::InvalidArg(Box::from("invalid DIALECT")))?;
        if !(2..=4).contains(&dialect) {
          return Err(Error::InvalidArg(Box::from("DIALECT must be 2..4")));
        }
        opt.dialect = Some(dialect);
      } else if arg.eq_ignore_ascii_case("INKEYS") {
        let cnt = parse_usize(next_arg(arg_li, &mut pos, "INKEYS count")?, "INKEYS count")?;
        for _ in 0..cnt {
          let key = next_arg(arg_li, &mut pos, "INKEYS key")?;
          opt.inkey_li.push(Box::from(key.as_bytes()));
        }
      } else if arg.eq_ignore_ascii_case("INFIELDS") {
        let cnt = parse_usize(
          next_arg(arg_li, &mut pos, "INFIELDS count")?,
          "INFIELDS count",
        )?;
        for _ in 0..cnt {
          let field = next_arg(arg_li, &mut pos, "INFIELDS field")?;
          opt.infield_li.push(Box::from(field));
        }
      } else if arg.eq_ignore_ascii_case("NOSTOPWORDS") {
        opt.no_stopwords = true;
      } else if arg.eq_ignore_ascii_case("VERBATIM") {
        opt.verbatim = true;
      } else if arg.eq_ignore_ascii_case("FILTER") {
        let field = next_arg(arg_li, &mut pos, "FILTER field")?;
        let min = next_arg(arg_li, &mut pos, "FILTER min")?;
        let max = next_arg(arg_li, &mut pos, "FILTER max")?;
        opt.filter_li.push(NumericFilter {
          field: Box::from(field),
          min: Some(parse_filter_bound(min)?),
          max: Some(parse_filter_bound(max)?),
        });
      } else if arg.eq_ignore_ascii_case("WITHCURSOR") {
        opt.with_cursor = true;
        while let Some(token) = arg_li.get(pos) {
          if token.eq_ignore_ascii_case("COUNT") {
            pos += 1;
            let count = parse_usize(next_arg(arg_li, &mut pos, "COUNT")?, "COUNT")?;
            if count == 0 {
              return Err(Error::InvalidArg(Box::from("COUNT must be positive")));
            }
            opt.cursor_count = count;
          } else if token.eq_ignore_ascii_case("MAXIDLE") {
            pos += 1;
            let max_idle = parse_u64(next_arg(arg_li, &mut pos, "MAXIDLE")?, "MAXIDLE", |msg| {
              Error::InvalidArg(Box::from(msg))
            })?;
            if max_idle == 0 {
              return Err(Error::InvalidArg(Box::from("MAXIDLE must be positive")));
            }
            opt.max_idle_ms = max_idle;
          } else {
            break;
          }
        }
      } else {
        return Err(Error::InvalidArg(Box::from(arg)));
      }
    }
    Ok(opt)
  }

  /// Parses `RETURN`, where the leading number is a token count.
  fn parse_return(&mut self, arg_li: &[&str], pos: &mut usize) -> Result<()> {
    let mut item_li = Vec::new();
    if let Some(raw) = arg_li.get(*pos)
      && let Ok(cnt) = raw.parse::<usize>()
    {
      *pos += 1;
      let end = (*pos).saturating_add(cnt);
      let token_li = arg_li
        .get(*pos..end)
        .ok_or_else(|| Error::InvalidArg(Box::from("RETURN count")))?;
      *pos = end;
      item_li = parse_return_token(token_li)?;
    } else {
      while *pos < arg_li.len() && !is_option(arg_li[*pos]) {
        item_li.push(parse_return_spec(arg_li, pos)?);
      }
    }
    self.return_li.get_or_insert_with(Vec::new).extend(item_li);
    Ok(())
  }

  fn parse_load(&mut self, arg_li: &[&str], pos: &mut usize) -> Result<()> {
    if arg_li
      .get(*pos)
      .is_some_and(|token| token.eq_ignore_ascii_case("*"))
    {
      *pos += 1;
      return Ok(());
    }
    let cnt = parse_usize(next_arg(arg_li, pos, "LOAD count")?, "LOAD count")?;
    for _ in 0..cnt {
      let raw = next_arg(arg_li, pos, "LOAD field")?;
      self
        .load_li
        .push(Box::from(raw.strip_prefix('@').unwrap_or(raw)));
    }
    Ok(())
  }

  fn parse_param(&mut self, arg_li: &[&str], pos: &mut usize) -> Result<()> {
    let cnt = parse_usize(next_arg(arg_li, pos, "PARAMS count")?, "PARAMS count")?;
    if !cnt.is_multiple_of(2) {
      return Err(Error::InvalidArg(Box::from("PARAMS count must be even")));
    }
    for _ in 0..cnt / 2 {
      let name = next_arg(arg_li, pos, "PARAMS name")?;
      let value = next_arg(arg_li, pos, "PARAMS value")?;
      self.param_li.push((
        Box::from(name.trim_start_matches('$')),
        ParamValue::Text(Box::from(value)),
      ));
    }
    Ok(())
  }

  /// Merges the command parameters over an externally bound bag.
  #[must_use]
  pub fn param_bag(&self, base: &ParamBag) -> ParamBag {
    let mut bag = base.clone();
    for (name, value) in &self.param_li {
      bag.insert_param(name, value.clone());
    }
    bag
  }
}

fn parse_return_token(token_li: &[&str]) -> Result<Vec<ReturnSpec>> {
  let mut out = Vec::new();
  let mut pos = 0_usize;
  while pos < token_li.len() {
    let field = token_li[pos];
    pos += 1;
    let field = field.strip_prefix('@').unwrap_or(field);
    let mut alias = Box::from(field);
    if token_li
      .get(pos)
      .is_some_and(|value| value.eq_ignore_ascii_case("AS"))
    {
      pos += 1;
      alias = Box::from(
        *token_li
          .get(pos)
          .ok_or_else(|| Error::InvalidArg(Box::from("RETURN alias")))?,
      );
      pos += 1;
    }
    out.push(ReturnSpec {
      field: Box::from(field),
      alias,
    });
  }
  Ok(out)
}

fn parse_return_spec(arg_li: &[&str], pos: &mut usize) -> Result<ReturnSpec> {
  let field = next_arg(arg_li, pos, "RETURN field")?;
  let field = field.strip_prefix('@').unwrap_or(field);
  let mut alias = Box::from(field);
  if arg_li
    .get(*pos)
    .is_some_and(|value| value.eq_ignore_ascii_case("AS"))
  {
    *pos += 1;
    alias = Box::from(next_arg(arg_li, pos, "RETURN alias")?);
  }
  Ok(ReturnSpec {
    field: Box::from(field),
    alias,
  })
}

fn next_arg<'a>(arg_li: &'a [&str], pos: &mut usize, what: &str) -> Result<&'a str> {
  let value = arg_li
    .get(*pos)
    .copied()
    .ok_or_else(|| Error::InvalidArg(Box::from(format!("missing {what}"))))?;
  *pos += 1;
  Ok(value)
}

fn parse_usize(raw: &str, what: &str) -> Result<usize> {
  raw
    .parse::<usize>()
    .map_err(|_| Error::InvalidArg(Box::from(format!("invalid {what}"))))
}

fn parse_filter_bound(raw: &str) -> Result<Bound> {
  let (raw, inclusive) = match raw.strip_prefix('(') {
    Some(rest) => (rest, false),
    None => (raw, true),
  };
  let value = match raw {
    "-inf" => f64::NEG_INFINITY,
    "+inf" | "inf" => f64::INFINITY,
    _ => raw
      .parse::<f64>()
      .map_err(|_| Error::InvalidArg(Box::from("FILTER bound")))?,
  };
  if value.is_nan() {
    return Err(Error::InvalidArg(Box::from("FILTER bound")));
  }
  Ok(Bound { value, inclusive })
}

fn is_option(raw: &str) -> bool {
  [
    "SORTBY",
    "LIMIT",
    "RETURN",
    "LOAD",
    "NOCONTENT",
    "WITHSCORES",
    "SCORER",
    "PARAMS",
    "DIALECT",
    "INKEYS",
    "INFIELDS",
    "NOSTOPWORDS",
    "VERBATIM",
    "FILTER",
    "WITHCURSOR",
  ]
  .iter()
  .any(|option| raw.eq_ignore_ascii_case(option))
}
