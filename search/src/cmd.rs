//! Argument helpers and `FT.EXPLAIN` rendering.

use crate::{
  codec::{Reader, read_str},
  error::{Error, Result},
  query::QueryExpr,
};

/// Page size of one cursor read without an explicit `COUNT`, meaning "use the
/// batch size stored when the cursor was opened".
pub(crate) const CURSOR_COUNT_DEFAULT: usize = 0;

/// Splits an `alias index` argument pair.
pub(crate) fn alias_pair<'a>(arg_li: &'a [&'a str]) -> Result<(&'a str, &'a str)> {
  match arg_li {
    [alias, target] => Ok((alias, target)),
    _ => Err(Error::InvalidArg(Box::from("alias and index name"))),
  }
}

/// Parses `FT.CURSOR READ index cursor [COUNT n]`.
pub(crate) fn cursor_arg<'a>(arg_li: &'a [&'a str]) -> Result<(&'a str, u64, usize)> {
  match arg_li {
    [name, cursor] => Ok((name, parse_cursor(cursor)?, CURSOR_COUNT_DEFAULT)),
    [name, cursor, count_kw, count] if count_kw.eq_ignore_ascii_case("COUNT") => {
      let count = count
        .parse::<usize>()
        .map_err(|_| Error::InvalidArg(Box::from("COUNT")))?;
      if count == 0 {
        return Err(Error::InvalidArg(Box::from("COUNT must be positive")));
      }
      Ok((name, parse_cursor(cursor)?, count))
    }
    _ => Err(Error::InvalidArg(Box::from("FT.CURSOR READ args"))),
  }
}

/// Parses one cursor identifier.
pub(crate) fn parse_cursor(raw: &str) -> Result<u64> {
  raw
    .parse::<u64>()
    .map_err(|_| Error::InvalidArg(Box::from("cursor id")))
}

/// Extracts the index name of one record key.
pub(crate) fn record_name(key: &[u8], prefix: &[u8]) -> Result<Box<str>> {
  let rest = key
    .strip_prefix(prefix)
    .ok_or_else(|| Error::Corrupt(Box::from("record key prefix")))?;
  let mut reader = Reader::new(rest);
  let name = read_str(&mut reader)?;
  if !reader.is_empty() {
    return Err(Error::Corrupt(Box::from("record key trailing bytes")));
  }
  Ok(name)
}

/// Renders one query tree for `FT.EXPLAIN`.
pub(crate) fn explain_expr(expr: &QueryExpr) -> Box<str> {
  match expr {
    QueryExpr::All => Box::from("*"),
    QueryExpr::Text { field, kind } => match field {
      Some(field) => Box::from(format!("@{field}:{kind:?}")),
      None => Box::from(format!("{kind:?}")),
    },
    QueryExpr::NumericRange { field, min, max } => Box::from(format!("@{field}:[{min:?} {max:?}]")),
    QueryExpr::TagAny { field, atom_li } => Box::from(format!("@{field}:{{{atom_li:?}}}")),
    QueryExpr::VectorRange {
      field,
      radius,
      param,
    } => Box::from(format!("@{field}:[VECTOR_RANGE {radius} ${param}]")),
    QueryExpr::And(item_li) => Box::from(format!(
      "AND({})",
      item_li
        .iter()
        .map(explain_expr)
        .collect::<Vec<_>>()
        .join(" ")
    )),
    QueryExpr::Or(item_li) => Box::from(format!(
      "OR({})",
      item_li
        .iter()
        .map(explain_expr)
        .collect::<Vec<_>>()
        .join(" ")
    )),
    QueryExpr::Not(inner) => Box::from(format!("NOT({})", explain_expr(inner))),
  }
}
