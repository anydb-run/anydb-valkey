//! `FT.*` option-tail grammar parsing.

use anydb_valkey_search::{ParamBag, ParamValue};

use super::text;
use crate::command_store::parse_i64;

/// Option names recognized at the top level of `FT.SEARCH`.
const SEARCH_OPTION_LI: [&str; 15] = [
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
];

/// Clause names recognized at the top level of `FT.AGGREGATE`.
const AGGREGATE_CLAUSE_LI: [&str; 12] = [
  "GROUPBY",
  "REDUCE",
  "APPLY",
  "FILTER",
  "SORTBY",
  "LIMIT",
  "LOAD",
  "PARAMS",
  "DIALECT",
  "SCORER",
  "ADDSCORES",
  "WITHCURSOR",
];

/// Command grammar followed by the raw option tail splitter.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OptionTail {
  Search,
  Aggregate,
}

/// Splits the raw option tail into UTF-8 tokens and the `PARAMS` byte bag.
///
/// The grammar is walked structurally: every clause advances by its own arity,
/// so a `PARAMS` token that is really a `RETURN` field, a `LOAD`/`FILTER`
/// operand or any other clause payload is never mistaken for the parameter
/// clause. `PARAMS` values stay raw bytes so a binary `FLOAT32` vector survives
/// the wire, while every other option must be UTF-8.
fn parse_option_raw(opt_raw: &[Vec<u8>], tail: OptionTail) -> Option<(Vec<&str>, ParamBag)> {
  let mut opt_li = Vec::with_capacity(opt_raw.len());
  let mut bag = ParamBag::new();
  let mut idx = 0_usize;
  while let Some(token) = opt_raw.get(idx) {
    let name = text(token)?;
    if name.eq_ignore_ascii_case("PARAMS") {
      let cnt = parse_usize_arg(opt_raw.get(idx + 1)?)?;
      if !cnt.is_multiple_of(2) {
        return None;
      }
      let start = idx.checked_add(2)?;
      let end = start.checked_add(cnt)?;
      let pair_raw = opt_raw.get(start..end)?;
      for [name_raw, value] in pair_raw.as_chunks::<2>().0 {
        let name = text(name_raw)?;
        bag.insert_param(
          name.trim_start_matches('$'),
          ParamValue::Blob(value.clone()),
        );
      }
      idx = end;
      continue;
    }
    let end = option_clause_end(opt_raw, idx, name, tail)?;
    let clause = opt_raw.get(idx..end)?;
    for token in clause {
      opt_li.push(text(token)?);
    }
    idx = end;
  }
  Some((opt_li, bag))
}

/// Splits the raw `FT.SEARCH` option tail.
pub(super) fn parse_search_option(opt_raw: &[Vec<u8>]) -> Option<(Vec<&str>, ParamBag)> {
  parse_option_raw(opt_raw, OptionTail::Search)
}

/// Splits the raw `FT.AGGREGATE` option and pipeline tail.
pub(super) fn parse_aggregate_option(opt_raw: &[Vec<u8>]) -> Option<(Vec<&str>, ParamBag)> {
  parse_option_raw(opt_raw, OptionTail::Aggregate)
}

/// One past the last token of the clause starting at `idx`.
fn option_clause_end(
  opt_raw: &[Vec<u8>],
  idx: usize,
  name: &str,
  tail: OptionTail,
) -> Option<usize> {
  let len = opt_raw.len();
  if name.eq_ignore_ascii_case("LOAD") {
    return load_clause_end(opt_raw, idx, len);
  }
  if name.eq_ignore_ascii_case("LIMIT") {
    return Some(idx + 3);
  }
  if name.eq_ignore_ascii_case("DIALECT") || name.eq_ignore_ascii_case("SCORER") {
    return Some(idx + 2);
  }
  if name.eq_ignore_ascii_case("WITHCURSOR") {
    return Some(withcursor_clause_end(opt_raw, idx, len));
  }
  match tail {
    OptionTail::Search => search_clause_end(opt_raw, idx, name),
    OptionTail::Aggregate => aggregate_clause_end(opt_raw, idx, name),
  }
}

/// One past a `LOAD *` or `LOAD count name [name...]` clause.
fn load_clause_end(opt_raw: &[Vec<u8>], idx: usize, len: usize) -> Option<usize> {
  let raw = opt_raw.get(idx + 1)?;
  if raw.as_slice() == b"*" {
    return Some(idx + 2);
  }
  counted_clause_end(opt_raw, idx, len)
}

/// One past `WITHCURSOR [COUNT count] [MAXIDLE seconds]`.
fn withcursor_clause_end(opt_raw: &[Vec<u8>], idx: usize, len: usize) -> usize {
  let mut end = idx + 1;
  while let Some(raw) = opt_raw.get(end) {
    if raw.eq_ignore_ascii_case(b"COUNT") || raw.eq_ignore_ascii_case(b"MAXIDLE") {
      end += 2;
    } else {
      break;
    }
  }
  end.min(len)
}

/// One past a clause of the form `<name> count [token...]`.
fn counted_clause_end(opt_raw: &[Vec<u8>], idx: usize, len: usize) -> Option<usize> {
  let cnt = parse_usize_arg(opt_raw.get(idx + 1)?)?;
  Some(idx.checked_add(2)?.checked_add(cnt)?.min(len))
}

/// One past the last token of the clause starting at `idx`.
///
/// An unknown token consumes only itself, so `SearchOption::parse` reports the
/// precise syntax error instead of this splitter guessing a clause body.
fn search_clause_end(opt_raw: &[Vec<u8>], idx: usize, name: &str) -> Option<usize> {
  let len = opt_raw.len();
  if name.eq_ignore_ascii_case("RETURN") {
    // `RETURN count token...`; without a count the field list runs until the
    // next recognized option.
    return match opt_raw.get(idx + 1) {
      Some(raw) => match parse_usize_arg(raw) {
        Some(cnt) => Some(idx.checked_add(2)?.checked_add(cnt)?.min(len)),
        None => {
          let mut pos = idx + 1;
          while pos < len && !is_search_option(&opt_raw[pos]) {
            pos += 1;
          }
          Some(pos)
        }
      },
      None => Some(len),
    };
  }
  if name.eq_ignore_ascii_case("INKEYS") || name.eq_ignore_ascii_case("INFIELDS") {
    return counted_clause_end(opt_raw, idx, len);
  }
  if name.eq_ignore_ascii_case("FILTER") {
    return Some(idx + 4);
  }
  if name.eq_ignore_ascii_case("SORTBY") {
    let mut end = idx + 2;
    if opt_raw
      .get(end)
      .is_some_and(|raw| raw.eq_ignore_ascii_case(b"ASC") || raw.eq_ignore_ascii_case(b"DESC"))
    {
      end += 1;
    }
    return Some(end);
  }
  Some(idx + 1)
}

/// Whether one raw token starts a recognized `FT.SEARCH` option.
fn is_search_option(raw: &[u8]) -> bool {
  SEARCH_OPTION_LI
    .iter()
    .any(|name| raw.eq_ignore_ascii_case(name.as_bytes()))
}

/// One past the last token of one `FT.AGGREGATE` clause.
fn aggregate_clause_end(opt_raw: &[Vec<u8>], idx: usize, name: &str) -> Option<usize> {
  let len = opt_raw.len();
  if name.eq_ignore_ascii_case("GROUPBY") {
    return counted_clause_end(opt_raw, idx, len);
  }
  if name.eq_ignore_ascii_case("REDUCE") {
    let cnt = parse_usize_arg(opt_raw.get(idx + 2)?)?;
    return Some(idx.checked_add(5)?.checked_add(cnt)?.min(len));
  }
  if name.eq_ignore_ascii_case("APPLY") {
    let mut pos = idx + 1;
    while pos < len && !opt_raw[pos].eq_ignore_ascii_case(b"AS") {
      pos += 1;
    }
    return Some((pos + 2).min(len));
  }
  if name.eq_ignore_ascii_case("FILTER") {
    return Some(scan_until_aggregate_clause(opt_raw, idx + 1));
  }
  if name.eq_ignore_ascii_case("SORTBY") {
    if let Some(raw) = opt_raw.get(idx + 1)
      && let Some(cnt) = parse_usize_arg(raw)
    {
      return Some(idx.checked_add(2)?.checked_add(cnt)?.min(len));
    }
    return Some(scan_until_aggregate_clause(opt_raw, idx + 1));
  }
  if name.eq_ignore_ascii_case("ADDSCORES") {
    return Some(idx + 1);
  }
  Some(idx + 1)
}

/// First position at or after `pos` holding a top-level aggregate clause.
fn scan_until_aggregate_clause(opt_raw: &[Vec<u8>], mut pos: usize) -> usize {
  let len = opt_raw.len();
  while pos < len && !is_aggregate_clause(&opt_raw[pos]) {
    pos += 1;
  }
  pos.min(len)
}

/// Whether one raw token starts a recognized `FT.AGGREGATE` clause.
fn is_aggregate_clause(raw: &[u8]) -> bool {
  AGGREGATE_CLAUSE_LI
    .iter()
    .any(|name| raw.eq_ignore_ascii_case(name.as_bytes()))
}

/// Parses one non-negative count argument.
fn parse_usize_arg(raw: &[u8]) -> Option<usize> {
  usize::try_from(parse_i64(raw)?).ok()
}
