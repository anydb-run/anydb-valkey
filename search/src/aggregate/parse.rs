use super::*;

pub(super) fn parse_reduce(arg_li: &[&str], pos: &mut usize) -> Result<ReduceSpec> {
  let func_raw = next_arg(arg_li, pos, "REDUCE function")?;
  let func = ReduceFunc::from_name(func_raw)
    .ok_or_else(|| Error::AggregateSyntax(Box::from("unknown reducer")))?;
  let cnt = parse_usize(next_arg(arg_li, pos, "REDUCE count")?, "REDUCE count")?;
  let mut field = None;
  for _ in 0..cnt {
    let name = field_name(next_arg(arg_li, pos, "REDUCE field")?);
    if field.is_none() {
      field = Some(name);
    }
  }
  if func != ReduceFunc::Count && field.is_none() {
    return Err(Error::AggregateSyntax(Box::from(
      "reducer requires a field",
    )));
  }
  if arg_li
    .get(*pos)
    .is_some_and(|token| token.eq_ignore_ascii_case("AS"))
  {
    *pos += 1;
  } else {
    return Err(Error::AggregateSyntax(Box::from("REDUCE requires AS")));
  }
  let alias = next_arg(arg_li, pos, "REDUCE alias")?;
  Ok(ReduceSpec {
    func,
    field,
    alias: Box::from(alias),
  })
}

pub(super) fn parse_sort(arg_li: &[&str], pos: &mut usize) -> Result<Vec<SortSpec>> {
  if let Some(raw) = arg_li.get(*pos)
    && let Ok(cnt) = raw.parse::<usize>()
  {
    *pos += 1;
    let end = (*pos).saturating_add(cnt);
    if end > arg_li.len() {
      return Err(Error::AggregateSyntax(Box::from("truncated SORTBY")));
    }
    let item_li = &arg_li[*pos..end];
    *pos = end;
    return parse_sort_item_li(item_li);
  }
  let start = *pos;
  while *pos < arg_li.len() && !is_stage_keyword(arg_li[*pos]) {
    *pos += 1;
  }
  parse_sort_item_li(&arg_li[start..*pos])
}

fn parse_sort_item_li(item_li: &[&str]) -> Result<Vec<SortSpec>> {
  let mut sort_li = Vec::new();
  let mut pos = 0_usize;
  while pos < item_li.len() {
    let field = item_li[pos];
    if field.eq_ignore_ascii_case("ASC") || field.eq_ignore_ascii_case("DESC") {
      return Err(Error::AggregateSyntax(Box::from(
        "SORTBY direction without field",
      )));
    }
    pos += 1;
    let order = match item_li.get(pos) {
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
    sort_li.push(SortSpec {
      field: field_name(field),
      order,
    });
  }
  Ok(sort_li)
}

pub(super) fn is_stage_keyword(raw: &str) -> bool {
  [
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
  ]
  .iter()
  .any(|keyword| raw.eq_ignore_ascii_case(keyword))
}

pub(super) fn collect_until(
  arg_li: &[&str],
  pos: &mut usize,
  stop: impl Fn(&str) -> bool,
) -> Result<String> {
  let start = *pos;
  while *pos < arg_li.len() && !stop(arg_li[*pos]) {
    *pos += 1;
  }
  if start == *pos {
    return Err(Error::AggregateSyntax(Box::from("empty expression")));
  }
  Ok(arg_li[start..*pos].join(" "))
}

pub(super) fn field_name(raw: &str) -> Box<str> {
  Box::from(raw.strip_prefix('@').unwrap_or(raw))
}

pub(super) fn next_arg<'a>(arg_li: &'a [&str], pos: &mut usize, what: &str) -> Result<&'a str> {
  let value = arg_li
    .get(*pos)
    .copied()
    .ok_or_else(|| Error::AggregateSyntax(Box::from(format!("missing {what}"))))?;
  *pos += 1;
  Ok(value)
}

pub(super) fn parse_usize(raw: &str, what: &str) -> Result<usize> {
  raw
    .parse::<usize>()
    .map_err(|_| Error::AggregateSyntax(Box::from(format!("invalid {what}"))))
}
