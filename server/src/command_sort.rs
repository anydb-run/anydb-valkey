//! `SORT` and `SORT_RO` command parsing, batch lookup, sorting and `STORE`.

use core::{cmp::Ordering, str::from_utf8};

use anydb_kv::KvClient;
use anydb_valkey_store::{
  Error as StoreError, RestoreCfg, SortLookup, ValkeyType, ZRangeBy, ZRangeCfg,
};

use crate::{
  command_store::{
    arity_err, integer_reply, open, open_hook, parse_i64, queue_err, store_err, syntax_err,
  },
  error::Result,
  reply::ReplySink,
  store_ctx::StoreCtx,
};

/// Parsed arguments of one `SORT` or `SORT_RO` invocation.
struct SortArgs<'a> {
  key: &'a [u8],
  desc: bool,
  alpha: bool,
  dontsort: bool,
  limit_start: i64,
  limit_count: i64,
  by_pattern: Option<&'a [u8]>,
  get_li: Vec<&'a [u8]>,
  store_key: Option<&'a [u8]>,
}

/// Source container kind observed before loading elements.
#[derive(Clone, Copy, PartialEq, Eq)]
enum SourceKind {
  Empty,
  List,
  Set,
  ZSet,
}

/// One element paired with its sort key (numeric score or alpha bytes).
struct SortItem {
  elem: Vec<u8>,
  score: f64,
  cmp_bytes: Option<Vec<u8>>,
}

/// Executes `SORT` or `SORT_RO`, returning `false` for unrelated commands.
pub(crate) async fn exec_sort_cmd<B: KvClient + 'static>(
  ctx: &StoreCtx<'_, B>,
  name: &[u8],
  arg_li: &[Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<bool> {
  let read_only = if name.eq_ignore_ascii_case(b"SORT_RO") {
    true
  } else if name.eq_ignore_ascii_case(b"SORT") {
    false
  } else {
    return Ok(false);
  };
  let Some(mut args) = parse_sort_args(read_only, name, arg_li, sink)? else {
    return Ok(true);
  };
  let Some(handle) = open(ctx, sink)? else {
    return Ok(true);
  };
  let kind = match handle.type_of(args.key).await {
    Ok(Some(ValkeyType::List)) => SourceKind::List,
    Ok(Some(ValkeyType::Set)) => SourceKind::Set,
    Ok(Some(ValkeyType::ZSet)) => SourceKind::ZSet,
    Ok(None) => SourceKind::Empty,
    Ok(Some(_)) => return store_err(sink, StoreError::WrongType),
    Err(err) => return store_err(sink, err),
  };

  let mut elem_li = match kind {
    SourceKind::Empty => Vec::new(),
    SourceKind::List => {
      let queue = match ctx.open_queue() {
        Ok(queue) => queue,
        Err(err) => return queue_err(sink, err),
      };
      match queue.lrange(args.key, 0, -1).await {
        Ok(item_li) => item_li,
        Err(err) => return queue_err(sink, err),
      }
    }
    SourceKind::Set => match handle.smembers(args.key).await {
      Ok(member_li) => member_li,
      Err(err) => return store_err(sink, err),
    },
    SourceKind::ZSet => {
      let by = ZRangeBy::Index { start: 0, stop: -1 };
      match handle.zrange(args.key, &by, ZRangeCfg::default()).await {
        Ok(item_li) => item_li.into_iter().map(|item| item.member).collect(),
        Err(err) => return store_err(sink, err),
      }
    }
  };

  // Sets have no canonical order, so Valkey forces ALPHA sorting when storing
  // or running inside a script with `BY <constant>` (dontsort).
  if args.dontsort && kind == SourceKind::Set && (args.store_key.is_some() || sink.is_lua()) {
    args.dontsort = false;
    args.alpha = true;
    args.by_pattern = None;
  }

  let mut items = if args.dontsort {
    if args.desc && matches!(kind, SourceKind::List | SourceKind::ZSet) {
      elem_li.reverse();
    }
    elem_li
      .into_iter()
      .map(|elem| SortItem {
        elem,
        score: 0.0,
        cmp_bytes: None,
      })
      .collect()
  } else {
    let by_val_li = match args.by_pattern {
      Some(pattern) => {
        let req_li: Vec<Option<SortLookup>> = elem_li
          .iter()
          .map(|elem| substitute_pattern(pattern, elem))
          .collect();
        match handle.sort_lookup_li(&req_li).await {
          Ok(val_li) => Some(val_li),
          Err(err) => return store_err(sink, err),
        }
      }
      None => None,
    };

    let mut conversion_err = false;
    let mut items = Vec::with_capacity(elem_li.len());
    if let Some(by_li) = by_val_li {
      for (elem, by_opt) in elem_li.into_iter().zip(by_li) {
        if args.alpha {
          items.push(SortItem {
            elem,
            score: 0.0,
            cmp_bytes: by_opt,
          });
        } else {
          let score = match by_opt {
            None => 0.0,
            Some(raw) => match parse_sort_f64(&raw) {
              Some(val) => val,
              None => {
                conversion_err = true;
                0.0
              }
            },
          };
          items.push(SortItem {
            elem,
            score,
            cmp_bytes: None,
          });
        }
      }
    } else {
      for elem in elem_li {
        if args.alpha {
          items.push(SortItem {
            elem,
            score: 0.0,
            cmp_bytes: None,
          });
        } else {
          let score = match parse_sort_f64(&elem) {
            Some(val) => val,
            None => {
              conversion_err = true;
              0.0
            }
          };
          items.push(SortItem {
            elem,
            score,
            cmp_bytes: None,
          });
        }
      }
    }
    if conversion_err {
      sink.error_body(b"ERR One or more scores can't be converted into double")?;
      return Ok(true);
    }

    let desc = args.desc;
    let alpha = args.alpha;
    let has_by = args.by_pattern.is_some();
    items.sort_by(|left, right| compare_sort_item(left, right, alpha, has_by, desc));
    items
  };

  let (start, end) = limit_bounds(items.len(), args.limit_start, args.limit_count);
  let selected: Vec<Vec<u8>> = items.drain(start..end).map(|item| item.elem).collect();

  let out_li = if args.get_li.is_empty() {
    selected
      .into_iter()
      .map(Some)
      .collect::<Vec<Option<Vec<u8>>>>()
  } else {
    let mut lookup_req_li = Vec::new();
    let mut slot_li: Vec<Option<usize>> = Vec::with_capacity(selected.len() * args.get_li.len());
    for elem in &selected {
      for pat in &args.get_li {
        if *pat == b"#" {
          slot_li.push(None);
        } else {
          let idx = lookup_req_li.len();
          lookup_req_li.push(substitute_pattern(pat, elem));
          slot_li.push(Some(idx));
        }
      }
    }
    let resolved_li = if lookup_req_li.is_empty() {
      Vec::new()
    } else {
      match handle.sort_lookup_li(&lookup_req_li).await {
        Ok(val_li) => val_li,
        Err(err) => return store_err(sink, err),
      }
    };
    let mut out_li = Vec::with_capacity(slot_li.len());
    let mut pos = 0_usize;
    for elem in &selected {
      for _ in &args.get_li {
        let item = match slot_li[pos] {
          None => Some(elem.clone()),
          Some(idx) => resolved_li.get(idx).cloned().flatten(),
        };
        out_li.push(item);
        pos += 1;
      }
    }
    out_li
  };

  if let Some(store_key) = args.store_key {
    let list_li: Vec<Vec<u8>> = out_li
      .into_iter()
      .map(|item| item.unwrap_or_default())
      .collect();
    let Some(hook) = open_hook(ctx, sink)? else {
      return Ok(true);
    };
    let queue = match ctx.open_queue() {
      Ok(queue) => queue,
      Err(err) => return queue_err(sink, err),
    };
    let cfg = RestoreCfg {
      ttl_ms: 0,
      absttl: false,
      replace: true,
    };
    match queue
      .restore_list_with_hook(store_key, &list_li, cfg, &hook)
      .await
    {
      Ok(_) => integer_reply(sink, u64::try_from(list_li.len()).unwrap_or(u64::MAX)),
      Err(err) => queue_err(sink, err),
    }
  } else {
    sink.array_len(out_li.len())?;
    for item in out_li {
      sink.bulk(item.as_deref())?;
    }
    sink.end()?;
    Ok(true)
  }
}

/// Parses `SORT`/`SORT_RO` option stream into [`SortArgs`].
fn parse_sort_args<'a>(
  read_only: bool,
  name: &[u8],
  arg_li: &'a [Vec<u8>],
  sink: &mut ReplySink<'_>,
) -> Result<Option<SortArgs<'a>>> {
  let Some(key) = arg_li.first() else {
    arity_err(sink, name)?;
    return Ok(None);
  };
  let mut out = SortArgs {
    key,
    desc: false,
    alpha: false,
    dontsort: false,
    limit_start: 0,
    limit_count: -1,
    by_pattern: None,
    get_li: Vec::new(),
    store_key: None,
  };
  let mut idx = 1_usize;
  while let Some(opt) = arg_li.get(idx) {
    if opt.eq_ignore_ascii_case(b"ASC") {
      out.desc = false;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"DESC") {
      out.desc = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"ALPHA") {
      out.alpha = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"LIMIT") && idx + 2 < arg_li.len() {
      let (Some(start), Some(count)) = (parse_i64(&arg_li[idx + 1]), parse_i64(&arg_li[idx + 2]))
      else {
        sink.error_body(b"ERR value is not an integer or out of range")?;
        return Ok(None);
      };
      out.limit_start = start;
      out.limit_count = count;
      idx += 3;
    } else if !read_only && opt.eq_ignore_ascii_case(b"STORE") && idx + 1 < arg_li.len() {
      out.store_key = Some(&arg_li[idx + 1]);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"BY") && idx + 1 < arg_li.len() {
      let pat = &arg_li[idx + 1];
      if pat.contains(&b'*') {
        out.by_pattern = Some(pat);
        out.dontsort = false;
      } else {
        out.by_pattern = None;
        out.dontsort = true;
      }
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"GET") && idx + 1 < arg_li.len() {
      out.get_li.push(&arg_li[idx + 1]);
      idx += 2;
    } else {
      syntax_err(sink)?;
      return Ok(None);
    }
  }
  Ok(Some(out))
}

/// Substitutes the first `*` in `pattern` with `subst` and splits an optional
/// `->field` hash dereference after the `*`.
fn substitute_pattern(pattern: &[u8], subst: &[u8]) -> Option<SortLookup> {
  let star = pattern.iter().position(|&byte| byte == b'*')?;
  let tail = &pattern[star + 1..];
  let arrow = tail
    .windows(2)
    .position(|pair| pair == b"->")
    .filter(|&pos| pos + 2 < tail.len());
  let (suffix, field) = match arrow {
    Some(pos) => (&tail[..pos], Some(tail[pos + 2..].to_vec())),
    None => (tail, None),
  };
  let mut key = Vec::with_capacity(star + subst.len() + suffix.len());
  key.extend_from_slice(&pattern[..star]);
  key.extend_from_slice(subst);
  key.extend_from_slice(suffix);
  Some((key, field))
}

/// Parses one numeric sort key following `valkey_strtod_sds` rules.
fn parse_sort_f64(raw: &[u8]) -> Option<f64> {
  let trimmed = raw.trim_ascii_start();
  if trimmed.is_empty() {
    return None;
  }
  let text = from_utf8(trimmed).ok()?;
  if text.eq_ignore_ascii_case("inf")
    || text.eq_ignore_ascii_case("+inf")
    || text.eq_ignore_ascii_case("infinity")
    || text.eq_ignore_ascii_case("+infinity")
  {
    return Some(f64::INFINITY);
  }
  if text.eq_ignore_ascii_case("-inf") || text.eq_ignore_ascii_case("-infinity") {
    return Some(f64::NEG_INFINITY);
  }
  let val = text.parse::<f64>().ok()?;
  if val.is_finite() { Some(val) } else { None }
}

/// Compares two sort items using Valkey's `sortCompare` ordering.
fn compare_sort_item(
  left: &SortItem,
  right: &SortItem,
  alpha: bool,
  has_by: bool,
  desc: bool,
) -> Ordering {
  let ord = if !alpha {
    if left.score < right.score {
      Ordering::Less
    } else if left.score > right.score {
      Ordering::Greater
    } else {
      left.elem.cmp(&right.elem)
    }
  } else if has_by {
    match (&left.cmp_bytes, &right.cmp_bytes) {
      (None, None) => Ordering::Equal,
      (None, Some(_)) => Ordering::Less,
      (Some(_), None) => Ordering::Greater,
      (Some(a), Some(b)) => a.cmp(b),
    }
  } else {
    left.elem.cmp(&right.elem)
  };
  if desc { ord.reverse() } else { ord }
}

/// Computes `[start, end)` bounds for `LIMIT offset count` on `len` items.
fn limit_bounds(len: usize, limit_start: i64, limit_count: i64) -> (usize, usize) {
  let len_i64 = i64::try_from(len).unwrap_or(i64::MAX);
  let start = usize::try_from(limit_start.clamp(0, len_i64)).unwrap_or(len);
  let count = limit_count.clamp(-1, len_i64);
  if start >= len || count == 0 {
    return (0, 0);
  }
  let end = if count < 0 {
    len
  } else {
    start
      .saturating_add(usize::try_from(count).unwrap_or(len))
      .min(len)
  };
  (start, end)
}
