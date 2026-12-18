//! Zero-copy JSONPath evaluation over indexed binary JSONB.
//!
//! Every match keeps a borrowed [`JsonbValRef`] plus the concrete location
//! (object keys and resolved array indices) that produced it. Read commands
//! consume the borrowed value directly; write commands replay the location on
//! a parsed mutable document, so selection is never duplicated.

use core::{cmp::Ordering, str::from_utf8};

use anydb_base::{JsonbKind, JsonbRef, JsonbValRef};

use crate::path::{
  CmpOp, Filter, JsonPath, Literal, Operand, Seg, Selector, SliceSpec, TestPath, TestSeg,
};

/// Maximum descent depth of one recursive `..` step.
///
/// A document nested deeper than this is not descended further, so a hostile
/// payload cannot turn one path into an unbounded recursion.
const MAX_DESCENT_DEPTH: u32 = 128;
/// Maximum matches one path may collect.
///
/// A wildcard-heavy path over a large document can otherwise materialize a
/// match list much larger than the document itself.
pub const MAX_MATCH_CNT: usize = 100_000;

/// One concrete step of a matched location.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum LocSeg {
  /// Object member key.
  Key(String),
  /// Resolved array index.
  Index(usize),
}

/// One matched value with an owned location path.
#[derive(Debug, Clone)]
pub(crate) struct OwnedMatch<'a> {
  /// Borrowed matched value.
  pub val: JsonbValRef<'a>,
  /// Location from the document root; empty for the root itself.
  pub loc: Vec<LocSeg>,
}

/// Evaluates a path and returns every match with its location.
///
/// The match count is bounded by [`MAX_MATCH_CNT`], and the bound is enforced
/// while collecting: the descent and the selector loops stop as soon as the
/// capacity is reached, so a wildcard-heavy path never materializes the full
/// descendant set of a large document before trimming it.
pub(crate) fn eval_path<'a>(root: JsonbRef<'a>, path: &JsonPath) -> Vec<OwnedMatch<'a>> {
  let mut cur = vec![OwnedMatch {
    val: root.as_value(),
    loc: Vec::new(),
  }];
  for seg in &path.seg_li {
    let mut next = Vec::new();
    match seg {
      Seg::Child(sel_li) => {
        for item in &cur {
          if next.len() >= MAX_MATCH_CNT {
            break;
          }
          apply_selectors(root, item.val, &item.loc, sel_li, &mut next);
        }
      }
      Seg::Descendant(sel_li) => {
        for item in &cur {
          if next.len() >= MAX_MATCH_CNT {
            break;
          }
          descend(root, item.val, &item.loc, sel_li, &mut next, 0);
        }
      }
    }
    cur = next;
  }
  cur
}

/// Extracts the borrowed values selected by one path.
pub(crate) fn eval_values<'a>(root: JsonbRef<'a>, path: &JsonPath) -> Vec<JsonbValRef<'a>> {
  eval_path(root, path)
    .into_iter()
    .map(|item| item.val)
    .collect()
}

fn apply_selectors<'a>(
  root: JsonbRef<'a>,
  val: JsonbValRef<'a>,
  base: &[LocSeg],
  sel_li: &[Selector],
  out: &mut Vec<OwnedMatch<'a>>,
) {
  for selector in sel_li {
    if out.len() >= MAX_MATCH_CNT {
      return;
    }
    match selector {
      Selector::Name(name) => {
        if let Some(container) = val.as_container()
          && let Some(child) = container.get_key(name)
        {
          push(out, child, base, LocSeg::Key(name.clone()));
        }
      }
      Selector::Index(index) => {
        if let Some(container) = val.as_container()
          && let Some(len) = container.array_len()
          && let Some(resolved) = resolve_index(*index, len)
          && let Some(child) = container.get_index_usize(resolved)
        {
          push(out, child, base, LocSeg::Index(resolved));
        }
      }
      Selector::Slice(spec) => {
        if let Some(container) = val.as_container()
          && let Some(len) = container.array_len()
        {
          for index in slice_index_li(*spec, len) {
            if out.len() >= MAX_MATCH_CNT {
              return;
            }
            if let Some(child) = container.get_index_usize(index) {
              push(out, child, base, LocSeg::Index(index));
            }
          }
        }
      }
      Selector::Wildcard => {
        if let Some(container) = val.as_container() {
          if let Some(len) = container.array_len() {
            for index in 0..len {
              if out.len() >= MAX_MATCH_CNT {
                return;
              }
              if let Some(child) = container.get_index_usize(index) {
                push(out, child, base, LocSeg::Index(index));
              }
            }
          } else if let Some(len) = container.object_len() {
            for index in 0..len {
              if out.len() >= MAX_MATCH_CNT {
                return;
              }
              if let Some((key, child)) = container.object_pair(index) {
                push(out, child, base, LocSeg::Key(key.to_owned()));
              }
            }
          }
        }
      }
      Selector::Filter(filter) => {
        if let Some(container) = val.as_container() {
          if let Some(len) = container.array_len() {
            for index in 0..len {
              if out.len() >= MAX_MATCH_CNT {
                return;
              }
              if let Some(child) = container.get_index_usize(index)
                && eval_filter(root, child, filter)
              {
                push(out, child, base, LocSeg::Index(index));
              }
            }
          } else if let Some(len) = container.object_len() {
            for index in 0..len {
              if out.len() >= MAX_MATCH_CNT {
                return;
              }
              if let Some((key, child)) = container.object_pair(index)
                && eval_filter(root, child, filter)
              {
                push(out, child, base, LocSeg::Key(key.to_owned()));
              }
            }
          }
        }
      }
    }
  }
}

fn descend<'a>(
  root: JsonbRef<'a>,
  val: JsonbValRef<'a>,
  base: &[LocSeg],
  sel_li: &[Selector],
  out: &mut Vec<OwnedMatch<'a>>,
  depth: u32,
) {
  if depth > MAX_DESCENT_DEPTH || out.len() >= MAX_MATCH_CNT {
    return;
  }
  apply_selectors(root, val, base, sel_li, out);
  let Some(container) = val.as_container() else {
    return;
  };
  if let Some(len) = container.array_len() {
    for index in 0..len {
      if out.len() >= MAX_MATCH_CNT {
        return;
      }
      if let Some(child) = container.get_index_usize(index) {
        let mut loc = base.to_vec();
        loc.push(LocSeg::Index(index));
        descend(root, child, &loc, sel_li, out, depth + 1);
      }
    }
  } else if let Some(len) = container.object_len() {
    for index in 0..len {
      if out.len() >= MAX_MATCH_CNT {
        return;
      }
      if let Some((key, child)) = container.object_pair(index) {
        let mut loc = base.to_vec();
        loc.push(LocSeg::Key(key.to_owned()));
        descend(root, child, &loc, sel_li, out, depth + 1);
      }
    }
  }
}

/// Appends one match unless the match budget is already exhausted.
fn push<'a>(out: &mut Vec<OwnedMatch<'a>>, val: JsonbValRef<'a>, base: &[LocSeg], seg: LocSeg) {
  if out.len() >= MAX_MATCH_CNT {
    return;
  }
  let mut loc = base.to_vec();
  loc.push(seg);
  out.push(OwnedMatch { val, loc });
}

fn resolve_index(index: i64, len: usize) -> Option<usize> {
  if index < 0 {
    let abs = usize::try_from(index.unsigned_abs()).ok()?;
    (abs <= len).then(|| len - abs)
  } else {
    usize::try_from(index).ok().filter(|idx| *idx < len)
  }
}

fn slice_index_li(spec: SliceSpec, len: usize) -> Vec<usize> {
  let step = spec.step.unwrap_or(1);
  if step == 0 {
    return Vec::new();
  }
  let len_i = i64::try_from(len).unwrap_or(i64::MAX);
  let mut out = Vec::new();
  if step > 0 {
    let start = bound(spec.start.unwrap_or(0), len_i, 1);
    let end = bound(spec.end.unwrap_or(len_i), len_i, 1);
    let mut idx = start;
    while idx < end {
      out.push(idx as usize);
      idx += step;
    }
  } else {
    let start = bound(spec.start.unwrap_or(len_i - 1), len_i, -1);
    let end = bound(spec.end.unwrap_or(-len_i - 1), len_i, -1);
    let mut idx = start;
    while idx > end {
      out.push(idx as usize);
      idx += step;
    }
  }
  out
}

fn bound(index: i64, len: i64, step: i64) -> i64 {
  if index < 0 {
    let shifted = len.saturating_add(index);
    if shifted < 0 {
      if step > 0 { 0 } else { -1 }
    } else {
      shifted
    }
  } else if index >= len {
    if step > 0 { len } else { len - 1 }
  } else {
    index
  }
}

fn eval_filter(root: JsonbRef<'_>, candidate: JsonbValRef<'_>, filter: &Filter) -> bool {
  match filter {
    Filter::Or(left, right) => {
      eval_filter(root, candidate, left) || eval_filter(root, candidate, right)
    }
    Filter::And(left, right) => {
      eval_filter(root, candidate, left) && eval_filter(root, candidate, right)
    }
    Filter::Not(inner) => !eval_filter(root, candidate, inner),
    Filter::Exists(path) => test_path(root, candidate, path).is_some(),
    Filter::Compare(left, op, right) => {
      let Some(left) = resolve_operand(root, candidate, left) else {
        return false;
      };
      let Some(right) = resolve_operand(root, candidate, right) else {
        return false;
      };
      compare_operand(&left, &right).is_some_and(|ord| matches_op(ord, *op))
    }
  }
}

fn test_path<'a>(
  root: JsonbRef<'a>,
  candidate: JsonbValRef<'a>,
  path: &TestPath,
) -> Option<JsonbValRef<'a>> {
  let mut cur = if path.root {
    root.as_value()
  } else {
    candidate
  };
  for seg in &path.seg_li {
    let container = cur.as_container()?;
    cur = match seg {
      TestSeg::Key(key) => container.get_key(key)?,
      TestSeg::Index(index) => container.get_index(*index)?,
    };
  }
  Some(cur)
}

enum Resolved<'a> {
  Val(JsonbValRef<'a>),
  Lit(Literal),
}

fn resolve_operand<'a>(
  root: JsonbRef<'a>,
  candidate: JsonbValRef<'a>,
  operand: &Operand,
) -> Option<Resolved<'a>> {
  match operand {
    Operand::Path(path) => test_path(root, candidate, path).map(Resolved::Val),
    Operand::Literal(literal) => Some(Resolved::Lit(literal.clone())),
  }
}

fn compare_operand(left: &Resolved<'_>, right: &Resolved<'_>) -> Option<Ordering> {
  match (left, right) {
    (Resolved::Val(left), Resolved::Val(right)) => compare_val(*left, *right),
    (Resolved::Val(left), Resolved::Lit(right)) => compare_val_lit(*left, right),
    (Resolved::Lit(left), Resolved::Val(right)) => {
      compare_val_lit(*right, left).map(Ordering::reverse)
    }
    (Resolved::Lit(left), Resolved::Lit(right)) => compare_lit(left, right),
  }
}

fn compare_val(left: JsonbValRef<'_>, right: JsonbValRef<'_>) -> Option<Ordering> {
  match (left.kind(), right.kind()) {
    (JsonbKind::Null, JsonbKind::Null) => Some(Ordering::Equal),
    (JsonbKind::Bool, JsonbKind::Bool) => Some(left.as_bool()?.cmp(&right.as_bool()?)),
    (JsonbKind::String, JsonbKind::String) => Some(left.as_str()?.cmp(right.as_str()?)),
    (JsonbKind::Number, JsonbKind::Number) => compare_num(&val_num(left)?, &val_num(right)?),
    _ => None,
  }
}

fn compare_val_lit(val: JsonbValRef<'_>, lit: &Literal) -> Option<Ordering> {
  match lit {
    Literal::Null => val.is_null().then_some(Ordering::Equal),
    Literal::Bool(right) => Some(val.as_bool()?.cmp(right)),
    Literal::Int(right) => compare_num(&val_num(val)?, &Num::Int(*right)),
    Literal::Float(right) => compare_num(&val_num(val)?, &Num::Float(*right)),
    Literal::Text(right) => Some(val.as_str()?.cmp(right.as_str())),
  }
}

fn compare_lit(left: &Literal, right: &Literal) -> Option<Ordering> {
  match (left, right) {
    (Literal::Null, Literal::Null) => Some(Ordering::Equal),
    (Literal::Bool(left), Literal::Bool(right)) => Some(left.cmp(right)),
    (Literal::Text(left), Literal::Text(right)) => Some(left.cmp(right)),
    (Literal::Int(left), Literal::Int(right)) => Some(left.cmp(right)),
    _ => compare_num(&lit_num(left)?, &lit_num(right)?),
  }
}

#[derive(Clone, Copy)]
enum Num {
  Int(i64),
  Float(f64),
}

impl Num {
  fn as_f64(self) -> f64 {
    match self {
      Self::Int(value) => value as f64,
      Self::Float(value) => value,
    }
  }
}

fn compare_num(left: &Num, right: &Num) -> Option<Ordering> {
  match (left, right) {
    (Num::Int(left), Num::Int(right)) => Some(left.cmp(right)),
    _ => left.as_f64().partial_cmp(&right.as_f64()),
  }
}

fn lit_num(lit: &Literal) -> Option<Num> {
  match lit {
    Literal::Int(value) => Some(Num::Int(*value)),
    Literal::Float(value) => Some(Num::Float(*value)),
    _ => None,
  }
}

fn val_num(val: JsonbValRef<'_>) -> Option<Num> {
  if let Some(value) = val.as_i64() {
    return Some(Num::Int(value));
  }
  if val.kind() != JsonbKind::Number {
    return None;
  }
  let mut buf = Vec::with_capacity(24);
  val.write_json(&mut buf);
  from_utf8(&buf).ok()?.parse::<f64>().ok().map(Num::Float)
}

fn matches_op(ord: Ordering, op: CmpOp) -> bool {
  match op {
    CmpOp::Eq => ord == Ordering::Equal,
    CmpOp::Ne => ord != Ordering::Equal,
    CmpOp::Lt => ord == Ordering::Less,
    CmpOp::Le => ord != Ordering::Greater,
    CmpOp::Gt => ord == Ordering::Greater,
    CmpOp::Ge => ord != Ordering::Less,
  }
}
