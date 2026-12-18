//! Score and lexicographic range helpers shared by the query and trim paths.
//!
//! Both paths select elements by the same rank, score and member bounds, so the
//! interval normalization, bound validation and matching predicates live here
//! once instead of being duplicated by `zset_query` and `zset_trim`.

use crate::{
  Error, Result,
  zset::{ZItem, ZLexBound, ZRangeBy, ZScoreBound},
};

/// Normalized inclusive rank interval of one rank request.
pub(crate) fn zset_rank_bound(start: i64, stop: i64, card: u64) -> Option<(u64, u64)> {
  if card == 0 {
    return None;
  }
  let card_i = i128::from(card);
  let mut first = i128::from(start);
  let mut last = i128::from(stop);
  if first < 0 {
    first = first.saturating_add(card_i);
  }
  if last < 0 {
    last = last.saturating_add(card_i);
  }
  first = first.max(0);
  last = last.min(card_i.saturating_sub(1));
  if first > last || first >= card_i {
    return None;
  }
  Some((u64::try_from(first).ok()?, u64::try_from(last).ok()?))
}

/// Applies one post-ordering `LIMIT` clause.
pub(crate) fn zset_apply_limit(item_li: &mut Vec<ZItem>, limit: Option<(usize, usize)>) {
  let Some((offset, count)) = limit else {
    return;
  };
  if offset >= item_li.len() {
    item_li.clear();
    return;
  }
  item_li.drain(..offset);
  item_li.truncate(count);
}

/// Validates score bounds before a range scan starts.
pub(crate) fn zset_score_bound_check(min: ZScoreBound, max: ZScoreBound) -> Result<()> {
  for bound in [min, max] {
    if let ZScoreBound::Incl(value) | ZScoreBound::Excl(value) = bound
      && value.is_nan()
    {
      return Err(Error::BadFloat);
    }
  }
  Ok(())
}

/// Validates one range selector before it is evaluated.
pub(crate) fn zset_bound_check(by: &ZRangeBy) -> Result<()> {
  if let ZRangeBy::Score { min, max } = by {
    zset_score_bound_check(*min, *max)?;
  }
  Ok(())
}

/// Whether one score falls inside the given bounds.
///
/// An unbounded positive side as the lower bound still admits a stored score
/// that is exactly `+inf`, and symmetrically `-inf` survives as the upper
/// bound. This mirrors the external index range, so an inline container returns
/// the same members as the external scan path.
pub(crate) fn zset_score_match(score: f64, min: ZScoreBound, max: ZScoreBound) -> bool {
  let lower = match min {
    ZScoreBound::NegInf => true,
    ZScoreBound::PosInf => score == f64::INFINITY,
    ZScoreBound::Incl(value) => score >= value,
    ZScoreBound::Excl(value) => score > value,
  };
  let upper = match max {
    ZScoreBound::PosInf => true,
    ZScoreBound::NegInf => score == f64::NEG_INFINITY,
    ZScoreBound::Incl(value) => score <= value,
    ZScoreBound::Excl(value) => score < value,
  };
  lower && upper
}

/// Whether one member falls inside the given lexicographic bounds.
pub(crate) fn zset_lex_match(member: &[u8], min: &ZLexBound, max: &ZLexBound) -> bool {
  let lower = match min {
    ZLexBound::NegInf => true,
    ZLexBound::PosInf => false,
    ZLexBound::Incl(value) => member >= value.as_slice(),
    ZLexBound::Excl(value) => member > value.as_slice(),
  };
  let upper = match max {
    ZLexBound::PosInf => true,
    ZLexBound::NegInf => false,
    ZLexBound::Incl(value) => member <= value.as_slice(),
    ZLexBound::Excl(value) => member < value.as_slice(),
  };
  lower && upper
}
