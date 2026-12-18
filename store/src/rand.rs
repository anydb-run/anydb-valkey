//! Deterministic pseudo-random helpers shared by the sampling commands.
//!
//! The finalizer is the SplitMix64 bijection, so it spreads any seed over the
//! full 64-bit range without a lookup table. The xorshift stream drives the
//! per-command draws and stays deterministic for a fixed seed.

/// SplitMix64 finalizer mixing one 64-bit value into a well spread result.
#[inline]
#[must_use]
pub(crate) fn mix64(mut value: u64) -> u64 {
  value ^= value >> 30;
  value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
  value ^= value >> 27;
  value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
  value ^ (value >> 31)
}

/// Advances one xorshift64 state and returns the next value.
#[inline]
pub(crate) fn rand_next(state: &mut u64) -> u64 {
  let mut value = *state;
  value ^= value << 13;
  value ^= value >> 7;
  value ^= value << 17;
  *state = value;
  value
}

/// Returns a uniformly distributed value below `bound` without modulo bias.
#[inline]
pub(crate) fn rand_below_u64(state: &mut u64, bound: u64) -> u64 {
  if bound <= 1 {
    return 0;
  }
  let limit = u64::MAX - (u64::MAX % bound);
  loop {
    let val = rand_next(state);
    if val < limit {
      return val % bound;
    }
  }
}

/// Returns a uniformly distributed value below `bound`.
#[inline]
pub(crate) fn rand_below(state: &mut u64, bound: usize) -> usize {
  if bound <= 1 {
    return 0;
  }
  let bound = u64::try_from(bound).unwrap_or(u64::MAX);
  usize::try_from(rand_below_u64(state, bound)).unwrap_or(0)
}

/// Partially shuffles `item_li` in place using `draw(rem)` for each step.
#[inline]
pub(crate) fn partial_shuffle_with<T>(
  item_li: &mut [T],
  take: usize,
  mut draw: impl FnMut(u64) -> u64,
) {
  let take = take.min(item_li.len());
  for idx in 0..take {
    let rem = u64::try_from(item_li.len() - idx).unwrap_or(u64::MAX);
    let offset = usize::try_from(draw(rem) % rem).unwrap_or(0);
    item_li.swap(idx, idx + offset);
  }
}

/// Partially shuffles `item_li` in place, keeping the first `take` positions.
#[inline]
pub(crate) fn partial_shuffle<T>(item_li: &mut [T], take: usize, state: &mut u64) {
  partial_shuffle_with(item_li, take, |rem| rand_below_u64(state, rem));
}
