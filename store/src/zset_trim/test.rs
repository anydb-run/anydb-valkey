use super::{ZSET_TRIM_ROW_DELETE_MAX, zset_trim_rewrite_needed};

#[test]
fn rewrite_threshold_switches_at_exact_boundaries() {
  assert!(!zset_trim_rewrite_needed(0, 0));
  assert!(!zset_trim_rewrite_needed(1, 0));
  assert!(!zset_trim_rewrite_needed(1, 1));
  assert!(!zset_trim_rewrite_needed(2_048, 1_023));
  assert!(zset_trim_rewrite_needed(2_048, 1_024));
  assert!(!zset_trim_rewrite_needed(2_049, 1_024));
  assert!(zset_trim_rewrite_needed(2_050, 1_025));
  assert!(!zset_trim_rewrite_needed(
    1_000_000,
    ZSET_TRIM_ROW_DELETE_MAX - 1
  ));
  assert!(zset_trim_rewrite_needed(
    1_000_000,
    ZSET_TRIM_ROW_DELETE_MAX
  ));
  assert!(zset_trim_rewrite_needed(16_384, ZSET_TRIM_ROW_DELETE_MAX));
}
